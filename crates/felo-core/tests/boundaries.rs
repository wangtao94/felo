use std::{
    collections::BTreeSet,
    future::{Future, pending},
    path::{Path, PathBuf},
    process::Command as ProcessCommand,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, ContextBuilder, CoreError, Harness, InMemorySessionStore,
    InteractiveApprovalGate, ModelEvent, ModelProvider, ModelRequest, ModelStream, PendingApproval,
    PreparedToolCall, ProposedToolCall, ProviderError, SessionStore, StaticToolProvider,
    StopReason, Tool, ToolAction, ToolContext, ToolError, ToolProvider, ToolSpec, YoloApprovalGate,
};
use felo_protocol::{
    ApprovalDecision, ApprovalRequest, Command, ErrorInfo, Event, ToolCallOutcome, ToolCallStatus,
    ToolOutput, ToolPreview, TurnOutcome,
};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

#[test]
fn crate_dependencies_follow_workspace_boundaries() {
    let output = ProcessCommand::new(env!("CARGO"))
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).unwrap();
    let packages = metadata["packages"].as_array().unwrap();
    let dependencies = |name| {
        packages
            .iter()
            .find(|package| package["name"] == name)
            .unwrap_or_else(|| panic!("missing package {name}"))["dependencies"]
            .as_array()
            .unwrap()
    };
    let protocol: BTreeSet<_> = dependencies("felo-protocol")
        .iter()
        .filter(|dep| dep["kind"].is_null())
        .map(|dep| dep["name"].as_str().unwrap())
        .collect();
    assert_eq!(protocol, BTreeSet::from(["serde", "serde_json"]));
    for dep in dependencies("felo-core") {
        let name = dep["name"].as_str().unwrap();
        assert!(
            !matches!(name, "felo-tools" | "felo-cli"),
            "felo-core must not depend on {name}"
        );
    }
}

#[test]
fn core_traits_support_shared_trait_objects() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Arc<dyn ModelProvider>>();
    assert_send_sync::<Arc<dyn Tool>>();
    assert_send_sync::<Arc<dyn ToolProvider>>();
    assert_send_sync::<Arc<dyn ApprovalGate>>();
    assert_send_sync::<Arc<dyn SessionStore>>();
    assert_send_sync::<Arc<dyn ContextBuilder>>();
}

#[test]
fn tool_errors_keep_their_code_and_model_facing_message() {
    for (error, code, message) in [
        (
            ToolError::InvalidArguments("expected text".into()),
            "invalid_arguments",
            "expected text",
        ),
        (
            ToolError::OptimisticLockConflict("file changed".into()),
            "optimistic_lock_conflict",
            "file changed",
        ),
        (
            ToolError::ExecutionFailed("failed to read".into()),
            "execution_failed",
            "failed to read",
        ),
        (
            ToolError::Timeout("tool timed out".into()),
            "timeout",
            "tool timed out",
        ),
    ] {
        assert_eq!(error.code(), code);
        assert_eq!(
            error.into_outcome(),
            ToolCallOutcome::Failed {
                code: code.into(),
                message: message.into(),
            }
        );
    }
}

#[test]
fn tool_cancellation_has_its_own_outcome() {
    assert_eq!(ToolError::Cancelled.code(), "cancelled");
    assert_eq!(ToolError::Cancelled.to_string(), "tool cancelled");
    assert_eq!(
        ToolError::Cancelled.into_outcome(),
        ToolCallOutcome::CancelledDuringExecution
    );
}

#[test]
fn provider_errors_classify_retryability() {
    for (error, code, message, recoverable) in [
        (
            ProviderError::Auth("bad token".into()),
            "auth",
            "bad token",
            false,
        ),
        (
            ProviderError::RateLimited("try later".into()),
            "rate_limited",
            "try later",
            true,
        ),
        (
            ProviderError::Network("connection lost".into()),
            "network",
            "connection lost",
            true,
        ),
        (
            ProviderError::StreamBroken("missing end marker".into()),
            "stream_broken",
            "missing end marker",
            true,
        ),
        (
            ProviderError::Protocol("unexpected payload".into()),
            "protocol",
            "unexpected payload",
            false,
        ),
    ] {
        assert_eq!(
            error.to_error_info(),
            ErrorInfo {
                code: code.into(),
                message: message.into(),
                recoverable,
                params: Default::default(),
            }
        );
    }
}

fn approval_request() -> ApprovalRequest {
    ApprovalRequest {
        approval_id: "approval".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        tool_call_id: "call".into(),
        tool_name: "example".into(),
        preview: preview("example"),
    }
}

#[tokio::test]
async fn yolo_gate_allows_once_unless_already_cancelled() {
    let request = approval_request();
    let cancel = CancellationToken::new();
    assert_eq!(
        YoloApprovalGate
            .request(request.clone())
            .unwrap()
            .wait(cancel.clone())
            .await
            .unwrap(),
        ApprovalDecision::AllowOnce
    );
    cancel.cancel();
    assert!(matches!(
        YoloApprovalGate
            .request(request.clone())
            .unwrap()
            .wait(cancel)
            .await,
        Err(CoreError::Cancelled)
    ));
    assert!(!YoloApprovalGate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
}

#[tokio::test]
async fn interactive_gate_resolves_each_request_once() {
    let gate = InteractiveApprovalGate::new();
    let dyn_gate: &dyn ApprovalGate = &gate;
    let request = approval_request();
    for decision in [
        ApprovalDecision::AllowOnce,
        ApprovalDecision::Deny {
            reason: Some("blocked".into()),
        },
    ] {
        let pending = dyn_gate.request(request.clone()).unwrap();
        assert_duplicate_approval(dyn_gate, &request);
        assert!(dyn_gate.resolve(&request.approval_id, decision.clone()));
        assert!(!dyn_gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
        assert_eq!(
            pending.wait(CancellationToken::new()).await.unwrap(),
            decision
        );
        drop(dyn_gate.request(request.clone()).unwrap());
    }
}

#[tokio::test]
async fn interactive_gate_unregisters_on_cancel_and_drop() {
    let gate = InteractiveApprovalGate::new();
    let request = approval_request();
    let cancel = CancellationToken::new();
    let pending = gate.request(request.clone()).unwrap();
    cancel.cancel();
    assert!(matches!(
        pending.wait(cancel).await,
        Err(CoreError::Cancelled)
    ));
    assert_approval_unregistered(&gate, &request);

    let pending = gate.request(request.clone()).unwrap();
    assert_duplicate_approval(&gate, &request);
    drop(pending);
    assert_approval_unregistered(&gate, &request);

    let resolved = gate.request(request.clone()).unwrap();
    assert!(gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
    let replacement = gate.request(request.clone()).unwrap();
    drop(resolved);
    assert_duplicate_approval(&gate, &request);
    drop(replacement);
    assert_approval_unregistered(&gate, &request);
}

#[test]
fn interactive_gate_unregisters_when_unpolled_wait_is_dropped() {
    let gate = InteractiveApprovalGate::new();
    let request = approval_request();
    let pending = gate.request(request.clone()).unwrap();
    let wait = pending.wait(CancellationToken::new());
    assert_duplicate_approval(&gate, &request);
    drop(wait);
    assert_approval_unregistered(&gate, &request);
}

#[test]
fn pending_approval_cancels_a_future_that_never_resolves() {
    let cancel = CancellationToken::new();
    let mut wait = std::pin::pin!(PendingApproval::new(pending()).wait(cancel.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    cancel.cancel();
    assert!(matches!(
        wait.as_mut().poll(&mut cx),
        Poll::Ready(Err(CoreError::Cancelled))
    ));
}

#[tokio::test]
async fn pending_approval_does_not_poll_a_ready_decision_when_already_cancelled() {
    let cancel = CancellationToken::new();
    let (tx, rx) = oneshot::channel();
    tx.send(ApprovalDecision::AllowOnce).unwrap();
    let polled = Arc::new(AtomicBool::new(false));
    let was_polled = polled.clone();
    let pending = PendingApproval::new(async move {
        was_polled.store(true, Ordering::Relaxed);
        Ok(rx.await.unwrap())
    });
    cancel.cancel();
    assert!(matches!(
        pending.wait(cancel).await,
        Err(CoreError::Cancelled)
    ));
    assert!(!polled.load(Ordering::Relaxed));
}

#[tokio::test]
async fn pending_approval_preserves_errors_from_a_custom_future() {
    let (tx, rx) = oneshot::channel();
    drop(tx);
    let pending = PendingApproval::new(async move {
        rx.await
            .map_err(|_| CoreError::Approval("approval channel closed".into()))
    });
    assert!(matches!(
        pending.wait(CancellationToken::new()).await,
        Err(CoreError::Approval(message)) if message == "approval channel closed"
    ));
}

fn preview(summary: &str) -> ToolPreview {
    ToolPreview {
        summary: summary.into(),
        detail: None,
        cwd: None,
        file_path: None,
    }
}

struct ExampleTool;

#[async_trait]
impl Tool for ExampleTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "example".into(),
            description: "Return the input text".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        _cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let text = args
            .as_str()
            .ok_or_else(|| ToolError::InvalidArguments("expected text".into()))?
            .to_owned();
        Ok(PreparedToolCall::new(
            preview(&text),
            ToolAction::Modify {
                path: ctx.workspace_root.join("example"),
            },
            move |cancel| async move {
                if cancel.is_cancelled() {
                    return Err(ToolError::Cancelled);
                }
                Ok(ToolOutput {
                    content: text,
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}

#[tokio::test]
async fn prepared_call_executes_with_owned_validated_input() {
    let tool: Arc<dyn Tool> = Arc::new(ExampleTool);
    let ctx = ToolContext {
        workspace_root: "/workspace".into(),
        ..ToolContext::default()
    };
    assert_eq!(tool.spec().name, "example");
    assert!(matches!(
        tool.prepare(&ctx, json!(42), CancellationToken::new())
            .await,
        Err(ToolError::InvalidArguments(_))
    ));
    let prepared = tool
        .prepare(&ctx, json!("text"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(prepared.preview(), &preview("text"));
    assert_eq!(
        prepared.action(),
        &ToolAction::Modify {
            path: ctx.workspace_root.join("example")
        }
    );
    assert_eq!(
        prepared.execute(CancellationToken::new()).await.unwrap(),
        ToolOutput {
            content: "text".into(),
            truncated: false,
            original_bytes: None
        }
    );
}

fn assert_duplicate_approval(gate: &dyn ApprovalGate, request: &ApprovalRequest) {
    assert!(matches!(
        gate.request(request.clone()),
        Err(CoreError::Approval(message)) if message == "duplicate approval id: approval"
    ));
}

fn assert_approval_unregistered(gate: &dyn ApprovalGate, request: &ApprovalRequest) {
    // A late resolve can remove a stale registration even when delivery fails.
    drop(
        gate.request(request.clone())
            .expect("approval should be unregistered"),
    );
    assert!(!gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
}

struct BoundaryModel;

#[async_trait]
impl ModelProvider for BoundaryModel {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "boundary"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let (tx, rx) = mpsc::channel(2);
        let stop_reason = match request.messages.last() {
            Some(felo_core::ChatMessage::User { .. }) => {
                tx.try_send(Ok(ModelEvent::ToolCallComplete(ProposedToolCall {
                    id: "call".into(),
                    name: "boundary".into(),
                    arguments: json!({}),
                })))
                .unwrap();
                StopReason::ToolUse
            }
            Some(felo_core::ChatMessage::ToolResult { .. }) => StopReason::EndTurn,
            other => panic!("unexpected model input: {other:?}"),
        };
        tx.try_send(Ok(ModelEvent::Done { stop_reason })).unwrap();
        Ok(rx)
    }
}

struct BoundaryTool(ToolAction);

#[async_trait]
impl Tool for BoundaryTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "boundary".into(),
            description: "Propose the exact action supplied by the test".into(),
            input_schema: json!({"type": "object"}),
        }
    }

    async fn prepare(
        &self,
        _: &ToolContext,
        _: Value,
        _: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        Ok(PreparedToolCall::new(
            preview("boundary"),
            self.0.clone(),
            |_| async {
                Ok(ToolOutput {
                    content: "executed".into(),
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}

#[derive(Default)]
struct RecordingGate(Mutex<Vec<ApprovalRequest>>);

impl ApprovalGate for RecordingGate {
    fn request(&self, request: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        self.0.lock().unwrap().push(request);
        Ok(PendingApproval::immediate(ApprovalDecision::Deny {
            reason: None,
        }))
    }
}

async fn assert_workspace_permission(root: &Path, action: ToolAction, asks: bool) {
    let gate = Arc::new(RecordingGate::default());
    let tool: Arc<dyn Tool> = Arc::new(BoundaryTool(action.clone()));
    let handle = Harness::builder(
        Arc::new(BoundaryModel),
        Arc::new(InMemorySessionStore::new()),
    )
    .tools(Arc::new(StaticToolProvider::from_tools([tool])))
    .approval_gate(gate.clone())
    .spawn(&Handle::current());
    let session = handle
        .create_session(root.to_str().unwrap(), "boundary", "boundary")
        .await
        .unwrap();
    let (_, mut events) = handle.subscribe(&session.id).await.unwrap();
    handle
        .send(Command::Submit {
            command_id: "submit".into(),
            session_id: session.id,
            mode: Default::default(),
            text: "Run boundary tool".into(),
        })
        .await
        .unwrap();
    let outcome = timeout(Duration::from_secs(5), async {
        let mut outcome = None;
        loop {
            match events.recv().await.unwrap().payload {
                Event::ToolCallUpdated {
                    status: ToolCallStatus::Finished { outcome: result },
                    ..
                } => {
                    assert!(outcome.replace(result).is_none());
                }
                Event::TurnFinished { outcome: turn } => {
                    assert_eq!(turn, TurnOutcome::Completed);
                    break outcome.expect("missing tool result");
                }
                Event::ErrorRaised { error, .. } => panic!("unexpected error: {error:?}"),
                _ => {}
            }
        }
    })
    .await
    .expect("boundary turn did not finish");
    handle.shutdown().await.unwrap();

    let requests = gate.0.lock().unwrap();
    assert_eq!(requests.len(), usize::from(asks), "{action:?} in {root:?}");
    if asks {
        assert_eq!(requests[0].tool_call_id.as_str(), "call");
        assert_eq!(outcome, ToolCallOutcome::Denied { reason: None });
    } else {
        assert!(
            matches!(outcome, ToolCallOutcome::Succeeded { output } if output.content == "executed")
        );
    }
}

#[tokio::test]
async fn reads_require_normalized_workspace_containment() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("virtual-workspace");
    for path in [root.join("file"), root.join("missing/../file")] {
        assert_workspace_permission(&root, ToolAction::Read { path }, false).await;
    }
    for path in [
        temp.path().join("outside"),
        root.join("../outside"),
        temp.path().join("virtual-workspace-other/file"),
    ] {
        assert_workspace_permission(&root, ToolAction::Read { path }, true).await;
    }
    assert_workspace_permission(
        Path::new("missing/relative/root"),
        ToolAction::Read {
            path: root.join("file"),
        },
        true,
    )
    .await;
}

#[tokio::test]
async fn relative_read_target_asks_even_if_it_exists_in_the_current_directory() {
    let root = std::env::current_dir().unwrap();
    let path = PathBuf::from("Cargo.toml");
    assert!(path.is_file());
    assert_workspace_permission(&root, ToolAction::Read { path }, true).await;
    assert_workspace_permission(
        Path::new("."),
        ToolAction::Read {
            path: root.join("Cargo.toml"),
        },
        false,
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_use_their_real_workspace_location() {
    use std::{fs, os::unix::fs::symlink};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    let alias = temp.path().join("alias");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(root.join("file"), "inside").unwrap();
    fs::write(outside.join("file"), "outside").unwrap();
    symlink(&outside, root.join("escape")).unwrap();
    symlink(&root, &alias).unwrap();
    symlink(outside.join("missing"), root.join("dangling")).unwrap();

    assert_workspace_permission(
        &alias,
        ToolAction::Read {
            path: root.join("file"),
        },
        false,
    )
    .await;
    for path in [
        root.join("escape/file"),
        root.join("escape/missing/file"),
        root.join("dangling/file"),
    ] {
        assert_workspace_permission(&root, ToolAction::Read { path }, true).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn virtual_workspace_under_a_symlinked_parent_allows_reads() {
    let temp = tempfile::tempdir().unwrap();
    let alias = temp.path().join("alias");
    let real = temp.path().join("real");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    let root = alias.join("virtual-ws");

    assert_workspace_permission(
        &root,
        ToolAction::Read {
            path: root.join("file"),
        },
        false,
    )
    .await;
}

#[tokio::test]
async fn writes_and_shell_always_ask() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    for path in [root.join("file"), temp.path().join("outside")] {
        for action in [
            ToolAction::Create { path: path.clone() },
            ToolAction::Modify { path },
        ] {
            assert_workspace_permission(&root, action, true).await;
        }
    }
    assert_workspace_permission(
        &root,
        ToolAction::Shell {
            cwd: root.clone(),
            command: "pwd".into(),
        },
        true,
    )
    .await;
}
