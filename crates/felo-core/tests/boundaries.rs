use std::{
    collections::BTreeSet,
    future::{Future, pending},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
};

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, ContextBuilder, CoreError, InteractiveApprovalGate, ModelProvider,
    PendingApproval, PreparedToolCall, ProviderError, SessionStore, Tool, ToolAction, ToolContext,
    ToolError, ToolProvider, ToolSpec, YoloApproveGate,
    felo_protocol::{
        ApprovalDecision, ApprovalRequest, ErrorInfo, ToolCallOutcome, ToolOutput, ToolPreview,
    },
};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[test]
fn crate_dependencies_follow_workspace_boundaries() {
    let output = Command::new(env!("CARGO"))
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
        YoloApproveGate
            .request(request.clone())
            .unwrap()
            .wait(cancel.clone())
            .await
            .unwrap(),
        ApprovalDecision::AllowOnce
    );
    cancel.cancel();
    assert!(matches!(
        YoloApproveGate
            .request(request.clone())
            .unwrap()
            .wait(cancel)
            .await,
        Err(CoreError::Cancelled)
    ));
    assert!(!YoloApproveGate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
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
        assert_eq!(gate.pending_count(), 1);
        assert!(matches!(
            dyn_gate.request(request.clone()),
            Err(CoreError::Approval(message)) if message == "duplicate approval id: approval"
        ));
        assert!(dyn_gate.resolve(&request.approval_id, decision.clone()));
        assert!(!dyn_gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
        assert_eq!(
            pending.wait(CancellationToken::new()).await.unwrap(),
            decision
        );
        assert_eq!(gate.pending_count(), 0);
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
    assert_eq!(gate.pending_count(), 0);
    assert!(!gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));

    let pending = gate.request(request.clone()).unwrap();
    assert_eq!(gate.pending_count(), 1);
    drop(pending);
    assert_eq!(gate.pending_count(), 0);

    let resolved = gate.request(request.clone()).unwrap();
    assert!(gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
    let replacement = gate.request(request).unwrap();
    drop(resolved);
    assert_eq!(gate.pending_count(), 1);
    drop(replacement);
    assert_eq!(gate.pending_count(), 0);
}

#[test]
fn interactive_gate_unregisters_when_unpolled_wait_is_dropped() {
    let gate = InteractiveApprovalGate::new();
    let pending = gate.request(approval_request()).unwrap();
    let wait = pending.wait(CancellationToken::new());
    assert_eq!(gate.pending_count(), 1);
    drop(wait);
    assert_eq!(gate.pending_count(), 0);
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
