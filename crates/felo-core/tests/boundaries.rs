use std::sync::Arc;

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, ContextBuilder, CoreError, ModelProvider, PreparedToolCall, ProviderError,
    SessionStore, Tool, ToolContext, ToolError, ToolProvider, ToolSpec, YoloApproveGate,
    felo_protocol::{
        ApprovalDecision, ApprovalRequest, ErrorInfo, ToolCallOutcome, ToolOutput, ToolPreview,
    },
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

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
            ToolError::PathOutOfBounds("outside workspace".into()),
            "path_out_of_bounds",
            "outside workspace",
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

#[tokio::test]
async fn yolo_gate_allows_once_unless_already_cancelled() {
    let request = ApprovalRequest {
        approval_id: "approval".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        tool_call_id: "call".into(),
        tool_name: "example".into(),
        preview: preview("example"),
    };
    let cancel = CancellationToken::new();
    assert_eq!(
        YoloApproveGate
            .request(request.clone(), cancel.clone())
            .await
            .unwrap(),
        ApprovalDecision::AllowOnce
    );
    cancel.cancel();
    assert!(matches!(
        YoloApproveGate.request(request, cancel).await,
        Err(CoreError::Cancelled)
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
            description: "返回传入的文本".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        _ctx: &ToolContext,
        args: Value,
    ) -> Result<PreparedToolCall, ToolError> {
        let text = args
            .as_str()
            .ok_or_else(|| ToolError::InvalidArguments("expected text".into()))?
            .to_owned();
        Ok(PreparedToolCall::new(
            preview(&text),
            true,
            move |cancel| async move {
                if cancel.is_cancelled() {
                    return Err(ToolError::ExecutionFailed("example cancelled".into()));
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
        tool.prepare(&ctx, json!(42)).await,
        Err(ToolError::InvalidArguments(_))
    ));
    let prepared = tool.prepare(&ctx, json!("text")).await.unwrap();
    assert_eq!(prepared.preview(), &preview("text"));
    assert!(prepared.needs_approval());
    assert_eq!(
        prepared.execute(CancellationToken::new()).await.unwrap(),
        ToolOutput {
            content: "text".into(),
            truncated: false,
            original_bytes: None
        }
    );
}
