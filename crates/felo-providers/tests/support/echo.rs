use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError, ToolSpec};
use felo_protocol::{ToolOutput, ToolPreview};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub(super) struct Echo;

#[async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "echo".into(),
            description: "回传输入".into(),
            input_schema: json!({"type":"object","properties":{"input":{"type":"string"}}}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        arguments: Value,
        _cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let input = arguments["input"].as_str().unwrap().to_owned();
        Ok(PreparedToolCall::new(
            ToolPreview {
                summary: "回传输入".into(),
                detail: None,
                cwd: None,
                file_path: None,
            },
            ToolAction::Read {
                path: ctx.workspace_root.join("echo"),
            },
            |_| async move {
                Ok(ToolOutput {
                    content: input,
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}
