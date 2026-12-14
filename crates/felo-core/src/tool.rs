//! 将参数校验、审批预览与工具执行划分为两个阶段。

use std::{future::Future, path::PathBuf, pin::Pin};

use async_trait::async_trait;
use felo_protocol::{ToolOutput, ToolPreview};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::error::ToolError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Debug, Clone)]
pub struct ToolContext {
    pub workspace_root: PathBuf,
}

type ToolFuture = Pin<Box<dyn Future<Output = Result<ToolOutput, ToolError>> + Send>>;
type ToolExecutor = Box<dyn FnOnce(CancellationToken) -> ToolFuture + Send>;

/// 执行入口仅存在于准备产物上，`FnOnce` 消费产物以防重复执行。
/// 写入时的 SHA-256 乐观锁等内部凭证由闭包持有，协议只传递展示用预览。
pub struct PreparedToolCall {
    pub preview: ToolPreview,
    pub needs_approval: bool,
    executor: ToolExecutor,
}

impl PreparedToolCall {
    pub fn new<F, Fut>(preview: ToolPreview, needs_approval: bool, executor: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Result<ToolOutput, ToolError>> + Send + 'static,
    {
        Self {
            preview,
            needs_approval,
            executor: Box::new(move |cancel| Box::pin(executor(cancel))),
        }
    }

    pub async fn execute(self, cancel: CancellationToken) -> Result<ToolOutput, ToolError> {
        (self.executor)(cancel).await
    }
}

/// 声明工具契约，并将校验通过的参数绑定到一次性执行产物。
#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn prepare(&self, ctx: &ToolContext, args: Value) -> Result<PreparedToolCall, ToolError>;
}
