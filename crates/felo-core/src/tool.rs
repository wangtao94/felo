//! 将参数校验、审批预览与工具执行划分为两个阶段。

use std::{collections::BTreeMap, future::Future, path::PathBuf, pin::Pin, sync::Arc};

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

/// 供内核裁决权限的动作意图，独立于展示用预览。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolAction {
    Read { path: PathBuf },
    Create { path: PathBuf },
    Modify { path: PathBuf },
    Shell { cwd: PathBuf, command: String },
}

type ToolFuture = Pin<Box<dyn Future<Output = Result<ToolOutput, ToolError>> + Send>>;
type ToolExecutor = Box<dyn FnOnce(CancellationToken) -> ToolFuture + Send>;

/// 执行入口仅存在于准备产物上，`FnOnce` 消费产物以防重复执行。
/// 写入时的 SHA-256 乐观锁等内部凭证由闭包持有，协议只传递展示用预览。
pub struct PreparedToolCall {
    preview: ToolPreview,
    action: ToolAction,
    executor: ToolExecutor,
}

impl PreparedToolCall {
    pub fn new<F, Fut>(preview: ToolPreview, action: ToolAction, executor: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Result<ToolOutput, ToolError>> + Send + 'static,
    {
        Self {
            preview,
            action,
            executor: Box::new(move |cancel| Box::pin(executor(cancel))),
        }
    }

    pub fn preview(&self) -> &ToolPreview {
        &self.preview
    }

    pub fn action(&self) -> &ToolAction {
        &self.action
    }

    pub async fn execute(self, cancel: CancellationToken) -> Result<ToolOutput, ToolError> {
        (self.executor)(cancel).await
    }
}

/// 声明工具契约，并将校验通过的参数绑定到一次性执行产物。
#[async_trait]
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError>;
}

/// 向回合提供可调用工具和模型所需的工具定义。
pub trait ToolProvider: Send + Sync {
    fn get(&self, name: &str) -> Option<Arc<dyn Tool>>;
    fn specs(&self) -> Vec<ToolSpec>;
}

#[derive(Default)]
pub struct StaticToolProvider {
    tools: BTreeMap<String, Arc<dyn Tool>>,
}

impl StaticToolProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_tools(tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> Self {
        let mut provider = Self::new();
        for tool in tools {
            provider.register(tool);
        }
        provider
    }

    pub fn register(&mut self, tool: Arc<dyn Tool>) -> &mut Self {
        self.tools.insert(tool.spec().name, tool);
        self
    }
}

impl ToolProvider for StaticToolProvider {
    fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }

    fn specs(&self) -> Vec<ToolSpec> {
        self.tools.values().map(|tool| tool.spec()).collect()
    }
}
