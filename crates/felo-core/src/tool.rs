//! Separates argument validation and approval previews from tool execution.

use std::{collections::BTreeMap, future::Future, path::PathBuf, pin::Pin, sync::Arc};

use async_trait::async_trait;
use felo_protocol::{SessionId, TaskId, ToolOutput, ToolPreview};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{SessionTaskHandle, ToolError, ToolExecution};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Debug, Clone, Default)]
pub struct ToolContext {
    pub workspace_root: PathBuf,
    pub session_id: Option<SessionId>,
    pub tasks: Option<SessionTaskHandle>,
}

/// Action intent used for permission checks, independent of the displayed preview.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolAction {
    Read { path: PathBuf },
    Create { path: PathBuf },
    Modify { path: PathBuf },
    ReadTaskOutput { task_id: TaskId },
    StopTask { task_id: TaskId },
    Shell { cwd: PathBuf, command: String },
}

type ToolFuture = Pin<Box<dyn Future<Output = Result<ToolExecution, ToolError>> + Send>>;
type ToolExecutor = Box<dyn FnOnce(CancellationToken) -> ToolFuture + Send>;

/// Only a prepared call can execute. Its `FnOnce` closure prevents repeated execution.
/// Execution credentials such as SHA-256 fingerprints stay in the closure.
/// The protocol carries only the display preview.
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
        Self::new_background(preview, action, move |cancel| async move {
            executor(cancel).await.map(ToolExecution::Output)
        })
    }

    /// Prepares an execution that may hand a running process to the session.
    pub fn new_background<F, Fut>(preview: ToolPreview, action: ToolAction, executor: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Result<ToolExecution, ToolError>> + Send + 'static,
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
        match self.execute_with_background(cancel).await? {
            ToolExecution::Output(output) => Ok(output),
            ToolExecution::Background { task, .. } => {
                let _ = task.confirm.send(false);
                Err(ToolError::ExecutionFailed(
                    "background task registration requires a harness turn".into(),
                ))
            }
        }
    }

    pub(crate) async fn execute_with_background(
        self,
        cancel: CancellationToken,
    ) -> Result<ToolExecution, ToolError> {
        (self.executor)(cancel).await
    }
}

/// Defines a tool and binds validated arguments to a single-use prepared call.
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

/// Supplies callable tools for the turn and their definitions for the model.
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
