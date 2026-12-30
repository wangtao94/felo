//! Configures shell process ownership and background admission.

use std::path::PathBuf;

use async_trait::async_trait;
use felo_core::{BackgroundTaskManager, TaskEventSender, ToolError, ToolExecution};
use felo_protocol::{SessionId, TaskId};
use tokio_util::sync::CancellationToken;

use super::ShellRequest;

#[cfg(unix)]
mod managed;

/// Limits for admitted background tasks and rolling log segments.
#[derive(Debug, Clone, Copy)]
pub struct BackgroundShellConfig {
    pub max_tasks_per_session: usize,
    pub max_tasks_global: usize,
    pub segment_bytes: usize,
}

impl Default for BackgroundShellConfig {
    fn default() -> Self {
        Self {
            max_tasks_per_session: 8,
            max_tasks_global: 32,
            segment_bytes: 4 * 1024 * 1024,
        }
    }
}

/// Owns process groups and their log writers across turn boundaries.
pub struct ShellTaskSupervisor {
    #[cfg(unix)]
    inner: std::sync::Arc<managed::Supervisor>,
}

impl ShellTaskSupervisor {
    pub fn new(
        log_root: PathBuf,
        config: BackgroundShellConfig,
        event_tx: TaskEventSender,
    ) -> Self {
        #[cfg(unix)]
        return Self {
            inner: managed::Supervisor::new(log_root, config, event_tx).into(),
        };
        #[cfg(not(unix))]
        {
            let _ = (log_root, config, event_tx);
            Self {}
        }
    }

    pub(super) async fn execute(
        &self,
        request: ShellRequest,
        session_id: SessionId,
        command_summary: String,
        background: bool,
        max_display_bytes: usize,
        cancel: CancellationToken,
    ) -> Result<ToolExecution, ToolError> {
        #[cfg(unix)]
        return self
            .inner
            .execute(
                request,
                session_id,
                command_summary,
                background,
                max_display_bytes,
                cancel,
            )
            .await;
        #[cfg(not(unix))]
        {
            let _ = (
                request,
                session_id,
                command_summary,
                background,
                max_display_bytes,
                cancel,
            );
            Err(ToolError::ExecutionFailed(
                "managed shell is not supported on this platform yet".into(),
            ))
        }
    }
}

#[async_trait]
impl BackgroundTaskManager for ShellTaskSupervisor {
    fn stop(&self, task_id: &TaskId) {
        #[cfg(unix)]
        self.inner.stop(task_id);
        #[cfg(not(unix))]
        let _ = task_id;
    }

    async fn shutdown(&self) {
        #[cfg(unix)]
        self.inner.shutdown().await;
    }
}
