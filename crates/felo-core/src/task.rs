//! Session-scoped task requests and the process supervisor's control boundary.

use std::path::PathBuf;

use async_trait::async_trait;
use felo_protocol::{
    BackgroundStartReason, BackgroundTaskStatus, ItemId, SessionId, TaskId, ToolOutput, TurnId,
};
use tokio::sync::{mpsc, oneshot, watch};

use crate::{CoreError, JournalEntry};
use felo_protocol::Event;

/// Controls processes owned by an external supervisor.
#[async_trait]
pub trait BackgroundTaskManager: Send + Sync {
    /// Signals cancellation without waiting for process cleanup.
    fn stop(&self, task_id: &TaskId);

    /// Stops and waits for every managed process group.
    async fn shutdown(&self);
}

#[derive(Default)]
pub(crate) struct NoopBackgroundTaskManager;

#[async_trait]
impl BackgroundTaskManager for NoopBackgroundTaskManager {
    fn stop(&self, _task_id: &TaskId) {}

    async fn shutdown(&self) {}
}

/// Sent once a confirmed task has exited and closed its logs.
pub struct TaskCompletionEvent {
    pub session_id: SessionId,
    pub task_id: TaskId,
    pub status: BackgroundTaskStatus,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub finished_at_ms: i64,
    pub output_summary: Option<TaskOutputSummary>,
}

/// Bounded log excerpt carried only by the completion report.
pub struct TaskOutputSummary {
    pub content: String,
    pub truncated: bool,
}

pub type TaskEventSender = mpsc::UnboundedSender<TaskCompletionEvent>;

/// A process awaiting the actor's decision to commit its task registration.
pub struct StartedBackgroundTask {
    pub task_id: TaskId,
    pub command_summary: String,
    pub cwd: String,
    pub log_path: PathBuf,
    pub reason: BackgroundStartReason,
    pub started_at_ms: i64,
    pub confirm: oneshot::Sender<bool>,
}

pub enum ToolExecution {
    Output(ToolOutput),
    Background {
        output: ToolOutput,
        task: StartedBackgroundTask,
    },
}

#[derive(Debug)]
pub struct TaskLookup {
    pub status: BackgroundTaskStatus,
    pub log_path: PathBuf,
    pub command_summary: String,
    pub cwd: String,
}

#[derive(Debug, Clone)]
pub struct TaskTerminal {
    pub status: BackgroundTaskStatus,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub finished_at_ms: i64,
}

#[derive(Debug)]
pub enum TaskStopResponse {
    NotFound,
    AlreadyFinished(BackgroundTaskStatus),
    Stopping(watch::Receiver<Option<TaskTerminal>>),
}

/// Queries and stops tasks owned by the session of the current turn.
#[derive(Debug, Clone)]
pub struct SessionTaskHandle {
    pub(crate) session_id: SessionId,
    pub(crate) tx: mpsc::UnboundedSender<InternalTaskRequest>,
}

impl SessionTaskHandle {
    pub async fn lookup(&self, task_id: &TaskId) -> Result<Option<TaskLookup>, CoreError> {
        self.request(|reply| InternalTaskRequest::Lookup {
            session_id: self.session_id.clone(),
            task_id: task_id.clone(),
            reply,
        })
        .await
    }

    pub async fn stop(&self, task_id: &TaskId) -> Result<TaskStopResponse, CoreError> {
        self.request(|reply| InternalTaskRequest::Stop {
            session_id: self.session_id.clone(),
            task_id: task_id.clone(),
            reply,
        })
        .await
    }

    pub(crate) async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T, CoreError>>) -> InternalTaskRequest,
    ) -> Result<T, CoreError> {
        let (reply, result) = oneshot::channel();
        self.tx
            .send(build(reply))
            .map_err(|_| CoreError::HarnessClosed)?;
        result.await.map_err(|_| CoreError::HarnessClosed)?
    }
}

pub(crate) enum InternalTaskRequest {
    Lookup {
        session_id: SessionId,
        task_id: TaskId,
        reply: oneshot::Sender<Result<Option<TaskLookup>, CoreError>>,
    },
    Stop {
        session_id: SessionId,
        task_id: TaskId,
        reply: oneshot::Sender<Result<TaskStopResponse, CoreError>>,
    },
    Register(Box<TaskRegistration>),
}

pub(crate) struct TaskRegistration {
    pub(crate) session_id: SessionId,
    pub(crate) turn_id: TurnId,
    pub(crate) item_id: ItemId,
    pub(crate) entries: Vec<JournalEntry>,
    pub(crate) events: Vec<Event>,
    pub(crate) task: StartedBackgroundTask,
    pub(crate) reply: oneshot::Sender<Result<(), CoreError>>,
}

pub(crate) fn is_active(status: BackgroundTaskStatus) -> bool {
    matches!(
        status,
        BackgroundTaskStatus::Running | BackgroundTaskStatus::Stopping
    )
}
