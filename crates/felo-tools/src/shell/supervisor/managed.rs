//! Supervises the foreground decision, registration handshake, and final report.

use std::{
    collections::HashMap,
    future::pending,
    path::{Component, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use felo_core::{
    StartedBackgroundTask, TaskCompletionEvent, TaskEventSender, ToolError, ToolExecution,
};
use felo_protocol::{BackgroundStartReason, BackgroundTaskStatus, SessionId, TaskId, ToolOutput};
use serde_json::json;
use tokio::{
    sync::oneshot,
    task::spawn_blocking,
    time::{Instant, sleep_until},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{BackgroundShellConfig, ShellRequest};
use crate::shell::{
    ShellExecution, ShellExitStatus, format_execution,
    log::{RollingLog, remove_rolling_log, summarize_rolling_log},
    unix::{
        execution_error,
        managed::{ManagedProcess, ProcessEnd},
    },
};

type ExecutionReply = oneshot::Sender<Result<ToolExecution, ToolError>>;

pub(super) struct Supervisor {
    log_root: PathBuf,
    config: BackgroundShellConfig,
    event_tx: TaskEventSender,
    state: Mutex<State>,
    tracker: TaskTracker,
}

#[derive(Default)]
struct State {
    closed: bool,
    processes: HashMap<TaskId, ProcessSlot>,
}

struct ProcessSlot {
    session: SessionId,
    stop: CancellationToken,
    background: bool,
}

struct Run {
    supervisor: Arc<Supervisor>,
    session_id: SessionId,
    task_id: TaskId,
    command_summary: String,
    cwd: String,
    log_path: PathBuf,
    stop: CancellationToken,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.supervisor
            .state
            .lock()
            .expect("task registry lock")
            .processes
            .remove(&self.task_id);
    }
}

impl Supervisor {
    pub(super) fn new(
        log_root: PathBuf,
        config: BackgroundShellConfig,
        event_tx: TaskEventSender,
    ) -> Self {
        Self {
            log_root,
            config,
            event_tx,
            state: Mutex::default(),
            tracker: TaskTracker::new(),
        }
    }

    pub(super) fn stop(&self, task_id: &TaskId) {
        let stop = self
            .state
            .lock()
            .expect("task registry lock")
            .processes
            .get(task_id)
            .map(|slot| slot.stop.clone());
        if let Some(stop) = stop {
            stop.cancel();
        }
    }

    pub(super) async fn shutdown(&self) {
        let stops: Vec<_> = {
            let mut state = self.state.lock().expect("task registry lock");
            state.closed = true;
            self.tracker.close();
            state
                .processes
                .values()
                .map(|slot| slot.stop.clone())
                .collect()
        };
        for stop in stops {
            stop.cancel();
        }
        self.tracker.wait().await;
    }

    pub(super) async fn execute(
        self: &Arc<Self>,
        request: ShellRequest,
        session_id: SessionId,
        command_summary: String,
        background: bool,
        max_display_bytes: usize,
        cancel: CancellationToken,
    ) -> Result<ToolExecution, ToolError> {
        if cancel.is_cancelled() {
            return Err(ToolError::Cancelled);
        }
        if self.config.segment_bytes == 0 {
            return Err(execution_error(
                "configure task logs",
                "segment_bytes must be positive",
            ));
        }
        let session_path = std::path::Path::new(session_id.as_str());
        if !matches!(session_path.components().next(), Some(Component::Normal(name)) if name == session_path.as_os_str())
        {
            return Err(execution_error("configure task logs", "invalid session ID"));
        }

        let task_id = TaskId::from(Uuid::new_v4().to_string());
        let log_path = self
            .log_root
            .join("sessions")
            .join(session_path)
            .join("tasks")
            .join(format!("{task_id}.log"));
        let stop = CancellationToken::new();
        let (reply, result) = oneshot::channel();
        let job = {
            let mut state = self.state.lock().expect("task registry lock");
            if state.closed {
                return Err(ToolError::Cancelled);
            }
            if background {
                self.check_capacity(&state, &session_id)?;
            }
            state.processes.insert(
                task_id.clone(),
                ProcessSlot {
                    session: session_id.clone(),
                    stop: stop.clone(),
                    background,
                },
            );
            let run = Run {
                supervisor: self.clone(),
                session_id,
                task_id,
                command_summary,
                cwd: request.cwd.to_string_lossy().into_owned(),
                log_path,
                stop,
            };
            self.tracker.track_future(run.execute(
                request,
                background,
                max_display_bytes,
                cancel,
                reply,
            ))
        };
        tokio::spawn(job);
        result
            .await
            .map_err(|error| execution_error("join shell supervisor", error))?
    }

    fn check_capacity(&self, state: &State, session_id: &SessionId) -> Result<(), ToolError> {
        let active = || state.processes.values().filter(|slot| slot.background);
        if active().count() >= self.config.max_tasks_global
            || active().filter(|slot| &slot.session == session_id).count()
                >= self.config.max_tasks_per_session
        {
            return Err(execution_error(
                "start background task",
                "background task capacity reached",
            ));
        }
        Ok(())
    }
}

impl Run {
    async fn execute(
        self,
        request: ShellRequest,
        background: bool,
        max_display_bytes: usize,
        cancel: CancellationToken,
        mut reply: ExecutionReply,
    ) {
        let (process, started_at_ms) = match self.spawn(&request, &cancel).await {
            Ok(started) => started,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        let deadline = Instant::now() + request.timeout;
        let mut reason = BackgroundStartReason::Explicit;
        if !background {
            let end = tokio::select! {
                biased;
                () = foreground_cancel(&cancel, &self.stop, &mut reply) => Some(ProcessEnd::Stopped),
                exit = process.wait_for_exit() => Some(exit.into()),
                () = sleep_until(deadline) => match process.exited() {
                    Ok(true) => Some(ProcessEnd::Exited),
                    Ok(false) => None,
                    Err(error) => Some(ProcessEnd::Failed(error)),
                },
            };
            let end = end.or_else(|| {
                if cancel.is_cancelled() || self.stop.is_cancelled() || reply.is_closed() {
                    return Some(ProcessEnd::Stopped);
                }
                self.promote().err().map(ProcessEnd::Failed)
            });
            if let Some(end) = end {
                let result = process
                    .settle(end, foreground_cancel(&cancel, &self.stop, &mut reply))
                    .await;
                let removed = self.remove_log().await;
                let result = result.and_then(|result| {
                    removed?;
                    let execution = if result.stopped {
                        ShellExecution::Cancelled
                    } else {
                        ShellExecution::Completed {
                            status: result.status,
                            stdout: result.stdout,
                            stderr: result.stderr,
                            drain_incomplete: result.drain_incomplete,
                        }
                    };
                    format_execution(execution, max_display_bytes).map(ToolExecution::Output)
                });
                let _ = reply.send(result);
                return;
            }
            reason = BackgroundStartReason::ForegroundTimeout;
        } else if cancel.is_cancelled() || self.stop.is_cancelled() || reply.is_closed() {
            let result = process.settle(ProcessEnd::Stopped, pending()).await;
            let removed = self.remove_log().await;
            let _ = reply.send(result.and(removed).and(Err(ToolError::Cancelled)));
            return;
        }
        self.execute_background(process, reply, reason, started_at_ms)
            .await;
    }

    async fn spawn(
        &self,
        request: &ShellRequest,
        cancel: &CancellationToken,
    ) -> Result<(ManagedProcess, i64), ToolError> {
        let started = now_ms()?;
        let log = RollingLog::create(self.log_path.clone(), self.supervisor.config.segment_bytes)
            .await
            .map_err(|error| execution_error("create task log", error))?;
        let process = if cancel.is_cancelled() || self.stop.is_cancelled() {
            drop(log);
            Err(ToolError::Cancelled)
        } else {
            ManagedProcess::spawn(request, log)
        };
        match process {
            Ok(process) => Ok((process, started)),
            Err(error) => {
                self.remove_log().await?;
                Err(error)
            }
        }
    }

    fn promote(&self) -> Result<(), ToolError> {
        let mut state = self.supervisor.state.lock().expect("task registry lock");
        if state.closed {
            return Err(ToolError::Cancelled);
        }
        self.supervisor.check_capacity(&state, &self.session_id)?;
        state
            .processes
            .get_mut(&self.task_id)
            .expect("owned process has a slot")
            .background = true;
        Ok(())
    }

    async fn execute_background(
        self,
        process: ManagedProcess,
        reply: ExecutionReply,
        reason: BackgroundStartReason,
        started_at_ms: i64,
    ) {
        let (confirm, decision) = oneshot::channel();
        let output = json!({"task_id":self.task_id, "status": BackgroundTaskStatus::Running, "reason":reason});
        let _ = reply.send(Ok(ToolExecution::Background {
            output: ToolOutput {
                content: output.to_string(),
                truncated: false,
                original_bytes: None,
            },
            task: StartedBackgroundTask {
                task_id: self.task_id.clone(),
                command_summary: self.command_summary.clone(),
                cwd: self.cwd.clone(),
                log_path: self.log_path.clone(),
                reason,
                started_at_ms,
                confirm,
            },
        }));

        let mut confirmation = Confirmation::Pending(decision);
        let end = tokio::select! {
            biased;
            () = background_cancel(&self.stop, &mut confirmation) => ProcessEnd::Stopped,
            result = process.wait_for_exit() => result.into(),
        };
        let result = process
            .settle(end, background_cancel(&self.stop, &mut confirmation))
            .await;
        let finished_at_ms = now_ms().unwrap_or(started_at_ms);
        if !confirmation.resolve().await {
            // The files never became visible to the session.
            let _ = self.remove_log().await;
            return;
        }
        let (status, exit_code, signal, output_summary) = match result {
            Ok(result) => {
                let (exit_code, signal) = match result.status {
                    ShellExitStatus::Code(code) => (Some(code), None),
                    ShellExitStatus::Signal(signal) => (None, Some(signal)),
                };
                let status = if result.stopped {
                    BackgroundTaskStatus::Stopped
                } else if exit_code == Some(0) && !result.drain_incomplete {
                    BackgroundTaskStatus::Completed
                } else {
                    BackgroundTaskStatus::Failed
                };
                let output_summary = if result.stopped {
                    None
                } else {
                    let path = self.log_path.clone();
                    spawn_blocking(move || summarize_rolling_log(&path))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .flatten()
                };
                (status, exit_code, signal, output_summary)
            }
            Err(_) => (BackgroundTaskStatus::Failed, None, None, None),
        };
        let event = TaskCompletionEvent {
            session_id: self.session_id.clone(),
            task_id: self.task_id.clone(),
            status,
            exit_code,
            signal,
            finished_at_ms,
            output_summary,
        };
        let event_tx = self.supervisor.event_tx.clone();
        // Capacity is free once the process and its logs have settled.
        drop(self);
        let _ = event_tx.send(event);
    }

    async fn remove_log(&self) -> Result<(), ToolError> {
        remove_rolling_log(&self.log_path)
            .await
            .map_err(|error| execution_error("remove unregistered task log", error))
    }
}

enum Confirmation {
    Pending(oneshot::Receiver<bool>),
    Accepted,
    Rejected,
}

impl Confirmation {
    async fn resolve(&mut self) -> bool {
        if let Self::Pending(decision) = self {
            *self = if decision.await == Ok(true) {
                Self::Accepted
            } else {
                Self::Rejected
            };
        }
        matches!(self, Self::Accepted)
    }

    async fn rejected(&mut self) {
        if self.resolve().await {
            pending().await
        }
    }
}

async fn background_cancel(stop: &CancellationToken, confirmation: &mut Confirmation) {
    tokio::select! {
        () = stop.cancelled() => {}
        () = confirmation.rejected() => {}
    }
}

async fn foreground_cancel(
    cancel: &CancellationToken,
    stop: &CancellationToken,
    reply: &mut ExecutionReply,
) {
    tokio::select! {
        () = cancel.cancelled() => {}
        () = stop.cancelled() => {}
        () = reply.closed() => {}
    }
}

fn now_ms() -> Result<i64, ToolError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| execution_error("read task clock", error))?;
    i64::try_from(elapsed.as_millis()).map_err(|error| execution_error("read task clock", error))
}
