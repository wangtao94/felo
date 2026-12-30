//! Owns task registration, transitions and recovery on the session actor.

use std::{collections::HashMap, path::PathBuf};

use felo_protocol::{BackgroundTaskStatus, ErrorInfo, TaskSummary};
use tokio::task::spawn_blocking;

use super::*;
use crate::{
    StartedBackgroundTask, TaskLookup, TaskTerminal,
    task::{TaskRegistration, is_active},
};

pub(super) struct RuntimeTask {
    summary: TaskSummary,
    log_path: PathBuf,
    wake_eligible: bool,
    stop_requested: bool,
    terminal_tx: Option<watch::Sender<Option<TaskTerminal>>>,
}

impl RuntimeTask {
    fn new(summary: TaskSummary, log_path: PathBuf, wake_eligible: bool) -> Self {
        Self {
            summary,
            log_path,
            wake_eligible,
            stop_requested: false,
            terminal_tx: None,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        is_active(self.summary.status)
    }
}

impl HarnessActor {
    pub(super) async fn handle_task_request(&mut self, request: InternalTaskRequest) {
        match request {
            InternalTaskRequest::Lookup {
                session_id,
                task_id,
                reply,
            } => {
                let task = self
                    .sessions
                    .get(&session_id)
                    .and_then(|runtime| runtime.background_tasks.get(&task_id))
                    .map(|task| TaskLookup {
                        status: task.summary.status,
                        log_path: task.log_path.clone(),
                        command_summary: task.summary.command_summary.clone(),
                        cwd: task.summary.cwd.clone(),
                    });
                let _ = reply.send(Ok(task));
            }
            InternalTaskRequest::Stop {
                session_id,
                task_id,
                reply,
            } => {
                let _ = reply.send(Ok(self.stop_task(&session_id, &task_id)));
            }
            InternalTaskRequest::Register(request) => self.register_task(*request).await,
        }
    }

    async fn register_task(&mut self, request: TaskRegistration) {
        let TaskRegistration {
            session_id,
            turn_id,
            item_id,
            mut entries,
            events,
            task,
            reply,
        } = request;
        let StartedBackgroundTask {
            task_id,
            command_summary,
            cwd,
            log_path,
            reason,
            started_at_ms,
            confirm,
        } = task;
        let task = TaskSummary {
            id: task_id,
            origin_turn_id: turn_id,
            origin_item_id: item_id,
            command_summary,
            cwd,
            status: BackgroundTaskStatus::Running,
            started_at_ms,
            finished_at_ms: None,
            exit_code: None,
            signal: None,
            output_available: true,
        };
        let result = async {
            let running = self
                .running_turns
                .get(&session_id)
                .ok_or(CoreError::Cancelled)?;
            if running.turn_id != task.origin_turn_id
                || running.cancel.is_cancelled()
                || reply.is_closed()
            {
                return Err(CoreError::Cancelled);
            }
            let runtime = self
                .sessions
                .get_mut(&session_id)
                .expect("active turn has a session");
            if runtime.background_tasks.contains_key(&task.id) {
                return Err(CoreError::InvalidHistory(format!(
                    "duplicate background task {}",
                    task.id
                )));
            }
            entries.push(JournalEntry::BackgroundTaskStarted {
                task: task.clone(),
                log_path: log_path.clone(),
                reason,
            });
            // No actor command can interleave between the cancellation decision and registration.
            self.store.append_entries(&session_id, entries).await?;
            for event in events {
                runtime.publish_event(EventEnvelope {
                    session_id: session_id.clone(),
                    turn_id: Some(task.origin_turn_id.clone()),
                    stream_epoch: runtime.stream_epoch,
                    event_seq: 0,
                    payload: event,
                });
            }
            runtime.background_tasks.insert(
                task.id.clone(),
                RuntimeTask::new(task.clone(), log_path, running.has_user_input),
            );
            runtime.publish_session_event(session_id, Event::BackgroundTaskUpdated { task });
            Ok(())
        }
        .await;
        let _ = confirm.send(result.is_ok());
        let _ = reply.send(result);
    }

    pub(super) fn stop_task(
        &mut self,
        session_id: &SessionId,
        task_id: &TaskId,
    ) -> TaskStopResponse {
        let Some(runtime) = self.sessions.get_mut(session_id) else {
            return TaskStopResponse::NotFound;
        };
        let Some(task) = runtime.background_tasks.get_mut(task_id) else {
            return TaskStopResponse::NotFound;
        };
        match task.summary.status {
            BackgroundTaskStatus::Running => {
                task.summary.status = BackgroundTaskStatus::Stopping;
                task.stop_requested = true;
                let (tx, rx) = watch::channel(None);
                task.terminal_tx = Some(tx);
                let task = task.summary.clone();
                runtime.publish_session_event(
                    session_id.clone(),
                    Event::BackgroundTaskUpdated { task },
                );
                self.background_manager.stop(task_id);
                TaskStopResponse::Stopping(rx)
            }
            BackgroundTaskStatus::Stopping => TaskStopResponse::Stopping(
                task.terminal_tx
                    .as_ref()
                    .expect("stopping task has a terminal sender")
                    .subscribe(),
            ),
            status => TaskStopResponse::AlreadyFinished(status),
        }
    }

    pub(super) async fn finish_task(&mut self, event: TaskCompletionEvent, shutting_down: bool) {
        let Some(runtime) = self.sessions.get_mut(&event.session_id) else {
            return;
        };
        let Some(task) = runtime
            .background_tasks
            .get_mut(&event.task_id)
            .filter(|task| task.is_active())
        else {
            return;
        };
        let mut summary = task.summary.clone();
        summary.status = if task.stop_requested
            && (event.status != BackgroundTaskStatus::Failed
                || event.exit_code.is_some()
                || event.signal.is_some())
        {
            BackgroundTaskStatus::Stopped
        } else {
            event.status
        };
        summary.finished_at_ms = Some(event.finished_at_ms);
        summary.exit_code = event.exit_code;
        summary.signal = event.signal;
        let result = if is_active(summary.status) {
            Err(CoreError::InvalidHistory(format!(
                "non-terminal task report for {}",
                summary.id
            )))
        } else {
            self.store
                .append_entry(
                    &event.session_id,
                    JournalEntry::BackgroundTaskFinished {
                        task: summary.clone(),
                    },
                )
                .await
                .map(|_| ())
        };
        if let Err(error) = result {
            self.isolate_task_fault(event.session_id, error);
            return;
        }
        let can_wake = task.wake_eligible && !task.stop_requested;
        // Applying the terminal status also makes repeated reports ineligible.
        task.summary = summary.clone();
        let tx = task.terminal_tx.take();
        runtime.publish_session_event(
            event.session_id.clone(),
            Event::BackgroundTaskUpdated {
                task: summary.clone(),
            },
        );
        if let Some(tx) = tx {
            tx.send_replace(Some(TaskTerminal {
                status: summary.status,
                exit_code: summary.exit_code,
                signal: summary.signal,
                finished_at_ms: event.finished_at_ms,
            }));
        }

        if can_wake && !shutting_down && !runtime.queue_paused {
            let status = match summary.status {
                BackgroundTaskStatus::Completed => "completed",
                BackgroundTaskStatus::Failed => "failed",
                _ => return,
            };
            let exit_code = summary
                .exit_code
                .map_or_else(|| "none".into(), |code| code.to_string());
            let signal = summary
                .signal
                .map_or_else(|| "none".into(), |signal| signal.to_string());
            let mut text = format!(
                "task_id: {}\nstatus: {status}\nexit_code: {exit_code}\nsignal: {signal}\noutput_available: {}",
                summary.id, summary.output_available
            );
            if let Some(output) = event.output_summary {
                use std::fmt::Write as _;

                write!(
                    text,
                    "\noutput_summary (truncated: {}):\n{}",
                    output.truncated, output.content
                )
                .expect("writing to String succeeds");
                if output.truncated {
                    text.push_str("\nUse read_task_output to read more of the retained log.");
                }
            }
            let source = InputSource::TaskCompleted {
                task_id: event.task_id,
            };
            if self.running_turns.contains_key(&event.session_id) {
                runtime.queue_input(&event.session_id, InputMode::Followup, source, text);
            } else {
                self.start_turn(
                    event.session_id,
                    Some(PendingTurnInput {
                        input_id: None,
                        source,
                        text,
                    }),
                );
            }
        }
    }

    fn isolate_task_fault(&mut self, session_id: SessionId, error: CoreError) {
        let runtime = self
            .sessions
            .get_mut(&session_id)
            .expect("task has a session");
        runtime.publish_session_event(
            session_id.clone(),
            Event::ErrorRaised {
                item_id: None,
                error: ErrorInfo {
                    code: "background_task_store".into(),
                    message: error.to_string(),
                    recoverable: false,
                    params: Default::default(),
                },
            },
        );
        if let Some(running) = self.running_turns.get(&session_id) {
            running.cancel.cancel();
            runtime.task_fault = Some(error.to_string());
            stop_active_tasks(self.background_manager.as_ref(), &runtime.background_tasks);
            runtime.background_tasks.clear();
        } else {
            let runtime = self
                .sessions
                .remove(&session_id)
                .expect("task has a session");
            stop_active_tasks(self.background_manager.as_ref(), &runtime.background_tasks);
        }
    }

    pub(super) async fn recover_tasks(
        &self,
        session_id: &SessionId,
        records: &[JournalRecord],
        projector: &mut SnapshotProjector,
    ) -> Result<HashMap<TaskId, RuntimeTask>, CoreError> {
        let paths: HashMap<_, _> = records
            .iter()
            .filter_map(|record| match &record.entry {
                JournalEntry::BackgroundTaskStarted { task, log_path, .. } => {
                    Some((task.id.clone(), log_path.clone()))
                }
                _ => None,
            })
            .collect();
        let unfinished: Vec<_> = projector
            .snapshot()
            .background_tasks
            .iter()
            .filter(|task| is_active(task.status))
            .map(|task| (task.clone(), paths[&task.id].clone()))
            .collect();
        if !unfinished.is_empty() {
            let entries = spawn_blocking(move || -> Result<Vec<_>, CoreError> {
                let now = now_ms()?;
                unfinished
                    .into_iter()
                    .map(|(mut task, log_path)| {
                        let mut previous = log_path.as_os_str().to_owned();
                        previous.push(".prev");
                        let exists = |path: &std::path::Path| {
                            path.try_exists().map_err(|error| {
                                CoreError::Store(format!(
                                    "check task log {}: {error}",
                                    path.display()
                                ))
                            })
                        };
                        task.output_available =
                            exists(&log_path)? || exists(std::path::Path::new(&previous))?;
                        task.status = BackgroundTaskStatus::InterruptedUnknown;
                        task.finished_at_ms = Some(now);
                        task.exit_code = None;
                        task.signal = None;
                        Ok(JournalEntry::BackgroundTaskFinished { task })
                    })
                    .collect()
            })
            .await
            .map_err(|error| CoreError::Store(format!("task recovery failed: {error}")))??;
            for record in self.store.append_entries(session_id, entries).await? {
                projector.apply_entry(&record.entry)?;
            }
        }
        Ok(projector
            .snapshot()
            .background_tasks
            .iter()
            .map(|summary| {
                (
                    summary.id.clone(),
                    RuntimeTask::new(summary.clone(), paths[&summary.id].clone(), false),
                )
            })
            .collect())
    }
}

pub(super) fn stop_active_tasks(
    manager: &dyn BackgroundTaskManager,
    tasks: &HashMap<TaskId, RuntimeTask>,
) {
    for (id, task) in tasks {
        if task.is_active() {
            manager.stop(id);
        }
    }
}
