//! Reads task logs and waits for stops through the current session's task handle.

use async_trait::async_trait;
use felo_core::{
    PreparedToolCall, SessionTaskHandle, TaskStopResponse, Tool, ToolAction, ToolContext,
    ToolError, ToolSpec,
};
use felo_protocol::{TaskId, ToolOutput, ToolPreview};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{search::check_cancel, shell::log::read_rolling_log};

const DEFAULT_BYTES: usize = 16 * 1024;
const MAX_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    task_id: String,
    max_bytes: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopArgs {
    task_id: String,
}

/// Reads the latest retained output of a task owned by this session.
#[derive(Default)]
pub struct ReadTaskOutputTool;

#[async_trait]
impl Tool for ReadTaskOutputTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_task_output".into(),
            description:
                "Read the retained output tail of a background shell task in this session.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "task_id": {"type": "string", "minLength": 1},
                    "max_bytes": {"type": "integer", "minimum": 1, "maximum": MAX_BYTES, "default": DEFAULT_BYTES}
                },
                "required": ["task_id"],
                "additionalProperties": false
            }),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        check_cancel(&cancel)?;
        let args: ReadArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let max_bytes = args.max_bytes.unwrap_or(DEFAULT_BYTES);
        if !(1..=MAX_BYTES).contains(&max_bytes) {
            return Err(ToolError::InvalidArguments(format!(
                "max_bytes must be between 1 and {MAX_BYTES}"
            )));
        }
        let (task_id, tasks) = task_args(args.task_id, ctx)?;
        let preview = preview(format!("Read output of background task {task_id}"));
        let action = ToolAction::ReadTaskOutput {
            task_id: task_id.clone(),
        };
        Ok(PreparedToolCall::new(
            preview,
            action,
            move |cancel| async move {
                check_cancel(&cancel)?;
                let Some(task) = tasks.lookup(&task_id).await.map_err(execution_error)? else {
                    return Ok(not_found(&task_id));
                };
                let tail = tokio::task::spawn_blocking(move || {
                    read_rolling_log(&task.log_path, max_bytes)
                })
                .await
                .map_err(execution_error)?
                .map_err(execution_error)?;
                check_cancel(&cancel)?;
                let header = format!(
                    "Task {task_id} · status: {}",
                    json!(task.status).as_str().expect("serialized task status")
                );
                let Some(tail) = tail else {
                    return Ok(output(format!("{header}\nNo task log is available.")));
                };
                let marker = if tail.truncated {
                    "\n[showing retained output tail]"
                } else {
                    ""
                };
                let body = if tail.content.is_empty() {
                    "The retained log is empty."
                } else {
                    &tail.content
                };
                Ok(ToolOutput {
                    content: format!("{header}{marker}\n{body}"),
                    truncated: tail.truncated,
                    original_bytes: tail.original_bytes,
                })
            },
        ))
    }
}

/// Stops a task owned by this session and waits for its final state.
#[derive(Default)]
pub struct StopTaskTool;

#[async_trait]
impl Tool for StopTaskTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "stop_task".into(),
            description: "Stop a background shell task in this session and wait for cleanup."
                .into(),
            input_schema: json!({
                "type": "object",
                "properties": {"task_id": {"type": "string", "minLength": 1}},
                "required": ["task_id"],
                "additionalProperties": false
            }),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        check_cancel(&cancel)?;
        let args: StopArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let (task_id, tasks) = task_args(args.task_id, ctx)?;
        let preview = preview(format!("Stop background task {task_id}"));
        let action = ToolAction::StopTask {
            task_id: task_id.clone(),
        };
        Ok(PreparedToolCall::new(
            preview,
            action,
            move |cancel| async move {
                check_cancel(&cancel)?;
                let mut updates = match tasks.stop(&task_id).await.map_err(execution_error)? {
                    TaskStopResponse::NotFound => return Ok(not_found(&task_id)),
                    TaskStopResponse::AlreadyFinished(status) => {
                        return Ok(output(
                            json!({"task_id":task_id, "status":status}).to_string(),
                        ));
                    }
                    TaskStopResponse::Stopping(updates) => updates,
                };
                let terminal = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Err(ToolError::Cancelled),
                    result = updates.wait_for(Option::is_some) => result
                        .map_err(execution_error)?.clone().expect("watch predicate requires terminal state"),
                };
                Ok(output(
                    json!({
                        "task_id":task_id,
                        "status":terminal.status,
                        "exit_code":terminal.exit_code,
                        "signal":terminal.signal,
                        "finished_at_ms":terminal.finished_at_ms,
                    })
                    .to_string(),
                ))
            },
        ))
    }
}

fn task_args(id: String, ctx: &ToolContext) -> Result<(TaskId, SessionTaskHandle), ToolError> {
    if id.trim().is_empty() {
        return Err(ToolError::InvalidArguments(
            "task_id must be nonblank".into(),
        ));
    }
    let tasks = ctx.tasks.clone().ok_or_else(|| {
        ToolError::ExecutionFailed("task access requires a harness session".into())
    })?;
    Ok((id.into(), tasks))
}

fn preview(summary: String) -> ToolPreview {
    ToolPreview {
        summary,
        detail: None,
        cwd: None,
        file_path: None,
    }
}

fn not_found(task_id: &TaskId) -> ToolOutput {
    output(format!(
        "Background task {task_id} was not found in this session."
    ))
}

fn output(content: String) -> ToolOutput {
    ToolOutput {
        content,
        truncated: false,
        original_bytes: None,
    }
}

fn execution_error(error: impl std::fmt::Display) -> ToolError {
    ToolError::ExecutionFailed(error.to_string())
}
