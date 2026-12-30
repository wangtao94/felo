//! Prepares host shell commands for approval and optionally hands them to the supervisor.

mod buffer;
pub(crate) mod log;
mod supervisor;
pub use supervisor::{BackgroundShellConfig, ShellTaskSupervisor};
#[cfg(unix)]
mod unix;

use std::{fs, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError, ToolSpec};
use felo_protocol::{ToolOutput, ToolPreview};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    path::{path_error, resolve_existing, verify_directory},
    search::check_cancel,
};

#[cfg(unix)]
pub use unix::UnixShellExecutor;
#[cfg(unix)]
use unix::UnixShellExecutor as PlatformShellExecutor;

const MAX_COMMAND_BYTES: usize = 4096;
const COMMAND_SUMMARY_CHARS: usize = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputBudget {
    pub head_bytes: usize,
    pub tail_bytes: usize,
}

impl Default for OutputBudget {
    fn default() -> Self {
        Self {
            head_bytes: 4 * 1024,
            tail_bytes: 12 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellRequest {
    pub command: String,
    pub cwd: PathBuf,
    pub timeout: Duration,
    pub output_budget: OutputBudget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedStream {
    pub head: Vec<u8>,
    pub tail: Vec<u8>,
    pub total_bytes: u64,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellExitStatus {
    Code(i32),
    Signal(i32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellExecution {
    Completed {
        status: ShellExitStatus,
        stdout: CapturedStream,
        stderr: CapturedStream,
        drain_incomplete: bool,
    },
    TimedOut {
        timeout: Duration,
        stdout: CapturedStream,
        stderr: CapturedStream,
    },
    Cancelled,
}

/// Isolates platform process control behind command inputs and captured results.
#[async_trait]
pub trait ShellExecutor: Send + Sync {
    async fn execute(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> Result<ShellExecution, ToolError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShellConfig {
    pub default_timeout: Duration,
    pub max_timeout: Duration,
    pub head_bytes: usize,
    pub tail_bytes: usize,
    pub max_display_bytes: usize,
}

impl Default for ShellConfig {
    fn default() -> Self {
        let budget = OutputBudget::default();
        Self {
            default_timeout: Duration::from_secs(30),
            max_timeout: Duration::from_secs(300),
            head_bytes: budget.head_bytes,
            tail_bytes: budget.tail_bytes,
            max_display_bytes: 40 * 1024,
        }
    }
}

/// Binds the approved command and working directory to a single execution.
pub struct ShellTool {
    supervisor: Option<Arc<ShellTaskSupervisor>>,
    executor: Arc<dyn ShellExecutor>,
    config: ShellConfig,
}

impl Default for ShellTool {
    fn default() -> Self {
        Self::with_config(ShellConfig::default())
    }
}

impl ShellTool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(config: ShellConfig) -> Self {
        Self::with_executor(Arc::new(PlatformShellExecutor::default()), config)
    }

    pub fn with_executor(executor: Arc<dyn ShellExecutor>, config: ShellConfig) -> Self {
        Self {
            supervisor: None,
            executor,
            config,
        }
    }

    /// Enables session-owned shell execution with the supplied foreground budget.
    pub fn with_supervisor(supervisor: Arc<ShellTaskSupervisor>, config: ShellConfig) -> Self {
        Self {
            supervisor: Some(supervisor),
            ..Self::with_config(config)
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ShellArgs {
    command: String,
    cwd: Option<String>,
    timeout_secs: Option<u64>,
    #[serde(default)]
    background: bool,
}

#[async_trait]
impl Tool for ShellTool {
    fn spec(&self) -> ToolSpec {
        let mut input_schema = json!({
            "type": "object",
            "properties": {
                "command": {
                    "type": "string",
                    "minLength": 1,
                    "description": format!("Maximum command size: {MAX_COMMAND_BYTES} bytes.")
                },
                "cwd": {"type": "string", "default": "."},
                "timeout_secs": {
                    "type": "integer",
                    "minimum": 1,
                    "description": format!(
                        "Values above the maximum timeout ({}s) are clamped to that maximum.",
                        self.config.max_timeout.as_secs_f64()
                    )
                }
            },
            "required": ["command"],
            "additionalProperties": false
        });
        let description = if self.supervisor.is_some() {
            input_schema["properties"]["background"] = json!({
                "type": "boolean",
                "default": false,
                "description": "Start in the background. Omit timeout_secs when enabled."
            });
            "Run a shell command directly on the host. Set background to start it in the background. If the foreground wait expires, it continues in the background. Completion is automatically reported to the session. There is no need to poll."
        } else {
            "Run a foreground shell command directly on the host."
        };
        ToolSpec {
            name: "shell".into(),
            description: description.into(),
            input_schema,
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        check_cancel(&cancel)?;
        if !args.is_object() {
            return Err(ToolError::InvalidArguments(
                "shell expects a JSON object".into(),
            ));
        }
        let args: ShellArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        if args.command.len() > MAX_COMMAND_BYTES {
            return Err(ToolError::InvalidArguments(format!(
                "shell command is {} bytes, exceeding the {MAX_COMMAND_BYTES}-byte limit so the full command can be reviewed before execution; split it into shorter commands or write a script file with `write` and run it",
                args.command.len()
            )));
        }
        if args.command.trim().is_empty() || args.command.contains('\0') {
            return Err(ToolError::InvalidArguments(
                "command must be nonblank and contain no NUL bytes".into(),
            ));
        }
        if args.background && args.timeout_secs.is_some() {
            return Err(ToolError::InvalidArguments(
                "background and timeout_secs cannot be combined".into(),
            ));
        }
        if args.background && self.supervisor.is_none() {
            return Err(ToolError::InvalidArguments(
                "background requires a managed shell".into(),
            ));
        }
        if args.timeout_secs == Some(0) {
            return Err(ToolError::InvalidArguments(
                "timeout_secs must be at least 1".into(),
            ));
        }
        let timeout = args
            .timeout_secs
            .map(Duration::from_secs)
            .unwrap_or(self.config.default_timeout)
            .min(self.config.max_timeout);
        let resolved = resolve_existing(&ctx.workspace_root, args.cwd.as_deref().unwrap_or("."))?;
        let metadata = fs::metadata(resolved.absolute())
            .map_err(|error| path_error(resolved.absolute(), error))?;
        if !metadata.is_dir() {
            return Err(path_error(resolved.absolute(), "cwd must be a directory"));
        }

        let command_summary = command_summary(&args.command);
        let execution_preview = match (self.supervisor.is_some(), args.background) {
            (true, true) => "executes directly on host and starts in the background".into(),
            (true, false) => format!(
                "executes directly on host and continues in the background after {}s of foreground waiting",
                timeout.as_secs_f64(),
            ),
            (false, _) => format!(
                "timeout {}s; executes directly on host",
                timeout.as_secs_f64()
            ),
        };
        let preview = ToolPreview {
            summary: format!(
                "Run `{command_summary}` in {} ({execution_preview})",
                resolved.display()
            ),
            detail: Some(args.command.clone()),
            cwd: Some(resolved.display().to_owned()),
            file_path: None,
        };
        let request = ShellRequest {
            command: args.command,
            cwd: resolved.absolute().to_path_buf(),
            timeout,
            output_budget: OutputBudget {
                head_bytes: self.config.head_bytes,
                tail_bytes: self.config.tail_bytes,
            },
        };
        let action = ToolAction::Shell {
            cwd: request.cwd.clone(),
            command: request.command.clone(),
        };
        let max_display_bytes = self.config.max_display_bytes;
        check_cancel(&cancel)?;
        if let Some(supervisor) = self.supervisor.clone() {
            let session_id = ctx
                .session_id
                .clone()
                .filter(|_| ctx.tasks.is_some())
                .ok_or_else(|| {
                    ToolError::ExecutionFailed("managed shell requires a harness session".into())
                })?;
            return Ok(PreparedToolCall::new_background(
                preview,
                action,
                move |cancel| async move {
                    check_directory(request.cwd.clone(), &cancel).await?;
                    supervisor
                        .execute(
                            request,
                            session_id,
                            command_summary,
                            args.background,
                            max_display_bytes,
                            cancel,
                        )
                        .await
                },
            ));
        }
        let executor = Arc::clone(&self.executor);
        Ok(PreparedToolCall::new(
            preview,
            action,
            move |cancel| async move {
                check_directory(request.cwd.clone(), &cancel).await?;
                format_execution(executor.execute(request, cancel).await?, max_display_bytes)
            },
        ))
    }
}

async fn check_directory(cwd: PathBuf, cancel: &CancellationToken) -> Result<(), ToolError> {
    check_cancel(cancel)?;
    // The directory may change while the call awaits approval.
    tokio::task::spawn_blocking(move || verify_directory(&cwd))
        .await
        .map_err(|error| ToolError::ExecutionFailed(error.to_string()))??;
    check_cancel(cancel)
}

fn command_summary(command: &str) -> String {
    let mut summary = command.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = summary.char_indices();
    if let (Some((end, _)), Some(_)) = (chars.nth(COMMAND_SUMMARY_CHARS - 1), chars.next()) {
        summary.truncate(end);
        summary.push('…');
    }
    summary
}

fn format_execution(
    execution: ShellExecution,
    max_display_bytes: usize,
) -> Result<ToolOutput, ToolError> {
    let (mut content, stdout, stderr, drain_incomplete, timed_out) = match execution {
        ShellExecution::Completed {
            status,
            stdout,
            stderr,
            drain_incomplete,
        } => {
            let header = match status {
                ShellExitStatus::Code(code) => format!("exit_code: {code}"),
                ShellExitStatus::Signal(signal) => format!("terminated_by_signal: {signal}"),
            };
            (header, stdout, stderr, drain_incomplete, false)
        }
        ShellExecution::TimedOut {
            timeout,
            stdout,
            stderr,
        } => (
            format!("Shell command timed out after {}s", timeout.as_secs_f64()),
            stdout,
            stderr,
            false,
            true,
        ),
        ShellExecution::Cancelled => return Err(ToolError::Cancelled),
    };
    if drain_incomplete {
        content.push_str("\ndrain_incomplete: output pipes did not reach EOF");
    }
    buffer::append_stream(&mut content, "stdout", &stdout);
    buffer::append_stream(&mut content, "stderr", &stderr);
    // Replacement characters can expand invalid UTF-8, so apply the display limit to decoded bytes.
    let display_truncated = content.len() > max_display_bytes;
    if display_truncated {
        let marker = "\n[output truncated at display limit]";
        if max_display_bytes >= marker.len() {
            content.truncate(content.floor_char_boundary(max_display_bytes - marker.len()));
            content.push_str(marker);
        } else {
            content.truncate(content.floor_char_boundary(max_display_bytes));
        }
    }
    if timed_out {
        return Err(ToolError::Timeout(content));
    }
    Ok(ToolOutput {
        content,
        truncated: display_truncated || stdout.truncated || stderr.truncated || drain_incomplete,
        original_bytes: Some(stdout.total_bytes.saturating_add(stderr.total_bytes)),
    })
}

#[cfg(not(unix))]
#[derive(Default)]
struct PlatformShellExecutor {}

#[cfg(not(unix))]
#[async_trait]
impl ShellExecutor for PlatformShellExecutor {
    async fn execute(
        &self,
        _request: ShellRequest,
        _cancel: CancellationToken,
    ) -> Result<ShellExecution, ToolError> {
        Err(ToolError::ExecutionFailed(
            "shell executor is not supported on this platform yet".into(),
        ))
    }
}
