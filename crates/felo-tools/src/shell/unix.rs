pub(super) mod managed;

use std::{
    io,
    os::unix::process::ExitStatusExt,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use async_trait::async_trait;
use felo_core::ToolError;
use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process_group},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
    task::JoinError,
    time::sleep,
};
use tokio_util::sync::CancellationToken;

use super::buffer::HeadTailBuffer;
use super::{
    CapturedStream, OutputBudget, ShellExecution, ShellExecutor, ShellExitStatus, ShellRequest,
};

/// Runs commands in a dedicated process group so timeout or cancellation can clean up descendants.
pub struct UnixShellExecutor {
    grace_period: Duration,
    drain_timeout: Duration,
}

impl Default for UnixShellExecutor {
    fn default() -> Self {
        Self::with_timeouts(Duration::from_millis(200), Duration::from_millis(200))
    }
}

impl UnixShellExecutor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeouts(grace_period: Duration, drain_timeout: Duration) -> Self {
        Self {
            grace_period,
            drain_timeout,
        }
    }

    pub(super) async fn terminate_group(
        &self,
        child: &mut Child,
        pgid: Pid,
    ) -> Result<ExitStatus, ToolError> {
        // Keep the group leader unreaped between signals to prevent PID reuse.
        // Pipe EOF can arrive while group members are still running.
        let term = signal_group(pgid, Signal::TERM);
        sleep(self.grace_period).await;
        let kill = signal_group(pgid, Signal::KILL);
        let status = child
            .wait()
            .await
            .map_err(|error| execution_error("wait for shell", error))?;
        term.and(kill)?;
        Ok(status)
    }
}

enum WaitOutcome {
    Exited(io::Result<ExitStatus>),
    TimedOut,
    Cancelled,
}

#[async_trait]
impl ShellExecutor for UnixShellExecutor {
    async fn execute(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> Result<ShellExecution, ToolError> {
        if cancel.is_cancelled() {
            return Ok(ShellExecution::Cancelled);
        }
        let (mut child, pgid) = spawn_group(&request)?;

        let drain_stop = CancellationToken::new();
        let _stop_on_drop = drain_stop.clone().drop_guard();
        // Drain both pipes independently so the child cannot block on whichever fills first.
        let stdout_task = tokio::spawn(drain(
            child.stdout.take().expect("piped stdout"),
            request.output_budget,
            drain_stop.clone(),
        ));
        let stderr_task = tokio::spawn(drain(
            child.stderr.take().expect("piped stderr"),
            request.output_budget,
            drain_stop.clone(),
        ));

        let outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => WaitOutcome::Cancelled,
            () = sleep(request.timeout) => WaitOutcome::TimedOut,
            status = child.wait() => WaitOutcome::Exited(status),
        };

        let mut cancelled = matches!(outcome, WaitOutcome::Cancelled);
        let (status, cleanup) = match outcome {
            WaitOutcome::Exited(status) => (Some(status), Ok(())),
            _ => (
                None,
                self.terminate_group(&mut child, pgid).await.map(|_| ()),
            ),
        };
        let drains = async { tokio::join!(stdout_task, stderr_task) };
        tokio::pin!(drains);
        let mut drain_incomplete = false;
        let (stdout, stderr) = tokio::select! {
            biased;
            () = cancel.cancelled(), if status.is_some() => {
                cancelled = true;
                drain_stop.cancel();
                drains.await
            }
            streams = &mut drains => streams,
            () = sleep(self.drain_timeout) => {
                drain_incomplete = true;
                drain_stop.cancel();
                drains.await
            }
        };
        cleanup?;
        if cancelled {
            return Ok(ShellExecution::Cancelled);
        }

        let stdout = drain_result(stdout, "stdout")?;
        let stderr = drain_result(stderr, "stderr")?;
        let Some(status) = status else {
            return Ok(ShellExecution::TimedOut {
                timeout: request.timeout,
                stdout,
                stderr,
            });
        };
        let status = status.map_err(|error| execution_error("wait for shell", error))?;
        let status = match status.code() {
            Some(code) => ShellExitStatus::Code(code),
            None => ShellExitStatus::Signal(status.signal().expect("Unix exit without a code")),
        };
        Ok(ShellExecution::Completed {
            status,
            stdout,
            stderr,
            drain_incomplete,
        })
    }
}

async fn drain(
    mut pipe: impl AsyncRead + Unpin,
    budget: OutputBudget,
    stop: CancellationToken,
) -> io::Result<CapturedStream> {
    let mut buffer = HeadTailBuffer::new(budget);
    let mut chunk = [0; 8192];
    loop {
        let read = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            read = pipe.read(&mut chunk) => read?,
        };
        if read == 0 {
            break;
        }
        buffer.push(&chunk[..read]);
    }
    Ok(buffer.finish())
}

fn drain_result(
    result: Result<io::Result<CapturedStream>, JoinError>,
    stream: &str,
) -> Result<CapturedStream, ToolError> {
    result
        .map_err(|error| execution_error(stream, error))?
        .map_err(|error| execution_error(stream, error))
}

fn signal_group(pgid: Pid, signal: Signal) -> Result<(), ToolError> {
    match kill_process_group(pgid, signal) {
        Ok(()) | Err(Errno::SRCH) => Ok(()),
        Err(error) => Err(execution_error("signal shell process group", error)),
    }
}

pub(super) fn execution_error(operation: &str, error: impl std::fmt::Display) -> ToolError {
    ToolError::ExecutionFailed(format!("{operation}: {error}"))
}

pub(super) fn spawn_group(request: &ShellRequest) -> Result<(Child, Pid), ToolError> {
    let child = Command::new("sh")
        .arg("-c")
        .arg(&request.command)
        .current_dir(&request.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(false)
        .spawn()
        .map_err(|error| execution_error("spawn shell", error))?;
    let pgid = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
        .expect("new Unix child has a valid PID");

    Ok((child, pgid))
}
