//! Waits for the group leader without reaping it until group cleanup is safe.

use std::{future::Future, os::unix::process::ExitStatusExt, time::Duration};

use felo_core::ToolError;
use rustix::process::Pid;
#[cfg(not(any(
    target_os = "cygwin",
    target_os = "horizon",
    target_os = "openbsd",
    target_os = "redox"
)))]
use rustix::process::{WaitId, WaitIdOptions, waitid};
use tokio::{
    io::AsyncReadExt,
    process::Child,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use super::{UnixShellExecutor, execution_error, spawn_group};
use crate::shell::{
    CapturedStream, OutputBudget, ShellExitStatus, ShellRequest, buffer::HeadTailBuffer,
    log::RollingLog,
};

const DRAIN_TIMEOUT: Duration = Duration::from_millis(200);
const EXIT_CHECK_INTERVAL: Duration = Duration::from_millis(10);

pub(in crate::shell) enum ProcessEnd {
    Exited,
    Stopped,
    Failed(ToolError),
}

impl From<Result<(), ToolError>> for ProcessEnd {
    fn from(result: Result<(), ToolError>) -> Self {
        match result {
            Ok(()) => Self::Exited,
            Err(error) => Self::Failed(error),
        }
    }
}

pub(in crate::shell) struct SettledProcess {
    pub(in crate::shell) status: ShellExitStatus,
    pub(in crate::shell) stdout: CapturedStream,
    pub(in crate::shell) stderr: CapturedStream,
    pub(in crate::shell) drain_incomplete: bool,
    pub(in crate::shell) stopped: bool,
}

pub(in crate::shell) struct ManagedProcess {
    child: Child,
    pgid: Pid,
    drain_stop: CancellationToken,
    drain: JoinHandle<Result<[CapturedStream; 2], ToolError>>,
}

impl ManagedProcess {
    pub(in crate::shell) fn spawn(
        request: &ShellRequest,
        log: RollingLog,
    ) -> Result<Self, ToolError> {
        if cfg!(any(
            target_os = "cygwin",
            target_os = "horizon",
            target_os = "openbsd",
            target_os = "redox"
        )) {
            return Err(execution_error(
                "spawn shell",
                "managed shell requires waitid with WNOWAIT",
            ));
        }
        let (mut child, pgid) = spawn_group(request)?;
        let drain_stop = CancellationToken::new();
        let drain = tokio::spawn(drain_pipes(
            child.stdout.take().expect("piped stdout"),
            child.stderr.take().expect("piped stderr"),
            request.output_budget,
            log,
            drain_stop.clone(),
        ));
        Ok(Self {
            child,
            pgid,
            drain_stop,
            drain,
        })
    }

    #[cfg(any(
        target_os = "cygwin",
        target_os = "horizon",
        target_os = "openbsd",
        target_os = "redox"
    ))]
    pub(in crate::shell) fn exited(&self) -> Result<bool, ToolError> {
        Err(execution_error(
            "observe shell exit",
            "waitid is unavailable",
        ))
    }

    #[cfg(not(any(
        target_os = "cygwin",
        target_os = "horizon",
        target_os = "openbsd",
        target_os = "redox"
    )))]
    pub(in crate::shell) fn exited(&self) -> Result<bool, ToolError> {
        match waitid(
            WaitId::Pid(self.pgid),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        ) {
            Ok(status) => Ok(status.is_some()),
            Err(rustix::io::Errno::INTR) => Ok(false),
            Err(error) => Err(execution_error("observe shell exit", error)),
        }
    }

    pub(in crate::shell) async fn wait_for_exit(&self) -> Result<(), ToolError> {
        // Keeping the leader waitable reserves its PID while descendants may still own pipes.
        while !self.exited()? {
            sleep(EXIT_CHECK_INTERVAL).await;
        }
        Ok(())
    }

    /// Reaps the process group and joins the log writer before returning.
    pub(in crate::shell) async fn settle(
        mut self,
        end: ProcessEnd,
        cancel: impl Future<Output = ()>,
    ) -> Result<SettledProcess, ToolError> {
        let mut stopped = matches!(end, ProcessEnd::Stopped);
        let mut drain_incomplete = false;
        let mut drained = None;
        let status = if matches!(end, ProcessEnd::Exited) {
            tokio::select! {
                biased;
                () = cancel => stopped = true,
                result = &mut self.drain => drained = Some(result),
                () = sleep(DRAIN_TIMEOUT) => drain_incomplete = true,
            }
            if drained.is_some() {
                self.child
                    .wait()
                    .await
                    .map_err(|error| execution_error("reap shell", error))
            } else {
                UnixShellExecutor::default()
                    .terminate_group(&mut self.child, self.pgid)
                    .await
            }
        } else {
            UnixShellExecutor::default()
                .terminate_group(&mut self.child, self.pgid)
                .await
        };

        let drained = match drained {
            Some(result) => result,
            None => match timeout(DRAIN_TIMEOUT, &mut self.drain).await {
                Ok(result) => result,
                Err(_) => {
                    drain_incomplete = true;
                    self.drain_stop.cancel();
                    self.drain.await
                }
            },
        };
        let status = status?;
        if let ProcessEnd::Failed(error) = end {
            return Err(error);
        }
        let [stdout, stderr] =
            drained.map_err(|error| execution_error("join shell log drain", error))??;
        let status = match status.code() {
            Some(code) => ShellExitStatus::Code(code),
            None => ShellExitStatus::Signal(status.signal().expect("Unix exit without a code")),
        };
        Ok(SettledProcess {
            status,
            stdout,
            stderr,
            drain_incomplete,
            stopped,
        })
    }
}

async fn drain_pipes(
    mut stdout: impl tokio::io::AsyncRead + Unpin,
    mut stderr: impl tokio::io::AsyncRead + Unpin,
    budget: OutputBudget,
    mut log: RollingLog,
    stop: CancellationToken,
) -> Result<[CapturedStream; 2], ToolError> {
    let mut buffers = [HeadTailBuffer::new(budget), HeadTailBuffer::new(budget)];
    let mut chunks = [[0; 8192]; 2];
    let [out, err] = &mut chunks;
    let mut open = [true; 2];
    let mut log_result = Ok(());
    let mut read_result = Ok(());
    while open[0] || open[1] {
        let (index, bytes) = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            next = async {
                tokio::select! {
                    read = stdout.read(out), if open[0] => (0, read),
                    read = stderr.read(err), if open[1] => (1, read),
                }
            } => next,
        };
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(error) => {
                read_result = Err(execution_error("read shell pipe", error));
                break;
            }
        };
        if bytes == 0 {
            open[index] = false;
            continue;
        }
        let chunk = if index == 0 {
            &out[..bytes]
        } else {
            &err[..bytes]
        };
        buffers[index].push(chunk);
        if log_result.is_ok() {
            log_result = log.write(chunk).await;
        }
    }
    drop((stdout, stderr));
    let closed = log.close().await;
    read_result?;
    log_result
        .and(closed)
        .map_err(|error| execution_error("write task log", error))?;
    Ok(buffers.map(HeadTailBuffer::finish))
}
