//! Built-in tools that implement `felo_core::Tool`.
//! Keeps file I/O, search dependencies, and platform process control outside `felo-core`.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod diff;
mod edit;
mod glob;
mod grep;
mod hashline;
mod path;
mod read;
mod search;
mod shell;
mod task;
mod write;

pub use edit::EditTool;
pub use glob::GlobTool;
pub use grep::GrepTool;
pub use read::ReadTool;
#[cfg(unix)]
pub use shell::UnixShellExecutor;
pub use shell::{
    BackgroundShellConfig, CapturedStream, OutputBudget, ShellConfig, ShellExecution,
    ShellExecutor, ShellExitStatus, ShellRequest, ShellTaskSupervisor, ShellTool,
};
pub use task::{ReadTaskOutputTool, StopTaskTool};
pub use write::WriteTool;

const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
