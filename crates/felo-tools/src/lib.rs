//! Built-in tools that implement `felo_core::Tool`.
//! Keeps file I/O, search dependencies, and platform process control outside `felo-core`.

#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod diff;
pub mod edit;
pub mod glob;
pub mod grep;
pub mod hashline;
pub mod path;
pub mod read;
mod search;
pub mod shell;
pub mod write;

pub use edit::EditTool;
pub use glob::GlobTool;
pub use grep::GrepTool;
pub use read::ReadTool;
#[cfg(unix)]
pub use shell::UnixShellExecutor;
pub use shell::{ShellConfig, ShellExecutor, ShellTool};
pub use write::WriteTool;

const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
