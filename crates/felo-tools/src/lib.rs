//! 外围工具适配器层，遵循依赖倒置实现 `felo_core::Tool`。
//! 将文件 I/O、检索依赖与平台进程控制隔离在 `felo-core` 之外。

#![forbid(unsafe_code)]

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
