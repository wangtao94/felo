//! Plain-text client for the harness's in-process protocol.
#![forbid(unsafe_code)]

mod app;
mod config;
mod render;

pub use app::{CliApp, SessionTarget, build_harness, build_harness_with_task_logs};
pub use config::{
    CliConfig, DefaultPaths, Launch, ModelConfig, ResumeConfig, RunTarget, StorageMode,
    ThinkingMode,
};

#[cfg(test)]
mod tests;
