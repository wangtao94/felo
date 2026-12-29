//! Plain-text client for the harness's in-process protocol.
mod app;
mod config;
mod render;

pub use app::{CliApp, SessionTarget, build_harness};
pub use config::{
    CliConfig, DefaultPaths, Launch, ModelConfig, ResumeConfig, RunTarget, StorageMode,
    ThinkingMode,
};

#[cfg(test)]
mod tests;
