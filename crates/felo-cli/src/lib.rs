//! Plain-text client for the harness's in-process protocol.
mod app;
mod config;
mod render;

pub use app::{CliApp, build_harness};
pub use config::{CliConfig, Launch};

#[cfg(test)]
mod tests;
