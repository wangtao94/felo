//! Embeddable agent harness with a data protocol, runtime, and optional tools.

#![forbid(unsafe_code)]

pub use felo_core as core;
pub use felo_protocol as protocol;
#[cfg(feature = "tools")]
pub use felo_tools as tools;
