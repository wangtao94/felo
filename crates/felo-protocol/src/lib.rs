//! Data-only contracts for in-process clients and future cross-process clients.
//!
//! Dependencies are limited to Serde and its JSON support to keep the protocol transport-independent.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod command;
mod event;
mod ids;
mod snapshot;
mod types;

pub use command::{ApprovalDecision, Command};
pub use event::{Event, EventEnvelope};
pub use ids::{ApprovalId, CommandId, ItemId, SessionId, ToolCallId, TurnId};
pub use snapshot::{AssistantDraft, Item, SessionSnapshot};
pub use types::{
    ActiveTurn, ApprovalRequest, AssistantBlock, ErrorInfo, FinishedTurn, LoadedInstruction,
    OpaqueBlock, TokenUsage, ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome,
    TurnPhase,
};
