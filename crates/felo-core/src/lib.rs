//! UI-independent runtime for the `felo` agent harness.

#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod approval;
mod context;
mod error;
mod harness;
mod provider;
mod snapshot;
mod sqlite;
mod store;
mod tool;
mod turn;

#[cfg(test)]
mod turn_tests;

pub use approval::{ApprovalGate, InteractiveApprovalGate, PendingApproval, YoloApproveGate};
pub use context::{ContextBuilder, ContextInput, FullHistoryContextBuilder};
pub use error::{CoreError, ProviderError, ToolError};
pub use harness::{EventReceiver, EventRecvError, Harness, HarnessBuilder, HarnessHandle};
pub use provider::{
    ChatMessage, ModelEvent, ModelProvider, ModelRequest, ModelStream, OpenAiChatConfig,
    OpenAiChatProvider, ProposedToolCall, StopReason,
};
pub use snapshot::{SnapshotProjector, project_snapshot};
pub use sqlite::{SqliteDb, SqliteSessionStore};
pub use store::{
    InMemorySessionStore, JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, Session,
    SessionStore,
};
pub use tool::{
    PreparedToolCall, StaticToolProvider, Tool, ToolAction, ToolContext, ToolProvider, ToolSpec,
};
pub use turn::DEFAULT_MAX_STEPS;
