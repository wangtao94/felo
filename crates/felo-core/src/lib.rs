//! `felo` 核心 Agent Harness 引擎（无 UI 依赖）。

pub mod approval;
pub mod context;
pub mod error;
pub mod provider;
pub mod snapshot;
pub mod store;
pub mod tool;
pub mod turn;

pub use approval::{ApprovalGate, InteractiveApprovalGate, PendingApproval, YoloApproveGate};
pub use context::{ContextBuilder, ContextInput, FullHistoryContextBuilder};
pub use error::{CoreError, ProviderError, ToolError};
pub use felo_protocol;
pub use provider::{
    ChatMessage, ModelEvent, ModelProvider, ModelRequest, ModelStream, ProposedToolCall, StopReason,
};
pub use snapshot::project_snapshot;
pub use store::{
    InMemorySessionStore, JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, Session,
    SessionStore,
};
pub use tool::{PreparedToolCall, StaticToolProvider, Tool, ToolContext, ToolProvider, ToolSpec};
pub use turn::{DEFAULT_MAX_STEPS, TurnRunner};
