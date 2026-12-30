//! UI-independent runtime for the `felo` agent harness.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod approval;
mod context;
mod error;
mod harness;
mod instructions;
mod provider;
mod snapshot;
mod sqlite;
mod store;
mod task;
mod tool;
mod turn;

pub use approval::{ApprovalGate, InteractiveApprovalGate, PendingApproval, YoloApprovalGate};
pub use context::{ContextBuilder, ContextInput, FullHistoryContextBuilder};
pub use error::{CoreError, ProviderError, ToolError};
pub use harness::{EventReceiver, EventRecvError, Harness, HarnessBuilder};
pub use instructions::ProjectInstruction;
pub use provider::{
    ChatMessage, ModelEvent, ModelProvider, ModelProviderRouter, ModelRequest, ModelStream,
    ProposedToolCall, StopReason,
};
pub use sqlite::{SqliteDb, SqliteSessionStore};
pub use store::{
    InMemorySessionStore, JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, Session,
    SessionStore,
};
pub use task::{
    BackgroundTaskManager, SessionTaskHandle, StartedBackgroundTask, TaskCompletionEvent,
    TaskEventSender, TaskLookup, TaskOutputSummary, TaskStopResponse, TaskTerminal, ToolExecution,
};
pub use tool::{
    PreparedToolCall, StaticToolProvider, Tool, ToolAction, ToolContext, ToolProvider, ToolSpec,
};
pub use turn::DEFAULT_MAX_STEPS;
