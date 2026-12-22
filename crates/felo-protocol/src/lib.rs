//! `felo` 进程内与未来跨进程共享的纯数据协议契约。
//!
//! 本 crate 仅允许依赖 `serde` 与 `serde_json`，物理禁止引入 `tokio`、回调闭包或 Channel。

#![forbid(unsafe_code)]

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
    ActiveTurn, ApprovalRequest, ErrorInfo, FinishedTurn, OpaqueBlock, TokenUsage, ToolCallOutcome,
    ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome, TurnPhase,
};
