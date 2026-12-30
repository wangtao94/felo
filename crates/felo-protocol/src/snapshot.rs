use serde::{Deserialize, Serialize};

use crate::{
    ActiveTurn, ApprovalRequest, AssistantBlock, ErrorInfo, FinishedTurn, ItemId,
    LoadedInstruction, OpaqueBlock, QueuedInput, SessionId, TaskId, TaskSummary, TokenUsage,
    ToolCallId, ToolCallStatus, ToolPreview,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Item {
    UserMessage {
        id: ItemId,
        text: String,
    },
    TaskNotification {
        id: ItemId,
        task_id: TaskId,
        text: String,
    },
    AssistantMessage {
        id: ItemId,
        blocks: Vec<AssistantBlock>,
        opaque_blocks: Vec<OpaqueBlock>,
    },
    ToolCall {
        id: ItemId,
        tool_call_id: ToolCallId,
        tool_name: String,
        preview: Option<ToolPreview>,
        status: ToolCallStatus,
    },
    ErrorNotice {
        id: ItemId,
        error: ErrorInfo,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssistantDraft {
    pub item_id: ItemId,
    pub blocks: Vec<AssistantBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSnapshot {
    pub session_id: SessionId,
    pub workspace_path: String,
    pub provider: String,
    pub model: String,
    pub last_event_seq: u64,
    pub stream_epoch: u64,
    pub active_turn: Option<ActiveTurn>,
    pub last_turn: Option<FinishedTurn>,
    pub items: Vec<Item>,
    #[serde(default)]
    pub queued_inputs: Vec<QueuedInput>,
    #[serde(default)]
    pub queue_paused: bool,
    #[serde(default)]
    pub background_tasks: Vec<TaskSummary>,
    pub pending_approval: Option<ApprovalRequest>,
    pub assistant_draft: Option<AssistantDraft>,
    #[serde(default)]
    pub loaded_instructions: Vec<LoadedInstruction>,
    /// Cumulative usage recorded for this session.
    #[serde(default)]
    pub usage: TokenUsage,
}
