use serde::{Deserialize, Serialize};

use crate::{
    ApprovalRequest, ErrorInfo, ItemId, OpaqueBlock, SessionId, ToolCallId, ToolCallStatus,
    ToolPreview, TurnId, TurnState,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Item {
    UserMessage {
        id: ItemId,
        text: String,
    },
    AssistantMessage {
        id: ItemId,
        text: String,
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
pub struct SessionSnapshot {
    pub session_id: SessionId,
    pub workspace_path: String,
    pub provider: String,
    pub model: String,
    pub last_event_seq: u64,
    pub stream_epoch: u64,
    pub turn_state: TurnState,
    pub active_turn_id: Option<TurnId>,
    pub items: Vec<Item>,
    pub pending_approval: Option<ApprovalRequest>,
}
