use serde::{Deserialize, Serialize};

use crate::{
    ApprovalRequest, AssistantBlock, CommittedInput, ErrorInfo, InputId, InputMode, ItemId,
    LoadedInstruction, OpaqueBlock, QueuedInput, SessionId, TaskSummary, TokenUsage, ToolCallId,
    ToolCallStatus, ToolPreview, TurnId, TurnOutcome, TurnPhase,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub session_id: SessionId,
    pub turn_id: Option<TurnId>,
    pub stream_epoch: u64,
    pub event_seq: u64,
    pub payload: Event,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    SessionModelUpdated {
        provider: String,
        model: String,
    },
    InputQueued {
        input: QueuedInput,
    },
    InputModeChanged {
        input_id: InputId,
        mode: InputMode,
    },
    InputRemoved {
        input_id: InputId,
    },
    QueuePausedChanged {
        paused: bool,
    },
    BackgroundTaskUpdated {
        task: TaskSummary,
    },
    TurnStarted {
        inputs: Vec<CommittedInput>,
    },
    InputsCommitted {
        inputs: Vec<CommittedInput>,
    },
    TurnPhaseChanged {
        phase: TurnPhase,
    },
    ThinkingDelta {
        item_id: ItemId,
        delta: String,
    },
    ThinkingRedacted {
        item_id: ItemId,
    },
    TextDelta {
        item_id: ItemId,
        delta: String,
    },
    AssistantMessageCommitted {
        item_id: ItemId,
        blocks: Vec<AssistantBlock>,
        opaque_blocks: Vec<OpaqueBlock>,
    },
    ToolCallUpdated {
        item_id: ItemId,
        tool_call_id: ToolCallId,
        tool_name: String,
        preview: Option<ToolPreview>,
        status: ToolCallStatus,
    },
    ApprovalRequested {
        request: ApprovalRequest,
    },
    InstructionsLoaded {
        instructions: Vec<LoadedInstruction>,
    },
    UsageUpdated {
        usage: TokenUsage,
    },
    ErrorRaised {
        item_id: Option<ItemId>,
        error: ErrorInfo,
    },
    TurnFinished {
        outcome: TurnOutcome,
    },
}
