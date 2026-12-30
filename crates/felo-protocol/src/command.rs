use serde::{Deserialize, Serialize};

use crate::{ApprovalId, CommandId, InputId, InputMode, SessionId, TaskId, TurnId};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApprovalDecision {
    AllowOnce,
    Deny { reason: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    OpenSession {
        command_id: CommandId,
        session_id: SessionId,
    },
    UpdateSessionModel {
        command_id: CommandId,
        session_id: SessionId,
        provider: String,
        model: String,
    },
    Submit {
        command_id: CommandId,
        session_id: SessionId,
        text: String,
        #[serde(default)]
        mode: InputMode,
    },
    SetInputMode {
        command_id: CommandId,
        session_id: SessionId,
        input_id: InputId,
        mode: InputMode,
    },
    RemoveInput {
        command_id: CommandId,
        session_id: SessionId,
        input_id: InputId,
    },
    ResumeQueue {
        command_id: CommandId,
        session_id: SessionId,
    },
    StopTask {
        command_id: CommandId,
        session_id: SessionId,
        task_id: TaskId,
    },
    Cancel {
        command_id: CommandId,
        session_id: SessionId,
        turn_id: TurnId,
    },
    ResolveApproval {
        command_id: CommandId,
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
}

impl Command {
    pub fn command_id(&self) -> &CommandId {
        match self {
            Self::OpenSession { command_id, .. }
            | Self::UpdateSessionModel { command_id, .. }
            | Self::Submit { command_id, .. }
            | Self::SetInputMode { command_id, .. }
            | Self::RemoveInput { command_id, .. }
            | Self::ResumeQueue { command_id, .. }
            | Self::StopTask { command_id, .. }
            | Self::Cancel { command_id, .. }
            | Self::ResolveApproval { command_id, .. } => command_id,
        }
    }
}
