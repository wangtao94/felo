//! Defines the runtime's model provider interface and endpoint router.

mod router;

pub use router::ModelProviderRouter;

use async_trait::async_trait;
use felo_protocol::{OpaqueBlock, TokenUsage, ToolCallId, ToolCallOutcome};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{error::ProviderError, tool::ToolSpec};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProposedToolCall {
    pub id: ToolCallId,
    pub name: String,
    pub arguments: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChatMessage {
    User {
        text: String,
    },
    Assistant {
        text: String,
        tool_calls: Vec<ProposedToolCall>,
        opaque_blocks: Vec<OpaqueBlock>,
    },
    ToolResult {
        tool_call_id: ToolCallId,
        tool_name: String,
        outcome: ToolCallOutcome,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    /// Configured endpoint name used by the provider router.
    pub provider: String,
    pub model: String,
    pub system_prompt: Option<String>,
    pub messages: Vec<ChatMessage>,
    /// Index of the latest turn's first message, or zero if no turn has started.
    pub current_turn_start: usize,
    pub tools: Vec<ToolSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    EndTurn,
    ToolUse,
    MaxTokens,
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelEvent {
    ThinkingDelta(String),
    ThinkingRedacted,
    TextDelta(String),
    ToolCallComplete(ProposedToolCall),
    OpaqueBlock(OpaqueBlock),
    Usage(TokenUsage),
    Done { stop_reason: StopReason },
}

pub type ModelStream = mpsc::Receiver<Result<ModelEvent, ProviderError>>;

/// Turns model responses into a common event stream for the runtime.
#[async_trait]
pub trait ModelProvider: Send + Sync {
    /// Reports whether the harness can open a session for the given endpoint name.
    fn supports_provider(&self, provider: &str) -> bool;
    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError>;
}
