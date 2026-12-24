//! Builds model context from the session journal.

use std::collections::{HashMap, HashSet, hash_map::Entry};

use felo_protocol::OpaqueBlock;

use crate::{
    error::CoreError,
    provider::{ChatMessage, ModelRequest, ProposedToolCall},
    store::{JournalEntry, JournalRecord, Session},
    tool::ToolSpec,
};

pub struct ContextInput<'a> {
    pub session: &'a Session,
    pub records: &'a [JournalRecord],
    pub tools: &'a [ToolSpec],
    pub system_prompt: Option<&'a str>,
}

/// Projects the session journal and current tool definitions into a model request.
pub trait ContextBuilder: Send + Sync {
    fn build(&self, input: ContextInput<'_>) -> Result<ModelRequest, CoreError>;
}

pub struct FullHistoryContextBuilder;

#[derive(Default)]
struct AssistantMessage {
    text: String,
    tool_calls: Vec<ProposedToolCall>,
    opaque_blocks: Vec<OpaqueBlock>,
}

impl AssistantMessage {
    fn into_message(self) -> ChatMessage {
        ChatMessage::Assistant {
            text: self.text,
            tool_calls: self.tool_calls,
            opaque_blocks: self.opaque_blocks,
        }
    }
}

impl ContextBuilder for FullHistoryContextBuilder {
    fn build(&self, input: ContextInput<'_>) -> Result<ModelRequest, CoreError> {
        let mut messages = Vec::new();
        let mut assistant: Option<AssistantMessage> = None;
        let mut proposals = HashMap::new();
        let mut pending = HashSet::new();

        for record in input.records {
            if !pending.is_empty()
                && matches!(
                    record.entry,
                    JournalEntry::TurnStarted { .. }
                        | JournalEntry::TurnFinished { .. }
                        | JournalEntry::AssistantMessageCommitted { .. }
                )
            {
                return Err(CoreError::InvalidHistory(format!(
                    "unpaired tool proposals before record {}",
                    record.record_seq
                )));
            }
            match &record.entry {
                JournalEntry::TurnStarted { .. }
                | JournalEntry::TurnFinished { .. }
                | JournalEntry::ToolExecutionFinished { .. } => {
                    messages.extend(assistant.take().map(AssistantMessage::into_message));
                }
                _ => {}
            }

            match &record.entry {
                JournalEntry::TurnStarted { text, .. } => {
                    messages.push(ChatMessage::User { text: text.clone() });
                }
                JournalEntry::AssistantMessageCommitted {
                    text,
                    opaque_blocks,
                    ..
                } => {
                    let message = assistant.get_or_insert_with(AssistantMessage::default);
                    message.text.push_str(text);
                    // Only the originating provider can interpret its opaque continuation data.
                    message.opaque_blocks.extend(
                        opaque_blocks
                            .iter()
                            .filter(|block| block.provider == input.session.provider)
                            .cloned(),
                    );
                }
                JournalEntry::ToolCallProposed {
                    item_id,
                    tool_call_id,
                    tool_name,
                    arguments,
                    ..
                } => {
                    let Entry::Vacant(proposal) = proposals.entry(item_id) else {
                        return Err(CoreError::InvalidHistory(format!(
                            "duplicate tool proposal for item {item_id}"
                        )));
                    };
                    proposal.insert((tool_call_id, tool_name));
                    pending.insert(item_id);
                    let message = assistant.get_or_insert_with(AssistantMessage::default);
                    message.tool_calls.push(ProposedToolCall {
                        id: tool_call_id.clone(),
                        name: tool_name.clone(),
                        arguments: arguments.clone(),
                    });
                }
                JournalEntry::ToolExecutionFinished {
                    item_id, outcome, ..
                } => {
                    let Some(&(tool_call_id, tool_name)) = proposals.get(item_id) else {
                        return Err(CoreError::InvalidHistory(format!(
                            "tool result without a proposal for item {item_id}"
                        )));
                    };
                    if !pending.remove(item_id) {
                        return Err(CoreError::InvalidHistory(format!(
                            "duplicate tool result for item {item_id}"
                        )));
                    }
                    messages.push(ChatMessage::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        outcome: outcome.clone(),
                    });
                }
                _ => {}
            }
        }
        if !pending.is_empty() {
            return Err(CoreError::InvalidHistory(
                "unpaired tool proposals at the end of history".into(),
            ));
        }
        messages.extend(assistant.map(AssistantMessage::into_message));

        Ok(ModelRequest {
            model: input.session.model.clone(),
            system_prompt: input.system_prompt.map(str::to_owned),
            messages,
            tools: input.tools.to_vec(),
        })
    }
}
