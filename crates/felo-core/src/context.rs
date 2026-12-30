//! Builds model context from the session journal.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet, hash_map::Entry},
};

use felo_protocol::{AssistantBlock, InputSource, OpaqueBlock, ToolCallOutcome};

use crate::{
    ProjectInstruction,
    error::CoreError,
    instructions::{format_base, format_scoped},
    provider::{ChatMessage, ModelRequest, ProposedToolCall},
    store::{JournalEntry, JournalRecord, Session},
    tool::ToolSpec,
};

pub struct ContextInput<'a> {
    pub session: &'a Session,
    pub records: &'a [JournalRecord],
    pub tools: &'a [ToolSpec],
    pub system_prompt: Option<&'a str>,
    pub project_instructions: &'a [ProjectInstruction],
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
        let mut current_turn_start = 0;
        let mut assistant: Option<AssistantMessage> = None;
        let mut proposals = HashMap::new();
        let mut pending = HashSet::new();

        let mut records = input.records.iter().peekable();
        while let Some(record) = records.next() {
            if !pending.is_empty()
                && matches!(
                    record.entry,
                    JournalEntry::TurnStarted { .. }
                        | JournalEntry::InputsCommitted { .. }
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
                | JournalEntry::InputsCommitted { .. }
                | JournalEntry::TurnFinished { .. }
                | JournalEntry::ToolExecutionFinished { .. } => {
                    messages.extend(assistant.take().map(AssistantMessage::into_message));
                }
                _ => {}
            }

            match &record.entry {
                JournalEntry::TurnStarted { inputs, .. }
                | JournalEntry::InputsCommitted { inputs, .. } => {
                    if matches!(record.entry, JournalEntry::TurnStarted { .. }) {
                        current_turn_start = messages.len();
                    }
                    let has_notification = inputs
                        .iter()
                        .any(|input| matches!(input.source, InputSource::TaskCompleted { .. }));
                    let text = inputs
                        .iter()
                        .map(|input| match input.source {
                            InputSource::User if has_notification => {
                                Cow::Owned(format!("[User input]\n{}", input.text))
                            }
                            InputSource::User => Cow::Borrowed(input.text.as_str()),
                            InputSource::TaskCompleted { .. } => Cow::Owned(format!(
                                "[Background task notification]\n{}",
                                input.text
                            )),
                        })
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    messages.push(ChatMessage::User { text });
                }
                JournalEntry::AssistantMessageCommitted {
                    blocks,
                    opaque_blocks,
                    ..
                } => {
                    let message = assistant.get_or_insert_with(AssistantMessage::default);
                    for block in blocks {
                        if let AssistantBlock::Text { text } = block {
                            message.text.push_str(text);
                        }
                    }
                    message.opaque_blocks.extend(opaque_blocks.iter().cloned());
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
                    turn_id,
                    item_id,
                    outcome,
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
                    let mut outcome = outcome.clone();
                    if let ToolCallOutcome::Succeeded { output } = &mut outcome {
                        let mut instructions = Vec::new();
                        while let Some(JournalRecord {
                            entry: JournalEntry::ScopedInstructionsLoaded { source, content, truncated, .. },
                            ..
                        }) = records.next_if(|record| matches!(
                            &record.entry,
                            JournalEntry::ScopedInstructionsLoaded { turn_id: scope_turn, item_id: scope_item, .. }
                                if scope_turn == turn_id && scope_item == item_id
                        )) {
                            instructions.push(ProjectInstruction {
                                source: source.clone(),
                                content: content.clone(),
                                truncated: *truncated,
                            });
                        }
                        if !instructions.is_empty() {
                            if !output.content.is_empty() {
                                output.content.push_str("\n\n");
                            }
                            output.content.push_str(&format_scoped(&instructions));
                        }
                    }
                    messages.push(ChatMessage::ToolResult {
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        outcome,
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

        let mut system_prompt = input.system_prompt.map(str::to_owned);
        if !input.project_instructions.is_empty() {
            let prompt = system_prompt.get_or_insert_with(String::new);
            if !prompt.is_empty() {
                prompt.push_str("\n\n");
            }
            prompt.push_str(&format_base(input.project_instructions));
        }

        Ok(ModelRequest {
            provider: input.session.provider.clone(),
            model: input.session.model.clone(),
            system_prompt,
            messages,
            current_turn_start,
            tools: input.tools.to_vec(),
        })
    }
}
