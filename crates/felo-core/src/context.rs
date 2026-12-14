//! 从事实账本生成当前模型所需的历史上下文。

use std::collections::HashMap;

use felo_protocol::OpaqueBlock;

use crate::{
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

/// 将会话账本和当前工具定义投影为模型请求。
pub trait ContextBuilder: Send + Sync {
    fn build(&self, input: ContextInput<'_>) -> ModelRequest;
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
    fn build(&self, input: ContextInput<'_>) -> ModelRequest {
        let mut messages = Vec::new();
        let mut assistant: Option<AssistantMessage> = None;
        let mut tool_names = HashMap::new();

        for record in input.records {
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
                    tool_names.clear();
                    messages.push(ChatMessage::User { text: text.clone() });
                }
                JournalEntry::AssistantMessageCommitted {
                    text,
                    opaque_blocks,
                    ..
                } => {
                    let message = assistant.get_or_insert_with(AssistantMessage::default);
                    message.text.push_str(text);
                    // 续传块只由原 Provider 解释，跨 Provider 回传会混入对方无法识别的私有数据。
                    message.opaque_blocks.extend(
                        opaque_blocks
                            .iter()
                            .filter(|block| block.provider == input.session.provider)
                            .cloned(),
                    );
                }
                JournalEntry::ToolCallProposed {
                    tool_call_id,
                    tool_name,
                    arguments,
                    ..
                } => {
                    tool_names.insert(tool_call_id, tool_name);
                    let message = assistant.get_or_insert_with(AssistantMessage::default);
                    message.tool_calls.push(ProposedToolCall {
                        id: tool_call_id.clone(),
                        name: tool_name.clone(),
                        arguments: arguments.clone(),
                    });
                }
                JournalEntry::ToolExecutionFinished {
                    tool_call_id,
                    outcome,
                    ..
                } => {
                    if let Some(tool_name) = tool_names.get(tool_call_id) {
                        messages.push(ChatMessage::ToolResult {
                            tool_call_id: tool_call_id.clone(),
                            tool_name: (*tool_name).clone(),
                            outcome: outcome.clone(),
                        });
                    }
                }
                _ => {}
            }
        }
        messages.extend(assistant.map(AssistantMessage::into_message));

        ModelRequest {
            model: input.session.model.clone(),
            system_prompt: input.system_prompt.map(str::to_owned),
            messages,
            tools: input.tools.to_vec(),
        }
    }
}
