//! Adapts Anthropic Messages streams into runtime model events.

use std::{collections::BTreeMap, fmt, time::Duration};

use async_trait::async_trait;
use felo_core::{
    ChatMessage, ModelEvent, ModelProvider, ModelRequest, ModelStream, ProposedToolCall,
    ProviderError, StopReason,
};
use felo_protocol::{OpaqueBlock, TokenUsage, ToolCallOutcome};
use reqwest::{Client, Url, header};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    http::{self, StreamAssembler, StreamStep, reqwest_error_message},
    sse::SseEvent,
    tool_result_content,
};

const OPAQUE_SCHEMA_VERSION: u32 = 1;

/// Thinking mode requested from Anthropic Messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnthropicThinking {
    Budget { budget_tokens: u32 },
    Adaptive,
}

impl AnthropicThinking {
    /// Suggests a thinking mode for known Claude model IDs.
    ///
    /// Callers may opt in by assigning the result to [`AnthropicConfig::thinking`].
    pub fn suggested_for_model(model: &str) -> Option<Self> {
        let model = model.trim_ascii().to_ascii_lowercase();
        let mut id = model.as_str();
        if let Some((base, version)) = id.rsplit_once("-v")
            && !version.is_empty()
            && version.bytes().all(|byte| byte.is_ascii_digit())
        {
            id = base;
        }
        if let Some((base, date)) = id.rsplit_once('-')
            && date.len() == 8
            && date.bytes().all(|byte| byte.is_ascii_digit())
        {
            id = base;
        }

        match id {
            "claude-opus-4-6" | "claude-opus-4.6" | "claude-sonnet-4-6" | "claude-sonnet-4.6" => {
                Some(Self::Adaptive)
            }
            "claude-3-7-sonnet"
            | "claude-3.7-sonnet"
            | "claude-3-7-sonnet-latest"
            | "claude-3.7-sonnet-latest"
            | "claude-sonnet-4"
            | "claude-sonnet-4-0"
            | "claude-sonnet-4.0"
            | "claude-opus-4"
            | "claude-opus-4-0"
            | "claude-opus-4.0"
            | "claude-opus-4-1"
            | "claude-opus-4.1"
            | "claude-sonnet-4-5"
            | "claude-sonnet-4.5"
            | "claude-opus-4-5"
            | "claude-opus-4.5"
            | "claude-haiku-4-5"
            | "claude-haiku-4.5" => Some(Self::Budget {
                budget_tokens: 4096,
            }),
            _ => None,
        }
    }
}

/// Endpoint, authentication, output limit, thinking mode, and timeouts for Anthropic Messages.
#[derive(Clone)]
pub struct AnthropicConfig {
    pub api_key: Option<String>,
    pub base_url: String,
    pub anthropic_version: String,
    pub max_tokens: u32,
    pub thinking: Option<AnthropicThinking>,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
}

impl Default for AnthropicConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            base_url: "https://api.anthropic.com/v1".into(),
            anthropic_version: "2023-06-01".into(),
            max_tokens: 8192,
            thinking: None,
            connect_timeout: Duration::from_secs(15),
            read_timeout: Duration::from_secs(60),
        }
    }
}

impl fmt::Debug for AnthropicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnthropicConfig")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("max_tokens", &self.max_tokens)
            .field("thinking", &self.thinking)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .finish_non_exhaustive()
    }
}

/// Consumes Anthropic Messages SSE responses and preserves continuation blocks.
pub struct AnthropicProvider {
    config: AnthropicConfig,
    endpoint: Url,
    client: Client,
}

impl fmt::Debug for AnthropicProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnthropicProvider")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AnthropicProvider {
    pub const PROVIDER_NAME: &str = "anthropic";

    pub fn new(mut config: AnthropicConfig) -> Result<Self, ProviderError> {
        let endpoint = http::endpoint(&config.base_url, "messages", "Anthropic")?;
        if config.max_tokens == 0 {
            return Err(ProviderError::Protocol(
                "Anthropic max_tokens must be positive".into(),
            ));
        }
        if let Some(AnthropicThinking::Budget { budget_tokens }) = &config.thinking
            && !(1024..config.max_tokens).contains(budget_tokens)
        {
            return Err(ProviderError::Protocol(
                "Anthropic thinking budget_tokens must be at least 1024 and less than max_tokens"
                    .into(),
            ));
        }
        let version = config.anthropic_version.trim();
        if version.is_empty() {
            return Err(ProviderError::Protocol("missing anthropic-version".into()));
        }
        let version = header::HeaderValue::from_str(version).map_err(|_| {
            ProviderError::Protocol("invalid anthropic-version header value".into())
        })?;
        let mut headers = header::HeaderMap::new();
        headers.insert("anthropic-version", version);
        if let Some(key) = config.api_key.as_mut() {
            *key = key.trim().into();
            if !key.is_empty() {
                let mut value = header::HeaderValue::from_str(key)
                    .map_err(|_| ProviderError::Auth("invalid API key header value".into()))?;
                value.set_sensitive(true);
                headers.insert("x-api-key", value);
            }
        }
        let client = Client::builder()
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(config.connect_timeout)
            .read_timeout(config.read_timeout)
            .build()
            .map_err(|err| {
                ProviderError::Network(reqwest_error_message(
                    "failed to build Anthropic client",
                    err,
                    config.api_key.as_deref(),
                ))
            })?;
        Ok(Self {
            config,
            endpoint,
            client,
        })
    }
}

#[async_trait]
impl ModelProvider for AnthropicProvider {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == Self::PROVIDER_NAME
    }

    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        http::start_sse_stream(
            self.client
                .post(self.endpoint.clone())
                .json(&request_body(request, &self.config)),
            cancel,
            "Anthropic",
            self.config.api_key.clone(),
            AnthropicAssembler::default(),
        )
        .await
    }
}

fn request_body(request: ModelRequest, config: &AnthropicConfig) -> Value {
    let mut messages = Vec::new();
    let mut user_content = Vec::new();
    for message in request.messages {
        match message {
            ChatMessage::User { text } => user_content.push(json!({"type": "text", "text": text})),
            ChatMessage::ToolResult {
                tool_call_id,
                outcome,
                ..
            } => {
                let is_error = !matches!(outcome, ToolCallOutcome::Succeeded { .. });
                user_content.push(json!({
                    "type": "tool_result",
                    "tool_use_id": tool_call_id,
                    "content": tool_result_content(outcome),
                    "is_error": is_error
                }));
            }
            ChatMessage::Assistant {
                text,
                tool_calls,
                opaque_blocks,
            } => {
                let mut content: Vec<_> = opaque_blocks
                    .into_iter()
                    .filter(|block| {
                        block.provider == AnthropicProvider::PROVIDER_NAME
                            && block.schema_version == OPAQUE_SCHEMA_VERSION
                    })
                    .map(|block| block.data)
                    .collect();
                if !text.is_empty() {
                    content.push(json!({"type": "text", "text": text}));
                }
                content.extend(tool_calls.into_iter().map(|call| {
                    json!({"type": "tool_use", "id": call.id, "name": call.name, "input": call.arguments})
                }));
                if !content.is_empty() {
                    if !user_content.is_empty() {
                        messages.push(
                            json!({"role": "user", "content": std::mem::take(&mut user_content)}),
                        );
                    }
                    messages.push(json!({"role": "assistant", "content": content}));
                }
            }
        }
    }
    if !user_content.is_empty() {
        messages.push(json!({"role": "user", "content": user_content}));
    }
    let mut body = json!({"model": request.model, "max_tokens": config.max_tokens, "stream": true, "messages": messages});
    if let Some(thinking) = &config.thinking {
        body["thinking"] = match thinking {
            AnthropicThinking::Budget { budget_tokens } => {
                json!({"type": "enabled", "budget_tokens": budget_tokens})
            }
            AnthropicThinking::Adaptive => json!({"type": "adaptive"}),
        };
    }
    if let Some(prompt) = request.system_prompt.filter(|prompt| !prompt.is_empty()) {
        body["system"] = json!(prompt);
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(request.tools.into_iter().map(|tool| {
            json!({"name": tool.name, "description": tool.description, "input_schema": tool.input_schema})
        }).collect());
    }
    body
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Frame {
    MessageStart {
        message: MessageStart,
    },
    ContentBlockStart {
        index: u32,
        content_block: ContentBlock,
    },
    ContentBlockDelta {
        index: u32,
        delta: Value,
    },
    ContentBlockStop {
        index: u32,
    },
    MessageDelta {
        delta: MessageDelta,
        usage: Option<Usage>,
    },
    MessageStop,
    Error {
        error: StreamError,
    },
    #[serde(other)]
    Ignore,
}

#[derive(Deserialize)]
struct MessageStart {
    usage: Option<Usage>,
}

#[derive(Deserialize)]
struct MessageDelta {
    stop_reason: Option<String>,
}

#[derive(Default, Deserialize)]
struct Usage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ContentBlock {
    Text {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        #[serde(default = "empty_object")]
        input: Value,
    },
    Thinking {
        #[serde(default)]
        thinking: String,
        #[serde(default)]
        signature: String,
    },
    RedactedThinking {
        #[serde(flatten)]
        fields: Map<String, Value>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ContentDelta {
    TextDelta {
        text: String,
    },
    InputJsonDelta {
        partial_json: String,
    },
    ThinkingDelta {
        thinking: String,
    },
    SignatureDelta {
        signature: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct StreamError {
    #[serde(rename = "type")]
    kind: String,
    message: String,
}

struct PendingTool {
    id: String,
    name: String,
    input: Value,
    partial_json: String,
}

enum Block {
    Text,
    Tool(PendingTool),
    Thinking { thinking: String, signature: String },
    RedactedThinking(Value),
}

enum CompletedBlock {
    Tool(PendingTool),
    Opaque(Value),
}

#[derive(Default)]
struct AnthropicAssembler {
    active: BTreeMap<u32, Block>,
    completed: BTreeMap<u32, CompletedBlock>,
    stop_reason: Option<String>,
    usage: Option<Usage>,
}

impl AnthropicAssembler {
    fn start_block(
        &mut self,
        index: u32,
        content: ContentBlock,
        events: &mut Vec<ModelEvent>,
    ) -> Result<(), ProviderError> {
        let block = match content {
            ContentBlock::Text { text } => {
                emit_text(text, events);
                Block::Text
            }
            ContentBlock::ToolUse { id, name, input } => Block::Tool(PendingTool {
                id,
                name,
                input,
                partial_json: String::new(),
            }),
            ContentBlock::Thinking {
                thinking,
                signature,
            } => {
                if !thinking.is_empty() {
                    events.push(ModelEvent::ThinkingDelta(thinking.clone()));
                }
                Block::Thinking {
                    thinking,
                    signature,
                }
            }
            ContentBlock::RedactedThinking { mut fields } => {
                events.push(ModelEvent::ThinkingRedacted);
                fields.insert("type".into(), json!("redacted_thinking"));
                Block::RedactedThinking(Value::Object(fields))
            }
            ContentBlock::Unknown => return Ok(()),
        };
        if self.active.insert(index, block).is_some() || self.completed.contains_key(&index) {
            return Err(ProviderError::Protocol(format!(
                "duplicate Anthropic content block index: {index}"
            )));
        }
        Ok(())
    }

    fn block_delta(
        &mut self,
        index: u32,
        delta: Value,
        events: &mut Vec<ModelEvent>,
    ) -> Result<(), ProviderError> {
        let Some(block) = self.active.get_mut(&index) else {
            return Ok(());
        };
        let delta = serde_json::from_value(delta).map_err(|err| {
            ProviderError::Protocol(format!("invalid Anthropic content delta: {err}"))
        })?;
        match (block, delta) {
            (Block::Text, ContentDelta::TextDelta { text }) => emit_text(text, events),
            (Block::Tool(tool), ContentDelta::InputJsonDelta { partial_json }) => {
                tool.partial_json.push_str(&partial_json)
            }
            (Block::Thinking { thinking, .. }, ContentDelta::ThinkingDelta { thinking: delta }) => {
                thinking.push_str(&delta);
                if !delta.is_empty() {
                    events.push(ModelEvent::ThinkingDelta(delta));
                }
            }
            (
                Block::Thinking { signature, .. },
                ContentDelta::SignatureDelta { signature: delta },
            ) => signature.push_str(&delta),
            _ => {}
        }
        Ok(())
    }

    fn stop_block(&mut self, index: u32) {
        let block = match self.active.remove(&index) {
            Some(Block::Tool(tool)) => CompletedBlock::Tool(tool),
            Some(Block::Thinking {
                thinking,
                signature,
            }) => CompletedBlock::Opaque(
                json!({"type": "thinking", "thinking": thinking, "signature": signature}),
            ),
            Some(Block::RedactedThinking(data)) => CompletedBlock::Opaque(data),
            _ => return,
        };
        self.completed.insert(index, block);
    }

    fn update_usage(&mut self, usage: Option<Usage>) {
        if let Some(update) = usage {
            let usage = self.usage.get_or_insert_with(Usage::default);
            usage.input_tokens = update.input_tokens.or(usage.input_tokens);
            usage.output_tokens = update.output_tokens.or(usage.output_tokens);
            usage.cache_read_input_tokens = update
                .cache_read_input_tokens
                .or(usage.cache_read_input_tokens);
            usage.cache_creation_input_tokens = update
                .cache_creation_input_tokens
                .or(usage.cache_creation_input_tokens);
        }
    }

    fn complete(&mut self) -> Result<Vec<ModelEvent>, ProviderError> {
        let reason = self
            .stop_reason
            .take()
            .ok_or_else(|| ProviderError::StreamBroken("missing Anthropic stop reason".into()))?;
        if !self.active.is_empty() {
            return Err(ProviderError::StreamBroken(
                "unfinished Anthropic content blocks".into(),
            ));
        }

        // Assemble the complete batch before yielding executable tool calls.
        let mut events = Vec::new();
        let mut tools = Vec::new();
        for block in std::mem::take(&mut self.completed).into_values() {
            match block {
                CompletedBlock::Opaque(data) => events.push(ModelEvent::OpaqueBlock(OpaqueBlock {
                    provider: AnthropicProvider::PROVIDER_NAME.into(),
                    schema_version: OPAQUE_SCHEMA_VERSION,
                    data,
                })),
                CompletedBlock::Tool(tool) => {
                    tools.push(ModelEvent::ToolCallComplete(tool.complete()?))
                }
            }
        }
        let stop_reason = match reason.as_str() {
            "end_turn" if tools.is_empty() => StopReason::EndTurn,
            "tool_use" if !tools.is_empty() => StopReason::ToolUse,
            "max_tokens" => StopReason::MaxTokens,
            _ => StopReason::Other(reason),
        };
        events.extend(tools);
        if let Some(raw) = self.usage.take() {
            events.push(ModelEvent::Usage(TokenUsage {
                input_tokens: raw
                    .input_tokens
                    .unwrap_or(0)
                    .saturating_add(raw.cache_read_input_tokens.unwrap_or(0))
                    .saturating_add(raw.cache_creation_input_tokens.unwrap_or(0)),
                output_tokens: raw.output_tokens.unwrap_or(0),
                cache_read_tokens: raw.cache_read_input_tokens,
                cache_write_tokens: raw.cache_creation_input_tokens,
            }));
        }
        events.push(ModelEvent::Done { stop_reason });
        Ok(events)
    }
}

impl StreamAssembler for AnthropicAssembler {
    fn push(&mut self, event: SseEvent) -> Result<StreamStep, ProviderError> {
        let mut payload: Map<String, Value> = serde_json::from_str(&event.data).map_err(|err| {
            ProviderError::Protocol(format!("invalid Anthropic event JSON: {err}"))
        })?;
        if let Some(event) = event.event.filter(|event| !event.is_empty()) {
            payload.insert("type".into(), Value::String(event));
        }
        let frame = serde_json::from_value(Value::Object(payload))
            .map_err(|err| ProviderError::Protocol(format!("invalid Anthropic event: {err}")))?;
        let mut events = Vec::new();
        match frame {
            Frame::MessageStart { message } => self.update_usage(message.usage),
            Frame::ContentBlockStart {
                index,
                content_block,
            } => self.start_block(index, content_block, &mut events)?,
            Frame::ContentBlockDelta { index, delta } => {
                self.block_delta(index, delta, &mut events)?
            }
            Frame::ContentBlockStop { index } => self.stop_block(index),
            Frame::MessageDelta { delta, usage } => {
                if let Some(reason) = delta.stop_reason.filter(|reason| !reason.is_empty()) {
                    self.stop_reason = Some(reason);
                }
                self.update_usage(usage);
            }
            Frame::MessageStop => return Ok(StreamStep::Finish(self.complete()?)),
            Frame::Error { error } => return Err(error.into_provider_error()),
            Frame::Ignore => {}
        }
        Ok(StreamStep::Continue(events))
    }

    fn finish(self) -> Result<Vec<ModelEvent>, ProviderError> {
        Err(ProviderError::StreamBroken(
            "Anthropic stream ended before message_stop".into(),
        ))
    }
}

impl PendingTool {
    fn complete(self) -> Result<ProposedToolCall, ProviderError> {
        if self.id.trim().is_empty() || self.name.trim().is_empty() {
            return Err(ProviderError::Protocol(
                "missing tool call ID or name".into(),
            ));
        }
        let arguments = if self.partial_json.trim().is_empty() {
            self.input
        } else {
            serde_json::from_str(&self.partial_json).map_err(|err| {
                ProviderError::Protocol(format!("invalid tool call arguments JSON: {err}"))
            })?
        };
        if !arguments.is_object() {
            return Err(ProviderError::Protocol(
                "tool call arguments must be a JSON object".into(),
            ));
        }
        Ok(ProposedToolCall {
            id: self.id.into(),
            name: self.name,
            arguments,
        })
    }
}

impl StreamError {
    fn into_provider_error(self) -> ProviderError {
        match self.kind.as_str() {
            "authentication_error" | "permission_error" => ProviderError::Auth(self.message),
            "rate_limit_error" => ProviderError::RateLimited(self.message),
            "overloaded_error" | "api_error" => ProviderError::Network(self.message),
            _ => ProviderError::Protocol(self.message),
        }
    }
}

fn emit_text(text: String, events: &mut Vec<ModelEvent>) {
    if !text.is_empty() {
        events.push(ModelEvent::TextDelta(text));
    }
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}
