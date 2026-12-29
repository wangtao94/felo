//! Adapts OpenAI Chat Completions streams into runtime model events.

use std::{collections::BTreeMap, fmt, time::Duration};

use async_trait::async_trait;
use felo_core::{
    ChatMessage, ModelEvent, ModelProvider, ModelRequest, ModelStream, ProposedToolCall,
    ProviderError, StopReason,
};
use felo_protocol::{OpaqueBlock, TokenUsage};
use reqwest::{Client, Url, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    http::{self, StreamAssembler, StreamStep, reqwest_error_message, status_error},
    sse::SseEvent,
    tool_result_content,
};

const OPAQUE_SCHEMA_VERSION: u32 = 1;

/// Endpoint, authentication, and timeouts for connecting and reading.
#[derive(Clone)]
pub struct OpenAiChatConfig {
    pub api_key: Option<String>,
    pub base_url: String,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub include_usage: bool,
}

impl Default for OpenAiChatConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            base_url: "https://api.openai.com/v1".into(),
            connect_timeout: Duration::from_secs(15),
            read_timeout: Duration::from_secs(60),
            include_usage: true,
        }
    }
}

impl fmt::Debug for OpenAiChatConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiChatConfig")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("include_usage", &self.include_usage)
            .finish_non_exhaustive()
    }
}

/// Consumes OpenAI Chat Completions-compatible SSE responses over HTTP.
pub struct OpenAiChatProvider {
    config: OpenAiChatConfig,
    endpoint: Url,
    client: Client,
}

impl fmt::Debug for OpenAiChatProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiChatProvider")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl OpenAiChatProvider {
    pub const PROVIDER_NAME: &str = "openai_chat";

    pub fn new(mut config: OpenAiChatConfig) -> Result<Self, ProviderError> {
        let endpoint = http::endpoint(&config.base_url, "chat/completions", "OpenAI Chat")?;
        let mut headers = header::HeaderMap::new();
        if let Some(key) = config.api_key.as_mut() {
            *key = key.trim().into();
            if !key.is_empty() {
                let mut bearer = header::HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| ProviderError::Auth("invalid API key header value".into()))?;
                bearer.set_sensitive(true);
                headers.insert(header::AUTHORIZATION, bearer);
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
                    "failed to build OpenAI Chat client",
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
impl ModelProvider for OpenAiChatProvider {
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
                .json(&request_body(request, self.config.include_usage)),
            cancel,
            "OpenAI Chat",
            self.config.api_key.clone(),
            OpenAiChatAssembler::default(),
        )
        .await
    }
}

fn request_body(request: ModelRequest, include_usage: bool) -> Value {
    let mut messages = Vec::new();
    if let Some(prompt) = request.system_prompt.filter(|prompt| !prompt.is_empty()) {
        messages.push(json!({"role": "system", "content": prompt}));
    }
    let last_user_idx = request
        .messages
        .iter()
        .rposition(|message| matches!(message, ChatMessage::User { .. }));
    let history = request.messages.into_iter().enumerate();
    messages.extend(history.map(|(idx, message)| match message {
        ChatMessage::User { text } => json!({"role": "user", "content": text}),
        ChatMessage::Assistant {
            text,
            tool_calls,
            opaque_blocks,
        } => {
            let content = (!text.is_empty() || tool_calls.is_empty()).then_some(text);
            let mut message = json!({"role": "assistant", "content": content});
            if !tool_calls.is_empty() {
                message["tool_calls"] = Value::Array(
                    tool_calls
                        .into_iter()
                        .map(|call| {
                            json!({"id": call.id, "type": "function", "function": {
                                "name": call.name, "arguments": call.arguments.to_string()
                            }})
                        })
                        .collect(),
                );
            }
            if last_user_idx.is_some_and(|user_idx| idx > user_idx)
                && let Some((field, text)) =
                    opaque_blocks.iter().rev().find_map(continuation_reasoning)
            {
                message[field] = Value::String(text.to_owned());
            }
            message
        }
        ChatMessage::ToolResult {
            tool_call_id,
            outcome,
            ..
        } => {
            let content = tool_result_content(outcome);
            json!({"role": "tool", "tool_call_id": tool_call_id, "content": content})
        }
    }));
    let mut body = json!({"model": request.model, "stream": true, "messages": messages});
    if include_usage {
        body["stream_options"] = json!({"include_usage": true});
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(request.tools.into_iter().map(|tool| {
            json!({"type": "function", "function": {
                "name": tool.name, "description": tool.description, "parameters": tool.input_schema
            }})
        }).collect());
    }
    body
}

fn continuation_reasoning(block: &OpaqueBlock) -> Option<(&str, &str)> {
    if block.provider != OpenAiChatProvider::PROVIDER_NAME
        || block.schema_version != OPAQUE_SCHEMA_VERSION
    {
        return None;
    }
    let field = block.data.get("field")?.as_str()?;
    let text = block.data.get("text")?.as_str()?;
    (matches!(field, "reasoning_content" | "reasoning" | "reasoning_text") && !text.is_empty())
        .then_some((field, text))
}

#[derive(Deserialize)]
struct Chunk {
    #[serde(default)]
    choices: Vec<Choice>,
    usage: Option<Usage>,
}

#[derive(Deserialize)]
struct Choice {
    finish_reason: Option<String>,
    delta: Option<Delta>,
}

#[derive(Deserialize)]
struct Delta {
    reasoning_content: Option<String>,
    reasoning: Option<String>,
    reasoning_text: Option<String>,
    content: Option<String>,
    tool_calls: Option<Vec<ToolDelta>>,
}

#[derive(Deserialize)]
struct ToolDelta {
    index: u32,
    id: Option<String>,
    function: Option<FunctionDelta>,
}

#[derive(Deserialize, Default)]
struct FunctionDelta {
    name: Option<String>,
    arguments: Option<String>,
}

#[derive(Deserialize)]
struct Usage {
    prompt_tokens: u64,
    completion_tokens: u64,
    prompt_tokens_details: Option<PromptTokensDetails>,
}

#[derive(Deserialize)]
struct PromptTokensDetails {
    cached_tokens: Option<u64>,
}

#[derive(Default)]
struct PendingToolCall {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct OpenAiChatAssembler {
    reasoning_field: Option<&'static str>,
    reasoning_text: String,
    tools: BTreeMap<u32, PendingToolCall>,
    finish_reason: Option<String>,
    usage: Option<TokenUsage>,
}

impl StreamAssembler for OpenAiChatAssembler {
    fn push(&mut self, event: SseEvent) -> Result<StreamStep, ProviderError> {
        if event.data == "[DONE]" {
            return Ok(StreamStep::Finish(std::mem::take(self).finish()?));
        }
        let payload: Value = serde_json::from_str(&event.data).map_err(|err| {
            ProviderError::Protocol(format!("invalid OpenAI Chat event JSON: {err}"))
        })?;
        if let Some(error) = payload.get("error").filter(|value| !value.is_null()) {
            if error.is_object() {
                return Err(sse_error(error));
            }
            let summary = error
                .as_str()
                .map_or_else(|| error.to_string(), str::to_owned);
            return Err(ProviderError::Protocol(format!(
                "OpenAI Chat stream error: {summary}"
            )));
        }
        let chunk: Chunk = serde_json::from_value(payload)
            .map_err(|err| ProviderError::Protocol(format!("invalid OpenAI Chat chunk: {err}")))?;
        if let Some(usage) = chunk.usage {
            self.usage = Some(TokenUsage {
                input_tokens: usage.prompt_tokens,
                output_tokens: usage.completion_tokens,
                cache_read_tokens: usage
                    .prompt_tokens_details
                    .and_then(|details| details.cached_tokens),
                cache_write_tokens: None,
            });
        }
        let Some(choice) = chunk.choices.into_iter().next() else {
            return Ok(StreamStep::Continue(Vec::new()));
        };
        if let Some(reason) = choice.finish_reason.filter(|reason| !reason.is_empty()) {
            self.finish_reason = Some(reason);
        }
        let Some(delta) = choice.delta else {
            return Ok(StreamStep::Continue(Vec::new()));
        };
        for tool in delta.tool_calls.into_iter().flatten() {
            let pending = self.tools.entry(tool.index).or_default();
            let function = tool.function.unwrap_or_default();
            merge_tool_field(&mut pending.id, tool.id)?;
            merge_tool_field(&mut pending.name, function.name)?;
            if let Some(arguments) = function.arguments {
                pending.arguments.push_str(&arguments);
            }
        }
        let mut events = Vec::new();
        if let Some((field, value)) = [
            ("reasoning_content", delta.reasoning_content),
            ("reasoning", delta.reasoning),
            ("reasoning_text", delta.reasoning_text),
        ]
        .into_iter()
        .find_map(|(field, value)| {
            value
                .filter(|text| !text.is_empty())
                .map(|text| (field, text))
        }) {
            self.reasoning_field.get_or_insert(field);
            self.reasoning_text.push_str(&value);
            events.push(ModelEvent::ThinkingDelta(value));
        }
        if let Some(content) = delta.content.filter(|text| !text.is_empty()) {
            events.push(ModelEvent::TextDelta(content));
        }
        Ok(StreamStep::Continue(events))
    }

    fn finish(self) -> Result<Vec<ModelEvent>, ProviderError> {
        let mut events = Vec::new();
        let stop_reason = match self.finish_reason.as_deref() {
            None => {
                return Err(ProviderError::StreamBroken(
                    "missing OpenAI Chat finish reason".into(),
                ));
            }
            Some("length") => StopReason::MaxTokens,
            Some("stop") if self.tools.is_empty() => StopReason::EndTurn,
            Some("stop" | "tool_calls" | "function_call") => {
                if self.tools.is_empty() {
                    return Err(ProviderError::Protocol(
                        "missing completed tool calls".into(),
                    ));
                }
                // Validate the whole batch before yielding calls so none can run prematurely.
                for pending in self.tools.into_values() {
                    if pending.id.trim().is_empty() || pending.name.trim().is_empty() {
                        return Err(ProviderError::Protocol(
                            "missing tool call ID or name".into(),
                        ));
                    }
                    let arguments = if pending.arguments.trim().is_empty() {
                        json!({})
                    } else {
                        serde_json::from_str(&pending.arguments).map_err(|err| {
                            ProviderError::Protocol(format!(
                                "invalid tool call arguments JSON: {err}"
                            ))
                        })?
                    };
                    events.push(ModelEvent::ToolCallComplete(ProposedToolCall {
                        id: pending.id.into(),
                        name: pending.name,
                        arguments,
                    }));
                }
                StopReason::ToolUse
            }
            Some(other) => StopReason::Other(other.into()),
        };
        events.extend(self.usage.map(ModelEvent::Usage));
        if let Some(field) = self.reasoning_field
            && !self.reasoning_text.is_empty()
        {
            events.push(ModelEvent::OpaqueBlock(OpaqueBlock {
                provider: OpenAiChatProvider::PROVIDER_NAME.into(),
                schema_version: OPAQUE_SCHEMA_VERSION,
                data: json!({"field": field, "text": self.reasoning_text}),
            }));
        }
        events.push(ModelEvent::Done { stop_reason });
        Ok(events)
    }
}

fn merge_tool_field(current: &mut String, incoming: Option<String>) -> Result<(), ProviderError> {
    if let Some(incoming) = incoming.filter(|value| !value.is_empty()) {
        if current.is_empty() {
            *current = incoming;
        } else if *current != incoming {
            return Err(ProviderError::Protocol(
                "conflicting tool call ID or name".into(),
            ));
        }
    }
    Ok(())
}

fn sse_error(error: &Value) -> ProviderError {
    let message = error["message"]
        .as_str()
        .unwrap_or("OpenAI Chat stream error")
        .to_owned();
    for field in [&error["status"], &error["code"], &error["type"]] {
        let status = match field.as_str() {
            Some("invalid_api_key" | "authentication_error") => Some(401),
            Some("permission_denied" | "permission_error") => Some(403),
            Some("rate_limit_exceeded" | "rate_limit_error" | "insufficient_quota") => Some(429),
            Some("server_error" | "internal_error" | "overloaded_error") => Some(500),
            Some(code) => code.parse::<u16>().ok(),
            None => field.as_u64().and_then(|code| u16::try_from(code).ok()),
        };
        if let Some(status @ 400..=599) = status {
            return status_error(status, message);
        }
    }
    ProviderError::Protocol(message)
}
