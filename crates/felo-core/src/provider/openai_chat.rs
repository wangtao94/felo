//! Adapts OpenAI Chat Completions streams into runtime model events.

use std::{collections::BTreeMap, error::Error, fmt, time::Duration};

use async_trait::async_trait;
use felo_protocol::{TokenUsage, ToolCallOutcome};
use reqwest::{Client, Response, Url, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{
    ChatMessage, ModelEvent, ModelProvider, ModelRequest, ModelStream, ProposedToolCall,
    StopReason, sse::SseDecoder,
};
use crate::ProviderError;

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
    pub fn new(mut config: OpenAiChatConfig) -> Result<Self, ProviderError> {
        let mut endpoint = Url::parse(&config.base_url)
            .ok()
            .filter(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
            })
            .ok_or_else(|| ProviderError::Protocol("invalid OpenAI Chat base URL".into()))?;
        endpoint.set_path(&format!(
            "{}/chat/completions",
            endpoint.path().trim_end_matches('/')
        ));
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

    async fn start(&self, request: ModelRequest) -> Result<Response, ProviderError> {
        let mut response = self
            .client
            .post(self.endpoint.clone())
            .header(header::ACCEPT, "text/event-stream")
            .json(&request_body(request, self.config.include_usage))
            .send()
            .await
            .map_err(|err| {
                ProviderError::Network(reqwest_error_message(
                    "OpenAI Chat request failed",
                    err,
                    self.config.api_key.as_deref(),
                ))
            })?;
        let status = response.status();
        let headers = response.headers();
        let is_sse = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case("text/event-stream")
            });
        if status.is_success() && is_sse {
            return Ok(response);
        }
        let retry_after = headers
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let summary = response_summary(&mut response).await;
        let message = if status.is_success() {
            format!("expected text/event-stream (HTTP {status}): {summary}")
        } else if let (429, Some(retry_after)) = (status.as_u16(), retry_after) {
            format!("HTTP {status} (Retry-After: {retry_after}): {summary}")
        } else {
            format!("HTTP {status}: {summary}")
        };
        Err(status_error(
            status.as_u16(),
            redact(message, self.config.api_key.as_deref()),
        ))
    }
}

#[async_trait]
impl ModelProvider for OpenAiChatProvider {
    fn provider_name(&self) -> &str {
        "openai_chat"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let (tx, rx) = mpsc::channel(64);
        let response = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(rx),
            response = self.start(request) => response,
        };
        if cancel.is_cancelled() {
            return Ok(rx);
        }
        tokio::spawn(read_stream(
            response?,
            tx,
            cancel,
            self.config.api_key.clone(),
        ));
        Ok(rx)
    }
}

fn request_body(request: ModelRequest, include_usage: bool) -> Value {
    let mut messages = Vec::new();
    if let Some(prompt) = request.system_prompt.filter(|prompt| !prompt.is_empty()) {
        messages.push(json!({"role": "system", "content": prompt}));
    }
    messages.extend(request.messages.into_iter().map(|message| match message {
        ChatMessage::User { text } => json!({"role": "user", "content": text}),
        ChatMessage::Assistant {
            text, tool_calls, ..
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
            message
        }
        ChatMessage::ToolResult {
            tool_call_id,
            outcome,
            ..
        } => {
            let content = match outcome {
                ToolCallOutcome::Succeeded { output } => output.content,
                ToolCallOutcome::InterruptedUnknown => json!({
                    "type": "interrupted_unknown", "message": "Side effect status is unknown."
                })
                .to_string(),
                outcome => json!(outcome).to_string(),
            };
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

async fn response_summary(response: &mut Response) -> String {
    const LIMIT: usize = 8 * 1024;
    let mut bytes = Vec::new();
    while bytes.len() < LIMIT {
        let Ok(Some(chunk)) = response.chunk().await else {
            break;
        };
        bytes.extend_from_slice(&chunk[..chunk.len().min(LIMIT - bytes.len())]);
    }
    if let Ok(body) = serde_json::from_slice::<Value>(&bytes)
        && let Some(message) = body["error"]["message"].as_str()
    {
        return message.into();
    }
    String::from_utf8_lossy(&bytes).trim().into()
}

fn redact(message: String, key: Option<&str>) -> String {
    let Some(key) = key.filter(|key| !key.is_empty()) else {
        return message;
    };
    let quoted = json!(key).to_string();
    let escaped = &quoted[1..quoted.len() - 1];
    let message = if escaped != key {
        message.replace(escaped, "[REDACTED]")
    } else {
        message
    };
    message.replace(key, "[REDACTED]")
}

fn reqwest_error_message(context: &str, err: reqwest::Error, key: Option<&str>) -> String {
    let err = err.without_url();
    let mut message = format!("{context}: {err}");
    // `reqwest`'s display text gives the error category. The source chain explains
    // why the connection or read failed.
    let mut source = err.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    redact(message, key)
}

fn status_error(status: u16, message: String) -> ProviderError {
    match status {
        401 | 403 => ProviderError::Auth(message),
        429 => ProviderError::RateLimited(message),
        408 | 500..=599 => ProviderError::Network(message),
        _ => ProviderError::Protocol(message),
    }
}

async fn read_stream(
    mut response: Response,
    tx: mpsc::Sender<Result<ModelEvent, ProviderError>>,
    cancel: CancellationToken,
    key: Option<String>,
) {
    let mut decoder = SseDecoder::default();
    let mut assembler = ChatStreamAssembler::default();
    let send = |event| async {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => false,
            result = tx.send(event) => result.is_ok(),
        }
    };
    let result = async {
        loop {
            let chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(Vec::new()),
                _ = tx.closed() => return Ok(Vec::new()),
                chunk = response.chunk() => chunk,
            }
            .map_err(|err| {
                ProviderError::StreamBroken(reqwest_error_message(
                    "OpenAI Chat response interrupted",
                    err,
                    key.as_deref(),
                ))
            })?;
            let (mut input, mut event) = match &chunk {
                Some(bytes) => {
                    let mut input = bytes.as_ref();
                    let event = decoder.next(&mut input)?;
                    (input, event)
                }
                None => (&[][..], std::mem::take(&mut decoder).finish()?),
            };
            while let Some(data) = event {
                if data == "[DONE]" {
                    return assembler.finish();
                }
                if let Some(text) = assembler.push(&data, key.as_deref())?
                    && !send(Ok(ModelEvent::TextDelta(text))).await
                {
                    return Ok(Vec::new());
                }
                event = decoder.next(&mut input)?;
            }
            if chunk.is_none() {
                return assembler.finish();
            }
        }
    }
    .await;
    // Drop the response first so backpressure on the terminal event cannot keep the stream open.
    drop(response);
    match result {
        Ok(events) => {
            for event in events {
                if !send(Ok(event)).await {
                    break;
                }
            }
        }
        Err(error) => {
            send(Err(error)).await;
        }
    }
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
}

#[derive(Default)]
struct PendingToolCall {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct ChatStreamAssembler {
    tools: BTreeMap<u32, PendingToolCall>,
    finish_reason: Option<String>,
    usage: Option<TokenUsage>,
}

impl ChatStreamAssembler {
    fn push(&mut self, data: &str, key: Option<&str>) -> Result<Option<String>, ProviderError> {
        let payload: Value = serde_json::from_str(data).map_err(|err| {
            ProviderError::Protocol(redact(
                format!("invalid OpenAI Chat event JSON: {err}"),
                key,
            ))
        })?;
        if let Some(error) = payload.get("error").filter(|value| !value.is_null()) {
            if error.is_object() {
                return Err(sse_error(error, key));
            }
            let summary = error
                .as_str()
                .map_or_else(|| error.to_string(), str::to_owned);
            return Err(ProviderError::Protocol(redact(
                format!("OpenAI Chat stream error: {summary}"),
                key,
            )));
        }
        let chunk: Chunk = serde_json::from_value(payload).map_err(|err| {
            ProviderError::Protocol(redact(format!("invalid OpenAI Chat chunk: {err}"), key))
        })?;
        if let Some(usage) = chunk.usage {
            self.usage = Some(TokenUsage {
                input_tokens: usage.prompt_tokens,
                output_tokens: usage.completion_tokens,
            });
        }
        let Some(choice) = chunk.choices.into_iter().next() else {
            return Ok(None);
        };
        if let Some(reason) = choice.finish_reason.filter(|reason| !reason.is_empty()) {
            self.finish_reason = Some(reason);
        }
        let Some(delta) = choice.delta else {
            return Ok(None);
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
        Ok(delta.content.filter(|text| !text.is_empty()))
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

fn sse_error(error: &Value, key: Option<&str>) -> ProviderError {
    let message = redact(
        error["message"]
            .as_str()
            .unwrap_or("OpenAI Chat stream error")
            .into(),
        key,
    );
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

#[cfg(test)]
mod tests;
