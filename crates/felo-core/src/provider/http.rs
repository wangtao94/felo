//! Shared transport for providers that stream over HTTP SSE.

use std::error::Error;

use reqwest::{RequestBuilder, Response, Url, header};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{
    ModelEvent, ModelStream,
    sse::{SseDecoder, SseEvent},
};
use crate::ProviderError;

pub(super) fn endpoint(base_url: &str, path: &str, protocol: &str) -> Result<Url, ProviderError> {
    let mut endpoint = Url::parse(base_url)
        .ok()
        .filter(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
        })
        .ok_or_else(|| ProviderError::Protocol(format!("invalid {protocol} base URL")))?;
    endpoint.set_path(&format!(
        "{}/{}",
        endpoint.path().trim_end_matches('/'),
        path
    ));
    Ok(endpoint)
}

pub(super) enum StreamStep {
    Continue(Vec<ModelEvent>),
    Finish(Vec<ModelEvent>),
}

pub(super) trait StreamAssembler {
    fn push(&mut self, event: SseEvent) -> Result<StreamStep, ProviderError>;
    fn finish(self) -> Result<Vec<ModelEvent>, ProviderError>;
}

pub(super) async fn start_sse_stream(
    request: RequestBuilder,
    cancel: CancellationToken,
    protocol: &'static str,
    key: Option<String>,
    assembler: impl StreamAssembler + Send + 'static,
) -> Result<ModelStream, ProviderError> {
    let (tx, rx) = mpsc::channel(64);
    let response = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Ok(rx),
        response = start(request, protocol) => response,
    };
    if cancel.is_cancelled() {
        return Ok(rx);
    }
    let response = response.map_err(|error| redact_error(error, key.as_deref()))?;
    tokio::spawn(drive_sse_stream(
        response, tx, cancel, protocol, key, assembler,
    ));
    Ok(rx)
}

async fn start(request: RequestBuilder, protocol: &str) -> Result<Response, ProviderError> {
    let mut response = request
        .header(header::ACCEPT, "text/event-stream")
        .send()
        .await
        .map_err(|err| {
            ProviderError::Network(reqwest_error_message(
                &format!("{protocol} request failed"),
                err,
                None,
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
    Err(status_error(status.as_u16(), message))
}

fn redact_error(error: ProviderError, key: Option<&str>) -> ProviderError {
    match error {
        ProviderError::Auth(message) => ProviderError::Auth(redact(message, key)),
        ProviderError::RateLimited(message) => ProviderError::RateLimited(redact(message, key)),
        ProviderError::Network(message) => ProviderError::Network(redact(message, key)),
        ProviderError::StreamBroken(message) => ProviderError::StreamBroken(redact(message, key)),
        ProviderError::Protocol(message) => ProviderError::Protocol(redact(message, key)),
    }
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

pub(super) fn reqwest_error_message(
    context: &str,
    err: reqwest::Error,
    key: Option<&str>,
) -> String {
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

pub(super) fn status_error(status: u16, message: String) -> ProviderError {
    match status {
        401 | 403 => ProviderError::Auth(message),
        429 => ProviderError::RateLimited(message),
        408 | 500..=599 => ProviderError::Network(message),
        _ => ProviderError::Protocol(message),
    }
}

async fn drive_sse_stream(
    mut response: Response,
    tx: mpsc::Sender<Result<ModelEvent, ProviderError>>,
    cancel: CancellationToken,
    protocol: &'static str,
    key: Option<String>,
    mut assembler: impl StreamAssembler,
) {
    let mut decoder = SseDecoder::default();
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
                    &format!("{protocol} response interrupted"),
                    err,
                    None,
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
            while let Some(frame) = event {
                match assembler.push(frame)? {
                    StreamStep::Continue(events) => {
                        for event in events {
                            if !send(Ok(event)).await {
                                return Ok(Vec::new());
                            }
                        }
                    }
                    StreamStep::Finish(events) => return Ok(events),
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
            send(Err(redact_error(error, key.as_deref()))).await;
        }
    }
}
