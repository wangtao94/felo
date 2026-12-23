use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use felo_core::{
    Harness, InMemorySessionStore, ModelEvent, ModelProvider, ModelRequest, ModelStream,
    OpenAiChatConfig, OpenAiChatProvider, PreparedToolCall, ProposedToolCall, ProviderError,
    StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError, ToolSpec,
    felo_protocol::{Command, Event, TokenUsage, ToolOutput, ToolPreview, TurnOutcome},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::oneshot,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(5);
const SSE: &str = "Text/Event-Stream; charset=utf-8";
const DONE: &str = "data: [DONE]\n\n";
const TEXT: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\r\n\r\n";
const STOP: &str = "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n";
const TOOL: &str = concat!(
    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_0\",",
    "\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"input\\\":\\\"ok\\\"}\"}}]},",
    "\"finish_reason\":\"stop\"}]}\n\n",
);

async fn endpoint(key: Option<&str>) -> (TcpListener, OpenAiChatProvider) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = OpenAiChatProvider::new(OpenAiChatConfig {
        base_url: format!(
            "http://{}/compat/v3/?mode=test",
            listener.local_addr().unwrap()
        ),
        api_key: key.map(str::to_owned),
        ..Default::default()
    })
    .unwrap();
    (listener, provider)
}

fn request() -> ModelRequest {
    ModelRequest {
        model: "mock".into(),
        system_prompt: None,
        messages: vec![],
        tools: vec![],
    }
}

async fn accept_request(listener: &TcpListener) -> (TcpStream, String, Value) {
    timeout(DEADLINE, async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        let end = loop {
            let mut buffer = [0; 2048];
            let n = socket.read(&mut buffer).await.unwrap();
            assert_ne!(n, 0);
            bytes.extend_from_slice(&buffer[..n]);
            if let Some(pos) = bytes.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = std::str::from_utf8(&bytes[..end]).unwrap().to_owned();
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap();
        let mut body = bytes.split_off(end);
        let buffered = body.len();
        body.resize(length, 0);
        socket.read_exact(&mut body[buffered..]).await.unwrap();
        (socket, head, serde_json::from_slice(&body).unwrap())
    })
    .await
    .unwrap()
}

async fn write_response(socket: &mut TcpStream, status: &str, mime: &str, extra: &str, body: &str) {
    socket.write_all(format!(
        "HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{body}",
        body.len()
    ).as_bytes()).await.unwrap();
}

async fn start_chunked(socket: &mut TcpStream) {
    socket
        .write_all(
            format!("HTTP/1.1 200 OK\r\nContent-Type: {SSE}\r\nTransfer-Encoding: chunked\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
}

async fn write_chunk(socket: &mut TcpStream, bytes: &[u8]) {
    socket
        .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
        .await
        .unwrap();
    socket.write_all(bytes).await.unwrap();
    socket.write_all(b"\r\n").await.unwrap();
}

async fn next(stream: &mut ModelStream) -> Option<Result<ModelEvent, ProviderError>> {
    timeout(DEADLINE, stream.recv()).await.unwrap()
}

async fn assert_disconnected(socket: &mut TcpStream) {
    match timeout(DEADLINE, socket.read_u8()).await.unwrap() {
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ) => {}
        other => panic!("预期客户端断开，实际读取结果为 {other:?}"),
    }
}

#[tokio::test]
async fn streams_fragmented_text_tools_and_late_usage() {
    let (listener, provider) = endpoint(Some("  mock-key  ")).await;
    let (continue_tx, continue_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, head, body) = accept_request(&listener).await;
        assert!(head.starts_with("POST /compat/v3/chat/completions?mode=test HTTP/1.1\r\n"));
        assert!(
            head.lines()
                .any(|line| line == "authorization: Bearer mock-key")
        );
        assert_eq!(body["stream_options"], json!({"include_usage":true}));
        start_chunked(&mut socket).await;
        let split = TEXT.find('你').unwrap() + 1;
        write_chunk(&mut socket, &TEXT.as_bytes()[..split]).await;
        tokio::task::yield_now().await;
        write_chunk(&mut socket, &TEXT.as_bytes()[split..]).await;
        timeout(DEADLINE, continue_rx).await.unwrap().unwrap();
        let split = TOOL.find("arguments").unwrap() + 2;
        write_chunk(&mut socket, &TOOL.as_bytes()[..split]).await;
        write_chunk(&mut socket, &TOOL.as_bytes()[split..]).await;
        write_chunk(
            &mut socket,
            b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":3}}\n\n",
        )
        .await;
        write_chunk(&mut socket, DONE.as_bytes()).await;
        socket.write_all(b"0\r\n\r\n").await.unwrap();
    });
    let mut stream = provider
        .stream(request(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::TextDelta("你好".into())
    );
    continue_tx.send(()).unwrap();
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::ToolCallComplete(ProposedToolCall {
            id: "call_0".into(),
            name: "echo".into(),
            arguments: json!({"input":"ok"}),
        })
    );
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::Usage(TokenUsage {
            input_tokens: 9,
            output_tokens: 3
        })
    );
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::Done {
            stop_reason: StopReason::ToolUse
        }
    );
    assert!(next(&mut stream).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn maps_http_errors_and_invalid_content_type() {
    for (status, mime, extra, error_code) in [
        ("401 Unauthorized", "application/json", "", "auth"),
        ("403 Forbidden", "application/json", "", "auth"),
        (
            "429 Too Many Requests",
            "application/json",
            "Retry-After: 42\r\n",
            "rate_limited",
        ),
        ("408 Request Timeout", "application/json", "", "network"),
        (
            "500 Internal Server Error",
            "application/json",
            "",
            "network",
        ),
        ("502 Bad Gateway", "text/plain", "", "network"),
        ("400 Bad Request", "application/json", "", "protocol"),
        ("200 OK", "application/json", "", "protocol"),
    ] {
        let (listener, provider) = endpoint(Some("key-to-redact")).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            let body = if mime == "text/plain" {
                "failed key-to-redact\n"
            } else {
                r#"{"error":{"message":"failed key-to-redact"},"ignored":"unused"}"#
            };
            write_response(&mut socket, status, mime, extra, body).await;
        });
        let error = timeout(
            DEADLINE,
            provider.stream(request(), CancellationToken::new()),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.to_error_info().code, error_code);
        let message = error.to_string();
        assert!(message.contains("failed [REDACTED]"));
        assert!(!message.contains("key-to-redact"));
        assert!(!message.contains("unused"));
        if error_code == "rate_limited" {
            assert!(message.contains("Retry-After: 42"));
        }
        if status == "200 OK" {
            assert!(message.contains("expected text/event-stream"));
        }
        if status == "502 Bad Gateway" {
            assert_eq!(message, "HTTP 502 Bad Gateway: failed [REDACTED]");
        }
        server.await.unwrap();
    }
}

#[tokio::test]
async fn caps_error_body_even_when_server_keeps_sending() {
    let (listener, provider) = endpoint(None).await;
    let server = tokio::spawn(async move {
        let (mut socket, _, _) = accept_request(&listener).await;
        socket
            .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 99999\r\n\r\n")
            .await
            .unwrap();
        socket.write_all(&vec![b'x'; 9000]).await.unwrap();
        assert_disconnected(&mut socket).await;
    });
    let error = timeout(
        DEADLINE,
        provider.stream(request(), CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error, ProviderError::Protocol(_)));
    let message = error.to_string();
    assert_eq!(message.split_once(": ").unwrap().1, "x".repeat(8192));
    server.await.unwrap();
}

#[tokio::test]
async fn transport_break_does_not_release_pending_tools() {
    let (listener, provider) = endpoint(None).await;
    let server = tokio::spawn(async move {
        let (mut socket, _, _) = accept_request(&listener).await;
        start_chunked(&mut socket).await;
        write_chunk(&mut socket, TEXT.as_bytes()).await;
        write_chunk(&mut socket, TOOL.as_bytes()).await;
    });
    let mut stream = provider
        .stream(request(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::TextDelta("你好".into())
    );
    assert!(matches!(
        next(&mut stream).await,
        Some(Err(ProviderError::StreamBroken(_)))
    ));
    assert!(next(&mut stream).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn terminal_failures_do_not_release_completed_tools() {
    let partial = r#"data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_1","function":{"name":"echo","arguments":"{"}}]},"finish_reason":"tool_calls"}]}"#;
    let no_finish = TOOL.replace("\"stop\"", "null");
    for (wire, expected) in [
        (format!("{TOOL}{partial}\n\n{DONE}"), "protocol"),
        (no_finish.clone(), "stream_broken"),
        (format!("{no_finish}{DONE}"), "stream_broken"),
    ] {
        let (listener, provider) = endpoint(None).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        });
        let mut stream = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            next(&mut stream)
                .await
                .unwrap()
                .unwrap_err()
                .to_error_info()
                .code,
            expected
        );
        assert!(next(&mut stream).await.is_none());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn clean_eof_flushes_unterminated_sse_and_omits_blank_auth() {
    for key in [None, Some(""), Some("   ")] {
        let (listener, provider) = endpoint(key).await;
        let server = tokio::spawn(async move {
            let (mut socket, head, _) = accept_request(&listener).await;
            assert!(!head.to_ascii_lowercase().contains("authorization:"));
            write_response(&mut socket, "200 OK", SSE, "", STOP.trim_end()).await;
        });
        let mut stream = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            }
        );
        assert!(next(&mut stream).await.is_none());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn cancel_while_waiting_for_response_headers_disconnects() {
    let (listener, provider) = endpoint(None).await;
    let cancel = CancellationToken::new();
    let request_cancel = cancel.clone();
    let stream = tokio::spawn(async move { provider.stream(request(), request_cancel).await });
    let (mut socket, _, _) = accept_request(&listener).await;
    cancel.cancel();
    let mut stream = timeout(DEADLINE, stream).await.unwrap().unwrap().unwrap();
    assert!(next(&mut stream).await.is_none());
    assert_disconnected(&mut socket).await;
}

#[tokio::test]
async fn precancelled_stream_is_closed_without_connecting() {
    let (listener, provider) = endpoint(None).await;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let mut stream = timeout(DEADLINE, provider.stream(request(), cancel))
        .await
        .unwrap()
        .unwrap();
    assert!(next(&mut stream).await.is_none());
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn slow_stream_disconnects_on_cancel_or_receiver_drop() {
    for use_cancel in [true, false] {
        let (listener, provider) = endpoint(None).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            start_chunked(&mut socket).await;
            write_chunk(&mut socket, TEXT.as_bytes()).await;
            assert_disconnected(&mut socket).await;
        });
        let cancel = CancellationToken::new();
        let mut stream = provider.stream(request(), cancel.clone()).await.unwrap();
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            ModelEvent::TextDelta("你好".into())
        );
        if use_cancel {
            cancel.cancel();
            assert!(next(&mut stream).await.is_none());
        } else {
            drop(stream);
        }
        server.await.unwrap();
    }
}

#[tokio::test]
async fn cancel_disconnects_with_full_event_channel() {
    let (listener, provider) = endpoint(None).await;
    let (capacity_tx, capacity_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _, _) = accept_request(&listener).await;
        start_chunked(&mut socket).await;
        let capacity = timeout(DEADLINE, capacity_rx).await.unwrap().unwrap();
        write_chunk(&mut socket, TEXT.repeat(capacity + 1).as_bytes()).await;
        assert_disconnected(&mut socket).await;
    });
    let cancel = CancellationToken::new();
    let mut stream = provider.stream(request(), cancel.clone()).await.unwrap();
    let capacity = stream.max_capacity();
    capacity_tx.send(capacity).unwrap();
    timeout(DEADLINE, async {
        while stream.len() != capacity {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    cancel.cancel();
    server.await.unwrap();
    for _ in 0..capacity {
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            ModelEvent::TextDelta("你好".into())
        );
    }
    assert!(next(&mut stream).await.is_none());
}

struct Echo;

#[async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "echo".into(),
            description: "回传输入".into(),
            input_schema: json!({"type":"object","properties":{"input":{"type":"string"}}}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        arguments: Value,
        _cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let input = arguments["input"].as_str().unwrap().to_owned();
        Ok(PreparedToolCall::new(
            ToolPreview {
                summary: "回传输入".into(),
                detail: None,
                cwd: None,
                file_path: None,
            },
            ToolAction::Read {
                path: ctx.workspace_root.join("echo"),
            },
            |_| async move {
                Ok(ToolOutput {
                    content: input,
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}

#[tokio::test]
async fn harness_sends_tool_result_back_on_next_model_step() {
    let (listener, provider) = endpoint(None).await;
    let server = tokio::spawn(async move {
        let (mut socket, _, body) = accept_request(&listener).await;
        assert_eq!(body["tools"][0]["function"]["name"], "echo");
        assert_eq!(
            body["messages"],
            json!([{"role":"user","content":"use echo"}])
        );
        write_response(&mut socket, "200 OK", SSE, "", &format!("{TOOL}{DONE}")).await;
        let (mut socket, _, body) = accept_request(&listener).await;
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(
            messages[1],
            json!({
                "role":"assistant","content":null,"tool_calls":[{"id":"call_0","type":"function",
                    "function":{"name":"echo","arguments":"{\"input\":\"ok\"}"}
                }]
            })
        );
        assert_eq!(
            messages[2],
            json!({"role":"tool","tool_call_id":"call_0","content":"ok"})
        );
        write_response(
            &mut socket,
            "200 OK",
            SSE,
            "",
            &format!("{TEXT}{STOP}{DONE}"),
        )
        .await;
    });

    let mut tools = StaticToolProvider::new();
    tools.register(Arc::new(Echo));
    let harness = Harness::builder(Arc::new(provider), Arc::new(InMemorySessionStore::new()))
        .tools(Arc::new(tools))
        .spawn(&Handle::current());
    let workspace = tempfile::tempdir().unwrap();
    let session = harness
        .create_session(workspace.path().to_str().unwrap(), "mock")
        .await
        .unwrap();
    let (_, mut events) = harness.subscribe(&session.id).await.unwrap();
    harness
        .send(Command::Submit {
            command_id: "submit".into(),
            session_id: session.id,
            text: "use echo".into(),
        })
        .await
        .unwrap();
    timeout(DEADLINE, async {
        let mut text = String::new();
        loop {
            match events.recv().await.unwrap().payload {
                Event::TextDelta { delta, .. } => text.push_str(&delta),
                Event::TurnFinished { outcome, .. } => {
                    assert_eq!(outcome, TurnOutcome::Completed);
                    assert_eq!(text, "你好");
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    server.await.unwrap();
    harness.shutdown().await.unwrap();
}
