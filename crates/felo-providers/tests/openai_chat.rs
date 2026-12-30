use std::{sync::Arc, time::Duration};

use felo_core::{
    ChatMessage, Harness, JournalEntry, ModelEvent, ModelProvider, ModelRequest, ProposedToolCall,
    ProviderError, SessionStore, SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason,
    ToolSpec,
};
use felo_protocol::{
    Command, Event, OpaqueBlock, TokenUsage, ToolCallOutcome, ToolOutput, TurnOutcome,
};
use felo_providers::{OpenAiChatConfig, OpenAiChatProvider};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, net::TcpListener, runtime::Handle, sync::oneshot, time::timeout};
use tokio_util::sync::CancellationToken;

#[path = "support/echo.rs"]
mod echo;
#[path = "support/mock_http.rs"]
mod mock_http;

use echo::Echo;
use mock_http::{
    DEADLINE, SSE, accept_request, assert_disconnected, next, start_chunked, write_chunk,
    write_response,
};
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
        provider: OpenAiChatProvider::PROVIDER_NAME.into(),
        model: "mock".into(),
        system_prompt: None,
        messages: vec![],
        current_turn_start: 0,
        tools: vec![],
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
            output_tokens: 3,
            cache_read_tokens: None,
            cache_write_tokens: None,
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

#[tokio::test]
async fn harness_replays_tool_results_and_persists_usage_across_model_steps() {
    let (listener, provider) = endpoint(None).await;
    let server = tokio::spawn(async move {
        let (mut socket, _, body) = accept_request(&listener).await;
        assert_eq!(body["tools"][0]["function"]["name"], "echo");
        assert_eq!(
            body["messages"],
            json!([{"role":"user","content":"use echo"}])
        );
        let usage = frame(json!({
            "choices": [], "usage": {"prompt_tokens": 8, "completion_tokens": 2,
                "prompt_tokens_details": {"cached_tokens": 3}}
        }));
        let reasoning = frame(json!({"choices": [{"delta": {"reasoning_content": "Need echo"}}]}));
        write_response(
            &mut socket,
            "200 OK",
            SSE,
            "",
            &format!("{reasoning}{TOOL}{usage}{DONE}"),
        )
        .await;
        let (mut socket, _, body) = accept_request(&listener).await;
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(
            messages[1],
            json!({
                "role":"assistant","content":null,"reasoning_content":"Need echo",
                "tool_calls":[{"id":"call_0","type":"function",
                    "function":{"name":"echo","arguments":"{\"input\":\"ok\"}"}
                }]
            })
        );
        assert_eq!(
            messages[2],
            json!({"role":"tool","tool_call_id":"call_0","content":"ok"})
        );
        let usage = frame(json!({
            "choices": [], "usage": {"prompt_tokens": 12, "completion_tokens": 4}
        }));
        write_response(
            &mut socket,
            "200 OK",
            SSE,
            "",
            &format!("{TEXT}{STOP}{usage}{DONE}"),
        )
        .await;
    });

    let mut tools = StaticToolProvider::new();
    tools.register(Arc::new(Echo));
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().join("sessions.sqlite");
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let provider = Arc::new(provider);
    let harness = Harness::builder(provider.clone(), store.clone())
        .tools(Arc::new(tools))
        .spawn(&Handle::current());
    let workspace = tempfile::tempdir().unwrap();
    let session = harness
        .create_session(
            workspace.path().to_str().unwrap(),
            OpenAiChatProvider::PROVIDER_NAME,
            "mock",
        )
        .await
        .unwrap();
    let (_, mut events) = harness.subscribe(&session.id).await.unwrap();
    harness
        .send(Command::Submit {
            command_id: "submit".into(),
            session_id: session.id.clone(),
            mode: Default::default(),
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
    let (live, _) = harness.subscribe(&session.id).await.unwrap();
    assert_eq!(
        live.usage,
        TokenUsage {
            input_tokens: 20,
            output_tokens: 6,
            cache_read_tokens: Some(3),
            cache_write_tokens: None,
        }
    );
    harness.shutdown().await.unwrap();
    drop(harness);
    drop(store);

    let reopened = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let recorded: Vec<_> = reopened
        .load_journal(&session.id)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|record| match record.entry {
            JournalEntry::UsageRecorded { usage, .. } => Some(usage),
            _ => None,
        })
        .collect();
    assert_eq!(
        recorded,
        [
            TokenUsage {
                input_tokens: 8,
                output_tokens: 2,
                cache_read_tokens: Some(3),
                cache_write_tokens: None
            },
            TokenUsage {
                input_tokens: 12,
                output_tokens: 4,
                cache_read_tokens: None,
                cache_write_tokens: None
            },
        ]
    );
    let restarted = Harness::builder(provider, reopened).spawn(&Handle::current());
    let (restored, _) = restarted.subscribe(&session.id).await.unwrap();
    assert_eq!(restored.usage, live.usage);
    restarted.shutdown().await.unwrap();
}

fn serialization_request() -> ModelRequest {
    ModelRequest {
        provider: OpenAiChatProvider::PROVIDER_NAME.into(),
        model: "test-model".into(),
        system_prompt: Some("instructions".into()),
        messages: vec![ChatMessage::User {
            text: "hello".into(),
        }],
        current_turn_start: 0,
        tools: vec![],
    }
}

#[tokio::test]
async fn serializes_messages_tools_and_all_outcomes() {
    let body = capture_request(serialization_request(), false).await;
    assert_eq!(
        body,
        json!({
            "model":"test-model","stream":true,"messages":[
                {"role":"system","content":"instructions"}, {"role":"user","content":"hello"}
            ]
        })
    );
    let mut request = serialization_request();
    request.system_prompt = Some(String::new());
    request.messages.extend([
        ChatMessage::Assistant {
            text: "".into(),
            tool_calls: vec![],
            opaque_blocks: vec![],
        },
        ChatMessage::Assistant {
            text: "".into(),
            tool_calls: vec![ProposedToolCall {
                id: "id".into(),
                name: "read".into(),
                arguments: json!({"x":1}),
            }],
            opaque_blocks: vec![OpaqueBlock {
                provider: "test".into(),
                schema_version: 1,
                data: json!({}),
            }],
        },
    ]);
    let outcomes = [
        ToolCallOutcome::Succeeded {
            output: ToolOutput {
                content: "raw output".into(),
                truncated: false,
                original_bytes: None,
            },
        },
        ToolCallOutcome::Failed {
            code: "failed".into(),
            message: "reason".into(),
        },
        ToolCallOutcome::Denied {
            reason: Some("no".into()),
        },
        ToolCallOutcome::CancelledBeforeExecution,
        ToolCallOutcome::CancelledDuringExecution,
        ToolCallOutcome::InterruptedUnknown,
    ];
    request
        .messages
        .extend(outcomes.into_iter().map(|outcome| ChatMessage::ToolResult {
            tool_call_id: "id".into(),
            tool_name: "read".into(),
            outcome,
        }));
    request.tools.push(ToolSpec {
        name: "read".into(),
        description: "reads input".into(),
        input_schema: json!({"type":"object"}),
    });
    let body = capture_request(request, true).await;
    assert_eq!(body["stream_options"], json!({"include_usage":true}));
    assert_eq!(
        body["tools"],
        json!([{"type":"function","function":{
            "name":"read","description":"reads input","parameters":{"type":"object"}
        }}])
    );
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 9);
    assert_eq!(messages[1], json!({"role":"assistant","content":""}));
    assert_eq!(
        messages[2],
        json!({"role":"assistant","content":null,"tool_calls":[
            {"id":"id","type":"function","function":{"name":"read","arguments":"{\"x\":1}"}}
        ]})
    );
    for (message, expected) in messages[3..].iter().zip([
        "raw output",
        r#"{"type":"failed","code":"failed","message":"reason"}"#,
        r#"{"type":"denied","reason":"no"}"#,
        r#"{"type":"cancelled_before_execution"}"#,
        r#"{"type":"cancelled_during_execution"}"#,
        r#"{"type":"interrupted_unknown","message":"Side effect status is unknown."}"#,
    ]) {
        assert_eq!(message["role"], "tool");
        assert_eq!(message["tool_call_id"], "id");
        let content = message["content"].as_str().unwrap();
        if expected.starts_with('{') {
            assert_eq!(
                serde_json::from_str::<Value>(content).unwrap(),
                serde_json::from_str::<Value>(expected).unwrap()
            );
        } else {
            assert_eq!(content, expected);
        }
    }
}

async fn exchange(
    provider: &OpenAiChatProvider,
    listener: TcpListener,
    request: ModelRequest,
    wire: String,
) -> (Vec<Result<ModelEvent, ProviderError>>, String, Value) {
    let server = tokio::spawn(async move {
        let (mut socket, head, body) = accept_request(&listener).await;
        write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        (head, body)
    });
    let mut stream = timeout(DEADLINE, provider.stream(request, CancellationToken::new()))
        .await
        .unwrap()
        .unwrap();
    let mut events = Vec::new();
    while let Some(event) = next(&mut stream).await {
        events.push(event);
    }
    let (head, body) = server.await.unwrap();
    (events, head, body)
}

async fn response_events(
    wire: String,
    key: Option<&str>,
) -> Vec<Result<ModelEvent, ProviderError>> {
    let (listener, provider) = endpoint(key).await;
    exchange(&provider, listener, request(), wire).await.0
}

async fn capture_request(request: ModelRequest, include_usage: bool) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = OpenAiChatProvider::new(OpenAiChatConfig {
        base_url: format!("http://{}", listener.local_addr().unwrap()),
        include_usage,
        ..Default::default()
    })
    .unwrap();
    let (events, _, body) = exchange(&provider, listener, request, format!("{STOP}{DONE}")).await;
    assert_eq!(
        successful(events),
        [ModelEvent::Done {
            stop_reason: StopReason::EndTurn
        }]
    );
    body
}

fn successful(events: Vec<Result<ModelEvent, ProviderError>>) -> Vec<ModelEvent> {
    events.into_iter().collect::<Result<_, _>>().unwrap()
}

fn frame(payload: Value) -> String {
    format!("data: {payload}\n\n")
}

fn tool_delta(tools: Value, reason: Option<&str>) -> String {
    frame(json!({"choices":[{"delta":{"tool_calls":tools},"finish_reason":reason}]}))
}

#[tokio::test]
async fn text_then_trailing_usage_before_done() {
    let wire = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n",
        "data: [DONE]\n\n",
    );
    assert_eq!(
        successful(response_events(wire.into(), None).await),
        [
            ModelEvent::TextDelta("hello".into()),
            ModelEvent::Usage(TokenUsage {
                input_tokens: 5,
                output_tokens: 2,
                cache_read_tokens: None,
                cache_write_tokens: None,
            }),
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            },
        ]
    );
}

#[tokio::test]
async fn preserves_zero_and_omitted_cached_tokens_in_usage_details() {
    for (details, cached) in [(json!({"cached_tokens": 0}), Some(0)), (json!({}), None)] {
        let usage = frame(json!({
            "choices": [],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "prompt_tokens_details": details}
        }));
        assert_eq!(
            successful(response_events(format!("{STOP}{usage}{DONE}"), None).await),
            [
                ModelEvent::Usage(TokenUsage {
                    input_tokens: 5,
                    output_tokens: 2,
                    cache_read_tokens: cached,
                    cache_write_tokens: None,
                }),
                ModelEvent::Done {
                    stop_reason: StopReason::EndTurn
                },
            ]
        );
    }
}

#[tokio::test]
async fn interleaved_tools_are_assembled_in_index_order() {
    let first = tool_delta(
        json!([
            {"index":9,"id":"b","function":{"name":"second","arguments":"["}},
            {"index":1,"function":{"arguments":"{\"a\":"}}
        ]),
        None,
    );
    let second = tool_delta(
        json!([
            {"index":1,"id":"a","function":{"name":"first","arguments":"1}"}},
            {"index":9,"id":"","function":{"name":"second","arguments":"]"}}
        ]),
        Some("tool_calls"),
    );
    assert_eq!(
        successful(response_events(format!("{first}{second}{DONE}"), None).await),
        [
            ModelEvent::ToolCallComplete(ProposedToolCall {
                id: "a".into(),
                name: "first".into(),
                arguments: json!({"a":1}),
            }),
            ModelEvent::ToolCallComplete(ProposedToolCall {
                id: "b".into(),
                name: "second".into(),
                arguments: json!([]),
            }),
            ModelEvent::Done {
                stop_reason: StopReason::ToolUse
            },
        ]
    );
}

#[tokio::test]
async fn malformed_or_unfinished_tools_yield_no_completed_batch() {
    for reason in [Some("tool_calls"), None] {
        let wire = tool_delta(
            json!([
                {"index":0,"id":"ok","function":{"name":"first","arguments":"null"}},
                {"index":1,"id":"bad","function":{"name":"second","arguments":"{"}}
            ]),
            reason,
        );
        let events = response_events(format!("{wire}{DONE}"), None).await;
        assert!(
            matches!(
                (reason, events.as_slice()),
                (Some(_), [Err(ProviderError::Protocol(_))])
                    | (None, [Err(ProviderError::StreamBroken(_))])
            ),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn rejects_conflicting_and_missing_tool_fields() {
    for update in [
        json!({"id":"other","index":0}),
        json!({"function":{"name":"other"},"index":0}),
    ] {
        let first = tool_delta(
            json!([{"index":0,"id":"id","function":{"name":"name"}}]),
            None,
        );
        let second = tool_delta(json!([update]), None);
        let events = response_events(format!("{first}{second}{STOP}{DONE}"), None).await;
        assert!(
            matches!(events.as_slice(), [Err(ProviderError::Protocol(_))]),
            "{events:?}"
        );
    }
    for tools in [
        json!([]),
        json!([{"index":0,"id":" ","function":{"name":"name"}}]),
        json!([{"index":0,"id":"id","function":{"name":" "}}]),
    ] {
        let wire = tool_delta(tools, Some("tool_calls"));
        let events = response_events(format!("{wire}{DONE}"), None).await;
        assert!(
            matches!(events.as_slice(), [Err(ProviderError::Protocol(_))]),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn empty_finish_reason_leaves_missing_finish_reason_at_eof() {
    let events = response_events(frame(json!({"choices":[{"finish_reason":""}]})), None).await;
    assert!(
        matches!(events.as_slice(), [Err(ProviderError::StreamBroken(_))]),
        "{events:?}"
    );
}

#[tokio::test]
async fn tool_finishes_normalize_arguments_and_survive_empty_finish_reason() {
    for (reason, arguments, trailing) in [
        (
            "tool_calls",
            "{}",
            frame(json!({"choices":[{"finish_reason":""}]})),
        ),
        ("stop", "", String::new()),
        ("function_call", "  ", String::new()),
    ] {
        let wire = tool_delta(
            json!([
                {"index":0,"id":"one","function":{"name":"test","arguments":arguments}}
            ]),
            Some(reason),
        );
        assert_eq!(
            successful(response_events(format!("{wire}{trailing}{DONE}"), None).await),
            [
                ModelEvent::ToolCallComplete(ProposedToolCall {
                    id: "one".into(),
                    name: "test".into(),
                    arguments: json!({}),
                }),
                ModelEvent::Done {
                    stop_reason: StopReason::ToolUse
                },
            ],
            "{reason}"
        );
    }
}

#[tokio::test]
async fn truncated_and_other_finishes_discard_incomplete_tools() {
    for (reason, stop_reason) in [
        ("length", StopReason::MaxTokens),
        ("content_filter", StopReason::Other("content_filter".into())),
    ] {
        let wire = tool_delta(
            json!([{"index":0,"function":{"arguments":"{"}}]),
            Some(reason),
        );
        let usage = frame(json!({"usage":{"prompt_tokens":1,"completion_tokens":2}}));
        assert_eq!(
            successful(response_events(format!("{wire}{usage}{DONE}"), None).await),
            [
                ModelEvent::Usage(TokenUsage {
                    input_tokens: 1,
                    output_tokens: 2,
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                }),
                ModelEvent::Done { stop_reason },
            ]
        );
    }
}

#[tokio::test]
async fn embedded_errors_take_precedence_and_are_redacted() {
    for (mut error, kind) in [
        (json!({"code":"invalid_api_key"}), "auth"),
        (json!({"type":"rate_limit_error"}), "rate_limited"),
        (json!({"status":503}), "network"),
        (json!({"code":"unknown"}), "protocol"),
    ] {
        error["message"] = json!("failed secret-key");
        let payload = frame(json!({"error":error,"choices":false}));
        let events =
            response_events(format!("{payload}{TEXT}{STOP}{DONE}"), Some("secret-key")).await;
        let [Err(error)] = events.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(error.to_error_info().code, kind);
        assert_eq!(error.to_string(), "failed [REDACTED]");
    }
}

#[tokio::test]
async fn non_object_sse_errors_stop_the_stream_and_are_redacted() {
    let key = r"secret\key";
    for (error, expected) in [
        (json!(format!("failed {key}")), "failed [REDACTED]"),
        (json!([key]), r#"["[REDACTED]"]"#),
        (json!(503), "503"),
    ] {
        let payload = frame(json!({"error":error,"choices":[{"finish_reason":"stop"}]}));
        let events = response_events(format!("{payload}{TEXT}{STOP}{DONE}"), Some(key)).await;
        assert!(
            matches!(events.as_slice(), [Err(ProviderError::Protocol(message))]
            if message == &format!("OpenAI Chat stream error: {expected}")),
            "{events:?}"
        );
    }
    let payload = frame(json!({"error":null}));
    assert_eq!(
        successful(response_events(format!("{payload}{STOP}{DONE}"), None).await),
        [ModelEvent::Done {
            stop_reason: StopReason::EndTurn
        }]
    );
}

#[tokio::test]
async fn invalid_sse_json_and_chunk_include_parse_diagnostics() {
    let events = response_events("data: {\"choices\":\n\n".into(), None).await;
    assert!(
        matches!(events.as_slice(), [Err(ProviderError::Protocol(message))]
        if message.starts_with("invalid OpenAI Chat event JSON: ") && message.contains("line 1")),
        "{events:?}"
    );

    let events = response_events(frame(json!({"choices":"secret-key"})), Some("secret-key")).await;
    assert!(
        matches!(events.as_slice(), [Err(ProviderError::Protocol(message))]
        if message.starts_with("invalid OpenAI Chat chunk: ")
            && message.contains("invalid type")
            && message.contains("[REDACTED]")
            && !message.contains("secret-key")),
        "{events:?}"
    );
}

#[tokio::test]
async fn reqwest_diagnostics_include_source_without_request_url() {
    let (listener, provider) = endpoint(None).await;
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _, _) = accept_request(&listener).await;
        socket.write_all(b"HTTP/9.9 200 OK\r\n\r\n").await.unwrap();
    });
    let error = timeout(
        DEADLINE,
        provider.stream(request(), CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error, ProviderError::Network(_)));
    let message = error.to_string();
    assert!(message.contains("invalid HTTP version"), "{message}");
    assert!(!message.contains(&addr.to_string()));
    assert!(!message.contains("mode=test"));
    server.await.unwrap();
}

#[test]
fn strict_url_prefix_and_debug_redaction() {
    let config = OpenAiChatConfig {
        base_url: "http://localhost/private?token=private".into(),
        api_key: Some("very-secret".into()),
        ..Default::default()
    };
    assert!(format!("{config:?}").contains("[REDACTED]"));
    assert!(!format!("{config:?}").contains("very-secret"));
    let provider = OpenAiChatProvider::new(config).unwrap();
    assert!(!format!("{provider:?}").contains("very-secret"));
    assert!(provider.supports_provider("openai_chat"));
    assert!(!provider.supports_provider("deepseek"));
    for base_url in [
        "invalid",
        "file:///tmp/test",
        "https://",
        "https://user:pass@localhost/v1",
        "https://user@localhost/v1",
        "https://:pass@localhost/v1",
    ] {
        let result = OpenAiChatProvider::new(OpenAiChatConfig {
            base_url: base_url.into(),
            ..Default::default()
        });
        assert!(
            matches!(result, Err(ProviderError::Protocol(_))),
            "{base_url}"
        );
    }
}

#[tokio::test]
async fn preserves_the_base_url_prefix_and_query_in_request_targets() {
    for (prefix, target) in [
        ("/v1", "/v1/chat/completions"),
        ("", "/chat/completions"),
        ("/v3///", "/v3/chat/completions"),
        ("/custom%20path?x=1", "/custom%20path/chat/completions?x=1"),
        ("/chat/completions", "/chat/completions/chat/completions"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = OpenAiChatProvider::new(OpenAiChatConfig {
            base_url: format!("http://{}{prefix}", listener.local_addr().unwrap()),
            ..Default::default()
        })
        .unwrap();
        let (events, head, _) =
            exchange(&provider, listener, request(), format!("{STOP}{DONE}")).await;
        assert_eq!(
            successful(events),
            [ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            }]
        );
        assert_eq!(
            head.lines().next().unwrap(),
            format!("POST {target} HTTP/1.1")
        );
    }
}

#[tokio::test]
async fn streams_first_nonempty_reasoning_field_before_content_and_preserves_the_first_alias() {
    let delta = |fields| frame(json!({"choices": [{"delta": fields}]}));
    let wire = delta(json!({
        "reasoning_content": "first", "reasoning": "duplicate", "reasoning_text": "duplicate",
        "content": "answer",
    })) + &delta(json!({
        "reasoning_content": "", "reasoning": " second", "reasoning_text": "duplicate",
    })) + &delta(json!({
        "reasoning_content": null, "reasoning": "", "reasoning_text": " third",
    })) + &delta(json!({
        "reasoning_content": "", "reasoning": "", "reasoning_text": "",
    })) + STOP
        + DONE;
    let opaque = |field, text| {
        ModelEvent::OpaqueBlock(OpaqueBlock {
            provider: OpenAiChatProvider::PROVIDER_NAME.into(),
            schema_version: 1,
            data: json!({"field": field, "text": text}),
        })
    };
    let done = ModelEvent::Done {
        stop_reason: StopReason::EndTurn,
    };
    assert_eq!(
        successful(response_events(wire, None).await),
        [
            ModelEvent::ThinkingDelta("first".into()),
            ModelEvent::TextDelta("answer".into()),
            ModelEvent::ThinkingDelta(" second".into()),
            ModelEvent::ThinkingDelta(" third".into()),
            opaque("reasoning_content", "first second third"),
            done.clone(),
        ]
    );

    for field in ["reasoning", "reasoning_text"] {
        let wire = delta(json!({(field): "only"})) + STOP + DONE;
        assert_eq!(
            successful(response_events(wire, None).await),
            [
                ModelEvent::ThinkingDelta("only".into()),
                opaque(field, "only"),
                done.clone()
            ]
        );
    }
}

#[tokio::test]
async fn replays_only_current_turn_tool_reasoning_across_steer() {
    let opaque = |field: &str, text: Value| OpaqueBlock {
        provider: OpenAiChatProvider::PROVIDER_NAME.into(),
        schema_version: 1,
        data: json!({"field": field, "text": text}),
    };
    let assistant = |opaque_blocks| ChatMessage::Assistant {
        text: String::new(),
        tool_calls: vec![ProposedToolCall {
            id: "call_0".into(),
            name: "echo".into(),
            arguments: json!({}),
        }],
        opaque_blocks,
    };
    let user = |text: &str| ChatMessage::User { text: text.into() };
    let result = || ChatMessage::ToolResult {
        tool_call_id: "call_0".into(),
        tool_name: "echo".into(),
        outcome: ToolCallOutcome::Succeeded {
            output: ToolOutput {
                content: "ok".into(),
                truncated: false,
                original_bytes: None,
            },
        },
    };
    for field in ["reasoning_content", "reasoning", "reasoning_text"] {
        let messages = vec![
            user("old turn"),
            assistant(vec![opaque(
                "reasoning_content",
                json!("historical reasoning"),
            )]),
            result(),
            user("current turn"),
            assistant(vec![
                opaque("reasoning_content", json!("superseded")),
                opaque(field, json!("current reasoning")),
                OpaqueBlock {
                    provider: "anthropic".into(),
                    ..opaque(field, json!("foreign"))
                },
                OpaqueBlock {
                    schema_version: 2,
                    ..opaque(field, json!("future"))
                },
                opaque("content", json!("invalid field")),
                opaque(field, json!(12)),
                opaque(field, json!("")),
            ]),
            result(),
            user("steer"),
            assistant(vec![opaque(field, json!("after steer"))]),
            result(),
        ];
        let body = capture_request(
            ModelRequest {
                messages,
                current_turn_start: 3,
                ..request()
            },
            false,
        )
        .await;
        let expected_assistant = json!({
            "role": "assistant", "content": null,
            "tool_calls": [{"id": "call_0", "type": "function", "function": {"name": "echo", "arguments": "{}"}}],
        });
        assert_eq!(body["messages"][1], expected_assistant);
        let mut expected_current = expected_assistant;
        expected_current[field] = json!("current reasoning");
        assert_eq!(body["messages"][4], expected_current);
        assert_eq!(
            body["messages"][6],
            json!({"role": "user", "content": "steer"})
        );
        expected_current[field] = json!("after steer");
        assert_eq!(body["messages"][7], expected_current);
    }
}
