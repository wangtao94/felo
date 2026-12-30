use std::sync::Arc;

use felo_core::{
    ChatMessage, CoreError, Harness, InMemorySessionStore, JournalEntry, ModelEvent, ModelProvider,
    ModelProviderRouter, ModelRequest, ModelStream, ProposedToolCall, ProviderError, Session,
    SessionStore, SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason, ToolSpec,
};
use felo_protocol::{
    Command, Event, InputMode, OpaqueBlock, TokenUsage, ToolCallOutcome, ToolOutput, TurnOutcome,
};
use felo_providers::{
    AnthropicConfig, AnthropicProvider, AnthropicThinking, OpenAiChatConfig, OpenAiChatProvider,
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, runtime::Handle, sync::oneshot, time::timeout};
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

const KEY: &str = "mock-private-key";
const OTHER_ROUTE: &str = "deepseek";

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn base_url(listener: &TcpListener) -> String {
    format!("http://{}/v1/", listener.local_addr().unwrap())
}

async fn endpoint(key: Option<&str>) -> (TcpListener, AnthropicProvider) {
    let listener = listener().await;
    let provider = AnthropicProvider::new(AnthropicConfig {
        api_key: key.map(str::to_owned),
        base_url: base_url(&listener),
        anthropic_version: "2024-01-01".into(),
        max_tokens: 2048,
        ..Default::default()
    })
    .unwrap();
    (listener, provider)
}

fn request() -> ModelRequest {
    ModelRequest {
        provider: AnthropicProvider::PROVIDER_NAME.into(),
        model: "claude-mock".into(),
        system_prompt: None,
        messages: vec![user("hello")],
        current_turn_start: 0,
        tools: vec![],
    }
}

fn user(text: &str) -> ChatMessage {
    ChatMessage::User { text: text.into() }
}

fn named(event: &str, payload: Value) -> String {
    format!("event: {event}\r\ndata: {payload}\r\n\r\n")
}

fn data(payload: Value) -> String {
    format!("data: {payload}\n\n")
}

fn block_start(index: u32, content_block: Value) -> String {
    data(json!({"type": "content_block_start", "index": index, "content_block": content_block}))
}

fn block_delta(index: u32, delta: Value) -> String {
    data(json!({"type": "content_block_delta", "index": index, "delta": delta}))
}

fn block_stop(index: u32) -> String {
    data(json!({"type": "content_block_stop", "index": index}))
}

fn tool_start(index: u32, id: &str, name: &str, input: Value) -> String {
    block_start(
        index,
        json!({"type": "tool_use", "id": id, "name": name, "input": input}),
    )
}

fn reason(reason: &str) -> String {
    data(json!({"type": "message_delta", "delta": {"stop_reason": reason}}))
}

fn end(reason_name: &str) -> String {
    reason(reason_name) + &data(json!({"type": "message_stop"}))
}

async fn collect(mut stream: ModelStream) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    while let Some(event) = next(&mut stream).await {
        events.push(event.unwrap());
    }
    events
}

#[test]
fn validates_configuration_and_redacts_debug() {
    let defaults = AnthropicConfig::default();
    assert_eq!(defaults.base_url, "https://api.anthropic.com/v1");
    assert_eq!(defaults.anthropic_version, "2023-06-01");
    assert_eq!(defaults.max_tokens, 8192);
    assert_eq!(defaults.thinking, None);
    assert_eq!(defaults.connect_timeout.as_secs(), 15);
    assert_eq!(defaults.read_timeout.as_secs(), 60);

    for config in [
        AnthropicConfig {
            max_tokens: 0,
            ..defaults.clone()
        },
        AnthropicConfig {
            anthropic_version: " ".into(),
            ..defaults.clone()
        },
        AnthropicConfig {
            anthropic_version: "valid\ninvalid".into(),
            ..defaults.clone()
        },
        AnthropicConfig {
            base_url: "invalid url".into(),
            ..defaults.clone()
        },
        AnthropicConfig {
            base_url: "ftp://example.org/v1".into(),
            ..defaults.clone()
        },
        AnthropicConfig {
            base_url: "https://".into(),
            ..defaults.clone()
        },
        AnthropicConfig {
            base_url: format!("https://user:{KEY}@example.org/v1"),
            ..defaults.clone()
        },
    ] {
        let error = AnthropicProvider::new(config).unwrap_err();
        assert!(matches!(error, ProviderError::Protocol(_)));
        assert!(!error.to_string().contains(KEY));
    }

    let config = AnthropicConfig {
        api_key: Some(KEY.into()),
        ..defaults.clone()
    };
    assert!(format!("{config:?}").contains("[REDACTED]"));
    assert!(!format!("{config:?}").contains(KEY));
    let provider = AnthropicProvider::new(config).unwrap();
    assert!(!format!("{provider:?}").contains(KEY));
    assert!(provider.supports_provider("anthropic"));
    assert!(!provider.supports_provider("custom"));
    let error = AnthropicProvider::new(AnthropicConfig {
        api_key: Some(format!("{KEY}\ninvalid")),
        ..defaults
    })
    .unwrap_err();
    assert!(matches!(error, ProviderError::Auth(_)));
    assert!(!error.to_string().contains(KEY));
}

#[test]
fn suggests_adaptive_thinking_for_claude_4_6() {
    for model in [
        "claude-opus-4-6",
        "claude-sonnet-4-6-20260217",
        "claude-sonnet-4.6-v2",
        " \tCLAUDE-Opus-4.6-20260205-V1\r\n",
    ] {
        assert_eq!(
            AnthropicThinking::suggested_for_model(model),
            Some(AnthropicThinking::Adaptive),
            "{model}"
        );
    }
}

#[test]
fn suggests_budget_thinking_for_older_thinking_models() {
    for model in [
        "claude-3-7-sonnet-latest",
        "ClAuDe-3.7-SoNnEt-20250219",
        "claude-sonnet-4-20250514",
        "claude-sonnet-4-0",
        "claude-opus-4.0-20250514",
        "claude-opus-4-1-20250805",
        "claude-opus-4.1",
        "claude-sonnet-4-5-20250929",
        "claude-opus-4.5-20251101",
        " claude-HAIKU-4-5-20251001 ",
        "claude-haiku-4.5",
    ] {
        assert_eq!(
            AnthropicThinking::suggested_for_model(model),
            Some(AnthropicThinking::Budget {
                budget_tokens: 4096
            }),
            "{model}"
        );
    }
}

#[test]
fn skips_non_thinking_and_unrecognized_model_ids() {
    for model in [
        "",
        "claude-3-5-sonnet-20241022",
        "Claude-3-Opus-20240229",
        "claude-3-haiku-20240307",
        "claude-3-5-haiku-latest",
        "claude-opus-4-7",
        "claude-haiku-4-6",
        "claude-sonnet-4-6-custom",
        "claude-sonnet-4-60",
        "claude-opus-4-6-20260205-v1:0",
        "anthropic/claude-sonnet-4.6",
        "us.anthropic.claude-sonnet-4-6",
        "claude-3-7-sonnet@20250219",
        "\u{a0}claude-opus-4-6",
        "gpt-5",
    ] {
        assert_eq!(
            AnthropicThinking::suggested_for_model(model),
            None,
            "{model}"
        );
    }
}

#[test]
fn thinking_budget_must_be_at_least_1024_and_below_max_tokens() {
    for budget_tokens in [0, 1023, 2048, 2049] {
        let error = AnthropicProvider::new(AnthropicConfig {
            max_tokens: 2048,
            thinking: Some(AnthropicThinking::Budget { budget_tokens }),
            ..Default::default()
        })
        .unwrap_err();
        assert!(
            matches!(error, ProviderError::Protocol(message) if message.contains("budget_tokens"))
        );
    }
}

#[tokio::test]
async fn sends_budget_and_adaptive_thinking_modes() {
    for (thinking, expected) in [
        (
            AnthropicThinking::Budget {
                budget_tokens: 1024,
            },
            json!({"type": "enabled", "budget_tokens": 1024}),
        ),
        (AnthropicThinking::Adaptive, json!({"type": "adaptive"})),
    ] {
        let listener = listener().await;
        let config = AnthropicConfig {
            base_url: base_url(&listener),
            max_tokens: 2048,
            thinking: Some(thinking.clone()),
            ..Default::default()
        };
        assert!(format!("{config:?}").contains(&format!("thinking: Some({thinking:?})")));
        let provider = AnthropicProvider::new(config).unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _, body) = accept_request(&listener).await;
            assert_eq!(body["thinking"], expected);
            write_response(&mut socket, "200 OK", SSE, "", &end("end_turn")).await;
        });

        let events = collect(
            provider
                .stream(request(), CancellationToken::new())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            events,
            [ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            }]
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn sends_messages_request_and_streams_text_and_updated_cache_usage() {
    let (listener, provider) = endpoint(Some(&format!("  {KEY}  "))).await;
    let server = tokio::spawn(async move {
        let (mut socket, head, body) = accept_request(&listener).await;
        assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(head.lines().any(|line| line == format!("x-api-key: {KEY}")));
        assert!(
            head.lines()
                .any(|line| line == "anthropic-version: 2024-01-01")
        );
        assert!(head.lines().any(|line| line == "accept: text/event-stream"));
        assert_eq!(
            body,
            json!({
                "model": "claude-sonnet-4-6", "max_tokens": 2048, "stream": true, "system": "Be concise",
                "messages": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
                "tools": [{"name": "read", "description": "Read a file", "input_schema": {"type": "object"}}],
            })
        );
        let head = named(
            "message_start",
            json!({"message": {"usage": {
                "input_tokens": 11, "output_tokens": 1,
                "cache_read_input_tokens": 7, "cache_creation_input_tokens": 2
            }}}),
        ) + &data(json!({"type": "ping"}));
        let wire = head
            + &block_start(0, json!({"type": "text", "text": "你好"}))
            + &block_delta(0, json!({"type": "text_delta", "text": ""}))
            + &block_delta(0, json!({"type": "text_delta", "text": "!"}))
            + &block_stop(0)
            + &block_start(1, json!({"type": "future_block", "value": true}))
            + &block_delta(1, json!({"type": "text_delta", "future_field": true}))
            + &block_stop(1)
            + &named(
                "message_delta",
                json!({
                    "delta": {"stop_reason": "end_turn"},
                    "usage": {"input_tokens": 12, "output_tokens": 4, "cache_read_input_tokens": 0}
                }),
            )
            + &named("message_stop", json!({}));
        write_response(&mut socket, "200 OK", SSE, "", &wire).await;
    });
    let request = ModelRequest {
        provider: "custom-anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        system_prompt: Some("Be concise".into()),
        tools: vec![ToolSpec {
            name: "read".into(),
            description: "Read a file".into(),
            input_schema: json!({"type": "object"}),
        }],
        ..request()
    };
    let stream = provider
        .stream(request, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        collect(stream).await,
        [
            ModelEvent::TextDelta("你好".into()),
            ModelEvent::TextDelta("!".into()),
            ModelEvent::Usage(TokenUsage {
                input_tokens: 14,
                output_tokens: 4,
                cache_read_tokens: Some(0),
                cache_write_tokens: Some(2),
            }),
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            },
        ]
    );
    server.await.unwrap();
}

#[tokio::test]
async fn harness_replays_thinking_with_steer_and_persists_usage_across_reopen() {
    let (listener, provider) = endpoint(None).await;
    let (release, wait_for_steer) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _, body) = accept_request(&listener).await;
        assert_eq!(body["tools"][0]["name"], "echo");
        let thinking = json!({"type": "thinking", "thinking": "Plan", "signature": "signed"});
        let redacted = json!({"type": "redacted_thinking", "data": "opaque"});
        let wire = data(json!({"type": "message_start", "message": {"usage": {
            "input_tokens": 6, "output_tokens": 1, "cache_creation_input_tokens": 4
        }}}))
            + &block_start(0, thinking.clone())
            + &block_stop(0)
            + &block_start(1, redacted.clone())
            + &block_stop(1)
            + &block_start(2, json!({"type": "text", "text": "Checking"}))
            + &block_stop(2);
        start_chunked(&mut socket).await;
        write_chunk(&mut socket, wire.as_bytes()).await;
        wait_for_steer.await.unwrap();

        let wire = tool_start(3, "call", "echo", json!({"input": "ok"}))
            + &block_stop(3)
            + &data(json!({"type": "message_delta", "delta": {}, "usage": {"output_tokens": 2}}))
            + &data(json!({
                "type": "message_delta", "delta": {"stop_reason": "tool_use"},
                "usage": {"output_tokens": 3}
            }))
            + &data(json!({"type": "message_stop"}));
        write_chunk(&mut socket, wire.as_bytes()).await;

        let (mut socket, _, body) = accept_request(&listener).await;
        assert_eq!(
            body["messages"],
            json!([
                {"role": "user", "content": [{"type": "text", "text": "use echo"}]},
                {"role": "assistant", "content": [
                    thinking, redacted,
                    {"type": "text", "text": "Checking"},
                    {"type": "tool_use", "id": "call", "name": "echo", "input": {"input": "ok"}}
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "call", "content": "ok", "is_error": false},
                    {"type": "text", "text": "refine the request"}
                ]}
            ])
        );
        let wire = data(json!({"type": "message_start", "message": {"usage": {
            "input_tokens": 8, "output_tokens": 5, "cache_read_input_tokens": 4
        }}}))
            + &block_start(0, json!({"type": "text", "text": "Done"}))
            + &block_stop(0)
            + &end("end_turn");
        write_response(&mut socket, "200 OK", SSE, "", &wire).await;
    });

    let workspace = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().join("sessions.sqlite");
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let provider = Arc::new(provider);
    let mut tools = StaticToolProvider::new();
    tools.register(Arc::new(Echo));
    let harness = Harness::builder(provider.clone(), store.clone())
        .tools(Arc::new(tools))
        .spawn(&Handle::current());
    let session = harness
        .create_session(
            workspace.path().to_str().unwrap(),
            AnthropicProvider::PROVIDER_NAME,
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
    let outcome = timeout(DEADLINE, async {
        while !matches!(
            events.recv().await.unwrap().payload,
            Event::TextDelta { .. }
        ) {}
        harness
            .send(Command::Submit {
                command_id: "steer".into(),
                session_id: session.id.clone(),
                mode: InputMode::Steer,
                text: "refine the request".into(),
            })
            .await
            .unwrap();
        release.send(()).unwrap();
        loop {
            if let Event::TurnFinished { outcome } = events.recv().await.unwrap().payload {
                break outcome;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(outcome, TurnOutcome::Completed);
    server.await.unwrap();
    let (live, _) = harness.subscribe(&session.id).await.unwrap();
    assert_eq!(
        live.usage,
        TokenUsage {
            input_tokens: 22,
            output_tokens: 8,
            cache_read_tokens: Some(4),
            cache_write_tokens: Some(4),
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
                input_tokens: 10,
                output_tokens: 3,
                cache_read_tokens: None,
                cache_write_tokens: Some(4)
            },
            TokenUsage {
                input_tokens: 12,
                output_tokens: 5,
                cache_read_tokens: Some(4),
                cache_write_tokens: None
            },
        ]
    );
    let restarted = Harness::builder(provider, reopened).spawn(&Handle::current());
    let (restored, _) = restarted.subscribe(&session.id).await.unwrap();
    assert_eq!(restored.usage, live.usage);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn replays_thinking_and_multiple_tool_calls_and_groups_results() {
    let (listener, provider) = endpoint(Some("   ")).await;
    let redacted = json!({"type": "redacted_thinking", "data": "encrypted", "extra": 3});
    let thinking =
        json!({"type": "thinking", "thinking": "initial thought", "signature": "pre-signed"});
    let expected_redacted = redacted.clone();
    let expected_thinking = thinking.clone();
    let server = tokio::spawn(async move {
        let (mut socket, head, body) = accept_request(&listener).await;
        assert!(!head.lines().any(|line| line.starts_with("x-api-key:")));
        assert!(body.get("system").is_none());
        assert!(body.get("tools").is_none());
        let wire = block_start(1, redacted)
            + &block_start(
                0,
                json!({"type": "thinking", "thinking": "initial", "signature": "pre-"}),
            )
            + &block_delta(0, json!({"type": "thinking_delta", "thinking": " thought"}))
            + &block_delta(0, json!({"type": "signature_delta", "signature": "signed"}))
            + &block_stop(1)
            + &block_stop(0)
            + &block_start(2, json!({"type": "text", "text": "Checking"}))
            + &block_stop(2)
            + &tool_start(4, "empty", "status", json!({}))
            + &tool_start(3, "read", "read", json!({}))
            + &block_delta(
                3,
                json!({"type": "input_json_delta", "partial_json": "{\"path\":"}),
            )
            + &block_delta(
                3,
                json!({"type": "input_json_delta", "partial_json": "\"note\"}"}),
            )
            + &block_stop(4)
            + &block_stop(3)
            + &tool_start(5, "initial", "read", json!({"path": "fallback"}))
            + &block_stop(5)
            + &end("tool_use");
        write_response(&mut socket, "200 OK", SSE, "", &wire).await;

        let (mut socket, _, body) = accept_request(&listener).await;
        assert_eq!(
            body["messages"],
            json!([
                {"role": "user", "content": [{"type": "text", "text": "hello"}]},
                {"role": "assistant", "content": [
                    thinking, expected_redacted,
                    {"type": "text", "text": "Checking"},
                    {"type": "tool_use", "id": "read", "name": "read", "input": {"path": "note"}},
                    {"type": "tool_use", "id": "empty", "name": "status", "input": {}},
                    {"type": "tool_use", "id": "initial", "name": "read", "input": {"path": "fallback"}},
                ]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "read", "content": "contents", "is_error": false},
                    {"type": "tool_result", "tool_use_id": "empty", "content":
                        json!({"type": "interrupted_unknown", "message": "Side effect status is unknown."}).to_string(), "is_error": true},
                    {"type": "tool_result", "tool_use_id": "initial", "content":
                        json!({"type": "failed", "code": "missing", "message": "not found"}).to_string(), "is_error": true},
                    {"type": "text", "text": "follow-up"},
                    {"type": "text", "text": "second user message"},
                ]},
            ])
        );
        let wire = block_start(0, json!({"type": "text", "text": "Done"}))
            + &block_stop(0)
            + &end("end_turn");
        write_response(&mut socket, "200 OK", SSE, "", &wire).await;
    });
    let token = CancellationToken::new();
    let events = collect(provider.stream(request(), token.clone()).await.unwrap()).await;
    let [
        ModelEvent::ThinkingRedacted,
        ModelEvent::ThinkingDelta(initial_thought),
        ModelEvent::ThinkingDelta(thought_delta),
        ModelEvent::TextDelta(text),
        ModelEvent::OpaqueBlock(first),
        ModelEvent::OpaqueBlock(second),
        ModelEvent::ToolCallComplete(read),
        ModelEvent::ToolCallComplete(empty),
        ModelEvent::ToolCallComplete(initial),
        ModelEvent::Done {
            stop_reason: StopReason::ToolUse,
        },
    ] = events.as_slice()
    else {
        panic!("unexpected event batch: {events:?}");
    };
    assert_eq!(initial_thought, "initial");
    assert_eq!(thought_delta, " thought");
    for block in [first, second] {
        assert_eq!(block.provider, AnthropicProvider::PROVIDER_NAME);
        assert_eq!(block.schema_version, 1);
    }
    assert_eq!(first.data, expected_thinking);
    assert_eq!(second.data["type"], "redacted_thinking");
    let foreign = OpaqueBlock {
        provider: "openai_chat".into(),
        ..first.clone()
    };
    let future = OpaqueBlock {
        schema_version: 2,
        ..second.clone()
    };
    let result = |call: &ProposedToolCall, outcome| ChatMessage::ToolResult {
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        outcome,
    };
    let continuation = ModelRequest {
        system_prompt: Some(String::new()),
        messages: vec![
            user("hello"),
            ChatMessage::Assistant {
                text: text.clone(),
                tool_calls: vec![read.clone(), empty.clone(), initial.clone()],
                opaque_blocks: vec![
                    foreign.clone(),
                    first.clone(),
                    future.clone(),
                    second.clone(),
                ],
            },
            result(
                read,
                ToolCallOutcome::Succeeded {
                    output: ToolOutput {
                        content: "contents".into(),
                        truncated: false,
                        original_bytes: None,
                    },
                },
            ),
            result(empty, ToolCallOutcome::InterruptedUnknown),
            result(
                initial,
                ToolCallOutcome::Failed {
                    code: "missing".into(),
                    message: "not found".into(),
                },
            ),
            user("follow-up"),
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![],
                opaque_blocks: vec![foreign, future],
            },
            user("second user message"),
        ],
        ..request()
    };
    let stream = provider.stream(continuation, token).await.unwrap();
    assert_eq!(
        collect(stream).await,
        [
            ModelEvent::TextDelta("Done".into()),
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            },
        ]
    );
    server.await.unwrap();
}

#[tokio::test]
async fn rejects_invalid_tool_batch_before_emitting_any_tool() {
    for (id, name, partial, expected) in [
        ("bad", "read", "[]", "JSON object"),
        ("bad", "read", "{", "arguments JSON"),
        ("", "read", "{}", "ID or name"),
        ("bad", " ", "{}", "ID or name"),
    ] {
        let (listener, provider) = endpoint(None).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            let wire = tool_start(0, "good", "read", json!({}))
                + &block_stop(0)
                + &tool_start(1, id, name, json!({}))
                + &block_delta(
                    1,
                    json!({"type": "input_json_delta", "partial_json": partial}),
                )
                + &block_stop(1)
                + &end("tool_use");
            write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        });
        let mut stream = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        assert!(
            matches!(next(&mut stream).await, Some(Err(ProviderError::Protocol(message))) if message.contains(expected))
        );
        assert!(next(&mut stream).await.is_none());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn maps_http_and_sse_errors_and_redacts_the_api_key() {
    for (status, code) in [
        ("401 Unauthorized", "auth"),
        ("429 Too Many Requests", "rate_limited"),
        ("500 Internal Server Error", "network"),
    ] {
        let (listener, provider) = endpoint(Some(KEY)).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            let body = json!({"error": {"message": format!("rejected {KEY}")}}).to_string();
            write_response(&mut socket, status, "application/json", "", &body).await;
        });
        let error = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(error.to_error_info().code, code);
        assert!(error.to_string().contains(&format!("HTTP {status}")));
        assert!(error.to_string().contains("rejected [REDACTED]"));
        assert!(!error.to_string().contains(KEY));
        server.await.unwrap();
    }

    for (kind, code) in [
        ("authentication_error", "auth"),
        ("permission_error", "auth"),
        ("rate_limit_error", "rate_limited"),
        ("overloaded_error", "network"),
        ("api_error", "network"),
        ("invalid_request_error", "protocol"),
    ] {
        let (listener, provider) = endpoint(Some(KEY)).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            let wire = named(
                "error",
                json!({"error": {"type": kind, "message": format!("rejected {KEY}")}}),
            );
            write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        });
        let mut stream = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        let error = next(&mut stream).await.unwrap().unwrap_err();
        assert_eq!(error.to_error_info().code, code);
        assert_eq!(error.to_string(), "rejected [REDACTED]");
        assert!(next(&mut stream).await.is_none());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn requires_message_stop_and_reason_and_validates_json() {
    for (wire, code, expected) in [
        (reason("end_turn"), "stream_broken", "before message_stop"),
        (
            named("message_stop", json!({})),
            "stream_broken",
            "missing Anthropic stop reason",
        ),
        (
            "event: ping\ndata: not-json\n\n".to_owned(),
            "protocol",
            "invalid Anthropic event JSON",
        ),
        (
            block_start(0, json!({"type": "tool_use", "id": "call", "name": "read"}))
                + &end("tool_use"),
            "stream_broken",
            "unfinished Anthropic content blocks",
        ),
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
        let error = next(&mut stream).await.unwrap().unwrap_err();
        assert_eq!(error.to_error_info().code, code);
        assert!(error.to_string().contains(expected));
        assert!(next(&mut stream).await.is_none());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn maps_max_tokens_and_other_stop_reasons_and_keeps_initial_usage() {
    for (wire_reason, stop_reason) in [
        ("max_tokens", StopReason::MaxTokens),
        ("stop_sequence", StopReason::Other("stop_sequence".into())),
        ("tool_use", StopReason::Other("tool_use".into())),
    ] {
        let (listener, provider) = endpoint(None).await;
        let server = tokio::spawn(async move {
            let (mut socket, _, _) = accept_request(&listener).await;
            let wire = data(json!({"type": "message_start", "message": {
                "usage": {"input_tokens": 4, "output_tokens": 2}
            }})) + &end(wire_reason);
            write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        });
        let stream = provider
            .stream(request(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            collect(stream).await,
            [
                ModelEvent::Usage(TokenUsage {
                    input_tokens: 4,
                    output_tokens: 2,
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                }),
                ModelEvent::Done { stop_reason },
            ]
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn cancellation_closes_the_connection_mid_stream() {
    let (listener, provider) = endpoint(None).await;
    let server = tokio::spawn(async move {
        let (mut socket, _, _) = accept_request(&listener).await;
        start_chunked(&mut socket).await;
        let wire = block_start(0, json!({"type": "text", "text": "streaming"}));
        write_chunk(&mut socket, wire.as_bytes()).await;
        assert_disconnected(&mut socket).await;
    });
    let cancel = CancellationToken::new();
    let mut stream = provider.stream(request(), cancel.clone()).await.unwrap();
    assert_eq!(
        next(&mut stream).await.unwrap().unwrap(),
        ModelEvent::TextDelta("streaming".into())
    );
    cancel.cancel();
    assert!(next(&mut stream).await.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn router_serves_openai_anthropic_and_a_custom_endpoint_in_one_harness() {
    let (anthropic_listener, anthropic) = endpoint(None).await;
    let openai_listener = listener().await;
    let custom_listener = listener().await;
    let openai = |listener| {
        Arc::new(
            OpenAiChatProvider::new(OpenAiChatConfig {
                base_url: base_url(listener),
                ..Default::default()
            })
            .unwrap(),
        )
    };
    let mut router = ModelProviderRouter::new()
        .with_provider(OpenAiChatProvider::PROVIDER_NAME, openai(&openai_listener))
        .with_provider(AnthropicProvider::PROVIDER_NAME, Arc::new(anthropic));
    router.register(OTHER_ROUTE, openai(&custom_listener));

    for name in ["openai_chat", "anthropic", OTHER_ROUTE] {
        assert!(router.supports_provider(name));
    }
    assert!(!router.supports_provider("unregistered"));
    let error = router
        .stream(
            ModelRequest {
                provider: "unregistered".into(),
                ..request()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, ProviderError::Protocol(message) if message == "unsupported provider: unregistered")
    );

    let store = Arc::new(InMemorySessionStore::new());
    let handle = Harness::builder(Arc::new(router), store.clone()).spawn(&Handle::current());
    assert!(
        matches!(handle.create_session(".", "unregistered", "mock").await,
            Err(CoreError::UnsupportedProvider { session_id: None, provider }) if provider == "unregistered"
        )
    );
    assert!(handle.list_sessions().await.unwrap().is_empty());

    let mut sessions = Vec::new();
    let mut servers = Vec::new();
    for (route, listener, path) in [
        ("openai_chat", openai_listener, "/v1/chat/completions"),
        ("anthropic", anthropic_listener, "/v1/messages"),
        (OTHER_ROUTE, custom_listener, "/v1/chat/completions"),
    ] {
        servers.push(tokio::spawn(async move {
            let (mut socket, head, body) = accept_request(&listener).await;
            assert!(head.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
            assert_eq!(body["model"], json!(route));
            let wire = if route == "anthropic" {
                block_start(0, json!({"type": "text", "text": route}))
                    + &block_stop(0)
                    + &end("end_turn")
            } else {
                data(json!({"choices": [{"delta": {"content": route}, "finish_reason": "stop"}]}))
                    + "data: [DONE]\n\n"
            };
            write_response(&mut socket, "200 OK", SSE, "", &wire).await;
        }));
        let session = handle.create_session(".", route, route).await.unwrap();
        assert_eq!(session.provider, route);
        sessions.push(session);
    }
    assert_eq!(handle.list_sessions().await.unwrap().len(), 3);

    let unavailable = Session {
        id: "unavailable".into(),
        provider: "unregistered".into(),
        ..sessions[0].clone()
    };
    store.create_session(unavailable.clone()).await.unwrap();
    assert!(matches!(handle.send(Command::OpenSession {
        command_id: "open".into(), session_id: unavailable.id.clone(),
    }).await,
        Err(CoreError::UnsupportedProvider { session_id: Some(id), provider })
            if id == unavailable.id && provider == "unregistered"
    ));

    let mut receivers = Vec::new();
    for session in sessions {
        let (_, events) = handle.subscribe(&session.id).await.unwrap();
        handle
            .send(Command::Submit {
                command_id: format!("submit-{}", session.provider).into(),
                session_id: session.id,
                mode: Default::default(),
                text: "hello".into(),
            })
            .await
            .unwrap();
        receivers.push((session.provider, events));
    }
    for (route, mut receiver) in receivers {
        let (text, outcome) = timeout(DEADLINE, async {
            let mut text = String::new();
            loop {
                match receiver.recv().await.unwrap().payload {
                    Event::TextDelta { delta, .. } => text.push_str(&delta),
                    Event::TurnFinished { outcome } => break (text, outcome),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(text, route);
        assert_eq!(outcome, TurnOutcome::Completed);
    }
    for server in servers {
        server.await.unwrap();
    }
    handle.shutdown().await.unwrap();
}
