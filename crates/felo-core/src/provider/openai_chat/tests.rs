use felo_protocol::{OpaqueBlock, ToolOutput};

use super::*;
use crate::ToolSpec;

fn request() -> ModelRequest {
    ModelRequest {
        model: "test-model".into(),
        system_prompt: Some("instructions".into()),
        messages: vec![ChatMessage::User {
            text: "hello".into(),
        }],
        tools: vec![],
    }
}

fn delta(
    assembler: &mut ChatStreamAssembler,
    tools: Value,
    reason: Option<&str>,
) -> Result<Option<String>, ProviderError> {
    assembler.push(
        &json!({"choices": [{
            "delta": {"tool_calls": tools}, "finish_reason": reason
        }]})
        .to_string(),
        None,
    )
}

#[test]
fn text_then_trailing_usage_before_done() {
    let mut decoder = SseDecoder::default();
    let mut assembler = ChatStreamAssembler::default();
    let mut wire = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\n",
        "data: [DONE]\n\n",
    )
    .as_bytes();
    let mut events = Vec::new();
    while let Some(data) = decoder.next(&mut wire).unwrap() {
        if data == "[DONE]" {
            events.extend(assembler.finish().unwrap());
            break;
        }
        events.extend(
            assembler
                .push(&data, None)
                .unwrap()
                .map(ModelEvent::TextDelta),
        );
    }
    assert_eq!(
        events,
        [
            ModelEvent::TextDelta("hello".into()),
            ModelEvent::Usage(TokenUsage {
                input_tokens: 5,
                output_tokens: 2
            }),
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn
            },
        ]
    );
}

#[test]
fn interleaved_tools_are_assembled_in_index_order() {
    let mut assembler = ChatStreamAssembler::default();
    assert_eq!(
        delta(
            &mut assembler,
            json!([
                {"index":9,"id":"b","function":{"name":"second","arguments":"["}},
                {"index":1,"function":{"arguments":"{\"a\":"}}
            ]),
            None
        )
        .unwrap(),
        None
    );
    assert_eq!(
        delta(
            &mut assembler,
            json!([
                {"index":1,"id":"a","function":{"name":"first","arguments":"1}"}},
                {"index":9,"id":"","function":{"name":"second","arguments":"]"}}
            ]),
            Some("tool_calls")
        )
        .unwrap(),
        None
    );
    assert_eq!(
        assembler.finish().unwrap(),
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

#[test]
fn malformed_or_unfinished_tools_yield_no_completed_batch() {
    for reason in [Some("tool_calls"), None] {
        let mut assembler = ChatStreamAssembler::default();
        assert_eq!(
            delta(
                &mut assembler,
                json!([
                    {"index":0,"id":"ok","function":{"name":"first","arguments":"null"}},
                    {"index":1,"id":"bad","function":{"name":"second","arguments":"{"}}
                ]),
                reason
            )
            .unwrap(),
            None
        );
        let error = assembler.finish().unwrap_err();
        if reason.is_some() {
            assert!(matches!(error, ProviderError::Protocol(_)));
        } else {
            assert!(matches!(error, ProviderError::StreamBroken(_)));
        }
    }
}

#[test]
fn empty_finish_reason_leaves_missing_finish_reason_at_eof() {
    let mut assembler = ChatStreamAssembler::default();
    assembler
        .push(r#"{"choices":[{"finish_reason":""}]}"#, None)
        .unwrap();
    assert!(matches!(
        assembler.finish(),
        Err(ProviderError::StreamBroken(_))
    ));
}

#[test]
fn empty_finish_reason_does_not_overwrite_tool_calls() {
    let mut assembler = ChatStreamAssembler::default();
    delta(
        &mut assembler,
        json!([{"index":0,"id":"one","function":{"name":"test","arguments":"{}"}}]),
        Some("tool_calls"),
    )
    .unwrap();
    assembler
        .push(r#"{"choices":[{"finish_reason":""}]}"#, None)
        .unwrap();
    assert_eq!(
        assembler.finish().unwrap(),
        [
            ModelEvent::ToolCallComplete(ProposedToolCall {
                id: "one".into(),
                name: "test".into(),
                arguments: json!({}),
            }),
            ModelEvent::Done {
                stop_reason: StopReason::ToolUse,
            },
        ]
    );
}

#[test]
fn stop_with_tools_is_normalized_and_empty_arguments_become_an_object() {
    for (reason, arguments) in [("stop", ""), ("function_call", "  ")] {
        let mut assembler = ChatStreamAssembler::default();
        delta(
            &mut assembler,
            json!([
                {"index":0,"id":"one","function":{"name":"test","arguments":arguments}}
            ]),
            Some(reason),
        )
        .unwrap();
        assert_eq!(
            assembler.finish().unwrap(),
            [
                ModelEvent::ToolCallComplete(ProposedToolCall {
                    id: "one".into(),
                    name: "test".into(),
                    arguments: json!({}),
                }),
                ModelEvent::Done {
                    stop_reason: StopReason::ToolUse
                },
            ]
        );
    }
}

#[test]
fn truncated_and_other_finishes_discard_incomplete_tools() {
    for (reason, stop_reason) in [
        ("length", StopReason::MaxTokens),
        ("content_filter", StopReason::Other("content_filter".into())),
    ] {
        let mut assembler = ChatStreamAssembler::default();
        delta(
            &mut assembler,
            json!([
                {"index":0,"function":{"arguments":"{"}}
            ]),
            Some(reason),
        )
        .unwrap();
        assembler
            .push(
                r#"{"usage":{"prompt_tokens":1,"completion_tokens":2}}"#,
                None,
            )
            .unwrap();
        assert_eq!(
            assembler.finish().unwrap(),
            [
                ModelEvent::Usage(TokenUsage {
                    input_tokens: 1,
                    output_tokens: 2
                }),
                ModelEvent::Done { stop_reason },
            ]
        );
    }
}

#[test]
fn rejects_conflicting_and_missing_tool_fields() {
    for update in [
        json!({"id":"other","index":0}),
        json!({"function":{"name":"other"},"index":0}),
    ] {
        let mut assembler = ChatStreamAssembler::default();
        delta(
            &mut assembler,
            json!([{"index":0,"id":"id","function":{"name":"name"}}]),
            None,
        )
        .unwrap();
        assert!(matches!(
            delta(&mut assembler, json!([update]), None),
            Err(ProviderError::Protocol(_))
        ));
    }
    for tools in [
        json!([]),
        json!([{"index":0,"id":" ","function":{"name":"name"}}]),
        json!([{"index":0,"id":"id","function":{"name":" "}}]),
    ] {
        let mut assembler = ChatStreamAssembler::default();
        delta(&mut assembler, tools, Some("tool_calls")).unwrap();
        assert!(matches!(
            assembler.finish(),
            Err(ProviderError::Protocol(_))
        ));
    }
}

#[test]
fn embedded_errors_take_precedence_and_are_redacted() {
    let mut assembler = ChatStreamAssembler::default();
    for (metadata, kind) in [
        (json!({"code":"invalid_api_key"}), "auth"),
        (json!({"type":"rate_limit_error"}), "rate_limited"),
        (json!({"status":503}), "network"),
        (json!({"code":"unknown"}), "protocol"),
    ] {
        let mut error = metadata;
        error["message"] = json!("failed secret-key");
        let payload = json!({"error":error,"choices":false});
        let error = assembler
            .push(&payload.to_string(), Some("secret-key"))
            .unwrap_err();
        assert_eq!(error.to_error_info().code, kind);
        assert_eq!(error.to_string(), "failed [REDACTED]");
    }
}

#[test]
fn non_object_sse_errors_stop_the_stream_and_are_redacted() {
    let mut assembler = ChatStreamAssembler::default();
    let key = r"secret\key";
    for (error, expected) in [
        (json!(format!("failed {key}")), "failed [REDACTED]"),
        (json!([key]), r#"["[REDACTED]"]"#),
        (json!(503), "503"),
    ] {
        let payload = json!({"error":error,"choices":[{"finish_reason":"stop"}]});
        let error = assembler.push(&payload.to_string(), Some(key)).unwrap_err();
        assert!(matches!(error, ProviderError::Protocol(message)
            if message == format!("OpenAI Chat stream error: {expected}")));
    }
    assert_eq!(assembler.push(r#"{"error":null}"#, None).unwrap(), None);
}

#[test]
fn invalid_sse_json_and_chunk_include_parse_diagnostics() {
    let mut assembler = ChatStreamAssembler::default();
    let error = assembler.push(r#"{"choices":"#, None).unwrap_err();
    assert!(matches!(error, ProviderError::Protocol(message)
        if message.starts_with("invalid OpenAI Chat event JSON: ") && message.contains("line 1")));

    let error = assembler
        .push(r#"{"choices":"secret-key"}"#, Some("secret-key"))
        .unwrap_err();
    assert!(matches!(error, ProviderError::Protocol(message)
        if message.starts_with("invalid OpenAI Chat chunk: ")
            && message.contains("invalid type")
            && message.contains("[REDACTED]")
            && !message.contains("secret-key")));
}

#[test]
fn reqwest_diagnostics_include_source_without_request_url() {
    let error = Client::new().get("invalid-url").build().unwrap_err();
    let error = error.with_url(Url::parse("https://localhost/v1?token=private").unwrap());
    let message = reqwest_error_message("OpenAI Chat request failed", error, None);
    assert!(message.contains("relative URL without a base"));
    assert!(!message.contains("localhost"));
    assert!(!message.contains("private"));
}

#[test]
fn serializes_messages_tools_and_all_outcomes() {
    let body = request_body(request(), false);
    assert_eq!(
        body,
        json!({
            "model":"test-model","stream":true,"messages":[
                {"role":"system","content":"instructions"}, {"role":"user","content":"hello"}
            ]
        })
    );
    let mut request = request();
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
    let body = request_body(request, true);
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

#[test]
fn strict_url_prefix_and_debug_redaction() {
    for (prefix, suffix) in [
        ("/v1", "/v1/chat/completions"),
        ("", "/chat/completions"),
        ("/v3///", "/v3/chat/completions"),
        ("/custom%20path?x=1", "/custom%20path/chat/completions?x=1"),
        ("/chat/completions", "/chat/completions/chat/completions"),
    ] {
        let config = OpenAiChatConfig {
            base_url: format!("http://localhost{prefix}"),
            api_key: Some("very-secret".into()),
            ..Default::default()
        };
        assert!(format!("{config:?}").contains("[REDACTED]"));
        assert!(!format!("{config:?}").contains("very-secret"));
        let provider = OpenAiChatProvider::new(config).unwrap();
        assert_eq!(
            provider.endpoint.as_str(),
            format!("http://localhost{suffix}")
        );
        assert!(!format!("{provider:?}").contains("very-secret"));
        assert_eq!(provider.provider_name(), "openai_chat");
    }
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
        assert!(matches!(result, Err(ProviderError::Protocol(_))));
    }
}
