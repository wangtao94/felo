use std::fmt::Debug;

use felo_protocol::{
    ActiveTurn, ApprovalDecision, ApprovalId, AssistantBlock, AssistantDraft,
    BackgroundStartReason, BackgroundTaskStatus, Command, CommandId, ErrorInfo, Event,
    EventEnvelope, FinishedTurn, InputId, InputMode, Item, ItemId, OpaqueBlock, SessionId,
    SessionSnapshot, TaskId, TokenUsage, ToolCallId, ToolCallOutcome, ToolCallStatus, TurnId,
    TurnOutcome, TurnPhase,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

fn assert_roundtrip<T>(value: &T, expected_json: Value)
where
    T: Debug + PartialEq + Serialize + DeserializeOwned,
{
    let encoded = serde_json::to_string(value).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&encoded).unwrap(),
        expected_json
    );
    assert_eq!(&serde_json::from_str::<T>(&encoded).unwrap(), value);
}

fn assert_json_roundtrip<T>(expected_json: Value)
where
    T: Debug + PartialEq + Serialize + DeserializeOwned,
{
    let value = serde_json::from_value::<T>(expected_json.clone()).unwrap();
    assert_roundtrip(&value, expected_json);
}

#[test]
fn ids_are_bare_json_strings() {
    assert_roundtrip(&CommandId::new("command-1"), json!("command-1"));
    assert_roundtrip(&SessionId::new("session-1"), json!("session-1"));
    assert_roundtrip(&TaskId::new("task-1"), json!("task-1"));
    assert_roundtrip(&InputId::new("input-1"), json!("input-1"));
    assert_roundtrip(&TurnId::new("turn-1"), json!("turn-1"));
    assert_roundtrip(&ItemId::new("item-1"), json!("item-1"));
    assert_roundtrip(&ApprovalId::new("approval-1"), json!("approval-1"));
    assert_roundtrip(&ToolCallId::new("tool-call-1"), json!("tool-call-1"));
}

#[test]
fn approval_decisions_use_snake_case_type_tags() {
    assert_roundtrip(&ApprovalDecision::AllowOnce, json!({"type": "allow_once"}));
    assert_roundtrip(
        &ApprovalDecision::Deny {
            reason: Some("outside workspace".into()),
        },
        json!({"type": "deny", "reason": "outside workspace"}),
    );
    assert_roundtrip(
        &ApprovalDecision::Deny { reason: None },
        json!({"type": "deny", "reason": null}),
    );
}

#[test]
fn commands_use_snake_case_type_tags() {
    let open = Command::OpenSession {
        command_id: "c1".into(),
        session_id: "s1".into(),
    };
    assert_eq!(open.command_id().as_str(), "c1");
    assert_roundtrip(
        &open,
        json!({"type": "open_session", "command_id": "c1", "session_id": "s1"}),
    );

    let submit = Command::Submit {
        command_id: "c2".into(),
        session_id: "s1".into(),
        mode: Default::default(),
        text: "你好".into(),
    };
    assert_eq!(submit.command_id().as_str(), "c2");
    assert_roundtrip(
        &submit,
        json!({"type": "submit", "command_id": "c2", "session_id": "s1", "text": "你好", "mode": "followup"}),
    );
    assert_eq!(
        serde_json::from_value::<Command>(json!({
            "type": "submit", "command_id": "c2", "session_id": "s1", "text": "你好"
        }))
        .unwrap(),
        submit
    );

    for (payload, id) in [
        (
            json!({"type": "stop_task", "command_id": "c9", "session_id": "s1", "task_id": "task-1"}),
            "c9",
        ),
        (
            json!({"type": "remove_input", "command_id": "c6", "session_id": "s1", "input_id": "q1"}),
            "c6",
        ),
        (
            json!({"type": "resume_queue", "command_id": "c7", "session_id": "s1"}),
            "c7",
        ),
        (
            json!({"type": "set_input_mode", "command_id": "c8", "session_id": "s1", "input_id": "q1", "mode": "steer"}),
            "c8",
        ),
    ] {
        let command: Command = serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(command.command_id().as_str(), id);
        assert_roundtrip(&command, payload);
    }

    let cancel = Command::Cancel {
        command_id: "c3".into(),
        session_id: "s1".into(),
        turn_id: "t1".into(),
    };
    assert_eq!(cancel.command_id().as_str(), "c3");
    assert_roundtrip(
        &cancel,
        json!({"type": "cancel", "command_id": "c3", "session_id": "s1", "turn_id": "t1"}),
    );

    let resolve = Command::ResolveApproval {
        command_id: "c4".into(),
        approval_id: "a1".into(),
        decision: ApprovalDecision::AllowOnce,
    };
    assert_eq!(resolve.command_id().as_str(), "c4");
    assert_roundtrip(
        &resolve,
        json!({
            "type": "resolve_approval", "command_id": "c4", "approval_id": "a1",
            "decision": {"type": "allow_once"}
        }),
    );

    let update = Command::UpdateSessionModel {
        command_id: "c5".into(),
        session_id: "s1".into(),
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
    };
    assert_eq!(update.command_id().as_str(), "c5");
    assert_roundtrip(
        &update,
        json!({
            "type": "update_session_model", "command_id": "c5", "session_id": "s1",
            "provider": "anthropic", "model": "claude-sonnet-4-6"
        }),
    );
}

#[test]
fn input_modes_are_snake_case_strings() {
    for (mode, name) in [
        (InputMode::Followup, "followup"),
        (InputMode::Steer, "steer"),
        (InputMode::Interrupt, "interrupt"),
    ] {
        assert_roundtrip(&mode, json!(name));
    }
}

#[test]
fn turn_phases_are_snake_case_strings() {
    for (phase, name) in [
        (TurnPhase::Preparing, "preparing"),
        (TurnPhase::Streaming, "streaming"),
        (TurnPhase::AwaitingApproval, "awaiting_approval"),
        (TurnPhase::RunningTool, "running_tool"),
        (TurnPhase::Cancelling, "cancelling"),
    ] {
        assert_roundtrip(&phase, json!(name));
    }
}

#[test]
fn turn_outcomes_are_snake_case_strings() {
    for (outcome, name) in [
        (TurnOutcome::Completed, "completed"),
        (TurnOutcome::Cancelled, "cancelled"),
        (TurnOutcome::Failed, "failed"),
    ] {
        assert_roundtrip(&outcome, json!(name));
    }
}

#[test]
fn active_and_finished_turns_roundtrip() {
    assert_roundtrip(
        &ActiveTurn {
            id: "t2".into(),
            phase: TurnPhase::Preparing,
        },
        json!({"id": "t2", "phase": "preparing"}),
    );
    assert_roundtrip(
        &FinishedTurn {
            id: "t1".into(),
            outcome: TurnOutcome::Completed,
        },
        json!({"id": "t1", "outcome": "completed"}),
    );
}

#[test]
fn tool_call_outcomes_use_snake_case_type_tags() {
    for outcome in [
        json!({
            "type": "succeeded",
            "output": {"content": "partial output", "truncated": true, "original_bytes": 2048}
        }),
        json!({"type": "failed", "code": "write_failed", "message": "Permission denied"}),
        json!({"type": "denied", "reason": "Keep the file unchanged"}),
        json!({"type": "cancelled_before_execution"}),
        json!({"type": "cancelled_during_execution"}),
        json!({"type": "interrupted_unknown"}),
    ] {
        assert_json_roundtrip::<ToolCallOutcome>(outcome);
    }
}

#[test]
fn tool_call_statuses_use_snake_case_type_tags() {
    for status in [
        json!({"type": "pending"}),
        json!({"type": "awaiting_approval"}),
        json!({"type": "running"}),
        json!({"type": "finished", "outcome": {"type": "interrupted_unknown"}}),
    ] {
        assert_json_roundtrip::<ToolCallStatus>(status);
    }
}

fn approval_request_json() -> Value {
    json!({
        "approval_id": "a1",
        "turn_id": "t1",
        "item_id": "i3",
        "tool_call_id": "tc1",
        "tool_name": "replace_text",
        "preview": {
            "summary": "Change greeting",
            "detail": "- hello\n+ 你好",
            "cwd": "/workspace",
            "file_path": "/workspace/greeting.txt"
        }
    })
}

fn error_info_json() -> Value {
    json!({"code": "stream_closed", "message": "The stream ended early", "recoverable": true})
}

#[test]
fn error_info_omits_empty_params_and_preserves_structured_params() {
    assert_json_roundtrip::<ErrorInfo>(error_info_json());
    assert_json_roundtrip::<ErrorInfo>(json!({
        "code": "rate_limited",
        "message": "Too many requests",
        "recoverable": true,
        "params": {"retry_after_secs": 30, "provider": "openai_chat"}
    }));
}

#[test]
fn every_event_roundtrips_in_an_envelope() {
    for payload in [
        json!({"type": "turn_started", "inputs": [
            {"input_id": "q1", "item_id": "i1", "source": {"type": "user"}, "text": "你好"},
            {"input_id": null, "item_id": "i2", "source": {"type": "user"}, "text": "Hello"}
        ]}),
        json!({"type": "inputs_committed", "inputs": [
            {"input_id": "q1", "item_id": "i3", "source": {"type": "user"}, "text": "steer"}
        ]}),
        json!({"type": "turn_phase_changed", "phase": "streaming"}),
        json!({"type": "thinking_delta", "item_id": "i1", "delta": "Planning"}),
        json!({"type": "thinking_redacted", "item_id": "i1"}),
        json!({"type": "text_delta", "item_id": "i1", "delta": "你好"}),
        json!({
            "type": "assistant_message_committed", "item_id": "i1", "blocks": assistant_blocks_json(),
            "opaque_blocks": [opaque_block_json()]
        }),
        json!({
            "type": "tool_call_updated", "item_id": "i2", "tool_call_id": "tc1",
            "tool_name": "replace_text", "preview": null, "status": {"type": "running"}
        }),
        json!({"type": "approval_requested", "request": approval_request_json()}),
        json!({
            "type": "instructions_loaded",
            "instructions": [{"source": "nested/AGENTS.md", "bytes": 32768, "truncated": true}]
        }),
        json!({"type": "usage_updated", "usage": {"input_tokens": 20, "output_tokens": 7}}),
        json!({"type": "error_raised", "item_id": "i1", "error": error_info_json()}),
        json!({"type": "error_raised", "item_id": null, "error": error_info_json()}),
        json!({"type": "turn_finished", "outcome": "cancelled"}),
    ] {
        assert_json_roundtrip::<Event>(payload.clone());
        assert_json_roundtrip::<EventEnvelope>(json!({
            "session_id": "s1", "turn_id": "t1", "stream_epoch": 2, "event_seq": 42,
            "payload": payload
        }));
    }
    assert_json_roundtrip::<EventEnvelope>(json!({
        "session_id": "s1", "turn_id": null, "stream_epoch": 2, "event_seq": 43,
        "payload": {"type": "error_raised", "item_id": null, "error": error_info_json()}
    }));
    for payload in [
        json!({"type": "input_queued", "input": queued_input_json()}),
        json!({"type": "input_queued", "input": {
            "id": "q2", "mode": "followup",
            "source": {"type": "task_completed", "task_id": "task-1"}, "text": "done"
        }}),
        json!({"type": "input_mode_changed", "input_id": "q1", "mode": "interrupt"}),
        json!({"type": "input_removed", "input_id": "q1"}),
        json!({"type": "queue_paused_changed", "paused": true}),
    ] {
        assert_json_roundtrip::<EventEnvelope>(json!({
            "session_id": "s1", "turn_id": null, "stream_epoch": 2, "event_seq": 44,
            "payload": payload
        }));
    }
    assert_roundtrip(
        &EventEnvelope {
            session_id: "s1".into(),
            turn_id: None,
            stream_epoch: 2,
            event_seq: 44,
            payload: Event::SessionModelUpdated {
                provider: "anthropic".into(),
                model: "claude-sonnet-4-6".into(),
            },
        },
        json!({
            "session_id": "s1", "turn_id": null, "stream_epoch": 2, "event_seq": 44,
            "payload": {
                "type": "session_model_updated", "provider": "anthropic", "model": "claude-sonnet-4-6"
            }
        }),
    );
}

fn queued_input_json() -> Value {
    json!({"id": "q1", "mode": "followup", "source": {"type": "user"}, "text": "你好"})
}

fn opaque_block_json() -> Value {
    json!({
        "provider": "anthropic",
        "schema_version": 1,
        "data": {"type": "thinking", "signature": "opaque", "extra": [null, true, 7, {"key": "值"}]}
    })
}

#[test]
fn opaque_blocks_preserve_provider_json() {
    assert_json_roundtrip::<OpaqueBlock>(opaque_block_json());
}

#[test]
fn session_items_and_full_snapshot_roundtrip() {
    let request = approval_request_json();
    let items = [
        json!({"type": "user_message", "id": "i1", "text": "Update the greeting"}),
        json!({
            "type": "assistant_message", "id": "i2", "blocks": assistant_blocks_json(),
            "opaque_blocks": [opaque_block_json()]
        }),
        json!({
            "type": "tool_call", "id": "i3", "tool_call_id": "tc1",
            "tool_name": "replace_text", "preview": request["preview"],
            "status": {"type": "awaiting_approval"}
        }),
        json!({"type": "error_notice", "id": "i4", "error": error_info_json()}),
        json!({"type": "task_notification", "id": "i6", "task_id": "task-1", "text": "done"}),
    ];
    for item in &items {
        assert_json_roundtrip::<Item>(item.clone());
    }
    let draft = json!({"item_id": "i5", "blocks": [
        {"type": "thinking", "text": "Continuing…"}
    ]});
    assert_json_roundtrip::<AssistantDraft>(draft.clone());
    let mut snapshot = json!({
        "session_id": "s1",
        "workspace_path": "/workspace",
        "provider": "anthropic",
        "model": "example-model",
        "last_event_seq": 42,
        "stream_epoch": 2,
        "active_turn": {"id": "t1", "phase": "awaiting_approval"},
        "last_turn": {"id": "t0", "outcome": "completed"},
        "items": items,
        "pending_approval": request,
        "assistant_draft": draft
    });
    let legacy: SessionSnapshot = serde_json::from_value(snapshot.clone()).unwrap();
    assert!(legacy.loaded_instructions.is_empty());
    assert!(legacy.queued_inputs.is_empty());
    assert!(legacy.background_tasks.is_empty());
    assert!(!legacy.queue_paused);
    snapshot["queued_inputs"] = json!([queued_input_json()]);
    snapshot["queue_paused"] = json!(true);
    snapshot["background_tasks"] = json!([task_summary_json()]);
    assert_eq!(legacy.usage, TokenUsage::default());
    snapshot["loaded_instructions"] =
        json!([{"source": "AGENTS.md", "bytes": 123, "truncated": false}]);
    snapshot["usage"] = json!({"input_tokens": 20, "output_tokens": 7, "cache_read_tokens": 0, "cache_write_tokens": 4});
    assert_json_roundtrip::<SessionSnapshot>(snapshot);
}

#[test]
fn token_usage_roundtrips_with_optional_cache_counts() {
    let legacy = json!({"input_tokens": 12, "output_tokens": 3});
    let usage = TokenUsage {
        input_tokens: 12,
        output_tokens: 3,
        cache_read_tokens: None,
        cache_write_tokens: None,
    };
    assert_eq!(
        serde_json::from_value::<TokenUsage>(legacy.clone()).unwrap(),
        usage
    );
    assert_roundtrip(&usage, legacy);
    assert_roundtrip(
        &TokenUsage {
            cache_read_tokens: Some(0),
            cache_write_tokens: Some(4),
            ..usage
        },
        json!({"input_tokens": 12, "output_tokens": 3, "cache_read_tokens": 0, "cache_write_tokens": 4}),
    );
}

#[test]
fn token_usage_accumulates_reported_cache_counts() {
    let mut usage = TokenUsage::default();
    usage.accumulate(&TokenUsage::default());
    assert_eq!(usage, TokenUsage::default());

    usage.accumulate(&TokenUsage {
        input_tokens: 6,
        output_tokens: 1,
        cache_read_tokens: Some(0),
        cache_write_tokens: None,
    });
    assert_eq!(usage.cache_read_tokens, Some(0));
    assert_eq!(usage.cache_write_tokens, None);

    usage.accumulate(&TokenUsage {
        input_tokens: 5,
        output_tokens: 2,
        cache_read_tokens: None,
        cache_write_tokens: Some(0),
    });
    assert_eq!(
        usage,
        TokenUsage {
            input_tokens: 11,
            output_tokens: 3,
            cache_read_tokens: Some(0),
            cache_write_tokens: Some(0),
        }
    );
}

#[test]
fn token_usage_accumulation_saturates_each_count() {
    let mut usage = TokenUsage {
        input_tokens: u64::MAX - 1,
        output_tokens: u64::MAX - 1,
        cache_read_tokens: Some(u64::MAX - 1),
        cache_write_tokens: Some(1),
    };
    usage.accumulate(&TokenUsage {
        input_tokens: u64::MAX,
        output_tokens: 2,
        cache_read_tokens: Some(2),
        cache_write_tokens: Some(u64::MAX),
    });
    assert_eq!(
        usage,
        TokenUsage {
            input_tokens: u64::MAX,
            output_tokens: u64::MAX,
            cache_read_tokens: Some(u64::MAX),
            cache_write_tokens: Some(u64::MAX),
        }
    );
}

fn assistant_blocks_json() -> Value {
    json!([
        {"type": "thinking", "text": "Planning", "duration_ms": 24},
        {"type": "redacted_thinking"},
        {"type": "text", "text": "你好"}
    ])
}

#[test]
fn assistant_blocks_roundtrip_with_optional_duration() {
    for block in assistant_blocks_json().as_array().unwrap() {
        assert_json_roundtrip::<AssistantBlock>(block.clone());
    }
    assert_roundtrip(
        &AssistantBlock::Thinking {
            text: "Planning".into(),
            duration_ms: None,
        },
        json!({"type": "thinking", "text": "Planning"}),
    );
}

fn task_summary_json() -> Value {
    json!({
        "id": "task-1",
        "origin_turn_id": "turn-1",
        "origin_item_id": "item-1",
        "command_summary": "echo hi",
        "cwd": "/workspace",
        "status": "completed",
        "started_at_ms": 1,
        "finished_at_ms": 2,
        "exit_code": 0,
        "signal": null,
        "output_available": true
    })
}

#[test]
fn background_task_values_use_snake_case() {
    for (status, name) in [
        (BackgroundTaskStatus::Running, "running"),
        (BackgroundTaskStatus::Stopping, "stopping"),
        (BackgroundTaskStatus::Completed, "completed"),
        (BackgroundTaskStatus::Failed, "failed"),
        (BackgroundTaskStatus::Stopped, "stopped"),
        (
            BackgroundTaskStatus::InterruptedUnknown,
            "interrupted_unknown",
        ),
    ] {
        assert_roundtrip(&status, json!(name));
    }
    assert_roundtrip(&BackgroundStartReason::Explicit, json!("explicit"));
    assert_roundtrip(
        &BackgroundStartReason::ForegroundTimeout,
        json!("foreground_timeout"),
    );
    assert_json_roundtrip::<Event>(json!({
        "type": "background_task_updated",
        "task": task_summary_json()
    }));
}
