use felo_protocol::{
    ActiveTurn, ApprovalDecision, ApprovalRequest, AssistantBlock, CommittedInput, ErrorInfo,
    Event, FinishedTurn, InputSource, Item, OpaqueBlock, SessionSnapshot, TokenUsage,
    ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome, TurnPhase,
};
use serde_json::json;

use super::SnapshotProjector;
use crate::{JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, Session};

fn session(id: &str) -> Session {
    Session {
        id: id.into(),
        workspace_path: "/workspace".into(),
        provider: "provider-a".into(),
        model: "test-model".into(),
        created_at_ms: 1,
        updated_at_ms: 1,
    }
}

fn start(turn: &str, item: &str, text: &str) -> JournalEntry {
    JournalEntry::TurnStarted {
        turn_id: turn.into(),
        inputs: vec![CommittedInput {
            input_id: None,
            item_id: item.into(),
            source: InputSource::User,
            text: text.into(),
        }],
    }
}

fn assistant(turn: &str, item: &str, text: &str, opaque_blocks: Vec<OpaqueBlock>) -> JournalEntry {
    JournalEntry::AssistantMessageCommitted {
        turn_id: turn.into(),
        item_id: item.into(),
        blocks: vec![AssistantBlock::Text { text: text.into() }],
        opaque_blocks,
    }
}

fn propose(turn: &str, item: &str, call: &str, name: &str) -> JournalEntry {
    JournalEntry::ToolCallProposed {
        turn_id: turn.into(),
        item_id: item.into(),
        tool_call_id: call.into(),
        tool_name: name.into(),
        arguments: json!({"path": "file.txt"}),
    }
}

fn finish_tool(turn: &str, item: &str, outcome: ToolCallOutcome) -> JournalEntry {
    JournalEntry::ToolExecutionFinished {
        turn_id: turn.into(),
        item_id: item.into(),
        outcome,
    }
}

fn finish_turn(turn: &str, outcome: TurnOutcome) -> JournalEntry {
    JournalEntry::TurnFinished {
        turn_id: turn.into(),
        outcome,
    }
}

fn succeeded() -> ToolCallOutcome {
    ToolCallOutcome::Succeeded {
        output: ToolOutput {
            content: "done".into(),
            truncated: false,
            original_bytes: None,
        },
    }
}

fn records(entries: impl IntoIterator<Item = JournalEntry>) -> Vec<JournalRecord> {
    entries
        .into_iter()
        .enumerate()
        .map(|(index, entry)| JournalRecord {
            record_seq: index as u64 + 1,
            schema_version: JOURNAL_SCHEMA_VERSION,
            created_at_ms: 1,
            entry,
        })
        .collect()
}

fn approval(turn: &str, id: &str, item: &str, call: &str) -> ApprovalRequest {
    ApprovalRequest {
        approval_id: id.into(),
        turn_id: turn.into(),
        item_id: item.into(),
        tool_call_id: call.into(),
        tool_name: "write".into(),
        preview: ToolPreview {
            summary: "write file".into(),
            detail: None,
            cwd: None,
            file_path: Some("file.txt".into()),
        },
    }
}

fn prepared(request: &ApprovalRequest) -> JournalEntry {
    JournalEntry::ToolCallPrepared {
        turn_id: request.turn_id.clone(),
        item_id: request.item_id.clone(),
        preview: request.preview.clone(),
    }
}

fn requested(request: &ApprovalRequest) -> JournalEntry {
    JournalEntry::ApprovalRequested {
        turn_id: request.turn_id.clone(),
        item_id: request.item_id.clone(),
        approval_id: request.approval_id.clone(),
    }
}

fn project(session: &Session, records: &[JournalRecord]) -> SessionSnapshot {
    SnapshotProjector::from_records(session, records)
        .unwrap()
        .snapshot()
        .clone()
}

#[test]
fn live_and_journal_usage_agree_across_steps_and_turns() {
    let session = session("session");
    let mut live = SnapshotProjector::new(&session);
    let mut entries = Vec::new();
    let first = [
        TokenUsage {
            input_tokens: 8,
            output_tokens: 2,
            cache_read_tokens: None,
            cache_write_tokens: Some(0),
        },
        TokenUsage {
            input_tokens: 10,
            output_tokens: 4,
            cache_read_tokens: Some(3),
            cache_write_tokens: None,
        },
    ];
    let second = [TokenUsage {
        input_tokens: 5,
        output_tokens: 1,
        cache_read_tokens: Some(2),
        cache_write_tokens: None,
    }];
    for (turn, user_item, steps, outcome) in [
        ("first", "user-1", first.as_slice(), TurnOutcome::Completed),
        ("second", "user-2", second.as_slice(), TurnOutcome::Failed),
    ] {
        let turn_id = turn.into();
        entries.push(start(turn, user_item, "hello"));
        live.apply_event(
            Some(&turn_id),
            &Event::TurnStarted {
                inputs: vec![CommittedInput {
                    input_id: None,
                    item_id: user_item.into(),
                    source: InputSource::User,
                    text: "hello".into(),
                }],
            },
        );
        for usage in steps {
            entries.push(JournalEntry::UsageRecorded {
                turn_id: turn_id.clone(),
                usage: usage.clone(),
            });
            live.apply_event(
                Some(&turn_id),
                &Event::UsageUpdated {
                    usage: usage.clone(),
                },
            );
            assert_eq!(
                live.snapshot().usage,
                project(&session, &records(entries.clone())).usage
            );
        }
        entries.push(finish_turn(turn, outcome));
        live.apply_event(Some(&turn_id), &Event::TurnFinished { outcome });
    }
    assert_eq!(live.snapshot(), &project(&session, &records(entries)));
    assert_eq!(
        live.snapshot().usage,
        TokenUsage {
            input_tokens: 23,
            output_tokens: 7,
            cache_read_tokens: Some(5),
            cache_write_tokens: Some(0),
        }
    );
}

#[test]
fn snapshot_replays_card_transitions_and_multiple_turns() {
    let session = session("session");
    let request = approval("first", "approval", "tool-1", "call");
    let abandoned = approval("second", "abandoned", "tool-2", "call");
    let error = ErrorInfo {
        code: "network".into(),
        message: "connection lost".into(),
        recoverable: true,
        params: Default::default(),
    };
    let entries = records([
        start("first", "user-1", "hello"),
        assistant("first", "assistant-1", "I can help", vec![]),
        propose("first", "tool-1", "call", "write"),
        prepared(&request),
        requested(&request),
        JournalEntry::ApprovalResolved {
            turn_id: "first".into(),
            approval_id: "old".into(),
            item_id: "tool-1".into(),
            decision: ApprovalDecision::AllowOnce,
        },
        JournalEntry::ApprovalResolved {
            turn_id: "first".into(),
            approval_id: request.approval_id.clone(),
            item_id: "tool-1".into(),
            decision: ApprovalDecision::AllowOnce,
        },
        JournalEntry::ToolExecutionStarted {
            turn_id: "first".into(),
            item_id: "tool-1".into(),
        },
        JournalEntry::ErrorRecorded {
            turn_id: "first".into(),
            item_id: None,
            error: error.clone(),
        },
        finish_tool("first", "tool-1", succeeded()),
        finish_turn("first", TurnOutcome::Completed),
        start("second", "user-2", "again"),
        propose("second", "tool-2", "call", "write"),
        prepared(&abandoned),
        requested(&abandoned),
        JournalEntry::ErrorRecorded {
            turn_id: "second".into(),
            item_id: Some("error-2".into()),
            error: error.clone(),
        },
        finish_turn("second", TurnOutcome::Failed),
    ]);
    let at = |count| project(&session, &entries[..count]);
    let idle = at(0);
    assert_eq!(idle.active_turn, None);
    assert_eq!(idle.last_turn, None);
    assert_eq!(idle.pending_approval, None);
    assert_eq!((idle.last_event_seq, idle.stream_epoch), (0, 0));

    assert_eq!(
        at(3).items,
        [
            Item::UserMessage {
                id: "user-1".into(),
                text: "hello".into()
            },
            Item::AssistantMessage {
                id: "assistant-1".into(),
                blocks: vec![AssistantBlock::Text {
                    text: "I can help".into()
                }],
                opaque_blocks: vec![]
            },
            Item::ToolCall {
                id: "tool-1".into(),
                tool_call_id: "call".into(),
                tool_name: "write".into(),
                preview: None,
                status: ToolCallStatus::Pending,
            },
        ]
    );
    let card = |status| Item::ToolCall {
        id: "tool-1".into(),
        tool_call_id: "call".into(),
        tool_name: "write".into(),
        preview: Some(request.preview.clone()),
        status,
    };
    let first_turn = |phase| {
        Some(ActiveTurn {
            id: "first".into(),
            phase,
        })
    };
    assert_eq!(at(4).active_turn, first_turn(TurnPhase::Preparing));
    assert_eq!(at(4).pending_approval, None);
    assert_eq!(at(4).items[2], card(ToolCallStatus::Pending));
    let awaiting = at(5);
    assert_eq!(
        awaiting.active_turn,
        first_turn(TurnPhase::AwaitingApproval)
    );
    assert_eq!(awaiting.pending_approval.as_ref(), Some(&request));
    assert_eq!(awaiting.items[2], card(ToolCallStatus::AwaitingApproval));
    assert_eq!(at(6).pending_approval.as_ref(), Some(&request));
    let resolved = at(7);
    assert_eq!(resolved.active_turn, first_turn(TurnPhase::Preparing));
    assert_eq!(resolved.pending_approval, None);
    assert_eq!(resolved.items, awaiting.items);

    let running = at(8);
    assert_eq!(running.active_turn, first_turn(TurnPhase::RunningTool));
    assert_eq!(running.pending_approval, None);
    assert_eq!(running.items[2], card(ToolCallStatus::Running));
    assert_eq!(at(9).items, running.items);
    assert_eq!(at(10).active_turn, first_turn(TurnPhase::Preparing));
    let completed = at(11);
    assert_eq!(completed.active_turn, None);
    assert_eq!(
        completed.last_turn,
        Some(FinishedTurn {
            id: "first".into(),
            outcome: TurnOutcome::Completed,
        })
    );
    assert_eq!(
        completed.items[2],
        card(ToolCallStatus::Finished {
            outcome: succeeded()
        })
    );
    assert_eq!(completed.items.len(), 3);
    assert_eq!(
        at(12).active_turn,
        Some(ActiveTurn {
            id: "second".into(),
            phase: TurnPhase::Preparing,
        })
    );
    for count in 12..entries.len() {
        assert_eq!(at(count).last_turn, completed.last_turn);
    }
    assert_eq!(at(15).pending_approval, Some(abandoned));

    let failed = at(entries.len());
    assert_eq!(failed.active_turn, None);
    assert_eq!(
        failed.last_turn,
        Some(FinishedTurn {
            id: "second".into(),
            outcome: TurnOutcome::Failed,
        })
    );
    assert_eq!(failed.pending_approval, None);
    assert_eq!(failed.items.len(), 6);
    assert_eq!(failed.items[..3], completed.items);
    assert_eq!(
        failed.items[5],
        Item::ErrorNotice {
            id: "error-2".into(),
            error
        }
    );
}

#[test]
fn snapshot_ignores_stale_turn_finish_and_approval_records() {
    let session = session("session");
    let pending = approval("second", "approval", "tool", "call");
    let entries = records([
        start("first", "user-1", "hello"),
        finish_turn("first", TurnOutcome::Completed),
        start("second", "user-2", "again"),
        propose("second", "tool", "call", "write"),
        prepared(&pending),
        requested(&pending),
        finish_turn("first", TurnOutcome::Failed),
        requested(&approval("first", "stale", "tool-1", "call")),
        prepared(&approval("first", "stale", "tool-1", "call")),
        JournalEntry::ToolExecutionStarted {
            turn_id: "first".into(),
            item_id: "tool-1".into(),
        },
        JournalEntry::ApprovalResolved {
            turn_id: "first".into(),
            approval_id: pending.approval_id,
            item_id: "tool-1".into(),
            decision: ApprovalDecision::AllowOnce,
        },
    ]);
    let awaiting = project(&session, &entries[..6]);
    for count in 7..=entries.len() {
        assert_eq!(project(&session, &entries[..count]), awaiting);
    }
}

#[test]
fn snapshot_creates_finished_card_for_a_validation_failure_without_preview() {
    let outcome = ToolCallOutcome::Failed {
        code: "invalid_arguments".into(),
        message: "expected path".into(),
    };
    let journal = records([
        start("turn", "user", "hello"),
        propose("turn", "tool", "call", "read"),
        finish_tool("turn", "tool", outcome.clone()),
    ]);
    assert_eq!(
        project(&session("session"), &journal).items[1],
        Item::ToolCall {
            id: "tool".into(),
            tool_call_id: "call".into(),
            tool_name: "read".into(),
            preview: None,
            status: ToolCallStatus::Finished { outcome },
        }
    );
}

#[test]
fn live_and_journal_snapshots_agree_after_denial_while_the_next_tool_prepares() {
    let session = session("session");
    let request = approval("turn", "approval", "tool-1", "first");
    let denied = ToolCallOutcome::Denied { reason: None };
    let entries = records([
        start("turn", "user", "use both tools"),
        propose("turn", "tool-1", "first", "write"),
        propose("turn", "tool-2", "second", "write"),
        prepared(&request),
        requested(&request),
        JournalEntry::ApprovalResolved {
            turn_id: request.turn_id.clone(),
            approval_id: request.approval_id.clone(),
            item_id: request.item_id.clone(),
            decision: ApprovalDecision::Deny { reason: None },
        },
        finish_tool("turn", "tool-1", denied.clone()),
    ]);
    let updated = |item: &str, call: &str, preview, status| Event::ToolCallUpdated {
        item_id: item.into(),
        tool_call_id: call.into(),
        tool_name: "write".into(),
        preview,
        status,
    };
    let mut live = SnapshotProjector::new(&session);
    for event in [
        Event::TurnStarted {
            inputs: vec![CommittedInput {
                input_id: None,
                item_id: "user".into(),
                source: InputSource::User,
                text: "use both tools".into(),
            }],
        },
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming,
        },
        updated("tool-1", "first", None, ToolCallStatus::Pending),
        updated("tool-2", "second", None, ToolCallStatus::Pending),
        Event::TurnPhaseChanged {
            phase: TurnPhase::AwaitingApproval,
        },
        updated(
            "tool-1",
            "first",
            Some(request.preview.clone()),
            ToolCallStatus::AwaitingApproval,
        ),
        Event::ApprovalRequested {
            request: request.clone(),
        },
    ] {
        live.apply_event(Some(&request.turn_id), &event);
    }
    assert_eq!(live.snapshot(), &project(&session, &entries[..5]));

    live.apply_event(
        Some(&request.turn_id),
        &updated(
            "tool-1",
            "first",
            Some(request.preview),
            ToolCallStatus::Finished { outcome: denied },
        ),
    );
    assert_eq!(live.snapshot(), &project(&session, &entries));
}
