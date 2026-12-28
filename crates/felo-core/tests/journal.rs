use std::sync::Arc;

use felo_core::{
    ChatMessage, ContextBuilder, ContextInput, CoreError, FullHistoryContextBuilder,
    InMemorySessionStore, JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, ProposedToolCall,
    Session, SessionStore, SqliteDb, SqliteSessionStore, ToolSpec,
    felo_protocol::{
        ActiveTurn, ApprovalDecision, ApprovalRequest, ErrorInfo, FinishedTurn, Item, OpaqueBlock,
        ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome, TurnPhase,
    },
    project_snapshot,
};
use serde_json::json;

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
        user_item_id: item.into(),
        text: text.into(),
    }
}

fn assistant(turn: &str, item: &str, text: &str, opaque_blocks: Vec<OpaqueBlock>) -> JournalEntry {
    JournalEntry::AssistantMessageCommitted {
        turn_id: turn.into(),
        item_id: item.into(),
        text: text.into(),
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

#[tokio::test]
async fn in_memory_session_store_contract() {
    session_store_contract(|| Arc::new(InMemorySessionStore::new())).await;
}

#[tokio::test]
async fn sqlite_session_store_contract() {
    session_store_contract(|| {
        Arc::new(SqliteSessionStore::new(SqliteDb::open_in_memory().unwrap()))
    })
    .await;
}

async fn session_store_contract(new_store: impl Fn() -> Arc<dyn SessionStore>) {
    keeps_session_metadata_and_independent_sequences(new_store().as_ref()).await;
    empty_batch_requires_a_session_and_preserves_its_metadata(new_store().as_ref()).await;
    concurrent_batches_allocate_contiguous_sequences_without_interleaving(new_store()).await;
    round_trips_every_journal_entry(new_store().as_ref()).await;
}

async fn keeps_session_metadata_and_independent_sequences(store: &dyn SessionStore) {
    let first = session("first");
    let second = session("second");

    for error in [
        store.get_session(&first.id).await.unwrap_err(),
        store.load_journal(&first.id).await.unwrap_err(),
        store
            .append_entry(&first.id, start("turn", "user", "hello"))
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(error, CoreError::SessionNotFound(id) if id == first.id));
    }
    store.create_session(first.clone()).await.unwrap();
    store.create_session(second.clone()).await.unwrap();
    assert!(matches!(
        store.create_session(Session { model: "replacement".into(), ..first.clone() }).await,
        Err(CoreError::SessionAlreadyExists(id)) if id == first.id
    ));
    assert_eq!(store.get_session(&first.id).await.unwrap(), first);
    assert!(store.load_journal(&first.id).await.unwrap().is_empty());

    let record_one = store
        .append_entry(&first.id, start("turn", "user", "hello"))
        .await
        .unwrap();
    let record_two = store
        .append_entry(&first.id, finish_turn("turn", TurnOutcome::Completed))
        .await
        .unwrap();
    let other_record = store
        .append_entry(&second.id, start("other", "other-user", "hi"))
        .await
        .unwrap();
    assert_eq!(
        (
            record_one.record_seq,
            record_two.record_seq,
            other_record.record_seq
        ),
        (1, 2, 1)
    );
    assert_eq!(record_one.schema_version, JOURNAL_SCHEMA_VERSION);
    assert_eq!(
        store.load_journal(&first.id).await.unwrap(),
        [record_one, record_two.clone()]
    );
    assert_eq!(
        store.load_journal(&second.id).await.unwrap(),
        std::slice::from_ref(&other_record)
    );

    let mut sessions = store.list_sessions().await.unwrap();
    sessions.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
    assert_eq!(
        sessions,
        [
            Session {
                updated_at_ms: record_two.created_at_ms,
                ..first
            },
            Session {
                updated_at_ms: other_record.created_at_ms,
                ..second
            },
        ]
    );
}

async fn empty_batch_requires_a_session_and_preserves_its_metadata(store: &dyn SessionStore) {
    let original = session("session");
    assert!(matches!(
        store.append_entries(&original.id, vec![]).await,
        Err(CoreError::SessionNotFound(id)) if id == original.id
    ));
    assert!(matches!(
        store.append_entries(&original.id, vec![start("turn", "user", "hello")]).await,
        Err(CoreError::SessionNotFound(id)) if id == original.id
    ));
    store.create_session(original.clone()).await.unwrap();
    assert!(
        store
            .append_entries(&original.id, vec![])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.get_session(&original.id).await.unwrap(), original);
    assert!(store.load_journal(&original.id).await.unwrap().is_empty());

    let entries = vec![
        start("turn", "user", "hello"),
        finish_turn("turn", TurnOutcome::Completed),
    ];
    let appended = store
        .append_entries(&original.id, entries.clone())
        .await
        .unwrap();
    assert_eq!(
        appended
            .iter()
            .map(|record| &record.entry)
            .collect::<Vec<_>>(),
        entries.iter().collect::<Vec<_>>()
    );
    assert!(appended.iter().map(|record| record.record_seq).eq(1..=2));
    assert_eq!(store.load_journal(&original.id).await.unwrap(), appended);
    assert_eq!(
        store.get_session(&original.id).await.unwrap().updated_at_ms,
        appended[1].created_at_ms
    );
}

async fn concurrent_batches_allocate_contiguous_sequences_without_interleaving(
    store: Arc<dyn SessionStore>,
) {
    let session = session("session");
    store.create_session(session.clone()).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..12 {
        let store = store.clone();
        let session_id = session.id.clone();
        tasks.spawn(async move {
            store
                .append_entries(
                    &session_id,
                    vec![
                        start(&format!("turn-{index}"), &format!("user-{index}"), "hello"),
                        finish_turn(&format!("turn-{index}"), TurnOutcome::Completed),
                    ],
                )
                .await
                .unwrap()
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let journal = store.load_journal(&session.id).await.unwrap();
    assert!(journal.iter().map(|record| record.record_seq).eq(1..=24));
    for [start, finish] in journal.as_chunks::<2>().0 {
        assert!(matches!((&start.entry, &finish.entry),
            (JournalEntry::TurnStarted { turn_id, .. }, JournalEntry::TurnFinished { turn_id: finished, .. })
                if turn_id == finished));
    }
}

async fn round_trips_every_journal_entry(store: &dyn SessionStore) {
    let session = session("roundtrip");
    let request = approval("turn", "approval", "tool", "call");
    let entries = vec![
        start("turn", "user", "hello"),
        assistant(
            "turn",
            "assistant",
            "Checking the file",
            vec![OpaqueBlock {
                provider: session.provider.clone(),
                schema_version: 2,
                data: json!({"signature": "original"}),
            }],
        ),
        propose("turn", "tool", "call", "write"),
        prepared(&request),
        requested(&request),
        JournalEntry::ApprovalResolved {
            turn_id: "turn".into(),
            approval_id: request.approval_id,
            item_id: "tool".into(),
            decision: ApprovalDecision::AllowOnce,
        },
        JournalEntry::ToolExecutionStarted {
            turn_id: "turn".into(),
            item_id: "tool".into(),
        },
        finish_tool("turn", "tool", succeeded()),
        JournalEntry::UsageRecorded {
            turn_id: "turn".into(),
            usage: felo_core::felo_protocol::TokenUsage {
                input_tokens: 12,
                output_tokens: 4,
            },
        },
        JournalEntry::ErrorRecorded {
            turn_id: "turn".into(),
            item_id: Some("error".into()),
            error: ErrorInfo {
                code: "example".into(),
                message: "example error".into(),
                recoverable: true,
                params: Default::default(),
            },
        },
        finish_turn("turn", TurnOutcome::Failed),
    ];
    store.create_session(session.clone()).await.unwrap();
    let appended = store
        .append_entries(&session.id, entries.clone())
        .await
        .unwrap();
    assert_eq!(store.load_journal(&session.id).await.unwrap(), appended);
    assert_eq!(appended.len(), entries.len());
    for (index, (record, entry)) in appended.iter().zip(entries).enumerate() {
        assert_eq!(record.entry, entry);
        assert_eq!(record.record_seq, index as u64 + 1);
        assert_eq!(record.schema_version, JOURNAL_SCHEMA_VERSION);
        assert_eq!(record.created_at_ms, appended[0].created_at_ms);
    }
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
    let at = |count| project_snapshot(&session, &entries[..count]).unwrap();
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
                text: "I can help".into(),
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
    let awaiting = project_snapshot(&session, &entries[..6]).unwrap();
    for count in 7..=entries.len() {
        assert_eq!(
            project_snapshot(&session, &entries[..count]).unwrap(),
            awaiting
        );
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
        project_snapshot(&session("session"), &journal)
            .unwrap()
            .items[1],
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
fn approval_and_preparation_entries_round_trip_as_separate_facts() {
    let request = approval("turn", "approval", "tool", "call");
    for (entry, expected) in [
        (
            requested(&request),
            json!({
                "type": "approval_requested", "turn_id": "turn", "item_id": "tool", "approval_id": "approval"
            }),
        ),
        (
            prepared(&request),
            json!({
                "type": "tool_call_prepared", "turn_id": "turn", "item_id": "tool",
                "preview": {"summary": "write file", "detail": null, "cwd": null, "file_path": "file.txt"}
            }),
        ),
    ] {
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value, expected);
        assert_eq!(
            serde_json::from_value::<JournalEntry>(value).unwrap(),
            entry
        );
    }
}

#[test]
fn snapshot_rejects_missing_or_duplicate_tool_preparation() {
    let session = session("session");
    let request = approval("turn", "approval", "tool", "call");
    let proposal = propose("turn", "tool", "call", "write");
    let started = JournalEntry::ToolExecutionStarted {
        turn_id: request.turn_id.clone(),
        item_id: request.item_id.clone(),
    };
    let cases = [
        vec![prepared(&request)],
        vec![requested(&request)],
        vec![started.clone()],
        vec![proposal.clone(), requested(&request)],
        vec![proposal.clone(), started],
        vec![proposal.clone(), prepared(&request), prepared(&request)],
    ];
    for entries in cases {
        let journal = records([start("turn", "user", "hello")].into_iter().chain(entries));
        assert!(
            matches!(
                project_snapshot(&session, &journal),
                Err(CoreError::InvalidHistory(_))
            ),
            "{journal:?}"
        );
    }
}

#[test]
fn turn_finished_entry_round_trips_with_the_outcome() {
    let entry = finish_turn("turn", TurnOutcome::Cancelled);
    let value = serde_json::to_value(&entry).unwrap();
    assert_eq!(
        value,
        json!({"type": "turn_finished", "turn_id": "turn", "outcome": "cancelled"})
    );
    assert_eq!(
        serde_json::from_value::<JournalEntry>(value).unwrap(),
        entry
    );
}

#[test]
fn full_history_merges_tool_calls_and_filters_foreign_provider_blocks() {
    let own = OpaqueBlock {
        provider: "provider-a".into(),
        schema_version: 2,
        data: json!({"signature": "original"}),
    };
    let foreign = OpaqueBlock {
        provider: "provider-b".into(),
        schema_version: 1,
        data: json!({"signature": "foreign"}),
    };
    let tool_call = |id: &str, name: &str| ProposedToolCall {
        id: id.into(),
        name: name.into(),
        arguments: json!({"path": "file.txt"}),
    };
    let journal = records([
        start("first", "user-1", "hello"),
        assistant(
            "first",
            "assistant-1",
            "Checking ",
            vec![foreign, own.clone()],
        ),
        assistant("first", "assistant-2", "the file", vec![]),
        propose("first", "tool-1", "call", "read"),
        propose("first", "tool-2", "other-call", "search"),
        finish_tool("first", "tool-1", succeeded()),
        finish_tool("first", "tool-2", succeeded()),
        assistant("first", "assistant-3", "Done", vec![]),
        finish_turn("first", TurnOutcome::Completed),
        start("second", "user-2", "again"),
        propose("second", "tool-3", "call", "search"),
        finish_tool("second", "tool-3", succeeded()),
        assistant("second", "assistant-4", "Found it", vec![]),
    ]);
    let tools = [ToolSpec {
        name: "read".into(),
        description: "读取文件".into(),
        input_schema: json!({"type": "object"}),
    }];
    let session = session("session");
    let build = |records| {
        FullHistoryContextBuilder
            .build(ContextInput {
                session: &session,
                records,
                tools: &tools,
                system_prompt: Some("Be brief"),
            })
            .unwrap()
    };
    let request = build(&journal);
    let mut with_preparation = journal.clone();
    let first_request = approval("first", "approval", "tool-1", "call");
    with_preparation.insert(
        5,
        JournalRecord {
            entry: prepared(&first_request),
            ..journal[5].clone()
        },
    );
    for (index, record) in with_preparation.iter_mut().enumerate() {
        record.record_seq = index as u64 + 1;
    }
    assert_eq!(build(&with_preparation).messages, request.messages);
    assert_eq!(request.model, "test-model");
    assert_eq!(request.system_prompt.as_deref(), Some("Be brief"));
    assert_eq!(request.tools, tools);
    assert_eq!(
        request.messages,
        [
            ChatMessage::User {
                text: "hello".into()
            },
            ChatMessage::Assistant {
                text: "Checking the file".into(),
                tool_calls: vec![tool_call("call", "read"), tool_call("other-call", "search")],
                opaque_blocks: vec![own],
            },
            ChatMessage::ToolResult {
                tool_call_id: "call".into(),
                tool_name: "read".into(),
                outcome: succeeded()
            },
            ChatMessage::ToolResult {
                tool_call_id: "other-call".into(),
                tool_name: "search".into(),
                outcome: succeeded()
            },
            ChatMessage::Assistant {
                text: "Done".into(),
                tool_calls: vec![],
                opaque_blocks: vec![]
            },
            ChatMessage::User {
                text: "again".into()
            },
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![tool_call("call", "search")],
                opaque_blocks: vec![]
            },
            ChatMessage::ToolResult {
                tool_call_id: "call".into(),
                tool_name: "search".into(),
                outcome: succeeded()
            },
            ChatMessage::Assistant {
                text: "Found it".into(),
                tool_calls: vec![],
                opaque_blocks: vec![]
            },
        ]
    );
}

#[test]
fn full_history_rejects_unpaired_proposals_at_every_boundary() {
    let session = session("session");
    for boundary in [
        None,
        Some(start("next", "next-user", "again")),
        Some(finish_turn("turn", TurnOutcome::Failed)),
        Some(assistant("turn", "assistant", "next step", vec![])),
    ] {
        let journal = records(
            [
                start("turn", "user", "hello"),
                propose("turn", "tool", "call", "read"),
            ]
            .into_iter()
            .chain(boundary),
        );
        assert!(matches!(FullHistoryContextBuilder.build(ContextInput {
            session: &session, records: &journal, tools: &[], system_prompt: None
        }), Err(CoreError::InvalidHistory(message)) if message.contains("unpaired tool proposals")));
    }
}

#[test]
fn full_history_rejects_orphaned_and_duplicate_tool_records() {
    let session = session("session");
    let proposal = propose("turn", "tool", "call", "read");
    let result = finish_tool("turn", "tool", succeeded());
    for (entries, expected) in [
        (vec![result.clone()], "tool result without a proposal"),
        (
            vec![proposal.clone(), result.clone(), result.clone()],
            "duplicate tool result",
        ),
        (
            vec![proposal.clone(), proposal.clone()],
            "duplicate tool proposal",
        ),
        (
            vec![proposal.clone(), result, proposal],
            "duplicate tool proposal",
        ),
    ] {
        let journal = records([start("turn", "user", "hello")].into_iter().chain(entries));
        assert!(matches!(FullHistoryContextBuilder.build(ContextInput {
            session: &session, records: &journal, tools: &[], system_prompt: None
        }), Err(CoreError::InvalidHistory(message)) if message.contains(expected)));
    }
}
