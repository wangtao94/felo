use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ChatMessage, CoreError, EventRecvError, Harness, JournalEntry, JournalRecord, ModelEvent,
    ModelProvider, ModelRequest, ModelStream, PreparedToolCall, ProposedToolCall, ProviderError,
    Session, SessionStore, SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason, Tool,
    ToolAction, ToolContext, ToolError, ToolSpec,
};
use felo_protocol::{
    Command, CommittedInput, Event, FinishedTurn, InputSource, Item, SessionId, ToolCallOutcome,
    ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::{runtime::Handle, sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(5);

fn open_store(path: &Path) -> SqliteSessionStore {
    SqliteSessionStore::new(SqliteDb::open(path).unwrap())
}

fn session(id: &str, updated_at_ms: i64) -> Session {
    Session {
        id: id.into(),
        workspace_path: "/workspace".into(),
        provider: "test-provider".into(),
        model: "test-model".into(),
        created_at_ms: 1,
        updated_at_ms,
    }
}

fn turn_started() -> JournalEntry {
    JournalEntry::TurnStarted {
        turn_id: "turn".into(),
        inputs: vec![CommittedInput {
            input_id: None,
            item_id: "user".into(),
            source: InputSource::User,
            text: "hello".into(),
        }],
    }
}

fn turn_finished() -> JournalEntry {
    JournalEntry::TurnFinished {
        turn_id: "turn".into(),
        outcome: TurnOutcome::Completed,
    }
}

#[tokio::test]
async fn persists_sessions_and_journal_in_wal_across_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let mut first = session("recent", 1);
    let older_a = session("older-a", 1);
    let older_b = session("older-b", 1);
    let records = {
        let store = open_store(&path);
        for session in [&older_b, &first, &older_a] {
            store.create_session(session.clone()).await.unwrap();
        }
        store
            .append_entries(&first.id, vec![turn_started(), turn_finished()])
            .await
            .unwrap()
    };

    let store = open_store(&path);
    let conn = Connection::open(&path).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    first.updated_at_ms = records[0].created_at_ms;
    assert_eq!(store.load_journal(&first.id).await.unwrap(), records);
    assert_eq!(store.get_session(&first.id).await.unwrap(), first);
    assert_eq!(
        store.list_sessions().await.unwrap(),
        [first, older_a, older_b]
    );
}

#[tokio::test]
async fn legacy_single_input_json_loads_from_sqlite_and_projects() {
    let legacy = r#"{"type":"turn_started","turn_id":"turn","user_item_id":"user","text":"hello"}"#;
    let entry: JournalEntry = serde_json::from_str(legacy).unwrap();
    assert_eq!(entry, turn_started());
    assert_eq!(
        serde_json::to_value(entry).unwrap(),
        json!({
            "type": "turn_started", "turn_id": "turn",
            "inputs": [{"input_id": null, "item_id": "user", "source": {"type": "user"}, "text": "hello"}]
        })
    );

    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let store = Arc::new(open_store(&path));
    let session = session("legacy", 1);
    store.create_session(session.clone()).await.unwrap();
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO journal_records (session_id, record_seq, schema_version, created_at_ms, payload_json)
             VALUES (?1, 1, 1, 1, ?2)",
            (session.id.as_str(), legacy),
        ).unwrap();
    }
    store
        .append_entry(&session.id, turn_finished())
        .await
        .unwrap();
    assert_eq!(
        store.load_journal(&session.id).await.unwrap()[0].entry,
        turn_started()
    );

    let harness = Harness::builder(
        Arc::new(TestProvider {
            recovered_outcome: None,
        }),
        store,
    )
    .spawn(&Handle::current());
    let (snapshot, _) = harness.subscribe(&session.id).await.unwrap();
    assert_eq!(
        snapshot.items,
        [Item::UserMessage {
            id: "user".into(),
            text: "hello".into()
        }]
    );
    assert_eq!(
        snapshot.last_turn,
        Some(FinishedTurn {
            id: "turn".into(),
            outcome: TurnOutcome::Completed
        })
    );
    assert!(snapshot.active_turn.is_none());
    harness.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_batch_rolls_back_rows_and_preserves_sequence_and_metadata() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let store = open_store(&path);
    let original = session("atomic", 1);
    store.create_session(original.clone()).await.unwrap();
    let conn = Connection::open(&path).unwrap();
    // ABORT rejects the second statement; the transaction must roll back the first.
    conn.execute_batch(
        "CREATE TRIGGER fail_second_record BEFORE INSERT ON journal_records
         WHEN NEW.record_seq = 2
         BEGIN
             SELECT RAISE(ABORT, 'injected second insert failure');
         END;",
    )
    .unwrap();
    let entries = vec![turn_started(), turn_finished()];
    assert!(matches!(
        store.append_entries(&original.id, entries.clone()).await,
        Err(CoreError::Store(message)) if message.contains("injected second insert failure")
    ));
    assert!(store.load_journal(&original.id).await.unwrap().is_empty());
    assert_eq!(store.get_session(&original.id).await.unwrap(), original);

    conn.execute_batch("DROP TRIGGER fail_second_record")
        .unwrap();
    let appended = store.append_entries(&original.id, entries).await.unwrap();
    assert!(appended.iter().map(|record| record.record_seq).eq([1, 2]));
    assert_eq!(store.load_journal(&original.id).await.unwrap(), appended);
}

#[tokio::test]
async fn independent_connections_serialize_sequence_allocation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let first = open_store(&path);
    let second = open_store(&path);
    let session = session("concurrent", 1);
    first.create_session(session.clone()).await.unwrap();
    let append = |store: SqliteSessionStore, id: SessionId| async move {
        for _ in 0..8 {
            store
                .append_entries(&id, vec![turn_started(), turn_finished()])
                .await
                .unwrap();
        }
    };
    tokio::join!(
        append(first, session.id.clone()),
        append(second, session.id.clone())
    );
    let records = open_store(&path).load_journal(&session.id).await.unwrap();
    assert!(records.iter().map(|record| record.record_seq).eq(1..=32));
    assert!(
        records
            .as_chunks::<2>()
            .0
            .iter()
            .all(|pair| { pair[0].entry == turn_started() && pair[1].entry == turn_finished() })
    );
}

#[tokio::test]
async fn load_rejects_unsupported_schema_version() {
    assert_corruption(
        "UPDATE journal_records SET schema_version = 999 WHERE record_seq = 2",
        "unsupported schema version",
    )
    .await;
}

#[tokio::test]
async fn load_rejects_sequence_gaps() {
    assert_corruption(
        "UPDATE journal_records SET record_seq = 3 WHERE record_seq = 2",
        "expected record 2, found 3",
    )
    .await;
}

#[tokio::test]
async fn load_rejects_invalid_json() {
    assert_corruption(
        "UPDATE journal_records SET payload_json = '{' WHERE record_seq = 2",
        "invalid payload",
    )
    .await;
}

async fn assert_corruption(update: &str, expected_error: &str) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let store = open_store(&path);
    let original = session("corrupt", 1);
    store.create_session(original.clone()).await.unwrap();
    store
        .append_entries(&original.id, vec![turn_started(), turn_finished()])
        .await
        .unwrap();

    let conn = Connection::open(&path).unwrap();
    assert_eq!(conn.execute(update, []).unwrap(), 1);
    assert!(matches!(
        store.load_journal(&original.id).await,
        Err(CoreError::InvalidHistory(message)) if message.contains(expected_error)
    ));
}

#[derive(Clone, Copy)]
enum CrashPoint {
    BeforeToolResult,
    AfterApprovalRequest,
}

struct FaultInjectingStore {
    inner: Arc<SqliteSessionStore>,
    point: CrashPoint,
}

#[async_trait]
impl SessionStore for FaultInjectingStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        self.inner.create_session(session).await
    }

    async fn get_session(&self, id: &SessionId) -> Result<Session, CoreError> {
        self.inner.get_session(id).await
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.inner.list_sessions().await
    }

    async fn update_session_model(
        &self,
        id: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        self.inner.update_session_model(id, provider, model).await
    }

    async fn append_entries(
        &self,
        id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        let crash = || CoreError::Store("injected journal write failure".into());
        let has_tool_result = entries
            .iter()
            .any(|entry| matches!(entry, JournalEntry::ToolExecutionFinished { .. }));
        if matches!(self.point, CrashPoint::BeforeToolResult) && has_tool_result {
            return Err(crash());
        }
        let records = self.inner.append_entries(id, entries).await?;
        if matches!(self.point, CrashPoint::AfterApprovalRequest)
            && records
                .iter()
                .any(|record| matches!(record.entry, JournalEntry::ApprovalRequested { .. }))
        {
            return Err(crash());
        }
        Ok(records)
    }

    async fn load_journal(&self, id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.inner.load_journal(id).await
    }
}

struct TestProvider {
    recovered_outcome: Option<ToolCallOutcome>,
}

#[async_trait]
impl ModelProvider for TestProvider {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "test-provider"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let (tx, rx) = mpsc::channel(2);
        let stop_reason = if let Some(expected) = &self.recovered_outcome {
            let tool_results: Vec<_> = request
                .messages
                .iter()
                .filter_map(|message| match message {
                    ChatMessage::ToolResult { outcome, .. } => Some(outcome),
                    _ => None,
                })
                .collect();
            assert_eq!(tool_results, [expected]);
            tx.try_send(Ok(ModelEvent::TextDelta("continued".into())))
                .unwrap();
            StopReason::EndTurn
        } else {
            tx.try_send(Ok(ModelEvent::ToolCallComplete(ProposedToolCall {
                id: "call".into(),
                name: "test_tool".into(),
                arguments: json!({}),
            })))
            .unwrap();
            StopReason::ToolUse
        };
        tx.try_send(Ok(ModelEvent::Done { stop_reason })).unwrap();
        Ok(rx)
    }
}

struct CountingTool {
    calls: Arc<AtomicUsize>,
    requires_approval: bool,
}

#[async_trait]
impl Tool for CountingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test_tool".into(),
            description: "Count executions".into(),
            input_schema: json!({"type": "object"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        _args: Value,
        _cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let path = ctx.workspace_root.join("test.txt");
        let action = if self.requires_approval {
            ToolAction::Modify { path }
        } else {
            ToolAction::Read { path }
        };
        let calls = Arc::clone(&self.calls);
        Ok(PreparedToolCall::new(
            ToolPreview {
                summary: "Run the test tool".into(),
                detail: None,
                cwd: None,
                file_path: None,
            },
            action,
            move |_| async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutput {
                    content: "done".into(),
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}

fn harness(
    store: Arc<dyn SessionStore>,
    tool: CountingTool,
    recovered_outcome: Option<ToolCallOutcome>,
) -> Harness {
    let mut tools = StaticToolProvider::new();
    tools.register(Arc::new(tool));
    Harness::builder(Arc::new(TestProvider { recovered_outcome }), store)
        .tools(Arc::new(tools))
        .spawn(&Handle::current())
}

fn submit(id: &SessionId, text: &str) -> Command {
    Command::Submit {
        command_id: text.into(),
        session_id: id.clone(),
        mode: Default::default(),
        text: text.into(),
    }
}

#[tokio::test]
async fn mount_recovers_committed_execution_intent_without_replay() {
    timeout(DEADLINE, assert_recovery(CrashPoint::BeforeToolResult))
        .await
        .unwrap();
}

#[tokio::test]
async fn mount_cancels_proposal_with_unresolved_approval() {
    timeout(DEADLINE, assert_recovery(CrashPoint::AfterApprovalRequest))
        .await
        .unwrap();
}

async fn assert_recovery(point: CrashPoint) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("felo.sqlite");
    let requires_approval = matches!(point, CrashPoint::AfterApprovalRequest);
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let (id, original) = {
        let store = Arc::new(open_store(&path));
        let first = harness(
            Arc::new(FaultInjectingStore {
                inner: Arc::clone(&store),
                point,
            }),
            CountingTool {
                calls: Arc::clone(&initial_calls),
                requires_approval,
            },
            None,
        );
        let id = first
            .create_session(dir.path().to_str().unwrap(), "test-provider", "test-model")
            .await
            .unwrap()
            .id;
        let (_, mut events) = first.subscribe(&id).await.unwrap();
        first.send(submit(&id, "interrupted")).await.unwrap();
        loop {
            match events.recv().await {
                Ok(event) => assert!(!matches!(event.payload, Event::TurnFinished { .. })),
                Err(EventRecvError::Closed) => break,
                Err(error) => panic!("failed to observe turn fault: {error}"),
            }
        }
        first.shutdown().await.unwrap();
        let journal = store.load_journal(&id).await.unwrap();
        (id, journal)
    };

    assert_eq!(
        initial_calls.load(Ordering::SeqCst),
        usize::from(!requires_approval)
    );
    assert!(
        matches!(
            &original.last().unwrap().entry,
            JournalEntry::ToolExecutionStarted { .. } if !requires_approval
        ) || matches!(
            &original.last().unwrap().entry,
            JournalEntry::ApprovalRequested { .. } if requires_approval
        )
    );
    assert_eq!(
        original
            .iter()
            .any(|record| matches!(record.entry, JournalEntry::ToolExecutionStarted { .. })),
        !requires_approval
    );
    let (turn_id, item_id) = original
        .iter()
        .find_map(|record| match &record.entry {
            JournalEntry::ToolCallProposed {
                turn_id, item_id, ..
            } => Some((turn_id.clone(), item_id.clone())),
            _ => None,
        })
        .unwrap();

    let expected = match point {
        CrashPoint::BeforeToolResult => ToolCallOutcome::InterruptedUnknown,
        CrashPoint::AfterApprovalRequest => ToolCallOutcome::CancelledBeforeExecution,
    };
    let store = Arc::new(open_store(&path));
    assert_eq!(store.load_journal(&id).await.unwrap(), original);
    let recovery_calls = Arc::new(AtomicUsize::new(0));
    let restarted = harness(
        store.clone(),
        CountingTool {
            calls: Arc::clone(&recovery_calls),
            requires_approval: false,
        },
        Some(expected.clone()),
    );
    let (snapshot, mut events) = restarted.subscribe(&id).await.unwrap();
    assert!(snapshot.active_turn.is_none());
    assert!(snapshot.pending_approval.is_none());
    assert_eq!(
        snapshot.last_turn,
        Some(FinishedTurn {
            id: turn_id.clone(),
            outcome: TurnOutcome::Failed,
        })
    );
    assert!(snapshot.items.iter().any(|item| matches!(
        item,
        Item::ToolCall { id, status: ToolCallStatus::Finished { outcome }, .. }
            if id == &item_id && outcome == &expected
    )));
    let recovered = store.load_journal(&id).await.unwrap();
    assert_eq!(&recovered[..original.len()], original);
    assert_eq!(
        recovered[original.len()..]
            .iter()
            .map(|record| &record.entry)
            .collect::<Vec<_>>(),
        [
            &JournalEntry::ToolExecutionFinished {
                turn_id: turn_id.clone(),
                item_id,
                outcome: expected
            },
            &JournalEntry::TurnFinished {
                turn_id: turn_id.clone(),
                outcome: TurnOutcome::Failed
            },
        ]
    );
    assert_eq!(recovery_calls.load(Ordering::SeqCst), 0);

    restarted.send(submit(&id, "continue")).await.unwrap();
    let completed_turn = loop {
        let event = events.recv().await.unwrap();
        if let Event::TurnFinished { outcome } = event.payload {
            assert_eq!(outcome, TurnOutcome::Completed);
            break event.turn_id.unwrap();
        }
    };
    assert_ne!(completed_turn, turn_id);
    assert_eq!(recovery_calls.load(Ordering::SeqCst), 0);
    restarted.shutdown().await.unwrap();
}
