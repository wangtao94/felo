use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, ChatMessage, ContextBuilder, ContextInput, CoreError, EventReceiver,
    EventRecvError, FullHistoryContextBuilder, Harness, HarnessBuilder, InMemorySessionStore,
    InteractiveApprovalGate, JournalEntry, JournalRecord, ModelEvent, ModelProvider, ModelRequest,
    ModelStream, PendingApproval, PreparedToolCall, ProposedToolCall, ProviderError, Session,
    SessionStore, StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError,
    ToolSpec, YoloApprovalGate,
};
use felo_protocol::{
    ApprovalDecision, ApprovalRequest, AssistantBlock, AssistantDraft, Command, CommittedInput,
    ErrorInfo, Event, FinishedTurn, InputSource, Item, OpaqueBlock, SessionId, SessionSnapshot,
    TokenUsage, ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnId, TurnOutcome,
    TurnPhase,
};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(5);

type Script = Result<ModelStream, ProviderError>;

#[derive(Default)]
struct FakeProvider {
    scripts: Mutex<VecDeque<Script>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelProvider for FakeProvider {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "fake"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        self.scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request")
    }
}

fn script(events: Vec<Result<ModelEvent, ProviderError>>) -> Script {
    let (tx, rx) = mpsc::channel(events.len().max(1));
    for event in events {
        tx.try_send(event).unwrap();
    }
    Ok(rx)
}

fn response(events: impl IntoIterator<Item = ModelEvent>, stop_reason: StopReason) -> Script {
    script(
        events
            .into_iter()
            .chain([ModelEvent::Done { stop_reason }])
            .map(Ok)
            .collect(),
    )
}

#[derive(Default)]
struct AppendBarrier {
    entered: Notify,
    release: Notify,
    error: Option<&'static str>,
}

type AppendCheck =
    Box<dyn Fn(&[JournalEntry]) -> Result<Option<Arc<AppendBarrier>>, CoreError> + Send + Sync>;

#[derive(Default)]
struct RecordingStore {
    inner: InMemorySessionStore,
    batches: Mutex<Vec<Vec<JournalEntry>>>,
    check_append: Mutex<Option<AppendCheck>>,
}

#[async_trait]
impl SessionStore for RecordingStore {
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

    async fn load_journal(&self, id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.inner.load_journal(id).await
    }

    async fn append_entries(
        &self,
        id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        let barrier = match self.check_append.lock().unwrap().as_ref() {
            Some(check) => check(&entries)?,
            None => None,
        };
        if let Some(barrier) = barrier {
            barrier.entered.notify_one();
            timeout(DEADLINE, barrier.release.notified()).await.unwrap();
            if let Some(error) = barrier.error {
                return Err(CoreError::Store(error.into()));
            }
        }
        let records = self.inner.append_entries(id, entries.clone()).await?;
        self.batches.lock().unwrap().push(entries);
        Ok(records)
    }
}

struct FakeTool {
    name: &'static str,
    action: ToolAction,
    store: Arc<RecordingStore>,
}

#[async_trait]
impl Tool for FakeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Echo the tool call ID".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        _: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        assert_eq!(ctx.workspace_root, Path::new("/workspace"));
        let call_id = args
            .as_str()
            .ok_or_else(|| ToolError::InvalidArguments("expected call ID".into()))?
            .to_owned();
        let store = self.store.clone();
        Ok(PreparedToolCall::new(
            preview(self.name),
            self.action.clone(),
            move |_| async move {
                let records = store.load_journal(&"session".into()).await.unwrap();
                let JournalEntry::ToolExecutionStarted { turn_id, item_id } =
                    &records.last().unwrap().entry
                else {
                    panic!("expected committed execution intent");
                };
                assert!(matches!(&records[0].entry,
                    JournalEntry::TurnStarted { turn_id: started, .. } if turn_id == started
                ));
                assert!(records.iter().any(|record| matches!(&record.entry,
                    JournalEntry::ToolCallProposed { item_id: proposed, arguments, .. }
                        if item_id == proposed && arguments.as_str() == Some(call_id.as_str())
                )));
                if call_id == "exec-error" {
                    return Err(ToolError::ExecutionFailed("execution failed".into()));
                }
                Ok(output(&call_id))
            },
        ))
    }
}

fn preview(name: &str) -> ToolPreview {
    ToolPreview {
        summary: name.into(),
        detail: None,
        cwd: None,
        file_path: None,
    }
}

fn output(content: &str) -> ToolOutput {
    ToolOutput {
        content: content.into(),
        truncated: false,
        original_bytes: None,
    }
}

fn call(id: &str, name: &str) -> ProposedToolCall {
    ProposedToolCall {
        id: id.into(),
        name: name.into(),
        arguments: json!(id),
    }
}

struct Fixture {
    provider: Arc<FakeProvider>,
    store: Arc<RecordingStore>,
    session: Session,
}

impl Fixture {
    async fn new(scripts: impl IntoIterator<Item = Script>) -> Self {
        let provider = Arc::new(FakeProvider {
            scripts: Mutex::new(scripts.into_iter().collect()),
            ..FakeProvider::default()
        });
        let store = Arc::new(RecordingStore::default());
        let session = Session {
            id: "session".into(),
            workspace_path: "/workspace".into(),
            provider: "fake".into(),
            model: "fake-model".into(),
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        store.create_session(session.clone()).await.unwrap();
        Self {
            provider,
            store,
            session,
        }
    }

    fn builder(&self, tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> HarnessBuilder {
        Harness::builder(self.provider.clone(), self.store.clone())
            .tools(Arc::new(StaticToolProvider::from_tools(tools)))
            .approval_gate(Arc::new(YoloApprovalGate))
    }

    async fn start(&self, builder: HarnessBuilder) -> ObservedTurn {
        let handle = builder.spawn(&Handle::current());
        self.submit(handle).await
    }

    async fn submit(&self, handle: Harness) -> ObservedTurn {
        let (initial, mut rx) = handle.subscribe(&self.session.id).await.unwrap();
        handle
            .send(Command::Submit {
                command_id: "submit".into(),
                session_id: self.session.id.clone(),
                mode: Default::default(),
                text: "hello".into(),
            })
            .await
            .unwrap();
        if initial.queue_paused {
            let resumed = timeout(DEADLINE, rx.recv()).await.unwrap().unwrap();
            assert_eq!(resumed.turn_id, None);
            assert_eq!(resumed.payload, Event::QueuePausedChanged { paused: false });
        }
        let started = timeout(DEADLINE, rx.recv()).await.unwrap().unwrap();
        assert!(matches!(started.payload, Event::TurnStarted { .. }));
        assert_eq!(started.session_id, self.session.id);
        ObservedTurn {
            handle,
            session_id: self.session.id.clone(),
            id: started.turn_id.unwrap(),
            rx,
            events: vec![started.payload],
        }
    }

    async fn run(
        &self,
        builder: HarnessBuilder,
    ) -> (SessionSnapshot, Vec<Event>, Vec<JournalEntry>) {
        let turn = self.start(builder).await;
        self.finish(turn).await
    }

    async fn finish(&self, turn: ObservedTurn) -> (SessionSnapshot, Vec<Event>, Vec<JournalEntry>) {
        let (snapshot, events) = turn.complete().await;
        assert_eq!(
            snapshot.queue_paused,
            events.contains(&Event::QueuePausedChanged { paused: true })
        );
        let journal = self.assert_closed(&snapshot).await;
        (snapshot, events, journal)
    }

    async fn records(&self) -> Vec<JournalRecord> {
        self.store.load_journal(&self.session.id).await.unwrap()
    }

    async fn assert_closed(&self, snapshot: &SessionSnapshot) -> Vec<JournalEntry> {
        assert_eq!(snapshot.active_turn, None);
        assert_eq!(snapshot.pending_approval, None);
        assert_eq!(snapshot.assistant_draft, None);

        let replay = self.builder([]).spawn(&Handle::current());
        let (mut rebuilt, _) = replay.subscribe(&self.session.id).await.unwrap();
        replay.shutdown().await.unwrap();
        rebuilt.stream_epoch = snapshot.stream_epoch;
        rebuilt.last_event_seq = snapshot.last_event_seq;
        assert_eq!(
            rebuilt,
            SessionSnapshot {
                queue_paused: false,
                ..snapshot.clone()
            }
        );

        let records = self.records().await;
        for item in &snapshot.items {
            if let Item::ToolCall { id, preview, .. } = item {
                assert_eq!(
                    records
                        .iter()
                        .filter(|record| matches!(&record.entry,
                            JournalEntry::ToolCallPrepared { item_id, .. } if item_id == id
                        ))
                        .count(),
                    usize::from(preview.is_some()),
                    "{id}"
                );
            }
        }
        FullHistoryContextBuilder
            .build(ContextInput {
                session: &self.session,
                records: &records,
                tools: &[],
                system_prompt: None,
                project_instructions: &[],
            })
            .unwrap();
        records.into_iter().map(|record| record.entry).collect()
    }

    fn tool(&self, name: &'static str, action: ToolAction) -> Arc<dyn Tool> {
        Arc::new(FakeTool {
            name,
            action,
            store: self.store.clone(),
        })
    }

    fn read_tool(&self, name: &'static str) -> Arc<dyn Tool> {
        self.tool(
            name,
            ToolAction::Read {
                path: "/workspace/file".into(),
            },
        )
    }

    fn modify_tool(&self, name: &'static str) -> Arc<dyn Tool> {
        self.tool(
            name,
            ToolAction::Modify {
                path: "/workspace/file".into(),
            },
        )
    }

    fn assert_batches(&self, expected: &[&[JournalEntry]]) {
        let batches = self.store.batches.lock().unwrap();
        assert_eq!(
            batches.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            expected
        );
    }
}
struct ObservedTurn {
    handle: Harness,
    session_id: SessionId,
    id: TurnId,
    rx: EventReceiver,
    events: Vec<Event>,
}

impl ObservedTurn {
    async fn until(&mut self, matches: impl Fn(&Event) -> bool) -> Event {
        loop {
            let envelope = timeout(DEADLINE, self.rx.recv()).await.unwrap().unwrap();
            match envelope.payload {
                Event::QueuePausedChanged { paused: true } => assert_eq!(envelope.turn_id, None),
                _ => assert_eq!(envelope.turn_id.as_ref(), Some(&self.id)),
            }
            self.events.push(envelope.payload.clone());
            if matches(&envelope.payload) {
                return envelope.payload;
            }
            assert!(
                !matches!(envelope.payload, Event::TurnFinished { .. }),
                "{:?}",
                self.events
            );
        }
    }

    async fn approval(&mut self) -> ApprovalRequest {
        let Event::ApprovalRequested { request } = self
            .until(|event| matches!(event, Event::ApprovalRequested { .. }))
            .await
        else {
            unreachable!()
        };
        assert_eq!(
            self.snapshot().await.pending_approval.as_ref(),
            Some(&request)
        );
        request
    }

    async fn snapshot(&self) -> SessionSnapshot {
        self.handle.subscribe(&self.session_id).await.unwrap().0
    }

    async fn cancel(&self) {
        self.handle
            .send(Command::Cancel {
                command_id: "cancel".into(),
                session_id: self.session_id.clone(),
                turn_id: self.id.clone(),
            })
            .await
            .unwrap();
    }

    async fn resolve(&self, request: &ApprovalRequest, decision: ApprovalDecision) {
        self.handle
            .send(Command::ResolveApproval {
                command_id: "resolve".into(),
                approval_id: request.approval_id.clone(),
                decision,
            })
            .await
            .unwrap();
    }

    async fn complete(mut self) -> (SessionSnapshot, Vec<Event>) {
        let Event::TurnFinished { outcome } = self
            .until(|event| matches!(event, Event::TurnFinished { .. }))
            .await
        else {
            unreachable!()
        };
        let snapshot = self.snapshot().await;
        assert_eq!(
            snapshot.last_turn,
            Some(FinishedTurn {
                id: self.id,
                outcome
            })
        );
        (snapshot, self.events)
    }

    async fn until_closed(mut self) -> Vec<Event> {
        loop {
            match timeout(DEADLINE, self.rx.recv()).await.unwrap() {
                Ok(envelope) => self.events.push(envelope.payload),
                Err(EventRecvError::Closed) => return self.events,
                Err(error) => panic!("{error}"),
            }
        }
    }
}

fn phase(phase: TurnPhase) -> Event {
    Event::TurnPhaseChanged { phase }
}

fn delta(id: &str, text: &str) -> Event {
    Event::TextDelta {
        item_id: id.into(),
        delta: text.into(),
    }
}

fn text_blocks(text: &str) -> Vec<AssistantBlock> {
    (!text.is_empty())
        .then(|| AssistantBlock::Text { text: text.into() })
        .into_iter()
        .collect()
}

fn committed(item: &str, text: &str, opaque_blocks: Vec<OpaqueBlock>) -> Event {
    Event::AssistantMessageCommitted {
        item_id: item.into(),
        blocks: text_blocks(text),
        opaque_blocks,
    }
}

#[tokio::test]
async fn text_turn_streams_deltas_and_commits_only_the_complete_message() {
    let usage = TokenUsage {
        input_tokens: 1,
        output_tokens: 2,
        cache_read_tokens: None,
        cache_write_tokens: None,
    };
    let (tx, rx) = mpsc::channel(1);
    let fixture = Fixture::new([Ok(rx)]).await;
    let mut turn = fixture.start(fixture.builder([])).await;
    let turn_id = turn.id.clone();
    let item = |index| format!("{turn_id}:item-{index}");

    tx.send(Ok(ModelEvent::TextDelta(String::new())))
        .await
        .unwrap();
    for (delta, text) in [("one", "one"), (" two", "one two")] {
        tx.send(Ok(ModelEvent::TextDelta(delta.into())))
            .await
            .unwrap();
        turn.until(
            |event| matches!(event, Event::TextDelta { delta: actual, .. } if actual == delta),
        )
        .await;
        let snapshot = turn.snapshot().await;
        assert_eq!(
            snapshot.assistant_draft,
            Some(AssistantDraft {
                item_id: item(2).into(),
                blocks: text_blocks(text)
            })
        );
        assert_eq!(snapshot.items.len(), 1);
    }
    tx.send(Ok(ModelEvent::Usage(usage.clone()))).await.unwrap();
    tx.send(Ok(ModelEvent::Done {
        stop_reason: StopReason::EndTurn,
    }))
    .await
    .unwrap();

    let (snapshot, events, journal) = fixture.finish(turn).await;
    let outcome = snapshot.last_turn.unwrap().outcome;
    assert_eq!(outcome, TurnOutcome::Completed);
    fixture.assert_batches(&[&journal[..1], &journal[1..2], &journal[2..]]);
    assert_eq!(
        events,
        [
            Event::TurnStarted {
                inputs: vec![CommittedInput {
                    input_id: None,
                    item_id: item(1).into(),
                    source: InputSource::User,
                    text: "hello".into(),
                }],
            },
            phase(TurnPhase::Streaming),
            delta(&item(2), "one"),
            delta(&item(2), " two"),
            Event::UsageUpdated {
                usage: usage.clone()
            },
            committed(&item(2), "one two", vec![]),
            Event::TurnFinished { outcome },
        ]
    );
    assert_eq!(
        journal,
        [
            JournalEntry::TurnStarted {
                turn_id: turn_id.clone(),
                inputs: vec![CommittedInput {
                    input_id: None,
                    item_id: item(1).into(),
                    source: InputSource::User,
                    text: "hello".into(),
                }],
            },
            JournalEntry::UsageRecorded {
                turn_id: turn_id.clone(),
                usage
            },
            JournalEntry::AssistantMessageCommitted {
                turn_id: turn_id.clone(),
                item_id: item(2).into(),
                blocks: text_blocks("one two"),
                opaque_blocks: vec![],
            },
            JournalEntry::TurnFinished {
                turn_id: turn_id.clone(),
                outcome
            },
        ]
    );
}

#[tokio::test]
async fn tool_batch_is_proposed_up_front_and_replayed_with_paired_results() {
    let read = call("read-1", "z-read");
    let write = call("write-1", "a-write");
    let denied = call("denied", "a-write");
    let opaque = OpaqueBlock {
        provider: "fake".into(),
        schema_version: 1,
        data: json!({"continuation": 42}),
    };
    let fixture = Fixture::new([
        response(
            [
                ModelEvent::TextDelta("checking".into()),
                ModelEvent::OpaqueBlock(opaque.clone()),
                ModelEvent::ToolCallComplete(read.clone()),
                ModelEvent::ToolCallComplete(write.clone()),
            ],
            StopReason::ToolUse,
        ),
        response(
            [
                ModelEvent::OpaqueBlock(opaque.clone()),
                ModelEvent::ToolCallComplete(denied.clone()),
            ],
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::TextDelta("all done".into())],
            StopReason::EndTurn,
        ),
    ])
    .await;
    let read_tool = fixture.read_tool("z-read");
    let write_tool = fixture.modify_tool("a-write");
    let expected_specs = [write_tool.spec(), read_tool.spec()];
    let gate = Arc::new(InteractiveApprovalGate::new());
    let mut turn = fixture
        .start(
            fixture
                .builder([read_tool, write_tool])
                .approval_gate(gate.clone())
                .system_prompt("test prompt"),
        )
        .await;
    let allowed = turn.approval().await;
    assert_eq!(allowed.tool_call_id, write.id);
    assert!(matches!(&fixture.records().await.last().unwrap().entry,
        JournalEntry::ApprovalRequested { approval_id, .. } if approval_id == &allowed.approval_id));
    turn.resolve(&allowed, ApprovalDecision::AllowOnce).await;
    let denied_request = turn.approval().await;
    assert_eq!(denied_request.tool_call_id, denied.id);
    turn.resolve(&denied_request, ApprovalDecision::Deny { reason: None })
        .await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_unregistered(&gate, &allowed);
    assert_unregistered(&gate, &denied_request);
    let finished = snapshot.last_turn.as_ref().unwrap();
    let turn_id = &finished.id;
    let item = |index| format!("{turn_id}:item-{index}");
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Completed);
    fixture.assert_batches(&[
        &journal[..1],
        &journal[1..4],
        &journal[4..6],
        &journal[6..7],
        &journal[7..9],
        &journal[9..11],
        &journal[11..12],
        &journal[12..14],
        &journal[14..16],
        &journal[16..18],
        &journal[18..],
    ]);
    let JournalEntry::ApprovalRequested { approval_id, .. } = &journal[8] else {
        panic!("expected approval request");
    };
    let sequence = approval_id
        .as_str()
        .strip_prefix(&format!("{}:{turn_id}:approval-", fixture.session.id))
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(sequence > 0);
    let approval = ApprovalRequest {
        approval_id: approval_id.clone(),
        turn_id: turn_id.clone(),
        item_id: item(4).into(),
        tool_call_id: write.id.clone(),
        tool_name: write.name.clone(),
        preview: preview(&write.name),
    };
    let JournalEntry::ApprovalRequested { approval_id, .. } = &journal[15] else {
        panic!("expected second approval request");
    };
    let denied_approval = ApprovalRequest {
        approval_id: approval_id.clone(),
        item_id: item(6).into(),
        tool_call_id: denied.id.clone(),
        ..approval.clone()
    };
    let denied_result = ToolCallOutcome::Denied { reason: None };
    let read_result = ToolCallOutcome::Succeeded {
        output: output("read-1"),
    };
    let write_result = ToolCallOutcome::Succeeded {
        output: output("write-1"),
    };
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::AssistantMessageCommitted { .. },
        JournalEntry::ToolCallProposed { item_id: read_item, tool_call_id: read_proposed, .. },
        JournalEntry::ToolCallProposed { item_id: write_item, tool_call_id: write_proposed, .. },
        JournalEntry::ToolCallPrepared { item_id: read_prepared, preview: read_preview, .. },
        JournalEntry::ToolExecutionStarted { item_id: read_start, .. },
        JournalEntry::ToolExecutionFinished { item_id: read_finish, outcome: first_result, .. },
        JournalEntry::ToolCallPrepared { item_id: write_prepared, preview: write_preview, .. },
        JournalEntry::ApprovalRequested { item_id: requested, approval_id: requested_id, .. },
        JournalEntry::ApprovalResolved { approval_id, item_id: resolved, decision: ApprovalDecision::AllowOnce, .. },
        JournalEntry::ToolExecutionStarted { item_id: write_start, .. },
        JournalEntry::ToolExecutionFinished { item_id: write_finish, outcome: second_result, .. },
        JournalEntry::AssistantMessageCommitted { item_id: opaque_item, blocks: opaque_visible, opaque_blocks, .. },
        JournalEntry::ToolCallProposed { item_id: denied_item, tool_call_id: denied_id, .. },
        JournalEntry::ToolCallPrepared { item_id: denied_prepared, preview: denied_preview, .. },
        JournalEntry::ApprovalRequested { item_id: denied_requested, approval_id: denied_request_id, .. },
        JournalEntry::ApprovalResolved { item_id: denied_resolved, approval_id: denied_resolution_id, decision: ApprovalDecision::Deny { reason: None }, .. },
        JournalEntry::ToolExecutionFinished { item_id: denied_finished, outcome: third_result, .. },
        JournalEntry::AssistantMessageCommitted { item_id, blocks, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Completed, .. }
    ] if read_item.as_str() == item(3) && write_item.as_str() == item(4)
        && read_proposed == &read.id && read_start == read_item && read_finish == read_item
        && write_proposed == &write.id && write_start == write_item && write_finish == write_item
        && read_prepared == read_item && read_preview == &preview(&read.name)
        && write_prepared == write_item && write_preview == &approval.preview
        && requested == write_item && requested_id == &approval.approval_id
        && approval_id == &approval.approval_id && resolved == write_item
        && first_result == &read_result && second_result == &write_result
        && opaque_item.as_str() == item(5) && opaque_visible.is_empty()
        && opaque_blocks == std::slice::from_ref(&opaque)
        && denied_item == &denied_approval.item_id && denied_id == &denied.id
        && denied_prepared == denied_item && denied_preview == &denied_approval.preview
        && denied_requested == denied_item && denied_request_id == &denied_approval.approval_id
        && denied_resolved == denied_item && denied_resolution_id == denied_request_id
        && denied_finished == denied_item && third_result == &denied_result
        && item_id.as_str() == item(7) && blocks == &text_blocks("all done")));
    let update = |item_id: &str, call: &ProposedToolCall, preview, status| Event::ToolCallUpdated {
        item_id: item_id.into(),
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        preview,
        status,
    };
    let read_item = &item(3);
    let write_item = &item(4);
    assert_eq!(
        events,
        [
            Event::TurnStarted {
                inputs: vec![CommittedInput {
                    input_id: None,
                    item_id: item(1).into(),
                    source: InputSource::User,
                    text: "hello".into(),
                }],
            },
            phase(TurnPhase::Streaming),
            delta(&item(2), "checking"),
            committed(&item(2), "checking", vec![opaque.clone()]),
            update(read_item, &read, None, ToolCallStatus::Pending),
            update(write_item, &write, None, ToolCallStatus::Pending),
            phase(TurnPhase::RunningTool),
            update(
                read_item,
                &read,
                Some(preview(&read.name)),
                ToolCallStatus::Running
            ),
            update(
                read_item,
                &read,
                Some(preview(&read.name)),
                ToolCallStatus::Finished {
                    outcome: read_result.clone()
                }
            ),
            phase(TurnPhase::AwaitingApproval),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::AwaitingApproval
            ),
            Event::ApprovalRequested { request: approval },
            phase(TurnPhase::RunningTool),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::Running
            ),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::Finished {
                    outcome: write_result.clone()
                }
            ),
            phase(TurnPhase::Preparing),
            phase(TurnPhase::Streaming),
            committed(&item(5), "", vec![opaque.clone()]),
            update(&item(6), &denied, None, ToolCallStatus::Pending),
            phase(TurnPhase::AwaitingApproval),
            update(
                &item(6),
                &denied,
                Some(preview(&denied.name)),
                ToolCallStatus::AwaitingApproval
            ),
            Event::ApprovalRequested {
                request: denied_approval
            },
            update(
                &item(6),
                &denied,
                Some(preview(&denied.name)),
                ToolCallStatus::Finished {
                    outcome: denied_result.clone()
                }
            ),
            phase(TurnPhase::Preparing),
            phase(TurnPhase::Streaming),
            delta(&item(7), "all done"),
            committed(&item(7), "all done", vec![]),
            Event::TurnFinished { outcome },
        ]
    );
    let requests = fixture.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for request in requests.iter() {
        assert_eq!(request.model, "fake-model");
        assert_eq!(request.system_prompt.as_deref(), Some("test prompt"));
        assert_eq!(request.tools, expected_specs);
    }
    assert_eq!(
        requests[1].messages,
        [
            ChatMessage::User {
                text: "hello".into()
            },
            ChatMessage::Assistant {
                text: "checking".into(),
                tool_calls: vec![read.clone(), write.clone()],
                opaque_blocks: vec![opaque.clone()]
            },
            ChatMessage::ToolResult {
                tool_call_id: read.id,
                tool_name: read.name,
                outcome: read_result
            },
            ChatMessage::ToolResult {
                tool_call_id: write.id,
                tool_name: write.name,
                outcome: write_result
            },
        ]
    );
    assert_eq!(requests[2].messages[..4], requests[1].messages);
    assert_eq!(
        requests[2].messages[4..],
        [
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![denied.clone()],
                opaque_blocks: vec![opaque],
            },
            ChatMessage::ToolResult {
                tool_call_id: denied.id,
                tool_name: denied.name,
                outcome: denied_result,
            },
        ]
    );
}

#[tokio::test]
async fn model_receives_tool_errors_and_can_complete_the_turn() {
    let mut invalid = call("bad-args", "echo");
    invalid.arguments = json!(42);
    let calls = [
        call("missing", "missing-tool"),
        invalid,
        call("exec-error", "echo"),
    ];
    let fixture = Fixture::new([
        response(
            calls.iter().cloned().map(ModelEvent::ToolCallComplete),
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::TextDelta("recovered".into())],
            StopReason::EndTurn,
        ),
    ])
    .await;
    let (snapshot, events, journal) = fixture
        .run(fixture.builder([fixture.read_tool("echo")]))
        .await;
    let finished = snapshot.last_turn.as_ref().unwrap();
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Completed);
    let requests = fixture.provider.requests.lock().unwrap();
    let [
        ChatMessage::User { .. },
        ChatMessage::Assistant { tool_calls, .. },
        results @ ..,
    ] = requests[1].messages.as_slice()
    else {
        panic!("expected assistant calls and their results");
    };
    assert_eq!(tool_calls, &calls);
    assert_eq!(results.len(), calls.len());
    let proposed: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolCallProposed {
                item_id,
                tool_call_id,
                ..
            } => Some((item_id, tool_call_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        proposed.iter().map(|&(_, id)| id).collect::<Vec<_>>(),
        calls.iter().map(|call| &call.id).collect::<Vec<_>>()
    );
    let finished: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolExecutionFinished {
                item_id, outcome, ..
            } => Some((item_id, outcome)),
            _ => None,
        })
        .collect();
    let started: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolExecutionStarted { item_id, .. } => Some(item_id),
            _ => None,
        })
        .collect();
    assert_eq!(started, [proposed[2].0]);
    assert_eq!(finished.len(), calls.len());
    for (index, ((call, code), message)) in calls
        .iter()
        .zip(["unknown_tool", "invalid_arguments", "execution_failed"])
        .zip([
            "unknown tool: missing-tool",
            "expected call ID",
            "execution failed",
        ])
        .enumerate()
    {
        let outcome = ToolCallOutcome::Failed {
            code: code.into(),
            message: message.into(),
        };
        assert_eq!(finished[index], (proposed[index].0, &outcome));
        assert_eq!(
            results[index],
            ChatMessage::ToolResult {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                outcome: outcome.clone(),
            }
        );
        assert!(events.iter().any(|event| matches!(event,
            Event::ToolCallUpdated { tool_call_id, preview, status: ToolCallStatus::Finished { outcome: actual }, .. }
                if tool_call_id == &call.id && actual == &outcome && preview.is_some() == (index == 2)
        )));
    }
}

async fn assert_model_failure(script: Script, error: ErrorInfo, partial: bool) {
    let fixture = Fixture::new([script]).await;
    let (snapshot, events, journal) = fixture
        .run(fixture.builder([fixture.read_tool("echo")]))
        .await;
    let finished = snapshot.last_turn.as_ref().unwrap();
    let turn_id = &finished.id;
    let item = |index| format!("{turn_id}:item-{index}");
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Failed);
    let item_id = Some(item(if partial { 3 } else { 2 }).into());
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ErrorRecorded { turn_id, item_id: actual_item, error: actual_error },
        JournalEntry::TurnFinished { turn_id: finished_id, outcome: TurnOutcome::Failed },
    ] if turn_id == &finished.id && turn_id == finished_id && actual_item == &item_id && actual_error == &error));
    fixture.assert_batches(&[&journal[..1], &journal[1..]]);
    let mut expected = vec![Event::TurnStarted {
        inputs: vec![CommittedInput {
            input_id: None,
            item_id: item(1).into(),
            source: InputSource::User,
            text: "hello".into(),
        }],
    }];
    if partial {
        expected.extend([phase(TurnPhase::Streaming), delta(&item(2), "partial")]);
    }
    expected.extend([
        Event::ErrorRaised { item_id, error },
        Event::TurnFinished { outcome },
    ]);
    assert_eq!(events, expected);
}

fn partial_response() -> Vec<Result<ModelEvent, ProviderError>> {
    vec![
        Ok(ModelEvent::TextDelta("partial".into())),
        Ok(ModelEvent::ToolCallComplete(call("discarded", "echo"))),
    ]
}

#[tokio::test]
async fn stream_creation_auth_failure_finishes_the_turn() {
    assert_model_failure(
        Err(ProviderError::Auth("bad token".into())),
        ProviderError::Auth("bad token".into()).to_error_info(),
        false,
    )
    .await;
}

#[tokio::test]
async fn stream_error_discards_partial_assistant_content() {
    let mut events = partial_response();
    events.push(Err(ProviderError::StreamBroken("connection lost".into())));
    assert_model_failure(
        script(events),
        ProviderError::StreamBroken("connection lost".into()).to_error_info(),
        true,
    )
    .await;
}

#[tokio::test]
async fn premature_eof_discards_partial_assistant_content() {
    assert_model_failure(
        script(partial_response()),
        ProviderError::StreamBroken("model stream closed before done".into()).to_error_info(),
        true,
    )
    .await;
}

#[tokio::test]
async fn invalid_stop_reasons_discard_the_entire_model_step() {
    for (reason, has_call, error) in [
        (
            StopReason::MaxTokens,
            true,
            ErrorInfo {
                code: "max_tokens".into(),
                message: "model output truncated due to max_tokens".into(),
                recoverable: true,
                params: Default::default(),
            },
        ),
        (
            StopReason::Other("unknown".into()),
            true,
            ProviderError::Protocol("model stopped with unexpected reason: unknown".into())
                .to_error_info(),
        ),
        (
            StopReason::ToolUse,
            false,
            ProviderError::Protocol("model stopped with tool_use without tool calls".into())
                .to_error_info(),
        ),
        (
            StopReason::EndTurn,
            true,
            ProviderError::Protocol(
                "model stopped with end_turn while returning tool calls".into(),
            )
            .to_error_info(),
        ),
    ] {
        let script = response(
            [ModelEvent::TextDelta("partial".into())]
                .into_iter()
                .chain(has_call.then(|| ModelEvent::ToolCallComplete(call("discarded", "echo")))),
            reason,
        );
        assert_model_failure(script, error, true).await;
    }
}

#[tokio::test]
async fn invalid_tool_call_ids_discard_the_entire_batch() {
    for (id, message) in [
        ("first", "model returned a duplicate tool call ID: first"),
        (" \t\n", "model returned a blank tool call ID"),
        ("", "model returned a blank tool call ID"),
    ] {
        assert_model_failure(
            response(
                [
                    ModelEvent::TextDelta("partial".into()),
                    ModelEvent::ToolCallComplete(call("first", "echo")),
                    ModelEvent::ToolCallComplete(call(id, "echo")),
                ],
                StopReason::ToolUse,
            ),
            ProviderError::Protocol(message.into()).to_error_info(),
            true,
        )
        .await;
    }
}

struct DenyGate(&'static str);

impl ApprovalGate for DenyGate {
    fn request(&self, request: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        let decision = if request.tool_call_id.as_str() == self.0 {
            ApprovalDecision::Deny { reason: None }
        } else {
            ApprovalDecision::AllowOnce
        };
        Ok(PendingApproval::immediate(decision))
    }
}

#[tokio::test]
async fn approval_denial_commits_the_decision_and_result_together() {
    let fixture = Fixture::new([
        response(
            [ModelEvent::ToolCallComplete(call("gated", "echo"))],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let runner = fixture
        .builder([fixture.modify_tool("echo")])
        .approval_gate(Arc::new(DenyGate("gated")));
    let (snapshot, events, journal) = fixture.run(runner).await;
    let finished = snapshot.last_turn.as_ref().unwrap();
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Completed);
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ToolCallProposed { item_id, .. },
        JournalEntry::ToolCallPrepared { item_id: prepared, preview: prepared_preview, .. },
        JournalEntry::ApprovalRequested { item_id: requested, approval_id: requested_id, .. },
        JournalEntry::ApprovalResolved { item_id: resolved, approval_id, decision: ApprovalDecision::Deny { reason: None }, .. },
        JournalEntry::ToolExecutionFinished { item_id: finished, outcome: ToolCallOutcome::Denied { reason: None }, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Completed, .. },
    ] if prepared == item_id && prepared_preview == &preview("echo") && requested == item_id && resolved == item_id && finished == item_id && approval_id == requested_id));
    fixture.assert_batches(&[
        &journal[..1],
        &journal[1..2],
        &journal[2..4],
        &journal[4..6],
        &journal[6..],
    ]);
    assert!(events.iter().any(|event| matches!(
        event,
        Event::ToolCallUpdated {
            status: ToolCallStatus::Finished {
                outcome: ToolCallOutcome::Denied { reason: None }
            },
            ..
        }
    )));
    assert!(
        matches!(fixture.provider.requests.lock().unwrap()[1].messages.last(),
        Some(ChatMessage::ToolResult { tool_call_id, outcome: ToolCallOutcome::Denied { reason: None }, .. })
            if tool_call_id.as_str() == "gated")
    );
}

struct UnexpectedApprovalGate;

impl ApprovalGate for UnexpectedApprovalGate {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        panic!("unexpected approval request");
    }
}

#[tokio::test]
async fn reused_provider_call_id_keeps_each_steps_card_and_context_result() {
    let read = call("shared", "read");
    let mut write = call("shared", "write");
    write.arguments = json!("exec-error");
    let fixture = Fixture::new([
        response(
            [ModelEvent::ToolCallComplete(read.clone())],
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::ToolCallComplete(write.clone())],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let (snapshot, _, _) = fixture
        .run(fixture.builder([fixture.modify_tool("read"), fixture.modify_tool("write")]))
        .await;
    let finished = snapshot.last_turn.as_ref().unwrap();
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Completed);
    let read_outcome = ToolCallOutcome::Succeeded {
        output: output("shared"),
    };
    let write_outcome = ToolCallOutcome::Failed {
        code: "execution_failed".into(),
        message: "execution failed".into(),
    };
    let turn_id = &finished.id;
    assert_eq!(snapshot.items.len(), 3);
    let requests = fixture.provider.requests.lock().unwrap();
    let messages = &requests[2].messages;
    assert_eq!(messages.len(), 5);
    for (index, (call, outcome)) in [(read, read_outcome), (write, write_outcome)]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            snapshot.items[index + 1],
            Item::ToolCall {
                id: format!("{turn_id}:item-{}", index + 2).into(),
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                preview: Some(preview(&call.name)),
                status: ToolCallStatus::Finished {
                    outcome: outcome.clone()
                },
            }
        );
        assert_eq!(
            messages[index * 2 + 2],
            ChatMessage::ToolResult {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                outcome,
            }
        );
        assert_eq!(
            messages[index * 2 + 1],
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![call],
                opaque_blocks: vec![],
            }
        );
    }
}

#[tokio::test]
async fn step_limit_finishes_after_the_last_tool_result() {
    let fixture = Fixture::new(["first", "second"].map(|id| {
        response(
            [ModelEvent::ToolCallComplete(call(id, "echo"))],
            StopReason::ToolUse,
        )
    }))
    .await;
    let (snapshot, events, journal) = fixture
        .run(
            fixture
                .builder([fixture.read_tool("echo")])
                .approval_gate(Arc::new(UnexpectedApprovalGate))
                .max_steps(2),
        )
        .await;
    let finished = snapshot.last_turn.as_ref().unwrap();
    let turn_id = &finished.id;
    let item = |index| format!("{turn_id}:item-{index}");
    let outcome = finished.outcome;
    assert_eq!(outcome, TurnOutcome::Failed);
    assert_eq!(fixture.provider.requests.lock().unwrap().len(), 2);
    let error = ErrorInfo {
        code: "max_steps_exceeded".into(),
        message: "turn exceeded max steps (2)".into(),
        recoverable: false,
        params: Default::default(),
    };
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ToolCallProposed { item_id: first_proposed, tool_call_id: first_id, .. },
        JournalEntry::ToolCallPrepared { item_id: first_prepared, .. },
        JournalEntry::ToolExecutionStarted { item_id: first_started, .. },
        JournalEntry::ToolExecutionFinished { item_id: first_finished, outcome: ToolCallOutcome::Succeeded { .. }, .. },
        JournalEntry::ToolCallProposed { item_id: second_proposed, tool_call_id: second_id, .. },
        JournalEntry::ToolCallPrepared { item_id: second_prepared, .. },
        JournalEntry::ToolExecutionStarted { item_id: second_started, .. },
        JournalEntry::ToolExecutionFinished { item_id: second_finished, outcome: ToolCallOutcome::Succeeded { .. }, .. },
        JournalEntry::ErrorRecorded { item_id: Some(error_item), error: actual_error, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Failed, .. },
    ] if first_id.as_str() == "first" && first_prepared == first_proposed && first_started == first_proposed && first_finished == first_proposed
        && second_id.as_str() == "second" && second_prepared == second_proposed && second_started == second_proposed && second_finished == second_proposed
        && error_item.as_str() == item(4) && actual_error == &error));
    let batches = fixture.store.batches.lock().unwrap();
    assert_eq!(
        &batches[batches.len() - 2..],
        &[&journal[8..9], &journal[9..]]
    );
    assert_eq!(
        events[events.len() - 3..],
        [
            phase(TurnPhase::Preparing),
            Event::ErrorRaised {
                item_id: Some(item(4).into()),
                error
            },
            Event::TurnFinished { outcome },
        ]
    );
}

fn proposal(id: &str) -> ModelEvent {
    ModelEvent::ToolCallComplete(ProposedToolCall {
        id: id.into(),
        name: "test".into(),
        arguments: json!(id),
    })
}

fn tools(ids: &[&str]) -> Script {
    response(ids.iter().map(|id| proposal(id)), StopReason::ToolUse)
}

#[derive(Default)]
struct Cleanup {
    entered: Notify,
    release: Notify,
    finished: AtomicBool,
}

impl Cleanup {
    async fn after_cancel(&self, cancel: CancellationToken) {
        self.entered.notify_one();
        cancel.cancelled().await;
        self.release.notified().await;
        self.finished.store(true, Ordering::SeqCst);
    }
}

enum ToolMode {
    Immediate(ToolAction),
    CaptureApprovalToken(Arc<Mutex<Option<CancellationToken>>>),
    Prepare {
        cleanup: Arc<Cleanup>,
        result: Result<(), ToolError>,
    },
    Execute {
        cleanup: Arc<Cleanup>,
        result: Result<(), ToolError>,
    },
}

struct TestTool(Mutex<Option<ToolMode>>);

impl TestTool {
    fn new(mode: ToolMode) -> Self {
        Self(Mutex::new(Some(mode)))
    }

    fn immediate(action: ToolAction) -> Self {
        Self::new(ToolMode::Immediate(action))
    }

    fn read() -> Self {
        Self::immediate(ToolAction::Read {
            path: "/workspace/file".into(),
        })
    }

    fn modify() -> Self {
        Self::immediate(ToolAction::Modify {
            path: "/workspace/file".into(),
        })
    }
}

fn test_preview() -> ToolPreview {
    ToolPreview {
        summary: "test tool".into(),
        detail: None,
        cwd: None,
        file_path: None,
    }
}

fn succeeded() -> ToolCallOutcome {
    ToolCallOutcome::Succeeded {
        output: test_output(),
    }
}

fn test_output() -> ToolOutput {
    ToolOutput {
        content: "tool output".into(),
        truncated: false,
        original_bytes: None,
    }
}

#[async_trait]
impl Tool for TestTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test".into(),
            description: "Test tool".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        assert_eq!(args, json!("first"));
        let mode = self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("unexpected tool preparation");
        let read = ToolAction::Read {
            path: ctx.workspace_root.join("file"),
        };
        let action = match mode {
            ToolMode::Immediate(action) => action,
            ToolMode::CaptureApprovalToken(token) => {
                *token.lock().unwrap() = Some(cancel);
                ToolAction::Modify {
                    path: ctx.workspace_root.join("file"),
                }
            }
            ToolMode::Prepare { cleanup, result } => {
                cleanup.after_cancel(cancel).await;
                result?;
                read
            }
            ToolMode::Execute { cleanup, result } => {
                return Ok(PreparedToolCall::new(
                    test_preview(),
                    read,
                    move |cancel| async move {
                        cleanup.after_cancel(cancel).await;
                        result?;
                        Ok(test_output())
                    },
                ));
            }
        };
        Ok(PreparedToolCall::new(test_preview(), action, |_| async {
            Ok(test_output())
        }))
    }
}

fn assert_cancelled(events: &[Event]) {
    assert_eq!(
        events
            .iter()
            .filter(|event| **event == phase(TurnPhase::Cancelling))
            .count(),
        1
    );
    let cancelling = events
        .iter()
        .position(|event| *event == phase(TurnPhase::Cancelling))
        .unwrap();
    assert!(events[cancelling + 1..].iter().all(|event| matches!(
        event,
        Event::ToolCallUpdated {
            status: ToolCallStatus::Finished { .. },
            ..
        } | Event::TurnFinished {
            outcome: TurnOutcome::Cancelled
        }
    )));
}

fn assert_tool_results(
    events: &[Event],
    expected: &[(&str, Option<ToolPreview>, ToolCallOutcome)],
) {
    let finished: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallUpdated {
                tool_call_id,
                preview,
                status: ToolCallStatus::Finished { outcome },
                ..
            } => Some((tool_call_id.as_str(), preview.clone(), outcome.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(finished, expected);
}

fn assert_final_batch(
    fixture: &Fixture,
    journal: &[JournalEntry],
    results: &[ToolCallOutcome],
    failure_code: Option<&str>,
    prepared_preview: Option<ToolPreview>,
) {
    let batches = fixture.store.batches.lock().unwrap();
    let batch = batches.last().unwrap();
    assert_eq!(
        batch.len(),
        results.len()
            + usize::from(failure_code.is_some())
            + usize::from(prepared_preview.is_some())
            + 1
    );
    assert_eq!(batch, &journal[journal.len() - batch.len()..]);
    let mut results_batch = batch.as_slice();
    if let Some(expected) = prepared_preview {
        let [
            JournalEntry::ToolCallPrepared {
                item_id, preview, ..
            },
            JournalEntry::ToolExecutionFinished {
                item_id: finished, ..
            },
            ..,
        ] = results_batch
        else {
            panic!("expected preparation followed by the first result");
        };
        assert_eq!(item_id, finished);
        assert_eq!(preview, &expected);
        results_batch = &results_batch[1..];
    }
    let proposals = journal.iter().filter_map(|entry| match entry {
        JournalEntry::ToolCallProposed { item_id, .. } => Some(item_id),
        _ => None,
    });
    for ((entry, expected), proposed) in results_batch.iter().zip(results).zip(proposals) {
        assert!(
            matches!(entry, JournalEntry::ToolExecutionFinished { item_id, outcome, .. }
            if item_id == proposed && outcome == expected),
            "{entry:?}"
        );
    }
    if let Some(code) = failure_code {
        assert!(
            matches!(&results_batch[results.len()], JournalEntry::ErrorRecorded { error, .. }
            if error.code == code)
        );
    }
    assert!(matches!(
        batch.last(),
        Some(JournalEntry::TurnFinished { .. })
    ));
}

fn assert_registered(gate: &InteractiveApprovalGate, request: &ApprovalRequest) {
    assert!(matches!(
        gate.request(request.clone()),
        Err(CoreError::Approval(message))
            if message == format!("duplicate approval id: {}", request.approval_id)
    ));
}

fn assert_unregistered(gate: &InteractiveApprovalGate, request: &ApprovalRequest) {
    drop(
        gate.request(request.clone())
            .expect("approval should be unregistered"),
    );
    assert!(!gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
}

fn first_approval_from_batch(entries: &[JournalEntry]) -> ApprovalRequest {
    let [
        JournalEntry::ToolCallPrepared {
            item_id: prepared,
            preview,
            ..
        },
        JournalEntry::ApprovalRequested {
            item_id,
            turn_id,
            approval_id,
        },
    ] = entries
    else {
        panic!("expected prepared call and approval, got {entries:?}");
    };
    assert_eq!(prepared, item_id);
    ApprovalRequest {
        approval_id: approval_id.clone(),
        turn_id: turn_id.clone(),
        item_id: item_id.clone(),
        tool_call_id: "first".into(),
        tool_name: "test".into(),
        preview: preview.clone(),
    }
}

#[tokio::test]
async fn streaming_cancellation_discards_partial_text_and_tool_proposals() {
    let (model_event_tx, model_event_rx) = mpsc::channel(2);
    model_event_tx.try_send(Ok(proposal("first"))).unwrap();
    model_event_tx
        .try_send(Ok(ModelEvent::TextDelta("partial".into())))
        .unwrap();
    let fixture = Fixture::new([Ok(model_event_rx)]).await;
    let runner = fixture
        .builder([Arc::new(TestTool::read()) as Arc<dyn Tool>])
        .approval_gate(Arc::new(YoloApprovalGate));
    let mut turn = fixture.start(runner).await;
    assert!(
        matches!(turn.until(|event| matches!(event, Event::TextDelta { .. })).await,
        Event::TextDelta { delta, .. } if delta == "partial")
    );
    turn.cancel().await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(
        snapshot.last_turn.as_ref().unwrap().outcome,
        TurnOutcome::Cancelled
    );
    assert_cancelled(&events);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::AssistantMessageCommitted { .. }))
    );
    assert!(model_event_tx.is_closed());
    assert!(matches!(
        journal.as_slice(),
        [
            JournalEntry::TurnStarted { .. },
            JournalEntry::TurnFinished { .. }
        ]
    ));
}

#[tokio::test]
async fn streaming_cancellation_preserves_the_previous_model_step() {
    let (model_event_tx, model_event_rx) = mpsc::channel(3);
    model_event_tx.try_send(Ok(proposal("second"))).unwrap();
    for delta in ["partial", " draft"] {
        model_event_tx
            .try_send(Ok(ModelEvent::TextDelta(delta.into())))
            .unwrap();
    }
    let fixture = Fixture::new([
        response(
            [ModelEvent::TextDelta("checking".into()), proposal("first")],
            StopReason::ToolUse,
        ),
        Ok(model_event_rx),
    ])
    .await;
    let runner = fixture
        .builder([Arc::new(TestTool::read()) as Arc<dyn Tool>])
        .approval_gate(Arc::new(YoloApprovalGate));
    let mut turn = fixture.start(runner).await;
    turn.until(|event| matches!(event, Event::TextDelta { delta, .. } if delta == " draft"))
        .await;

    let live = turn.snapshot().await;
    assert_eq!(
        live.assistant_draft,
        Some(AssistantDraft {
            item_id: format!("{}:item-4", turn.id).into(),
            blocks: text_blocks("partial draft"),
        })
    );
    let retained_items = live.items;
    assert!(
        matches!(&retained_items[1], Item::AssistantMessage { id, blocks, .. }
        if id.as_str() == format!("{}:item-2", turn.id) && blocks == &text_blocks("checking"))
    );
    assert_eq!(retained_items.len(), 3);
    turn.cancel().await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(
        snapshot.last_turn.as_ref().unwrap().outcome,
        TurnOutcome::Cancelled
    );
    assert_cancelled(&events);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, Event::AssistantMessageCommitted { .. }))
            .count(),
        1
    );
    assert_eq!(snapshot.assistant_draft, None);
    assert_eq!(snapshot.items, retained_items);
    assert!(matches!(&journal[1..], [
        JournalEntry::AssistantMessageCommitted { blocks, .. },
        JournalEntry::ToolCallProposed { tool_call_id, .. },
        JournalEntry::ToolCallPrepared { .. },
        JournalEntry::ToolExecutionStarted { .. },
        JournalEntry::ToolExecutionFinished { .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Cancelled, .. },
    ] if blocks == &text_blocks("checking") && tool_call_id.as_str() == "first"));
}

#[tokio::test]
async fn prepare_cancellation_awaits_cleanup_and_preserves_real_errors() {
    for result in [
        Err(ToolError::Cancelled),
        Ok(()),
        Err(ToolError::Timeout("prepare timed out".into())),
    ] {
        let first_outcome = match &result {
            Err(ToolError::Timeout(message)) => ToolCallOutcome::Failed {
                code: "timeout".into(),
                message: message.clone(),
            },
            _ => ToolCallOutcome::CancelledBeforeExecution,
        };
        let cleanup = Arc::new(Cleanup::default());
        let fixture = Fixture::new([tools(&["first", "second"])]).await;
        let runner = fixture
            .builder([Arc::new(TestTool::new(ToolMode::Prepare {
                cleanup: cleanup.clone(),
                result,
            })) as Arc<dyn Tool>])
            .approval_gate(Arc::new(YoloApprovalGate));
        let (events, journal) =
            cancel_while_cleaning(&fixture, runner.spawn(&Handle::current()), &cleanup, false)
                .await;
        assert_tool_results(
            &events,
            &[
                ("first", None, first_outcome.clone()),
                ("second", None, ToolCallOutcome::CancelledBeforeExecution),
            ],
        );
        assert_final_batch(
            &fixture,
            &journal,
            &[first_outcome, ToolCallOutcome::CancelledBeforeExecution],
            None,
            None,
        );
    }
}

#[tokio::test]
async fn read_outside_workspace_requests_approval_before_execution() {
    let fixture = Fixture::new([tools(&["first"]), response([], StopReason::EndTurn)]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = fixture
        .builder([Arc::new(TestTool::immediate(ToolAction::Read {
            path: "/outside/file".into(),
        })) as Arc<dyn Tool>])
        .approval_gate(gate.clone());
    let mut turn = fixture.start(runner).await;
    let request = turn.approval().await;
    assert_eq!(request.tool_call_id.as_str(), "first");
    assert!(
        !fixture
            .records()
            .await
            .iter()
            .any(|record| matches!(record.entry, JournalEntry::ToolExecutionStarted { .. }))
    );
    turn.resolve(&request, ApprovalDecision::AllowOnce).await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Completed);
    assert_tool_results(&events, &[("first", Some(request.preview), succeeded())]);
    assert!(matches!(&journal[4..], [
        JournalEntry::ApprovalResolved { approval_id, decision: ApprovalDecision::AllowOnce, .. },
        JournalEntry::ToolExecutionStarted { .. },
        JournalEntry::ToolExecutionFinished { outcome, .. },
        JournalEntry::TurnFinished { .. },
    ] if approval_id == &request.approval_id && outcome == &succeeded()));
}

#[tokio::test]
async fn awaiting_approval_cancellation_unregisters_and_closes_the_whole_batch() {
    let fixture = Fixture::new([tools(&["first", "second", "third"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = fixture
        .builder([Arc::new(TestTool::immediate(ToolAction::Shell {
            cwd: "/workspace".into(),
            command: "pwd".into(),
        })) as Arc<dyn Tool>])
        .approval_gate(gate.clone());
    let mut turn = fixture.start(runner).await;
    let request = turn.approval().await;
    assert_registered(&gate, &request);
    turn.cancel().await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Cancelled);
    assert_cancelled(&events);
    assert_unregistered(&gate, &request);

    assert!(
        !journal
            .iter()
            .any(|entry| matches!(entry, JournalEntry::ApprovalResolved { .. }))
    );
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone(), before.clone()],
        None,
        None,
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(request.preview), before.clone()),
            ("second", None, before.clone()),
            ("third", None, before),
        ],
    );
}

async fn cancel_while_cleaning(
    fixture: &Fixture,
    handle: Harness,
    cleanup: &Arc<Cleanup>,
    execution_started: bool,
) -> (Vec<Event>, Vec<JournalEntry>) {
    let mut turn = fixture.submit(handle).await;
    timeout(DEADLINE, cleanup.entered.notified()).await.unwrap();
    turn.cancel().await;
    turn.until(|event| *event == phase(TurnPhase::Cancelling))
        .await;
    assert!(!cleanup.finished.load(Ordering::SeqCst));
    let records = fixture.records().await;
    assert_eq!(
        records
            .iter()
            .any(|record| matches!(record.entry, JournalEntry::ToolExecutionStarted { .. })),
        execution_started
    );
    assert!(!records.iter().any(|record| matches!(
        record.entry,
        JournalEntry::ToolExecutionFinished { .. } | JournalEntry::TurnFinished { .. }
    )));
    let cleanup_check = cleanup.clone();
    *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
        if entries
            .iter()
            .any(|entry| matches!(entry, JournalEntry::ToolExecutionFinished { .. }))
        {
            assert!(cleanup_check.finished.load(Ordering::SeqCst));
        }
        Ok(None)
    }));
    cleanup.release.notify_one();
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Cancelled);
    assert!(cleanup.finished.load(Ordering::SeqCst));
    assert_cancelled(&events);
    (events, journal)
}

#[tokio::test]
async fn running_tool_cancellation_preserves_cooperative_exit_or_completed_output() {
    for (result, expected) in [
        (
            Err(ToolError::Cancelled),
            ToolCallOutcome::CancelledDuringExecution,
        ),
        (Ok(()), succeeded()),
        (
            Err(ToolError::ExecutionFailed(
                "cleanup reported a failure".into(),
            )),
            ToolCallOutcome::Failed {
                code: "execution_failed".into(),
                message: "cleanup reported a failure".into(),
            },
        ),
    ] {
        let cleanup = Arc::new(Cleanup::default());
        let fixture = Fixture::new([
            tools(&["first", "second", "third"]),
            response(
                [ModelEvent::TextDelta("next response".into())],
                StopReason::EndTurn,
            ),
        ])
        .await;
        let runner = fixture
            .builder([Arc::new(TestTool::new(ToolMode::Execute {
                cleanup: cleanup.clone(),
                result,
            })) as Arc<dyn Tool>])
            .approval_gate(Arc::new(YoloApprovalGate));
        let handle = runner.spawn(&Handle::current());
        let (events, journal) =
            cancel_while_cleaning(&fixture, handle.clone(), &cleanup, true).await;
        let before = ToolCallOutcome::CancelledBeforeExecution;
        assert_final_batch(
            &fixture,
            &journal,
            &[expected.clone(), before.clone(), before.clone()],
            None,
            None,
        );
        assert_tool_results(
            &events,
            &[
                ("first", Some(test_preview()), expected.clone()),
                ("second", None, before.clone()),
                ("third", None, before),
            ],
        );

        let next = fixture.submit(handle.clone()).await;
        let (snapshot, _, _) = fixture.finish(next).await;
        assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Completed);
        handle.shutdown().await.unwrap();
        assert!(
            fixture.provider.requests.lock().unwrap()[1]
                .messages
                .iter()
                .any(|message| matches!(
                    message, ChatMessage::ToolResult { tool_call_id, outcome, .. }
                        if tool_call_id.as_str() == "first" && outcome == &expected
                ))
        );
    }
}

struct CancellingGate(Arc<Mutex<Option<CancellationToken>>>);

impl ApprovalGate for CancellingGate {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        self.0
            .lock()
            .unwrap()
            .take()
            .expect("tool entered preparation")
            .cancel();
        Err(CoreError::Cancelled)
    }
}

#[tokio::test]
async fn cancellation_before_intent_commits_the_prepared_preview_with_the_result() {
    let fixture = Fixture::new([tools(&["first", "second"])]).await;
    let token = Arc::new(Mutex::new(None));
    let gate = Arc::new(CancellingGate(token.clone()));
    let runner = fixture
        .builder([Arc::new(TestTool::new(ToolMode::CaptureApprovalToken(token))) as Arc<dyn Tool>])
        .approval_gate(gate);
    let (snapshot, events, journal) = fixture.run(runner).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Cancelled);
    assert_cancelled(&events);
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone()],
        None,
        Some(test_preview()),
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(test_preview()), before.clone()),
            ("second", None, before),
        ],
    );
    assert!(!journal.iter().any(|entry| matches!(
        entry,
        JournalEntry::ApprovalRequested { .. } | JournalEntry::ToolExecutionStarted { .. }
    )));
}

struct InvalidHistory;

impl ContextBuilder for InvalidHistory {
    fn build(&self, _: ContextInput<'_>) -> Result<ModelRequest, CoreError> {
        Err(CoreError::InvalidHistory("injected history error".into()))
    }
}

struct BrokenGate;

impl ApprovalGate for BrokenGate {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        Err(CoreError::Approval("injected registration error".into()))
    }
}

#[tokio::test]
async fn invalid_history_finishes_the_started_turn_as_failed() {
    let fixture = Fixture::new([]).await;
    let runner = fixture
        .builder([])
        .context_builder(Arc::new(InvalidHistory));
    let (snapshot, events, journal) = fixture.run(runner).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Failed);
    assert_final_batch(&fixture, &journal, &[], Some("invalid_history"), None);
    assert!(matches!(events.as_slice(), [
        Event::TurnStarted { .. }, Event::ErrorRaised { error, .. }, Event::TurnFinished { .. }
    ] if error.code == "invalid_history"));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn approval_registration_failure_pairs_proposals_before_publishing_failure() {
    let fixture = Fixture::new([response(
        [
            ModelEvent::TextDelta("checking".into()),
            proposal("first"),
            proposal("second"),
        ],
        StopReason::ToolUse,
    )])
    .await;
    let runner = fixture
        .builder([Arc::new(TestTool::modify()) as Arc<dyn Tool>])
        .approval_gate(Arc::new(BrokenGate));
    let (snapshot, events, journal) = fixture.run(runner).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Failed);
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone()],
        Some("approval"),
        Some(test_preview()),
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(test_preview()), before.clone()),
            ("second", None, before),
        ],
    );
    assert!(matches!(&events[events.len() - 4..], [
        Event::ToolCallUpdated { status: ToolCallStatus::Finished { .. }, .. },
        Event::ToolCallUpdated { status: ToolCallStatus::Finished { .. }, .. },
        Event::ErrorRaised { error, .. },
        Event::TurnFinished { outcome: TurnOutcome::Failed }
    ] if error.code == "approval"));
    assert!(!journal.iter().any(|entry| matches!(
        entry,
        JournalEntry::ApprovalRequested { .. } | JournalEntry::ToolExecutionStarted { .. }
    )));
}

#[tokio::test]
async fn cancel_during_a_blocked_denial_commit_preserves_the_denial() {
    let fixture = Fixture::new([tools(&["first", "second"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let barrier = Arc::new(AppendBarrier::default());
    let block_write = barrier.clone();
    *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
        Ok(matches!(
            entries.first(),
            Some(JournalEntry::ApprovalResolved {
                decision: ApprovalDecision::Deny { .. },
                ..
            })
        )
        .then(|| block_write.clone()))
    }));
    let mut turn = fixture
        .start(
            fixture
                .builder([Arc::new(TestTool::modify()) as Arc<dyn Tool>])
                .approval_gate(gate.clone()),
        )
        .await;
    let request = turn.approval().await;
    let reason = Some("denied before cancellation".into());
    turn.resolve(
        &request,
        ApprovalDecision::Deny {
            reason: reason.clone(),
        },
    )
    .await;
    timeout(DEADLINE, barrier.entered.notified()).await.unwrap();
    assert_eq!(fixture.records().await.len(), 5);
    assert_eq!(
        turn.snapshot().await.pending_approval.as_ref(),
        Some(&request)
    );
    turn.cancel().await;
    barrier.release.notify_one();

    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Cancelled);
    assert_cancelled(&events);
    let denied = ToolCallOutcome::Denied { reason };
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_eq!(
        &fixture.store.batches.lock().unwrap()[3..],
        &[&journal[5..7], &journal[7..]]
    );
    assert!(matches!(&journal[5..], [
        JournalEntry::ApprovalResolved { item_id, approval_id, .. },
        JournalEntry::ToolExecutionFinished { item_id: denied_id, outcome: denied_outcome, .. },
        JournalEntry::ToolExecutionFinished { outcome: ToolCallOutcome::CancelledBeforeExecution, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Cancelled, .. }
    ] if item_id == &request.item_id && approval_id == &request.approval_id
        && denied_id == item_id && denied_outcome == &denied));
    assert_tool_results(
        &events,
        &[
            ("first", Some(request.preview), denied),
            ("second", None, before),
        ],
    );
}

#[tokio::test]
async fn failed_approval_write_unregisters_without_publishing_uncommitted_events() {
    let fixture = Fixture::new([tools(&["first"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let gate_check = gate.clone();
    let barrier = Arc::new(AppendBarrier {
        error: Some("injected approval write error"),
        ..AppendBarrier::default()
    });
    let block_write = barrier.clone();
    let registered = Arc::new(Mutex::new(None));
    let recorded_request = registered.clone();
    *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
        if matches!(
            entries,
            [
                JournalEntry::ToolCallPrepared { .. },
                JournalEntry::ApprovalRequested { .. }
            ]
        ) {
            let request = first_approval_from_batch(entries);
            assert_registered(&gate_check, &request);
            *recorded_request.lock().unwrap() = Some(request);
            return Ok(Some(block_write.clone()));
        }
        Ok(None)
    }));
    let mut turn = fixture
        .start(
            fixture
                .builder([Arc::new(TestTool::modify()) as Arc<dyn Tool>])
                .approval_gate(gate.clone()),
        )
        .await;
    timeout(DEADLINE, barrier.entered.notified()).await.unwrap();
    turn.until(|event| {
        matches!(
            event,
            Event::ToolCallUpdated {
                status: ToolCallStatus::Pending,
                ..
            }
        )
    })
    .await;
    assert_eq!(turn.snapshot().await.pending_approval, None);
    barrier.release.notify_one();
    let events = turn.until_closed().await;
    let request = registered.lock().unwrap().take().expect("missing approval");
    assert_unregistered(&gate, &request);
    assert!(events.iter().all(|event| !matches!(
        event,
        Event::ApprovalRequested { .. }
            | Event::TurnFinished { .. }
            | Event::TurnPhaseChanged {
                phase: TurnPhase::AwaitingApproval
            }
            | Event::ToolCallUpdated {
                status: ToolCallStatus::AwaitingApproval,
                ..
            }
    )));
    let records = fixture.records().await;
    assert!(matches!(records.as_slice(), [
        JournalRecord { entry: JournalEntry::TurnStarted { .. }, .. },
        JournalRecord { entry: JournalEntry::ToolCallProposed { item_id, .. }, .. },
    ] if item_id == &request.item_id));
}

#[tokio::test]
async fn failed_model_batch_write_does_not_publish_the_assistant_commit() {
    for stop_reason in [StopReason::EndTurn, StopReason::ToolUse] {
        let (tx, rx) = mpsc::channel(3);
        let fixture = Fixture::new([Ok(rx)]).await;
        *fixture.store.check_append.lock().unwrap() = Some(Box::new(|entries| {
            if matches!(
                entries.first(),
                Some(JournalEntry::AssistantMessageCommitted { .. })
            ) {
                return Err(CoreError::Store("injected model batch write error".into()));
            }
            Ok(None)
        }));
        let mut turn = fixture.start(fixture.builder([])).await;
        tx.send(Ok(ModelEvent::TextDelta("draft".into())))
            .await
            .unwrap();
        turn.until(|event| matches!(event, Event::TextDelta { .. }))
            .await;
        if stop_reason == StopReason::ToolUse {
            tx.send(Ok(proposal("first"))).await.unwrap();
        }
        tx.send(Ok(ModelEvent::Done { stop_reason })).await.unwrap();
        let events = turn.until_closed().await;
        assert!(matches!(events.as_slice(), [
            Event::TurnStarted { .. },
            Event::TurnPhaseChanged { phase: TurnPhase::Streaming },
            Event::TextDelta { delta, .. },
        ] if delta == "draft"));
        assert!(matches!(
            fixture.records().await.as_slice(),
            [JournalRecord {
                entry: JournalEntry::TurnStarted { .. },
                ..
            },]
        ));
    }
}

#[tokio::test]
async fn thinking_only_tool_step_commits_without_a_text_block() {
    let fixture = Fixture::new([
        response(
            [
                ModelEvent::ThinkingDelta("Need a file".into()),
                proposal("first"),
            ],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let builder = fixture.builder([Arc::new(TestTool::read()) as Arc<dyn Tool>]);
    let (snapshot, events, journal) = fixture.run(builder).await;
    assert_eq!(snapshot.last_turn.unwrap().outcome, TurnOutcome::Completed);
    let JournalEntry::AssistantMessageCommitted {
        item_id,
        blocks,
        opaque_blocks,
        ..
    } = &journal[1]
    else {
        panic!("expected assistant commit, got {journal:?}");
    };
    assert!(
        matches!(blocks.as_slice(), [AssistantBlock::Thinking { text, duration_ms: Some(_) }]
        if text == "Need a file")
    );
    assert!(opaque_blocks.is_empty());
    assert!(events.contains(&Event::AssistantMessageCommitted {
        item_id: item_id.clone(),
        blocks: blocks.clone(),
        opaque_blocks: vec![],
    }));
    let requests = fixture.provider.requests.lock().unwrap();
    assert!(
        matches!(&requests[1].messages[1], ChatMessage::Assistant { text, tool_calls, .. }
        if text.is_empty() && tool_calls.len() == 1)
    );
}

#[tokio::test]
async fn cancellation_discards_streamed_thinking_without_journaling_it() {
    let (tx, rx) = mpsc::channel(1);
    let fixture = Fixture::new([Ok(rx)]).await;
    let mut turn = fixture.start(fixture.builder([])).await;
    tx.send(Ok(ModelEvent::ThinkingDelta("partial".into())))
        .await
        .unwrap();
    let Event::ThinkingDelta { item_id, .. } = turn
        .until(|event| matches!(event, Event::ThinkingDelta { .. }))
        .await
    else {
        unreachable!();
    };
    assert_eq!(
        turn.snapshot().await.assistant_draft,
        Some(AssistantDraft {
            item_id,
            blocks: vec![AssistantBlock::Thinking {
                text: "partial".into(),
                duration_ms: None
            }],
        })
    );

    turn.cancel().await;
    let (snapshot, events, journal) = fixture.finish(turn).await;
    assert_cancelled(&events);
    assert!(tx.is_closed());
    assert_eq!(snapshot.assistant_draft, None);
    assert!(matches!(
        snapshot.items.as_slice(),
        [Item::UserMessage { .. }]
    ));
    assert!(matches!(
        journal.as_slice(),
        [
            JournalEntry::TurnStarted { .. },
            JournalEntry::TurnFinished {
                outcome: TurnOutcome::Cancelled,
                ..
            },
        ]
    ));
}
