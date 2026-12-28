use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    ApprovalGate, ChatMessage, ContextBuilder, ContextInput, CoreError, FullHistoryContextBuilder,
    InMemorySessionStore, InteractiveApprovalGate, JournalEntry, JournalRecord, ModelEvent,
    ModelProvider, ModelRequest, ModelStream, PendingApproval, PreparedToolCall, ProposedToolCall,
    ProviderError, Session, SessionStore, SnapshotProjector, StaticToolProvider, StopReason, Tool,
    ToolAction, ToolContext, ToolError, ToolSpec, YoloApproveGate, project_snapshot,
    turn::TurnRunner,
};
use async_trait::async_trait;
use felo_protocol::{
    ApprovalDecision, ApprovalRequest, AssistantDraft, Event, FinishedTurn, Item, SessionId,
    ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnId, TurnOutcome, TurnPhase,
};
use serde_json::{Value, json};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct TestProvider {
    streams: Mutex<VecDeque<ModelStream>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelProvider for TestProvider {
    fn provider_name(&self) -> &str {
        "test"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        Ok(self
            .streams
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request"))
    }
}

type AppendCheck = Box<dyn Fn(&[JournalEntry]) -> Result<(), CoreError> + Send + Sync>;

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

    async fn load_journal(&self, id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.inner.load_journal(id).await
    }

    async fn append_entries(
        &self,
        id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        if let Some(check) = self.check_append.lock().unwrap().as_ref() {
            check(&entries)?;
        }
        let records = self.inner.append_entries(id, entries.clone()).await?;
        self.batches.lock().unwrap().push(entries);
        Ok(records)
    }
}

struct Fixture {
    store: Arc<RecordingStore>,
    provider: Arc<TestProvider>,
    session: Session,
}

impl Fixture {
    async fn new(session_id: &str, streams: impl IntoIterator<Item = ModelStream>) -> Self {
        let store = Arc::new(RecordingStore::default());
        let session = Session {
            id: session_id.into(),
            workspace_path: "/workspace".into(),
            provider: "test".into(),
            model: "test-model".into(),
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        store.create_session(session.clone()).await.unwrap();
        let provider = Arc::new(TestProvider {
            streams: Mutex::new(streams.into_iter().collect()),
            ..TestProvider::default()
        });
        Self {
            store,
            provider,
            session,
        }
    }

    fn runner(&self, tool: TestTool, gate: Arc<dyn ApprovalGate>) -> TurnRunner {
        self.runner_with_context(tool, gate, Arc::new(FullHistoryContextBuilder))
    }

    fn runner_with_context(
        &self,
        tool: TestTool,
        gate: Arc<dyn ApprovalGate>,
        context: Arc<dyn ContextBuilder>,
    ) -> TurnRunner {
        TurnRunner::new(
            self.provider.clone(),
            self.store.clone(),
            context,
            gate,
            Arc::new(StaticToolProvider::from_tools([
                Arc::new(tool) as Arc<dyn Tool>
            ])),
        )
    }

    fn start(&self, runner: Arc<TurnRunner>, id: &str, cancel: CancellationToken) -> ObservedTurn {
        let session_id = self.session.id.clone();
        let turn_id = TurnId::from(id);
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            runner
                .run(
                    &session_id,
                    turn_id,
                    "hello".into(),
                    &|event| {
                        let _ = event_tx.send(event);
                    },
                    cancel,
                )
                .await
        });
        ObservedTurn {
            task,
            event_rx,
            events: Vec::new(),
        }
    }

    async fn records(&self) -> Vec<JournalRecord> {
        self.store.load_journal(&self.session.id).await.unwrap()
    }

    async fn assert_projection(&self, turn_id: &TurnId, events: &[Event]) {
        let records = self.records().await;
        let mut projector = SnapshotProjector::new(&self.session);
        for event in events {
            projector.apply_event(Some(turn_id), event);
        }
        assert_eq!(
            projector.into_snapshot(),
            project_snapshot(&self.session, &records).unwrap()
        );
    }

    async fn assert_closed(&self, id: &str, outcome: TurnOutcome) -> Vec<JournalEntry> {
        let records = self.records().await;
        let snapshot = project_snapshot(&self.session, &records).unwrap();
        assert_eq!(snapshot.active_turn, None);
        assert_eq!(snapshot.pending_approval, None);
        assert_eq!(
            snapshot.last_turn,
            Some(FinishedTurn {
                id: id.into(),
                outcome
            })
        );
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
            })
            .unwrap();
        records.into_iter().map(|record| record.entry).collect()
    }
}

struct ObservedTurn {
    task: JoinHandle<Result<TurnOutcome, CoreError>>,
    event_rx: mpsc::UnboundedReceiver<Event>,
    events: Vec<Event>,
}

impl ObservedTurn {
    async fn until(&mut self, matches: impl Fn(&Event) -> bool) -> Event {
        while let Some(event) = self.event_rx.recv().await {
            self.events.push(event.clone());
            if matches(&event) {
                return event;
            }
        }
        panic!("turn closed before expected event: {:?}", self.events);
    }

    async fn approval(&mut self) -> ApprovalRequest {
        let Event::ApprovalRequested { request } = self
            .until(|event| matches!(event, Event::ApprovalRequested { .. }))
            .await
        else {
            unreachable!();
        };
        request
    }

    async fn complete(mut self, expected: TurnOutcome) -> Vec<Event> {
        assert_eq!(self.task.await.unwrap().unwrap(), expected);
        while let Some(event) = self.event_rx.recv().await {
            self.events.push(event);
        }
        assert_eq!(
            self.events.last(),
            Some(&Event::TurnFinished { outcome: expected })
        );
        self.events
    }
}

fn phase(phase: TurnPhase) -> Event {
    Event::TurnPhaseChanged { phase }
}

fn model_stream(
    events: impl IntoIterator<Item = ModelEvent>,
    stop_reason: StopReason,
) -> ModelStream {
    let events: Vec<_> = events
        .into_iter()
        .chain([ModelEvent::Done { stop_reason }])
        .collect();
    let (model_event_tx, model_event_rx) = mpsc::channel(events.len());
    for event in events {
        model_event_tx.try_send(Ok(event)).unwrap();
    }
    model_event_rx
}

fn proposal(id: &str) -> ModelEvent {
    ModelEvent::ToolCallComplete(ProposedToolCall {
        id: id.into(),
        name: "test".into(),
        arguments: json!(id),
    })
}

fn tools(ids: &[&str]) -> ModelStream {
    model_stream(ids.iter().map(|id| proposal(id)), StopReason::ToolUse)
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

fn preview() -> ToolPreview {
    ToolPreview {
        summary: "test tool".into(),
        detail: None,
        cwd: None,
        file_path: None,
    }
}

fn succeeded() -> ToolCallOutcome {
    ToolCallOutcome::Succeeded { output: output() }
}

fn output() -> ToolOutput {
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
            description: "测试工具".into(),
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
            ToolMode::Prepare { cleanup, result } => {
                cleanup.after_cancel(cancel).await;
                result?;
                read
            }
            ToolMode::Execute { cleanup, result } => {
                return Ok(PreparedToolCall::new(
                    preview(),
                    read,
                    move |cancel| async move {
                        cleanup.after_cancel(cancel).await;
                        result?;
                        Ok(output())
                    },
                ));
            }
        };
        Ok(PreparedToolCall::new(preview(), action, |_| async {
            Ok(output())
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
async fn interactive_approval_can_resolve_on_event_across_sessions_with_the_same_turn_id() {
    let gate = Arc::new(InteractiveApprovalGate::new());
    let allow = Fixture::new(
        "allow",
        [tools(&["first"]), model_stream([], StopReason::EndTurn)],
    )
    .await;
    let deny = Fixture::new(
        "deny",
        [tools(&["first"]), model_stream([], StopReason::EndTurn)],
    )
    .await;
    for fixture in [&allow, &deny] {
        let gate = gate.clone();
        *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
            if entries
                .iter()
                .any(|entry| matches!(entry, JournalEntry::ApprovalRequested { .. }))
            {
                assert_registered(&gate, &first_approval_from_batch(entries));
            }
            Ok(())
        }));
    }

    let mut allowed = allow.start(
        Arc::new(allow.runner(
            TestTool::immediate(ToolAction::Create {
                path: "/workspace/new".into(),
            }),
            gate.clone(),
        )),
        "shared",
        CancellationToken::new(),
    );
    let mut denied = deny.start(
        Arc::new(deny.runner(TestTool::modify(), gate.clone())),
        "shared",
        CancellationToken::new(),
    );
    let allow_request = allowed.approval().await;
    assert_eq!(
        project_snapshot(&allow.session, &allow.records().await)
            .unwrap()
            .pending_approval
            .as_ref(),
        Some(&allow_request)
    );
    assert!(gate.resolve(&allow_request.approval_id, ApprovalDecision::AllowOnce));
    let deny_request = denied.approval().await;
    let reason = Some("workspace is read-only".into());
    assert!(gate.resolve(
        &deny_request.approval_id,
        ApprovalDecision::Deny {
            reason: reason.clone()
        }
    ));
    let sequence = |request: &ApprovalRequest, session: &str| {
        assert_eq!(request.turn_id.as_str(), "shared");
        let seq = request
            .approval_id
            .as_str()
            .strip_prefix(&format!("{session}:shared:approval-"))
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(seq > 0);
        seq
    };
    assert_ne!(
        sequence(&allow_request, "allow"),
        sequence(&deny_request, "deny")
    );

    let allowed_events = allowed.complete(TurnOutcome::Completed).await;
    let denied_events = denied.complete(TurnOutcome::Completed).await;
    let allowed_journal = allow.assert_closed("shared", TurnOutcome::Completed).await;
    let denied_journal = deny.assert_closed("shared", TurnOutcome::Completed).await;
    assert_unregistered(&gate, &allow_request);
    assert_unregistered(&gate, &deny_request);
    assert_tool_results(&allowed_events, &[("first", Some(preview()), succeeded())]);
    assert!(matches!(allowed_journal.as_slice(), [
        JournalEntry::TurnStarted { .. }, JournalEntry::ToolCallProposed { .. },
        JournalEntry::ToolCallPrepared { item_id: prepared, preview, .. },
        JournalEntry::ApprovalRequested { turn_id, item_id: requested, approval_id: requested_id },
        JournalEntry::ApprovalResolved { approval_id, decision: ApprovalDecision::AllowOnce, .. },
        JournalEntry::ToolExecutionStarted { .. },
        JournalEntry::ToolExecutionFinished { outcome, .. }, JournalEntry::TurnFinished { .. }
    ] if turn_id == &allow_request.turn_id && prepared == &allow_request.item_id && requested == prepared
        && preview == &allow_request.preview && requested_id == &allow_request.approval_id
        && approval_id == requested_id && outcome == &succeeded()));

    let denied_outcome = ToolCallOutcome::Denied {
        reason: reason.clone(),
    };
    assert_tool_results(
        &denied_events,
        &[("first", Some(preview()), denied_outcome.clone())],
    );
    assert!(matches!(denied_journal.as_slice(), [
        JournalEntry::TurnStarted { .. }, JournalEntry::ToolCallProposed { .. },
        JournalEntry::ToolCallPrepared { item_id: prepared, preview, .. },
        JournalEntry::ApprovalRequested { turn_id, item_id: requested, approval_id: requested_id },
        JournalEntry::ApprovalResolved { approval_id, decision: ApprovalDecision::Deny { reason: recorded }, .. },
        JournalEntry::ToolExecutionFinished { outcome, .. }, JournalEntry::TurnFinished { .. }
    ] if turn_id == &deny_request.turn_id && prepared == &deny_request.item_id && requested == prepared
        && preview == &deny_request.preview && requested_id == &deny_request.approval_id
        && approval_id == requested_id && recorded == &reason && outcome == &denied_outcome));
    assert_eq!(deny.store.batches.lock().unwrap()[3], denied_journal[4..6]);
    assert!(
        matches!(deny.provider.requests.lock().unwrap()[1].messages.last(),
        Some(ChatMessage::ToolResult { tool_call_id, outcome, .. })
            if tool_call_id.as_str() == "first" && outcome == &denied_outcome)
    );
}

#[tokio::test]
async fn preparing_cancellation_never_requests_a_model_stream() {
    let fixture = Fixture::new("session", []).await;
    let runner = Arc::new(fixture.runner(TestTool::read(), Arc::new(YoloApproveGate)));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let events = fixture
        .start(runner, "turn", cancel)
        .complete(TurnOutcome::Cancelled)
        .await;
    assert!(matches!(
        events.as_slice(),
        [
            Event::TurnStarted { .. },
            Event::TurnPhaseChanged {
                phase: TurnPhase::Cancelling
            },
            Event::TurnFinished {
                outcome: TurnOutcome::Cancelled
            },
        ]
    ));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
    assert!(matches!(
        journal.as_slice(),
        [
            JournalEntry::TurnStarted { .. },
            JournalEntry::TurnFinished { .. }
        ]
    ));
}

#[tokio::test]
async fn streaming_cancellation_discards_partial_text_and_tool_proposals() {
    let (model_event_tx, model_event_rx) = mpsc::channel(2);
    model_event_tx.try_send(Ok(proposal("first"))).unwrap();
    model_event_tx
        .try_send(Ok(ModelEvent::TextDelta("partial".into())))
        .unwrap();
    let fixture = Fixture::new("session", [model_event_rx]).await;
    let runner = Arc::new(fixture.runner(TestTool::read(), Arc::new(YoloApproveGate)));
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, "turn", cancel.clone());
    assert!(
        matches!(turn.until(|event| matches!(event, Event::TextDelta { .. })).await,
        Event::TextDelta { delta, .. } if delta == "partial")
    );
    cancel.cancel();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::AssistantMessageCommitted { .. }))
    );
    assert!(model_event_tx.is_closed());
    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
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
    let fixture = Fixture::new(
        "session",
        [
            model_stream(
                [ModelEvent::TextDelta("checking".into()), proposal("first")],
                StopReason::ToolUse,
            ),
            model_event_rx,
        ],
    )
    .await;
    let turn_id = TurnId::from("turn");
    let runner = Arc::new(fixture.runner(TestTool::read(), Arc::new(YoloApproveGate)));
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, turn_id.as_str(), cancel.clone());
    turn.until(|event| matches!(event, Event::TextDelta { delta, .. } if delta == " draft"))
        .await;

    let mut projector = SnapshotProjector::new(&fixture.session);
    for event in &turn.events {
        projector.apply_event(Some(&turn_id), event);
    }
    assert_eq!(
        projector.snapshot().assistant_draft,
        Some(AssistantDraft {
            item_id: "turn:item-4".into(),
            text: "partial draft".into(),
        })
    );
    let retained_items = projector.snapshot().items.clone();
    assert!(
        matches!(&retained_items[1], Item::AssistantMessage { id, text, .. }
        if id.as_str() == "turn:item-2" && text == "checking")
    );
    assert_eq!(retained_items.len(), 3);
    let consumed = turn.events.len();
    cancel.cancel();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, Event::AssistantMessageCommitted { .. }))
            .count(),
        1
    );
    for event in &events[consumed..] {
        projector.apply_event(Some(&turn_id), event);
    }
    assert_eq!(projector.snapshot().assistant_draft, None);
    assert_eq!(projector.snapshot().items, retained_items);
    assert_eq!(
        projector.into_snapshot(),
        project_snapshot(&fixture.session, &fixture.records().await).unwrap()
    );
    fixture
        .assert_closed(turn_id.as_str(), TurnOutcome::Cancelled)
        .await;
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
        let fixture = Fixture::new("session", [tools(&["first", "second"])]).await;
        let runner = Arc::new(fixture.runner(
            TestTool::new(ToolMode::Prepare {
                cleanup: cleanup.clone(),
                result,
            }),
            Arc::new(YoloApproveGate),
        ));
        let events = cancel_while_cleaning(&fixture, runner, &cleanup, false).await;
        assert_tool_results(
            &events,
            &[
                ("first", None, first_outcome.clone()),
                ("second", None, ToolCallOutcome::CancelledBeforeExecution),
            ],
        );
        let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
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
    let fixture = Fixture::new(
        "session",
        [tools(&["first"]), model_stream([], StopReason::EndTurn)],
    )
    .await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = Arc::new(fixture.runner(
        TestTool::immediate(ToolAction::Read {
            path: "/outside/file".into(),
        }),
        gate.clone(),
    ));
    let mut turn = fixture.start(runner, "turn", CancellationToken::new());
    let request = turn.approval().await;
    assert_eq!(request.tool_call_id.as_str(), "first");
    assert!(
        !fixture
            .records()
            .await
            .iter()
            .any(|record| matches!(record.entry, JournalEntry::ToolExecutionStarted { .. }))
    );
    assert!(gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));
    let events = turn.complete(TurnOutcome::Completed).await;
    assert_tool_results(&events, &[("first", Some(request.preview), succeeded())]);
    fixture.assert_closed("turn", TurnOutcome::Completed).await;
}

#[tokio::test]
async fn awaiting_approval_cancellation_unregisters_and_closes_the_whole_batch() {
    let fixture = Fixture::new("session", [tools(&["first", "second", "third"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = Arc::new(fixture.runner(
        TestTool::immediate(ToolAction::Shell {
            cwd: "/workspace".into(),
            command: "pwd".into(),
        }),
        gate.clone(),
    ));
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, "turn", cancel.clone());
    let request = turn.approval().await;
    assert_registered(&gate, &request);
    assert_eq!(
        project_snapshot(&fixture.session, &fixture.records().await)
            .unwrap()
            .pending_approval,
        Some(request.clone())
    );
    cancel.cancel();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    assert_unregistered(&gate, &request);

    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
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

#[tokio::test]
async fn cancellation_during_denial_write_preserves_the_denial() {
    let fixture = Fixture::new("session", [tools(&["first", "second"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = Arc::new(fixture.runner(TestTool::modify(), gate.clone()));
    let cancel = CancellationToken::new();
    let cancel_on_write = cancel.clone();
    *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
        if matches!(
            entries.first(),
            Some(JournalEntry::ApprovalResolved {
                decision: ApprovalDecision::Deny { .. },
                ..
            })
        ) {
            cancel_on_write.cancel();
        }
        Ok(())
    }));

    let mut turn = fixture.start(runner, "turn", cancel);
    let request = turn.approval().await;
    let reason = Some("denied before cancellation".into());
    assert!(gate.resolve(
        &request.approval_id,
        ApprovalDecision::Deny {
            reason: reason.clone()
        }
    ));
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
    let batches = fixture.store.batches.lock().unwrap();
    let denied = ToolCallOutcome::Denied { reason };
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_eq!(
        &batches[3..],
        &[journal[5..7].to_vec(), journal[7..].to_vec()]
    );
    assert!(matches!(&journal[5..], [
        JournalEntry::ApprovalResolved { item_id, .. },
        JournalEntry::ToolExecutionFinished { item_id: denied_id, outcome: denied_outcome, .. },
        JournalEntry::ToolExecutionFinished { outcome: ToolCallOutcome::CancelledBeforeExecution, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Cancelled, .. }
    ] if item_id == &request.item_id && denied_id == item_id && denied_outcome == &denied));
    assert_tool_results(
        &events,
        &[
            ("first", Some(request.preview), denied),
            ("second", None, before),
        ],
    );
}

async fn start_entered_tool(
    fixture: &Fixture,
    runner: Arc<TurnRunner>,
    cleanup: &Cleanup,
) -> (ObservedTurn, CancellationToken) {
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, "turn", cancel.clone());
    tokio::select! {
        _ = cleanup.entered.notified() => {}
        result = &mut turn.task => panic!("turn ended before tool entered: {result:?}"),
    }
    (turn, cancel)
}

async fn cancel_while_cleaning(
    fixture: &Fixture,
    runner: Arc<TurnRunner>,
    cleanup: &Arc<Cleanup>,
    execution_started: bool,
) -> Vec<Event> {
    let (mut turn, cancel) = start_entered_tool(fixture, runner, cleanup).await;
    cancel.cancel();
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
        Ok(())
    }));
    cleanup.release.notify_one();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert!(cleanup.finished.load(Ordering::SeqCst));
    assert_cancelled(&events);
    events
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
        let fixture = Fixture::new(
            "session",
            [
                tools(&["first", "second", "third"]),
                model_stream(
                    [ModelEvent::TextDelta("next response".into())],
                    StopReason::EndTurn,
                ),
            ],
        )
        .await;
        let succeeds = result.is_ok();
        let runner = Arc::new(fixture.runner(
            TestTool::new(ToolMode::Execute {
                cleanup: cleanup.clone(),
                result,
            }),
            Arc::new(YoloApproveGate),
        ));
        let events = if succeeds {
            let (turn, cancel) = start_entered_tool(&fixture, runner.clone(), &cleanup).await;
            // 当前线程的两个通知之间没有让出执行权，工具返回和取消会一起就绪。
            cancel.cancel();
            cleanup.release.notify_one();
            let events = turn.complete(TurnOutcome::Cancelled).await;
            assert!(cleanup.finished.load(Ordering::SeqCst));
            assert_cancelled(&events);
            events
        } else {
            cancel_while_cleaning(&fixture, runner.clone(), &cleanup, true).await
        };
        let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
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
                ("first", Some(preview()), expected.clone()),
                ("second", None, before.clone()),
                ("third", None, before),
            ],
        );

        fixture
            .start(runner, "next", CancellationToken::new())
            .complete(TurnOutcome::Completed)
            .await;
        fixture.assert_closed("next", TurnOutcome::Completed).await;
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

struct CancellingGate(CancellationToken);

impl ApprovalGate for CancellingGate {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        self.0.cancel();
        Err(CoreError::Cancelled)
    }
}

#[tokio::test]
async fn cancellation_before_intent_commits_the_prepared_preview_with_the_result() {
    let fixture = Fixture::new("session", [tools(&["first", "second"])]).await;
    let cancel = CancellationToken::new();
    let gate = Arc::new(CancellingGate(cancel.clone()));
    let runner = Arc::new(fixture.runner(TestTool::modify(), gate));
    let events = fixture
        .start(runner, "turn", cancel)
        .complete(TurnOutcome::Cancelled)
        .await;
    assert_cancelled(&events);
    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone()],
        None,
        Some(preview()),
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(preview()), before.clone()),
            ("second", None, before),
        ],
    );
    assert!(!journal.iter().any(|entry| matches!(
        entry,
        JournalEntry::ApprovalRequested { .. } | JournalEntry::ToolExecutionStarted { .. }
    )));
}

#[tokio::test]
async fn invalid_history_finishes_the_started_turn_as_failed() {
    let fixture = Fixture::new("session", []).await;
    let runner = Arc::new(fixture.runner_with_context(
        TestTool::read(),
        Arc::new(YoloApproveGate),
        Arc::new(InvalidHistory),
    ));
    let events = fixture
        .start(runner, "turn", CancellationToken::new())
        .complete(TurnOutcome::Failed)
        .await;
    let journal = fixture.assert_closed("turn", TurnOutcome::Failed).await;
    assert_final_batch(&fixture, &journal, &[], Some("invalid_history"), None);
    assert!(matches!(events.as_slice(), [
        Event::TurnStarted { .. }, Event::ErrorRaised { error, .. }, Event::TurnFinished { .. }
    ] if error.code == "invalid_history"));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn approval_registration_failure_pairs_proposals_before_publishing_failure() {
    let fixture = Fixture::new(
        "session",
        [model_stream(
            [
                ModelEvent::TextDelta("checking".into()),
                proposal("first"),
                proposal("second"),
            ],
            StopReason::ToolUse,
        )],
    )
    .await;
    let runner = Arc::new(fixture.runner(TestTool::modify(), Arc::new(BrokenGate)));
    let events = fixture
        .start(runner, "turn", CancellationToken::new())
        .complete(TurnOutcome::Failed)
        .await;
    fixture.assert_projection(&"turn".into(), &events).await;
    let journal = fixture.assert_closed("turn", TurnOutcome::Failed).await;
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone()],
        Some("approval"),
        Some(preview()),
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(preview()), before.clone()),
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
async fn failed_approval_write_unregisters_without_publishing_uncommitted_events() {
    let fixture = Fixture::new("session", [tools(&["first"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let gate_check = gate.clone();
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
            return Err(CoreError::Store("injected write error".into()));
        }
        Ok(())
    }));
    let runner = Arc::new(fixture.runner(TestTool::modify(), gate.clone()));
    let mut turn = fixture.start(runner, "turn", CancellationToken::new());
    assert!(
        matches!(turn.task.await.unwrap(), Err(CoreError::Store(message)) if message == "injected write error")
    );
    let request = registered.lock().unwrap().take().expect("missing approval");
    assert_unregistered(&gate, &request);
    while let Some(event) = turn.event_rx.recv().await {
        assert!(!matches!(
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
        ));
    }
    assert_eq!(fixture.records().await.len(), 2);
}

#[tokio::test]
async fn failed_model_batch_write_does_not_publish_the_assistant_commit() {
    for stop_reason in [StopReason::EndTurn, StopReason::ToolUse] {
        let mut events = vec![ModelEvent::TextDelta("draft".into())];
        if stop_reason == StopReason::ToolUse {
            events.push(proposal("first"));
        }
        let fixture = Fixture::new("session", [model_stream(events, stop_reason)]).await;
        *fixture.store.check_append.lock().unwrap() = Some(Box::new(|entries| {
            if matches!(
                entries.first(),
                Some(JournalEntry::AssistantMessageCommitted { .. })
            ) {
                return Err(CoreError::Store("injected model batch write error".into()));
            }
            Ok(())
        }));
        let runner = Arc::new(fixture.runner(TestTool::read(), Arc::new(YoloApproveGate)));
        let mut turn = fixture.start(runner, "turn", CancellationToken::new());
        assert!(
            matches!(turn.task.await.unwrap(), Err(CoreError::Store(message))
            if message == "injected model batch write error")
        );
        let mut events = Vec::new();
        while let Some(event) = turn.event_rx.recv().await {
            events.push(event);
        }
        assert!(matches!(events.as_slice(), [
            Event::TurnStarted { .. },
            Event::TurnPhaseChanged { phase: TurnPhase::Streaming },
            Event::TextDelta { delta, .. }
        ] if delta == "draft"));
        let records = fixture.records().await;
        assert!(matches!(
            records.as_slice(),
            [JournalRecord {
                entry: JournalEntry::TurnStarted { .. },
                ..
            }]
        ));
    }
}
