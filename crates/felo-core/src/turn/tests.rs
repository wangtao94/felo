use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use felo_protocol::{
    ApprovalDecision, ApprovalRequest, Event, InputSource, SessionId, ToolCallOutcome,
    ToolCallStatus, ToolOutput, ToolPreview, TurnId, TurnOutcome, TurnPhase,
};
use serde_json::{Value, json};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::timeout,
};

use super::{PendingTurnInput, SteerRequest, TurnRunner};
use crate::{
    ApprovalGate, ChatMessage, CoreError, FullHistoryContextBuilder, InMemorySessionStore,
    InteractiveApprovalGate, JournalEntry, JournalRecord, ModelEvent, ModelProvider, ModelRequest,
    ModelStream, PreparedToolCall, ProposedToolCall, ProviderError, Session, SessionStore,
    StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError, ToolSpec,
    YoloApprovalGate,
};
use tokio_util::sync::CancellationToken;

const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct TestProvider {
    streams: Mutex<VecDeque<ModelStream>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelProvider for TestProvider {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "test"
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
        let (steer_tx, mut steer_rx) = mpsc::unbounded_channel::<SteerRequest>();
        tokio::spawn(async move {
            while let Some(request) = steer_rx.recv().await {
                let _ = request.reply_tx.send(Vec::new());
            }
        });
        TurnRunner::new(
            self.provider.clone(),
            self.store.clone(),
            Arc::new(FullHistoryContextBuilder),
            gate,
            Arc::new(StaticToolProvider::from_tools([
                Arc::new(tool) as Arc<dyn Tool>
            ])),
            steer_tx,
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
                    vec![PendingTurnInput {
                        input_id: None,
                        source: InputSource::User,
                        text: "hello".into(),
                    }],
                    &|event| {
                        let _ = event_tx.send(event);
                    },
                    cancel,
                    Arc::from([]),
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

    async fn assert_closed(&self, id: &str, outcome: TurnOutcome) -> Vec<JournalEntry> {
        let entries: Vec<_> = self
            .records()
            .await
            .into_iter()
            .map(|record| record.entry)
            .collect();
        assert_eq!(
            entries.last(),
            Some(&JournalEntry::TurnFinished {
                turn_id: id.into(),
                outcome
            })
        );
        entries
    }
}

struct ObservedTurn {
    task: JoinHandle<Result<TurnOutcome, CoreError>>,
    event_rx: mpsc::UnboundedReceiver<Event>,
    events: Vec<Event>,
}

impl ObservedTurn {
    async fn until(&mut self, matches: impl Fn(&Event) -> bool) -> Event {
        while let Some(event) = timeout(DEADLINE, self.event_rx.recv()).await.unwrap() {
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
        assert_eq!(
            timeout(DEADLINE, self.task)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            expected
        );
        while let Some(event) = timeout(DEADLINE, self.event_rx.recv()).await.unwrap() {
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

enum TestTool {
    Immediate(ToolAction),
    Racing(Arc<Notify>, Arc<Notify>),
}

impl TestTool {
    fn read() -> Self {
        Self::Immediate(ToolAction::Read {
            path: "/workspace/file".into(),
        })
    }

    fn modify() -> Self {
        Self::Immediate(ToolAction::Modify {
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
            description: "Test tool".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        _: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        assert_eq!(args, json!("first"));
        match self {
            Self::Immediate(action) => Ok(PreparedToolCall::new(
                preview(),
                action.clone(),
                |_| async { Ok(output()) },
            )),
            Self::Racing(entered, release) => {
                let entered = entered.clone();
                let release = release.clone();
                Ok(PreparedToolCall::new(
                    preview(),
                    ToolAction::Read {
                        path: ctx.workspace_root.join("file"),
                    },
                    |cancel| async move {
                        entered.notify_one();
                        cancel.cancelled().await;
                        release.notified().await;
                        Ok(output())
                    },
                ))
            }
        }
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

fn assert_final_batch(fixture: &Fixture, journal: &[JournalEntry], results: &[ToolCallOutcome]) {
    let batches = fixture.store.batches.lock().unwrap();
    let batch = batches.last().unwrap();
    assert_eq!(batch.len(), results.len() + 1);
    assert_eq!(batch, &journal[journal.len() - batch.len()..]);
    let proposals = journal.iter().filter_map(|entry| match entry {
        JournalEntry::ToolCallProposed { item_id, .. } => Some(item_id),
        _ => None,
    });
    for ((entry, expected), proposed) in batch.iter().zip(results).zip(proposals) {
        assert!(
            matches!(entry, JournalEntry::ToolExecutionFinished { item_id, outcome, .. }
            if item_id == proposed && outcome == expected),
            "{entry:?}"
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
            TestTool::Immediate(ToolAction::Create {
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
    let runner = Arc::new(fixture.runner(TestTool::read(), Arc::new(YoloApprovalGate)));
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

#[tokio::test]
async fn simultaneous_tool_completion_and_cancellation_preserves_success() {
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
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let runner = Arc::new(fixture.runner(
        TestTool::Racing(entered.clone(), release.clone()),
        Arc::new(YoloApprovalGate),
    ));
    let cancel = CancellationToken::new();
    let turn = fixture.start(runner.clone(), "turn", cancel.clone());
    timeout(DEADLINE, entered.notified()).await.unwrap();
    // On the current-thread runtime both branches become ready before the runner can poll.
    cancel.cancel();
    release.notify_one();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    let journal = fixture.assert_closed("turn", TurnOutcome::Cancelled).await;
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[succeeded(), before.clone(), before.clone()],
    );
    assert_tool_results(
        &events,
        &[
            ("first", Some(preview()), succeeded()),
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
            .any(
                |message| matches!(message, ChatMessage::ToolResult { tool_call_id, outcome, .. }
            if tool_call_id.as_str() == "first" && outcome == &succeeded())
            )
    );
}

#[tokio::test]
async fn unknown_session_returns_core_error_without_events() {
    let fixture = Fixture::new("session", []).await;
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let missing = "missing".into();
    let result = fixture
        .runner(TestTool::read(), Arc::new(YoloApprovalGate))
        .run(
            &missing,
            "turn".into(),
            vec![PendingTurnInput {
                input_id: None,
                source: InputSource::User,
                text: "hello".into(),
            }],
            &|event| event_tx.send(event).unwrap(),
            CancellationToken::new(),
            Arc::from([]),
        )
        .await;
    assert!(matches!(result, Err(CoreError::SessionNotFound(id)) if id == missing));
    assert_eq!(event_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
    assert!(
        fixture
            .store
            .load_journal(&fixture.session.id)
            .await
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
async fn journal_write_failures_return_the_store_error_from_run() {
    for (gate_write, reason) in [
        (true, StopReason::ToolUse),
        (false, StopReason::ToolUse),
        (false, StopReason::EndTurn),
    ] {
        let events = [ModelEvent::TextDelta("draft".into())]
            .into_iter()
            .chain((reason == StopReason::ToolUse).then(|| proposal("first")));
        let fixture = Fixture::new("session", [model_stream(events, reason)]).await;
        let expected = if gate_write {
            "injected write error"
        } else {
            "injected model batch write error"
        };
        *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
            let fail = if gate_write {
                matches!(
                    entries,
                    [
                        JournalEntry::ToolCallPrepared { .. },
                        JournalEntry::ApprovalRequested { .. }
                    ]
                )
            } else {
                matches!(
                    entries.first(),
                    Some(JournalEntry::AssistantMessageCommitted { .. })
                )
            };
            if fail {
                return Err(CoreError::Store(expected.into()));
            }
            Ok(())
        }));
        let runner = Arc::new(fixture.runner(TestTool::modify(), Arc::new(YoloApprovalGate)));
        let turn = fixture.start(runner, "turn", CancellationToken::new());
        assert!(
            matches!(timeout(DEADLINE, turn.task).await.unwrap().unwrap(),
            Err(CoreError::Store(message)) if message == expected)
        );
    }
}
