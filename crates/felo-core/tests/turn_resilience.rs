use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, ChatMessage, ContextBuilder, ContextInput, CoreError, FullHistoryContextBuilder,
    InMemorySessionStore, InteractiveApprovalGate, JournalEntry, JournalRecord, ModelEvent,
    ModelProvider, ModelRequest, ModelStream, PendingApproval, PreparedToolCall, ProposedToolCall,
    ProviderError, Session, SessionStore, StaticToolProvider, StopReason, Tool, ToolContext,
    ToolError, ToolSpec, TurnRunner, YoloApproveGate,
    felo_protocol::{
        ApprovalDecision, ApprovalRequest, Event, FinishedTurn, SessionId, ToolCallOutcome,
        ToolCallStatus, ToolOutput, ToolPreview, TurnId, TurnOutcome, TurnPhase,
    },
    project_snapshot,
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
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            runner
                .run(&session_id, turn_id, "hello".into(), &tx, cancel)
                .await
        });
        ObservedTurn {
            task,
            rx,
            events: Vec::new(),
        }
    }

    async fn records(&self) -> Vec<JournalRecord> {
        self.store.load_journal(&self.session.id).await.unwrap()
    }

    async fn assert_closed(&self, id: &str, outcome: TurnOutcome) -> Vec<JournalEntry> {
        let records = self.records().await;
        let snapshot = project_snapshot(&self.session, &records);
        assert_eq!(snapshot.active_turn, None);
        assert_eq!(snapshot.pending_approval, None);
        assert_eq!(
            snapshot.last_turn,
            Some(FinishedTurn {
                id: id.into(),
                outcome
            })
        );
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
    rx: mpsc::UnboundedReceiver<Event>,
    events: Vec<Event>,
}

impl ObservedTurn {
    async fn until(&mut self, matches: impl Fn(&Event) -> bool) -> Event {
        while let Some(event) = self.rx.recv().await {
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
        while let Some(event) = self.rx.recv().await {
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
    let (tx, rx) = mpsc::channel(events.len());
    for event in events {
        tx.try_send(Ok(event)).unwrap();
    }
    rx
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
    Immediate {
        approval: bool,
    },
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

    fn immediate(approval: bool) -> Self {
        Self::new(ToolMode::Immediate { approval })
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
        _: &ToolContext,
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
        let approval = match mode {
            ToolMode::Immediate { approval } => approval,
            ToolMode::Prepare { cleanup, result } => {
                cleanup.after_cancel(cancel).await;
                result?;
                false
            }
            ToolMode::Execute { cleanup, result } => {
                return Ok(PreparedToolCall::new(
                    preview(),
                    false,
                    move |cancel| async move {
                        cleanup.after_cancel(cancel).await;
                        result?;
                        Ok(output())
                    },
                ));
            }
        };
        Ok(PreparedToolCall::new(preview(), approval, |_| async {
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
) {
    let batches = fixture.store.batches.lock().unwrap();
    let batch = batches.last().unwrap();
    assert_eq!(
        batch.len(),
        results.len() + usize::from(failure_code.is_some()) + 1
    );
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
    if let Some(code) = failure_code {
        assert!(
            matches!(&batch[results.len()], JournalEntry::ErrorRecorded { error, .. }
            if error.code == code)
        );
    }
    assert!(matches!(
        batch.last(),
        Some(JournalEntry::TurnFinished { .. })
    ));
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
            if matches!(entries, [JournalEntry::ApprovalRequested { .. }]) {
                assert!(gate.pending_count() > 0);
            }
            Ok(())
        }));
    }

    let mut allowed = allow.start(
        Arc::new(allow.runner(TestTool::immediate(true), gate.clone())),
        "shared",
        CancellationToken::new(),
    );
    let mut denied = deny.start(
        Arc::new(deny.runner(TestTool::immediate(true), gate.clone())),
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
    assert_eq!(gate.pending_count(), 0);
    assert_tool_results(&allowed_events, &[("first", Some(preview()), succeeded())]);
    assert!(matches!(allowed_journal.as_slice(), [
        JournalEntry::TurnStarted { .. }, JournalEntry::ToolCallProposed { .. },
        JournalEntry::ApprovalRequested { request },
        JournalEntry::ApprovalResolved { approval_id, decision: ApprovalDecision::AllowOnce, .. },
        JournalEntry::ToolExecutionStarted { .. },
        JournalEntry::ToolExecutionFinished { outcome, .. }, JournalEntry::TurnFinished { .. }
    ] if request == &allow_request && approval_id == &request.approval_id && outcome == &succeeded()));

    let denied_outcome = ToolCallOutcome::Denied {
        reason: reason.clone(),
    };
    assert_tool_results(
        &denied_events,
        &[("first", Some(preview()), denied_outcome.clone())],
    );
    assert!(matches!(denied_journal.as_slice(), [
        JournalEntry::TurnStarted { .. }, JournalEntry::ToolCallProposed { .. },
        JournalEntry::ApprovalRequested { request },
        JournalEntry::ApprovalResolved { approval_id, decision: ApprovalDecision::Deny { reason: recorded }, .. },
        JournalEntry::ToolExecutionFinished { outcome, .. }, JournalEntry::TurnFinished { .. }
    ] if request == &deny_request && approval_id == &request.approval_id && recorded == &reason && outcome == &denied_outcome));
    assert_eq!(deny.store.batches.lock().unwrap()[3], denied_journal[3..5]);
    assert!(
        matches!(deny.provider.requests.lock().unwrap()[1].messages.last(),
        Some(ChatMessage::ToolResult { tool_call_id, outcome, .. })
            if tool_call_id.as_str() == "first" && outcome == &denied_outcome)
    );
}

#[tokio::test]
async fn preparing_cancellation_never_requests_a_model_stream() {
    let fixture = Fixture::new("session", []).await;
    let runner = Arc::new(fixture.runner(TestTool::immediate(false), Arc::new(YoloApproveGate)));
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
    let (tx, rx) = mpsc::channel(2);
    tx.try_send(Ok(proposal("first"))).unwrap();
    tx.try_send(Ok(ModelEvent::TextDelta("partial".into())))
        .unwrap();
    let fixture = Fixture::new("session", [rx]).await;
    let runner = Arc::new(fixture.runner(TestTool::immediate(false), Arc::new(YoloApproveGate)));
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, "turn", cancel.clone());
    assert!(
        matches!(turn.until(|event| matches!(event, Event::TextDelta { .. })).await,
        Event::TextDelta { delta, .. } if delta == "partial")
    );
    cancel.cancel();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    assert!(tx.is_closed());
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
        );
    }
}

#[tokio::test]
async fn awaiting_approval_cancellation_unregisters_and_closes_the_whole_batch() {
    let fixture = Fixture::new("session", [tools(&["first", "second", "third"])]).await;
    let gate = Arc::new(InteractiveApprovalGate::new());
    let runner = Arc::new(fixture.runner(TestTool::immediate(true), gate.clone()));
    let cancel = CancellationToken::new();
    let mut turn = fixture.start(runner, "turn", cancel.clone());
    let request = turn.approval().await;
    assert_eq!(gate.pending_count(), 1);
    assert_eq!(
        project_snapshot(&fixture.session, &fixture.records().await).pending_approval,
        Some(request.clone())
    );
    cancel.cancel();
    let events = turn.complete(TurnOutcome::Cancelled).await;
    assert_cancelled(&events);
    assert_eq!(gate.pending_count(), 0);
    assert!(!gate.resolve(&request.approval_id, ApprovalDecision::AllowOnce));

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
    let runner = Arc::new(fixture.runner(TestTool::immediate(true), gate.clone()));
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
        &[journal[4..6].to_vec(), journal[6..].to_vec()]
    );
    assert!(matches!(&journal[4..], [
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

#[tokio::test]
async fn invalid_history_finishes_the_started_turn_as_failed() {
    let fixture = Fixture::new("session", []).await;
    let runner = Arc::new(fixture.runner_with_context(
        TestTool::immediate(false),
        Arc::new(YoloApproveGate),
        Arc::new(InvalidHistory),
    ));
    let events = fixture
        .start(runner, "turn", CancellationToken::new())
        .complete(TurnOutcome::Failed)
        .await;
    let journal = fixture.assert_closed("turn", TurnOutcome::Failed).await;
    assert_final_batch(&fixture, &journal, &[], Some("invalid_history"));
    assert!(matches!(events.as_slice(), [
        Event::TurnStarted { .. }, Event::ErrorRaised { error, .. }, Event::TurnFinished { .. }
    ] if error.code == "invalid_history"));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn approval_registration_failure_pairs_proposals_before_publishing_failure() {
    let fixture = Fixture::new("session", [tools(&["first", "second"])]).await;
    let runner = Arc::new(fixture.runner(TestTool::immediate(true), Arc::new(BrokenGate)));
    let events = fixture
        .start(runner, "turn", CancellationToken::new())
        .complete(TurnOutcome::Failed)
        .await;
    let journal = fixture.assert_closed("turn", TurnOutcome::Failed).await;
    let before = ToolCallOutcome::CancelledBeforeExecution;
    assert_final_batch(
        &fixture,
        &journal,
        &[before.clone(), before.clone()],
        Some("approval"),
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
    *fixture.store.check_append.lock().unwrap() = Some(Box::new(move |entries| {
        if matches!(entries, [JournalEntry::ApprovalRequested { .. }]) {
            assert_eq!(gate_check.pending_count(), 1);
            return Err(CoreError::Store("injected write error".into()));
        }
        Ok(())
    }));
    let runner = Arc::new(fixture.runner(TestTool::immediate(true), gate.clone()));
    let mut turn = fixture.start(runner, "turn", CancellationToken::new());
    assert!(
        matches!(turn.task.await.unwrap(), Err(CoreError::Store(message)) if message == "injected write error")
    );
    assert_eq!(gate.pending_count(), 0);
    while let Some(event) = turn.rx.recv().await {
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
