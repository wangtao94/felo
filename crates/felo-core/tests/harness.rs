use std::{
    future::{Future, poll_fn},
    sync::Arc,
    task::Poll,
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ChatMessage, CoreError, EventReceiver, EventRecvError, Harness, InMemorySessionStore,
    JournalEntry, JournalRecord, ModelEvent, ModelProvider, ModelProviderRouter, ModelRequest,
    ModelStream, PreparedToolCall, ProposedToolCall, ProviderError, Session, SessionStore,
    SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason, Tool, ToolAction, ToolContext,
    ToolError, ToolSpec,
};
use felo_protocol::{
    ActiveTurn, ApprovalDecision, ApprovalId, AssistantBlock, Command, CommittedInput, Event,
    EventEnvelope, FinishedTurn, InputId, InputMode, InputSource, Item, SessionId, SessionSnapshot,
    TokenUsage, ToolCallOutcome, ToolCallStatus, ToolOutput, ToolPreview, TurnId, TurnOutcome,
    TurnPhase,
};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    task::yield_now,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

fn text_block(text: &str) -> AssistantBlock {
    AssistantBlock::Text { text: text.into() }
}

const DEADLINE: Duration = Duration::from_secs(5);

enum ModelReply {
    Stream(ModelStream),
    Fail,
    Panic,
}

struct ModelCall {
    request: ModelRequest,
    reply_tx: oneshot::Sender<ModelReply>,
    cancel: CancellationToken,
}

impl ModelCall {
    fn stream(self) -> mpsc::Sender<Result<ModelEvent, ProviderError>> {
        let (model_event_tx, model_event_rx) = mpsc::channel(4);
        assert!(
            self.reply_tx
                .send(ModelReply::Stream(model_event_rx))
                .is_ok()
        );
        model_event_tx
    }
}

struct TestProvider {
    name: &'static str,
    model_call_tx: mpsc::UnboundedSender<ModelCall>,
}

#[async_trait]
impl ModelProvider for TestProvider {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == self.name
    }

    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.model_call_tx
            .send(ModelCall {
                request,
                reply_tx,
                cancel: cancel.clone(),
            })
            .unwrap();
        let reply = tokio::select! {
            _ = cancel.cancelled() => return Err(ProviderError::Network("cancelled".into())),
            reply = reply_rx => reply.unwrap(),
        };
        match reply {
            ModelReply::Stream(stream) => Ok(stream),
            ModelReply::Fail => Err(ProviderError::Network("模拟连接失败".into())),
            ModelReply::Panic => panic!("模拟 Provider panic"),
        }
    }
}

struct PanicOnUsageStore(Arc<InMemorySessionStore>);

#[async_trait]
impl SessionStore for PanicOnUsageStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        self.0.create_session(session).await
    }

    async fn get_session(&self, id: &SessionId) -> Result<Session, CoreError> {
        self.0.get_session(id).await
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.0.list_sessions().await
    }

    async fn update_session_model(
        &self,
        id: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        self.0.update_session_model(id, provider, model).await
    }

    async fn append_entries(
        &self,
        id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        // The channel separates the stream producer from the turn task. Use a usage event to inject a panic in the consumer.
        assert!(
            !entries
                .iter()
                .any(|entry| matches!(entry, JournalEntry::UsageRecorded { .. })),
            "模拟消费模型流时回合任务 panic"
        );
        self.0.append_entries(id, entries).await
    }

    async fn load_journal(&self, id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.0.load_journal(id).await
    }
}

struct TestTool {
    cleanup_started_tx: Option<mpsc::UnboundedSender<oneshot::Sender<()>>>,
}

#[async_trait]
impl Tool for TestTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "test_tool".into(),
            description: String::new(),
            input_schema: json!({ "type": "object" }),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        if args["hold"] == true {
            cancel.cancelled().await;
            return Err(ToolError::Cancelled);
        }
        let cleanup_started_tx = self.cleanup_started_tx.clone();
        let path = ctx.workspace_root.join("test");
        let action = if cleanup_started_tx.is_some() {
            ToolAction::Read { path }
        } else {
            ToolAction::Modify { path }
        };
        Ok(PreparedToolCall::new(
            ToolPreview {
                summary: "测试工具".into(),
                detail: None,
                cwd: None,
                file_path: None,
            },
            action,
            move |cancel| async move {
                if let Some(cleanup_started_tx) = cleanup_started_tx {
                    cancel.cancelled().await;
                    let (cleanup_release_tx, cleanup_release_rx) = oneshot::channel();
                    cleanup_started_tx.send(cleanup_release_tx).unwrap();
                    cleanup_release_rx.await.unwrap();
                    return Err(ToolError::Cancelled);
                }
                Ok(ToolOutput {
                    content: "approved".into(),
                    truncated: false,
                    original_bytes: None,
                })
            },
        ))
    }
}

struct Fixture<S = InMemorySessionStore> {
    handle: Harness,
    store: Arc<S>,
    model_call_rx: mpsc::UnboundedReceiver<ModelCall>,
}

impl Fixture {
    fn new(tool: Option<TestTool>) -> Self {
        let store = Arc::new(InMemorySessionStore::new());
        Self::with_store(tool, store.clone(), store)
    }
}

impl<S: SessionStore> Fixture<S> {
    fn with_store(
        tool: Option<TestTool>,
        store: Arc<S>,
        harness_store: Arc<dyn SessionStore>,
    ) -> Self {
        let (model_call_tx, model_call_rx) = mpsc::unbounded_channel();
        let provider = Arc::new(TestProvider {
            name: "harness-test",
            model_call_tx,
        });
        let mut builder = Harness::builder(provider, harness_store);
        if let Some(tool) = tool {
            let mut tools = StaticToolProvider::new();
            tools.register(Arc::new(tool));
            builder = builder.tools(Arc::new(tools));
        }
        Self {
            handle: builder.spawn(&Handle::current()),
            store,
            model_call_rx,
        }
    }

    async fn session(&self, model: &str) -> SessionId {
        self.handle
            .create_session("/workspace", "harness-test", model)
            .await
            .unwrap()
            .id
    }

    async fn model_call(&mut self, model: &str, text: &str) -> ModelCall {
        let call = timeout(DEADLINE, self.model_call_rx.recv())
            .await
            .expect("模型请求超时")
            .unwrap();
        assert_eq!(call.request.model, model);
        assert_eq!(
            call.request
                .messages
                .iter()
                .rev()
                .find(|message| matches!(message, ChatMessage::User { .. })),
            Some(&ChatMessage::User { text: text.into() })
        );
        call
    }

    async fn find_entry<T>(
        &self,
        session_id: &SessionId,
        mut find: impl FnMut(JournalEntry) -> Option<T>,
    ) -> T {
        timeout(DEADLINE, async {
            loop {
                let records = self.store.load_journal(session_id).await.unwrap();
                if let Some(value) = records
                    .into_iter()
                    .rev()
                    .find_map(|record| find(record.entry))
                {
                    return value;
                }
                yield_now().await;
            }
        })
        .await
        .expect("等待账本记录超时")
    }

    async fn started_turn(&self, session_id: &SessionId) -> TurnId {
        self.find_entry(session_id, |entry| match entry {
            JournalEntry::TurnStarted { turn_id, .. } => Some(turn_id),
            _ => None,
        })
        .await
    }

    async fn outcome(&self, session_id: &SessionId, expected_turn: &TurnId) -> TurnOutcome {
        self.find_entry(session_id, |entry| match entry {
            JournalEntry::TurnFinished { turn_id, outcome } if turn_id == *expected_turn => {
                Some(outcome)
            }
            _ => None,
        })
        .await
    }
}

fn submit(session_id: &SessionId, text: &str) -> Command {
    submit_mode(session_id, text, InputMode::Followup)
}

fn submit_mode(session_id: &SessionId, text: &str, mode: InputMode) -> Command {
    Command::Submit {
        command_id: text.into(),
        session_id: session_id.clone(),
        mode,
        text: text.into(),
    }
}

fn set_mode(session_id: &SessionId, input_id: &InputId, mode: InputMode) -> Command {
    Command::SetInputMode {
        command_id: "set-mode".into(),
        session_id: session_id.clone(),
        input_id: input_id.clone(),
        mode,
    }
}

fn update_model(session_id: &SessionId, provider: &str, model: &str) -> Command {
    Command::UpdateSessionModel {
        command_id: "update-model".into(),
        session_id: session_id.clone(),
        provider: provider.into(),
        model: model.into(),
    }
}

fn cancel(session_id: &SessionId, turn_id: &TurnId) -> Command {
    Command::Cancel {
        command_id: "cancel".into(),
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
    }
}

fn open(session_id: &SessionId) -> Command {
    Command::OpenSession {
        command_id: "open".into(),
        session_id: session_id.clone(),
    }
}

fn allow(approval_id: ApprovalId) -> Command {
    Command::ResolveApproval {
        command_id: "allow".into(),
        approval_id,
        decision: ApprovalDecision::AllowOnce,
    }
}

fn end_stream(model_event_tx: mpsc::Sender<Result<ModelEvent, ProviderError>>) {
    model_event_tx
        .try_send(Ok(ModelEvent::Done {
            stop_reason: StopReason::EndTurn,
        }))
        .unwrap();
}

fn propose_tool(model_event_tx: mpsc::Sender<Result<ModelEvent, ProviderError>>) {
    model_event_tx
        .try_send(Ok(ModelEvent::ToolCallComplete(ProposedToolCall {
            id: "call".into(),
            name: "test_tool".into(),
            arguments: json!({}),
        })))
        .unwrap();
    model_event_tx
        .try_send(Ok(ModelEvent::Done {
            stop_reason: StopReason::ToolUse,
        }))
        .unwrap();
}

async fn assert_pending<F: Future>(mut future: std::pin::Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

async fn next_event(receiver: &mut EventReceiver) -> EventEnvelope {
    timeout(DEADLINE, receiver.recv()).await.unwrap().unwrap()
}

async fn turn_events(receiver: &mut EventReceiver) -> Vec<EventEnvelope> {
    timeout(DEADLINE, async {
        let mut events = Vec::new();
        loop {
            let event = receiver.recv().await.unwrap();
            let finished = matches!(event.payload, Event::TurnFinished { .. });
            events.push(event);
            if finished {
                return events;
            }
        }
    })
    .await
    .expect("等待回合终态事件超时")
}

#[tokio::test]
async fn creates_lists_and_opens_sessions() {
    let fixture = Fixture::new(None);
    assert!(fixture.handle.list_sessions().await.unwrap().is_empty());
    let first = fixture
        .handle
        .create_session("/one", "harness-test", "model-a")
        .await
        .unwrap();
    let second = fixture
        .handle
        .create_session("/two", "harness-test", "model-b")
        .await
        .unwrap();
    assert_ne!(first.id, second.id);
    assert_eq!(first.workspace_path, "/one");
    assert_eq!(first.model, "model-a");
    assert_eq!(first.provider, "harness-test");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    assert!(first.created_at_ms > 0);
    assert!(first.created_at_ms as u128 <= now_ms);
    assert_eq!(first.created_at_ms, first.updated_at_ms);
    let sessions = fixture.handle.list_sessions().await.unwrap();
    assert_eq!(sessions.len(), 2);
    assert!(sessions.contains(&first) && sessions.contains(&second));

    fixture.handle.send(open(&first.id)).await.unwrap();
    let missing = SessionId::from("missing");
    assert!(
        matches!(fixture.handle.send(open(&missing)).await, Err(CoreError::SessionNotFound(id)) if id == missing)
    );
    assert!(
        matches!(fixture.handle.send(submit(&missing, "missing")).await, Err(CoreError::SessionNotFound(id)) if id == missing)
    );
    assert!(
        matches!(fixture.handle.subscribe(&missing).await, Err(CoreError::SessionNotFound(id)) if id == missing)
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_switch_updates_subscribers_and_routes_the_next_turn() {
    let (original_tx, mut original_calls) = mpsc::unbounded_channel();
    let (switched_tx, mut switched_calls) = mpsc::unbounded_channel();
    let router = ModelProviderRouter::new()
        .with_provider(
            "original",
            Arc::new(TestProvider {
                name: "original",
                model_call_tx: original_tx,
            }),
        )
        .with_provider(
            "switched",
            Arc::new(TestProvider {
                name: "switched",
                model_call_tx: switched_tx,
            }),
        );
    let handle = Harness::builder(Arc::new(router), Arc::new(InMemorySessionStore::new()))
        .spawn(&Handle::current());
    let session = handle
        .create_session("/workspace", "original", "old-model")
        .await
        .unwrap();
    let (initial, mut events) = handle.subscribe(&session.id).await.unwrap();

    handle
        .send(update_model(&session.id, "switched", "new-model"))
        .await
        .unwrap();
    let update = next_event(&mut events).await;
    assert_eq!(
        update,
        EventEnvelope {
            session_id: session.id.clone(),
            turn_id: None,
            stream_epoch: initial.stream_epoch,
            event_seq: initial.last_event_seq + 1,
            payload: Event::SessionModelUpdated {
                provider: "switched".into(),
                model: "new-model".into(),
            },
        }
    );
    let (snapshot, _) = handle.subscribe(&session.id).await.unwrap();
    assert_eq!(snapshot.provider, "switched");
    assert_eq!(snapshot.model, "new-model");
    assert_eq!(snapshot.stream_epoch, update.stream_epoch);
    assert_eq!(snapshot.last_event_seq, update.event_seq);

    handle.send(submit(&session.id, "Next turn")).await.unwrap();
    let call = timeout(DEADLINE, switched_calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(call.request.provider, "switched");
    assert_eq!(call.request.model, "new-model");
    end_stream(call.stream());
    let turn = turn_events(&mut events).await;
    for (offset, event) in (1..).zip(&turn) {
        assert!(event.turn_id.is_some());
        assert_eq!(event.stream_epoch, update.stream_epoch);
        assert_eq!(event.event_seq, update.event_seq + offset);
    }
    assert_eq!(
        turn.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed,
        }
    );
    assert_eq!(
        original_calls.try_recv().err(),
        Some(mpsc::error::TryRecvError::Empty)
    );
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_switch_rejects_unregistered_missing_and_busy_sessions() {
    let mut fixture = Fixture::new(None);
    let session_id = fixture.session("old-model").await;
    let (initial, mut events) = fixture.handle.subscribe(&session_id).await.unwrap();
    let stored = fixture.store.get_session(&session_id).await.unwrap();
    assert!(matches!(
        fixture.handle.send(update_model(&session_id, "unregistered", "new-model")).await,
        Err(CoreError::UnsupportedProvider { session_id: Some(id), provider })
            if id == session_id && provider == "unregistered"
    ));
    let missing = SessionId::from("missing");
    assert!(matches!(
        fixture.handle.send(update_model(&missing, "harness-test", "new-model")).await,
        Err(CoreError::SessionNotFound(id)) if id == missing
    ));
    assert_eq!(
        fixture.store.get_session(&session_id).await.unwrap(),
        stored
    );
    assert_eq!(
        fixture.handle.subscribe(&session_id).await.unwrap().0,
        initial
    );

    fixture
        .handle
        .send(submit(&session_id, "Keep this turn active"))
        .await
        .unwrap();
    let call = fixture
        .model_call("old-model", "Keep this turn active")
        .await;
    assert!(matches!(
        next_event(&mut events).await.payload,
        Event::TurnStarted { .. }
    ));
    let active = fixture.handle.subscribe(&session_id).await.unwrap().0;
    let stored = fixture.store.get_session(&session_id).await.unwrap();
    assert!(active.active_turn.is_some());
    assert!(matches!(
        fixture.handle.send(update_model(&session_id, "harness-test", "new-model")).await,
        Err(CoreError::SessionBusy(id)) if id == session_id
    ));
    assert_eq!(
        fixture.store.get_session(&session_id).await.unwrap(),
        stored
    );
    assert_eq!(
        fixture.handle.subscribe(&session_id).await.unwrap().0,
        active
    );
    end_stream(call.stream());
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed,
        }
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn model_switch_reopens_a_persisted_session_with_an_unregistered_old_provider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");
    let session_id = SessionId::from("persisted");
    SqliteSessionStore::new(SqliteDb::open(&path).unwrap())
        .create_session(Session {
            id: session_id.clone(),
            workspace_path: dir.path().to_str().unwrap().into(),
            provider: "retired-provider".into(),
            model: "old-model".into(),
            created_at_ms: 1,
            updated_at_ms: 1,
        })
        .await
        .unwrap();
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let mut fixture = Fixture::with_store(None, store.clone(), store);
    fixture
        .handle
        .send(update_model(&session_id, "harness-test", "new-model"))
        .await
        .unwrap();
    let (snapshot, mut events) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert_eq!(snapshot.provider, "harness-test");
    assert_eq!(snapshot.model, "new-model");
    assert_eq!(snapshot.last_event_seq, 0);

    fixture
        .handle
        .send(submit(&session_id, "Resume"))
        .await
        .unwrap();
    let call = fixture.model_call("new-model", "Resume").await;
    assert_eq!(call.request.provider, "harness-test");
    end_stream(call.stream());
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed,
        }
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn midstream_subscriptions_join_the_draft_and_discard_it_on_cancel() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    let (initial, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!((initial.stream_epoch, initial.last_event_seq), (1, 0));
    fixture
        .handle
        .send(submit(&session, "cancel me"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "cancel me").await.stream();
    stream
        .send(Ok(ModelEvent::TextDelta("first".into())))
        .await
        .unwrap();

    let started = next_event(&mut events).await;
    assert!(matches!(started.payload, Event::TurnStarted { .. }));
    let turn_id = started.turn_id.unwrap();
    assert_eq!(
        next_event(&mut events).await.payload,
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming
        }
    );
    let first = next_event(&mut events).await;
    let Event::TextDelta { item_id, delta } = &first.payload else {
        panic!("期望收到正文增量");
    };
    assert_eq!(delta, "first");

    let (mid, mut mid_events) = fixture.handle.subscribe(&session).await.unwrap();
    let draft = mid.assistant_draft.unwrap();
    assert_eq!(&draft.item_id, item_id);
    assert_eq!(draft.blocks, [text_block("first")]);
    assert_eq!(mid.active_turn.unwrap().phase, TurnPhase::Streaming);
    assert_eq!((mid.stream_epoch, mid.last_event_seq), (1, first.event_seq));
    stream
        .send(Ok(ModelEvent::TextDelta(" second".into())))
        .await
        .unwrap();
    let second = next_event(&mut mid_events).await;
    assert_eq!(second.event_seq, mid.last_event_seq + 1);
    assert_eq!(
        second.payload,
        Event::TextDelta {
            item_id: draft.item_id,
            delta: " second".into()
        }
    );
    let (joined, _) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(
        joined.assistant_draft.unwrap().blocks,
        [text_block("first second")]
    );

    fixture
        .handle
        .send(cancel(&session, &turn_id))
        .await
        .unwrap();
    let tail = turn_events(&mut mid_events).await;
    assert_eq!(
        tail.iter().map(|event| &event.payload).collect::<Vec<_>>(),
        [
            &Event::QueuePausedChanged { paused: true },
            &Event::TurnPhaseChanged {
                phase: TurnPhase::Cancelling
            },
            &Event::TurnFinished {
                outcome: TurnOutcome::Cancelled
            },
        ]
    );
    let (finished, _) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(finished.last_event_seq, tail.last().unwrap().event_seq);
    assert_eq!(finished.last_turn.unwrap().outcome, TurnOutcome::Cancelled);
    assert!(finished.active_turn.is_none());
    assert!(finished.queue_paused);
    assert!(finished.assistant_draft.is_none());
    assert!(matches!(
        finished.items.as_slice(),
        [Item::UserMessage { .. }]
    ));
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn racing_subscriptions_each_receive_the_suffix_above_the_snapshot_watermark() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    let (_, mut baseline) = fixture.handle.subscribe(&session).await.unwrap();
    fixture.handle.send(submit(&session, "race")).await.unwrap();
    let stream = fixture.model_call("a", "race").await.stream();

    let subscribe_while_streaming = async {
        let mut subscriptions = Vec::new();
        for _ in 0..8 {
            subscriptions.push(fixture.handle.subscribe(&session).await.unwrap());
            yield_now().await;
        }
        subscriptions
    };
    let send_deltas = async {
        for _ in 0..16 {
            stream
                .send(Ok(ModelEvent::TextDelta("x".into())))
                .await
                .unwrap();
            yield_now().await;
        }
    };
    let (subscriptions, ()) = tokio::join!(subscribe_while_streaming, send_deltas);
    end_stream(stream);
    let all = turn_events(&mut baseline).await;
    for (snapshot, mut receiver) in subscriptions {
        assert_eq!(snapshot.stream_epoch, 1);
        let (prefix, suffix) = all.split_at(snapshot.last_event_seq as usize);
        let expected_prefix = prefix
            .iter()
            .filter_map(|event| match &event.payload {
                Event::TextDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect::<String>();
        assert_eq!(
            snapshot
                .assistant_draft
                .as_ref()
                .map_or(&[][..], |draft| draft.blocks.as_slice()),
            (!expected_prefix.is_empty())
                .then(|| text_block(&expected_prefix))
                .as_slice()
        );
        assert_eq!(turn_events(&mut receiver).await, suffix);
    }
    for (index, event) in all.iter().enumerate() {
        assert_eq!(event.event_seq, index as u64 + 1);
        assert_eq!(event.stream_epoch, 1);
    }
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn lagged_receiver_resubscribes_with_a_current_snapshot() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    let (_, mut slow) = fixture.handle.subscribe(&session).await.unwrap();
    let (_, mut fast) = fixture.handle.subscribe(&session).await.unwrap();
    fixture
        .handle
        .send(submit(&session, "long response"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "long response").await.stream();
    assert!(matches!(
        next_event(&mut fast).await.payload,
        Event::TurnStarted { .. }
    ));
    assert_eq!(
        next_event(&mut fast).await.payload,
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming
        }
    );
    for _ in 0..128 {
        stream
            .send(Ok(ModelEvent::TextDelta("x".into())))
            .await
            .unwrap();
        assert!(matches!(
            next_event(&mut fast).await.payload,
            Event::TextDelta { .. }
        ));
    }
    assert!(matches!(slow.recv().await, Err(EventRecvError::Lagged(skipped)) if skipped > 0));
    let (snapshot, mut resumed) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(snapshot.stream_epoch, 1);
    assert_eq!(
        snapshot.assistant_draft.unwrap().blocks,
        [text_block(&"x".repeat(128))]
    );
    end_stream(stream);
    let tail = turn_events(&mut resumed).await;
    assert_eq!(tail[0].event_seq, snapshot.last_event_seq + 1);
    assert_eq!(tail, turn_events(&mut fast).await);
    assert!(
        matches!(&tail[0].payload, Event::AssistantMessageCommitted { blocks, .. } if blocks == &[text_block(&"x".repeat(128))])
    );
    fixture.handle.shutdown().await.unwrap();
    assert_eq!(resumed.recv().await, Err(EventRecvError::Closed));
}

#[tokio::test]
async fn idle_cap_only_evicts_unsubscribed_sessions_without_a_running_task() {
    let mut fixture = Fixture::new(None);
    let pinned = fixture.session("pinned").await;
    let (pinned_before, _pinned_events) = fixture.handle.subscribe(&pinned).await.unwrap();
    let running = fixture.session("running").await;
    fixture
        .handle
        .send(submit(&running, "in progress"))
        .await
        .unwrap();
    let running_stream = fixture.model_call("running", "in progress").await.stream();

    let mut idle = Vec::new();
    for _ in 0..32 {
        let session = fixture.session("idle").await;
        fixture
            .store
            .append_entries(
                &session,
                vec![
                    JournalEntry::TurnStarted {
                        turn_id: "prior".into(),
                        inputs: vec![CommittedInput {
                            input_id: None,
                            item_id: "user".into(),
                            source: InputSource::User,
                            text: "persisted".into(),
                        }],
                    },
                    JournalEntry::TurnFinished {
                        turn_id: "prior".into(),
                        outcome: TurnOutcome::Completed,
                    },
                ],
            )
            .await
            .unwrap();
        let (snapshot, _) = fixture.handle.subscribe(&session).await.unwrap();
        assert_eq!((snapshot.stream_epoch, snapshot.last_event_seq), (1, 0));
        assert_eq!(
            snapshot.items,
            [Item::UserMessage {
                id: "user".into(),
                text: "persisted".into(),
            }]
        );
        assert_eq!(
            snapshot.last_turn,
            Some(FinishedTurn {
                id: "prior".into(),
                outcome: TurnOutcome::Completed,
            })
        );
        idle.push((session, snapshot));
    }
    fixture.handle.send(open(&pinned)).await.unwrap();
    assert_eq!(
        fixture.handle.subscribe(&pinned).await.unwrap().0,
        pinned_before
    );
    let (running_snapshot, mut running_events) = fixture.handle.subscribe(&running).await.unwrap();
    assert_eq!(running_snapshot.stream_epoch, 1);
    fixture
        .handle
        .send(submit(&running, "second"))
        .await
        .unwrap();

    let mut rebuilt = 0;
    for (session_id, mut expected) in idle {
        let (snapshot, _) = fixture.handle.subscribe(&session_id).await.unwrap();
        if snapshot.stream_epoch == 2 {
            rebuilt += 1;
            expected.stream_epoch = 2;
        }
        assert_eq!(snapshot, expected);
    }
    assert!(rebuilt >= 16);
    end_stream(running_stream);
    let first_turn_last = turn_events(&mut running_events).await.pop().unwrap();
    assert_eq!(first_turn_last.stream_epoch, 1);
    assert!(matches!(
        first_turn_last.payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    ));
    // A new turn in the same mounted session keeps the epoch and continues increasing event_seq.
    end_stream(fixture.model_call("running", "second").await.stream());
    let second_turn = turn_events(&mut running_events).await;
    assert!(second_turn.iter().all(|event| event.stream_epoch == 1));
    assert_eq!(
        second_turn.first().unwrap().event_seq,
        first_turn_last.event_seq + 1
    );
    assert!(matches!(
        second_turn.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    ));
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn panic_after_a_text_delta_closes_the_old_stream_and_reconciles_the_turn_on_mount() {
    let store = Arc::new(InMemorySessionStore::new());
    let mut fixture = Fixture::with_store(None, store.clone(), Arc::new(PanicOnUsageStore(store)));
    let session_id = fixture.session("a").await;
    let (initial, mut old_events) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert_eq!((initial.stream_epoch, initial.last_event_seq), (1, 0));
    fixture
        .handle
        .send(submit(&session_id, "interrupted"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "interrupted").await.stream();
    stream
        .send(Ok(ModelEvent::TextDelta("partial".into())))
        .await
        .unwrap();
    let started = next_event(&mut old_events).await;
    let panicked_turn = started.turn_id.unwrap();
    let Event::TurnStarted { inputs } = started.payload else {
        panic!("expected turn start, got {:?}", started.payload);
    };
    let [input] = inputs.as_slice() else {
        panic!("expected one committed input, got {inputs:?}");
    };
    let user_item_id = input.item_id.clone();
    let text = input.text.clone();
    assert_eq!(text, "interrupted");
    assert_eq!(
        next_event(&mut old_events).await.payload,
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming
        }
    );
    let delta = next_event(&mut old_events).await;
    assert!(matches!(&delta.payload, Event::TextDelta { delta, .. } if delta == "partial"));
    let (live, _) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert_eq!(
        (live.stream_epoch, live.last_event_seq),
        (1, delta.event_seq)
    );
    assert_eq!(live.active_turn.unwrap().phase, TurnPhase::Streaming);
    assert_eq!(
        live.assistant_draft.unwrap().blocks,
        [text_block("partial")]
    );

    let before_panic = fixture.store.load_journal(&session_id).await.unwrap();
    assert_eq!(before_panic.len(), 1);
    assert_eq!(
        before_panic[0].entry,
        JournalEntry::TurnStarted {
            turn_id: panicked_turn.clone(),
            inputs,
        }
    );
    stream
        .send(Ok(ModelEvent::Usage(TokenUsage {
            input_tokens: 1,
            output_tokens: 1,
            cache_read_tokens: None,
            cache_write_tokens: None,
        })))
        .await
        .unwrap();
    assert_eq!(
        timeout(DEADLINE, old_events.recv()).await.unwrap(),
        Err(EventRecvError::Closed)
    );
    assert_eq!(
        fixture.store.load_journal(&session_id).await.unwrap(),
        before_panic
    );

    let (rebuilt, mut new_events) = fixture.handle.subscribe(&session_id).await.unwrap();
    let session = fixture.store.get_session(&session_id).await.unwrap();
    assert_eq!(
        rebuilt,
        SessionSnapshot {
            session_id: session.id,
            workspace_path: session.workspace_path,
            provider: session.provider,
            model: session.model,
            stream_epoch: 2,
            last_event_seq: 0,
            active_turn: None,
            last_turn: Some(FinishedTurn {
                id: panicked_turn.clone(),
                outcome: TurnOutcome::Failed,
            }),
            items: vec![Item::UserMessage {
                id: user_item_id,
                text,
            }],
            queued_inputs: Vec::new(),
            background_tasks: Vec::new(),
            queue_paused: false,
            pending_approval: None,
            assistant_draft: None,
            loaded_instructions: Vec::new(),
            usage: TokenUsage::default(),
        }
    );
    let reconciled = fixture.store.load_journal(&session_id).await.unwrap();
    assert_eq!(&reconciled[..before_panic.len()], before_panic);
    assert_eq!(reconciled.len(), before_panic.len() + 1);
    assert_eq!(
        reconciled.last().unwrap().entry,
        JournalEntry::TurnFinished {
            turn_id: panicked_turn.clone(),
            outcome: TurnOutcome::Failed,
        }
    );

    fixture
        .handle
        .send(submit(&session_id, "recovered"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "recovered").await.stream();
    stream
        .send(Ok(ModelEvent::TextDelta("complete".into())))
        .await
        .unwrap();
    end_stream(stream);
    let events = turn_events(&mut new_events).await;
    let recovered_turn = events[0].turn_id.as_ref().unwrap();
    assert_ne!(*recovered_turn, panicked_turn);
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.session_id, session_id);
        assert_eq!(event.turn_id.as_ref(), Some(recovered_turn));
        assert_eq!((event.stream_epoch, event.event_seq), (2, index as u64 + 1));
    }
    assert!(matches!(
        events.iter().map(|event| &event.payload).collect::<Vec<_>>().as_slice(),
        [
            Event::TurnStarted { .. },
            Event::TurnPhaseChanged { phase: TurnPhase::Streaming },
            Event::TextDelta { delta, .. },
            Event::AssistantMessageCommitted { blocks, .. },
            Event::TurnFinished { outcome: TurnOutcome::Completed },
        ] if delta == "complete" && blocks == &[text_block("complete")]
    ));
    let (finished, _) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert_eq!(
        (finished.stream_epoch, finished.last_event_seq),
        (2, events.len() as u64)
    );
    assert!(finished.active_turn.is_none());
    let last_turn = finished.last_turn.unwrap();
    assert_eq!(last_turn.id, *recovered_turn);
    assert_eq!(last_turn.outcome, TurnOutcome::Completed);
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn mount_settles_unfinished_tool_calls_and_allows_the_next_submit() {
    let mut fixture = Fixture::new(None);
    let session_id = fixture.session("a").await;
    let turn_id = TurnId::from("interrupted");
    let prefix = vec![
        JournalEntry::TurnStarted {
            turn_id: turn_id.clone(),
            inputs: vec![CommittedInput {
                input_id: None,
                item_id: "user".into(),
                source: InputSource::User,
                text: "interrupted".into(),
            }],
        },
        JournalEntry::ToolCallProposed {
            turn_id: turn_id.clone(),
            item_id: "running".into(),
            tool_call_id: "call-1".into(),
            tool_name: "test_tool".into(),
            arguments: json!({}),
        },
        JournalEntry::ToolCallProposed {
            turn_id: turn_id.clone(),
            item_id: "pending".into(),
            tool_call_id: "call-2".into(),
            tool_name: "test_tool".into(),
            arguments: json!({}),
        },
        JournalEntry::ToolCallPrepared {
            turn_id: turn_id.clone(),
            item_id: "running".into(),
            preview: ToolPreview {
                summary: "Run a tool".into(),
                cwd: None,
                detail: None,
                file_path: None,
            },
        },
        JournalEntry::ToolExecutionStarted {
            turn_id: turn_id.clone(),
            item_id: "running".into(),
        },
    ];
    let original = fixture
        .store
        .append_entries(&session_id, prefix)
        .await
        .unwrap();

    let (snapshot, mut events) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert!(snapshot.active_turn.is_none());
    assert!(snapshot.pending_approval.is_none());
    let finished = snapshot.last_turn.unwrap();
    assert_eq!(finished.id, turn_id);
    assert_eq!(finished.outcome, TurnOutcome::Failed);
    let records = fixture.store.load_journal(&session_id).await.unwrap();
    assert_eq!(&records[..original.len()], original);
    let recovery = records[original.len()..]
        .iter()
        .map(|record| record.entry.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        recovery,
        [
            JournalEntry::ToolExecutionFinished {
                turn_id: turn_id.clone(),
                item_id: "running".into(),
                outcome: ToolCallOutcome::InterruptedUnknown,
            },
            JournalEntry::ToolExecutionFinished {
                turn_id: turn_id.clone(),
                item_id: "pending".into(),
                outcome: ToolCallOutcome::CancelledBeforeExecution,
            },
            JournalEntry::TurnFinished {
                turn_id,
                outcome: TurnOutcome::Failed
            },
        ]
    );

    fixture
        .handle
        .send(submit(&session_id, "continue"))
        .await
        .unwrap();
    let call = fixture.model_call("a", "continue").await;
    let outcomes = call
        .request
        .messages
        .iter()
        .filter_map(|message| match message {
            ChatMessage::ToolResult { outcome, .. } => Some(outcome.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        outcomes,
        [
            ToolCallOutcome::InterruptedUnknown,
            ToolCallOutcome::CancelledBeforeExecution
        ]
    );
    end_stream(call.stream());
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn another_provider_cannot_mount_or_submit_to_a_session() {
    let mut fixture = Fixture::new(None);
    let session_id = fixture.session("a").await;
    let (_, mut events) = fixture.handle.subscribe(&session_id).await.unwrap();
    fixture
        .handle
        .send(submit(&session_id, "private history"))
        .await
        .unwrap();
    assert!(
        fixture
            .model_call("a", "private history")
            .await
            .reply_tx
            .send(ModelReply::Panic)
            .is_ok()
    );
    assert!(matches!(
        next_event(&mut events).await.payload,
        Event::TurnStarted { .. }
    ));
    assert_eq!(
        timeout(DEADLINE, events.recv()).await.unwrap(),
        Err(EventRecvError::Closed)
    );
    fixture.handle.shutdown().await.unwrap();
    let history = fixture.store.load_journal(&session_id).await.unwrap();
    assert!(matches!(
        history.as_slice(),
        [JournalRecord {
            entry: JournalEntry::TurnStarted { .. },
            ..
        }]
    ));

    let (model_call_tx, mut model_calls) = mpsc::unbounded_channel();
    let provider = Arc::new(TestProvider {
        name: "other-provider",
        model_call_tx,
    });
    let handle = Harness::builder(provider, fixture.store.clone()).spawn(&Handle::current());
    let assert_mismatch = |error| {
        assert!(matches!(
            error,
            CoreError::UnsupportedProvider { session_id: Some(id), provider }
                if id == session_id && provider == "harness-test"
        ));
    };
    assert_mismatch(handle.subscribe(&session_id).await.unwrap_err());
    for command in [open(&session_id), submit(&session_id, "new prompt")] {
        assert_mismatch(handle.send(command).await.unwrap_err());
    }
    assert_eq!(
        fixture.store.load_journal(&session_id).await.unwrap(),
        history
    );
    assert!(matches!(
        model_calls.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn followups_share_one_turn_in_order_while_other_sessions_run_independently() {
    let mut fixture = Fixture::new(None);
    let a = fixture.session("a").await;
    let b = fixture.session("b").await;
    let (_, mut events) = fixture.handle.subscribe(&a).await.unwrap();
    fixture.handle.send(submit(&a, "first")).await.unwrap();
    let a_stream = fixture.model_call("a", "first").await.stream();
    let first_turn = fixture.started_turn(&a).await;
    assert!(matches!(
        next_event(&mut events).await.payload,
        Event::TurnStarted { .. }
    ));
    assert_eq!(
        next_event(&mut events).await.payload,
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming
        }
    );

    for text in ["one", "two", "three"] {
        fixture.handle.send(submit(&a, text)).await.unwrap();
    }
    let before = fixture.handle.subscribe(&a).await.unwrap().0;
    assert_eq!(before.items.len(), 1);
    assert!(
        before
            .queued_inputs
            .iter()
            .map(|input| input.text.as_str())
            .eq(["one", "two", "three"])
    );
    for input in &before.queued_inputs {
        assert_eq!(input.mode, InputMode::Followup);
        assert_eq!(input.source, InputSource::User);
    }

    // A stale cancellation must leave the active turn and its followups alone.
    fixture
        .handle
        .send(cancel(&a, &"old-turn".into()))
        .await
        .unwrap();
    assert_eq!(fixture.handle.subscribe(&a).await.unwrap().0, before);
    fixture
        .handle
        .send(submit(&b, "independent"))
        .await
        .unwrap();
    end_stream(fixture.model_call("b", "independent").await.stream());
    let b_turn = fixture.started_turn(&b).await;
    assert_ne!(b_turn, first_turn);
    assert_eq!(fixture.outcome(&b, &b_turn).await, TurnOutcome::Completed);

    end_stream(a_stream);
    let first_events = turn_events(&mut events).await;
    let queued_events: Vec<_> = first_events
        .iter()
        .filter_map(|event| {
            if let Event::InputQueued { input } = &event.payload {
                assert_eq!(event.turn_id, None);
                Some(input.clone())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(queued_events, before.queued_inputs);
    let finished = first_events.last().unwrap();
    assert_eq!(finished.turn_id.as_ref(), Some(&first_turn));
    assert_eq!(
        finished.payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    );

    let started = next_event(&mut events).await;
    assert_eq!(started.event_seq, finished.event_seq + 1);
    assert_eq!(started.stream_epoch, finished.stream_epoch);
    let next_turn = started.turn_id.unwrap();
    assert_ne!(next_turn, first_turn);
    let Event::TurnStarted { inputs } = started.payload else {
        panic!("expected batch turn start, got {:?}", started.payload);
    };
    assert!(
        inputs
            .iter()
            .map(|input| input.input_id.as_ref())
            .eq(before.queued_inputs.iter().map(|input| Some(&input.id)))
    );
    let next_stream = fixture
        .model_call("a", "one\n\ntwo\n\nthree")
        .await
        .stream();
    let after = fixture.handle.subscribe(&a).await.unwrap().0;
    assert!(after.queued_inputs.is_empty());
    assert_eq!(after.items[0], before.items[0]);
    assert_eq!(
        after.items[1..],
        inputs
            .iter()
            .zip(["one", "two", "three"])
            .map(|(input, text)| Item::UserMessage {
                id: input.item_id.clone(),
                text: text.into(),
            })
            .collect::<Vec<_>>()
    );
    end_stream(next_stream);
    assert_eq!(
        fixture.outcome(&a, &next_turn).await,
        TurnOutcome::Completed
    );
    let journal = fixture.store.load_journal(&a).await.unwrap();
    assert_eq!(
        journal
            .iter()
            .filter(|record| matches!(record.entry, JournalEntry::TurnStarted { .. }))
            .count(),
        2
    );
    assert!(journal.iter().any(|record| record.entry
        == JournalEntry::TurnStarted {
            turn_id: next_turn.clone(),
            inputs: inputs.clone(),
        }));
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn remove_input_withdraws_only_the_target_and_is_idempotent() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    let (_, mut initial_events) = fixture.handle.subscribe(&session).await.unwrap();
    fixture
        .handle
        .send(submit(&session, "first"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "first").await.stream();
    assert!(matches!(
        next_event(&mut initial_events).await.payload,
        Event::TurnStarted { .. }
    ));
    assert_eq!(
        next_event(&mut initial_events).await.payload,
        Event::TurnPhaseChanged {
            phase: TurnPhase::Streaming
        }
    );
    for text in ["keep first", "withdraw", "keep last"] {
        fixture.handle.send(submit(&session, text)).await.unwrap();
    }
    let (before, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    let input_id = before.queued_inputs[1].id.clone();
    let remove = Command::RemoveInput {
        command_id: "remove".into(),
        session_id: session.clone(),
        input_id: input_id.clone(),
    };
    fixture.handle.send(remove.clone()).await.unwrap();
    let removed = next_event(&mut events).await;
    assert_eq!(removed.turn_id, None);
    assert_eq!(removed.payload, Event::InputRemoved { input_id });
    let after = fixture.handle.subscribe(&session).await.unwrap().0;
    assert_eq!(
        after.queued_inputs,
        [
            before.queued_inputs[0].clone(),
            before.queued_inputs[2].clone()
        ]
    );

    fixture.handle.send(remove).await.unwrap();
    assert_eq!(fixture.handle.subscribe(&session).await.unwrap().0, after);

    end_stream(stream);
    end_stream(
        fixture
            .model_call("a", "keep first\n\nkeep last")
            .await
            .stream(),
    );
    turn_events(&mut events).await;
    turn_events(&mut events).await;
    let snapshot = fixture.handle.subscribe(&session).await.unwrap().0;
    assert!(snapshot.queued_inputs.is_empty());
    assert!(
        snapshot
            .items
            .iter()
            .filter_map(|item| match item {
                Item::UserMessage { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .eq(["first", "keep first", "keep last"])
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_turn_preserves_followups_until_resume_or_submit() {
    for resume in [true, false] {
        let mut fixture = Fixture::new(None);
        let session = fixture.session("a").await;
        let (_, mut events) = fixture.handle.subscribe(&session).await.unwrap();
        fixture
            .handle
            .send(submit(&session, "first"))
            .await
            .unwrap();
        let _stream = fixture.model_call("a", "first").await.stream();
        let turn = fixture.started_turn(&session).await;
        fixture
            .handle
            .send(submit(&session, "pending"))
            .await
            .unwrap();
        fixture.handle.send(cancel(&session, &turn)).await.unwrap();

        let finished = turn_events(&mut events).await;
        assert_eq!(
            finished.last().unwrap().payload,
            Event::TurnFinished {
                outcome: TurnOutcome::Cancelled
            }
        );
        let paused_event = finished
            .iter()
            .find(|event| event.payload == Event::QueuePausedChanged { paused: true })
            .unwrap();
        assert_eq!(paused_event.turn_id, None);
        let paused = fixture.handle.subscribe(&session).await.unwrap().0;
        assert!(paused.queue_paused);
        assert!(paused.active_turn.is_none());
        assert_eq!(paused.queued_inputs.len(), 1);
        assert_eq!(paused.queued_inputs[0].text, "pending");
        fixture.handle.send(cancel(&session, &turn)).await.unwrap();
        assert_eq!(fixture.handle.subscribe(&session).await.unwrap().0, paused);
        assert!(fixture.model_call_rx.try_recv().is_err());

        let command = if resume {
            Command::ResumeQueue {
                command_id: "resume".into(),
                session_id: session.clone(),
            }
        } else {
            submit(&session, "fresh")
        };
        fixture.handle.send(command).await.unwrap();
        let unpaused = next_event(&mut events).await;
        assert_eq!(unpaused.turn_id, None);
        assert_eq!(
            unpaused.payload,
            Event::QueuePausedChanged { paused: false }
        );
        let started = next_event(&mut events).await;
        let Event::TurnStarted { inputs } = started.payload else {
            panic!("expected resumed turn, got {:?}", started.payload);
        };
        assert_eq!(
            inputs[0].input_id.as_ref(),
            Some(&paused.queued_inputs[0].id)
        );
        if !resume {
            assert_eq!(inputs[1].input_id, None);
            assert_eq!(inputs[1].text, "fresh");
        }
        assert_eq!(inputs.len(), if resume { 1 } else { 2 });
        let text = if resume {
            "pending"
        } else {
            "pending\n\nfresh"
        };
        end_stream(fixture.model_call("a", text).await.stream());
        turn_events(&mut events).await;
        let after = fixture.handle.subscribe(&session).await.unwrap().0;
        assert!(!after.queue_paused);
        assert!(after.queued_inputs.is_empty());
        fixture.handle.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn idle_eviction_preserves_paused_sessions_with_followups() {
    let mut fixture = Fixture::new(None);
    let mut paused_sessions = Vec::new();
    // More sessions than the idle cap, with no subscribers keeping them mounted.
    for _ in 0..17 {
        let session = fixture.session("a").await;
        fixture
            .handle
            .send(submit(&session, "first"))
            .await
            .unwrap();
        let _stream = fixture.model_call("a", "first").await.stream();
        let turn = fixture.started_turn(&session).await;
        fixture
            .handle
            .send(submit(&session, "pending"))
            .await
            .unwrap();
        fixture.handle.send(cancel(&session, &turn)).await.unwrap();
        assert_eq!(
            fixture.outcome(&session, &turn).await,
            TurnOutcome::Cancelled
        );
        paused_sessions.push(session);
    }
    fixture
        .handle
        .send(open(&fixture.session("idle").await))
        .await
        .unwrap();
    for session in paused_sessions {
        let snapshot = fixture.handle.subscribe(&session).await.unwrap().0;
        assert_eq!(snapshot.stream_epoch, 1);
        assert!(snapshot.queue_paused);
        assert!(snapshot.active_turn.is_none());
        assert_eq!(snapshot.queued_inputs.len(), 1);
        assert_eq!(snapshot.queued_inputs[0].text, "pending");
    }
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_matches_only_the_active_turn() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    fixture
        .handle
        .send(submit(&session, "first"))
        .await
        .unwrap();
    end_stream(fixture.model_call("a", "first").await.stream());
    let past = fixture.started_turn(&session).await;
    assert_eq!(
        fixture.outcome(&session, &past).await,
        TurnOutcome::Completed
    );
    fixture.handle.send(cancel(&session, &past)).await.unwrap();

    fixture
        .handle
        .send(submit(&session, "cancel me"))
        .await
        .unwrap();
    let call = fixture.model_call("a", "cancel me").await;
    let cancel_token = call.cancel.clone();
    let model_event_tx = call.stream();
    let active = fixture.started_turn(&session).await;
    assert_ne!(active, past);
    fixture.handle.send(cancel(&session, &past)).await.unwrap();
    fixture
        .handle
        .send(cancel(&"missing".into(), &active))
        .await
        .unwrap();
    assert!(
        !fixture
            .handle
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .queue_paused
    );
    assert!(!cancel_token.is_cancelled());
    fixture
        .handle
        .send(cancel(&session, &active))
        .await
        .unwrap();
    assert_eq!(
        fixture.outcome(&session, &active).await,
        TurnOutcome::Cancelled
    );
    timeout(DEADLINE, model_event_tx.closed()).await.unwrap();
    fixture
        .handle
        .send(cancel(&session, &active))
        .await
        .unwrap();
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn resolve_approval_unblocks_a_tool_and_ignores_repeated_or_unknown_ids() {
    let mut fixture = Fixture::new(Some(TestTool {
        cleanup_started_tx: None,
    }));
    let session = fixture.session("a").await;
    fixture
        .handle
        .send(submit(&session, "use tool"))
        .await
        .unwrap();
    propose_tool(fixture.model_call("a", "use tool").await.stream());
    let approval_id = fixture
        .find_entry(&session, |entry| match entry {
            JournalEntry::ApprovalRequested { approval_id, .. } => Some(approval_id),
            _ => None,
        })
        .await;
    fixture
        .handle
        .send(Command::ResolveApproval {
            command_id: "deny unknown".into(),
            approval_id: "unknown".into(),
            decision: ApprovalDecision::Deny { reason: None },
        })
        .await
        .unwrap();
    fixture
        .handle
        .send(allow(approval_id.clone()))
        .await
        .unwrap();
    fixture
        .handle
        .send(allow(approval_id.clone()))
        .await
        .unwrap();

    let next = fixture.model_call("a", "use tool").await;
    assert!(
        matches!(next.request.messages.last(), Some(ChatMessage::ToolResult {
        outcome: ToolCallOutcome::Succeeded { output }, ..
    }) if output.content == "approved")
    );
    end_stream(next.stream());
    let turn_id = fixture.started_turn(&session).await;
    assert_eq!(
        fixture.outcome(&session, &turn_id).await,
        TurnOutcome::Completed
    );
    fixture.handle.send(allow(approval_id)).await.unwrap();
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn sqlite_usage_accumulates_across_steps_and_survives_cancellation_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let mut fixture = Fixture::with_store(
        Some(TestTool {
            cleanup_started_tx: None,
        }),
        store.clone(),
        store,
    );
    let session = fixture.session("a").await;
    let (initial, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(initial.usage, TokenUsage::default());

    let first = TokenUsage {
        input_tokens: 9,
        output_tokens: 2,
        cache_read_tokens: Some(0),
        cache_write_tokens: None,
    };
    let second = TokenUsage {
        input_tokens: 15,
        output_tokens: 4,
        cache_read_tokens: None,
        cache_write_tokens: Some(3),
    };
    let cancelled = TokenUsage {
        input_tokens: 6,
        output_tokens: 1,
        cache_read_tokens: Some(2),
        cache_write_tokens: None,
    };
    fixture
        .handle
        .send(submit(&session, "use tool"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "use tool").await.stream();
    stream
        .send(Ok(ModelEvent::Usage(first.clone())))
        .await
        .unwrap();
    propose_tool(stream);
    let approval = loop {
        if let Event::ApprovalRequested { request } = next_event(&mut events).await.payload {
            break request;
        }
    };
    fixture
        .handle
        .send(allow(approval.approval_id))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "use tool").await.stream();
    stream
        .send(Ok(ModelEvent::Usage(second.clone())))
        .await
        .unwrap();
    end_stream(stream);
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    );

    fixture
        .handle
        .send(submit(&session, "cancel me"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "cancel me").await.stream();
    stream
        .send(Ok(ModelEvent::Usage(cancelled.clone())))
        .await
        .unwrap();
    let turn_id = loop {
        let event = next_event(&mut events).await;
        if let Event::UsageUpdated { usage } = event.payload {
            assert_eq!(usage, cancelled);
            break event.turn_id.unwrap();
        }
    };
    fixture
        .handle
        .send(cancel(&session, &turn_id))
        .await
        .unwrap();
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Cancelled
        }
    );
    drop(stream);

    let (live, _) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(
        live.usage,
        TokenUsage {
            input_tokens: 30,
            output_tokens: 7,
            cache_read_tokens: Some(2),
            cache_write_tokens: Some(3),
        }
    );
    fixture.handle.shutdown().await.unwrap();
    drop(fixture);

    let reopened = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let recorded: Vec<_> = reopened
        .load_journal(&session)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|record| match record.entry {
            JournalEntry::UsageRecorded { usage, .. } => Some(usage),
            _ => None,
        })
        .collect();
    assert_eq!(recorded, [first, second, cancelled]);
    let restarted = Fixture::with_store(None, reopened.clone(), reopened);
    let (restored, _) = restarted.handle.subscribe(&session).await.unwrap();
    assert_eq!(restored.usage, live.usage);
    restarted.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn denial_clears_approval_while_the_next_tool_prepares() {
    let mut fixture = Fixture::new(Some(TestTool {
        cleanup_started_tx: None,
    }));
    let session_id = fixture.session("a").await;
    let (_, mut events) = fixture.handle.subscribe(&session_id).await.unwrap();
    fixture
        .handle
        .send(submit(&session_id, "use both tools"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "use both tools").await.stream();
    for (id, hold) in [("first", false), ("second", true)] {
        stream
            .try_send(Ok(ModelEvent::ToolCallComplete(ProposedToolCall {
                id: id.into(),
                name: "test_tool".into(),
                arguments: json!({"hold": hold}),
            })))
            .unwrap();
    }
    stream
        .try_send(Ok(ModelEvent::Done {
            stop_reason: StopReason::ToolUse,
        }))
        .unwrap();

    let started = next_event(&mut events).await;
    let Event::TurnStarted { inputs } = started.payload else {
        panic!("expected turn start, got {:?}", started.payload);
    };
    let [input] = inputs.as_slice() else {
        panic!("expected one committed input, got {inputs:?}");
    };
    let user_item_id = input.item_id.clone();
    let text = input.text.clone();
    assert_eq!(text, "use both tools");
    let request = loop {
        if let Event::ApprovalRequested { request } = next_event(&mut events).await.payload {
            break request;
        }
    };
    let denied = ToolCallOutcome::Denied { reason: None };
    fixture
        .handle
        .send(Command::ResolveApproval {
            command_id: "deny-first".into(),
            approval_id: request.approval_id,
            decision: ApprovalDecision::Deny { reason: None },
        })
        .await
        .unwrap();
    let finished = next_event(&mut events).await;
    assert_eq!(finished.turn_id.as_ref(), Some(&request.turn_id));
    assert_eq!(
        finished.payload,
        Event::ToolCallUpdated {
            item_id: request.item_id.clone(),
            tool_call_id: "first".into(),
            tool_name: "test_tool".into(),
            preview: Some(request.preview.clone()),
            status: ToolCallStatus::Finished {
                outcome: denied.clone(),
            },
        }
    );

    let (live, _) = fixture.handle.subscribe(&session_id).await.unwrap();
    assert_eq!(
        (live.stream_epoch, live.last_event_seq),
        (1, finished.event_seq)
    );
    assert_eq!(
        live.active_turn,
        Some(ActiveTurn {
            id: request.turn_id.clone(),
            phase: TurnPhase::Preparing,
        })
    );
    assert_eq!(live.pending_approval, None);
    assert_eq!(live.last_turn, None);
    assert_eq!(live.assistant_draft, None);
    assert!(matches!(
        live.items.as_slice(),
        [
            Item::UserMessage { id, text: user_text },
            Item::ToolCall {
                id: first_item_id,
                tool_call_id: first_call_id,
                tool_name: first_tool_name,
                preview: Some(preview),
                status: ToolCallStatus::Finished { outcome },
            },
            Item::ToolCall {
                id: second_item_id,
                tool_call_id: second_call_id,
                tool_name: second_tool_name,
                preview: None,
                status: ToolCallStatus::Pending,
            },
        ] if *id == user_item_id && *user_text == text
            && *first_item_id == request.item_id && first_call_id.as_str() == "first"
            && first_tool_name == "test_tool" && *preview == request.preview && *outcome == denied
            && second_item_id != first_item_id && second_call_id.as_str() == "second"
            && second_tool_name == "test_tool"
    ));

    fixture
        .handle
        .send(cancel(&session_id, &request.turn_id))
        .await
        .unwrap();
    assert_eq!(
        turn_events(&mut events).await.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Cancelled
        }
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn provider_error_and_panic_release_the_slot_and_isolate_other_sessions() {
    let mut fixture = Fixture::new(None);
    let a = fixture.session("a").await;
    let b = fixture.session("b").await;
    fixture.handle.send(submit(&a, "fail")).await.unwrap();
    let call = fixture.model_call("a", "fail").await;
    assert!(call.reply_tx.send(ModelReply::Fail).is_ok());
    let failed = fixture.started_turn(&a).await;
    assert_eq!(fixture.outcome(&a, &failed).await, TurnOutcome::Failed);
    assert!(
        fixture
            .store
            .load_journal(&a)
            .await
            .unwrap()
            .iter()
            .any(|record| {
                matches!(&record.entry, JournalEntry::ErrorRecorded { turn_id, error, .. }
            if *turn_id == failed && error.code == "network")
            })
    );

    fixture.handle.send(submit(&a, "panic")).await.unwrap();
    let panicking = fixture.model_call("a", "panic").await;
    let panicked_turn = fixture.started_turn(&a).await;
    fixture
        .handle
        .send(submit(&b, "independent"))
        .await
        .unwrap();
    let b_stream = fixture.model_call("b", "independent").await.stream();

    let (_, mut old_events) = fixture.handle.subscribe(&a).await.unwrap();
    fixture
        .handle
        .send(submit(&a, "discarded on panic"))
        .await
        .unwrap();
    assert!(panicking.reply_tx.send(ModelReply::Panic).is_ok());
    assert_eq!(
        timeout(DEADLINE, async {
            loop {
                if let Err(error) = old_events.recv().await {
                    break error;
                }
            }
        })
        .await
        .unwrap(),
        EventRecvError::Closed
    );
    fixture.handle.send(submit(&a, "recovered")).await.unwrap();
    let recovered = fixture.model_call("a", "recovered").await;
    let recovered_turn = fixture.started_turn(&a).await;
    assert_ne!(recovered_turn, panicked_turn);
    end_stream(recovered.stream());
    assert_eq!(
        fixture.outcome(&a, &recovered_turn).await,
        TurnOutcome::Completed
    );

    assert!(
        matches!(fixture.handle.send(update_model(&b, "harness-test", "unchanged")).await, Err(CoreError::SessionBusy(id)) if id == b)
    );
    end_stream(b_stream);
    let b_turn = fixture.started_turn(&b).await;
    assert_eq!(fixture.outcome(&b, &b_turn).await, TurnOutcome::Completed);
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_drains_requests_and_all_callers_wait_for_every_turn() {
    let (cleanup_started_tx, mut cleanup_started_rx) = mpsc::unbounded_channel();
    let mut fixture = Fixture::new(Some(TestTool {
        cleanup_started_tx: Some(cleanup_started_tx),
    }));
    let a = fixture.session("a").await;
    let b = fixture.session("b").await;
    for (session, model) in [(&a, "a"), (&b, "b")] {
        fixture
            .handle
            .send(submit(session, "use tool"))
            .await
            .unwrap();
        propose_tool(fixture.model_call(model, "use tool").await.stream());
        fixture
            .find_entry(session, |entry| match entry {
                JournalEntry::ToolExecutionStarted { .. } => Some(()),
                _ => None,
            })
            .await;
    }
    let a_turn = fixture.started_turn(&a).await;
    let b_turn = fixture.started_turn(&b).await;
    fixture
        .handle
        .send(submit(&a, "discarded on shutdown"))
        .await
        .unwrap();

    let handle = fixture.handle.clone();
    let mut first = std::pin::pin!(handle.shutdown());
    let mut queued_shutdown = std::pin::pin!(handle.shutdown());
    let mut queued_list = std::pin::pin!(handle.list_sessions());
    // The single-threaded executor leaves the actor idle between these polls, so all three requests queue in order.
    assert_pending(first.as_mut()).await;
    assert_pending(queued_shutdown.as_mut()).await;
    assert_pending(queued_list.as_mut()).await;

    let first_release_tx = timeout(DEADLINE, cleanup_started_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let second_release_tx = timeout(DEADLINE, cleanup_started_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        timeout(DEADLINE, queued_list).await.unwrap(),
        Err(CoreError::HarnessClosed)
    ));

    let mut late_shutdown = std::pin::pin!(handle.shutdown());
    assert_pending(late_shutdown.as_mut()).await;
    assert_pending(first.as_mut()).await;
    assert_pending(queued_shutdown.as_mut()).await;

    first_release_tx.send(()).unwrap();
    let first_outcome = tokio::select! {
        outcome = fixture.outcome(&a, &a_turn) => outcome,
        outcome = fixture.outcome(&b, &b_turn) => outcome,
    };
    assert_eq!(first_outcome, TurnOutcome::Cancelled);
    assert_pending(late_shutdown.as_mut()).await;
    second_release_tx.send(()).unwrap();

    let (first, queued, late) = timeout(DEADLINE, async {
        tokio::join!(first, queued_shutdown, late_shutdown)
    })
    .await
    .unwrap();
    first.unwrap();
    queued.unwrap();
    late.unwrap();
    for (session, turn_id) in [(&a, &a_turn), (&b, &b_turn)] {
        let records = fixture.store.load_journal(session).await.unwrap();
        assert!(records.iter().any(|record| matches!(
            &record.entry,
            JournalEntry::ToolExecutionFinished {
                outcome: ToolCallOutcome::CancelledDuringExecution,
                ..
            }
        )));
        assert!(matches!(records.last().map(|record| &record.entry),
            Some(JournalEntry::TurnFinished { turn_id: finished, outcome: TurnOutcome::Cancelled })
                if finished == turn_id
        ));
    }

    assert!(matches!(
        handle.create_session(".", "harness-test", "a").await,
        Err(CoreError::HarnessClosed)
    ));
    assert!(matches!(
        handle.list_sessions().await,
        Err(CoreError::HarnessClosed)
    ));
    assert!(matches!(
        handle.send(submit(&a, "closed")).await,
        Err(CoreError::HarnessClosed)
    ));
    assert!(matches!(
        handle.subscribe(&a).await,
        Err(CoreError::HarnessClosed)
    ));
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn sqlite_reloads_the_same_ordered_assistant_blocks_as_live_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let mut fixture = Fixture::with_store(None, store.clone(), store);
    let session = fixture.session("a").await;
    let (_, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    fixture
        .handle
        .send(submit(&session, "think"))
        .await
        .unwrap();
    let stream = fixture.model_call("a", "think").await.stream();
    for event in [
        ModelEvent::ThinkingDelta(String::new()),
        ModelEvent::TextDelta(String::new()),
        ModelEvent::ThinkingDelta("first".into()),
        ModelEvent::ThinkingDelta(" thought".into()),
        ModelEvent::TextDelta("first".into()),
        ModelEvent::TextDelta(" answer".into()),
        ModelEvent::ThinkingDelta("second thought".into()),
        ModelEvent::ThinkingRedacted,
        ModelEvent::ThinkingRedacted,
        ModelEvent::TextDelta("second answer".into()),
        ModelEvent::ThinkingDelta("last thought".into()),
    ] {
        stream.send(Ok(event)).await.unwrap();
    }

    let mut visible_events = Vec::new();
    let item_id = loop {
        let event = next_event(&mut events).await.payload;
        match &event {
            Event::ThinkingDelta { item_id, delta } if delta == "last thought" => {
                let item_id = item_id.clone();
                visible_events.push(event);
                break item_id;
            }
            Event::ThinkingDelta { .. }
            | Event::ThinkingRedacted { .. }
            | Event::TextDelta { .. } => {
                visible_events.push(event);
            }
            other => assert!(matches!(
                other,
                Event::TurnStarted { .. } | Event::TurnPhaseChanged { .. }
            )),
        }
    };
    let thinking_delta = |delta: &str| Event::ThinkingDelta {
        item_id: item_id.clone(),
        delta: delta.into(),
    };
    let text_delta = |delta: &str| Event::TextDelta {
        item_id: item_id.clone(),
        delta: delta.into(),
    };
    assert_eq!(
        visible_events,
        [
            thinking_delta("first"),
            thinking_delta(" thought"),
            text_delta("first"),
            text_delta(" answer"),
            thinking_delta("second thought"),
            Event::ThinkingRedacted {
                item_id: item_id.clone()
            },
            text_delta("second answer"),
            thinking_delta("last thought"),
        ]
    );

    let (streaming, _) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(streaming.items.len(), 1);
    let draft = streaming.assistant_draft.unwrap();
    assert_eq!(draft.item_id, item_id);
    let thinking = |text: &str| AssistantBlock::Thinking {
        text: text.into(),
        duration_ms: None,
    };
    assert_eq!(
        draft.blocks,
        [
            thinking("first thought"),
            text_block("first answer"),
            thinking("second thought"),
            AssistantBlock::RedactedThinking,
            text_block("second answer"),
            thinking("last thought"),
        ]
    );

    end_stream(stream);
    let tail = turn_events(&mut events).await;
    let [
        Event::AssistantMessageCommitted {
            item_id: committed_id,
            blocks,
            opaque_blocks,
        },
        Event::TurnFinished {
            outcome: TurnOutcome::Completed,
        },
    ] = tail.iter().map(|event| &event.payload).collect::<Vec<_>>()[..]
    else {
        panic!("unexpected ending: {tail:?}");
    };
    assert_eq!(committed_id, &item_id);
    assert!(opaque_blocks.is_empty());
    let mut untimed = blocks.clone();
    for block in &mut untimed {
        if let AssistantBlock::Thinking { duration_ms, .. } = block {
            assert!(duration_ms.take().is_some());
        }
    }
    assert_eq!(untimed, draft.blocks);

    let (live, _) = fixture.handle.subscribe(&session).await.unwrap();
    assert_eq!(live.assistant_draft, None);
    assert_eq!(
        live.items[1],
        Item::AssistantMessage {
            id: item_id,
            blocks: blocks.clone(),
            opaque_blocks: vec![],
        }
    );
    fixture.handle.shutdown().await.unwrap();
    drop(fixture);

    let reopened = Arc::new(SqliteSessionStore::new(SqliteDb::open(&path).unwrap()));
    let journal = reopened.load_journal(&session).await.unwrap();
    assert!(matches!(journal.as_slice(), [
        JournalRecord { entry: JournalEntry::TurnStarted { .. }, .. },
        JournalRecord { entry: JournalEntry::AssistantMessageCommitted { blocks: recorded, .. }, .. },
        JournalRecord { entry: JournalEntry::TurnFinished { .. }, .. },
    ] if recorded == blocks));
    let restarted = Fixture::with_store(None, reopened.clone(), reopened);
    let (mut restored, _) = restarted.handle.subscribe(&session).await.unwrap();
    restored.stream_epoch = live.stream_epoch;
    restored.last_event_seq = live.last_event_seq;
    assert_eq!(restored, live);
    restarted.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn steer_waits_for_every_tool_and_approval_in_the_batch() {
    let mut fixture = Fixture::new(Some(TestTool {
        cleanup_started_tx: None,
    }));
    let session = fixture.session("a").await;
    let (_, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    fixture
        .handle
        .send(submit(&session, "first"))
        .await
        .unwrap();
    let first = fixture.model_call("a", "first").await;
    let cancel_token = first.cancel.clone();
    let stream = first.stream();
    for id in ["one", "two"] {
        stream
            .try_send(Ok(ModelEvent::ToolCallComplete(ProposedToolCall {
                id: id.into(),
                name: "test_tool".into(),
                arguments: json!({"id": id}),
            })))
            .unwrap();
    }
    stream
        .try_send(Ok(ModelEvent::Done {
            stop_reason: StopReason::ToolUse,
        }))
        .unwrap();

    let mut finished_tools = Vec::new();
    for id in ["one", "two"] {
        let request = loop {
            match next_event(&mut events).await.payload {
                Event::ApprovalRequested { request } => break request,
                Event::ToolCallUpdated {
                    tool_call_id,
                    status: ToolCallStatus::Finished { .. },
                    ..
                } => finished_tools.push(tool_call_id),
                Event::InputsCommitted { .. } => panic!("steer committed during the tool batch"),
                _ => {}
            }
        };
        assert_eq!(request.tool_call_id.as_str(), id);
        if id == "one" {
            fixture
                .handle
                .send(submit(&session, "later"))
                .await
                .unwrap();
            fixture
                .handle
                .send(submit_mode(&session, "steer 1", InputMode::Steer))
                .await
                .unwrap();
        } else {
            fixture
                .handle
                .send(submit(&session, "steer 2"))
                .await
                .unwrap();
            let queued = fixture
                .handle
                .subscribe(&session)
                .await
                .unwrap()
                .0
                .queued_inputs;
            assert_eq!(queued.len(), 3);
            fixture
                .handle
                .send(set_mode(&session, &queued[2].id, InputMode::Steer))
                .await
                .unwrap();
        }
        let snapshot = fixture.handle.subscribe(&session).await.unwrap().0;
        assert_eq!(snapshot.pending_approval.as_ref(), Some(&request));
        assert!(!cancel_token.is_cancelled());
        fixture
            .handle
            .send(allow(request.approval_id))
            .await
            .unwrap();
    }

    let (committed_turn, committed) = loop {
        let event = next_event(&mut events).await;
        match event.payload {
            Event::InputsCommitted { inputs } => break (event.turn_id.unwrap(), inputs),
            Event::ToolCallUpdated {
                tool_call_id,
                status: ToolCallStatus::Finished { .. },
                ..
            } => finished_tools.push(tool_call_id),
            Event::TurnFinished { .. } => panic!("turn ended before injecting steer"),
            _ => {}
        }
    };
    assert!(
        finished_tools
            .iter()
            .map(|id| id.as_str())
            .eq(["one", "two"])
    );
    assert!(
        committed
            .iter()
            .map(|input| input.text.as_str())
            .eq(["steer 1", "steer 2"])
    );
    let second = fixture.model_call("a", "steer 1\n\nsteer 2").await;
    assert_eq!(second.request.current_turn_start, 0);
    assert!(matches!(
        second.request.messages.as_slice(),
        [ChatMessage::User { .. }, ChatMessage::Assistant { tool_calls, .. },
        ChatMessage::ToolResult { tool_call_id: one, .. },
        ChatMessage::ToolResult { tool_call_id: two, .. }, ChatMessage::User { .. }]
        if tool_calls.len() == 2 && one.as_str() == "one" && two.as_str() == "two"
    ));

    let snapshot = fixture.handle.subscribe(&session).await.unwrap().0;
    assert_eq!(snapshot.queued_inputs.len(), 1);
    assert_eq!(snapshot.queued_inputs[0].text, "later");
    for (item, input) in snapshot.items[snapshot.items.len() - 2..]
        .iter()
        .zip(&committed)
    {
        assert_eq!(
            item,
            &Item::UserMessage {
                id: input.item_id.clone(),
                text: input.text.clone()
            }
        );
    }
    let journal = fixture.store.load_journal(&session).await.unwrap();
    assert_eq!(
        journal.last().unwrap().entry,
        JournalEntry::InputsCommitted {
            turn_id: committed_turn,
            inputs: committed,
        }
    );

    end_stream(second.stream());
    turn_events(&mut events).await;
    let next = fixture.model_call("a", "later").await;
    assert_eq!(next.request.current_turn_start, 5);
    end_stream(next.stream());
    turn_events(&mut events).await;
    let live = fixture.handle.subscribe(&session).await.unwrap().0;
    fixture.handle.shutdown().await.unwrap();

    let reopened = Fixture::with_store(None, fixture.store.clone(), fixture.store);
    let rebuilt = reopened.handle.subscribe(&session).await.unwrap().0;
    assert_eq!(rebuilt.items, live.items);
    reopened.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn steer_queued_during_final_reply_starts_the_next_turn() {
    let mut fixture = Fixture::new(None);
    let session = fixture.session("a").await;
    let (_, mut events) = fixture.handle.subscribe(&session).await.unwrap();
    fixture
        .handle
        .send(submit(&session, "first"))
        .await
        .unwrap();
    let first = fixture.model_call("a", "first").await.stream();
    first
        .try_send(Ok(ModelEvent::TextDelta("final reply".into())))
        .unwrap();
    while !matches!(
        next_event(&mut events).await.payload,
        Event::TextDelta { .. }
    ) {}

    fixture
        .handle
        .send(submit_mode(&session, "late steer", InputMode::Steer))
        .await
        .unwrap();
    end_stream(first);
    let first_events = turn_events(&mut events).await;
    assert!(
        !first_events
            .iter()
            .any(|event| matches!(event.payload, Event::InputsCommitted { .. }))
    );
    assert_eq!(
        first_events.last().unwrap().payload,
        Event::TurnFinished {
            outcome: TurnOutcome::Completed
        }
    );
    let next = fixture.model_call("a", "late steer").await;
    assert_eq!(next.request.current_turn_start, 2);
    assert!(matches!(next.request.messages.as_slice(), [
        ChatMessage::User { .. }, ChatMessage::Assistant { text, .. }, ChatMessage::User { .. }
    ] if text == "final reply"));
    end_stream(next.stream());
    let next_events = turn_events(&mut events).await;
    assert!(
        matches!(&next_events[0].payload, Event::TurnStarted { inputs }
        if inputs.len() == 1 && inputs[0].input_id.is_some() && inputs[0].text == "late steer")
    );
    fixture.handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupt_batches_wait_for_cleanup_and_keep_queue_edits() {
    for trigger_by_mode_change in [false, true] {
        let (cleanup_started_tx, mut cleanup_started) = mpsc::unbounded_channel();
        let mut fixture = Fixture::new(Some(TestTool {
            cleanup_started_tx: Some(cleanup_started_tx),
        }));
        let session = fixture.session("a").await;
        let (_, mut events) = fixture.handle.subscribe(&session).await.unwrap();
        fixture
            .handle
            .send(submit(&session, "first"))
            .await
            .unwrap();
        let first = fixture.model_call("a", "first").await;
        let token = first.cancel.clone();
        propose_tool(first.stream());
        fixture
            .find_entry(&session, |entry| {
                matches!(entry, JournalEntry::ToolExecutionStarted { .. }).then_some(())
            })
            .await;
        let old_turn = fixture.started_turn(&session).await;

        let mode = if trigger_by_mode_change {
            InputMode::Followup
        } else {
            InputMode::Interrupt
        };
        fixture
            .handle
            .send(submit_mode(&session, "one", mode))
            .await
            .unwrap();
        let id = fixture
            .handle
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .queued_inputs[0]
            .id
            .clone();
        if trigger_by_mode_change {
            assert!(!token.is_cancelled());
            fixture
                .handle
                .send(set_mode(&session, &id, InputMode::Interrupt))
                .await
                .unwrap();
        }
        let release = timeout(DEADLINE, cleanup_started.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(token.is_cancelled());
        fixture
            .handle
            .send(set_mode(&session, &id, InputMode::Followup))
            .await
            .unwrap();

        for text in ["two", "withdraw"] {
            fixture
                .handle
                .send(submit_mode(&session, text, InputMode::Interrupt))
                .await
                .unwrap();
        }
        fixture
            .handle
            .send(submit(&session, "three"))
            .await
            .unwrap();
        let mut queued = fixture
            .handle
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .queued_inputs;
        let withdrawn = queued.remove(2).id;
        let last = &queued[2].id;
        fixture
            .handle
            .send(set_mode(&session, last, InputMode::Interrupt))
            .await
            .unwrap();
        fixture
            .handle
            .send(set_mode(&session, last, InputMode::Interrupt))
            .await
            .unwrap();
        fixture
            .handle
            .send(Command::RemoveInput {
                command_id: "withdraw".into(),
                session_id: session.clone(),
                input_id: withdrawn.clone(),
            })
            .await
            .unwrap();
        fixture
            .handle
            .send(set_mode(&session, &withdrawn, InputMode::Interrupt))
            .await
            .unwrap();

        let cancelling = fixture.handle.subscribe(&session).await.unwrap().0;
        assert!(!cancelling.queue_paused);
        assert_eq!(cancelling.active_turn.unwrap().id, old_turn);
        assert!(
            cancelling
                .queued_inputs
                .iter()
                .map(|input| (&input.id, input.mode))
                .eq([
                    (&id, InputMode::Followup),
                    (&queued[1].id, InputMode::Interrupt),
                    (last, InputMode::Interrupt)
                ])
        );
        assert!(fixture.model_call_rx.try_recv().is_err());

        release.send(()).unwrap();
        let first_events = turn_events(&mut events).await;
        let queued_first = first_events
            .iter()
            .position(
                |event| matches!(&event.payload, Event::InputQueued { input } if input.id == id),
            )
            .unwrap();
        let cancelling_event = first_events
            .iter()
            .position(|event| {
                matches!(
                    event.payload,
                    Event::TurnPhaseChanged {
                        phase: TurnPhase::Cancelling
                    }
                )
            })
            .unwrap();
        assert!(queued_first < cancelling_event);
        let changes = first_events
            .iter()
            .filter_map(|event| match &event.payload {
                Event::InputModeChanged { input_id, mode } => {
                    assert!(event.turn_id.is_none());
                    Some((input_id, *mode))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let mut expected = vec![(&id, InputMode::Followup), (last, InputMode::Interrupt)];
        if trigger_by_mode_change {
            expected.insert(0, (&id, InputMode::Interrupt));
        }
        assert_eq!(changes, expected);
        let finished = first_events.last().unwrap();
        assert_eq!(finished.turn_id.as_ref(), Some(&old_turn));
        assert_eq!(
            finished.payload,
            Event::TurnFinished {
                outcome: TurnOutcome::Cancelled
            }
        );

        let started = next_event(&mut events).await;
        assert_ne!(started.turn_id.as_ref(), Some(&old_turn));
        assert_eq!(started.event_seq, finished.event_seq + 1);
        assert!(matches!(&started.payload, Event::TurnStarted { inputs }
            if inputs.iter().map(|input| input.input_id.as_ref()).eq(queued.iter().map(|input| Some(&input.id)))));
        let next = fixture.model_call("a", "one\n\ntwo\n\nthree").await;
        assert!(matches!(
            &next.request.messages[next.request.current_turn_start - 1],
            ChatMessage::ToolResult {
                outcome: ToolCallOutcome::CancelledDuringExecution,
                ..
            }
        ));
        end_stream(next.stream());
        turn_events(&mut events).await;
        let snapshot = fixture.handle.subscribe(&session).await.unwrap().0;
        assert!(snapshot.queued_inputs.is_empty());
        assert!(!snapshot.queue_paused);
        assert!(fixture.model_call_rx.try_recv().is_err());
        fixture.handle.shutdown().await.unwrap();
    }
}
