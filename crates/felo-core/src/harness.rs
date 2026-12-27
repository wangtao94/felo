//! Accepts commands across sessions, manages snapshot-based subscriptions, and supervises turn tasks.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use felo_protocol::{
    Command, EventEnvelope, SessionId, SessionSnapshot, ToolCallOutcome, TurnId, TurnOutcome,
};
pub use tokio::sync::broadcast::error::RecvError as EventRecvError;
use tokio::{
    runtime::Handle,
    sync::{broadcast, mpsc, oneshot, watch},
    task::{Id, JoinSet},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    ApprovalGate, ContextBuilder, CoreError, FullHistoryContextBuilder, InteractiveApprovalGate,
    ModelProvider, Session, SessionStore, SnapshotProjector, StaticToolProvider, ToolProvider,
    store::{JournalEntry, JournalRecord, now_ms},
    turn::{DEFAULT_MAX_STEPS, TurnRunner},
};

const REQUEST_CAPACITY: usize = 32;
const EVENT_CAPACITY: usize = 64;
const MAX_IDLE_RUNTIMES: usize = 16;

/// Background actor with exclusive ownership of session turn slots.
pub struct Harness {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    approval_gate: Arc<dyn ApprovalGate>,
    runner: Arc<TurnRunner>,
    sessions: HashMap<SessionId, SessionRuntime>,
    stream_epochs: HashMap<SessionId, u64>,
    running_turns: HashMap<SessionId, RunningTurn>,
    task_sessions: HashMap<Id, SessionId>,
    turn_tasks: JoinSet<Result<(), CoreError>>,
    turn_event_tx: mpsc::UnboundedSender<EventEnvelope>,
    shutdown_done_tx: watch::Sender<bool>,
}

/// Required dependencies and optional policies for assembling the harness.
pub struct HarnessBuilder {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    context_builder: Arc<dyn ContextBuilder>,
    approval_gate: Arc<dyn ApprovalGate>,
    tools: Arc<dyn ToolProvider>,
    system_prompt: Option<String>,
    max_steps: usize,
}

/// Cloneable handle for submitting session requests and commands to the background actor.
#[derive(Clone)]
pub struct HarnessHandle {
    request_tx: mpsc::Sender<ActorRequest>,
    shutdown_done_rx: watch::Receiver<bool>,
}

/// Receives events after the snapshot's watermark. Resubscribe for a fresh snapshot if the receiver lags.
pub type EventReceiver = broadcast::Receiver<EventEnvelope>;

type Reply<T> = oneshot::Sender<Result<T, CoreError>>;
type Subscription = (SessionSnapshot, EventReceiver);

enum ActorRequest {
    CreateSession {
        workspace_path: String,
        model: String,
        reply_tx: Reply<Session>,
    },
    ListSessions(Reply<Vec<Session>>),
    Subscribe(SessionId, Reply<Subscription>),
    Command(Command, Reply<()>),
    Shutdown,
}

impl ActorRequest {
    fn reject_closed(self) {
        match self {
            Self::CreateSession { reply_tx, .. } => {
                let _ = reply_tx.send(Err(CoreError::HarnessClosed));
            }
            Self::ListSessions(reply_tx) => {
                let _ = reply_tx.send(Err(CoreError::HarnessClosed));
            }
            Self::Subscribe(_, reply_tx) => {
                let _ = reply_tx.send(Err(CoreError::HarnessClosed));
            }
            Self::Command(_, reply_tx) => {
                let _ = reply_tx.send(Err(CoreError::HarnessClosed));
            }
            Self::Shutdown => {}
        }
    }
}

struct SessionRuntime {
    stream_epoch: u64,
    last_event_seq: u64,
    projector: SnapshotProjector,
    event_broadcast_tx: broadcast::Sender<EventEnvelope>,
}

impl SessionRuntime {
    fn subscribe(&self) -> Subscription {
        let mut snapshot = self.projector.snapshot().clone();
        snapshot.stream_epoch = self.stream_epoch;
        snapshot.last_event_seq = self.last_event_seq;
        (snapshot, self.event_broadcast_tx.subscribe())
    }

    fn publish(&mut self, turn_id: &TurnId, mut event: EventEnvelope) {
        if event.stream_epoch != self.stream_epoch || event.turn_id.as_ref() != Some(turn_id) {
            return;
        }
        self.last_event_seq = self
            .last_event_seq
            .checked_add(1)
            .expect("event_seq overflow");
        event.event_seq = self.last_event_seq;
        self.projector
            .apply_event(event.turn_id.as_ref(), &event.payload);
        let _ = self.event_broadcast_tx.send(event);
    }
}

struct RunningTurn {
    turn_id: TurnId,
    task_id: Id,
    cancel: CancellationToken,
}

impl HarnessBuilder {
    pub fn context_builder(mut self, builder: Arc<dyn ContextBuilder>) -> Self {
        self.context_builder = builder;
        self
    }

    pub fn approval_gate(mut self, gate: Arc<dyn ApprovalGate>) -> Self {
        self.approval_gate = gate;
        self
    }

    pub fn tools(mut self, tools: Arc<dyn ToolProvider>) -> Self {
        self.tools = tools;
        self
    }

    pub fn system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    pub fn max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    pub fn spawn(self, rt: &Handle) -> HarnessHandle {
        let mut runner = TurnRunner::new(
            self.provider.clone(),
            self.store.clone(),
            self.context_builder,
            self.approval_gate.clone(),
            self.tools,
        )
        .with_max_steps(self.max_steps);
        if let Some(prompt) = self.system_prompt {
            runner = runner.with_system_prompt(prompt);
        }

        let (request_tx, request_rx) = mpsc::channel(REQUEST_CAPACITY);
        let (turn_event_tx, turn_event_rx) = mpsc::unbounded_channel();
        let (shutdown_done_tx, shutdown_done_rx) = watch::channel(false);
        let harness = Harness {
            provider: self.provider,
            store: self.store,
            approval_gate: self.approval_gate,
            runner: Arc::new(runner),
            sessions: HashMap::new(),
            stream_epochs: HashMap::new(),
            running_turns: HashMap::new(),
            task_sessions: HashMap::new(),
            turn_tasks: JoinSet::new(),
            turn_event_tx,
            shutdown_done_tx,
        };
        rt.spawn(harness.run(request_rx, turn_event_rx));
        HarnessHandle {
            request_tx,
            shutdown_done_rx,
        }
    }
}

impl HarnessHandle {
    pub async fn create_session(
        &self,
        workspace_path: impl Into<String>,
        model: impl Into<String>,
    ) -> Result<Session, CoreError> {
        let workspace_path = workspace_path.into();
        let model = model.into();
        self.request(|reply_tx| ActorRequest::CreateSession {
            workspace_path,
            model,
            reply_tx,
        })
        .await
    }

    pub async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.request(ActorRequest::ListSessions).await
    }

    /// Atomically obtains a session snapshot and a receiver for later events in the same epoch.
    pub async fn subscribe(
        &self,
        session_id: &SessionId,
    ) -> Result<(SessionSnapshot, EventReceiver), CoreError> {
        self.request(|reply_tx| ActorRequest::Subscribe(session_id.clone(), reply_tx))
            .await
    }

    /// Waits for the actor to acknowledge command acceptance.
    pub async fn send(&self, command: Command) -> Result<(), CoreError> {
        self.request(|reply_tx| ActorRequest::Command(command, reply_tx))
            .await
    }

    /// Stops accepting requests and waits for all background turns to finish cleanup.
    pub async fn shutdown(&self) -> Result<(), CoreError> {
        let _ = self.request_tx.send(ActorRequest::Shutdown).await;
        let mut shutdown_done_rx = self.shutdown_done_rx.clone();
        shutdown_done_rx
            .wait_for(|&done| done)
            .await
            .map(|_| ())
            .map_err(|_| CoreError::HarnessClosed)
    }

    async fn request<T>(
        &self,
        make_request: impl FnOnce(Reply<T>) -> ActorRequest,
    ) -> Result<T, CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.request_tx
            .send(make_request(reply_tx))
            .await
            .map_err(|_| CoreError::HarnessClosed)?;
        reply_rx.await.map_err(|_| CoreError::HarnessClosed)?
    }
}

impl Harness {
    pub fn builder(
        provider: Arc<dyn ModelProvider>,
        store: Arc<dyn SessionStore>,
    ) -> HarnessBuilder {
        HarnessBuilder {
            provider,
            store,
            context_builder: Arc::new(FullHistoryContextBuilder),
            approval_gate: Arc::new(InteractiveApprovalGate::new()),
            tools: Arc::new(StaticToolProvider::new()),
            system_prompt: None,
            max_steps: DEFAULT_MAX_STEPS,
        }
    }

    async fn run(
        mut self,
        mut request_rx: mpsc::Receiver<ActorRequest>,
        mut turn_event_rx: mpsc::UnboundedReceiver<EventEnvelope>,
    ) {
        let mut shutting_down = false;
        let mut requests_drained = false;
        while !requests_drained || !self.turn_tasks.is_empty() {
            enum Input {
                Request(Option<ActorRequest>),
                Event(EventEnvelope),
            }
            tokio::select! {
                // Reap finished tasks first so the next submission sees the freed slot.
                biased;
                Some(joined) = self.turn_tasks.join_next_with_id() => {
                    let (task_id, failed) = match joined {
                        Ok((task_id, Ok(()))) => {
                            // A successful task has queued all its events. Apply them before freeing its slot.
                            for _ in 0..turn_event_rx.len() {
                                self.publish(turn_event_rx.try_recv().expect("only the actor consumes turn events"));
                            }
                            (task_id, false)
                        }
                        Ok((task_id, Err(_))) => (task_id, true),
                        Err(error) => (error.id(), true),
                    };
                    self.remove_turn(task_id, failed);
                    self.evict_idle(MAX_IDLE_RUNTIMES);
                }
                input = async {
                    tokio::select! {
                        request = request_rx.recv(), if !requests_drained => Input::Request(request),
                        Some(event) = turn_event_rx.recv() => Input::Event(event),
                    }
                } => match input {
                    Input::Event(event) => self.publish(event),
                    Input::Request(Some(request)) if shutting_down => request.reject_closed(),
                    Input::Request(Some(ActorRequest::Shutdown)) => {
                        shutting_down = true;
                        request_rx.close();
                        self.cancel_turns();
                    }
                    Input::Request(Some(request)) => {
                        self.handle_request(request).await;
                        self.evict_idle(MAX_IDLE_RUNTIMES);
                    }
                    Input::Request(None) => {
                        requests_drained = true;
                        if !shutting_down {
                            self.cancel_turns();
                        }
                    }
                },
            }
        }
        // A shutdown caller can still arrive after the request queue closes. Wait for
        // queued requests and turn tasks to finish before acknowledging shutdown.
        self.sessions.clear();
        let _ = self.shutdown_done_tx.send(true);
    }

    fn cancel_turns(&self) {
        for running in self.running_turns.values() {
            running.cancel.cancel();
        }
    }

    async fn handle_request(&mut self, request: ActorRequest) {
        match request {
            ActorRequest::CreateSession {
                workspace_path,
                model,
                reply_tx,
            } => {
                let _ = reply_tx.send(self.create_session(workspace_path, model).await);
            }
            ActorRequest::ListSessions(reply_tx) => {
                let _ = reply_tx.send(self.store.list_sessions().await);
            }
            ActorRequest::Subscribe(session_id, reply_tx) => {
                let result = self
                    .mount(&session_id)
                    .await
                    .map(|runtime| runtime.subscribe());
                let _ = reply_tx.send(result);
            }
            ActorRequest::Command(command, reply_tx) => {
                let _ = reply_tx.send(self.accept_command(command).await);
            }
            ActorRequest::Shutdown => unreachable!("the actor loop handles shutdown requests"),
        }
    }

    async fn create_session(
        &self,
        workspace_path: String,
        model: String,
    ) -> Result<Session, CoreError> {
        let now = now_ms()?;
        let session = Session {
            id: Uuid::new_v4().to_string().into(),
            workspace_path,
            provider: self.provider.provider_name().to_string(),
            model,
            created_at_ms: now,
            updated_at_ms: now,
        };
        self.store.create_session(session.clone()).await?;
        Ok(session)
    }

    async fn accept_command(&mut self, command: Command) -> Result<(), CoreError> {
        match command {
            Command::OpenSession { session_id, .. } => {
                self.mount(&session_id).await?;
            }
            Command::Submit {
                session_id, text, ..
            } => {
                if self.running_turns.contains_key(&session_id) {
                    return Err(CoreError::SessionBusy(session_id));
                }
                let stream_epoch = self.mount(&session_id).await?.stream_epoch;
                self.start_turn(session_id, stream_epoch, text);
            }
            Command::Cancel {
                session_id,
                turn_id,
                ..
            } => {
                if let Some(running) = self.running_turns.get(&session_id)
                    && running.turn_id == turn_id
                {
                    running.cancel.cancel();
                }
            }
            Command::ResolveApproval {
                approval_id,
                decision,
                ..
            } => {
                self.approval_gate.resolve(&approval_id, decision);
            }
        }
        Ok(())
    }

    async fn mount(&mut self, session_id: &SessionId) -> Result<&SessionRuntime, CoreError> {
        if !self.sessions.contains_key(session_id) {
            let session = self.store.get_session(session_id).await?;
            let expected = self.provider.provider_name();
            if session.provider != expected {
                return Err(CoreError::ProviderMismatch {
                    session_id: session_id.clone(),
                    expected: expected.to_owned(),
                    actual: session.provider,
                });
            }
            let records = self.store.load_journal(session_id).await?;
            let mut projector = SnapshotProjector::from_records(&session, &records)?;
            if !self.running_turns.contains_key(session_id) {
                self.reconcile_unfinished_turn(session_id, &records, &mut projector)
                    .await?;
            }
            self.evict_idle(MAX_IDLE_RUNTIMES - 1);
            let stream_epoch = self.stream_epochs.entry(session_id.clone()).or_default();
            *stream_epoch = stream_epoch.checked_add(1).expect("stream_epoch overflow");
            self.sessions.insert(
                session_id.clone(),
                SessionRuntime {
                    stream_epoch: *stream_epoch,
                    last_event_seq: 0,
                    projector,
                    event_broadcast_tx: broadcast::channel(EVENT_CAPACITY).0,
                },
            );
        }
        Ok(&self.sessions[session_id])
    }

    async fn reconcile_unfinished_turn(
        &self,
        session_id: &SessionId,
        records: &[JournalRecord],
        projector: &mut SnapshotProjector,
    ) -> Result<(), CoreError> {
        let Some(active) = &projector.snapshot().active_turn else {
            return Ok(());
        };
        let turn_id = &active.id;
        let start = records
            .iter()
            .rposition(|record| matches!(&record.entry, JournalEntry::TurnStarted { .. }))
            .expect("an active journal turn has a start record");
        let tail = &records[start + 1..];
        let mut started = HashSet::new();
        let mut finished = HashSet::new();
        for record in tail {
            match &record.entry {
                JournalEntry::ToolExecutionStarted {
                    turn_id: id,
                    item_id,
                } if id == turn_id => {
                    started.insert(item_id);
                }
                JournalEntry::ToolExecutionFinished {
                    turn_id: id,
                    item_id,
                    ..
                } if id == turn_id => {
                    finished.insert(item_id);
                }
                _ => {}
            }
        }
        let mut entries = Vec::new();
        for record in tail {
            if let JournalEntry::ToolCallProposed {
                turn_id: id,
                item_id,
                ..
            } = &record.entry
                && id == turn_id
                && !finished.contains(item_id)
            {
                let outcome = if started.contains(item_id) {
                    ToolCallOutcome::InterruptedUnknown
                } else {
                    ToolCallOutcome::CancelledBeforeExecution
                };
                entries.push(JournalEntry::ToolExecutionFinished {
                    turn_id: turn_id.clone(),
                    item_id: item_id.clone(),
                    outcome,
                });
            }
        }
        entries.push(JournalEntry::TurnFinished {
            turn_id: turn_id.clone(),
            outcome: TurnOutcome::Failed,
        });
        for record in self.store.append_entries(session_id, entries).await? {
            projector.apply_entry(&record.entry)?;
        }
        Ok(())
    }

    fn evict_idle(&mut self, limit: usize) {
        let mut idle = 0;
        self.sessions.retain(|id, runtime| {
            // The journal can contain unfinished turns. Only the task slot tracks a live turn.
            if self.running_turns.contains_key(id)
                || runtime.event_broadcast_tx.receiver_count() > 0
            {
                return true;
            }
            idle += 1;
            idle <= limit
        });
    }

    fn publish(&mut self, event: EventEnvelope) {
        if let Some(runtime) = self.sessions.get_mut(&event.session_id)
            && let Some(running) = self.running_turns.get(&event.session_id)
        {
            runtime.publish(&running.turn_id, event);
        }
    }

    fn start_turn(&mut self, session_id: SessionId, stream_epoch: u64, text: String) {
        let turn_id = TurnId::from(Uuid::new_v4().to_string());
        let cancel = CancellationToken::new();
        let run_session_id = session_id.clone();
        let run_turn_id = turn_id.clone();
        let run_cancel = cancel.clone();
        let runner = self.runner.clone();
        let turn_event_tx = self.turn_event_tx.clone();
        let task = self.turn_tasks.spawn(async move {
            let emit = |payload| {
                let _ = turn_event_tx.send(EventEnvelope {
                    session_id: run_session_id.clone(),
                    turn_id: Some(run_turn_id.clone()),
                    stream_epoch,
                    event_seq: 0,
                    payload,
                });
            };
            runner
                .run(
                    &run_session_id,
                    run_turn_id.clone(),
                    text,
                    &emit,
                    run_cancel,
                )
                .await
                .map(|_| ())
        });
        let task_id = task.id();
        // The actor records both mappings before it can reap the task, even if the task finishes first.
        self.task_sessions.insert(task_id, session_id.clone());
        self.running_turns.insert(
            session_id,
            RunningTurn {
                turn_id,
                task_id,
                cancel,
            },
        );
    }

    fn remove_turn(&mut self, task_id: Id, failed: bool) {
        // After a panic, the join error still carries the task ID needed to remove both mappings.
        let session_id = self
            .task_sessions
            .remove(&task_id)
            .expect("turn task has a registered session");
        let running = self
            .running_turns
            .remove(&session_id)
            .expect("session has a registered turn task");
        debug_assert_eq!(running.task_id, task_id);
        if failed {
            self.sessions.remove(&session_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use felo_protocol::Event;

    #[tokio::test]
    async fn shutdown_requires_an_acknowledgement_even_after_the_actor_closes() {
        for done in [false, true] {
            let (request_tx, request_rx) = mpsc::channel(1);
            let (shutdown_done_tx, shutdown_done_rx) = watch::channel(done);
            let handle = HarnessHandle {
                request_tx,
                shutdown_done_rx,
            };
            drop(request_rx);
            drop(shutdown_done_tx);
            if done {
                handle.shutdown().await.unwrap();
                handle.shutdown().await.unwrap();
            } else {
                assert!(matches!(
                    handle.shutdown().await,
                    Err(CoreError::HarnessClosed)
                ));
            }
        }
    }

    #[test]
    fn stale_events_do_not_change_the_runtime_or_reach_subscribers() {
        let session = Session {
            id: "session".into(),
            workspace_path: ".".into(),
            provider: "test".into(),
            model: "test".into(),
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        let mut runtime = SessionRuntime {
            stream_epoch: 2,
            last_event_seq: 0,
            projector: SnapshotProjector::new(&session),
            event_broadcast_tx: broadcast::channel(EVENT_CAPACITY).0,
        };
        let (before, mut receiver) = runtime.subscribe();
        let turn_id = TurnId::from("current");
        let mut event = EventEnvelope {
            session_id: session.id,
            turn_id: Some(turn_id.clone()),
            stream_epoch: 1,
            event_seq: 0,
            payload: Event::TurnStarted {
                user_item_id: "item".into(),
                text: "hello".into(),
            },
        };
        runtime.publish(&turn_id, event.clone());
        assert_eq!(runtime.subscribe().0, before);
        assert_eq!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );

        event.stream_epoch = 2;
        event.turn_id = Some("previous".into());
        runtime.publish(&turn_id, event.clone());
        assert_eq!(runtime.subscribe().0, before);
        assert_eq!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        );

        event.turn_id = Some(turn_id.clone());
        runtime.publish(&turn_id, event.clone());
        event.event_seq = 1;
        assert_eq!(receiver.try_recv(), Ok(event));
        let (after, _) = runtime.subscribe();
        assert_eq!(after.last_event_seq, 1);
        assert_eq!(after.active_turn.unwrap().id, turn_id);
    }
}
