//! Accepts commands across sessions, manages snapshot-based subscriptions, and supervises turn tasks.

mod tasks;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
};

use felo_protocol::{
    Command, Event, EventEnvelope, InputMode, InputSource, QueuedInput, SessionId, SessionSnapshot,
    TaskId, ToolCallOutcome, TurnId, TurnOutcome,
};
/// Error receiving a session event from an [`EventReceiver`].
///
/// [`EventRecvError::Closed`] means the session event broadcast closed, for example
/// during session fault isolation or harness shutdown. [`CoreError::HarnessClosed`]
/// indicates closure of the harness control channel.
pub use tokio::sync::broadcast::error::RecvError as EventRecvError;
use tokio::{
    runtime::Handle,
    sync::{broadcast, mpsc, oneshot, watch},
    task::{Id, JoinSet},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    ApprovalGate, BackgroundTaskManager, ContextBuilder, CoreError, FullHistoryContextBuilder,
    InteractiveApprovalGate, ModelProvider, ProjectInstruction, Session, SessionStore,
    StaticToolProvider, TaskCompletionEvent, TaskStopResponse, ToolProvider, instructions,
    snapshot::SnapshotProjector,
    store::{JournalEntry, JournalRecord, now_ms},
    task::{InternalTaskRequest, NoopBackgroundTaskManager},
    turn::{DEFAULT_MAX_STEPS, PendingTurnInput, SteerRequest, TurnRunner},
};

use tasks::{RuntimeTask, stop_active_tasks};

const REQUEST_CAPACITY: usize = 32;
const EVENT_CAPACITY: usize = 64;
const MAX_IDLE_RUNTIMES: usize = 16;

/// Background actor with exclusive ownership of session turn slots.
struct HarnessActor {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    approval_gate: Arc<dyn ApprovalGate>,
    runner: Arc<TurnRunner>,
    global_instruction_file: Option<PathBuf>,
    sessions: HashMap<SessionId, SessionRuntime>,
    stream_epochs: HashMap<SessionId, u64>,
    running_turns: HashMap<SessionId, RunningTurn>,
    task_sessions: HashMap<Id, SessionId>,
    turn_tasks: JoinSet<Result<(), CoreError>>,
    turn_event_tx: mpsc::UnboundedSender<EventEnvelope>,
    shutdown_done_tx: watch::Sender<bool>,
    background_manager: Arc<dyn BackgroundTaskManager>,
}

/// Required dependencies and optional policies for assembling the harness.
pub struct HarnessBuilder {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    context_builder: Arc<dyn ContextBuilder>,
    approval_gate: Arc<dyn ApprovalGate>,
    tools: Arc<dyn ToolProvider>,
    system_prompt: Option<String>,
    global_instruction_file: Option<PathBuf>,
    max_steps: usize,
    background_manager: Arc<dyn BackgroundTaskManager>,
    task_event_rx: Option<mpsc::UnboundedReceiver<TaskCompletionEvent>>,
}

/// Cloneable control handle to a shared multi-session harness.
///
/// Cloning this handle shares the same background actor. Calling
/// [`shutdown`](Self::shutdown) on any clone shuts down the entire harness.
/// Dropping the last clone initiates asynchronous cleanup without waiting.
/// Await [`shutdown()`](Self::shutdown) to wait for cleanup to finish.
#[derive(Clone)]
pub struct Harness {
    request_tx: mpsc::Sender<ActorRequest>,
    shutdown_done_rx: watch::Receiver<bool>,
}

/// Receives session events after the snapshot's watermark.
///
/// Resubscribe for a fresh snapshot if the receiver lags. See [`EventRecvError`]
/// for the meaning of a closed session broadcast.
pub type EventReceiver = broadcast::Receiver<EventEnvelope>;

type Reply<T> = oneshot::Sender<Result<T, CoreError>>;
type Subscription = (SessionSnapshot, EventReceiver);

enum ActorRequest {
    CreateSession {
        workspace_path: String,
        provider: String,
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
    queued_inputs: VecDeque<QueuedInput>,
    background_tasks: HashMap<TaskId, RuntimeTask>,
    task_fault: Option<String>,
    queue_paused: bool,
    base_instructions: Arc<[ProjectInstruction]>,
    event_broadcast_tx: broadcast::Sender<EventEnvelope>,
}

impl SessionRuntime {
    fn set_queue_paused(&mut self, session_id: &SessionId, paused: bool) {
        if self.queue_paused != paused {
            self.queue_paused = paused;
            self.publish_session_event(session_id.clone(), Event::QueuePausedChanged { paused });
        }
    }

    fn queue_input(
        &mut self,
        session_id: &SessionId,
        mode: InputMode,
        source: InputSource,
        text: String,
    ) {
        let input = QueuedInput {
            id: Uuid::new_v4().to_string().into(),
            mode,
            source,
            text,
        };
        self.queued_inputs.push_back(input.clone());
        self.publish_session_event(session_id.clone(), Event::InputQueued { input });
    }

    fn subscribe(&self) -> Subscription {
        let mut snapshot = self.projector.snapshot().clone();
        snapshot.stream_epoch = self.stream_epoch;
        snapshot.last_event_seq = self.last_event_seq;
        let mut loaded_instructions: Vec<_> = self
            .base_instructions
            .iter()
            .map(ProjectInstruction::summary)
            .collect();
        for instruction in snapshot.loaded_instructions {
            if !loaded_instructions
                .iter()
                .any(|existing| existing.source == instruction.source)
            {
                loaded_instructions.push(instruction);
            }
        }
        snapshot.loaded_instructions = loaded_instructions;
        (snapshot, self.event_broadcast_tx.subscribe())
    }

    fn publish(&mut self, turn_id: &TurnId, event: EventEnvelope) {
        if event.stream_epoch != self.stream_epoch || event.turn_id.as_ref() != Some(turn_id) {
            return;
        }
        self.publish_event(event);
    }

    fn publish_session_event(&mut self, session_id: SessionId, payload: Event) {
        self.publish_event(EventEnvelope {
            session_id,
            turn_id: None,
            stream_epoch: self.stream_epoch,
            event_seq: 0,
            payload,
        });
    }

    fn publish_event(&mut self, mut event: EventEnvelope) {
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
    manually_cancelled: bool,
    has_user_input: bool,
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

    /// Sets the optional instruction file loaded before workspace instructions.
    pub fn global_instruction_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.global_instruction_file = Some(path.into());
        self
    }

    pub fn max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Installs the process supervisor and its channel for final task reports.
    pub fn background_task_manager(
        mut self,
        manager: Arc<dyn BackgroundTaskManager>,
        rx: mpsc::UnboundedReceiver<TaskCompletionEvent>,
    ) -> Self {
        self.background_manager = manager;
        self.task_event_rx = Some(rx);
        self
    }

    pub fn spawn(self, rt: &Handle) -> Harness {
        let (task_request_tx, task_request_rx) = mpsc::unbounded_channel();
        let task_event_rx = self
            .task_event_rx
            .unwrap_or_else(|| mpsc::unbounded_channel().1);
        let (steer_tx, steer_rx) = mpsc::unbounded_channel();
        let mut runner = TurnRunner::new(
            self.provider.clone(),
            self.store.clone(),
            self.context_builder,
            self.approval_gate.clone(),
            self.tools,
            steer_tx,
        )
        .with_max_steps(self.max_steps)
        .with_task_requests(task_request_tx);
        if let Some(prompt) = self.system_prompt {
            runner = runner.with_system_prompt(prompt);
        }

        let (request_tx, request_rx) = mpsc::channel(REQUEST_CAPACITY);
        let (turn_event_tx, turn_event_rx) = mpsc::unbounded_channel();
        let (shutdown_done_tx, shutdown_done_rx) = watch::channel(false);
        let actor = HarnessActor {
            provider: self.provider,
            store: self.store,
            approval_gate: self.approval_gate,
            runner: Arc::new(runner),
            global_instruction_file: self.global_instruction_file,
            sessions: HashMap::new(),
            stream_epochs: HashMap::new(),
            running_turns: HashMap::new(),
            task_sessions: HashMap::new(),
            turn_tasks: JoinSet::new(),
            turn_event_tx,
            shutdown_done_tx,
            background_manager: self.background_manager,
        };
        rt.spawn(actor.run(
            request_rx,
            turn_event_rx,
            steer_rx,
            task_request_rx,
            task_event_rx,
        ));
        Harness {
            request_tx,
            shutdown_done_rx,
        }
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
            global_instruction_file: None,
            max_steps: DEFAULT_MAX_STEPS,
            background_manager: Arc::new(NoopBackgroundTaskManager),
            task_event_rx: None,
        }
    }

    pub async fn create_session(
        &self,
        workspace_path: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
    ) -> Result<Session, CoreError> {
        let workspace_path = workspace_path.into();
        let provider = provider.into();
        let model = model.into();
        self.request(|reply_tx| ActorRequest::CreateSession {
            workspace_path,
            provider,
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

    /// Stops accepting requests and waits for turns and managed processes to finish cleanup.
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

impl HarnessActor {
    async fn run(
        mut self,
        mut request_rx: mpsc::Receiver<ActorRequest>,
        mut turn_event_rx: mpsc::UnboundedReceiver<EventEnvelope>,
        mut steer_rx: mpsc::UnboundedReceiver<SteerRequest>,
        mut task_request_rx: mpsc::UnboundedReceiver<InternalTaskRequest>,
        mut task_event_rx: mpsc::UnboundedReceiver<TaskCompletionEvent>,
    ) {
        let mut shutting_down = false;
        let mut requests_drained = false;
        while !requests_drained || !self.turn_tasks.is_empty() {
            enum Input {
                Request(Option<ActorRequest>),
                Event(EventEnvelope),
                Steer(SteerRequest),
                TaskRequest(InternalTaskRequest),
                TaskEvent(TaskCompletionEvent),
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
                    let session_id = self.remove_turn(task_id, failed);
                    if !failed && self.sessions.contains_key(&session_id) && !shutting_down && !request_rx.is_closed() {
                        self.start_queued_turn_if_ready(session_id);
                    }
                    self.evict_idle(MAX_IDLE_RUNTIMES);
                }
                input = async {
                    tokio::select! {
                        request = request_rx.recv(), if !requests_drained => Input::Request(request),
                        Some(event) = turn_event_rx.recv() => Input::Event(event),
                        Some(request) = steer_rx.recv() => Input::Steer(request),
                        Some(request) = task_request_rx.recv() => Input::TaskRequest(request),
                        Some(event) = task_event_rx.recv() => Input::TaskEvent(event),
                    }
                } => match input {
                    Input::Event(event) => self.publish(event),
                    Input::Steer(request) => self.reserve_steer(request),
                    Input::TaskRequest(request) => {
                        if matches!(request, InternalTaskRequest::Register(_)) {
                            // Preserve the originating turn's event order before committing its tool result.
                            for _ in 0..turn_event_rx.len() {
                                self.publish(turn_event_rx.try_recv().expect("only the actor consumes turn events"));
                            }
                        }
                        self.handle_task_request(request).await;
                    }
                    Input::TaskEvent(event) => {
                        self.finish_task(event, shutting_down || request_rx.is_closed()).await;
                        self.evict_idle(MAX_IDLE_RUNTIMES);
                    }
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
                            shutting_down = true;
                            self.cancel_turns();
                        }
                    }
                },
            }
        }
        // A shutdown caller can still arrive after the request queue closes. Wait for
        // queued requests and turn tasks to finish before acknowledging shutdown.
        self.background_manager.shutdown().await;
        while let Ok(event) = task_event_rx.try_recv() {
            self.finish_task(event, true).await;
        }
        self.sessions.clear();
        let _ = self.shutdown_done_tx.send(true);
    }

    fn cancel_turns(&self) {
        for running in self.running_turns.values() {
            running.cancel.cancel();
        }
    }

    fn reserve_steer(&mut self, request: SteerRequest) {
        let mut inputs = Vec::new();
        if let Some(running) = self.running_turns.get_mut(&request.session_id)
            && running.turn_id == request.turn_id
            && !running.cancel.is_cancelled()
        {
            let runtime = self
                .sessions
                .get_mut(&request.session_id)
                .expect("an active turn has a mounted session");
            runtime.queued_inputs.retain(|input| {
                if input.mode != InputMode::Steer {
                    return true;
                }
                running.has_user_input |= matches!(input.source, InputSource::User);
                inputs.push(input.clone());
                false
            });
        }
        let _ = request.reply_tx.send(inputs);
    }

    fn preempt_turn(&self, session_id: &SessionId) {
        if let Some(running) = self.running_turns.get(session_id)
            && !running.cancel.is_cancelled()
            && self.sessions[session_id]
                .projector
                .snapshot()
                .last_turn
                .as_ref()
                .is_none_or(|last| last.id != running.turn_id)
        {
            running.cancel.cancel();
        }
    }

    async fn handle_request(&mut self, request: ActorRequest) {
        match request {
            ActorRequest::CreateSession {
                workspace_path,
                provider,
                model,
                reply_tx,
            } => {
                let _ = reply_tx.send(self.create_session(workspace_path, provider, model).await);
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
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        if !self.provider.supports_provider(&provider) {
            return Err(CoreError::UnsupportedProvider {
                session_id: None,
                provider,
            });
        }
        let now = now_ms()?;
        let session = Session {
            id: Uuid::new_v4().to_string().into(),
            workspace_path,
            provider,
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
            Command::UpdateSessionModel {
                session_id,
                provider,
                model,
                ..
            } => {
                if self.running_turns.contains_key(&session_id) {
                    return Err(CoreError::SessionBusy(session_id));
                }
                if !self.provider.supports_provider(&provider) {
                    return Err(CoreError::UnsupportedProvider {
                        session_id: Some(session_id),
                        provider,
                    });
                }
                let updated = self
                    .store
                    .update_session_model(&session_id, provider, model)
                    .await?;
                if let Some(runtime) = self.sessions.get_mut(&session_id) {
                    runtime.publish_session_event(
                        session_id,
                        Event::SessionModelUpdated {
                            provider: updated.provider,
                            model: updated.model,
                        },
                    );
                }
            }
            Command::Submit {
                session_id,
                text,
                mode,
                ..
            } => {
                let busy = self.running_turns.contains_key(&session_id);
                let runtime = self.mount(&session_id).await?;
                if busy {
                    runtime.queue_input(&session_id, mode, InputSource::User, text);
                    if mode == InputMode::Interrupt {
                        self.preempt_turn(&session_id);
                    }
                } else {
                    runtime.set_queue_paused(&session_id, false);
                    self.start_turn(
                        session_id,
                        Some(PendingTurnInput {
                            input_id: None,
                            source: InputSource::User,
                            text,
                        }),
                    );
                }
            }
            Command::SetInputMode {
                session_id,
                input_id,
                mode,
                ..
            } => {
                if let Some(runtime) = self.sessions.get_mut(&session_id)
                    && let Some(input) = runtime
                        .queued_inputs
                        .iter_mut()
                        .find(|input| input.id == input_id)
                    && input.mode != mode
                {
                    input.mode = mode;
                    runtime.publish_session_event(
                        session_id.clone(),
                        Event::InputModeChanged { input_id, mode },
                    );
                    if mode == InputMode::Interrupt {
                        self.preempt_turn(&session_id);
                    }
                }
            }
            Command::RemoveInput {
                session_id,
                input_id,
                ..
            } => {
                if let Some(runtime) = self.sessions.get_mut(&session_id)
                    && let Some(index) = runtime
                        .queued_inputs
                        .iter()
                        .position(|input| input.id == input_id)
                {
                    runtime.queued_inputs.remove(index);
                    runtime.publish_session_event(session_id, Event::InputRemoved { input_id });
                }
            }
            Command::ResumeQueue { session_id, .. } => {
                self.mount(&session_id)
                    .await?
                    .set_queue_paused(&session_id, false);
                self.start_queued_turn_if_ready(session_id);
            }
            Command::StopTask {
                session_id,
                task_id,
                ..
            } => {
                self.stop_task(&session_id, &task_id);
            }
            Command::Cancel {
                session_id,
                turn_id,
                ..
            } => {
                if let Some(running) = self.running_turns.get_mut(&session_id)
                    && running.turn_id == turn_id
                    && !running.manually_cancelled
                {
                    let runtime = self
                        .sessions
                        .get_mut(&session_id)
                        .expect("an active turn has a mounted session");
                    if runtime
                        .projector
                        .snapshot()
                        .last_turn
                        .as_ref()
                        .is_none_or(|last| last.id != turn_id)
                    {
                        running.manually_cancelled = true;
                        if !running.cancel.is_cancelled() {
                            running.cancel.cancel();
                        }
                        runtime.set_queue_paused(&session_id, true);
                        let mut removed = Vec::new();
                        runtime.queued_inputs.retain(|input| {
                            if matches!(input.source, InputSource::User) {
                                return true;
                            }
                            removed.push(input.id.clone());
                            false
                        });
                        for input_id in removed {
                            runtime.publish_session_event(
                                session_id.clone(),
                                Event::InputRemoved { input_id },
                            );
                        }
                    }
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

    async fn mount(&mut self, session_id: &SessionId) -> Result<&mut SessionRuntime, CoreError> {
        if !self.sessions.contains_key(session_id) {
            let session = self.store.get_session(session_id).await?;
            if !self.provider.supports_provider(&session.provider) {
                return Err(CoreError::UnsupportedProvider {
                    session_id: Some(session_id.clone()),
                    provider: session.provider,
                });
            }
            let global_file = self.global_instruction_file.clone();
            let workspace_root = PathBuf::from(&session.workspace_path);
            let (records_result, base_result) = tokio::join!(
                self.store.load_journal(session_id),
                tokio::task::spawn_blocking(move || {
                    instructions::load_base(global_file.as_deref(), &workspace_root)
                }),
            );
            let records = records_result?;
            let base_instructions: Arc<[ProjectInstruction]> = base_result
                .map_err(|error| {
                    CoreError::Store(format!("base instruction task failed: {error}"))
                })?
                .into();
            let mut projector = SnapshotProjector::from_records(&session, &records)?;
            if !self.running_turns.contains_key(session_id) {
                self.reconcile_unfinished_turn(session_id, &records, &mut projector)
                    .await?;
            }
            let background_tasks = self
                .recover_tasks(session_id, &records, &mut projector)
                .await?;
            self.evict_idle(MAX_IDLE_RUNTIMES - 1);
            let stream_epoch = self.stream_epochs.entry(session_id.clone()).or_default();
            *stream_epoch = stream_epoch.checked_add(1).expect("stream_epoch overflow");
            self.sessions.insert(
                session_id.clone(),
                SessionRuntime {
                    stream_epoch: *stream_epoch,
                    last_event_seq: 0,
                    projector,
                    queued_inputs: VecDeque::new(),
                    background_tasks,
                    task_fault: None,
                    queue_paused: false,
                    base_instructions,
                    event_broadcast_tx: broadcast::channel(EVENT_CAPACITY).0,
                },
            );
        }
        let runtime = self
            .sessions
            .get_mut(session_id)
            .expect("session is mounted");
        if let Some(error) = &runtime.task_fault {
            return Err(CoreError::Store(error.clone()));
        }
        Ok(runtime)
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
                || !runtime.queued_inputs.is_empty()
                || runtime
                    .background_tasks
                    .values()
                    .any(RuntimeTask::is_active)
                || runtime.queue_paused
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

    fn start_queued_turn_if_ready(&mut self, session_id: SessionId) {
        let runtime = &self.sessions[&session_id];
        if !self.running_turns.contains_key(&session_id)
            && !runtime.queue_paused
            && !runtime.queued_inputs.is_empty()
        {
            self.start_turn(session_id, None);
        }
    }

    fn start_turn(&mut self, session_id: SessionId, fresh_input: Option<PendingTurnInput>) {
        let runtime = self
            .sessions
            .get_mut(&session_id)
            .expect("session is mounted");
        // Reserve the batch for this turn. The public projection removes it only
        // when TurnStarted arrives after the journal append succeeds.
        let inputs: Vec<_> = runtime
            .queued_inputs
            .drain(..)
            .map(|input| PendingTurnInput {
                input_id: Some(input.id),
                source: input.source,
                text: input.text,
            })
            .chain(fresh_input)
            .collect();
        let has_user_input = inputs
            .iter()
            .any(|input| matches!(input.source, InputSource::User));
        let stream_epoch = runtime.stream_epoch;
        let base_instructions = Arc::clone(&runtime.base_instructions);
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
                    inputs,
                    &emit,
                    run_cancel,
                    base_instructions,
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
                manually_cancelled: false,
                has_user_input,
            },
        );
    }

    fn remove_turn(&mut self, task_id: Id, failed: bool) -> SessionId {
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
        if (failed || self.sessions[&session_id].task_fault.is_some())
            && let Some(runtime) = self.sessions.remove(&session_id)
        {
            stop_active_tasks(self.background_manager.as_ref(), &runtime.background_tasks);
        }
        session_id
    }
}

#[cfg(test)]
mod tests;
