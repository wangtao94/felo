#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::{
    collections::VecDeque,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ApprovalGate, BackgroundTaskManager, ChatMessage, CoreError, EventReceiver, EventRecvError,
    Harness, InMemorySessionStore, JournalEntry, JournalRecord, ModelEvent, ModelProvider,
    ModelRequest, ModelStream, PendingApproval, ProposedToolCall, ProviderError, Session,
    SessionStore, SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason, Tool,
};
use felo_protocol::{
    ApprovalDecision, ApprovalRequest, BackgroundStartReason, BackgroundTaskStatus, Command,
    CommittedInput, Event, InputMode, InputSource, Item, QueuedInput, SessionId, TaskId,
    TaskSummary, ToolCallOutcome, ToolCallStatus, ToolOutput, TurnId, TurnOutcome,
};
use felo_tools::{
    BackgroundShellConfig, ReadTaskOutputTool, ShellConfig, ShellTaskSupervisor, ShellTool,
    StopTaskTool,
};
use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process, test_kill_process},
};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const TEST_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<ScriptStep>>,
    requests: Mutex<Vec<ModelRequest>>,
    calls: AtomicUsize,
}

enum ScriptStep {
    Event(ModelEvent),
    Hold(oneshot::Receiver<()>, ModelEvent),
}

impl Script {
    fn tool_turn(&self, tool: &str, arguments: Value) {
        self.tool_step(tool, arguments);
        self.text_turn();
    }

    fn tool_step(&self, tool: &str, arguments: Value) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ScriptStep::Event(ModelEvent::ToolCallComplete(
                ProposedToolCall {
                    id: "call".into(),
                    name: tool.into(),
                    arguments,
                },
            )));
    }

    fn text_turn(&self) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ScriptStep::Event(ModelEvent::Done {
                stop_reason: StopReason::EndTurn,
            }));
    }

    fn hold_turn(&self) -> oneshot::Sender<()> {
        let (release, hold) = oneshot::channel();
        self.steps.lock().unwrap().push_back(ScriptStep::Hold(
            hold,
            ModelEvent::Done {
                stop_reason: StopReason::EndTurn,
            },
        ));
        release
    }

    fn hold_shell(&self, command: String) -> oneshot::Sender<()> {
        let (release, hold) = oneshot::channel();
        self.steps.lock().unwrap().push_back(ScriptStep::Hold(
            hold,
            ModelEvent::ToolCallComplete(ProposedToolCall {
                id: "held-shell".into(),
                name: "shell".into(),
                arguments: json!({"command": command, "background": true}),
            }),
        ));
        release
    }

    fn last_user_input(&self) -> String {
        let requests = self.requests.lock().unwrap();
        requests
            .last()
            .unwrap()
            .messages
            .iter()
            .rev()
            .find_map(|message| match message {
                ChatMessage::User { text } => Some(text.clone()),
                _ => None,
            })
            .expect("model request contains input")
    }
}

#[async_trait]
impl ModelProvider for Script {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "script"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        self.calls.fetch_add(1, Ordering::Relaxed);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request");
        let (tx, rx) = mpsc::channel(2);
        let emit = move |event| {
            let tool_call = matches!(event, ModelEvent::ToolCallComplete(_));
            let _ = tx.try_send(Ok(event));
            if tool_call {
                let _ = tx.try_send(Ok(ModelEvent::Done {
                    stop_reason: StopReason::ToolUse,
                }));
            }
        };
        match step {
            ScriptStep::Event(event) => emit(event),
            ScriptStep::Hold(hold, event) => {
                tokio::spawn(async move {
                    if hold.await.is_ok() {
                        emit(event);
                    }
                });
            }
        }
        Ok(rx)
    }
}

#[derive(Default)]
struct CountApprovals(AtomicUsize);

impl ApprovalGate for CountApprovals {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(PendingApproval::immediate(ApprovalDecision::AllowOnce))
    }
}

struct Fixture {
    harness: Harness,
    provider: Arc<Script>,
    approvals: Arc<CountApprovals>,
    store: Arc<dyn SessionStore>,
    root: tempfile::TempDir,
}

impl Fixture {
    fn new(config: BackgroundShellConfig, foreground: Duration) -> Self {
        Self::with_store(config, foreground, Arc::new(InMemorySessionStore::new()))
    }

    fn with_store(
        config: BackgroundShellConfig,
        foreground: Duration,
        store: Arc<dyn SessionStore>,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let supervisor = Arc::new(ShellTaskSupervisor::new(
            root.path().join("logs"),
            config,
            event_tx,
        ));
        let tools: [Arc<dyn Tool>; 3] = [
            Arc::new(ShellTool::with_supervisor(
                supervisor.clone(),
                ShellConfig {
                    default_timeout: foreground,
                    ..ShellConfig::default()
                },
            )),
            Arc::new(ReadTaskOutputTool),
            Arc::new(StopTaskTool),
        ];
        let provider = Arc::new(Script::default());
        let approvals = Arc::new(CountApprovals::default());
        let harness = Harness::builder(provider.clone(), store.clone())
            .tools(Arc::new(StaticToolProvider::from_tools(tools)))
            .approval_gate(approvals.clone())
            .background_task_manager(supervisor, event_rx)
            .spawn(&Handle::current());
        Self {
            harness,
            provider,
            approvals,
            store,
            root,
        }
    }

    async fn session(&self) -> (SessionId, EventReceiver) {
        let session = self
            .harness
            .create_session(self.root.path().to_str().unwrap(), "script", "test")
            .await
            .unwrap();
        let (_, events) = self.harness.subscribe(&session.id).await.unwrap();
        (session.id, events)
    }

    async fn output(&self, session: &SessionId, tool: &str) -> ToolOutput {
        let (snapshot, _) = self.harness.subscribe(session).await.unwrap();
        snapshot
            .items
            .iter()
            .rev()
            .find_map(|item| {
                if let Item::ToolCall {
                    tool_name,
                    status: ToolCallStatus::Finished { outcome },
                    ..
                } = item
                    && tool_name == tool
                {
                    let ToolCallOutcome::Succeeded { output } = outcome else {
                        panic!("{tool} outcome: {outcome:?}");
                    };
                    return Some(output.clone());
                }
                None
            })
            .expect("tool result")
    }

    async fn latest_task(&self, session: &SessionId) -> TaskSummary {
        self.harness
            .subscribe(session)
            .await
            .unwrap()
            .0
            .background_tasks
            .pop()
            .expect("background task")
    }

    fn log_path(&self, session: &SessionId, task: &TaskId) -> PathBuf {
        self.root
            .path()
            .join("logs/sessions")
            .join(session.as_str())
            .join("tasks")
            .join(format!("{task}.log"))
    }

    async fn shutdown(&self) {
        timeout(TEST_TIMEOUT, self.harness.shutdown())
            .await
            .unwrap()
            .unwrap();
    }
}

async fn send_turn(harness: &Harness, session: &SessionId) {
    harness
        .send(Command::Submit {
            command_id: "submit".into(),
            session_id: session.clone(),
            text: "continue".into(),
            mode: Default::default(),
        })
        .await
        .unwrap();
}

async fn next_event(events: &mut EventReceiver) -> felo_protocol::EventEnvelope {
    timeout(TEST_TIMEOUT, events.recv()).await.unwrap().unwrap()
}

async fn finish_turn(events: &mut EventReceiver, expected: TurnOutcome) {
    loop {
        if let Event::TurnFinished { outcome } = next_event(events).await.payload {
            assert_eq!(outcome, expected);
            return;
        }
    }
}

async fn task_event(events: &mut EventReceiver, status: BackgroundTaskStatus) -> TaskSummary {
    loop {
        let event = next_event(events).await;
        if let Event::BackgroundTaskUpdated { task } = event.payload {
            assert_eq!(event.turn_id, None);
            assert_eq!(task.status, status);
            return task;
        }
    }
}

fn long_command(pid_file: &str) -> String {
    format!(
        "trap '' TERM; sleep 60 & printf '%s %s\n' \"$$\" \"$!\" > '{pid_file}'; printf 'running\n'; wait"
    )
}

struct ProcessPair([Pid; 2]);

impl ProcessPair {
    async fn read(path: &Path) -> Self {
        #[cfg(target_os = "linux")]
        {
            static SUBREAPER: std::sync::Once = std::sync::Once::new();
            // Container PID 1 may leave terminated grandchildren as zombies.
            SUBREAPER.call_once(|| {
                rustix::process::set_child_subreaper(Some(rustix::process::getpid())).unwrap()
            });
        }
        timeout(TEST_TIMEOUT, async {
            loop {
                if let Ok(text) = fs::read_to_string(path)
                    && text.ends_with('\n')
                {
                    let pids = text
                        .split_whitespace()
                        .map(|pid| Pid::from_raw(pid.parse().unwrap()).unwrap())
                        .collect::<Vec<_>>();
                    return Self(pids.try_into().unwrap());
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("shell never wrote its PID file")
    }

    async fn assert_reaped(self) {
        let [leader, child] = self.0;
        assert_eq!(
            test_kill_process(leader),
            Err(Errno::SRCH),
            "shell leader still exists"
        );
        timeout(TEST_TIMEOUT, async {
            loop {
                #[cfg(target_os = "linux")]
                if let Ok(Some((_, status))) =
                    rustix::process::waitpid(Some(child), rustix::process::WaitOptions::NOHANG)
                {
                    assert_eq!(status.terminating_signal(), Some(Signal::KILL.as_raw()));
                    break;
                }
                if test_kill_process(child) == Err(Errno::SRCH) {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("process group member was not terminated");
        std::mem::forget(self);
    }
}

impl Drop for ProcessPair {
    fn drop(&mut self) {
        for pid in self.0 {
            let _ = kill_process(pid, Signal::KILL);
        }
    }
}

async fn stop_command(harness: &Harness, session: &SessionId, id: &TaskId) {
    harness
        .send(Command::StopTask {
            command_id: "stop".into(),
            session_id: session.clone(),
            task_id: id.clone(),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn managed_tasks_survive_turns_and_both_stop_paths_use_session_ownership() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_millis(80));
    let (owner, mut events) = fixture.session().await;
    let (other, mut other_events) = fixture.session().await;
    for (background, reason, file) in [
        (true, "explicit", "explicit.pids"),
        (false, "foreground_timeout", "timeout.pids"),
    ] {
        fixture.provider.tool_turn(
            "shell",
            json!({"command":long_command(file), "background":background}),
        );
        send_turn(&fixture.harness, &owner).await;
        let running = task_event(&mut events, BackgroundTaskStatus::Running).await;
        finish_turn(&mut events, TurnOutcome::Completed).await;
        let processes = ProcessPair::read(&fixture.root.path().join(file)).await;
        let started: Value =
            serde_json::from_str(&fixture.output(&owner, "shell").await.content).unwrap();
        assert_eq!(
            started,
            json!({"task_id":running.id, "status":"running", "reason":reason})
        );

        fixture.provider.text_turn();
        send_turn(&fixture.harness, &owner).await;
        finish_turn(&mut events, TurnOutcome::Completed).await;
        assert_eq!(
            fixture.latest_task(&owner).await.status,
            BackgroundTaskStatus::Running
        );
        assert_eq!(test_kill_process(processes.0[1]), Ok(()));

        stop_command(&fixture.harness, &other, &running.id).await;
        for tool in ["read_task_output", "stop_task"] {
            fixture
                .provider
                .tool_turn(tool, json!({"task_id":running.id}));
            send_turn(&fixture.harness, &other).await;
            finish_turn(&mut other_events, TurnOutcome::Completed).await;
            assert!(
                fixture
                    .output(&other, tool)
                    .await
                    .content
                    .contains("not found in this session")
            );
        }
        assert_eq!(
            fixture.latest_task(&owner).await.status,
            BackgroundTaskStatus::Running
        );

        if background {
            fixture
                .provider
                .tool_turn("stop_task", json!({"task_id":running.id}));
            send_turn(&fixture.harness, &owner).await;
        } else {
            stop_command(&fixture.harness, &owner, &running.id).await;
        }
        task_event(&mut events, BackgroundTaskStatus::Stopping).await;
        let stopped = task_event(&mut events, BackgroundTaskStatus::Stopped).await;
        assert_eq!(stopped.id, running.id);
        assert_eq!(stopped.signal, Some(9));
        processes.assert_reaped().await;
        if background {
            finish_turn(&mut events, TurnOutcome::Completed).await;
            let result: Value =
                serde_json::from_str(&fixture.output(&owner, "stop_task").await.content).unwrap();
            assert_eq!(result["status"], "stopped");
        }
        stop_command(&fixture.harness, &owner, &running.id).await;
        assert_no_wake(&mut events).await;
    }
    assert_eq!(fixture.approvals.0.load(Ordering::Relaxed), 2);
    fixture.shutdown().await;
}

#[tokio::test]
async fn foreground_cancel_reaps_the_group_without_promoting_at_the_deadline() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    fixture
        .provider
        .tool_step("shell", json!({"command":long_command("cancel.pids")}));
    send_turn(&fixture.harness, &session).await;
    let turn_id = next_event(&mut events).await.turn_id.unwrap();
    let processes = ProcessPair::read(&fixture.root.path().join("cancel.pids")).await;
    sleep(Duration::from_millis(750)).await;
    fixture
        .harness
        .send(Command::Cancel {
            command_id: "cancel".into(),
            session_id: session.clone(),
            turn_id,
        })
        .await
        .unwrap();
    finish_turn(&mut events, TurnOutcome::Cancelled).await;
    processes.assert_reaped().await;
    assert!(
        fixture
            .harness
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .background_tasks
            .is_empty()
    );
    assert!(
        fixture
            .store
            .load_journal(&session)
            .await
            .unwrap()
            .iter()
            .all(|record| !matches!(
                record.entry,
                JournalEntry::BackgroundTaskStarted { .. }
                    | JournalEntry::BackgroundTaskFinished { .. }
            ))
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn short_lived_background_task_commits_after_scoped_instructions_and_finishes_once() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    let scoped = fixture.root.path().join("sub");
    fs::create_dir(&scoped).unwrap();
    fs::write(scoped.join("AGENTS.md"), "Scoped test instructions").unwrap();
    fixture.provider.tool_turn(
        "shell",
        json!({"command":"true", "cwd":"sub", "background":true}),
    );
    fixture.provider.text_turn();
    send_turn(&fixture.harness, &session).await;
    let running = task_event(&mut events, BackgroundTaskStatus::Running).await;
    let mut turn_finished = false;
    loop {
        match next_event(&mut events).await.payload {
            Event::BackgroundTaskUpdated { task } => {
                assert_eq!(task.id, running.id);
                assert_eq!(task.status, BackgroundTaskStatus::Completed);
                assert_eq!(task.exit_code, Some(0));
                break;
            }
            Event::TurnFinished { outcome } => {
                assert_eq!(outcome, TurnOutcome::Completed);
                turn_finished = true;
            }
            _ => {}
        }
    }
    if !turn_finished {
        finish_turn(&mut events, TurnOutcome::Completed).await;
    }
    finish_turn(&mut events, TurnOutcome::Completed).await;
    let records = fixture.store.load_journal(&session).await.unwrap();
    let start = records
        .iter()
        .position(|record| {
            matches!(
                record.entry,
                JournalEntry::BackgroundTaskStarted {
                    reason: BackgroundStartReason::Explicit,
                    ..
                }
            )
        })
        .unwrap();
    assert!(
        matches!(&records[start - 2].entry, JournalEntry::ToolExecutionFinished {
        item_id, outcome: ToolCallOutcome::Succeeded { .. }, ..
    } if item_id == &running.origin_item_id)
    );
    assert!(
        matches!(&records[start - 1].entry, JournalEntry::ScopedInstructionsLoaded { item_id, .. } if item_id == &running.origin_item_id)
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record.entry, JournalEntry::BackgroundTaskFinished { .. }))
            .count(),
        1
    );
    assert_eq!(fixture.provider.calls.load(Ordering::Relaxed), 3);
    assert!(
        fixture
            .harness
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .queued_inputs
            .is_empty()
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn rolling_log_stays_bounded_and_reads_the_latest_utf8_tail() {
    let fixture = Fixture::new(
        BackgroundShellConfig {
            segment_bytes: 1024,
            ..BackgroundShellConfig::default()
        },
        Duration::from_secs(1),
    );
    let (session, mut events) = fixture.session().await;
    let command = r#"
        printf 'evicted-prefix'
        dd if=/dev/zero bs=1024 count=600 2>/dev/null | tr '\000' a
        dd if=/dev/zero bs=1 count=1009 2>/dev/null | tr '\000' b
        printf '€LATEST'
    "#;
    fixture
        .provider
        .tool_turn("shell", json!({"command":command, "background":true}));
    fixture.provider.text_turn();
    send_turn(&fixture.harness, &session).await;
    let running = task_event(&mut events, BackgroundTaskStatus::Running).await;
    let mut turn_finished = false;
    loop {
        match next_event(&mut events).await.payload {
            Event::BackgroundTaskUpdated { task } => {
                assert_eq!(task.status, BackgroundTaskStatus::Completed);
                break;
            }
            Event::TurnFinished { outcome } => {
                assert_eq!(outcome, TurnOutcome::Completed);
                turn_finished = true;
            }
            _ => {}
        }
    }
    if !turn_finished {
        finish_turn(&mut events, TurnOutcome::Completed).await;
    }
    finish_turn(&mut events, TurnOutcome::Completed).await;

    let log = fixture.log_path(&session, &running.id);
    let older = fs::read(log.with_extension("log.prev")).unwrap();
    let current = fs::read(&log).unwrap();
    assert_eq!(fs::read_dir(log.parent().unwrap()).unwrap().count(), 2);
    assert_eq!(older.len(), 1024);
    assert!(current.len() <= 1024);
    assert!(!older.windows(14).any(|bytes| bytes == b"evicted-prefix"));
    assert_eq!(older.last(), "€".as_bytes().first());
    assert_eq!(current, &"€LATEST".as_bytes()[1..]);

    for (max_bytes, suffix) in [(7, "\nLATEST"), (9, "\n€LATEST")] {
        fixture.provider.tool_turn(
            "read_task_output",
            json!({"task_id":running.id, "max_bytes":max_bytes}),
        );
        send_turn(&fixture.harness, &session).await;
        finish_turn(&mut events, TurnOutcome::Completed).await;
        let output = fixture.output(&session, "read_task_output").await;
        assert!(output.content.contains("status: completed"));
        assert!(output.content.ends_with(suffix), "{:?}", output.content);
        assert!(output.truncated);
    }
    assert_eq!(fixture.approvals.0.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

async fn assert_capacity_rejected(
    fixture: &Fixture,
    session: &SessionId,
    events: &mut EventReceiver,
) {
    fixture
        .provider
        .tool_turn("shell", json!({"command":"true", "background":true}));
    send_turn(&fixture.harness, session).await;
    loop {
        match next_event(events).await.payload {
            Event::ToolCallUpdated {
                status:
                    ToolCallStatus::Finished {
                        outcome: ToolCallOutcome::Failed { code, message },
                    },
                ..
            } => {
                assert_eq!(code, "execution_failed");
                assert!(message.contains("background task capacity reached"));
                break;
            }
            Event::BackgroundTaskUpdated { .. } | Event::TurnFinished { .. } => {
                panic!("unexpected background admission outcome")
            }
            _ => {}
        }
    }
    finish_turn(events, TurnOutcome::Completed).await;
}

#[tokio::test]
async fn shutdown_reaps_tasks_and_persists_terminal_reports_without_subscribers() {
    let fixture = Fixture::new(
        BackgroundShellConfig {
            max_tasks_per_session: 1,
            max_tasks_global: 2,
            ..BackgroundShellConfig::default()
        },
        Duration::from_secs(1),
    );
    let mut tasks = Vec::new();
    for file in ["first.pids", "second.pids"] {
        let (session, mut events) = fixture.session().await;
        fixture.provider.tool_turn(
            "shell",
            json!({"command":long_command(file), "background":true}),
        );
        send_turn(&fixture.harness, &session).await;
        finish_turn(&mut events, TurnOutcome::Completed).await;
        assert_capacity_rejected(&fixture, &session, &mut events).await;
        tasks.push((
            session,
            ProcessPair::read(&fixture.root.path().join(file)).await,
        ));
    }
    let (extra, mut extra_events) = fixture.session().await;
    assert_capacity_rejected(&fixture, &extra, &mut extra_events).await;
    drop(extra_events);
    // Exceed the idle cache limit after dropping all subscriptions.
    for _ in 0..32 {
        fixture.session().await;
    }
    for (session, _) in &tasks {
        assert_eq!(
            fixture.latest_task(session).await.status,
            BackgroundTaskStatus::Running
        );
    }
    fixture.shutdown().await;
    for (session, processes) in tasks {
        processes.assert_reaped().await;
        let journal = fixture.store.load_journal(&session).await.unwrap();
        assert!(
            matches!(&journal.last().unwrap().entry, JournalEntry::BackgroundTaskFinished { task } if task.status == BackgroundTaskStatus::Stopped)
        );
    }
}

#[derive(Default)]
struct FaultStore {
    inner: InMemorySessionStore,
    reject_start: AtomicBool,
    reject_turn: AtomicBool,
}

#[async_trait]
impl SessionStore for FaultStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        self.inner.create_session(session).await
    }

    async fn get_session(&self, session: &SessionId) -> Result<Session, CoreError> {
        self.inner.get_session(session).await
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.inner.list_sessions().await
    }

    async fn update_session_model(
        &self,
        session: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        self.inner
            .update_session_model(session, provider, model)
            .await
    }

    async fn append_entries(
        &self,
        session: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        if self.reject_start.load(Ordering::Relaxed)
            && entries
                .iter()
                .any(|entry| matches!(entry, JournalEntry::BackgroundTaskStarted { .. }))
        {
            let workspace = self.inner.get_session(session).await?.workspace_path;
            let processes = ProcessPair::read(&Path::new(&workspace).join("refused.pids")).await;
            std::mem::forget(processes);
            return Err(CoreError::Store(
                "injected background registration failure".into(),
            ));
        }
        if self.reject_turn.load(Ordering::Relaxed)
            && entries
                .iter()
                .any(|entry| matches!(entry, JournalEntry::TurnStarted { .. }))
        {
            return Err(CoreError::Store("injected turn start failure".into()));
        }
        self.inner.append_entries(session, entries).await
    }

    async fn load_journal(&self, session: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.inner.load_journal(session).await
    }
}

async fn wait_for_isolation(events: &mut EventReceiver) {
    timeout(TEST_TIMEOUT, async {
        loop {
            match events.recv().await {
                Ok(_) => {}
                Err(EventRecvError::Closed) => break,
                Err(error) => panic!("unexpected event receive error: {error}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_registration_keeps_both_records_uncommitted_and_reaps_the_process() {
    let store = Arc::new(FaultStore::default());
    store.reject_start.store(true, Ordering::Relaxed);
    let fixture = Fixture::with_store(
        BackgroundShellConfig::default(),
        Duration::from_secs(1),
        store,
    );
    let (session, mut events) = fixture.session().await;
    fixture.provider.tool_turn(
        "shell",
        json!({"command":long_command("refused.pids"), "background":true}),
    );
    send_turn(&fixture.harness, &session).await;
    wait_for_isolation(&mut events).await;
    let pids = ProcessPair::read(&fixture.root.path().join("refused.pids")).await;
    let records = fixture.store.load_journal(&session).await.unwrap();
    assert!(
        records
            .iter()
            .any(|entry| matches!(entry.entry, JournalEntry::ToolExecutionStarted { .. }))
    );
    assert!(records.iter().all(|entry| !matches!(
        entry.entry,
        JournalEntry::ToolExecutionFinished { .. }
            | JournalEntry::BackgroundTaskStarted { .. }
            | JournalEntry::BackgroundTaskFinished { .. }
    )));
    timeout(TEST_TIMEOUT, async {
        while test_kill_process(pids.0[0]) != Err(Errno::SRCH) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("rejected task survived before shutdown");
    pids.assert_reaped().await;
    assert!(
        fixture
            .harness
            .subscribe(&session)
            .await
            .unwrap()
            .0
            .background_tasks
            .is_empty()
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn turn_fault_isolation_reaps_tasks_from_earlier_turns() {
    let store = Arc::new(FaultStore::default());
    let fixture = Fixture::with_store(
        BackgroundShellConfig::default(),
        Duration::from_secs(1),
        store.clone(),
    );
    let (session, mut events) = fixture.session().await;
    fixture.provider.tool_turn(
        "shell",
        json!({"command":long_command("registered.pids"), "background":true}),
    );
    send_turn(&fixture.harness, &session).await;
    finish_turn(&mut events, TurnOutcome::Completed).await;
    let pids = ProcessPair::read(&fixture.root.path().join("registered.pids")).await;
    store.reject_turn.store(true, Ordering::Relaxed);
    send_turn(&fixture.harness, &session).await;
    wait_for_isolation(&mut events).await;
    timeout(TEST_TIMEOUT, async {
        while test_kill_process(pids.0[0]) != Err(Errno::SRCH) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("isolated task survived before shutdown");
    pids.assert_reaped().await;
    assert_eq!(
        fixture.latest_task(&session).await.status,
        BackgroundTaskStatus::InterruptedUnknown
    );
    fixture.shutdown().await;
}

#[derive(Default)]
struct SignalRecorder(AtomicUsize);

#[async_trait]
impl BackgroundTaskManager for SignalRecorder {
    fn stop(&self, _: &TaskId) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    async fn shutdown(&self) {}
}

#[tokio::test]
async fn sqlite_recovers_unfinished_tasks_without_an_active_turn_or_a_signal() {
    let root = tempfile::tempdir().unwrap();
    let db_path = root.path().join("sessions.db");
    let store = SqliteSessionStore::new(SqliteDb::open(&db_path).unwrap());
    let session: SessionId = "persisted".into();
    let turn: TurnId = "origin".into();
    store
        .create_session(Session {
            id: session.clone(),
            workspace_path: root.path().to_str().unwrap().into(),
            provider: "script".into(),
            model: "test".into(),
            created_at_ms: 1,
            updated_at_ms: 1,
        })
        .await
        .unwrap();
    let task = TaskSummary {
        id: "task".into(),
        origin_turn_id: turn.clone(),
        origin_item_id: "tool-item".into(),
        command_summary: "echo hi".into(),
        cwd: root.path().to_str().unwrap().into(),
        status: BackgroundTaskStatus::Running,
        started_at_ms: 1,
        finished_at_ms: None,
        exit_code: None,
        signal: None,
        output_available: true,
    };
    let log_path = root.path().join("task.log");
    // Simulate interruption between rotating the previous segment and opening the current one.
    fs::write(log_path.with_extension("log.prev"), "still readable").unwrap();
    store
        .append_entries(
            &session,
            vec![
                JournalEntry::TurnStarted {
                    turn_id: turn.clone(),
                    inputs: Vec::new(),
                },
                JournalEntry::ToolCallProposed {
                    turn_id: turn.clone(),
                    item_id: task.origin_item_id.clone(),
                    tool_call_id: "call".into(),
                    tool_name: "shell".into(),
                    arguments: json!({"command":"echo hi", "background":true}),
                },
                JournalEntry::ToolCallPrepared {
                    turn_id: turn.clone(),
                    item_id: task.origin_item_id.clone(),
                    preview: felo_protocol::ToolPreview {
                        summary: "echo hi".into(),
                        detail: None,
                        cwd: None,
                        file_path: None,
                    },
                },
                JournalEntry::ToolExecutionStarted {
                    turn_id: turn.clone(),
                    item_id: task.origin_item_id.clone(),
                },
            ],
        )
        .await
        .unwrap();
    store
        .append_entries(
            &session,
            vec![
                JournalEntry::ToolExecutionFinished {
                    turn_id: turn.clone(),
                    item_id: task.origin_item_id.clone(),
                    outcome: ToolCallOutcome::Succeeded {
                        output: ToolOutput {
                            content:
                                json!({"task_id":task.id, "status":"running", "reason":"explicit"})
                                    .to_string(),
                            truncated: false,
                            original_bytes: None,
                        },
                    },
                },
                JournalEntry::BackgroundTaskStarted {
                    task: task.clone(),
                    log_path,
                    reason: BackgroundStartReason::Explicit,
                },
            ],
        )
        .await
        .unwrap();
    store
        .append_entry(
            &session,
            JournalEntry::TurnFinished {
                turn_id: turn,
                outcome: TurnOutcome::Completed,
            },
        )
        .await
        .unwrap();
    drop(store);

    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&db_path).unwrap()));
    let provider = Arc::new(Script::default());
    let manager = Arc::new(SignalRecorder::default());
    let (_tx, rx) = mpsc::unbounded_channel();
    let harness = Harness::builder(provider.clone(), store.clone())
        .tools(Arc::new(StaticToolProvider::from_tools([
            Arc::new(ReadTaskOutputTool) as Arc<dyn Tool>,
        ])))
        .background_task_manager(manager.clone(), rx)
        .spawn(&Handle::current());
    let (snapshot, mut events) = harness.subscribe(&session).await.unwrap();
    assert!(snapshot.active_turn.is_none());
    let [recovered] = snapshot.background_tasks.as_slice() else {
        panic!("unexpected tasks: {:?}", snapshot.background_tasks);
    };
    assert_eq!(recovered.status, BackgroundTaskStatus::InterruptedUnknown);
    assert!(recovered.finished_at_ms.is_some());
    assert!(recovered.output_available);
    assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
    stop_command(&harness, &session, &task.id).await;
    provider.tool_turn("read_task_output", json!({"task_id":task.id}));
    send_turn(&harness, &session).await;
    loop {
        if let Event::ToolCallUpdated {
            status:
                ToolCallStatus::Finished {
                    outcome: ToolCallOutcome::Succeeded { output },
                },
            ..
        } = next_event(&mut events).await.payload
        {
            assert!(output.content.contains("status: interrupted_unknown"));
            assert!(output.content.ends_with("still readable"));
            break;
        }
    }
    finish_turn(&mut events, TurnOutcome::Completed).await;
    harness.shutdown().await.unwrap();
    assert_eq!(manager.0.load(Ordering::Relaxed), 0);
    let records = store.load_journal(&session).await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record.entry, JournalEntry::BackgroundTaskFinished { .. }))
            .count(),
        1
    );
}

fn gated_command(gate: &str, command: &str) -> String {
    format!("while [ ! -f {gate} ]; do sleep 0.01; done; {command}")
}

fn release_task(fixture: &Fixture, gate: &str) {
    fs::write(fixture.root.path().join(gate), "").unwrap();
}

async fn start_gated_task(
    fixture: &Fixture,
    session: &SessionId,
    events: &mut EventReceiver,
    gate: &str,
    command: &str,
) -> TaskSummary {
    fixture.provider.tool_turn(
        "shell",
        json!({"command": gated_command(gate, command), "background": true}),
    );
    send_turn(&fixture.harness, session).await;
    let task = task_event(events, BackgroundTaskStatus::Running).await;
    finish_turn(events, TurnOutcome::Completed).await;
    task
}

async fn started_turn(events: &mut EventReceiver) -> (TurnId, Vec<CommittedInput>) {
    loop {
        let event = next_event(events).await;
        if let Event::TurnStarted { inputs } = event.payload {
            return (event.turn_id.unwrap(), inputs);
        }
    }
}

async fn queued_notification(events: &mut EventReceiver, task: &TaskId) -> QueuedInput {
    loop {
        let event = next_event(events).await;
        if let Event::InputQueued { input } = event.payload {
            assert_eq!(event.turn_id, None);
            assert_eq!(input.mode, InputMode::Followup);
            assert_eq!(
                input.source,
                InputSource::TaskCompleted {
                    task_id: task.clone()
                }
            );
            return input;
        }
    }
}

async fn assert_no_wake(events: &mut EventReceiver) {
    assert!(
        timeout(Duration::from_millis(100), events.recv())
            .await
            .is_err(),
        "expected no queue or turn events after terminal update"
    );
}

#[tokio::test]
async fn short_success_and_failure_wake_with_complete_output() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    for (code, status, label) in [
        (0, BackgroundTaskStatus::Completed, "completed"),
        (7, BackgroundTaskStatus::Failed, "failed"),
    ] {
        let task = start_gated_task(
            &fixture,
            &session,
            &mut events,
            "release",
            &format!("printf 'short café log\\n'; exit {code}"),
        )
        .await;
        fixture.provider.text_turn();
        release_task(&fixture, "release");
        assert_eq!(task_event(&mut events, status).await.id, task.id);
        let (_, inputs) = started_turn(&mut events).await;
        let [input] = inputs.as_slice() else {
            panic!("expected one notification")
        };
        assert_eq!(
            input.source,
            InputSource::TaskCompleted {
                task_id: task.id.clone()
            }
        );
        finish_turn(&mut events, TurnOutcome::Completed).await;
        let text = fixture.provider.last_user_input();
        assert_eq!(
            text,
            format!(
                "[Background task notification]\ntask_id: {}\nstatus: {label}\nexit_code: {code}\nsignal: none\noutput_available: true\noutput_summary (truncated: false):\nshort café log\n",
                task.id
            )
        );
        fs::remove_file(fixture.root.path().join("release")).unwrap();
    }
    assert_eq!(fixture.provider.calls.load(Ordering::Relaxed), 6);
    fixture.shutdown().await;

    // Rebuild the snapshot from the journal to check the committed notification source.
    let restored =
        Harness::builder(fixture.provider.clone(), fixture.store.clone()).spawn(&Handle::current());
    let (snapshot, mut events) = restored.subscribe(&session).await.unwrap();
    let notifications: Vec<_> = snapshot
        .items
        .iter()
        .filter_map(|item| match item {
            Item::TaskNotification { task_id, text, .. } => Some((task_id, text)),
            _ => None,
        })
        .collect();
    assert_eq!(notifications.len(), 2);
    for (task, text) in notifications {
        assert!(text.contains(&format!("task_id: {task}")));
        assert!(text.ends_with("short café log\n"));
    }
    assert_no_wake(&mut events).await;
    restored.shutdown().await.unwrap();
}

#[tokio::test]
async fn rolled_completion_excerpt_is_bounded_and_the_woken_turn_can_read_more() {
    let fixture = Fixture::new(
        BackgroundShellConfig {
            segment_bytes: 8192,
            ..BackgroundShellConfig::default()
        },
        Duration::from_secs(1),
    );
    let (session, mut events) = fixture.session().await;
    let task = start_gated_task(
        &fixture,
        &session,
        &mut events,
        "roll",
        r#"
        dd if=/dev/zero bs=8192 count=1 2>/dev/null | tr '\000' x
        printf 'HEAD'
        dd if=/dev/zero bs=1 count=1019 2>/dev/null | tr '\000' a
        printf '€'
        dd if=/dev/zero bs=1 count=7166 2>/dev/null | tr '\000' b
        printf 'extra-tail'
        dd if=/dev/zero bs=1 count=1000 2>/dev/null | tr '\000' c
        printf '€'
        dd if=/dev/zero bs=1 count=3067 2>/dev/null | tr '\000' d
        printf 'TAIL'
    "#,
    )
    .await;
    fixture.provider.tool_turn(
        "read_task_output",
        json!({"task_id":task.id, "max_bytes": 5000}),
    );
    release_task(&fixture, "roll");
    task_event(&mut events, BackgroundTaskStatus::Completed).await;
    finish_turn(&mut events, TurnOutcome::Completed).await;
    let notification = fixture.provider.last_user_input();
    assert!(notification.contains("output_summary (truncated: true):\nHEAD"));
    assert!(notification.contains("TAIL\nUse read_task_output"));
    assert!(!notification.contains(['€', '�']));
    assert!(!notification.contains("extra-tail"));
    assert!(notification.len() < 4400);
    let output = fixture.output(&session, "read_task_output").await;
    assert!(output.content.contains("extra-tail"));
    assert!(output.content.ends_with("TAIL"));
    assert!(output.truncated);
    let snapshot = fixture.harness.subscribe(&session).await.unwrap().0;
    let serialized = serde_json::to_string(&snapshot.background_tasks).unwrap();
    assert!(serialized.len() < 600);
    assert!(!serialized.contains("output_summary"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn busy_notification_can_change_mode_or_be_removed_before_merging() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    let kept = start_gated_task(&fixture, &session, &mut events, "keep", "echo kept").await;
    let removed = start_gated_task(&fixture, &session, &mut events, "remove", "echo removed").await;
    let release = fixture.provider.hold_turn();
    send_turn(&fixture.harness, &session).await;
    started_turn(&mut events).await;
    release_task(&fixture, "keep");
    task_event(&mut events, BackgroundTaskStatus::Completed).await;
    let queued = queued_notification(&mut events, &kept.id).await;
    fixture
        .harness
        .send(Command::SetInputMode {
            command_id: "steer".into(),
            session_id: session.clone(),
            input_id: queued.id.clone(),
            mode: InputMode::Steer,
        })
        .await
        .unwrap();
    loop {
        let changed = next_event(&mut events).await;
        if let Event::InputModeChanged { input_id, mode } = changed.payload {
            assert_eq!(input_id, queued.id);
            assert_eq!(mode, InputMode::Steer);
            assert_eq!(changed.turn_id, None);
            break;
        }
    }

    release_task(&fixture, "remove");
    task_event(&mut events, BackgroundTaskStatus::Completed).await;
    let discarded = queued_notification(&mut events, &removed.id).await;
    fixture
        .harness
        .send(Command::RemoveInput {
            command_id: "remove".into(),
            session_id: session.clone(),
            input_id: discarded.id.clone(),
        })
        .await
        .unwrap();
    let removed_event = next_event(&mut events).await;
    assert!(
        matches!(removed_event.payload, Event::InputRemoved { input_id } if input_id == discarded.id)
    );
    assert_eq!(removed_event.turn_id, None);

    send_turn(&fixture.harness, &session).await;
    fixture.provider.text_turn();
    release.send(()).unwrap();
    finish_turn(&mut events, TurnOutcome::Completed).await;
    let (_, inputs) = started_turn(&mut events).await;
    assert!(matches!(inputs.as_slice(), [notice, user]
        if notice.input_id.as_ref() == Some(&queued.id) && user.source == InputSource::User));
    finish_turn(&mut events, TurnOutcome::Completed).await;
    let merged = fixture.provider.last_user_input();
    assert!(merged.contains(&format!("task_id: {}", kept.id)));
    assert!(merged.ends_with("[User input]\ncontinue"));
    assert!(!merged.contains(removed.id.as_str()));
    fixture.shutdown().await;
}

#[tokio::test]
async fn automatic_turn_only_grants_wake_eligibility_to_tasks_started_after_user_steer() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    let parent = start_gated_task(&fixture, &session, &mut events, "parent", "echo parent").await;
    let release_shell = fixture
        .provider
        .hold_shell(gated_command("child", "echo child"));
    fixture.provider.tool_turn(
        "shell",
        json!({
            "command": gated_command("steered", "echo steered"), "background": true
        }),
    );
    release_task(&fixture, "parent");
    task_event(&mut events, BackgroundTaskStatus::Completed).await;
    let (_, inputs) = started_turn(&mut events).await;
    assert!(matches!(inputs.as_slice(), [input]
        if input.source == (InputSource::TaskCompleted { task_id: parent.id })));
    fixture
        .harness
        .send(Command::Submit {
            command_id: "user-steer".into(),
            session_id: session.clone(),
            text: "Continue after the first task starts".into(),
            mode: InputMode::Steer,
        })
        .await
        .unwrap();
    release_shell.send(()).unwrap();
    let child = task_event(&mut events, BackgroundTaskStatus::Running).await;
    let steered = loop {
        match next_event(&mut events).await.payload {
            Event::InputsCommitted { inputs } => {
                assert!(matches!(inputs.as_slice(), [input] if input.source == InputSource::User));
                break task_event(&mut events, BackgroundTaskStatus::Running).await;
            }
            Event::BackgroundTaskUpdated { .. } => {
                panic!("steer must commit before starting the second task")
            }
            _ => {}
        }
    };
    finish_turn(&mut events, TurnOutcome::Completed).await;
    release_task(&fixture, "child");
    assert_eq!(
        task_event(&mut events, BackgroundTaskStatus::Completed)
            .await
            .id,
        child.id
    );
    assert_no_wake(&mut events).await;

    fixture.provider.text_turn();
    release_task(&fixture, "steered");
    assert_eq!(
        task_event(&mut events, BackgroundTaskStatus::Completed)
            .await
            .id,
        steered.id
    );
    let (_, inputs) = started_turn(&mut events).await;
    assert!(matches!(inputs.as_slice(), [input]
        if input.source == (InputSource::TaskCompleted { task_id: steered.id })));
    finish_turn(&mut events, TurnOutcome::Completed).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn cancel_removes_queued_notifications_and_suppresses_completions_while_paused() {
    let fixture = Fixture::new(BackgroundShellConfig::default(), Duration::from_secs(1));
    let (session, mut events) = fixture.session().await;
    let early = start_gated_task(&fixture, &session, &mut events, "early", "echo early").await;
    let late = start_gated_task(&fixture, &session, &mut events, "late", "echo late").await;
    let _hold = fixture.provider.hold_turn();
    send_turn(&fixture.harness, &session).await;
    let (turn_id, _) = started_turn(&mut events).await;
    release_task(&fixture, "early");
    task_event(&mut events, BackgroundTaskStatus::Completed).await;
    let notice = queued_notification(&mut events, &early.id).await;
    send_turn(&fixture.harness, &session).await;
    fixture
        .harness
        .send(Command::Cancel {
            command_id: "cancel".into(),
            session_id: session.clone(),
            turn_id,
        })
        .await
        .unwrap();
    loop {
        let event = next_event(&mut events).await;
        if let Event::InputRemoved { input_id } = event.payload {
            assert_eq!(input_id, notice.id);
            assert_eq!(event.turn_id, None);
            break;
        }
    }
    finish_turn(&mut events, TurnOutcome::Cancelled).await;
    release_task(&fixture, "late");
    assert_eq!(
        task_event(&mut events, BackgroundTaskStatus::Completed)
            .await
            .id,
        late.id
    );
    assert_no_wake(&mut events).await;
    let snapshot = fixture.harness.subscribe(&session).await.unwrap().0;
    assert!(snapshot.queue_paused);
    assert!(
        matches!(snapshot.queued_inputs.as_slice(), [input] if input.source == InputSource::User)
    );
    fixture.provider.text_turn();
    fixture
        .harness
        .send(Command::ResumeQueue {
            command_id: "resume".into(),
            session_id: session,
        })
        .await
        .unwrap();
    let (_, inputs) = started_turn(&mut events).await;
    assert!(matches!(inputs.as_slice(), [input] if input.source == InputSource::User));
    finish_turn(&mut events, TurnOutcome::Completed).await;
    fixture.shutdown().await;
}
