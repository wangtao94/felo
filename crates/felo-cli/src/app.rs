//! Assembles the harness and drives the terminal through commands and events.

use std::{
    collections::HashSet,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use felo::core::{
    ApprovalGate, EventReceiver, EventRecvError, Harness, InteractiveApprovalGate, ModelProvider,
    SessionStore, StaticToolProvider, Tool, ToolProvider, YoloApprovalGate,
};
use felo::protocol::{
    ApprovalDecision, ApprovalId, ApprovalRequest, Command, CommandId, Event, EventEnvelope,
    InputId, Item, SessionId, SessionSnapshot, TokenUsage, ToolCallOutcome, ToolCallStatus, TurnId,
    TurnOutcome, TurnPhase,
};
use felo::tools::{
    BackgroundShellConfig, EditTool, GlobTool, GrepTool, ReadTaskOutputTool, ReadTool, ShellConfig,
    ShellTaskSupervisor, ShellTool, StopTaskTool, WriteTool,
};
use tokio::{
    runtime::Handle,
    sync::mpsc,
    time::{self, Interval, MissedTickBehavior},
};

use crate::render::{BlockKind, TerminalView, format_usage, paint, terminal_text};

type AppResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

enum ApprovalPrompt {
    Decision(ApprovalRequest),
    DenyReason(ApprovalRequest),
}

impl ApprovalPrompt {
    fn request(&self) -> &ApprovalRequest {
        match self {
            Self::Decision(request) | Self::DenyReason(request) => request,
        }
    }
}

fn default_tool_provider(supervisor: Arc<ShellTaskSupervisor>) -> Arc<dyn ToolProvider> {
    let tools: [Arc<dyn Tool>; 8] = [
        Arc::new(ReadTool),
        Arc::new(GlobTool::new()),
        Arc::new(GrepTool::new()),
        Arc::new(EditTool),
        Arc::new(WriteTool),
        Arc::new(ShellTool::with_supervisor(
            supervisor,
            ShellConfig::default(),
        )),
        Arc::new(ReadTaskOutputTool),
        Arc::new(StopTaskTool),
    ];
    Arc::new(StaticToolProvider::from_tools(tools))
}

fn default_system_prompt(workspace: &Path) -> String {
    format!(
        "Workspace: {}. Use available tools when needed, respect denied approvals, and report results accurately.",
        workspace.display()
    )
}

/// Assembles the in-process harness used by the CLI.
pub fn build_harness(
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    workspace: &Path,
    global_instruction_file: Option<PathBuf>,
    yolo: bool,
    rt: &Handle,
) -> Harness {
    build_harness_with_task_logs(
        provider,
        store,
        workspace,
        global_instruction_file,
        yolo,
        rt,
        std::env::temp_dir().join("felo-task-logs"),
    )
}

/// Assembles the CLI harness with a caller-owned task log directory.
pub fn build_harness_with_task_logs(
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    workspace: &Path,
    global_instruction_file: Option<PathBuf>,
    yolo: bool,
    rt: &Handle,
    task_log_root: PathBuf,
) -> Harness {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let supervisor = Arc::new(ShellTaskSupervisor::new(
        task_log_root,
        BackgroundShellConfig::default(),
        event_tx,
    ));
    let gate: Arc<dyn ApprovalGate> = if yolo {
        Arc::new(YoloApprovalGate)
    } else {
        Arc::new(InteractiveApprovalGate::new())
    };
    let mut builder = Harness::builder(provider, store)
        .tools(default_tool_provider(supervisor.clone()))
        .background_task_manager(supervisor, event_rx)
        .approval_gate(gate)
        .system_prompt(default_system_prompt(workspace));
    if let Some(path) = global_instruction_file {
        builder = builder.global_instruction_file(path);
    }
    builder.spawn(rt)
}

fn command_id() -> CommandId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    CommandId::new(format!("cmd-{seq}"))
}

/// Selects a new session or mounts a saved one.
pub enum SessionTarget<'a> {
    New {
        workspace: &'a Path,
        provider: &'a str,
        model: &'a str,
    },
    Resume(SessionId),
}

/// Drives one session through injectable terminal channels.
pub struct CliApp<'a> {
    pub handle: &'a Harness,
    pub input: mpsc::UnboundedReceiver<String>,
    pub cancel: mpsc::UnboundedReceiver<()>,
    pub out: &'a mut (dyn Write + Send),
    pub err: &'a mut (dyn Write + Send),
    pub yolo: bool,
    pub tty: bool,
    /// Enables ANSI styling when output is a TTY.
    pub color: bool,
}

impl CliApp<'_> {
    /// Runs a single turn with a startup prompt, or reads prompts interactively.
    pub async fn run(
        mut self,
        target: SessionTarget<'_>,
        prompt: Option<String>,
    ) -> AppResult<ExitCode> {
        let resumed = matches!(target, SessionTarget::Resume(_));
        let session_id = match target {
            SessionTarget::New {
                workspace,
                provider,
                model,
            } => {
                let path = workspace.to_str().ok_or("Workspace path must be UTF-8")?;
                self.handle.create_session(path, provider, model).await?.id
            }
            SessionTarget::Resume(session_id) => session_id,
        };
        let (initial, events) = self.handle.subscribe(&session_id).await?;
        let mut seen_instructions = HashSet::new();
        if resumed {
            self.resume_summary(&initial)?;
        } else if prompt.is_none() {
            let tag = paint(self.tty && self.color, "36", "[session]");
            writeln!(
                self.out,
                "{tag} {} ({} / {})",
                terminal_text(session_id.as_str()),
                terminal_text(&initial.provider),
                terminal_text(&initial.model),
            )?;
        }
        TerminalView::new(self.out, self.err, self.tty, self.color).instructions(
            &initial.loaded_instructions,
            &mut seen_instructions,
            false,
        )?;
        let view = TerminalView::new(self.out, self.err, self.tty, self.color);
        let mut animation = time::interval(Duration::from_millis(120));
        animation.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let cancelling = initial
            .active_turn
            .as_ref()
            .is_some_and(|turn| turn.phase == TurnPhase::Cancelling);
        SessionLoop {
            handle: self.handle,
            session: &session_id,
            input: &mut self.input,
            cancel: &mut self.cancel,
            yolo: self.yolo,
            initial_items: initial.items.len(),
            last_turn: initial.last_turn.map(|turn| turn.id),
            events,
            watermark: (initial.stream_epoch, initial.last_event_seq),
            active: initial.active_turn.map(|turn| turn.id),
            awaiting_start: false,
            queued: initial
                .queued_inputs
                .into_iter()
                .map(|input| input.id)
                .collect(),
            queue_paused: initial.queue_paused,
            approval: None,
            resolved: None,
            cancel_requested: false,
            cancelling,
            lagged: false,
            turn_usage: TokenUsage::default(),
            session_usage: initial.usage,
            seen_instructions: &mut seen_instructions,
            view,
            animation,
        }
        .run(prompt, initial.pending_approval)
        .await
    }

    fn resume_summary(&mut self, snapshot: &SessionSnapshot) -> io::Result<()> {
        let color = self.tty && self.color;
        let tag = paint(color, "36", "[resumed]");
        writeln!(
            self.out,
            "{tag} {} ({} / {}) workspace: {}",
            terminal_text(snapshot.session_id.as_str()),
            terminal_text(&snapshot.provider),
            terminal_text(&snapshot.model),
            terminal_text(&snapshot.workspace_path),
        )?;
        write!(self.out, "[history] {} items", snapshot.items.len())?;
        let notifications = snapshot
            .items
            .iter()
            .filter(|item| matches!(item, Item::TaskNotification { .. }))
            .count();
        if notifications > 0 {
            write!(self.out, " | task notifications: {notifications}")?;
        }
        let usage = &snapshot.usage;
        if usage.input_tokens != 0
            || usage.output_tokens != 0
            || usage.cache_read_tokens.unwrap_or(0) != 0
            || usage.cache_write_tokens.unwrap_or(0) != 0
        {
            write!(self.out, " | session: {}", format_usage(usage))?;
        }
        writeln!(self.out)?;
        if snapshot.items.iter().any(|item| {
            matches!(
                item,
                Item::ToolCall {
                    status: ToolCallStatus::Finished {
                        outcome: ToolCallOutcome::InterruptedUnknown
                    },
                    ..
                }
            )
        }) {
            let tag = paint(color, "31", "[warning]");
            writeln!(
                self.out,
                "{tag} Interrupted tool side effects were NOT replayed (InterruptedUnknown)."
            )?;
        }
        Ok(())
    }
}

struct SessionLoop<'a> {
    handle: &'a Harness,
    session: &'a SessionId,
    input: &'a mut mpsc::UnboundedReceiver<String>,
    cancel: &'a mut mpsc::UnboundedReceiver<()>,
    yolo: bool,
    initial_items: usize,
    last_turn: Option<TurnId>,
    events: EventReceiver,
    watermark: (u64, u64),
    active: Option<TurnId>,
    awaiting_start: bool,
    queued: HashSet<InputId>,
    queue_paused: bool,
    approval: Option<ApprovalPrompt>,
    resolved: Option<ApprovalId>,
    cancel_requested: bool,
    cancelling: bool,
    lagged: bool,
    turn_usage: TokenUsage,
    session_usage: TokenUsage,
    seen_instructions: &'a mut HashSet<String>,
    view: TerminalView<'a>,
    animation: Interval,
}

impl SessionLoop<'_> {
    async fn run(
        mut self,
        prompt: Option<String>,
        pending_approval: Option<ApprovalRequest>,
    ) -> AppResult<ExitCode> {
        let single_prompt = prompt.is_some();
        if let Some(prompt) = prompt {
            self.submit(prompt).await?;
        }
        self.restore_approval(pending_approval)?;
        let mut prompted = false;
        loop {
            let busy = self.active.is_some()
                || self.awaiting_start
                || (!self.queue_paused && !self.queued.is_empty());
            if !busy && !prompted {
                self.view.prompt()?;
                prompted = true;
            }
            self.send_cancel_if_needed().await?;

            let finished = tokio::select! {
                biased;
                Some(()) = self.cancel.recv(), if !self.cancel_requested => {
                    if !busy {
                        return Ok(ExitCode::SUCCESS);
                    }
                    self.cancel_requested = true;
                    None
                }
                event = self.events.recv() => match event {
                    Ok(envelope) => self.handle_event(envelope)?,
                    Err(EventRecvError::Lagged(skipped)) => self.resync(Some(skipped), single_prompt).await?,
                    Err(EventRecvError::Closed) => {
                        let outcome = self.resync(None, single_prompt).await?;
                        // A failed journal append can isolate the session before the turn has a record.
                        outcome.or_else(|| (busy && self.active.is_none()).then_some(TurnOutcome::Failed))
                    }
                },
                _ = self.animation.tick(), if self.view.is_spinning() => {
                    self.view.tick()?;
                    None
                }
                line = self.input.recv(), if !busy || self.approval.is_some() || !self.input.is_closed() || !self.input.is_empty() => {
                    if busy {
                        self.handle_input(line).await?;
                    } else {
                        match line.as_deref().map(str::trim) {
                            None | Some("/exit" | "/quit") => return Ok(ExitCode::SUCCESS),
                            Some("") => prompted = false,
                            Some(text) => self.submit(text.into()).await?,
                        }
                    }
                    None
                }
            };

            if let Some(outcome) = finished {
                self.finish_turn(outcome)?;
                if single_prompt {
                    return Ok(match outcome {
                        TurnOutcome::Completed => ExitCode::SUCCESS,
                        TurnOutcome::Failed | TurnOutcome::Cancelled => ExitCode::FAILURE,
                    });
                }
                prompted = false;
            }
        }
    }

    async fn submit(&mut self, text: String) -> AppResult<()> {
        self.handle
            .send(Command::Submit {
                command_id: command_id(),
                session_id: self.session.clone(),
                mode: Default::default(),
                text,
            })
            .await?;
        self.awaiting_start = true;
        Ok(())
    }

    fn finish_turn(&mut self, outcome: TurnOutcome) -> io::Result<()> {
        discard_input(self.input);
        if self.cancel_requested {
            for _ in 0..self.cancel.len() {
                let _ = self.cancel.try_recv();
            }
        }
        if self.approval.take().is_some() {
            self.view.close_approval_prompt()?;
        }
        self.view
            .finish_turn(outcome, &self.turn_usage, &self.session_usage, self.lagged)?;
        self.awaiting_start = false;
        self.resolved = None;
        self.cancel_requested = false;
        self.cancelling = false;
        self.lagged = false;
        self.turn_usage = TokenUsage::default();
        Ok(())
    }

    async fn send_cancel_if_needed(&mut self) -> AppResult<()> {
        // Cancellation can arrive before `TurnStarted`. Wait for the turn ID before sending it.
        if self.cancel_requested
            && !self.cancelling
            && let Some(turn_id) = &self.active
        {
            self.handle
                .send(Command::Cancel {
                    command_id: command_id(),
                    session_id: self.session.clone(),
                    turn_id: turn_id.clone(),
                })
                .await?;
            self.cancelling = true;
            self.view.cancelling(self.approval.take().is_some())?;
        }
        Ok(())
    }

    async fn resync(
        &mut self,
        skipped: Option<u64>,
        single_prompt: bool,
    ) -> AppResult<Option<TurnOutcome>> {
        self.lagged = true;
        self.view.resyncing(skipped, self.approval.is_some())?;
        let (snapshot, receiver) = self.handle.subscribe(self.session).await?;
        self.events = receiver;
        self.watermark = (snapshot.stream_epoch, snapshot.last_event_seq);

        self.session_usage = snapshot.usage;
        self.queued = snapshot
            .queued_inputs
            .into_iter()
            .map(|input| input.id)
            .collect();
        self.queue_paused = snapshot.queue_paused;
        self.view
            .instructions(&snapshot.loaded_instructions, self.seen_instructions, true)?;
        for item in snapshot.items.into_iter().skip(self.initial_items) {
            match item {
                Item::AssistantMessage { id, blocks, .. } => {
                    self.view.restore_assistant(id, &blocks)?;
                }
                Item::TaskNotification { id, text, .. } => {
                    self.view.task_notification(id, &text)?
                }
                _ => {}
            }
        }
        self.active = snapshot.active_turn.as_ref().map(|turn| turn.id.clone());
        if let Some(turn) = snapshot.last_turn
            && self.last_turn.as_ref() != Some(&turn.id)
        {
            self.last_turn = Some(turn.id);
            self.approval = None;
            if self.active.is_none() || single_prompt {
                return Ok(Some(turn.outcome));
            }
            self.finish_turn(turn.outcome)?;
            self.lagged = true;
        }
        if let Some(active) = snapshot.active_turn {
            self.awaiting_start = false;
            self.cancelling |= active.phase == TurnPhase::Cancelling;
        }
        if let Some(draft) = snapshot.assistant_draft {
            self.view.restore_assistant(draft.item_id, &draft.blocks)?;
        }

        self.restore_approval(snapshot.pending_approval)?;
        Ok(None)
    }

    fn restore_approval(&mut self, pending: Option<ApprovalRequest>) -> io::Result<()> {
        let pending = pending.filter(|request| {
            !self.yolo
                && !self.cancel_requested
                && !self.cancelling
                && self.resolved.as_ref() != Some(&request.approval_id)
        });
        self.approval = match (self.approval.take(), pending) {
            (Some(prompt), Some(request))
                if prompt.request().approval_id == request.approval_id =>
            {
                match &prompt {
                    ApprovalPrompt::Decision(_) => self.view.reprompt_approval()?,
                    ApprovalPrompt::DenyReason(_) => self.view.prompt_deny_reason()?,
                }
                Some(prompt)
            }
            (_, Some(request)) => {
                discard_input(self.input);
                self.view.show_approval(&request)?;
                Some(ApprovalPrompt::Decision(request))
            }
            (_, None) => None,
        };
        Ok(())
    }

    async fn handle_input(&mut self, line: Option<String>) -> AppResult<()> {
        let Some(prompt) = self.approval.take() else {
            return Ok(());
        };
        let Some(line) = line.as_deref().map(str::trim) else {
            self.approval = Some(prompt);
            self.cancel_requested = true;
            return Ok(());
        };

        let (request, decision) = match prompt {
            ApprovalPrompt::Decision(request) if is_allow(line) => {
                (request, ApprovalDecision::AllowOnce)
            }
            ApprovalPrompt::Decision(request) if is_deny(line) => {
                self.view.close_approval_prompt()?;
                self.view.prompt_deny_reason()?;
                self.approval = Some(ApprovalPrompt::DenyReason(request));
                return Ok(());
            }
            ApprovalPrompt::Decision(request) => {
                if let Some((answer, reason)) = line.split_once(' ')
                    && is_deny(answer)
                    && let Some(reason) = deny_reason(reason)
                {
                    (
                        request,
                        ApprovalDecision::Deny {
                            reason: Some(reason),
                        },
                    )
                } else {
                    self.view.reprompt_approval()?;
                    self.approval = Some(ApprovalPrompt::Decision(request));
                    return Ok(());
                }
            }
            ApprovalPrompt::DenyReason(request) => (
                request,
                ApprovalDecision::Deny {
                    reason: deny_reason(line),
                },
            ),
        };
        self.view.close_approval_prompt()?;
        let approval_id = request.approval_id;
        self.handle
            .send(Command::ResolveApproval {
                command_id: command_id(),
                approval_id: approval_id.clone(),
                decision,
            })
            .await?;
        self.resolved = Some(approval_id);
        Ok(())
    }

    fn handle_event(&mut self, envelope: EventEnvelope) -> AppResult<Option<TurnOutcome>> {
        if envelope.stream_epoch != self.watermark.0 || envelope.event_seq <= self.watermark.1 {
            return Ok(None);
        }
        self.watermark.1 = envelope.event_seq;
        match envelope.payload {
            Event::TurnStarted { inputs } => {
                self.active = envelope.turn_id;
                self.awaiting_start = false;
                for id in inputs.iter().filter_map(|input| input.input_id.as_ref()) {
                    self.queued.remove(id);
                }
                self.view.inputs_committed(&inputs, false)?;
            }
            Event::InputsCommitted { inputs } => {
                for id in inputs.iter().filter_map(|input| input.input_id.as_ref()) {
                    self.queued.remove(id);
                }
                self.view.inputs_committed(&inputs, true)?;
            }
            Event::TextDelta { item_id, delta } => {
                self.view
                    .assistant_delta(item_id, BlockKind::Text, &delta)?;
            }
            Event::ThinkingDelta { item_id, delta } => {
                self.view
                    .assistant_delta(item_id, BlockKind::Thinking, &delta)?;
            }
            Event::ThinkingRedacted { item_id } => {
                self.view
                    .assistant_delta(item_id, BlockKind::Redacted, "[redacted thinking]")?;
            }
            Event::AssistantMessageCommitted {
                item_id, blocks, ..
            } => {
                self.view.commit_assistant(item_id, &blocks)?;
            }
            Event::ToolCallUpdated {
                item_id,
                tool_name,
                preview,
                status,
                ..
            } => {
                if matches!(
                    status,
                    ToolCallStatus::Running | ToolCallStatus::Finished { .. }
                ) && self
                    .approval
                    .as_ref()
                    .is_some_and(|prompt| prompt.request().item_id == item_id)
                {
                    self.view.close_approval_prompt()?;
                    self.approval = None;
                }
                let was_spinning = self.view.is_spinning();
                self.view
                    .tool_updated(item_id, &tool_name, preview.as_ref(), status)?;
                if !was_spinning && self.view.is_spinning() {
                    self.animation.reset();
                }
            }
            Event::ApprovalRequested { request }
                if !self.yolo && !self.cancel_requested && !self.cancelling =>
            {
                self.view.prepare_approval()?;
                // Input queued before the approval prompt belongs to the previous execution phase.
                discard_input(self.input);
                self.view.show_approval(&request)?;
                self.approval = Some(ApprovalPrompt::Decision(request));
            }
            Event::UsageUpdated { usage: delta } => {
                self.turn_usage.accumulate(&delta);
                self.session_usage.accumulate(&delta);
            }
            Event::InstructionsLoaded { instructions } => {
                self.view
                    .instructions(&instructions, self.seen_instructions, true)?;
            }
            Event::SessionModelUpdated { provider, model } => {
                self.view.model_updated(&provider, &model)?;
            }
            Event::BackgroundTaskUpdated { task } => self.view.task_updated(&task)?,
            Event::ErrorRaised { error, .. } => self.view.error(&error)?,
            Event::TurnFinished { outcome } => {
                self.last_turn = self.active.take();
                return Ok(Some(outcome));
            }
            Event::InputQueued { input } => {
                self.queued.insert(input.id);
            }
            Event::InputModeChanged { input_id, mode } => {
                if self.approval.is_some() {
                    self.view.close_approval_prompt()?;
                }
                self.view.input_mode_changed(&input_id, mode)?;
                match &self.approval {
                    Some(ApprovalPrompt::Decision(_)) => self.view.reprompt_approval()?,
                    Some(ApprovalPrompt::DenyReason(_)) => self.view.prompt_deny_reason()?,
                    None => {}
                }
            }
            Event::InputRemoved { input_id } => {
                self.queued.remove(&input_id);
            }
            Event::QueuePausedChanged { paused } => self.queue_paused = paused,
            Event::TurnPhaseChanged {
                phase: TurnPhase::Cancelling,
            } if !self.cancelling => {
                self.cancelling = true;
                self.view.cancelling(self.approval.take().is_some())?;
            }
            Event::TurnPhaseChanged { .. } | Event::ApprovalRequested { .. } => {}
        }
        Ok(None)
    }
}

fn is_allow(answer: &str) -> bool {
    answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes")
}

fn is_deny(answer: &str) -> bool {
    answer.eq_ignore_ascii_case("n") || answer.eq_ignore_ascii_case("no")
}

fn deny_reason(line: &str) -> Option<String> {
    let reason = line.trim();
    (!reason.is_empty()).then(|| reason.to_owned())
}

fn discard_input(input: &mut mpsc::UnboundedReceiver<String>) {
    for _ in 0..input.len() {
        let _ = input.try_recv();
    }
}
