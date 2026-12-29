//! Assembles the harness and drives the terminal through commands and events.

use std::{
    io::Write,
    path::Path,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use felo::core::{
    ApprovalGate, EventReceiver, EventRecvError, Harness, InMemorySessionStore,
    InteractiveApprovalGate, ModelProvider, StaticToolProvider, Tool, ToolProvider,
    YoloApprovalGate,
};
use felo::protocol::{
    ApprovalDecision, ApprovalId, ApprovalRequest, AssistantBlock, Command, CommandId, Event,
    EventEnvelope, Item, SessionId, TokenUsage, ToolCallStatus, TurnId, TurnOutcome,
};
use felo::tools::{EditTool, GlobTool, GrepTool, ReadTool, ShellTool, WriteTool};
use tokio::{
    runtime::Handle,
    sync::mpsc,
    time::{self, Interval, MissedTickBehavior},
};

use crate::render::TerminalView;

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

/// Registers the six built-in tools used by the CLI.
fn default_tool_provider() -> Arc<dyn ToolProvider> {
    let tools: [Arc<dyn Tool>; 6] = [
        Arc::new(ReadTool),
        Arc::new(GlobTool::new()),
        Arc::new(GrepTool::new()),
        Arc::new(EditTool),
        Arc::new(WriteTool),
        Arc::new(ShellTool::default()),
    ];
    Arc::new(StaticToolProvider::from_tools(tools))
}

fn default_system_prompt(workspace: &Path) -> String {
    format!(
        "工作区：{}。先定位相关代码，再做最小修改并运行适当的验证。尊重用户拒绝，说明结果。",
        workspace.display()
    )
}

/// Assembles the in-process harness used by the CLI.
pub fn build_harness(
    provider: Arc<dyn ModelProvider>,
    workspace: &Path,
    yolo: bool,
    rt: &Handle,
) -> Harness {
    let gate: Arc<dyn ApprovalGate> = if yolo {
        Arc::new(YoloApprovalGate)
    } else {
        Arc::new(InteractiveApprovalGate::new())
    };
    Harness::builder(provider, Arc::new(InMemorySessionStore::new()))
        .tools(default_tool_provider())
        .approval_gate(gate)
        .system_prompt(default_system_prompt(workspace))
        .spawn(rt)
}

fn command_id() -> CommandId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    CommandId::new(format!("cmd-{seq}"))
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
}

impl CliApp<'_> {
    /// Runs a single turn with a startup prompt, or reads prompts interactively.
    pub async fn run(
        mut self,
        workspace: &Path,
        provider: &str,
        model: &str,
        prompt: Option<String>,
    ) -> AppResult<ExitCode> {
        let path = workspace.to_str().ok_or("Workspace path must be UTF-8")?;
        let session = self.handle.create_session(path, provider, model).await?;
        if let Some(prompt) = prompt {
            return Ok(match self.turn(&session.id, prompt).await? {
                TurnOutcome::Completed => ExitCode::SUCCESS,
                TurnOutcome::Failed | TurnOutcome::Cancelled => ExitCode::FAILURE,
            });
        }
        loop {
            TerminalView::new(self.out, self.err, self.tty).prompt()?;
            let line = tokio::select! {
                biased;
                Some(()) = self.cancel.recv() => break,
                line = self.input.recv() => line,
            };
            match line.as_deref().map(str::trim) {
                None | Some("/exit" | "/quit") => break,
                Some("") => {}
                Some(prompt) => {
                    self.turn(&session.id, prompt.into()).await?;
                }
            }
        }
        Ok(ExitCode::SUCCESS)
    }

    async fn turn(&mut self, session: &SessionId, text: String) -> AppResult<TurnOutcome> {
        let (initial, events) = self.handle.subscribe(session).await?;
        self.handle
            .send(Command::Submit {
                command_id: command_id(),
                session_id: session.clone(),
                text,
            })
            .await?;

        let view = TerminalView::new(self.out, self.err, self.tty);
        let mut animation = time::interval(Duration::from_millis(120));
        animation.set_missed_tick_behavior(MissedTickBehavior::Delay);
        TurnLoop {
            handle: self.handle,
            session,
            input: &mut self.input,
            cancel: &mut self.cancel,
            yolo: self.yolo,
            initial_items: initial.items.len(),
            initial_last_turn: initial.last_turn.map(|turn| turn.id),
            events,
            watermark: (initial.stream_epoch, initial.last_event_seq),
            active: None,
            approval: None,
            resolved: None,
            cancel_requested: false,
            cancelling: false,
            lagged: false,
            usage: TokenUsage {
                input_tokens: 0,
                output_tokens: 0,
                cache_read_tokens: None,
                cache_write_tokens: None,
            },
            view,
            animation,
        }
        .run()
        .await
    }
}

struct TurnLoop<'a> {
    handle: &'a Harness,
    session: &'a SessionId,
    input: &'a mut mpsc::UnboundedReceiver<String>,
    cancel: &'a mut mpsc::UnboundedReceiver<()>,
    yolo: bool,
    initial_items: usize,
    initial_last_turn: Option<TurnId>,
    events: EventReceiver,
    watermark: (u64, u64),
    active: Option<TurnId>,
    approval: Option<ApprovalPrompt>,
    resolved: Option<ApprovalId>,
    cancel_requested: bool,
    cancelling: bool,
    lagged: bool,
    usage: TokenUsage,
    view: TerminalView<'a>,
    animation: Interval,
}

impl TurnLoop<'_> {
    async fn run(mut self) -> AppResult<TurnOutcome> {
        let outcome = loop {
            self.send_cancel_if_needed().await?;

            let outcome = tokio::select! {
                biased;
                Some(()) = self.cancel.recv(), if !self.cancel_requested => {
                    self.cancel_requested = true;
                    None
                }
                event = self.events.recv() => match event {
                    Ok(envelope) => self.handle_event(envelope)?,
                    Err(EventRecvError::Lagged(skipped)) => self.resync(Some(skipped)).await?,
                    Err(EventRecvError::Closed) => {
                        let outcome = self.resync(None).await?;
                        // A failed journal append can isolate the session before the turn has a record.
                        outcome.or_else(|| self.active.is_none().then_some(TurnOutcome::Failed))
                    }
                },
                _ = self.animation.tick(), if self.view.is_spinning() => {
                    self.view.tick()?;
                    None
                }
                line = self.input.recv(), if self.approval.is_some() || !self.input.is_closed() || !self.input.is_empty() => {
                    self.handle_input(line).await?;
                    None
                }
            };

            if let Some(outcome) = outcome {
                break outcome;
            }
        };

        discard_input(self.input);
        if self.cancel_requested {
            for _ in 0..self.cancel.len() {
                let _ = self.cancel.try_recv();
            }
        }
        self.view.finish_turn(outcome, &self.usage, self.lagged)?;
        Ok(outcome)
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

    async fn resync(&mut self, skipped: Option<u64>) -> AppResult<Option<TurnOutcome>> {
        self.lagged = true;
        self.view.resyncing(skipped, self.approval.is_some())?;
        let (snapshot, receiver) = self.handle.subscribe(self.session).await?;
        self.events = receiver;
        self.watermark = (snapshot.stream_epoch, snapshot.last_event_seq);

        for item in snapshot.items.into_iter().skip(self.initial_items) {
            if let Item::AssistantMessage { id, blocks, .. } = item {
                self.view.restore_text(id, &assistant_text(blocks))?;
            }
        }
        if let Some(draft) = snapshot.assistant_draft {
            self.view
                .restore_text(draft.item_id, &assistant_text(draft.blocks))?;
        }
        self.active = snapshot.active_turn.map(|turn| turn.id);
        if self.active.is_none()
            && let Some(turn) = snapshot
                .last_turn
                .filter(|turn| self.initial_last_turn.as_ref() != Some(&turn.id))
        {
            return Ok(Some(turn.outcome));
        }

        let pending = snapshot.pending_approval.filter(|request| {
            !self.yolo
                && !self.cancel_requested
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
        Ok(None)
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
            Event::TurnStarted { .. } => self.active = envelope.turn_id,
            Event::TextDelta { item_id, delta } => self.view.text_delta(item_id, &delta)?,
            Event::AssistantMessageCommitted {
                item_id, blocks, ..
            } => {
                self.view.commit_text(item_id, &assistant_text(blocks))?;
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
            Event::ApprovalRequested { request } if !self.yolo && !self.cancel_requested => {
                self.view.prepare_approval()?;
                // Input queued before the approval prompt belongs to the previous execution phase.
                discard_input(self.input);
                self.view.show_approval(&request)?;
                self.approval = Some(ApprovalPrompt::Decision(request));
            }
            Event::UsageUpdated { usage: delta } => {
                self.usage.input_tokens += delta.input_tokens;
                self.usage.output_tokens += delta.output_tokens;
            }
            Event::ErrorRaised { error, .. } => self.view.error(&error)?,
            Event::TurnFinished { outcome } => return Ok(Some(outcome)),
            Event::ThinkingDelta { .. }
            | Event::ThinkingRedacted { .. }
            | Event::TurnPhaseChanged { .. }
            | Event::ApprovalRequested { .. }
            | Event::InstructionsLoaded { .. }
            | Event::SessionModelUpdated { .. } => {}
        }
        Ok(None)
    }
}

fn assistant_text(blocks: Vec<AssistantBlock>) -> String {
    blocks
        .into_iter()
        .filter_map(|block| match block {
            AssistantBlock::Text { text } => Some(text),
            _ => None,
        })
        .collect()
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
