//! Drives a single turn's model streams and serial tool calls.

use std::{
    collections::{HashSet, VecDeque},
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use felo_protocol::{
    ApprovalDecision, ApprovalId, ApprovalRequest, AssistantBlock, CommittedInput, ErrorInfo,
    Event, InputId, InputSource, ItemId, QueuedInput, SessionId, ToolCallOutcome, ToolCallStatus,
    ToolPreview, TurnId, TurnOutcome, TurnPhase,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    ApprovalGate, ContextBuilder, ContextInput, CoreError, JournalEntry, ModelEvent, ModelProvider,
    PreparedToolCall, ProjectInstruction, ProposedToolCall, ProviderError, Session, SessionStore,
    SessionTaskHandle, StartedBackgroundTask, StopReason, ToolAction, ToolContext, ToolError,
    ToolExecution, ToolProvider,
    approval::{PermissionEvaluator, PermissionInput, PermissionVerdict},
    instructions::{self, DEFAULT_MAX_SCOPED_INSTRUCTION_BYTES},
    task::{InternalTaskRequest, TaskRegistration},
};

pub const DEFAULT_MAX_STEPS: usize = 32;

static NEXT_APPROVAL_SEQ: AtomicU64 = AtomicU64::new(1);

/// Coordinates model requests, approvals, and tools using the session journal as
/// the source of truth. The caller enforces one active turn per session.
pub(crate) struct TurnRunner {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    context_builder: Arc<dyn ContextBuilder>,
    approval_gate: Arc<dyn ApprovalGate>,
    tools: Arc<dyn ToolProvider>,
    steer_tx: mpsc::UnboundedSender<SteerRequest>,
    task_request_tx: Option<mpsc::UnboundedSender<InternalTaskRequest>>,
    system_prompt: Option<String>,
    max_steps: usize,
}

pub(crate) struct SteerRequest {
    pub(crate) session_id: SessionId,
    pub(crate) turn_id: TurnId,
    pub(crate) reply_tx: oneshot::Sender<Vec<QueuedInput>>,
}

pub(crate) struct PendingTurnInput {
    pub(crate) input_id: Option<InputId>,
    pub(crate) source: InputSource,
    pub(crate) text: String,
}

impl TurnRunner {
    pub(crate) fn new(
        provider: Arc<dyn ModelProvider>,
        store: Arc<dyn SessionStore>,
        context_builder: Arc<dyn ContextBuilder>,
        approval_gate: Arc<dyn ApprovalGate>,
        tools: Arc<dyn ToolProvider>,
        steer_tx: mpsc::UnboundedSender<SteerRequest>,
    ) -> Self {
        Self {
            provider,
            store,
            context_builder,
            approval_gate,
            tools,
            steer_tx,
            task_request_tx: None,
            system_prompt: None,
            max_steps: DEFAULT_MAX_STEPS,
        }
    }

    pub(crate) fn with_task_requests(
        mut self,
        tx: mpsc::UnboundedSender<InternalTaskRequest>,
    ) -> Self {
        self.task_request_tx = Some(tx);
        self
    }

    pub(crate) fn with_system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    pub(crate) fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps.max(1);
        self
    }

    pub(crate) async fn run(
        &self,
        session_id: &SessionId,
        turn_id: TurnId,
        inputs: Vec<PendingTurnInput>,
        publish: &(dyn Fn(Event) + Sync),
        cancel: CancellationToken,
        base_instructions: Arc<[ProjectInstruction]>,
    ) -> Result<TurnOutcome, CoreError> {
        let session = self.store.get_session(session_id).await?;
        let mut turn = TurnExecution {
            store: self.store.as_ref(),
            session_id,
            id: turn_id,
            publish,
            items: 0,
            cancelling_emitted: false,
            base_instructions,
            scoped_ignored: HashSet::new(),
            scoped_remaining: DEFAULT_MAX_SCOPED_INSTRUCTION_BYTES,
        };
        let inputs: Vec<_> = inputs
            .into_iter()
            .map(|input| CommittedInput {
                input_id: input.input_id,
                item_id: turn.next_item(),
                source: input.source,
                text: input.text,
            })
            .collect();
        turn.record(JournalEntry::TurnStarted {
            turn_id: turn.id.clone(),
            inputs: inputs.clone(),
        })
        .await?;
        turn.emit(Event::TurnStarted { inputs });

        let mut pending = VecDeque::new();
        let result = self
            .run_steps(&mut turn, &session, &mut pending, cancel)
            .await;
        turn.finish(result, pending).await
    }

    async fn run_steps(
        &self,
        turn: &mut TurnExecution<'_>,
        session: &Session,
        pending: &mut VecDeque<PendingToolCall>,
        cancel: CancellationToken,
    ) -> Result<Option<JournalEntry>, TurnStop> {
        let tool_ctx = ToolContext {
            workspace_root: PathBuf::from(&session.workspace_path),
            session_id: Some(session.id.clone()),
            tasks: self.task_request_tx.as_ref().map(|tx| SessionTaskHandle {
                session_id: session.id.clone(),
                tx: tx.clone(),
            }),
        };
        for step_index in 0..self.max_steps {
            if step_index != 0 {
                check_cancel(&cancel)?;
                self.commit_steer(turn).await?;
            }
            let step = self.collect_model_step(turn, session, &cancel).await?;
            check_cancel(&cancel)?;
            let assistant = step.assistant;

            let error = match (step.stop_reason, step.tool_calls.is_empty()) {
                (StopReason::EndTurn, true) => return Ok(assistant),
                (StopReason::ToolUse, false) => {
                    validate_tool_call_ids(&step.tool_calls).map_err(TurnStop::Failed)?;
                    *pending = turn
                        .propose_tool_calls(assistant, step.tool_calls, &cancel)
                        .await?;
                    while let Some(tool) = pending.front_mut() {
                        check_cancel(&cancel)?;
                        self.run_tool(turn, &tool_ctx, tool, &cancel).await?;
                        pending.pop_front();
                    }
                    check_cancel(&cancel)?;
                    turn.phase(TurnPhase::Preparing);
                    continue;
                }
                (StopReason::MaxTokens, _) => {
                    return Err(TurnStop::Failed(ErrorInfo {
                        code: "max_tokens".into(),
                        message: "model output truncated due to max_tokens".into(),
                        recoverable: true,
                        params: Default::default(),
                    }));
                }
                (StopReason::ToolUse, true) => {
                    ProviderError::Protocol("model stopped with tool_use without tool calls".into())
                }
                (StopReason::EndTurn, false) => ProviderError::Protocol(
                    "model stopped with end_turn while returning tool calls".into(),
                ),
                (StopReason::Other(reason), _) => ProviderError::Protocol(format!(
                    "model stopped with unexpected reason: {reason}"
                )),
            };
            return Err(TurnStop::Failed(error.to_error_info()));
        }

        Err(TurnStop::Failed(ErrorInfo {
            code: "max_steps_exceeded".into(),
            message: format!("turn exceeded max steps ({})", self.max_steps),
            recoverable: false,
            params: Default::default(),
        }))
    }

    async fn commit_steer(&self, turn: &mut TurnExecution<'_>) -> Result<(), TurnStop> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.steer_tx
            .send(SteerRequest {
                session_id: turn.session_id.clone(),
                turn_id: turn.id.clone(),
                reply_tx,
            })
            .map_err(|_| TurnStop::Store(CoreError::HarnessClosed))?;
        // Once reserved, finish the commit even if cancellation arrives before the next step.
        let queued = reply_rx
            .await
            .map_err(|_| TurnStop::Store(CoreError::HarnessClosed))?;
        if queued.is_empty() {
            return Ok(());
        }
        let inputs: Vec<_> = queued
            .into_iter()
            .map(|input| CommittedInput {
                input_id: Some(input.id),
                item_id: turn.next_item(),
                source: input.source,
                text: input.text,
            })
            .collect();
        turn.record(JournalEntry::InputsCommitted {
            turn_id: turn.id.clone(),
            inputs: inputs.clone(),
        })
        .await
        .map_err(TurnStop::Store)?;
        turn.emit(Event::InputsCommitted { inputs });
        Ok(())
    }

    async fn collect_model_step(
        &self,
        turn: &mut TurnExecution<'_>,
        session: &Session,
        cancel: &CancellationToken,
    ) -> Result<ModelStep, TurnStop> {
        check_cancel(cancel)?;
        let records = self
            .store
            .load_journal(turn.session_id)
            .await
            .map_err(TurnStop::from_store)?;
        turn.sync_scoped_state(&records);
        let tool_specs = self.tools.specs();
        let request = self.context_builder.build(ContextInput {
            session,
            records: &records,
            tools: &tool_specs,
            system_prompt: self.system_prompt.as_deref(),
            project_instructions: &turn.base_instructions,
        })?;
        check_cancel(cancel)?;
        let stream = self.provider.stream(request, cancel.clone()).await;
        check_cancel(cancel)?;
        let mut stream = stream.map_err(|error| TurnStop::Failed(error.to_error_info()))?;
        turn.phase(TurnPhase::Streaming);
        // Buffer assistant blocks and tool calls until the finish reason is validated.
        let mut assistant_item_id = None;
        let mut blocks = Vec::new();
        let mut thinking_started = None;
        let mut opaque_blocks = Vec::new();
        let mut tool_calls = Vec::new();
        let stop_reason = loop {
            let event = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(TurnStop::Cancelled(None)),
                event = stream.recv() => event,
            };
            check_cancel(cancel)?;
            let event = event.unwrap_or_else(|| {
                Err(ProviderError::StreamBroken(
                    "model stream closed before done".into(),
                ))
            });
            match event {
                Ok(ModelEvent::ThinkingDelta(delta)) if !delta.is_empty() => {
                    let item_id = assistant_item_id
                        .get_or_insert_with(|| turn.next_item())
                        .clone();
                    if let Some(AssistantBlock::Thinking { text, .. }) = blocks.last_mut() {
                        text.push_str(&delta);
                    } else {
                        blocks.push(AssistantBlock::Thinking {
                            text: delta.clone(),
                            duration_ms: None,
                        });
                        thinking_started = Some(Instant::now());
                    }
                    turn.emit(Event::ThinkingDelta { item_id, delta });
                }
                Ok(ModelEvent::ThinkingRedacted) => {
                    finalize_thinking(&mut thinking_started, &mut blocks);
                    let item_id = assistant_item_id.get_or_insert_with(|| turn.next_item());
                    if !matches!(blocks.last(), Some(AssistantBlock::RedactedThinking)) {
                        blocks.push(AssistantBlock::RedactedThinking);
                        turn.emit(Event::ThinkingRedacted {
                            item_id: item_id.clone(),
                        });
                    }
                }
                Ok(ModelEvent::TextDelta(delta)) if !delta.is_empty() => {
                    finalize_thinking(&mut thinking_started, &mut blocks);
                    let item_id = assistant_item_id
                        .get_or_insert_with(|| turn.next_item())
                        .clone();
                    if let Some(AssistantBlock::Text { text }) = blocks.last_mut() {
                        text.push_str(&delta);
                    } else {
                        blocks.push(AssistantBlock::Text {
                            text: delta.clone(),
                        });
                    }
                    turn.emit(Event::TextDelta { item_id, delta });
                }
                Ok(ModelEvent::ThinkingDelta(_) | ModelEvent::TextDelta(_)) => {}
                Ok(ModelEvent::OpaqueBlock(block)) => opaque_blocks.push(block),
                Ok(ModelEvent::ToolCallComplete(call)) => {
                    finalize_thinking(&mut thinking_started, &mut blocks);
                    tool_calls.push(call);
                }
                Ok(ModelEvent::Usage(usage)) => {
                    turn.record(JournalEntry::UsageRecorded {
                        turn_id: turn.id.clone(),
                        usage: usage.clone(),
                    })
                    .await
                    .map_err(TurnStop::from_store)?;
                    turn.emit(Event::UsageUpdated { usage });
                }
                Ok(ModelEvent::Done { stop_reason }) => {
                    finalize_thinking(&mut thinking_started, &mut blocks);
                    break stop_reason;
                }
                Err(error) => return Err(TurnStop::Failed(error.to_error_info())),
            }
        };
        let assistant = (!blocks.is_empty() || !opaque_blocks.is_empty()).then(|| {
            JournalEntry::AssistantMessageCommitted {
                turn_id: turn.id.clone(),
                item_id: assistant_item_id.unwrap_or_else(|| turn.next_item()),
                blocks,
                opaque_blocks,
            }
        });
        Ok(ModelStep {
            assistant,
            tool_calls,
            stop_reason,
        })
    }

    async fn prepare_tool(
        &self,
        turn: &mut TurnExecution<'_>,
        ctx: &ToolContext,
        pending: &mut PendingToolCall,
        cancel: &CancellationToken,
    ) -> Result<Result<PreparedToolCall, ToolCallOutcome>, TurnStop> {
        let Some(tool) = self.tools.get(&pending.call.name) else {
            return Ok(Err(ToolCallOutcome::Failed {
                code: "unknown_tool".into(),
                message: format!("unknown tool: {}", pending.call.name),
            }));
        };
        let arguments = std::mem::take(&mut pending.call.arguments);
        let result = turn
            .await_cooperative(cancel, tool.prepare(ctx, arguments, cancel.clone()))
            .await;
        match result {
            Ok(prepared) => Ok(Ok(prepared)),
            Err(ToolError::Cancelled) => Err(TurnStop::Cancelled(None)),
            Err(error) => Ok(Err(error.into_outcome())),
        }
    }

    async fn run_tool(
        &self,
        turn: &mut TurnExecution<'_>,
        ctx: &ToolContext,
        pending: &mut PendingToolCall,
        cancel: &CancellationToken,
    ) -> Result<(), TurnStop> {
        let prepared = match self.prepare_tool(turn, ctx, pending, cancel).await? {
            Ok(prepared) => prepared,
            Err(outcome) if cancel.is_cancelled() => {
                return Err(TurnStop::Cancelled(Some(outcome)));
            }
            Err(outcome) => {
                return turn
                    .finish_tool(pending, outcome, Vec::new(), Vec::new(), None)
                    .await;
            }
        };
        check_cancel(cancel)?;

        pending.preview = PreviewState::Unrecorded(prepared.preview().clone());
        let mut entries = Vec::new();
        let input = PermissionInput {
            action: prepared.action(),
            workspace_root: &ctx.workspace_root,
        };
        match PermissionEvaluator.evaluate(&input) {
            PermissionVerdict::Allow => {}
            PermissionVerdict::Ask => {
                let (approval_id, decision) = self
                    .request_approval(turn, pending, prepared.preview(), cancel.clone())
                    .await?;
                entries.push(JournalEntry::ApprovalResolved {
                    turn_id: turn.id.clone(),
                    approval_id,
                    item_id: pending.item_id.clone(),
                    decision: decision.clone(),
                });
                match decision {
                    ApprovalDecision::AllowOnce => {}
                    ApprovalDecision::Deny { reason } => {
                        return turn
                            .finish_tool(
                                pending,
                                ToolCallOutcome::Denied { reason },
                                entries,
                                Vec::new(),
                                None,
                            )
                            .await;
                    }
                }
            }
        }
        check_cancel(cancel)?;

        // Persist the intent first so recovery can identify unknown outcomes and avoid replaying side effects.
        entries.extend(pending.prepared_entry(&turn.id));
        entries.push(JournalEntry::ToolExecutionStarted {
            turn_id: turn.id.clone(),
            item_id: pending.item_id.clone(),
        });
        turn.record_batch(entries)
            .await
            .map_err(TurnStop::from_store)?;
        pending.mark_preview_recorded();
        turn.phase(TurnPhase::RunningTool);
        turn.tool_updated(pending, ToolCallStatus::Running);

        let target = match prepared.action() {
            ToolAction::Read { path }
            | ToolAction::Modify { path }
            | ToolAction::Create { path } => Some((path.clone(), false)),
            ToolAction::Shell { cwd, .. } => Some((cwd.clone(), true)),
            ToolAction::ReadTaskOutput { .. } | ToolAction::StopTask { .. } => None,
        };
        let result = turn
            .await_cooperative(cancel, prepared.execute_with_background(cancel.clone()))
            .await;
        let (outcome, background) = match result {
            Ok(ToolExecution::Output(output)) => (ToolCallOutcome::Succeeded { output }, None),
            Ok(ToolExecution::Background { output, task }) => {
                (ToolCallOutcome::Succeeded { output }, Some(task))
            }
            Err(error) => (error.into_outcome(), None),
        };
        if background.is_none()
            && (cancel.is_cancelled() || outcome == ToolCallOutcome::CancelledDuringExecution)
        {
            return Err(TurnStop::Cancelled(Some(outcome)));
        }
        let instructions = if let Some(target) = target
            && matches!(outcome, ToolCallOutcome::Succeeded { .. })
            && !cancel.is_cancelled()
        {
            turn.load_scoped(ctx.workspace_root.clone(), target).await?
        } else {
            Vec::new()
        };
        let registration = if let Some(task) = background {
            if check_cancel(cancel).is_err() {
                let _ = task.confirm.send(false);
                return Err(TurnStop::Cancelled(Some(
                    ToolCallOutcome::CancelledDuringExecution,
                )));
            }
            let handle = ctx
                .tasks
                .as_ref()
                .ok_or(TurnStop::Store(CoreError::HarnessClosed))?;
            Some((handle, task))
        } else {
            if cancel.is_cancelled() {
                return Err(TurnStop::Cancelled(Some(outcome)));
            }
            None
        };
        turn.finish_tool(pending, outcome, Vec::new(), instructions, registration)
            .await
    }

    async fn request_approval(
        &self,
        turn: &TurnExecution<'_>,
        tool: &mut PendingToolCall,
        preview: &ToolPreview,
        cancel: CancellationToken,
    ) -> Result<(ApprovalId, ApprovalDecision), TurnStop> {
        let seq = NEXT_APPROVAL_SEQ.fetch_add(1, Ordering::Relaxed);
        let request = ApprovalRequest {
            approval_id: format!("{}:{}:approval-{}", turn.session_id, turn.id, seq).into(),
            turn_id: turn.id.clone(),
            item_id: tool.item_id.clone(),
            tool_call_id: tool.call.id.clone(),
            tool_name: tool.call.name.clone(),
            preview: preview.clone(),
        };
        let pending = self.approval_gate.request(request.clone())?;
        let mut entries: Vec<_> = tool.prepared_entry(&turn.id).into_iter().collect();
        entries.push(JournalEntry::ApprovalRequested {
            turn_id: request.turn_id.clone(),
            item_id: request.item_id.clone(),
            approval_id: request.approval_id.clone(),
        });
        turn.record_batch(entries).await.map_err(TurnStop::Store)?;
        tool.mark_preview_recorded();
        turn.phase(TurnPhase::AwaitingApproval);
        turn.tool_updated(tool, ToolCallStatus::AwaitingApproval);
        let approval_id = request.approval_id.clone();
        turn.emit(Event::ApprovalRequested { request });
        let decision = pending.wait(cancel).await?;
        Ok((approval_id, decision))
    }
}

fn validate_tool_call_ids(tool_calls: &[ProposedToolCall]) -> Result<(), ErrorInfo> {
    let mut ids = HashSet::new();
    for call in tool_calls {
        let message = if call.id.as_str().trim().is_empty() {
            "model returned a blank tool call ID".into()
        } else if !ids.insert(&call.id) {
            format!("model returned a duplicate tool call ID: {}", call.id)
        } else {
            continue;
        };
        return Err(ProviderError::Protocol(message).to_error_info());
    }
    Ok(())
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), TurnStop> {
    if cancel.is_cancelled() {
        return Err(TurnStop::Cancelled(None));
    }
    Ok(())
}

enum TurnStop {
    Cancelled(Option<ToolCallOutcome>),
    Failed(ErrorInfo),
    Store(CoreError),
}

impl TurnStop {
    fn from_store(error: CoreError) -> Self {
        match error {
            CoreError::Store(_)
            | CoreError::SessionNotFound(_)
            | CoreError::SessionAlreadyExists(_) => Self::Store(error),
            _ => error.into(),
        }
    }
}

impl From<CoreError> for TurnStop {
    fn from(error: CoreError) -> Self {
        let code = match error {
            CoreError::Cancelled => return Self::Cancelled(None),
            CoreError::Approval(_) => "approval",
            CoreError::InvalidHistory(_) => "invalid_history",
            CoreError::Store(_) => "store",
            CoreError::SessionNotFound(_) => "session_not_found",
            CoreError::SessionAlreadyExists(_) => "session_already_exists",
            CoreError::SessionBusy(_) => "session_busy",
            CoreError::UnsupportedProvider { .. } => "unsupported_provider",
            CoreError::HarnessClosed => "harness_closed",
        };
        Self::Failed(ErrorInfo {
            code: code.into(),
            message: error.to_string(),
            recoverable: false,
            params: Default::default(),
        })
    }
}

struct PendingToolCall {
    item_id: ItemId,
    call: ProposedToolCall,
    preview: PreviewState,
}

#[derive(Default)]
enum PreviewState {
    #[default]
    Absent,
    Unrecorded(ToolPreview),
    Recorded(ToolPreview),
}

impl PreviewState {
    fn recorded(&self) -> Option<&ToolPreview> {
        match self {
            Self::Recorded(preview) => Some(preview),
            Self::Absent | Self::Unrecorded(_) => None,
        }
    }
}

impl PendingToolCall {
    fn prepared_entry(&self, turn_id: &TurnId) -> Option<JournalEntry> {
        let PreviewState::Unrecorded(preview) = &self.preview else {
            return None;
        };
        Some(JournalEntry::ToolCallPrepared {
            turn_id: turn_id.clone(),
            item_id: self.item_id.clone(),
            preview: preview.clone(),
        })
    }

    fn mark_preview_recorded(&mut self) {
        self.preview = match std::mem::take(&mut self.preview) {
            PreviewState::Unrecorded(preview) => PreviewState::Recorded(preview),
            state => state,
        };
    }
}

fn finalize_thinking(thinking_started: &mut Option<Instant>, blocks: &mut [AssistantBlock]) {
    if let Some(started) = thinking_started.take()
        && let Some(AssistantBlock::Thinking { duration_ms, .. }) = blocks.last_mut()
    {
        *duration_ms = Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX));
    }
}

struct ModelStep {
    assistant: Option<JournalEntry>,
    tool_calls: Vec<ProposedToolCall>,
    stop_reason: StopReason,
}

struct TurnExecution<'a> {
    store: &'a dyn SessionStore,
    session_id: &'a SessionId,
    id: TurnId,
    publish: &'a (dyn Fn(Event) + Sync),
    items: usize,
    cancelling_emitted: bool,
    base_instructions: Arc<[ProjectInstruction]>,
    scoped_ignored: HashSet<String>,
    scoped_remaining: usize,
}

impl TurnExecution<'_> {
    fn sync_scoped_state(&mut self, records: &[crate::JournalRecord]) {
        self.scoped_ignored.clear();
        self.scoped_remaining = DEFAULT_MAX_SCOPED_INSTRUCTION_BYTES;
        for record in records {
            if let JournalEntry::ScopedInstructionsLoaded {
                source, content, ..
            } = &record.entry
            {
                self.scoped_ignored.insert(source.clone());
                self.scoped_remaining = self.scoped_remaining.saturating_sub(content.len());
            }
        }
    }
    fn next_item(&mut self) -> ItemId {
        self.items += 1;
        format!("{}:item-{}", self.id, self.items).into()
    }

    async fn propose_tool_calls(
        &mut self,
        assistant: Option<JournalEntry>,
        tool_calls: Vec<ProposedToolCall>,
        cancel: &CancellationToken,
    ) -> Result<VecDeque<PendingToolCall>, TurnStop> {
        // Context projection assembles the assistant message at the first tool result,
        // so every proposal must already be in the journal.
        let mut entries = Vec::with_capacity(tool_calls.len() + usize::from(assistant.is_some()));
        entries.extend(assistant);
        let mut proposed = VecDeque::with_capacity(tool_calls.len());
        for call in tool_calls {
            let item_id = self.next_item();
            entries.push(JournalEntry::ToolCallProposed {
                turn_id: self.id.clone(),
                item_id: item_id.clone(),
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                arguments: call.arguments.clone(),
            });
            proposed.push_back(PendingToolCall {
                item_id,
                call,
                preview: PreviewState::Absent,
            });
        }
        check_cancel(cancel)?;
        self.record_batch(entries)
            .await
            .map_err(TurnStop::from_store)?;
        for tool in &proposed {
            self.tool_updated(tool, ToolCallStatus::Pending);
        }
        Ok(proposed)
    }

    async fn record(&self, entry: JournalEntry) -> Result<(), CoreError> {
        self.store.append_entry(self.session_id, entry).await?;
        Ok(())
    }

    async fn record_batch(&self, entries: Vec<JournalEntry>) -> Result<(), CoreError> {
        let records = self.store.append_entries(self.session_id, entries).await?;
        // Commit the assistant message in the same batch as the proposals or completed turn before publishing events.
        for record in records {
            if let JournalEntry::AssistantMessageCommitted {
                item_id,
                blocks,
                opaque_blocks,
                ..
            } = record.entry
            {
                self.emit(Event::AssistantMessageCommitted {
                    item_id,
                    blocks,
                    opaque_blocks,
                });
            }
        }
        Ok(())
    }

    fn emit(&self, event: Event) {
        (self.publish)(event);
    }

    fn phase(&self, phase: TurnPhase) {
        self.emit(Event::TurnPhaseChanged { phase });
    }

    fn emit_cancelling(&mut self) {
        if !self.cancelling_emitted {
            self.cancelling_emitted = true;
            self.phase(TurnPhase::Cancelling);
        }
    }

    /// Reports `Cancelling` immediately and keeps polling the future until the tool finishes cleanup.
    async fn await_cooperative<F: Future>(
        &mut self,
        cancel: &CancellationToken,
        fut: F,
    ) -> F::Output {
        tokio::pin!(fut);
        tokio::select! {
            biased;
            result = &mut fut => result,
            _ = cancel.cancelled() => {
                self.emit_cancelling();
                fut.await
            }
        }
    }

    fn tool_updated(&self, tool: &PendingToolCall, status: ToolCallStatus) {
        self.emit(Event::ToolCallUpdated {
            item_id: tool.item_id.clone(),
            tool_call_id: tool.call.id.clone(),
            tool_name: tool.call.name.clone(),
            preview: tool.preview.recorded().cloned(),
            status,
        });
    }

    fn tool_finished_entry(
        &self,
        tool: &PendingToolCall,
        outcome: ToolCallOutcome,
    ) -> JournalEntry {
        JournalEntry::ToolExecutionFinished {
            turn_id: self.id.clone(),
            item_id: tool.item_id.clone(),
            outcome,
        }
    }

    async fn load_scoped(
        &self,
        workspace_root: PathBuf,
        (path, is_dir): (PathBuf, bool),
    ) -> Result<Vec<ProjectInstruction>, TurnStop> {
        let ignored = self.scoped_ignored.clone();
        let remaining = self.scoped_remaining;
        tokio::task::spawn_blocking(move || {
            instructions::load_scoped(&workspace_root, &path, is_dir, &ignored, remaining)
        })
        .await
        .map_err(|error| {
            TurnStop::Store(CoreError::Store(format!(
                "scoped instruction task failed: {error}"
            )))
        })
    }

    async fn finish_tool(
        &mut self,
        tool: &mut PendingToolCall,
        outcome: ToolCallOutcome,
        mut entries: Vec<JournalEntry>,
        instructions: Vec<ProjectInstruction>,
        registration: Option<(&SessionTaskHandle, StartedBackgroundTask)>,
    ) -> Result<(), TurnStop> {
        entries.extend(tool.prepared_entry(&self.id));
        entries.push(self.tool_finished_entry(tool, outcome.clone()));
        let summaries: Vec<_> = instructions
            .iter()
            .map(ProjectInstruction::summary)
            .collect();
        let loaded_meta: Vec<_> = instructions
            .iter()
            .map(|instruction| (instruction.source.clone(), instruction.content.len()))
            .collect();
        entries.extend(instructions.into_iter().map(|instruction| {
            JournalEntry::ScopedInstructionsLoaded {
                turn_id: self.id.clone(),
                item_id: tool.item_id.clone(),
                source: instruction.source,
                content: instruction.content,
                truncated: instruction.truncated,
            }
        }));
        let mut events = vec![Event::ToolCallUpdated {
            item_id: tool.item_id.clone(),
            tool_call_id: tool.call.id.clone(),
            tool_name: tool.call.name.clone(),
            preview: match &tool.preview {
                PreviewState::Unrecorded(preview) | PreviewState::Recorded(preview) => {
                    Some(preview.clone())
                }
                PreviewState::Absent => None,
            },
            status: ToolCallStatus::Finished { outcome },
        }];
        if !summaries.is_empty() {
            events.push(Event::InstructionsLoaded {
                instructions: summaries,
            });
        }

        if let Some((handle, task)) = registration {
            handle
                .request(|reply| {
                    InternalTaskRequest::Register(Box::new(TaskRegistration {
                        session_id: self.session_id.clone(),
                        turn_id: self.id.clone(),
                        item_id: tool.item_id.clone(),
                        entries,
                        events,
                        task,
                        reply,
                    }))
                })
                .await
                .map_err(|error| match error {
                    CoreError::Cancelled => {
                        TurnStop::Cancelled(Some(ToolCallOutcome::CancelledDuringExecution))
                    }
                    error => TurnStop::from_store(error),
                })?;
        } else {
            self.record_batch(entries)
                .await
                .map_err(TurnStop::from_store)?;
            for event in events {
                self.emit(event);
            }
        }
        tool.mark_preview_recorded();
        for (source, bytes) in loaded_meta {
            self.scoped_ignored.insert(source);
            self.scoped_remaining = self.scoped_remaining.saturating_sub(bytes);
        }
        Ok(())
    }

    async fn finish(
        &mut self,
        result: Result<Option<JournalEntry>, TurnStop>,
        pending: VecDeque<PendingToolCall>,
    ) -> Result<TurnOutcome, CoreError> {
        let mut entries = Vec::new();
        let (outcome, mut current_outcome, error) = match result {
            Ok(assistant) => {
                entries.extend(assistant);
                (TurnOutcome::Completed, None, None)
            }
            Err(TurnStop::Cancelled(tool_outcome)) => {
                self.emit_cancelling();
                (TurnOutcome::Cancelled, tool_outcome, None)
            }
            Err(TurnStop::Failed(info)) => (
                TurnOutcome::Failed,
                None,
                Some((Some(self.next_item()), info)),
            ),
            Err(TurnStop::Store(error)) => return Err(error),
        };

        // Close pending proposals in the same batch as the turn so the next projection sees complete pairs.
        let tool_results: Vec<_> = pending
            .into_iter()
            .map(|tool| {
                let outcome = current_outcome
                    .take()
                    .unwrap_or(ToolCallOutcome::CancelledBeforeExecution);
                entries.extend(tool.prepared_entry(&self.id));
                entries.push(self.tool_finished_entry(&tool, outcome.clone()));
                (tool, outcome)
            })
            .collect();
        if let Some((item_id, error)) = &error {
            entries.push(JournalEntry::ErrorRecorded {
                turn_id: self.id.clone(),
                item_id: item_id.clone(),
                error: error.clone(),
            });
        }
        entries.push(JournalEntry::TurnFinished {
            turn_id: self.id.clone(),
            outcome,
        });
        self.record_batch(entries).await?;

        for (mut tool, outcome) in tool_results {
            tool.mark_preview_recorded();
            self.tool_updated(&tool, ToolCallStatus::Finished { outcome });
        }
        if let Some((item_id, error)) = error {
            self.emit(Event::ErrorRaised { item_id, error });
        }
        self.emit(Event::TurnFinished { outcome });
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests;
