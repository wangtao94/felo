//! 推进单回合的模型流与串行工具调用。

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
    ApprovalDecision, ApprovalId, ApprovalRequest, ErrorInfo, Event, ItemId, OpaqueBlock,
    SessionId, ToolCallOutcome, ToolCallStatus, ToolPreview, TurnId, TurnOutcome, TurnPhase,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    ApprovalGate, ContextBuilder, ContextInput, CoreError, JournalEntry, ModelEvent, ModelProvider,
    PreparedToolCall, ProposedToolCall, ProviderError, Session, SessionStore, StopReason,
    ToolContext, ToolError, ToolProvider,
};

pub const DEFAULT_MAX_STEPS: usize = 32;

static NEXT_APPROVAL_SEQ: AtomicU64 = AtomicU64::new(1);

/// 以会话账本为事实源，协调单回合的模型、审批与工具。调用方负责同会话互斥。
pub struct TurnRunner {
    provider: Arc<dyn ModelProvider>,
    store: Arc<dyn SessionStore>,
    context_builder: Arc<dyn ContextBuilder>,
    approval_gate: Arc<dyn ApprovalGate>,
    tools: Arc<dyn ToolProvider>,
    system_prompt: Option<String>,
    max_steps: usize,
}

impl TurnRunner {
    pub fn new(
        provider: Arc<dyn ModelProvider>,
        store: Arc<dyn SessionStore>,
        context_builder: Arc<dyn ContextBuilder>,
        approval_gate: Arc<dyn ApprovalGate>,
        tools: Arc<dyn ToolProvider>,
    ) -> Self {
        Self {
            provider,
            store,
            context_builder,
            approval_gate,
            tools,
            system_prompt: None,
            max_steps: DEFAULT_MAX_STEPS,
        }
    }

    pub fn with_system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps.max(1);
        self
    }

    pub async fn run(
        &self,
        session_id: &SessionId,
        turn_id: TurnId,
        user_text: String,
        event_tx: &mpsc::UnboundedSender<Event>,
        cancel: CancellationToken,
    ) -> Result<TurnOutcome, CoreError> {
        let session = self.store.get_session(session_id).await?;
        let mut turn = TurnExecution {
            store: self.store.as_ref(),
            session_id,
            id: turn_id,
            event_tx,
            items: 0,
            cancelling_emitted: false,
        };
        let user_item_id = turn.next_item();
        turn.record(JournalEntry::TurnStarted {
            turn_id: turn.id.clone(),
            user_item_id: user_item_id.clone(),
            text: user_text.clone(),
        })
        .await?;
        turn.emit(Event::TurnStarted {
            user_item_id,
            text: user_text,
        });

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
        };
        for _ in 0..self.max_steps {
            let step = self.collect_model_step(turn, session, &cancel).await?;
            check_cancel(&cancel)?;
            let assistant =
                step.assistant_item_id
                    .map(|item_id| JournalEntry::AssistantMessageCommitted {
                        turn_id: turn.id.clone(),
                        item_id,
                        text: step.text,
                        opaque_blocks: step.opaque_blocks,
                    });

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
        let tool_specs = self.tools.specs();
        let request = self.context_builder.build(ContextInput {
            session,
            records: &records,
            tools: &tool_specs,
            system_prompt: self.system_prompt.as_deref(),
        })?;
        check_cancel(cancel)?;
        let stream = self.provider.stream(request, cancel.clone()).await;
        check_cancel(cancel)?;
        let mut stream = stream.map_err(|error| TurnStop::Failed(error.to_error_info()))?;
        turn.phase(TurnPhase::Streaming);
        // 正文和工具调用先暂存，待回合校验终止原因后一起提交。
        let mut assistant_item_id = None;
        let mut text = String::new();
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
                Ok(ModelEvent::TextDelta(delta)) if !delta.is_empty() => {
                    let item_id = assistant_item_id
                        .get_or_insert_with(|| turn.next_item())
                        .clone();
                    text.push_str(&delta);
                    turn.emit(Event::TextDelta { item_id, delta });
                }
                Ok(ModelEvent::TextDelta(_)) => {}
                Ok(ModelEvent::OpaqueBlock(block)) => opaque_blocks.push(block),
                Ok(ModelEvent::ToolCallComplete(call)) => tool_calls.push(call),
                Ok(ModelEvent::Usage(usage)) => {
                    turn.record(JournalEntry::UsageRecorded {
                        turn_id: turn.id.clone(),
                        usage: usage.clone(),
                    })
                    .await
                    .map_err(TurnStop::from_store)?;
                    turn.emit(Event::UsageUpdated { usage });
                }
                Ok(ModelEvent::Done { stop_reason }) => break stop_reason,
                Err(error) => return Err(TurnStop::Failed(error.to_error_info())),
            }
        };
        if !opaque_blocks.is_empty() {
            assistant_item_id.get_or_insert_with(|| turn.next_item());
        }
        Ok(ModelStep {
            assistant_item_id,
            text,
            opaque_blocks,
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
            Err(outcome) if cancel.is_cancelled() => return Err(TurnStop::Cancelled(Some(outcome))),
            Err(outcome) => return turn.finish_tool(pending, outcome, Vec::new()).await,
        };
        check_cancel(cancel)?;

        pending.preview = Some(prepared.preview().clone());
        let mut entries = Vec::new();
        if prepared.needs_approval() {
            let (approval_id, decision) = self
                .request_approval(turn, pending, prepared.preview(), cancel.clone())
                .await?;
            entries.push(JournalEntry::ApprovalResolved {
                turn_id: turn.id.clone(),
                approval_id,
                item_id: pending.item_id.clone(),
                decision: decision.clone(),
            });
            if let ApprovalDecision::Deny { reason } = decision {
                return turn
                    .finish_tool(pending, ToolCallOutcome::Denied { reason }, entries)
                    .await;
            }
        }
        check_cancel(cancel)?;

        // 有执行意图而无结果时，恢复流程才能识别未知副作用并防止重放。
        entries.push(JournalEntry::ToolExecutionStarted {
            turn_id: turn.id.clone(),
            item_id: pending.item_id.clone(),
        });
        turn.record_batch(entries)
            .await
            .map_err(TurnStop::from_store)?;
        turn.phase(TurnPhase::RunningTool);
        turn.tool_updated(pending, ToolCallStatus::Running);

        let result = turn
            .await_cooperative(cancel, prepared.execute(cancel.clone()))
            .await;
        let outcome = match result {
            Ok(output) => ToolCallOutcome::Succeeded { output },
            Err(ToolError::Cancelled) => ToolCallOutcome::CancelledDuringExecution,
            Err(error) => error.into_outcome(),
        };
        if cancel.is_cancelled() || outcome == ToolCallOutcome::CancelledDuringExecution {
            return Err(TurnStop::Cancelled(Some(outcome)));
        }
        turn.finish_tool(pending, outcome, Vec::new()).await
    }

    async fn request_approval(
        &self,
        turn: &TurnExecution<'_>,
        tool: &PendingToolCall,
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
        turn.record(JournalEntry::ApprovalRequested {
            request: request.clone(),
        })
        .await
        .map_err(TurnStop::from_store)?;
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
    preview: Option<ToolPreview>,
}

struct ModelStep {
    assistant_item_id: Option<ItemId>,
    text: String,
    opaque_blocks: Vec<OpaqueBlock>,
    tool_calls: Vec<ProposedToolCall>,
    stop_reason: StopReason,
}

struct TurnExecution<'a> {
    store: &'a dyn SessionStore,
    session_id: &'a SessionId,
    id: TurnId,
    event_tx: &'a mpsc::UnboundedSender<Event>,
    items: usize,
    cancelling_emitted: bool,
}

impl TurnExecution<'_> {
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
        // 上下文投影在第一条工具结果处收拢助手消息，所有提案必须先入账。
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
                preview: None,
            });
            proposed.push_back(PendingToolCall {
                item_id,
                call,
                preview: None,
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
        self.store.append_entries(self.session_id, entries).await?;
        Ok(())
    }

    fn emit(&self, event: Event) {
        let _ = self.event_tx.send(event);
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

    /// 取消触发时先通知 `Cancelling`，仍不 drop 原 Future，等待工具完成协作清理。
    async fn await_cooperative<F: Future>(&mut self, cancel: &CancellationToken, fut: F) -> F::Output {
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
            preview: tool.preview.clone(),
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

    async fn finish_tool(
        &self,
        tool: &PendingToolCall,
        outcome: ToolCallOutcome,
        mut entries: Vec<JournalEntry>,
    ) -> Result<(), TurnStop> {
        entries.push(self.tool_finished_entry(tool, outcome.clone()));
        self.record_batch(entries)
            .await
            .map_err(TurnStop::from_store)?;
        self.tool_updated(tool, ToolCallStatus::Finished { outcome });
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

        // 未结算的提案必须与终态同批关闭，下次投影才能读到完整配对。
        let tool_results: Vec<_> = pending
            .into_iter()
            .map(|tool| {
                let outcome = current_outcome
                    .take()
                    .unwrap_or(ToolCallOutcome::CancelledBeforeExecution);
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

        for (tool, outcome) in tool_results {
            self.tool_updated(&tool, ToolCallStatus::Finished { outcome });
        }
        if let Some((item_id, error)) = error {
            self.emit(Event::ErrorRaised { item_id, error });
        }
        self.emit(Event::TurnFinished { outcome });
        Ok(outcome)
    }
}
