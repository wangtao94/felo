//! 推进单回合的模型流与串行工具调用。

use std::{collections::HashSet, path::PathBuf, sync::Arc};

use felo_protocol::{
    ApprovalDecision, ApprovalId, ApprovalRequest, ErrorInfo, Event, ItemId, OpaqueBlock,
    SessionId, ToolCallId, ToolCallOutcome, ToolCallStatus, ToolPreview, TurnId, TurnOutcome,
    TurnPhase,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    ApprovalGate, ContextBuilder, ContextInput, CoreError, JournalEntry, ModelEvent, ModelProvider,
    ProposedToolCall, ProviderError, Session, SessionStore, StopReason, ToolContext, ToolProvider,
};

pub const DEFAULT_MAX_STEPS: usize = 32;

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
            approvals: 0,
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

        let tool_ctx = ToolContext {
            workspace_root: PathBuf::from(&session.workspace_path),
        };
        for _ in 0..self.max_steps {
            let step = match self
                .collect_model_step(&mut turn, &session, cancel.clone())
                .await?
            {
                Ok(step) => step,
                Err(error) => return turn.fail(error.to_error_info()).await,
            };
            let assistant =
                step.assistant_item_id
                    .map(|item_id| JournalEntry::AssistantMessageCommitted {
                        turn_id: turn.id.clone(),
                        item_id,
                        text: step.text,
                        opaque_blocks: step.opaque_blocks,
                    });

            let error = match (step.stop_reason, step.tool_calls.is_empty()) {
                (StopReason::EndTurn, true) => {
                    let outcome = TurnOutcome::Completed;
                    let mut entries: Vec<_> = assistant.into_iter().collect();
                    entries.push(JournalEntry::TurnFinished {
                        turn_id: turn.id.clone(),
                        outcome,
                    });
                    turn.record_batch(entries).await?;
                    turn.emit(Event::TurnFinished { outcome });
                    return Ok(outcome);
                }
                (StopReason::ToolUse, false) => {
                    let mut ids = HashSet::new();
                    for call in &step.tool_calls {
                        let message = if call.id.as_str().trim().is_empty() {
                            "model returned a blank tool call ID".into()
                        } else if !ids.insert(&call.id) {
                            format!("model returned a duplicate tool call ID: {}", call.id)
                        } else {
                            continue;
                        };
                        return turn
                            .fail(ProviderError::Protocol(message).to_error_info())
                            .await;
                    }
                    for (item_id, call) in
                        turn.propose_tool_calls(assistant, step.tool_calls).await?
                    {
                        self.run_tool(&mut turn, &tool_ctx, item_id, call, cancel.clone())
                            .await?;
                    }
                    turn.phase(TurnPhase::Preparing);
                    continue;
                }
                (StopReason::MaxTokens, _) => {
                    return turn
                        .fail(ErrorInfo {
                            code: "max_tokens".into(),
                            message: "model output truncated due to max_tokens".into(),
                            recoverable: true,
                            params: Default::default(),
                        })
                        .await;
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
            return turn.fail(error.to_error_info()).await;
        }

        let error = ErrorInfo {
            code: "max_steps_exceeded".into(),
            message: format!("turn exceeded max steps ({})", self.max_steps),
            recoverable: false,
            params: Default::default(),
        };
        turn.fail(error).await
    }

    async fn collect_model_step(
        &self,
        turn: &mut TurnExecution<'_>,
        session: &Session,
        cancel: CancellationToken,
    ) -> Result<Result<ModelStep, ProviderError>, CoreError> {
        let records = self.store.load_journal(turn.session_id).await?;
        let tool_specs = self.tools.specs();
        let request = self.context_builder.build(ContextInput {
            session,
            records: &records,
            tools: &tool_specs,
            system_prompt: self.system_prompt.as_deref(),
        })?;
        let mut stream = match self.provider.stream(request, cancel).await {
            Ok(stream) => stream,
            Err(error) => return Ok(Err(error)),
        };
        turn.phase(TurnPhase::Streaming);
        // 正文和工具调用先暂存，待回合校验终止原因后一起提交。
        let mut assistant_item_id = None;
        let mut text = String::new();
        let mut opaque_blocks = Vec::new();
        let mut tool_calls = Vec::new();
        let stop_reason = loop {
            let event = stream.recv().await.unwrap_or_else(|| {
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
                    .await?;
                    turn.emit(Event::UsageUpdated { usage });
                }
                Ok(ModelEvent::Done { stop_reason }) => break stop_reason,
                Err(error) => return Ok(Err(error)),
            }
        };
        if !opaque_blocks.is_empty() {
            assistant_item_id.get_or_insert_with(|| turn.next_item());
        }
        Ok(Ok(ModelStep {
            assistant_item_id,
            text,
            opaque_blocks,
            tool_calls,
            stop_reason,
        }))
    }

    async fn run_tool(
        &self,
        turn: &mut TurnExecution<'_>,
        ctx: &ToolContext,
        item_id: ItemId,
        call: ProposedToolCall,
        cancel: CancellationToken,
    ) -> Result<(), CoreError> {
        let prepared = match self.tools.get(&call.name) {
            Some(tool) => tool
                .prepare(ctx, call.arguments)
                .await
                .map_err(|error| error.into_outcome()),
            None => Err(ToolCallOutcome::Failed {
                code: "unknown_tool".into(),
                message: format!("unknown tool: {}", call.name),
            }),
        };
        let mut entries = Vec::new();
        let (preview, outcome) = match prepared {
            Err(outcome) => (None, outcome),
            Ok(prepared) => {
                let preview = Some(prepared.preview().clone());
                let allowed = if prepared.needs_approval() {
                    let (approval_id, decision) = self
                        .request_approval(
                            turn,
                            &item_id,
                            &call.id,
                            &call.name,
                            prepared.preview(),
                            cancel.clone(),
                        )
                        .await?;
                    let allowed = matches!(decision, ApprovalDecision::AllowOnce);
                    entries.push(JournalEntry::ApprovalResolved {
                        turn_id: turn.id.clone(),
                        approval_id,
                        item_id: item_id.clone(),
                        decision,
                    });
                    allowed
                } else {
                    true
                };
                let outcome = if allowed {
                    // 有执行意图而无结果时，恢复流程才能识别未知副作用并防止重放。
                    entries.push(JournalEntry::ToolExecutionStarted {
                        turn_id: turn.id.clone(),
                        item_id: item_id.clone(),
                    });
                    turn.record_batch(std::mem::take(&mut entries)).await?;
                    turn.phase(TurnPhase::RunningTool);
                    turn.tool_updated(
                        &item_id,
                        &call.id,
                        &call.name,
                        preview.clone(),
                        ToolCallStatus::Running,
                    );
                    match prepared.execute(cancel).await {
                        Ok(output) => ToolCallOutcome::Succeeded { output },
                        Err(error) => error.into_outcome(),
                    }
                } else {
                    ToolCallOutcome::Denied { reason: None }
                };
                (preview, outcome)
            }
        };
        entries.push(JournalEntry::ToolExecutionFinished {
            turn_id: turn.id.clone(),
            item_id: item_id.clone(),
            outcome: outcome.clone(),
        });
        turn.record_batch(entries).await?;
        turn.tool_updated(
            &item_id,
            &call.id,
            &call.name,
            preview,
            ToolCallStatus::Finished { outcome },
        );
        Ok(())
    }

    async fn request_approval(
        &self,
        turn: &mut TurnExecution<'_>,
        item_id: &ItemId,
        tool_call_id: &ToolCallId,
        tool_name: &str,
        preview: &ToolPreview,
        cancel: CancellationToken,
    ) -> Result<(ApprovalId, ApprovalDecision), CoreError> {
        turn.approvals += 1;
        let request = ApprovalRequest {
            approval_id: format!("{}:approval-{}", turn.id, turn.approvals).into(),
            turn_id: turn.id.clone(),
            item_id: item_id.clone(),
            tool_call_id: tool_call_id.clone(),
            tool_name: tool_name.to_owned(),
            preview: preview.clone(),
        };
        turn.record(JournalEntry::ApprovalRequested {
            request: request.clone(),
        })
        .await?;
        turn.phase(TurnPhase::AwaitingApproval);
        turn.tool_updated(
            item_id,
            tool_call_id,
            tool_name,
            Some(preview.clone()),
            ToolCallStatus::AwaitingApproval,
        );
        turn.emit(Event::ApprovalRequested {
            request: request.clone(),
        });
        let approval_id = request.approval_id.clone();
        let decision = self.approval_gate.request(request, cancel).await?;
        Ok((approval_id, decision))
    }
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
    approvals: usize,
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
    ) -> Result<Vec<(ItemId, ProposedToolCall)>, CoreError> {
        // 上下文投影在第一条工具结果处收拢助手消息，所有提案必须先入账。
        let mut entries = Vec::with_capacity(tool_calls.len() + usize::from(assistant.is_some()));
        entries.extend(assistant);
        let mut proposed = Vec::with_capacity(tool_calls.len());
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
            proposed.push((item_id, call));
        }
        self.record_batch(entries).await?;
        for (item_id, call) in &proposed {
            self.tool_updated(item_id, &call.id, &call.name, None, ToolCallStatus::Pending);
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

    fn tool_updated(
        &self,
        item_id: &ItemId,
        tool_call_id: &ToolCallId,
        tool_name: &str,
        preview: Option<ToolPreview>,
        status: ToolCallStatus,
    ) {
        self.emit(Event::ToolCallUpdated {
            item_id: item_id.clone(),
            tool_call_id: tool_call_id.clone(),
            tool_name: tool_name.to_owned(),
            preview,
            status,
        });
    }

    async fn fail(&mut self, error: ErrorInfo) -> Result<TurnOutcome, CoreError> {
        let outcome = TurnOutcome::Failed;
        let item_id = Some(self.next_item());
        self.record_batch(vec![
            JournalEntry::ErrorRecorded {
                turn_id: self.id.clone(),
                item_id: item_id.clone(),
                error: error.clone(),
            },
            JournalEntry::TurnFinished {
                turn_id: self.id.clone(),
                outcome,
            },
        ])
        .await?;
        self.emit(Event::ErrorRaised { item_id, error });
        self.emit(Event::TurnFinished { outcome });
        Ok(outcome)
    }
}
