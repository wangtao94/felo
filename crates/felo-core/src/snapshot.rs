//! Projects journal records and live events into session snapshots for clients.

use std::collections::{HashMap, HashSet};

use felo_protocol::{
    ActiveTurn, ApprovalRequest, AssistantBlock, AssistantDraft, BackgroundTaskStatus,
    CommittedInput, Event, FinishedTurn, InputSource, Item, ItemId, LoadedInstruction, OpaqueBlock,
    SessionSnapshot, TaskSummary, TokenUsage, ToolCallStatus, ToolPreview, TurnId, TurnOutcome,
    TurnPhase,
};

use crate::{
    CoreError,
    store::{JournalEntry, JournalRecord, Session},
};

/// Applies persisted records or ordered live events to the same snapshot.
pub(crate) struct SnapshotProjector {
    snapshot: SessionSnapshot,
    folded_items: HashMap<ItemId, usize>,
}

impl SnapshotProjector {
    fn new(session: &Session) -> Self {
        Self {
            snapshot: SessionSnapshot {
                session_id: session.id.clone(),
                workspace_path: session.workspace_path.clone(),
                provider: session.provider.clone(),
                model: session.model.clone(),
                last_event_seq: 0,
                stream_epoch: 0,
                active_turn: None,
                last_turn: None,
                items: Vec::new(),
                queued_inputs: Vec::new(),
                background_tasks: Vec::new(),
                queue_paused: false,
                pending_approval: None,
                assistant_draft: None,
                loaded_instructions: Vec::new(),
                usage: TokenUsage::default(),
            },
            folded_items: HashMap::new(),
        }
    }

    pub(crate) fn from_records(
        session: &Session,
        records: &[JournalRecord],
    ) -> Result<Self, CoreError> {
        let mut projector = Self::new(session);
        for record in records {
            projector.apply_entry(&record.entry)?;
        }
        Ok(projector)
    }

    pub(crate) fn apply_entry(&mut self, entry: &JournalEntry) -> Result<(), CoreError> {
        match entry {
            JournalEntry::TurnStarted { turn_id, inputs } => self.start_turn(turn_id, inputs),
            JournalEntry::InputsCommitted { turn_id, inputs } => {
                if !self.is_active(Some(turn_id)) {
                    return Err(CoreError::InvalidHistory(format!(
                        "input commit without an active turn {turn_id}"
                    )));
                }
                self.commit_inputs(inputs);
            }
            JournalEntry::AssistantMessageCommitted {
                item_id,
                blocks,
                opaque_blocks,
                ..
            } => {
                self.commit_message(item_id, blocks, opaque_blocks);
            }
            JournalEntry::ToolCallProposed {
                item_id,
                tool_call_id,
                tool_name,
                ..
            } => {
                self.insert_tool_item(
                    item_id,
                    Item::ToolCall {
                        id: item_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        tool_name: tool_name.clone(),
                        preview: None,
                        status: ToolCallStatus::Pending,
                    },
                );
            }
            JournalEntry::ToolCallPrepared {
                turn_id,
                item_id,
                preview,
            } if self.is_active(Some(turn_id)) => {
                let Some(Item::ToolCall {
                    preview: current, ..
                }) = self.tool_item_mut(item_id)
                else {
                    return Err(CoreError::InvalidHistory(format!(
                        "tool preparation without a proposal for item {item_id}"
                    )));
                };
                if current.is_some() {
                    return Err(CoreError::InvalidHistory(format!(
                        "duplicate tool preparation for item {item_id}"
                    )));
                }
                *current = Some(preview.clone());
            }
            JournalEntry::ApprovalRequested {
                turn_id,
                item_id,
                approval_id,
            } if self.is_active(Some(turn_id)) => {
                let Some(Item::ToolCall {
                    tool_call_id,
                    tool_name,
                    preview: Some(preview),
                    status,
                    ..
                }) = self.tool_item_mut(item_id)
                else {
                    return Err(CoreError::InvalidHistory(format!(
                        "approval request without tool preparation for item {item_id}"
                    )));
                };
                let request = ApprovalRequest {
                    approval_id: approval_id.clone(),
                    turn_id: turn_id.clone(),
                    item_id: item_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    preview: preview.clone(),
                };
                *status = ToolCallStatus::AwaitingApproval;
                self.set_turn_phase(TurnPhase::AwaitingApproval);
                self.snapshot.pending_approval = Some(request);
            }
            JournalEntry::ApprovalResolved {
                turn_id,
                approval_id,
                item_id,
                ..
            } => {
                if self
                    .snapshot
                    .pending_approval
                    .as_ref()
                    .is_some_and(|request| {
                        request.turn_id == *turn_id
                            && request.approval_id == *approval_id
                            && request.item_id == *item_id
                    })
                {
                    self.set_turn_phase(TurnPhase::Preparing);
                }
            }
            JournalEntry::ToolExecutionStarted { turn_id, item_id }
                if self.is_active(Some(turn_id)) =>
            {
                if !matches!(
                    self.tool_item_mut(item_id),
                    Some(Item::ToolCall {
                        preview: Some(_),
                        ..
                    })
                ) {
                    return Err(CoreError::InvalidHistory(format!(
                        "tool execution without tool preparation for item {item_id}"
                    )));
                }
                self.update_tool_item(Some(turn_id), item_id, None, &ToolCallStatus::Running);
            }
            JournalEntry::ToolExecutionFinished {
                turn_id,
                item_id,
                outcome,
            } => {
                self.update_tool_item(
                    Some(turn_id),
                    item_id,
                    None,
                    &ToolCallStatus::Finished {
                        outcome: outcome.clone(),
                    },
                );
            }
            JournalEntry::ScopedInstructionsLoaded {
                source,
                content,
                truncated,
                ..
            } => {
                self.add_instruction(LoadedInstruction {
                    source: source.clone(),
                    bytes: content.len() as u64,
                    truncated: *truncated,
                });
            }
            JournalEntry::BackgroundTaskStarted { task, .. } => {
                if task.status != BackgroundTaskStatus::Running
                    || self
                        .snapshot
                        .background_tasks
                        .iter()
                        .any(|known| known.id == task.id)
                {
                    return Err(CoreError::InvalidHistory(format!(
                        "invalid background task start for {}",
                        task.id
                    )));
                }
                self.upsert_task(task);
            }
            JournalEntry::BackgroundTaskFinished { task } => {
                if crate::task::is_active(task.status)
                    || !self
                        .snapshot
                        .background_tasks
                        .iter()
                        .any(|known| known.id == task.id && crate::task::is_active(known.status))
                {
                    return Err(CoreError::InvalidHistory(format!(
                        "invalid background task finish for {}",
                        task.id
                    )));
                }
                self.upsert_task(task);
            }
            JournalEntry::ErrorRecorded {
                item_id: Some(id),
                error,
                ..
            } => {
                self.snapshot.items.push(Item::ErrorNotice {
                    id: id.clone(),
                    error: error.clone(),
                });
            }
            JournalEntry::TurnFinished { turn_id, outcome } => {
                self.finish_turn(Some(turn_id), *outcome)
            }
            JournalEntry::UsageRecorded { usage, .. } => self.snapshot.usage.accumulate(usage),
            JournalEntry::ToolCallPrepared { .. }
            | JournalEntry::ApprovalRequested { .. }
            | JournalEntry::ToolExecutionStarted { .. }
            | JournalEntry::ErrorRecorded { item_id: None, .. } => {}
        }
        Ok(())
    }

    /// Applies ordered events from one session. The caller tracks the watermark and stream epoch.
    pub(crate) fn apply_event(&mut self, turn_id: Option<&TurnId>, event: &Event) {
        match event {
            Event::SessionModelUpdated { provider, model } => {
                if turn_id.is_none() {
                    self.snapshot.provider.clone_from(provider);
                    self.snapshot.model.clone_from(model);
                }
            }
            Event::BackgroundTaskUpdated { task } if turn_id.is_none() => self.upsert_task(task),
            Event::BackgroundTaskUpdated { .. } => {}
            Event::InputQueued { input } => {
                if turn_id.is_none() {
                    self.snapshot.queued_inputs.push(input.clone());
                }
            }
            Event::InputModeChanged { input_id, mode } => {
                if turn_id.is_none()
                    && let Some(input) = self
                        .snapshot
                        .queued_inputs
                        .iter_mut()
                        .find(|input| &input.id == input_id)
                {
                    input.mode = *mode;
                }
            }
            Event::InputRemoved { input_id } => {
                if turn_id.is_none() {
                    self.snapshot
                        .queued_inputs
                        .retain(|input| &input.id != input_id);
                }
            }
            Event::QueuePausedChanged { paused } => {
                if turn_id.is_none() {
                    self.snapshot.queue_paused = *paused;
                }
            }
            Event::TurnStarted { inputs } => {
                if let Some(turn_id) = turn_id {
                    self.start_turn(turn_id, inputs);
                }
            }
            _ if turn_id.is_some() && !self.is_active(turn_id) => {}
            Event::InputsCommitted { inputs } => {
                if turn_id.is_some() {
                    self.commit_inputs(inputs);
                }
            }
            Event::TurnPhaseChanged { phase } => self.set_turn_phase(*phase),
            Event::ThinkingDelta { item_id, delta } if !delta.is_empty() => {
                let blocks = self.draft_blocks(item_id);
                if let Some(AssistantBlock::Thinking { text, .. }) = blocks.last_mut() {
                    text.push_str(delta);
                } else {
                    blocks.push(AssistantBlock::Thinking {
                        text: delta.clone(),
                        duration_ms: None,
                    });
                }
            }
            Event::ThinkingRedacted { item_id } => {
                let blocks = self.draft_blocks(item_id);
                if !matches!(blocks.last(), Some(AssistantBlock::RedactedThinking)) {
                    blocks.push(AssistantBlock::RedactedThinking);
                }
            }
            Event::TextDelta { item_id, delta } if !delta.is_empty() => {
                let blocks = self.draft_blocks(item_id);
                if let Some(AssistantBlock::Text { text }) = blocks.last_mut() {
                    text.push_str(delta);
                } else {
                    blocks.push(AssistantBlock::Text {
                        text: delta.clone(),
                    });
                }
            }
            Event::ThinkingDelta { .. } | Event::TextDelta { .. } => {}
            Event::AssistantMessageCommitted {
                item_id,
                blocks,
                opaque_blocks,
            } => {
                self.commit_message(item_id, blocks, opaque_blocks);
            }
            Event::ToolCallUpdated {
                item_id,
                tool_call_id,
                tool_name,
                preview,
                status,
            } => {
                if !self.folded_items.contains_key(item_id) {
                    self.insert_tool_item(
                        item_id,
                        Item::ToolCall {
                            id: item_id.clone(),
                            tool_call_id: tool_call_id.clone(),
                            tool_name: tool_name.clone(),
                            preview: None,
                            status: ToolCallStatus::Pending,
                        },
                    );
                }
                self.update_tool_item(turn_id, item_id, preview.as_ref(), status);
            }
            Event::ApprovalRequested { request } => {
                if self.is_active(Some(&request.turn_id)) {
                    self.set_turn_phase(TurnPhase::AwaitingApproval);
                    self.snapshot.pending_approval = Some(request.clone());
                    self.update_tool_item(
                        Some(&request.turn_id),
                        &request.item_id,
                        Some(&request.preview),
                        &ToolCallStatus::AwaitingApproval,
                    );
                }
            }
            Event::ErrorRaised {
                item_id: Some(id),
                error,
            } => {
                self.snapshot.items.push(Item::ErrorNotice {
                    id: id.clone(),
                    error: error.clone(),
                });
            }
            Event::TurnFinished { outcome } => self.finish_turn(turn_id, *outcome),
            Event::InstructionsLoaded { instructions } => {
                for instruction in instructions {
                    self.add_instruction(instruction.clone());
                }
            }
            Event::UsageUpdated { usage } => self.snapshot.usage.accumulate(usage),
            Event::ErrorRaised { item_id: None, .. } => {}
        }
    }

    pub(crate) fn snapshot(&self) -> &SessionSnapshot {
        &self.snapshot
    }

    fn upsert_task(&mut self, task: &TaskSummary) {
        if let Some(known) = self
            .snapshot
            .background_tasks
            .iter_mut()
            .find(|known| known.id == task.id)
        {
            known.clone_from(task);
        } else {
            self.snapshot.background_tasks.push(task.clone());
        }
    }

    fn add_instruction(&mut self, instruction: LoadedInstruction) {
        let loaded = &mut self.snapshot.loaded_instructions;
        if !loaded
            .iter()
            .any(|existing| existing.source == instruction.source)
        {
            loaded.push(instruction);
        }
    }

    fn is_active(&self, turn_id: Option<&TurnId>) -> bool {
        self.snapshot
            .active_turn
            .as_ref()
            .is_some_and(|active| turn_id.is_none_or(|id| active.id == *id))
    }

    fn start_turn(&mut self, turn_id: &TurnId, inputs: &[CommittedInput]) {
        self.folded_items.clear();
        self.snapshot.active_turn = Some(ActiveTurn {
            id: turn_id.clone(),
            phase: TurnPhase::Preparing,
        });
        self.snapshot.pending_approval = None;
        self.snapshot.assistant_draft = None;
        self.commit_inputs(inputs);
    }

    fn commit_inputs(&mut self, inputs: &[CommittedInput]) {
        if !self.snapshot.queued_inputs.is_empty() {
            let committed: HashSet<_> = inputs
                .iter()
                .filter_map(|input| input.input_id.as_ref())
                .collect();
            self.snapshot
                .queued_inputs
                .retain(|input| !committed.contains(&input.id));
        }
        self.snapshot
            .items
            .extend(inputs.iter().map(|input| match &input.source {
                InputSource::User => Item::UserMessage {
                    id: input.item_id.clone(),
                    text: input.text.clone(),
                },
                InputSource::TaskCompleted { task_id } => Item::TaskNotification {
                    id: input.item_id.clone(),
                    task_id: task_id.clone(),
                    text: input.text.clone(),
                },
            }));
    }

    fn set_turn_phase(&mut self, phase: TurnPhase) {
        if let Some(active) = self.snapshot.active_turn.as_mut() {
            active.phase = phase;
            // The top-level approval is valid only while the active turn awaits approval.
            if phase != TurnPhase::AwaitingApproval {
                self.snapshot.pending_approval = None;
            }
        }
    }

    fn finish_turn(&mut self, turn_id: Option<&TurnId>, outcome: TurnOutcome) {
        if self.is_active(turn_id)
            && let Some(active) = self.snapshot.active_turn.take()
        {
            self.snapshot.last_turn = Some(FinishedTurn {
                id: active.id,
                outcome,
            });
            self.snapshot.pending_approval = None;
            self.snapshot.assistant_draft = None;
        }
    }

    fn draft_blocks(&mut self, item_id: &ItemId) -> &mut Vec<AssistantBlock> {
        let draft = &mut self.snapshot.assistant_draft;
        if draft
            .as_ref()
            .is_some_and(|draft| draft.item_id != *item_id)
        {
            *draft = None;
        }
        &mut draft
            .get_or_insert_with(|| AssistantDraft {
                item_id: item_id.clone(),
                blocks: Vec::new(),
            })
            .blocks
    }

    fn commit_message(
        &mut self,
        item_id: &ItemId,
        blocks: &[AssistantBlock],
        opaque_blocks: &[OpaqueBlock],
    ) {
        self.snapshot.assistant_draft = None;
        self.snapshot.items.push(Item::AssistantMessage {
            id: item_id.clone(),
            blocks: blocks.to_vec(),
            opaque_blocks: opaque_blocks.to_vec(),
        });
    }

    fn insert_tool_item(&mut self, item_id: &ItemId, item: Item) {
        self.folded_items
            .insert(item_id.clone(), self.snapshot.items.len());
        self.snapshot.items.push(item);
    }

    fn tool_item_mut(&mut self, item_id: &ItemId) -> Option<&mut Item> {
        let index = *self.folded_items.get(item_id)?;
        Some(&mut self.snapshot.items[index])
    }

    fn update_tool_item(
        &mut self,
        turn_id: Option<&TurnId>,
        item_id: &ItemId,
        new_preview: Option<&ToolPreview>,
        new_status: &ToolCallStatus,
    ) {
        if let Some(Item::ToolCall {
            preview, status, ..
        }) = self.tool_item_mut(item_id)
        {
            if let Some(incoming) = new_preview {
                preview.get_or_insert_with(|| incoming.clone());
            }
            *status = new_status.clone();
        }
        if !self.is_active(turn_id)
            || self
                .snapshot
                .pending_approval
                .as_ref()
                .is_some_and(|request| request.item_id != *item_id)
            || self
                .snapshot
                .active_turn
                .as_ref()
                .is_some_and(|turn| turn.phase == TurnPhase::Cancelling)
        {
            return;
        }
        match new_status {
            ToolCallStatus::Running => self.set_turn_phase(TurnPhase::RunningTool),
            ToolCallStatus::Finished { .. } => self.set_turn_phase(TurnPhase::Preparing),
            ToolCallStatus::Pending if self.snapshot.pending_approval.is_some() => {
                self.set_turn_phase(TurnPhase::Preparing);
            }
            ToolCallStatus::Pending | ToolCallStatus::AwaitingApproval => {}
        }
    }
}

#[cfg(test)]
mod tests;
