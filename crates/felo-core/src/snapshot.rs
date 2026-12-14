//! 将事实账本投影为面向前端的权威 `SessionSnapshot`。

use std::collections::HashMap;

use felo_protocol::{
    ActiveTurn, FinishedTurn, Item, SessionSnapshot, ToolCallId, ToolCallStatus, ToolPreview,
    TurnId, TurnPhase,
};

use crate::store::{JournalEntry, JournalRecord, Session};

/// 跨多条账本记录折叠到同一 `Item` 时使用的强类型索引键；未来新增其他折叠项时按需扩展变体。
#[derive(PartialEq, Eq, Hash)]
enum FoldKey<'a> {
    ToolCall(&'a ToolCallId),
}

fn update_tool_item(
    items: &mut [Item],
    folded_items: &HashMap<FoldKey<'_>, usize>,
    tool_call_id: &ToolCallId,
    new_preview: Option<&ToolPreview>,
    new_status: ToolCallStatus,
) {
    if let Some(&index) = folded_items.get(&FoldKey::ToolCall(tool_call_id))
        && let Item::ToolCall {
            preview, status, ..
        } = &mut items[index]
    {
        if let Some(incoming) = new_preview {
            preview.get_or_insert_with(|| incoming.clone());
        }
        *status = new_status;
    }
}

fn set_turn_phase(snapshot: &mut SessionSnapshot, turn_id: &TurnId, phase: TurnPhase) -> bool {
    let Some(active_turn) = snapshot
        .active_turn
        .as_mut()
        .filter(|turn| turn.id == *turn_id)
    else {
        return false;
    };

    active_turn.phase = phase;
    // 平铺的审批只在当前回合等待审批时有效。
    if phase != TurnPhase::AwaitingApproval {
        snapshot.pending_approval = None;
    }
    true
}

/// 按账本顺序重建快照，事件流的水位由运行时另行设置。
pub fn project_snapshot(session: &Session, records: &[JournalRecord]) -> SessionSnapshot {
    let mut snapshot = SessionSnapshot {
        session_id: session.id.clone(),
        workspace_path: session.workspace_path.clone(),
        provider: session.provider.clone(),
        model: session.model.clone(),
        last_event_seq: 0,
        stream_epoch: 0,
        active_turn: None,
        last_turn: None,
        items: Vec::new(),
        pending_approval: None,
    };
    let mut folded_items: HashMap<FoldKey<'_>, usize> = HashMap::new();

    for record in records {
        match &record.entry {
            JournalEntry::TurnStarted {
                turn_id,
                user_item_id,
                text,
            } => {
                folded_items.clear();
                snapshot.active_turn = Some(ActiveTurn {
                    id: turn_id.clone(),
                    phase: TurnPhase::Preparing,
                });
                snapshot.pending_approval = None;
                snapshot.items.push(Item::UserMessage {
                    id: user_item_id.clone(),
                    text: text.clone(),
                });
            }
            JournalEntry::AssistantMessageCommitted {
                item_id,
                text,
                opaque_blocks,
                ..
            } => {
                snapshot.items.push(Item::AssistantMessage {
                    id: item_id.clone(),
                    text: text.clone(),
                    opaque_blocks: opaque_blocks.clone(),
                });
            }
            JournalEntry::ToolCallProposed {
                item_id,
                tool_call_id,
                tool_name,
                preview,
                ..
            } => {
                let index = snapshot.items.len();
                snapshot.items.push(Item::ToolCall {
                    id: item_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    tool_name: tool_name.clone(),
                    preview: preview.clone(),
                    status: ToolCallStatus::Pending,
                });
                folded_items.insert(FoldKey::ToolCall(tool_call_id), index);
            }
            JournalEntry::ApprovalRequested { request } => {
                if !set_turn_phase(&mut snapshot, &request.turn_id, TurnPhase::AwaitingApproval) {
                    continue;
                }
                snapshot.pending_approval = Some(request.clone());
                update_tool_item(
                    &mut snapshot.items,
                    &folded_items,
                    &request.tool_call_id,
                    Some(&request.preview),
                    ToolCallStatus::AwaitingApproval,
                );
            }
            JournalEntry::ApprovalResolved {
                turn_id,
                approval_id,
                ..
            } => {
                if snapshot.pending_approval.as_ref().is_some_and(|request| {
                    request.turn_id == *turn_id && request.approval_id == *approval_id
                }) {
                    snapshot.pending_approval = None;
                    set_turn_phase(&mut snapshot, turn_id, TurnPhase::Preparing);
                }
            }
            JournalEntry::ToolExecutionStarted {
                turn_id,
                tool_call_id,
            } => {
                set_turn_phase(&mut snapshot, turn_id, TurnPhase::RunningTool);
                update_tool_item(
                    &mut snapshot.items,
                    &folded_items,
                    tool_call_id,
                    None,
                    ToolCallStatus::Running,
                );
            }
            JournalEntry::ToolExecutionFinished {
                turn_id,
                tool_call_id,
                outcome,
            } => {
                set_turn_phase(&mut snapshot, turn_id, TurnPhase::Preparing);
                update_tool_item(
                    &mut snapshot.items,
                    &folded_items,
                    tool_call_id,
                    None,
                    ToolCallStatus::Finished {
                        outcome: outcome.clone(),
                    },
                );
            }
            JournalEntry::ErrorRecorded {
                item_id: Some(id),
                error,
                ..
            } => {
                snapshot.items.push(Item::ErrorNotice {
                    id: id.clone(),
                    error: error.clone(),
                });
            }
            JournalEntry::TurnFinished { turn_id, outcome } => {
                if snapshot
                    .active_turn
                    .as_ref()
                    .is_some_and(|turn| turn.id == *turn_id)
                {
                    snapshot.active_turn = None;
                    snapshot.pending_approval = None;
                    snapshot.last_turn = Some(FinishedTurn {
                        id: turn_id.clone(),
                        outcome: *outcome,
                    });
                }
            }
            JournalEntry::UsageRecorded { .. }
            | JournalEntry::ErrorRecorded { item_id: None, .. } => {}
        }
    }

    snapshot
}
