use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex},
};

use crate::{
    ApprovalGate, ChatMessage, CoreError, FullHistoryContextBuilder, InMemorySessionStore,
    JournalEntry, JournalRecord, ModelEvent, ModelProvider, ModelRequest, ModelStream,
    PendingApproval, PreparedToolCall, ProposedToolCall, ProviderError, Session, SessionStore,
    SnapshotProjector, StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError,
    ToolSpec, YoloApproveGate,
    approval::PermissionEvaluator,
    felo_protocol::{
        ApprovalDecision, ApprovalRequest, AssistantDraft, ErrorInfo, Event, FinishedTurn, Item,
        OpaqueBlock, SessionId, TokenUsage, ToolCallOutcome, ToolCallStatus, ToolOutput,
        ToolPreview, TurnId, TurnOutcome, TurnPhase,
    },
    project_snapshot,
    turn::TurnRunner,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

type Script = Result<Vec<Result<ModelEvent, ProviderError>>, ProviderError>;

#[derive(Default)]
struct FakeProvider {
    scripts: Mutex<VecDeque<Script>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelProvider for FakeProvider {
    fn provider_name(&self) -> &str {
        "fake"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        let script = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request")?;
        let (model_event_tx, model_event_rx) = mpsc::channel(script.len().max(1));
        for event in script {
            model_event_tx.try_send(event).unwrap();
        }
        Ok(model_event_rx)
    }
}

struct FakeTool {
    name: &'static str,
    action: ToolAction,
    store: Arc<RecordingStore>,
}

#[async_trait]
impl Tool for FakeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "回显工具调用 ID".into(),
            input_schema: json!({"type": "string"}),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        _: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        assert_eq!(ctx.workspace_root, Path::new("/workspace"));
        let call_id = args
            .as_str()
            .ok_or_else(|| ToolError::InvalidArguments("expected call ID".into()))?
            .to_owned();
        let store = self.store.clone();
        Ok(PreparedToolCall::new(
            preview(self.name),
            self.action.clone(),
            move |_| async move {
                let records = store.load_journal(&"session".into()).await.unwrap();
                let JournalEntry::ToolExecutionStarted { turn_id, item_id } =
                    &records.last().unwrap().entry
                else {
                    panic!("expected committed execution intent");
                };
                assert_eq!(turn_id.as_str(), "turn");
                assert!(records.iter().any(|record| matches!(&record.entry,
                    JournalEntry::ToolCallProposed { item_id: proposed, arguments, .. }
                        if item_id == proposed && arguments.as_str() == Some(call_id.as_str())
                )));
                if call_id == "exec-error" {
                    return Err(ToolError::ExecutionFailed("execution failed".into()));
                }
                Ok(output(&call_id))
            },
        ))
    }
}

fn preview(name: &str) -> ToolPreview {
    ToolPreview {
        summary: name.into(),
        detail: None,
        cwd: None,
        file_path: None,
    }
}

fn output(content: &str) -> ToolOutput {
    ToolOutput {
        content: content.into(),
        truncated: false,
        original_bytes: None,
    }
}

fn call(id: &str, name: &str) -> ProposedToolCall {
    ProposedToolCall {
        id: id.into(),
        name: name.into(),
        arguments: json!(id),
    }
}

fn response(events: impl IntoIterator<Item = ModelEvent>, stop_reason: StopReason) -> Script {
    Ok(events
        .into_iter()
        .chain([ModelEvent::Done { stop_reason }])
        .map(Ok)
        .collect())
}

struct Fixture {
    provider: Arc<FakeProvider>,
    store: Arc<RecordingStore>,
    session: Session,
}

#[derive(Default)]
struct RecordingStore {
    inner: InMemorySessionStore,
    batches: Mutex<Vec<Vec<JournalEntry>>>,
}

#[async_trait]
impl SessionStore for RecordingStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        self.inner.create_session(session).await
    }

    async fn get_session(&self, id: &SessionId) -> Result<Session, CoreError> {
        self.inner.get_session(id).await
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.inner.list_sessions().await
    }

    async fn append_entries(
        &self,
        id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        let records = self.inner.append_entries(id, entries.clone()).await?;
        self.batches.lock().unwrap().push(entries);
        Ok(records)
    }

    async fn load_journal(&self, id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.inner.load_journal(id).await
    }
}

impl Fixture {
    async fn new(scripts: impl IntoIterator<Item = Script>) -> Self {
        let provider = Arc::new(FakeProvider {
            scripts: Mutex::new(scripts.into_iter().collect()),
            ..FakeProvider::default()
        });
        let store = Arc::new(RecordingStore::default());
        let session = Session {
            id: "session".into(),
            workspace_path: "/workspace".into(),
            provider: "fake".into(),
            model: "fake-model".into(),
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        store.create_session(session.clone()).await.unwrap();
        Self {
            provider,
            store,
            session,
        }
    }

    fn tool(&self, name: &'static str, action: ToolAction) -> Arc<dyn Tool> {
        Arc::new(FakeTool {
            name,
            action,
            store: self.store.clone(),
        })
    }

    fn read_tool(&self, name: &'static str) -> Arc<dyn Tool> {
        self.tool(
            name,
            ToolAction::Read {
                path: "/workspace/file".into(),
            },
        )
    }

    fn modify_tool(&self, name: &'static str) -> Arc<dyn Tool> {
        self.tool(
            name,
            ToolAction::Modify {
                path: "/workspace/file".into(),
            },
        )
    }

    fn runner(&self, tools: Vec<Arc<dyn Tool>>) -> TurnRunner {
        self.runner_with_gate(tools, Arc::new(YoloApproveGate))
    }

    fn runner_with_gate(
        &self,
        tools: Vec<Arc<dyn Tool>>,
        gate: Arc<dyn ApprovalGate>,
    ) -> TurnRunner {
        TurnRunner::new(
            self.provider.clone(),
            self.store.clone(),
            Arc::new(FullHistoryContextBuilder),
            gate,
            Arc::new(StaticToolProvider::from_tools(tools)),
        )
    }

    fn assert_batches(&self, expected: &[&[JournalEntry]]) {
        let batches = self.store.batches.lock().unwrap();
        assert_eq!(
            batches.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            expected
        );
    }

    async fn run(&self, runner: TurnRunner) -> (TurnOutcome, Vec<Event>, Vec<JournalEntry>) {
        let (event_tx, mut event_rx) = mpsc::unbounded_channel();
        let outcome = runner
            .run(
                &self.session.id,
                "turn".into(),
                "hello".into(),
                &|event| event_tx.send(event).unwrap(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        drop(event_tx);
        let mut events = Vec::new();
        while let Some(event) = event_rx.recv().await {
            events.push(event);
        }
        let records = self.store.load_journal(&self.session.id).await.unwrap();
        let snapshot = project_snapshot(&self.session, &records).unwrap();
        let turn_id = TurnId::from("turn");
        let mut projector = SnapshotProjector::new(&self.session);
        for event in &events {
            projector.apply_event(Some(&turn_id), event);
            if let Event::ApprovalRequested { request } = event {
                let index = records.iter().position(|record| matches!(&record.entry,
                    JournalEntry::ApprovalRequested { approval_id, .. } if approval_id == &request.approval_id
                )).expect("expected committed approval request");
                let awaiting = project_snapshot(&self.session, &records[..=index]).unwrap();
                assert_eq!(awaiting.pending_approval.as_ref(), Some(request));
                assert_eq!(projector.snapshot(), &awaiting);
            }
        }
        assert_eq!(projector.into_snapshot(), snapshot);
        for item in &snapshot.items {
            if let Item::ToolCall { id, preview, .. } = item {
                assert_eq!(
                    records
                        .iter()
                        .filter(|record| matches!(&record.entry,
                            JournalEntry::ToolCallPrepared { item_id, .. } if item_id == id
                        ))
                        .count(),
                    usize::from(preview.is_some()),
                    "{id}"
                );
            }
        }
        assert_eq!(snapshot.active_turn, None);
        assert_eq!(snapshot.pending_approval, None);
        assert_eq!(
            snapshot.last_turn,
            Some(FinishedTurn {
                id: "turn".into(),
                outcome
            })
        );
        (
            outcome,
            events,
            records.into_iter().map(|record| record.entry).collect(),
        )
    }
}

fn phase(phase: TurnPhase) -> Event {
    Event::TurnPhaseChanged { phase }
}

fn delta(id: &str, text: &str) -> Event {
    Event::TextDelta {
        item_id: id.into(),
        delta: text.into(),
    }
}

fn committed(item: &str, text: &str, opaque_blocks: Vec<OpaqueBlock>) -> Event {
    Event::AssistantMessageCommitted {
        item_id: item.into(),
        text: text.into(),
        opaque_blocks,
    }
}

#[tokio::test]
async fn text_turn_streams_deltas_and_commits_only_the_complete_message() {
    let usage = TokenUsage {
        input_tokens: 1,
        output_tokens: 2,
    };
    let fixture = Fixture::new([response(
        [
            ModelEvent::TextDelta("".into()),
            ModelEvent::TextDelta("one".into()),
            ModelEvent::TextDelta(" two".into()),
            ModelEvent::Usage(usage.clone()),
        ],
        StopReason::EndTurn,
    )])
    .await;
    let (outcome, events, journal) = fixture.run(fixture.runner(vec![])).await;
    assert_eq!(outcome, TurnOutcome::Completed);
    fixture.assert_batches(&[&journal[..1], &journal[1..2], &journal[2..]]);
    let mut projector = SnapshotProjector::new(&fixture.session);
    let turn_id = TurnId::from("turn");
    for event in &events[..2] {
        projector.apply_event(Some(&turn_id), event);
    }
    for (event, text) in events[2..4].iter().zip(["one", "one two"]) {
        projector.apply_event(Some(&turn_id), event);
        assert_eq!(
            projector.snapshot().assistant_draft,
            Some(AssistantDraft {
                item_id: "turn:item-2".into(),
                text: text.into(),
            })
        );
        assert_eq!(projector.snapshot().items.len(), 1);
    }
    assert_eq!(
        events,
        [
            Event::TurnStarted {
                user_item_id: "turn:item-1".into(),
                text: "hello".into()
            },
            phase(TurnPhase::Streaming),
            delta("turn:item-2", "one"),
            delta("turn:item-2", " two"),
            Event::UsageUpdated {
                usage: usage.clone()
            },
            committed("turn:item-2", "one two", vec![]),
            Event::TurnFinished { outcome },
        ]
    );
    assert_eq!(
        journal,
        [
            JournalEntry::TurnStarted {
                turn_id: "turn".into(),
                user_item_id: "turn:item-1".into(),
                text: "hello".into()
            },
            JournalEntry::UsageRecorded {
                turn_id: "turn".into(),
                usage
            },
            JournalEntry::AssistantMessageCommitted {
                turn_id: "turn".into(),
                item_id: "turn:item-2".into(),
                text: "one two".into(),
                opaque_blocks: vec![],
            },
            JournalEntry::TurnFinished {
                turn_id: "turn".into(),
                outcome
            },
        ]
    );
}

#[tokio::test]
async fn tool_batch_is_proposed_up_front_and_replayed_with_paired_results() {
    let read = call("read-1", "z-read");
    let write = call("write-1", "a-write");
    let denied = call("denied", "a-write");
    let opaque = OpaqueBlock {
        provider: "fake".into(),
        schema_version: 1,
        data: json!({"continuation": 42}),
    };
    let fixture = Fixture::new([
        response(
            [
                ModelEvent::TextDelta("checking".into()),
                ModelEvent::OpaqueBlock(opaque.clone()),
                ModelEvent::ToolCallComplete(read.clone()),
                ModelEvent::ToolCallComplete(write.clone()),
            ],
            StopReason::ToolUse,
        ),
        response(
            [
                ModelEvent::OpaqueBlock(opaque.clone()),
                ModelEvent::ToolCallComplete(denied.clone()),
            ],
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::TextDelta("all done".into())],
            StopReason::EndTurn,
        ),
    ])
    .await;
    let read_tool = fixture.read_tool("z-read");
    let write_tool = fixture.modify_tool("a-write");
    let expected_specs = [write_tool.spec(), read_tool.spec()];
    let runner = fixture
        .runner_with_gate(vec![read_tool, write_tool], Arc::new(DenyGate("denied")))
        .with_system_prompt("test prompt");
    let (outcome, events, journal) = fixture.run(runner).await;
    assert_eq!(outcome, TurnOutcome::Completed);
    fixture.assert_batches(&[
        &journal[..1],
        &journal[1..4],
        &journal[4..6],
        &journal[6..7],
        &journal[7..9],
        &journal[9..11],
        &journal[11..12],
        &journal[12..14],
        &journal[14..16],
        &journal[16..18],
        &journal[18..],
    ]);
    let JournalEntry::ApprovalRequested { approval_id, .. } = &journal[8] else {
        panic!("expected approval request");
    };
    let sequence = approval_id
        .as_str()
        .strip_prefix("session:turn:approval-")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(sequence > 0);
    let approval = ApprovalRequest {
        approval_id: approval_id.clone(),
        turn_id: "turn".into(),
        item_id: "turn:item-4".into(),
        tool_call_id: write.id.clone(),
        tool_name: write.name.clone(),
        preview: preview(&write.name),
    };
    let JournalEntry::ApprovalRequested { approval_id, .. } = &journal[15] else {
        panic!("expected second approval request");
    };
    let denied_approval = ApprovalRequest {
        approval_id: approval_id.clone(),
        item_id: "turn:item-6".into(),
        tool_call_id: denied.id.clone(),
        ..approval.clone()
    };
    let denied_result = ToolCallOutcome::Denied { reason: None };
    let read_result = ToolCallOutcome::Succeeded {
        output: output("read-1"),
    };
    let write_result = ToolCallOutcome::Succeeded {
        output: output("write-1"),
    };
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::AssistantMessageCommitted { .. },
        JournalEntry::ToolCallProposed { item_id: read_item, tool_call_id: read_proposed, .. },
        JournalEntry::ToolCallProposed { item_id: write_item, tool_call_id: write_proposed, .. },
        JournalEntry::ToolCallPrepared { item_id: read_prepared, preview: read_preview, .. },
        JournalEntry::ToolExecutionStarted { item_id: read_start, .. },
        JournalEntry::ToolExecutionFinished { item_id: read_finish, outcome: first_result, .. },
        JournalEntry::ToolCallPrepared { item_id: write_prepared, preview: write_preview, .. },
        JournalEntry::ApprovalRequested { item_id: requested, approval_id: requested_id, .. },
        JournalEntry::ApprovalResolved { approval_id, item_id: resolved, decision: ApprovalDecision::AllowOnce, .. },
        JournalEntry::ToolExecutionStarted { item_id: write_start, .. },
        JournalEntry::ToolExecutionFinished { item_id: write_finish, outcome: second_result, .. },
        JournalEntry::AssistantMessageCommitted { item_id: opaque_item, text: opaque_text, opaque_blocks, .. },
        JournalEntry::ToolCallProposed { item_id: denied_item, tool_call_id: denied_id, .. },
        JournalEntry::ToolCallPrepared { item_id: denied_prepared, preview: denied_preview, .. },
        JournalEntry::ApprovalRequested { item_id: denied_requested, approval_id: denied_request_id, .. },
        JournalEntry::ApprovalResolved { item_id: denied_resolved, approval_id: denied_resolution_id, decision: ApprovalDecision::Deny { reason: None }, .. },
        JournalEntry::ToolExecutionFinished { item_id: denied_finished, outcome: third_result, .. },
        JournalEntry::AssistantMessageCommitted { item_id, text, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Completed, .. }
    ] if read_item.as_str() == "turn:item-3" && write_item.as_str() == "turn:item-4"
        && read_proposed == &read.id && read_start == read_item && read_finish == read_item
        && write_proposed == &write.id && write_start == write_item && write_finish == write_item
        && read_prepared == read_item && read_preview == &preview(&read.name)
        && write_prepared == write_item && write_preview == &approval.preview
        && requested == write_item && requested_id == &approval.approval_id
        && approval_id == &approval.approval_id && resolved == write_item
        && first_result == &read_result && second_result == &write_result
        && opaque_item.as_str() == "turn:item-5" && opaque_text.is_empty()
        && opaque_blocks == std::slice::from_ref(&opaque)
        && denied_item == &denied_approval.item_id && denied_id == &denied.id
        && denied_prepared == denied_item && denied_preview == &denied_approval.preview
        && denied_requested == denied_item && denied_request_id == &denied_approval.approval_id
        && denied_resolved == denied_item && denied_resolution_id == denied_request_id
        && denied_finished == denied_item && third_result == &denied_result
        && item_id.as_str() == "turn:item-7" && text == "all done"));
    let update = |item_id: &str, call: &ProposedToolCall, preview, status| Event::ToolCallUpdated {
        item_id: item_id.into(),
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        preview,
        status,
    };
    let read_item = "turn:item-3";
    let write_item = "turn:item-4";
    assert_eq!(
        events,
        [
            Event::TurnStarted {
                user_item_id: "turn:item-1".into(),
                text: "hello".into()
            },
            phase(TurnPhase::Streaming),
            delta("turn:item-2", "checking"),
            committed("turn:item-2", "checking", vec![opaque.clone()]),
            update(read_item, &read, None, ToolCallStatus::Pending),
            update(write_item, &write, None, ToolCallStatus::Pending),
            phase(TurnPhase::RunningTool),
            update(
                read_item,
                &read,
                Some(preview(&read.name)),
                ToolCallStatus::Running
            ),
            update(
                read_item,
                &read,
                Some(preview(&read.name)),
                ToolCallStatus::Finished {
                    outcome: read_result.clone()
                }
            ),
            phase(TurnPhase::AwaitingApproval),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::AwaitingApproval
            ),
            Event::ApprovalRequested { request: approval },
            phase(TurnPhase::RunningTool),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::Running
            ),
            update(
                write_item,
                &write,
                Some(preview(&write.name)),
                ToolCallStatus::Finished {
                    outcome: write_result.clone()
                }
            ),
            phase(TurnPhase::Preparing),
            phase(TurnPhase::Streaming),
            committed("turn:item-5", "", vec![opaque.clone()]),
            update("turn:item-6", &denied, None, ToolCallStatus::Pending),
            phase(TurnPhase::AwaitingApproval),
            update(
                "turn:item-6",
                &denied,
                Some(preview(&denied.name)),
                ToolCallStatus::AwaitingApproval
            ),
            Event::ApprovalRequested {
                request: denied_approval
            },
            update(
                "turn:item-6",
                &denied,
                Some(preview(&denied.name)),
                ToolCallStatus::Finished {
                    outcome: denied_result.clone()
                }
            ),
            phase(TurnPhase::Preparing),
            phase(TurnPhase::Streaming),
            delta("turn:item-7", "all done"),
            committed("turn:item-7", "all done", vec![]),
            Event::TurnFinished { outcome },
        ]
    );
    let requests = fixture.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for request in requests.iter() {
        assert_eq!(request.model, "fake-model");
        assert_eq!(request.system_prompt.as_deref(), Some("test prompt"));
        assert_eq!(request.tools, expected_specs);
    }
    assert_eq!(
        requests[1].messages,
        [
            ChatMessage::User {
                text: "hello".into()
            },
            ChatMessage::Assistant {
                text: "checking".into(),
                tool_calls: vec![read.clone(), write.clone()],
                opaque_blocks: vec![opaque.clone()]
            },
            ChatMessage::ToolResult {
                tool_call_id: read.id,
                tool_name: read.name,
                outcome: read_result
            },
            ChatMessage::ToolResult {
                tool_call_id: write.id,
                tool_name: write.name,
                outcome: write_result
            },
        ]
    );
    assert_eq!(requests[2].messages[..4], requests[1].messages);
    assert_eq!(
        requests[2].messages[4..],
        [
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![denied.clone()],
                opaque_blocks: vec![opaque],
            },
            ChatMessage::ToolResult {
                tool_call_id: denied.id,
                tool_name: denied.name,
                outcome: denied_result,
            },
        ]
    );
}

#[tokio::test]
async fn model_receives_tool_errors_and_can_complete_the_turn() {
    let mut invalid = call("bad-args", "echo");
    invalid.arguments = json!(42);
    let calls = [
        call("missing", "missing-tool"),
        invalid,
        call("exec-error", "echo"),
    ];
    let fixture = Fixture::new([
        response(
            calls.iter().cloned().map(ModelEvent::ToolCallComplete),
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::TextDelta("recovered".into())],
            StopReason::EndTurn,
        ),
    ])
    .await;
    let (outcome, events, journal) = fixture
        .run(fixture.runner(vec![fixture.read_tool("echo")]))
        .await;
    assert_eq!(outcome, TurnOutcome::Completed);
    let requests = fixture.provider.requests.lock().unwrap();
    let [
        ChatMessage::User { .. },
        ChatMessage::Assistant { tool_calls, .. },
        results @ ..,
    ] = requests[1].messages.as_slice()
    else {
        panic!("expected assistant calls and their results");
    };
    assert_eq!(tool_calls, &calls);
    assert_eq!(results.len(), calls.len());
    let proposed: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolCallProposed {
                item_id,
                tool_call_id,
                ..
            } => Some((item_id, tool_call_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        proposed.iter().map(|&(_, id)| id).collect::<Vec<_>>(),
        calls.iter().map(|call| &call.id).collect::<Vec<_>>()
    );
    let finished: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolExecutionFinished {
                item_id, outcome, ..
            } => Some((item_id, outcome)),
            _ => None,
        })
        .collect();
    let started: Vec<_> = journal
        .iter()
        .filter_map(|entry| match entry {
            JournalEntry::ToolExecutionStarted { item_id, .. } => Some(item_id),
            _ => None,
        })
        .collect();
    assert_eq!(started, [proposed[2].0]);
    assert_eq!(finished.len(), calls.len());
    for (index, ((call, code), message)) in calls
        .iter()
        .zip(["unknown_tool", "invalid_arguments", "execution_failed"])
        .zip([
            "unknown tool: missing-tool",
            "expected call ID",
            "execution failed",
        ])
        .enumerate()
    {
        let outcome = ToolCallOutcome::Failed {
            code: code.into(),
            message: message.into(),
        };
        assert_eq!(finished[index], (proposed[index].0, &outcome));
        assert_eq!(
            results[index],
            ChatMessage::ToolResult {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                outcome: outcome.clone(),
            }
        );
        assert!(events.iter().any(|event| matches!(event,
            Event::ToolCallUpdated { tool_call_id, preview, status: ToolCallStatus::Finished { outcome: actual }, .. }
                if tool_call_id == &call.id && actual == &outcome && preview.is_some() == (index == 2)
        )));
    }
}

async fn assert_model_failure(script: Script, error: ErrorInfo, partial: bool) {
    let fixture = Fixture::new([script]).await;
    let (outcome, events, journal) = fixture
        .run(fixture.runner(vec![fixture.read_tool("echo")]))
        .await;
    assert_eq!(outcome, TurnOutcome::Failed);
    let item_id = Some(
        if partial {
            "turn:item-3"
        } else {
            "turn:item-2"
        }
        .into(),
    );
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ErrorRecorded { turn_id, item_id: actual_item, error: actual_error },
        JournalEntry::TurnFinished { turn_id: finished_id, outcome: TurnOutcome::Failed },
    ] if turn_id.as_str() == "turn" && turn_id == finished_id && actual_item == &item_id && actual_error == &error));
    fixture.assert_batches(&[&journal[..1], &journal[1..]]);
    let mut expected = vec![Event::TurnStarted {
        user_item_id: "turn:item-1".into(),
        text: "hello".into(),
    }];
    if partial {
        expected.extend([phase(TurnPhase::Streaming), delta("turn:item-2", "partial")]);
    }
    expected.extend([
        Event::ErrorRaised { item_id, error },
        Event::TurnFinished { outcome },
    ]);
    assert_eq!(events, expected);
}

fn partial_response() -> Vec<Result<ModelEvent, ProviderError>> {
    vec![
        Ok(ModelEvent::TextDelta("partial".into())),
        Ok(ModelEvent::ToolCallComplete(call("discarded", "echo"))),
    ]
}

#[tokio::test]
async fn stream_creation_auth_failure_finishes_the_turn() {
    assert_model_failure(
        Err(ProviderError::Auth("bad token".into())),
        ProviderError::Auth("bad token".into()).to_error_info(),
        false,
    )
    .await;
}

#[tokio::test]
async fn stream_error_discards_partial_assistant_content() {
    let mut events = partial_response();
    events.push(Err(ProviderError::StreamBroken("connection lost".into())));
    assert_model_failure(
        Ok(events),
        ProviderError::StreamBroken("connection lost".into()).to_error_info(),
        true,
    )
    .await;
}

#[tokio::test]
async fn premature_eof_discards_partial_assistant_content() {
    assert_model_failure(
        Ok(partial_response()),
        ProviderError::StreamBroken("model stream closed before done".into()).to_error_info(),
        true,
    )
    .await;
}

#[tokio::test]
async fn invalid_stop_reasons_discard_the_entire_model_step() {
    for (reason, has_call, error) in [
        (
            StopReason::MaxTokens,
            true,
            ErrorInfo {
                code: "max_tokens".into(),
                message: "model output truncated due to max_tokens".into(),
                recoverable: true,
                params: Default::default(),
            },
        ),
        (
            StopReason::Other("unknown".into()),
            true,
            ProviderError::Protocol("model stopped with unexpected reason: unknown".into())
                .to_error_info(),
        ),
        (
            StopReason::ToolUse,
            false,
            ProviderError::Protocol("model stopped with tool_use without tool calls".into())
                .to_error_info(),
        ),
        (
            StopReason::EndTurn,
            true,
            ProviderError::Protocol(
                "model stopped with end_turn while returning tool calls".into(),
            )
            .to_error_info(),
        ),
    ] {
        let script = response(
            [ModelEvent::TextDelta("partial".into())]
                .into_iter()
                .chain(has_call.then(|| ModelEvent::ToolCallComplete(call("discarded", "echo")))),
            reason,
        );
        assert_model_failure(script, error, true).await;
    }
}

#[tokio::test]
async fn invalid_tool_call_ids_discard_the_entire_batch() {
    for (id, message) in [
        ("first", "model returned a duplicate tool call ID: first"),
        (" \t\n", "model returned a blank tool call ID"),
        ("", "model returned a blank tool call ID"),
    ] {
        assert_model_failure(
            response(
                [
                    ModelEvent::TextDelta("partial".into()),
                    ModelEvent::ToolCallComplete(call("first", "echo")),
                    ModelEvent::ToolCallComplete(call(id, "echo")),
                ],
                StopReason::ToolUse,
            ),
            ProviderError::Protocol(message.into()).to_error_info(),
            true,
        )
        .await;
    }
}

struct DenyGate(&'static str);

impl ApprovalGate for DenyGate {
    fn request(&self, request: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        let decision = if request.tool_call_id.as_str() == self.0 {
            ApprovalDecision::Deny { reason: None }
        } else {
            ApprovalDecision::AllowOnce
        };
        Ok(PendingApproval::immediate(decision))
    }
}

#[tokio::test]
async fn approval_denial_commits_the_decision_and_result_together() {
    let fixture = Fixture::new([
        response(
            [ModelEvent::ToolCallComplete(call("gated", "echo"))],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let runner = fixture.runner_with_gate(
        vec![fixture.modify_tool("echo")],
        Arc::new(DenyGate("gated")),
    );
    let (outcome, events, journal) = fixture.run(runner).await;
    assert_eq!(outcome, TurnOutcome::Completed);
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ToolCallProposed { item_id, .. },
        JournalEntry::ToolCallPrepared { item_id: prepared, preview: prepared_preview, .. },
        JournalEntry::ApprovalRequested { item_id: requested, approval_id: requested_id, .. },
        JournalEntry::ApprovalResolved { item_id: resolved, approval_id, decision: ApprovalDecision::Deny { reason: None }, .. },
        JournalEntry::ToolExecutionFinished { item_id: finished, outcome: ToolCallOutcome::Denied { reason: None }, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Completed, .. },
    ] if prepared == item_id && prepared_preview == &preview("echo") && requested == item_id && resolved == item_id && finished == item_id && approval_id == requested_id));
    fixture.assert_batches(&[
        &journal[..1],
        &journal[1..2],
        &journal[2..4],
        &journal[4..6],
        &journal[6..],
    ]);
    assert!(events.iter().any(|event| matches!(
        event,
        Event::ToolCallUpdated {
            status: ToolCallStatus::Finished {
                outcome: ToolCallOutcome::Denied { reason: None }
            },
            ..
        }
    )));
    assert!(
        matches!(fixture.provider.requests.lock().unwrap()[1].messages.last(),
        Some(ChatMessage::ToolResult { tool_call_id, outcome: ToolCallOutcome::Denied { reason: None }, .. })
            if tool_call_id.as_str() == "gated")
    );
}

struct UnexpectedApprovalGate;

impl ApprovalGate for UnexpectedApprovalGate {
    fn request(&self, _: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        panic!("unexpected approval request");
    }
}

async fn assert_policy_denial(gate: Arc<dyn ApprovalGate>) {
    let proposed = call("gated", "write");
    let fixture = Fixture::new([
        response(
            [ModelEvent::ToolCallComplete(proposed.clone())],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let reason = "protected file";
    let runner = fixture
        .runner_with_gate(vec![fixture.modify_tool("write")], gate)
        .with_permission_evaluator(PermissionEvaluator::deny_all(reason));
    let (outcome, events, journal) = fixture.run(runner).await;
    assert_eq!(outcome, TurnOutcome::Completed);

    let expected = ToolCallOutcome::Denied {
        reason: Some(reason.into()),
    };
    let expected_preview = preview("write");
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ToolCallProposed { item_id, .. },
        JournalEntry::ToolCallPrepared { item_id: prepared, preview, .. },
        JournalEntry::ToolExecutionFinished { item_id: finished, outcome, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Completed, .. },
    ] if item_id == prepared && item_id == finished && preview == &expected_preview && outcome == &expected));
    fixture.assert_batches(&[&journal[..1], &journal[1..2], &journal[2..4], &journal[4..]]);
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::ApprovalRequested { .. }))
    );
    assert!(events.contains(&Event::ToolCallUpdated {
        item_id: "turn:item-2".into(),
        tool_call_id: proposed.id.clone(),
        tool_name: proposed.name.clone(),
        preview: Some(expected_preview),
        status: ToolCallStatus::Finished {
            outcome: expected.clone(),
        },
    }));
    let requests = fixture.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].messages.last(),
        Some(&ChatMessage::ToolResult {
            tool_call_id: proposed.id,
            tool_name: proposed.name,
            outcome: expected,
        })
    );
}

#[tokio::test]
async fn policy_denial_commits_preview_and_result_without_requesting_approval() {
    assert_policy_denial(Arc::new(UnexpectedApprovalGate)).await;
}

#[tokio::test]
async fn yolo_gate_does_not_override_policy_denial() {
    assert_policy_denial(Arc::new(YoloApproveGate)).await;
}

#[tokio::test]
async fn reused_provider_call_id_keeps_each_steps_card_and_context_result() {
    let read = call("shared", "read");
    let mut write = call("shared", "write");
    write.arguments = json!("exec-error");
    let fixture = Fixture::new([
        response(
            [ModelEvent::ToolCallComplete(read.clone())],
            StopReason::ToolUse,
        ),
        response(
            [ModelEvent::ToolCallComplete(write.clone())],
            StopReason::ToolUse,
        ),
        response([], StopReason::EndTurn),
    ])
    .await;
    let (outcome, _, _) = fixture
        .run(fixture.runner(vec![
            fixture.modify_tool("read"),
            fixture.modify_tool("write"),
        ]))
        .await;
    assert_eq!(outcome, TurnOutcome::Completed);
    let read_outcome = ToolCallOutcome::Succeeded {
        output: output("shared"),
    };
    let write_outcome = ToolCallOutcome::Failed {
        code: "execution_failed".into(),
        message: "execution failed".into(),
    };
    let records = fixture
        .store
        .load_journal(&fixture.session.id)
        .await
        .unwrap();
    let snapshot = project_snapshot(&fixture.session, &records).unwrap();
    assert_eq!(snapshot.items.len(), 3);
    let requests = fixture.provider.requests.lock().unwrap();
    let messages = &requests[2].messages;
    assert_eq!(messages.len(), 5);
    for (index, (call, outcome)) in [(read, read_outcome), (write, write_outcome)]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            snapshot.items[index + 1],
            Item::ToolCall {
                id: format!("turn:item-{}", index + 2).into(),
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                preview: Some(preview(&call.name)),
                status: ToolCallStatus::Finished {
                    outcome: outcome.clone()
                },
            }
        );
        assert_eq!(
            messages[index * 2 + 2],
            ChatMessage::ToolResult {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                outcome,
            }
        );
        assert_eq!(
            messages[index * 2 + 1],
            ChatMessage::Assistant {
                text: String::new(),
                tool_calls: vec![call],
                opaque_blocks: vec![],
            }
        );
    }
}

#[tokio::test]
async fn step_limit_finishes_after_the_last_tool_result() {
    let fixture = Fixture::new(["first", "second"].map(|id| {
        response(
            [ModelEvent::ToolCallComplete(call(id, "echo"))],
            StopReason::ToolUse,
        )
    }))
    .await;
    let (outcome, events, journal) = fixture
        .run(
            fixture
                .runner_with_gate(
                    vec![fixture.read_tool("echo")],
                    Arc::new(UnexpectedApprovalGate),
                )
                .with_max_steps(2),
        )
        .await;
    assert_eq!(outcome, TurnOutcome::Failed);
    assert_eq!(fixture.provider.requests.lock().unwrap().len(), 2);
    let error = ErrorInfo {
        code: "max_steps_exceeded".into(),
        message: "turn exceeded max steps (2)".into(),
        recoverable: false,
        params: Default::default(),
    };
    assert!(matches!(journal.as_slice(), [
        JournalEntry::TurnStarted { .. },
        JournalEntry::ToolCallProposed { item_id: first_proposed, tool_call_id: first_id, .. },
        JournalEntry::ToolCallPrepared { item_id: first_prepared, .. },
        JournalEntry::ToolExecutionStarted { item_id: first_started, .. },
        JournalEntry::ToolExecutionFinished { item_id: first_finished, outcome: ToolCallOutcome::Succeeded { .. }, .. },
        JournalEntry::ToolCallProposed { item_id: second_proposed, tool_call_id: second_id, .. },
        JournalEntry::ToolCallPrepared { item_id: second_prepared, .. },
        JournalEntry::ToolExecutionStarted { item_id: second_started, .. },
        JournalEntry::ToolExecutionFinished { item_id: second_finished, outcome: ToolCallOutcome::Succeeded { .. }, .. },
        JournalEntry::ErrorRecorded { item_id: Some(item_id), error: actual_error, .. },
        JournalEntry::TurnFinished { outcome: TurnOutcome::Failed, .. },
    ] if first_id.as_str() == "first" && first_prepared == first_proposed && first_started == first_proposed && first_finished == first_proposed
        && second_id.as_str() == "second" && second_prepared == second_proposed && second_started == second_proposed && second_finished == second_proposed
        && item_id.as_str() == "turn:item-4" && actual_error == &error));
    assert_eq!(
        events[events.len() - 3..],
        [
            phase(TurnPhase::Preparing),
            Event::ErrorRaised {
                item_id: Some("turn:item-4".into()),
                error
            },
            Event::TurnFinished { outcome },
        ]
    );
}

#[tokio::test]
async fn unknown_session_returns_core_error_without_events() {
    let fixture = Fixture::new([]).await;
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let missing = "missing".into();
    let result = fixture
        .runner(vec![])
        .run(
            &missing,
            "turn".into(),
            "hello".into(),
            &|event| event_tx.send(event).unwrap(),
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(result, Err(CoreError::SessionNotFound(id)) if id == missing));
    assert_eq!(event_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert!(fixture.provider.requests.lock().unwrap().is_empty());
    assert!(
        fixture
            .store
            .load_journal(&fixture.session.id)
            .await
            .unwrap()
            .is_empty()
    );
}
