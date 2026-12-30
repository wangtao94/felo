use std::{
    collections::VecDeque,
    fs,
    path::{MAIN_SEPARATOR, Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{
    ChatMessage, Harness, HarnessBuilder, InMemorySessionStore, JournalEntry, ModelEvent,
    ModelProvider, ModelRequest, ModelStream, PreparedToolCall, ProposedToolCall, ProviderError,
    SessionStore, SqliteDb, SqliteSessionStore, StaticToolProvider, StopReason, Tool, ToolAction,
    ToolContext, ToolError, ToolSpec, YoloApprovalGate,
};
use felo_protocol::{
    Command, Event, Item, LoadedInstruction, SessionId, SessionSnapshot, ToolCallOutcome,
    ToolCallStatus, ToolOutput, ToolPreview, TurnOutcome,
};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::{runtime::Handle, sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

const BUDGET: usize = 32 * 1024;

#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Vec<ProposedToolCall>>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl ModelProvider for Script {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "test"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        _cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        let calls = self.steps.lock().unwrap().pop_front().unwrap_or_default();
        let stop_reason = if calls.is_empty() {
            StopReason::EndTurn
        } else {
            StopReason::ToolUse
        };
        let (tx, rx) = mpsc::channel(calls.len() + 1);
        for call in calls {
            tx.try_send(Ok(ModelEvent::ToolCallComplete(call))).unwrap();
        }
        tx.try_send(Ok(ModelEvent::Done { stop_reason })).unwrap();
        Ok(rx)
    }
}

struct ActionTool;

#[async_trait]
impl Tool for ActionTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "touch_path".into(),
            description: "Return output for a declared action".into(),
            input_schema: json!({}),
        }
    }

    async fn prepare(
        &self,
        _ctx: &ToolContext,
        args: Value,
        _cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let path = PathBuf::from(args["path"].as_str().unwrap());
        let action = match args["action"].as_str().unwrap() {
            "read" => ToolAction::Read { path },
            "modify" => ToolAction::Modify { path },
            "shell" => ToolAction::Shell {
                cwd: path,
                command: "test".into(),
            },
            action => panic!("Unexpected action: {action}"),
        };
        Ok(PreparedToolCall::new(
            ToolPreview {
                summary: "Touch path".into(),
                detail: None,
                cwd: None,
                file_path: None,
            },
            action,
            |_| async { Ok(raw_output()) },
        ))
    }
}

fn builder(script: Arc<Script>, store: Arc<dyn SessionStore>) -> HarnessBuilder {
    let mut tools = StaticToolProvider::new();
    tools.register(Arc::new(ActionTool));
    Harness::builder(script, store)
        .tools(Arc::new(tools))
        .approval_gate(Arc::new(YoloApprovalGate))
}

fn call(id: &str, action: &str, path: &Path) -> ProposedToolCall {
    ProposedToolCall {
        id: id.into(),
        name: "touch_path".into(),
        arguments: json!({"action": action, "path": path}),
    }
}

fn write(root: &Path, name: &str, content: impl AsRef<[u8]>) {
    fs::write(root.join(name), content).unwrap();
}

fn raw_output() -> ToolOutput {
    ToolOutput {
        content: "tool output".into(),
        truncated: false,
        original_bytes: None,
    }
}

fn summary(source: &str, bytes: usize, truncated: bool) -> LoadedInstruction {
    LoadedInstruction {
        source: source.into(),
        bytes: bytes as u64,
        truncated,
    }
}

fn display(path: &Path) -> String {
    path.to_str().unwrap().replace(MAIN_SEPARATOR, "/")
}

async fn create(harness: &Harness, root: &Path) -> SessionId {
    harness
        .create_session(root.to_str().unwrap(), "test", "test")
        .await
        .unwrap()
        .id
}

async fn run_turn(harness: &Harness, session: &SessionId) -> Vec<Vec<LoadedInstruction>> {
    let (_, mut events) = harness.subscribe(session).await.unwrap();
    harness
        .send(Command::Submit {
            command_id: "submit".into(),
            session_id: session.clone(),
            mode: Default::default(),
            text: "Run one turn".into(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        let mut loaded = Vec::new();
        while let Ok(envelope) = events.recv().await {
            match envelope.payload {
                Event::InstructionsLoaded { instructions } => {
                    assert!(envelope.turn_id.is_some());
                    loaded.push(instructions);
                }
                Event::TurnFinished { outcome } => {
                    assert_eq!(outcome, TurnOutcome::Completed);
                    return loaded;
                }
                _ => {}
            }
        }
        panic!("Event stream closed before turn completion");
    })
    .await
    .expect("Turn timed out")
}

async fn snapshot(harness: &Harness, session: &SessionId) -> SessionSnapshot {
    harness.subscribe(session).await.unwrap().0
}

fn outputs(request: &ModelRequest) -> Vec<&ToolOutput> {
    request
        .messages
        .iter()
        .filter_map(|message| match message {
            ChatMessage::ToolResult {
                outcome: ToolCallOutcome::Succeeded { output },
                ..
            } => Some(output),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn base_prefers_the_first_regular_file_and_deduplicates_the_global_path() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    write(root, "CLAUDE.md", "fallback");

    for (agents, expected) in [
        (None, Some(summary("CLAUDE.md", 8, false))),
        (Some("preferred"), Some(summary("AGENTS.md", 9, false))),
        (Some(""), None),
        (Some(" \t\n"), None),
        (Some("directory"), Some(summary("CLAUDE.md", 8, false))),
    ] {
        match agents {
            None => {}
            Some("directory") => {
                fs::remove_file(root.join("AGENTS.md")).unwrap();
                fs::create_dir(root.join("AGENTS.md")).unwrap();
            }
            Some(content) => write(root, "AGENTS.md", content),
        }
        let harness = builder(
            Arc::new(Script::default()),
            Arc::new(InMemorySessionStore::new()),
        )
        .spawn(&Handle::current());
        let session = create(&harness, root).await;
        assert_eq!(
            snapshot(&harness, &session).await.loaded_instructions,
            expected.into_iter().collect::<Vec<_>>()
        );
        harness.shutdown().await.unwrap();
    }

    fs::remove_dir(root.join("AGENTS.md")).unwrap();
    write(root, "AGENTS.md", "the published instructions");
    let global = root.join(".").join("AGENTS.md");
    let harness = builder(
        Arc::new(Script::default()),
        Arc::new(InMemorySessionStore::new()),
    )
    .global_instruction_file(&global)
    .spawn(&Handle::current());
    let session = create(&harness, root).await;
    assert_eq!(
        snapshot(&harness, &session).await.loaded_instructions,
        [summary(
            &display(&global),
            "the published instructions".len(),
            false
        )]
    );
    harness.shutdown().await.unwrap();
}

#[tokio::test]
async fn base_merges_from_the_git_root_including_worktrees() {
    let dir = tempdir().unwrap();
    let repo = dir.path().join("repo");
    let project = repo.join("project");
    let root = project.join("workspace");
    fs::create_dir_all(&root).unwrap();
    let global = dir.path().join("global&rules.md");
    write(dir.path(), "global&rules.md", "global");
    write(dir.path(), "AGENTS.md", "outside");
    write(&repo, "AGENTS.md", "repository");
    write(&project, "CLAUDE.md", "project");
    write(&root, "AGENTS.md", "workspace");

    // Some runners place the temporary directory inside an ambient Git repository.
    let ambient_git = dir
        .path()
        .canonicalize()
        .unwrap()
        .ancestors()
        .any(|directory| {
            fs::metadata(directory.join(".git")).is_ok_and(|meta| meta.is_dir() || meta.is_file())
        });
    for git_marker in [None, Some("directory"), Some("file")] {
        match git_marker {
            Some("directory") => fs::create_dir(repo.join(".git")).unwrap(),
            Some("file") => {
                fs::remove_dir(repo.join(".git")).unwrap();
                write(&repo, ".git", "gitdir: /worktrees/workspace");
            }
            _ => {}
        }
        let script = Arc::new(Script::default());
        let harness = builder(script.clone(), Arc::new(InMemorySessionStore::new()))
            .global_instruction_file(&global)
            .system_prompt("System prompt")
            .spawn(&Handle::current());
        let session = create(&harness, &root).await;
        let mut expected = vec![summary(&display(&global), 6, false)];
        if git_marker.is_none() && ambient_git {
            expected.push(summary("../../../AGENTS.md", 7, false));
        }
        if git_marker.is_some() || ambient_git {
            expected.extend([
                summary("../../AGENTS.md", 10, false),
                summary("../CLAUDE.md", 7, false),
            ]);
        }
        expected.push(summary("AGENTS.md", 9, false));
        assert_eq!(
            snapshot(&harness, &session).await.loaded_instructions,
            expected
        );
        assert!(run_turn(&harness, &session).await.is_empty());
        let prompt = script.requests.lock().unwrap()[0]
            .system_prompt
            .clone()
            .unwrap();
        assert!(prompt.starts_with("System prompt\n\n<project-instructions"));
        assert!(prompt.contains("global&amp;rules.md"));
        let bodies: Vec<_> = prompt
            .split("</project-instructions>")
            .filter_map(|part| {
                part.split_once(">\n")
                    .map(|(_, content)| content.trim_end())
            })
            .filter(|body| !body.is_empty())
            .collect();
        if git_marker.is_none() && ambient_git {
            assert_eq!(
                bodies,
                ["global", "outside", "repository", "project", "workspace"]
            );
        } else if git_marker.is_some() {
            assert_eq!(bodies, ["global", "repository", "project", "workspace"]);
        } else {
            assert_eq!(bodies, ["global", "workspace"]);
        }
        harness.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn base_prompt_is_cached_until_a_new_mount() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    write(root, "AGENTS.md", "original");
    let script = Arc::new(Script::default());
    let store = Arc::new(InMemorySessionStore::new());
    let harness = builder(script.clone(), store.clone())
        .system_prompt("")
        .spawn(&Handle::current());
    let session = create(&harness, root).await;
    run_turn(&harness, &session).await;
    write(root, "AGENTS.md", "updated");
    run_turn(&harness, &session).await;
    harness.shutdown().await.unwrap();

    let harness = builder(script.clone(), store).spawn(&Handle::current());
    run_turn(&harness, &session).await;
    harness.shutdown().await.unwrap();
    let requests = script.requests.lock().unwrap();
    assert_eq!(requests[0].system_prompt, requests[1].system_prompt);
    let first = requests[0].system_prompt.as_deref().unwrap();
    assert!(first.starts_with("<project-instructions"));
    assert!(first.contains("original"));
    let reloaded = requests[2].system_prompt.as_deref().unwrap();
    assert!(reloaded.contains("updated"));
    assert!(!reloaded.contains("original"));
}

#[tokio::test]
async fn scoped_instructions_augment_one_model_result_and_survive_sqlite_restart() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("workspace");
    let repo = root.join("repo");
    let deep = repo.join("deep");
    let writable = root.join("writable");
    fs::create_dir_all(deep.join(".git")).unwrap();
    fs::create_dir(&writable).unwrap();
    let outside = dir.path().join("outside");
    fs::create_dir(&outside).unwrap();
    write(&root, "AGENTS.md", "base");
    write(&repo, "AGENTS.md", "repo");
    write(&repo, "CLAUDE.md", "shadowed");
    write(&deep, "CLAUDE.md", "nested");
    write(&outside, "AGENTS.md", "outside");
    write(&deep, "data", "file");
    write(&writable, "AGENTS.md", "write rules");
    write(&writable, "data", "file");

    let database = dir.path().join("sessions.sqlite");
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&database).unwrap()));
    let script = Arc::new(Script::default());
    script.steps.lock().unwrap().extend([
        vec![
            call("read", "read", &deep.join("data")),
            call("modify", "modify", &writable.join("data")),
            call("shell", "shell", &deep),
            call("root", "shell", &root),
            call("outside", "shell", &outside),
        ],
        vec![],
        vec![call("again", "shell", &deep)],
    ]);
    let harness = builder(script.clone(), store.clone()).spawn(&Handle::current());
    let session = create(&harness, &root).await;
    let scoped = vec![
        summary("repo/AGENTS.md", 4, false),
        summary("repo/deep/CLAUDE.md", 6, false),
    ];
    let write_scope = vec![summary("writable/AGENTS.md", 11, false)];
    assert_eq!(
        run_turn(&harness, &session).await,
        [scoped.clone(), write_scope.clone()]
    );
    assert!(run_turn(&harness, &session).await.is_empty());

    let live = snapshot(&harness, &session).await;
    assert_eq!(
        live.loaded_instructions,
        [vec![summary("AGENTS.md", 4, false)], scoped, write_scope].concat()
    );
    for item in &live.items {
        if let Item::ToolCall {
            status:
                ToolCallStatus::Finished {
                    outcome: ToolCallOutcome::Succeeded { output },
                },
            ..
        } = item
        {
            assert_eq!(*output, raw_output());
        }
    }
    let journal = store.load_journal(&session).await.unwrap();
    let related: Vec<_> = journal
        .windows(3)
        .filter(|records| {
            matches!(
                (&records[0].entry, &records[1].entry, &records[2].entry),
                (JournalEntry::ToolExecutionFinished { item_id, .. },
                 JournalEntry::ScopedInstructionsLoaded { item_id: first, .. },
                 JournalEntry::ScopedInstructionsLoaded { item_id: second, .. })
                    if item_id == first && item_id == second
            )
        })
        .collect();
    assert_eq!(related.len(), 1);

    harness.shutdown().await.unwrap();
    drop(harness);
    drop(store);
    write(&deep, "CLAUDE.md", "new instructions after restart");
    script
        .steps
        .lock()
        .unwrap()
        .push_back(vec![call("restart", "modify", &deep.join("data"))]);
    let store = Arc::new(SqliteSessionStore::new(SqliteDb::open(&database).unwrap()));
    let harness = builder(script.clone(), store).spawn(&Handle::current());
    let replay = snapshot(&harness, &session).await;
    assert_eq!(replay.loaded_instructions, live.loaded_instructions);
    assert_eq!(replay.items, live.items);
    assert!(run_turn(&harness, &session).await.is_empty());
    harness.shutdown().await.unwrap();

    let requests = script.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert!(
        requests
            .iter()
            .all(|request| request.system_prompt == requests[0].system_prompt)
    );
    assert!(
        !requests[0]
            .system_prompt
            .as_deref()
            .unwrap()
            .contains("<system-reminder>")
    );
    for (request, total) in [(&requests[1], 5), (&requests[3], 6), (&requests[5], 7)] {
        let results = outputs(request);
        assert_eq!(results.len(), total);
        let scoped = &results[0].content;
        assert!(scoped.starts_with("tool output\n\n<system-reminder>\n"));
        assert!(scoped.ends_with("</system-reminder>"));
        let broad = scoped.find("source=\"repo/AGENTS.md\">\nrepo\n").unwrap();
        let narrow = scoped
            .find("source=\"repo/deep/CLAUDE.md\">\nnested\n")
            .unwrap();
        assert!(broad < narrow);
        assert_eq!(scoped.matches("<project-instructions ").count(), 2);
        assert!(results[1].content.contains("<system-reminder>"));
        assert!(
            results[1]
                .content
                .contains("source=\"writable/AGENTS.md\">\nwrite rules\n")
        );
        assert!(results[2..].iter().all(|output| **output == raw_output()));
    }
}

#[tokio::test]
async fn budgets_truncate_at_a_utf8_boundary_and_skip_unusable_files() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("workspace");
    let outer = root.join("outer");
    let inner = outer.join("inner");
    let leaf = inner.join("leaf");
    fs::create_dir_all(&leaf).unwrap();
    let prefix = "a".repeat(BUDGET - 1);
    let oversized = format!("{prefix}界trailing");
    write(dir.path(), "global.md", &oversized);
    write(&root, "AGENTS.md", "xy");
    write(&outer, "AGENTS.md", &oversized);
    write(&inner, "AGENTS.md", "xy");
    write(&leaf, "AGENTS.md", "budget already exhausted");

    let script = Arc::new(Script::default());
    script
        .steps
        .lock()
        .unwrap()
        .push_back(vec![call("leaf", "shell", &leaf)]);
    let global = dir.path().join("global.md");
    let harness = builder(script.clone(), Arc::new(InMemorySessionStore::new()))
        .global_instruction_file(&global)
        .spawn(&Handle::current());
    let session = create(&harness, &root).await;
    let scoped = vec![
        summary("outer/AGENTS.md", BUDGET - 1, true),
        summary("outer/inner/AGENTS.md", 1, true),
    ];
    assert_eq!(
        run_turn(&harness, &session).await,
        std::slice::from_ref(&scoped)
    );
    assert_eq!(
        snapshot(&harness, &session).await.loaded_instructions,
        [
            vec![
                summary(&display(&global), BUDGET - 1, true),
                summary("AGENTS.md", 1, true)
            ],
            scoped
        ]
        .concat(),
    );
    {
        let requests = script.requests.lock().unwrap();
        let base = requests[0].system_prompt.as_deref().unwrap();
        let scoped = &outputs(&requests[1])[0].content;
        for text in [base, scoped] {
            assert!(text.contains(&format!("truncated=\"true\">\n{prefix}\n")));
            assert_eq!(text.matches("truncated=\"true\"").count(), 2);
            assert!(!text.contains('界'));
        }
        assert!(!scoped.contains("leaf/AGENTS.md"));
    }
    harness.shutdown().await.unwrap();

    write(&root, "AGENTS.md", [0xff]);
    write(&outer, "AGENTS.md", [0xff]);
    write(&inner, "AGENTS.md", "\n \t");
    write(&inner, "CLAUDE.md", "shadowed by the empty file");
    let script = Arc::new(Script::default());
    script
        .steps
        .lock()
        .unwrap()
        .push_back(vec![call("leaf", "read", &leaf)]);
    let harness = builder(script.clone(), Arc::new(InMemorySessionStore::new()))
        .global_instruction_file(root.join("missing.md"))
        .spawn(&Handle::current());
    let session = create(&harness, &root).await;
    assert_eq!(
        run_turn(&harness, &session).await,
        [vec![summary("outer/inner/leaf/AGENTS.md", 24, false)]]
    );
    let missing = create(&harness, &root.join("missing")).await;
    assert!(run_turn(&harness, &missing).await.is_empty());
    assert!(
        snapshot(&harness, &missing)
            .await
            .loaded_instructions
            .is_empty()
    );
    harness.shutdown().await.unwrap();
    assert!(
        script
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request.system_prompt.is_none())
    );
}
