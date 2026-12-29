//! Exercises the harness and tools through the CLI.
use std::{
    collections::VecDeque,
    fs,
    io::{self, Write},
    path::Path,
    process::ExitCode,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use felo::core::{
    ChatMessage, Harness, InMemorySessionStore, InteractiveApprovalGate, ModelEvent, ModelProvider,
    ModelRequest, ModelStream, PreparedToolCall, ProposedToolCall, ProviderError,
    StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError, ToolSpec,
};
use felo::protocol::{TokenUsage, ToolCallOutcome, ToolOutput, ToolPreview, TurnPhase};
use felo_cli::{CliApp, build_harness};
use serde_json::{Value, json};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const SRC: &str = "src/lib.rs";
const WRONG: &str = "pub fn answer() -> u32 { 41 }";
const FIXED: &str = "pub fn answer() -> u32 { 42 }";
const APPROVE: &str = "│ Approve? [y/n]: ";
const REASON: &str = "│ Reason (optional): ";
const REWRITE: &str = "\r\x1b[2K";

fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    fs::create_dir(dir.path().join("src")).unwrap();
    fs::write(dir.path().join(SRC), format!(
        "{WRONG}\n\n#[cfg(test)]\nmod tests {{\n    #[test]\n    fn answer_is_correct() {{ assert_eq!(super::answer(), 42); }}\n}}\n"
    )).unwrap();
    dir
}

type Step = Box<dyn FnOnce(ModelRequest, CancellationToken) -> ModelStream + Send>;

struct Script(Mutex<VecDeque<Step>>);

#[async_trait]
impl ModelProvider for Script {
    fn supports_provider(&self, provider: &str) -> bool {
        provider == "script"
    }

    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let step = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model step");
        Ok(step(request, cancel))
    }
}

fn step(run: impl FnOnce(ModelRequest) -> Vec<ModelEvent> + Send + 'static) -> Step {
    Box::new(move |request, _| {
        let events = run(request);
        let (tx, rx) = mpsc::channel(events.len());
        for event in events {
            tx.try_send(Ok(event)).unwrap();
        }
        rx
    })
}

fn tool(id: &str, name: &str, arguments: Value) -> Vec<ModelEvent> {
    vec![
        ModelEvent::ToolCallComplete(ProposedToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
        }),
        ModelEvent::Usage(TokenUsage {
            input_tokens: 2,
            output_tokens: 1,
            cache_read_tokens: None,
            cache_write_tokens: None,
        }),
        ModelEvent::Done {
            stop_reason: StopReason::ToolUse,
        },
    ]
}

fn report(text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::TextDelta(text.into()),
        ModelEvent::Usage(TokenUsage {
            input_tokens: 3,
            output_tokens: 2,
            cache_read_tokens: None,
            cache_write_tokens: None,
        }),
        ModelEvent::Done {
            stop_reason: StopReason::EndTurn,
        },
    ]
}

fn last_result<'a>(request: &'a ModelRequest, name: &str) -> &'a ToolCallOutcome {
    match request.messages.last().unwrap() {
        ChatMessage::ToolResult {
            tool_name, outcome, ..
        } if tool_name == name => outcome,
        other => panic!("expected {name} tool result, got {other:?}"),
    }
}

fn success<'a>(request: &'a ModelRequest, name: &str) -> &'a str {
    match last_result(request, name) {
        ToolCallOutcome::Succeeded { output } => &output.content,
        other => panic!("expected successful {name}, got {other:?}"),
    }
}

fn read(id: &str) -> Vec<ModelEvent> {
    tool(id, "read", json!({"path": SRC}))
}

fn edit(request: &ModelRequest, id: &str) -> Vec<ModelEvent> {
    let (anchor, _) = success(request, "read")
        .lines()
        .find_map(|line| {
            let (anchor, source) = line.split_once('|')?;
            source
                .starts_with("pub fn answer")
                .then_some((anchor, source))
        })
        .unwrap();
    tool(
        id,
        "edit",
        json!({
            "path": SRC, "edits": [{"op": "replace", "start": anchor, "content": FIXED}]
        }),
    )
}

struct Output {
    bytes: Vec<u8>,
    changes: mpsc::UnboundedSender<String>,
    pause: Option<std::sync::mpsc::Receiver<()>>,
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        let chunk = String::from_utf8_lossy(bytes);
        let _ = self.changes.send(chunk.into_owned());
        if bytes == b"lag-anchor"
            && let Some(pause) = self.pause.take()
        {
            // Pause the real subscriber at the first delta until the actor projects the specified recovery point.
            pause.recv_timeout(Duration::from_secs(8)).unwrap();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Terminal {
    input: mpsc::UnboundedSender<String>,
    cancel: mpsc::UnboundedSender<()>,
    changes: mpsc::UnboundedReceiver<String>,
    handle: Harness,
}

impl Terminal {
    async fn see(&mut self, text: &str) -> String {
        let mut observed = String::new();
        while !observed.contains(text) {
            observed.push_str(&self.changes.recv().await.expect("terminal closed"));
        }
        observed
    }

    fn type_line(&self, line: &str) {
        self.input.send(line.into()).unwrap();
    }
}

async fn run(
    workspace: &Path,
    steps: Vec<Step>,
    yolo: bool,
    pause: Option<std::sync::mpsc::Receiver<()>>,
    drive: impl AsyncFnOnce(Terminal),
) -> String {
    run_app(
        workspace,
        steps,
        yolo,
        false,
        pause,
        Some("Fix and verify the project"),
        drive,
    )
    .await
}

async fn run_app(
    workspace: &Path,
    steps: Vec<Step>,
    yolo: bool,
    tty: bool,
    pause: Option<std::sync::mpsc::Receiver<()>>,
    prompt: Option<&str>,
    drive: impl AsyncFnOnce(Terminal),
) -> String {
    let script = Arc::new(Script(Mutex::new(steps.into())));
    let handle = build_harness(script.clone(), workspace, yolo, &Handle::current());
    let (input_tx, input) = mpsc::unbounded_channel();
    let (cancel_tx, cancel) = mpsc::unbounded_channel();
    let (changes_tx, changes) = mpsc::unbounded_channel();
    let terminal = Terminal {
        input: input_tx,
        cancel: cancel_tx,
        changes,
        handle: handle.clone(),
    };
    let app_handle = handle.clone();
    let workspace = workspace.to_path_buf();
    let prompt = prompt.map(str::to_owned);
    let app = tokio::spawn(async move {
        let mut out = Output {
            bytes: Vec::new(),
            changes: changes_tx,
            pause,
        };
        let mut err = Vec::new();
        let result = CliApp {
            handle: &app_handle,
            input,
            cancel,
            out: &mut out,
            err: &mut err,
            yolo,
            tty,
        }
        .run(&workspace, "script", "script-model", prompt)
        .await;
        (result, out.bytes, err)
    });
    let (result, ()) = timeout(Duration::from_secs(20), async {
        tokio::join!(app, drive(terminal))
    })
    .await
    .expect("CLI or terminal did not finish");
    let (result, output, err) = result.unwrap();
    timeout(Duration::from_secs(5), handle.shutdown())
        .await
        .expect("shutdown did not finish")
        .unwrap();
    let _ = result.unwrap();
    assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
    assert!(script.0.lock().unwrap().is_empty(), "unused model steps");
    let output = String::from_utf8(output).unwrap();
    if !tty {
        assert!(!output.contains(['\r', '\x1b']));
        assert!(!output.contains(|c: char| ('\u{2800}'..='\u{28ff}').contains(&c)));
    }
    output
}

#[tokio::test]
async fn single_turn_failure_returns_a_nonzero_exit_code_and_prints_the_error_once() {
    let workspace = tempfile::tempdir().unwrap();
    let step: Step = Box::new(|_, _| {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(Err(ProviderError::Network("connection lost".into())))
            .unwrap();
        rx
    });
    let handle = build_harness(
        Arc::new(Script(Mutex::new(VecDeque::from([step])))),
        workspace.path(),
        false,
        &Handle::current(),
    );
    let mut out = Vec::new();
    let mut err = Vec::new();
    let exit_code = CliApp {
        handle: &handle,
        input: mpsc::unbounded_channel().1,
        cancel: mpsc::unbounded_channel().1,
        out: &mut out,
        err: &mut err,
        yolo: false,
        tty: false,
    }
    .run(
        workspace.path(),
        "script",
        "script-model",
        Some("try a turn".into()),
    )
    .await
    .unwrap();
    assert_eq!(exit_code, ExitCode::FAILURE);
    assert_eq!(
        String::from_utf8(err).unwrap(),
        "[network] connection lost\n"
    );
    assert!(String::from_utf8(out).unwrap().contains("[Failed]"));
    handle.shutdown().await.unwrap();
}

struct TerminalTool {
    name: &'static str,
    preview: ToolPreview,
    action: ToolAction,
    result: Result<&'static str, &'static str>,
}

#[async_trait]
impl Tool for TerminalTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Return test text to the terminal".into(),
            input_schema: json!({"type": "object"}),
        }
    }

    async fn prepare(
        &self,
        _: &ToolContext,
        _: Value,
        _: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        let result = self.result;
        Ok(PreparedToolCall::new(
            self.preview.clone(),
            self.action.clone(),
            move |_| async move {
                result
                    .map(|content| ToolOutput {
                        content: content.into(),
                        truncated: false,
                        original_bytes: None,
                    })
                    .map_err(|message| ToolError::Timeout(message.into()))
            },
        ))
    }
}

fn terminal_harness(steps: Vec<Step>, tool: TerminalTool) -> Harness {
    let tool: Arc<dyn Tool> = Arc::new(tool);
    Harness::builder(
        Arc::new(Script(Mutex::new(steps.into()))),
        Arc::new(InMemorySessionStore::new()),
    )
    .tools(Arc::new(StaticToolProvider::from_tools([tool])))
    .approval_gate(Arc::new(InteractiveApprovalGate::new()))
    .spawn(&Handle::current())
}

#[tokio::test]
async fn approval_escapes_control_characters_in_every_preview_field() {
    let workspace = tempfile::tempdir().unwrap();
    let name = "shell\x1b";
    let handle = terminal_harness(
        vec![
            step(move |_| tool("call", name, json!({}))),
            step(|_| report("done")),
        ],
        TerminalTool {
            name,
            preview: ToolPreview {
                summary: "Run\x1b[2J\n\tnext".into(),
                file_path: Some("file\rname".into()),
                cwd: Some("dir\u{9b}2K".into()),
                detail: Some("first\x07\n\tsecond\x7f".into()),
            },
            action: ToolAction::Shell {
                cwd: workspace.path().to_owned(),
                command: "pwd".into(),
            },
            result: Ok("ok\x1b[2J\rmid"),
        },
    );
    let (input_tx, input) = mpsc::unbounded_channel();
    let (changes_tx, mut changes) = mpsc::unbounded_channel();
    let mut out = Output {
        bytes: Vec::new(),
        changes: changes_tx,
        pause: None,
    };
    let mut err = Vec::new();
    let app = CliApp {
        handle: &handle,
        input,
        cancel: mpsc::unbounded_channel().1,
        out: &mut out,
        err: &mut err,
        yolo: false,
        tty: false,
    };
    let approve = async {
        let mut observed = String::new();
        while !observed.ends_with(APPROVE) {
            observed.push_str(&changes.recv().await.unwrap());
        }
        input_tx.send("y".into()).unwrap();
    };
    let (exit_code, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            app.run(
                workspace.path(),
                "script",
                "script-model",
                Some("run".into())
            ),
            approve
        )
    })
    .await
    .expect("approval turn did not finish");
    handle.shutdown().await.unwrap();
    assert_eq!(exit_code.unwrap(), ExitCode::SUCCESS);
    assert!(err.is_empty());
    assert_eq!(
        String::from_utf8(out.bytes).unwrap(),
        concat!(
            "? [shell\\u{1b}] Run\\u{1b}[2J\n│ \tnext\n",
            "│ File: file\\rname\n",
            "│ Directory: dir\\u{9b}2K\n",
            "│ first\\u{7}\n│ \tsecond\\u{7f}\n",
            "│ Approve? [y/n]: \n",
            "│ running\n",
            "│ ok\\u{1b}[2J\\rmid\n",
            "● done\n",
            "[Completed] tokens: 5 in, 3 out\n",
        )
    );
}

#[tokio::test]
async fn error_output_escapes_terminal_controls_and_keeps_newlines_and_tabs() {
    let workspace = tempfile::tempdir().unwrap();
    let failure: Step = Box::new(|_, _| {
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(Err(ProviderError::Network(
            "failed\r\n\twhy\u{85}\x00".into(),
        )))
        .unwrap();
        rx
    });
    let handle = terminal_harness(
        vec![step(|_| tool("call", "read", json!({}))), failure],
        TerminalTool {
            name: "read",
            preview: ToolPreview {
                summary: "Read file".into(),
                file_path: None,
                cwd: None,
                detail: None,
            },
            action: ToolAction::Read {
                path: workspace.path().join("file"),
            },
            result: Err("output\x1b[2K\r"),
        },
    );
    let mut out = Vec::new();
    let mut err = Vec::new();
    let exit_code = timeout(
        Duration::from_secs(5),
        CliApp {
            handle: &handle,
            input: mpsc::unbounded_channel().1,
            cancel: mpsc::unbounded_channel().1,
            out: &mut out,
            err: &mut err,
            yolo: false,
            tty: false,
        }
        .run(
            workspace.path(),
            "script",
            "script-model",
            Some("run".into()),
        ),
    )
    .await
    .expect("error turn did not finish")
    .unwrap();
    handle.shutdown().await.unwrap();
    assert_eq!(exit_code, ExitCode::FAILURE);
    assert_eq!(
        String::from_utf8(err).unwrap(),
        "[network] failed\\r\n\twhy\\u{85}\\u{0}\n"
    );
    assert_eq!(
        String::from_utf8(out).unwrap(),
        concat!(
            "│ [read ...] Read file\n",
            "│ [read] Read file\n",
            "× Failed: timeout: output\\u{1b}[2K\\r\n",
            "[Failed] tokens: 2 in, 1 out\n",
        )
    );
}

#[tokio::test]
async fn closed_session_stream_resubscribes_and_recovers_the_failed_turn() {
    let workspace = tempfile::tempdir().unwrap();
    let step: Step = Box::new(|_, _| panic!("injected provider panic"));
    let output = run(workspace.path(), vec![step], false, None, |_| async {}).await;
    assert!(output.contains("[resyncing after the session event stream closed]"));
    assert!(output.contains("[Failed]"));
}

#[tokio::test]
async fn searches_edits_and_runs_cargo_test() {
    let dir = project();
    let steps = vec![
        step(|request| {
            let names: Vec<_> = request
                .tools
                .iter()
                .map(|spec| spec.name.as_str())
                .collect();
            assert_eq!(names, ["edit", "glob", "grep", "read", "shell", "write"]);
            tool("glob", "glob", json!({"pattern": "src/**/*.rs"}))
        }),
        step(|request| {
            assert!(success(&request, "glob").contains(SRC));
            tool(
                "grep",
                "grep",
                json!({"pattern": "fn answer", "glob": "*.rs"}),
            )
        }),
        step(|request| {
            assert!(success(&request, "grep").contains(WRONG));
            read("read")
        }),
        step(|request| edit(&request, "edit")),
        step(|request| {
            success(&request, "edit");
            tool("test", "shell", json!({"command": "cargo test"}))
        }),
        step(|request| {
            let output = success(&request, "shell");
            assert!(output.contains("exit_code: 0"), "{output}");
            assert!(
                output.contains("test tests::answer_is_correct ... ok"),
                "{output}"
            );
            report("Fixed and verified.")
        }),
    ];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        let edit = terminal.see(APPROVE).await;
        let (_, card) = edit.split_once("\n? [edit] Edit src/lib.rs").unwrap();
        let (_, detail) = card.split_once("\n│ File: src/lib.rs\n").unwrap();
        assert!(detail.lines().all(|line| line.starts_with("│ ")));
        assert!(detail.contains(&format!("\n│ -{WRONG}\n")));
        assert!(detail.contains(&format!("\n│ +{FIXED}\n")));
        terminal.type_line("Y");
        let shell = terminal.see(APPROVE).await;
        let (_, card) = shell.split_once("\n? [shell] Run `cargo test`").unwrap();
        assert!(card.contains("\n│ Directory: "));
        assert!(card.contains(&format!("\n│ cargo test\n{APPROVE}")));
        terminal.type_line("yes");
        terminal.see("[Completed]").await;
    })
    .await;
    assert_eq!(output.matches(APPROVE).count(), 2);
    assert_eq!(output.matches("● Fixed and verified.").count(), 1);
    assert_eq!(output.matches("● ").count(), 1);
    for (title, result) in [
        ("│ [glob] List files", "│ . (1 files)"),
        ("│ [read] Read src/lib.rs", "│ src/lib.rs (lines 1-7)"),
    ] {
        let mut lines = output.lines();
        lines.find(|line| line.starts_with(title)).unwrap();
        assert_eq!(lines.next(), Some(result));
    }
    assert!(output.contains(&format!(
        "{APPROVE}\n│ running\n│ Edited src/lib.rs (+1/-1 lines, 7 total)\n"
    )));
    assert!(output.contains(&format!("{APPROVE}\n│ running\n│ exit_code: 0\n")));
    assert_eq!(output.matches("[edit] Edit src/lib.rs").count(), 1);
    assert_eq!(output.matches("[shell] Run `cargo test`").count(), 1);
    assert!(!output.contains(" -> exit_code"));
    assert!(!output.contains("Succeeded"));
    assert!(!output.contains("AwaitingApproval"));
    assert!(
        !output
            .lines()
            .any(|line| line.trim_end().ends_with(" ...]"))
    );
    assert!(output.contains("[Completed] tokens: 13 in, 7 out"));
    assert!(
        fs::read_to_string(dir.path().join(SRC))
            .unwrap()
            .starts_with(FIXED)
    );
}

#[tokio::test]
async fn tty_rewrites_tool_status_and_preserves_approval_and_assistant_text() {
    let dir = project();
    let cwd = format!("two\n\twords-{}", "界".repeat(60));
    fs::create_dir(dir.path().join(&cwd)).unwrap();
    let command = "true\n  true";
    let arguments = json!({"command": command, "cwd": cwd});
    let steps = vec![
        step(move |_| tool("check", "shell", arguments)),
        step(|request| {
            assert!(success(&request, "shell").contains("exit_code: 0"));
            tool("short", "shell", json!({"command": "true"}))
        }),
        step(|request| {
            assert!(success(&request, "shell").contains("exit_code: 0"));
            report("Verified.")
        }),
    ];
    let output = run_app(
        dir.path(),
        steps,
        false,
        true,
        None,
        Some("Run the check"),
        async |mut terminal| {
            let approval = terminal.see(APPROVE).await;
            assert!(approval.starts_with("? [shell] Run `true true`"));
            let cwd = cwd.replace('\n', "\n│ ");
            assert!(approval.contains(&format!(
                "\n│ Directory: {cwd}\n│ true\n│   true\n{APPROVE}"
            )));
            assert!(!approval.contains("\x1b["));
            terminal.type_line("y");
            terminal.see(APPROVE).await;
            terminal.type_line("y");
            terminal.see("[Completed]").await;
        },
    )
    .await;
    let mut approvals = output.split(APPROVE).skip(1);
    for next in ["? [shell] Run `true`", "● Verified.\n[Completed]"] {
        let block = approvals.next().unwrap();
        let (running, finished) = block.rsplit_once(REWRITE).unwrap();
        assert!(running.starts_with("\n│ ⠋ running"));
        assert!(!running[1..].contains('\n'));
        assert!(finished.starts_with(&format!("│ exit_code: 0\n{next}")));
    }
    assert!(approvals.next().is_none());
}

#[tokio::test]
async fn denial_reaches_model_without_modifying_file() {
    let dir = project();
    let file = dir.path().join(SRC);
    let before = fs::read(&file).unwrap();
    let steps = vec![
        step(|_| read("read")),
        step(|request| edit(&request, "edit")),
        step(|request| {
            assert_eq!(
                last_result(&request, "edit"),
                &ToolCallOutcome::Denied { reason: None }
            );
            report("Edit declined.")
        }),
    ];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see(APPROVE).await;
        terminal.type_line("maybe");
        assert_eq!(terminal.see(APPROVE).await, APPROVE);
        terminal.type_line("No");
        terminal.see(REASON).await;
        terminal.type_line("");
        terminal.see("[Completed]").await;
    })
    .await;
    assert_eq!(fs::read(file).unwrap(), before);
    assert!(output.contains(&format!("{APPROVE}\n{REASON}\n× Denied\n")));
    assert_eq!(output.matches("[edit] Edit src/lib.rs").count(), 1);
    assert!(output.contains("\n● Edit declined."));
}

#[tokio::test]
async fn denial_reason_reaches_model_from_prompt_or_shortcut() {
    let dir = project();
    for shortcut in [
        None,
        Some(" N  Keep Original  "),
        Some(" nO  Keep Original  "),
    ] {
        let steps = vec![
            step(|_| tool("check", "shell", json!({"command": "true"}))),
            step(|request| {
                assert_eq!(
                    last_result(&request, "shell"),
                    &ToolCallOutcome::Denied {
                        reason: Some("Keep Original".into())
                    }
                );
                report("Shell declined.")
            }),
        ];
        let output = run(dir.path(), steps, false, None, async |mut terminal| {
            terminal.see(APPROVE).await;
            if let Some(line) = shortcut {
                terminal.type_line(line);
            } else {
                terminal.type_line("n");
                terminal.see(REASON).await;
                terminal.type_line("  Keep Original  ");
            }
            terminal.see("[Completed]").await;
        })
        .await;
        let prompt = if shortcut.is_some() { "" } else { REASON };
        let newline = if shortcut.is_some() { "" } else { "\n" };
        assert!(output.contains(&format!(
            "{APPROVE}\n{prompt}{newline}× Denied: Keep Original\n"
        )));
        assert_eq!(output.matches("[shell] Run").count(), 1);
        assert!(output.contains("\n● Shell declined.\n"));
    }
}

#[tokio::test]
async fn conflict_preserves_external_change_until_model_rereads_and_retries() {
    let dir = project();
    let file = dir.path().join(SRC);
    let external = fs::read_to_string(&file).unwrap().replace("41", "40");
    let steps = vec![
        step(|_| read("read")),
        step(|request| edit(&request, "edit")),
        step(|request| {
            assert!(matches!(last_result(&request, "edit"),
                ToolCallOutcome::Failed { code, .. } if code == "optimistic_lock_conflict"));
            read("reread")
        }),
        step(|request| {
            assert!(success(&request, "read").contains("{ 40 }"));
            edit(&request, "retry")
        }),
        step(|request| {
            success(&request, "edit");
            report("Retried after rereading.")
        }),
    ];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see(APPROVE).await;
        fs::write(&file, &external).unwrap();
        terminal.type_line("y");
        terminal.see(APPROVE).await;
        assert_eq!(fs::read_to_string(&file).unwrap(), external);
        terminal.type_line("y");
        terminal.see("[Completed]").await;
    })
    .await;
    assert!(output.contains("\n│ running\n× Failed: optimistic_lock_conflict:"));
    assert!(fs::read_to_string(file).unwrap().starts_with(FIXED));
}

#[tokio::test]
async fn cancels_model_stream() {
    let dir = project();
    let (dropped_tx, dropped) = oneshot::channel();
    let steps: Vec<Step> = vec![Box::new(|_, cancel| {
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(Ok(ModelEvent::TextDelta("streaming text".into())))
            .unwrap();
        tokio::spawn(async move {
            cancel.cancelled().await;
            tx.closed().await;
            dropped_tx.send(()).unwrap();
        });
        rx
    })];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see("streaming text").await;
        terminal.cancel.send(()).unwrap();
        terminal.cancel.send(()).unwrap();
        terminal.see("[Cancelled]").await;
        dropped.await.unwrap();
    })
    .await;
    assert_eq!(output.matches("[cancelling...]").count(), 1);
    assert!(output.contains("● streaming text\n[cancelling...]"));
}

#[tokio::test]
async fn cancels_pending_approval_without_editing() {
    let dir = project();
    let file = dir.path().join(SRC);
    let before = fs::read(&file).unwrap();
    let steps = vec![
        step(|_| read("read")),
        step(|request| edit(&request, "edit")),
    ];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see(APPROVE).await;
        terminal.cancel.send(()).unwrap();
        terminal.see("[Cancelled]").await;
    })
    .await;
    assert!(output.contains("\n× CancelledBeforeExecution\n"));
    assert_eq!(fs::read(file).unwrap(), before);
}

#[tokio::test]
async fn cancel_and_eof_close_deny_reason_prompt() {
    let dir = project();
    let file = dir.path().join(SRC);
    let before = fs::read(&file).unwrap();
    for cancel in [true, false] {
        let steps = vec![
            step(|_| read("read")),
            step(|request| edit(&request, "edit")),
        ];
        let output = run(dir.path(), steps, false, None, async |mut terminal| {
            terminal.see(APPROVE).await;
            terminal.type_line("no");
            terminal.see(REASON).await;
            if cancel {
                terminal.cancel.send(()).unwrap();
                terminal.see("[Cancelled]").await;
            } else {
                drop(terminal.input);
            }
        })
        .await;
        assert!(output.contains(&format!(
            "{REASON}\n[cancelling...]\n× CancelledBeforeExecution\n"
        )));
        assert_eq!(output.matches("[edit] Edit src/lib.rs").count(), 1);
        assert!(output.contains("[Cancelled]"));
        assert_eq!(fs::read(&file).unwrap(), before);
    }
}

#[tokio::test]
async fn cancels_and_reaps_foreground_shell() {
    let dir = project();
    let marker = dir.path().join("shell.pid");
    let steps = vec![step(|_| {
        tool(
            "long",
            "shell",
            json!({
                "command": "echo $$ > shell.pid; exec sleep 60"
            }),
        )
    })];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see(APPROVE).await;
        terminal.type_line("y");
        terminal.see("│ running").await;
        let pid = loop {
            if let Ok(text) = fs::read_to_string(&marker)
                && text.ends_with('\n')
            {
                break text.trim().parse::<u32>().unwrap();
            }
            sleep(Duration::from_millis(10)).await;
        };
        terminal.cancel.send(()).unwrap();
        terminal.see("[Cancelled]").await;
        let alive = std::process::Command::new("sh")
            .args(["-c", &format!("kill -0 {pid} 2>/dev/null")])
            .status()
            .unwrap()
            .success();
        assert!(!alive, "foreground shell PID {pid} survived cancellation");
    })
    .await;
    assert!(output.contains("\n× CancelledDuringExecution\n"));
}

#[tokio::test]
async fn yolo_edits_without_terminal_confirmation() {
    let dir = project();
    let steps = vec![
        step(|_| tool("read", "read", json!({"path": SRC, "limit": 1}))),
        step(|request| edit(&request, "edit")),
        step(|request| {
            success(&request, "edit");
            tool(
                "write",
                "write",
                json!({"path": "verified.txt", "content": "updated\n"}),
            )
        }),
        step(|request| {
            success(&request, "write");
            tool("check", "shell", json!({"command": "test -s verified.txt"}))
        }),
        step(|request| {
            assert!(success(&request, "shell").contains("exit_code: 0"));
            report("Edited automatically.")
        }),
    ];
    let output = run(dir.path(), steps, true, None, async |mut terminal| {
        terminal.see("[Completed]").await;
    })
    .await;
    for (title, result) in [
        (
            "│ [read] Read src/lib.rs",
            "│ src/lib.rs (lines 1-1; continue with offset=2) (truncated)",
        ),
        (
            "│ [edit] Edit src/lib.rs",
            "│ Edited src/lib.rs (+1/-1 lines, 7 total)",
        ),
        ("│ [write] ", "│ Created verified.txt"),
        ("│ [shell] ", "│ exit_code: 0"),
    ] {
        assert!(
            output
                .lines()
                .zip(output.lines().skip(1))
                .any(|(line, next)| line.starts_with(title) && next == result)
        );
    }
    assert!(output.contains("\n● Edited automatically.\n"));
    assert!(!output.contains("? ["));
    assert!(!output.contains(APPROVE));
    assert_eq!(
        fs::read_to_string(dir.path().join("verified.txt")).unwrap(),
        "updated\n"
    );
    assert!(
        fs::read_to_string(dir.path().join(SRC))
            .unwrap()
            .starts_with(FIXED)
    );
}

#[tokio::test]
async fn only_tty_animates_a_running_tool_and_rewrites_its_title() {
    for tty in [true, false] {
        let dir = project();
        let cwd = format!("two\n\twords-{}", "界".repeat(60));
        fs::create_dir(dir.path().join(&cwd)).unwrap();
        let release = dir.path().join(&cwd).join("release");
        let command = "while [ ! -e release ]; do sleep 0.02; done";
        let steps = vec![
            step(move |_| tool("check", "shell", json!({"command": command, "cwd": cwd}))),
            step(|request| {
                assert!(success(&request, "shell").contains("exit_code: 0"));
                report("Verified.")
            }),
        ];
        let output = run_app(
            dir.path(),
            steps,
            true,
            tty,
            None,
            Some("Run the check"),
            async |mut terminal| {
                if tty {
                    terminal.see("│ ⠋ [shell]").await;
                    terminal.see(&format!("{REWRITE}│ ⠙ [shell]")).await;
                } else {
                    terminal.see("│ [shell ...]").await;
                    sleep(Duration::from_millis(170)).await;
                }
                fs::write(release, "").unwrap();
                terminal.see("[Completed]").await;
            },
        )
        .await;
        let (title, rest) = if tty {
            let (animated, finished) = output.rsplit_once(REWRITE).unwrap();
            let mut frames = animated.split(REWRITE);
            assert!(frames.next().unwrap().starts_with("│ ⠋ [shell] Run "));
            assert!(frames.next().unwrap().starts_with("│ ⠙ [shell] Run "));
            for line in animated.split(REWRITE).chain(finished.lines().take(1)) {
                assert!(!line.contains(['\n', '\r', '\t', '\x1b']));
                assert_eq!(line.chars().count(), 100);
                assert!(line.ends_with("界…"));
            }
            finished.split_once('\n').unwrap()
        } else {
            assert_eq!(output.matches("│ [shell ...]").count(), 1);
            let (_, finished) = output.split_once("\n│ [shell]").unwrap();
            // Non-TTY output preserves the newline in the path and aligns both lines within the same block.
            let (summary, rest) = finished.split_once("\n│ exit_code: 0\n").unwrap();
            assert!(summary.contains("\n│ \twords-"));
            assert!(rest.starts_with("● Verified.\n[Completed]"));
            continue;
        };
        assert!(title.starts_with("│ [shell] Run "));
        assert!(rest.starts_with("│ exit_code: 0\n● Verified.\n[Completed]"));
    }
}

fn burst(
    release: oneshot::Receiver<()>,
    tail: impl FnOnce(ModelRequest) -> Vec<ModelEvent> + Send + 'static,
) -> Step {
    Box::new(move |request, _| {
        let (tx, rx) = mpsc::channel(32);
        tx.try_send(Ok(ModelEvent::TextDelta("lag-anchor".into())))
            .unwrap();
        tokio::spawn(async move {
            release.await.unwrap();
            let deltas = (0..512).map(|_| ModelEvent::TextDelta(".".into()));
            for event in deltas.chain(tail(request)) {
                tx.send(Ok(event)).await.unwrap();
            }
        });
        rx
    })
}

async fn wait_for_snapshot(terminal: &Terminal, phase: Option<TurnPhase>) {
    let session = &terminal.handle.list_sessions().await.unwrap()[0].id;
    loop {
        let (snapshot, _) = terminal.handle.subscribe(session).await.unwrap();
        let ready = match phase {
            Some(phase) => {
                snapshot.active_turn.is_some_and(|turn| turn.phase == phase)
                    && snapshot.pending_approval.is_some()
            }
            None => snapshot.last_turn.is_some(),
        };
        if ready {
            return;
        }
        sleep(Duration::from_millis(1)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lagged_subscription_recovers_pending_approval() {
    let dir = project();
    let (resume, pause) = std::sync::mpsc::channel();
    let (release, start_burst) = oneshot::channel();
    let steps = vec![
        step(|_| read("read")),
        burst(start_burst, |request| edit(&request, "edit")),
        step(|request| {
            success(&request, "edit");
            report("Recovered and edited.")
        }),
    ];
    let output = run(
        dir.path(),
        steps,
        false,
        Some(pause),
        async |mut terminal| {
            terminal.see("● lag-anchor").await;
            release.send(()).unwrap();
            wait_for_snapshot(&terminal, Some(TurnPhase::AwaitingApproval)).await;
            resume.send(()).unwrap();
            let restored = terminal.see(APPROVE).await;
            assert!(restored.contains("[resyncing after"));
            assert!(restored.contains(&format!("\n│ +{FIXED}\n")));
            terminal.type_line("y");
            terminal.see("[Completed]").await;
        },
    )
    .await;
    assert_eq!(output.matches(APPROVE).count(), 1);
    assert!(output.contains(&format!("\n{}\n? [edit]", ".".repeat(512))));
    assert!(output.contains("\n● Recovered and edited.\n"));
    assert_eq!(output.matches("● ").count(), 2);
    assert!(
        fs::read_to_string(dir.path().join(SRC))
            .unwrap()
            .starts_with(FIXED)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lagged_subscription_recovers_finished_turn() {
    let dir = project();
    let (resume, pause) = std::sync::mpsc::channel();
    let (release, start_burst) = oneshot::channel();
    let steps = vec![
        burst(start_burst, |_| read("read")),
        step(|request| {
            success(&request, "read");
            report("Finished while terminal was paused.")
        }),
    ];
    let output = run(
        dir.path(),
        steps,
        false,
        Some(pause),
        async |mut terminal| {
            terminal.see("● lag-anchor").await;
            release.send(()).unwrap();
            wait_for_snapshot(&terminal, None).await;
            resume.send(()).unwrap();
            assert!(
                terminal
                    .see("[Completed]")
                    .await
                    .contains("[resyncing after")
            );
        },
    )
    .await;
    assert!(output.contains(&format!(
        "\n{}\n● Finished while terminal was paused.\n",
        ".".repeat(512)
    )));
    assert_eq!(output.matches("● ").count(), 2);
    assert_eq!(output.matches("lag-anchor").count(), 1);
    assert!(output.contains("observed tokens:"));
}

#[tokio::test]
async fn repl_runs_multiple_turns_and_discards_input_before_approval() {
    let dir = project();
    let (release_tx, release) = oneshot::channel();
    let steps = vec![
        Box::new(move |_: ModelRequest, _: CancellationToken| {
            let (tx, rx) = mpsc::channel(4);
            for delta in ["", "Work", "", "ing"] {
                tx.try_send(Ok(ModelEvent::TextDelta(delta.into())))
                    .unwrap();
            }
            tokio::spawn(async move {
                release.await.unwrap();
                for event in read("read") {
                    tx.send(Ok(event)).await.unwrap();
                }
            });
            rx
        }) as Step,
        step(|request| edit(&request, "edit")),
        step(|request| {
            assert!(matches!(
                last_result(&request, "edit"),
                ToolCallOutcome::Denied { .. }
            ));
            report("First turn")
        }),
        step(|_| report("Second turn")),
    ];
    let output = run_app(
        dir.path(),
        steps,
        false,
        false,
        None,
        None,
        async |mut terminal| {
            terminal.see("> ").await;
            terminal.type_line("first");
            terminal.see("● Working").await;
            terminal.type_line("y");
            release_tx.send(()).unwrap();
            terminal.see(APPROVE).await;
            terminal.type_line("n");
            terminal.see(REASON).await;
            terminal.type_line("");
            terminal.see("> ").await;
            terminal.type_line("second");
            terminal.see("> ").await;
            terminal.type_line("/quit");
        },
    )
    .await;
    assert!(output.contains("● First turn\n[Completed]"));
    assert!(output.contains("● Second turn\n[Completed]"));
    assert_eq!(output.matches("● ").count(), 3);
}

#[tokio::test]
async fn eof_cancels_pending_approval() {
    let dir = project();
    let file = dir.path().join(SRC);
    let before = fs::read(&file).unwrap();
    let steps = vec![
        step(|_| read("read")),
        step(|request| edit(&request, "edit")),
    ];
    let output = run(dir.path(), steps, false, None, async |mut terminal| {
        terminal.see(APPROVE).await;
        drop(terminal.input);
    })
    .await;
    assert!(output.contains("\n× CancelledBeforeExecution\n"));
    assert!(output.contains("[Cancelled]"));
    assert_eq!(fs::read(file).unwrap(), before);
}

#[tokio::test]
async fn idle_repl_exits_on_cancel_or_eof() {
    let dir = project();
    for cancel in [true, false] {
        let output = run_app(
            dir.path(),
            vec![],
            false,
            false,
            None,
            None,
            async |mut terminal| {
                terminal.see("> ").await;
                if cancel {
                    terminal.cancel.send(()).unwrap();
                    terminal.type_line("must not submit");
                } else {
                    drop(terminal.input);
                }
            },
        )
        .await;
        assert_eq!(output, "> ");
    }
}
