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
    ChatMessage, Harness, InMemorySessionStore, InteractiveApprovalGate, JournalEntry, ModelEvent,
    ModelProvider, ModelProviderRouter, ModelRequest, ModelStream, PreparedToolCall,
    ProposedToolCall, ProviderError, Session, SessionStore, SqliteDb, SqliteSessionStore,
    StaticToolProvider, StopReason, Tool, ToolAction, ToolContext, ToolError, ToolSpec,
};
use felo::protocol::{
    AssistantBlock, Command, CommittedInput, InputSource, Item, TokenUsage, ToolCallOutcome,
    ToolCallStatus, ToolOutput, ToolPreview, TurnPhase,
};
use felo_cli::{CliApp, SessionTarget, build_harness};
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
const COLOR_APPROVE: &str = "│ \x1b[33mApprove? [y/n]: \x1b[0m";
const COLOR_COMPLETED: &str = "\x1b[32m[Completed]\x1b[0m";

fn strip_sgr(output: &str) -> String {
    let mut plain = String::new();
    let mut styled = false;
    let mut parts = output.split("\x1b[");
    plain.push_str(parts.next().unwrap());
    for part in parts {
        if let Some(rest) = part.strip_prefix("2K") {
            assert!(!styled, "line rewritten with an active style");
            plain.push_str("\x1b[2K");
            plain.push_str(rest);
            continue;
        }
        let (code, rest) = part.split_once('m').expect("invalid SGR sequence");
        match code {
            "0" => assert!(styled, "reset without an active style"),
            "2" | "31" | "32" | "33" | "35" | "36" | "1;33" | "1;36" => {
                assert!(!styled, "nested styles")
            }
            _ => panic!("unexpected SGR code {code}"),
        }
        styled = code != "0";
        plain.push_str(rest);
    }
    assert!(!styled, "style left active");
    plain
}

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
        (false, false),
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
    (tty, color): (bool, bool),
    pause: Option<std::sync::mpsc::Receiver<()>>,
    prompt: Option<&str>,
    drive: impl AsyncFnOnce(Terminal),
) -> String {
    let script = Arc::new(Script(Mutex::new(steps.into())));
    let handle = build_harness(
        script.clone(),
        Arc::new(InMemorySessionStore::new()),
        workspace,
        None,
        yolo,
        &Handle::current(),
    );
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
            color,
        }
        .run(
            SessionTarget::New {
                workspace: &workspace,
                provider: "script",
                model: "script-model",
            },
            prompt,
        )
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
    if color {
        strip_sgr(&output);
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
        Arc::new(InMemorySessionStore::new()),
        workspace.path(),
        None,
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
        color: false,
    }
    .run(
        SessionTarget::New {
            workspace: workspace.path(),
            provider: "script",
            model: "script-model",
        },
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
        color: false,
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
                SessionTarget::New {
                    workspace: workspace.path(),
                    provider: "script",
                    model: "script-model"
                },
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
            color: false,
        }
        .run(
            SessionTarget::New {
                workspace: workspace.path(),
                provider: "script",
                model: "script-model",
            },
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
            assert_eq!(
                names,
                [
                    "edit",
                    "glob",
                    "grep",
                    "read",
                    "read_task_output",
                    "shell",
                    "stop_task",
                    "write"
                ]
            );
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
        (true, true),
        None,
        Some("Run the check"),
        async |mut terminal| {
            let approval = terminal.see(COLOR_APPROVE).await;
            assert!(approval.starts_with("\x1b[1;33m? [shell]\x1b[0m Run `true true`"));
            let cwd = cwd.replace('\n', "\n│ ");
            assert!(approval.contains(&format!(
                "\n│ Directory: {cwd}\n│ true\n│   true\n{COLOR_APPROVE}"
            )));
            terminal.type_line("y");
            terminal.see(COLOR_APPROVE).await;
            terminal.type_line("y");
            terminal.see(COLOR_COMPLETED).await;
        },
    )
    .await;
    let mut approvals = output.split(COLOR_APPROVE).skip(1);
    for next in [
        "\x1b[1;33m? [shell]\x1b[0m Run `true`",
        "\x1b[32m●\x1b[0m Verified.\n\x1b[32m[Completed]\x1b[0m",
    ] {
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
    for (tty, color) in [(true, true), (true, false), (false, false)] {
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
            (tty, color),
            None,
            Some("Run the check"),
            async |mut terminal| {
                if tty {
                    let tag = if color {
                        "\x1b[1;36m[shell]\x1b[0m"
                    } else {
                        "[shell]"
                    };
                    terminal.see(&format!("│ ⠋ {tag} Run ")).await;
                    terminal.see(&format!("{REWRITE}│ ⠙ {tag} Run ")).await;
                } else {
                    terminal.see("│ [shell ...]").await;
                    sleep(Duration::from_millis(170)).await;
                }
                fs::write(release, "").unwrap();
                terminal.see("[Completed]").await;
            },
        )
        .await;
        if color {
            assert!(output.contains("\x1b[1;36m[shell]\x1b[0m Run "));
            let (_, finished) = output.rsplit_once(REWRITE).unwrap();
            assert!(finished.starts_with("│ \x1b[1;36m[shell]\x1b[0m Run "));
            assert!(output.contains(COLOR_COMPLETED));
        } else {
            assert!(!output.replace(REWRITE, "").contains('\x1b'));
        }
        let output = strip_sgr(&output);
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
        (false, false),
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
async fn repl_renders_consecutive_automatically_started_turns() {
    let dir = project();
    let gated = |text: &'static str, release: oneshot::Receiver<()>| -> Step {
        Box::new(move |request, _| {
            assert!(
                matches!(request.messages.last(), Some(ChatMessage::User { text: input }) if input == text)
            );
            let (tx, rx) = mpsc::channel(4);
            tx.try_send(Ok(ModelEvent::TextDelta(text.into()))).unwrap();
            tokio::spawn(async move {
                release.await.unwrap();
                tx.send(Ok(ModelEvent::Done {
                    stop_reason: StopReason::EndTurn,
                }))
                .await
                .unwrap();
            });
            rx
        })
    };
    let (end_first, first) = oneshot::channel();
    let (end_second, second) = oneshot::channel();
    let output = run_app(
        dir.path(),
        vec![gated("first", first), gated("second", second), step(|request| {
            assert!(matches!(request.messages.last(), Some(ChatMessage::User { text }) if text == "third"));
            report("third")
        })],
        true,
        (false, false),
        None,
        None,
        async |mut terminal| {
            terminal.see("> ").await;
            terminal.type_line("first");
            let session = terminal.handle.list_sessions().await.unwrap().remove(0).id;
            terminal.see("● first").await;
            terminal.handle.send(Command::Submit {
                command_id: "second".into(),
                session_id: session.clone(),
                text: "second".into(),
                mode: Default::default(),
            }).await.unwrap();
            end_first.send(()).unwrap();
            terminal.see("● second").await;
            terminal.handle.send(Command::Submit {
                command_id: "third".into(),
                session_id: session,
                text: "third".into(),
                mode: Default::default(),
            }).await.unwrap();
            end_second.send(()).unwrap();
            terminal.see("> ").await;
            terminal.type_line("/quit");
        },
    ).await;
    assert_eq!(output.matches("[Completed]").count(), 3);
    assert_eq!(output.matches("> ").count(), 2);
    assert!(output.contains("● third"));
}

#[cfg(unix)]
#[tokio::test]
async fn idle_repl_renders_background_completion_and_the_woken_turn() {
    let dir = project();
    let output = run_app(
        dir.path(),
        vec![
            step(|_| tool("background", "shell", json!({
                "command": "while [ ! -f release-task ]; do sleep 0.01; done; printf 'background log\\n'",
                "background": true
            }))),
            step(|_| report("Background task registered")),
            step(|request| {
                assert!(matches!(request.messages.last(), Some(ChatMessage::User { text })
                    if text.starts_with("[Background task notification]\ntask_id: ")
                        && text.contains("status: completed\nexit_code: 0")
                        && text.ends_with("output_summary (truncated: false):\nbackground log\n")));
                report("Processed background completion")
            }),
        ],
        true,
        (false, false),
        None,
        None,
        async |mut terminal| {
            terminal.see("> ").await;
            terminal.type_line("Start a background task");
            terminal.see("Background task registered").await;
            terminal.see("> ").await;
            let session = terminal.handle.list_sessions().await.unwrap().remove(0).id;
            let (idle, _) = terminal.handle.subscribe(&session).await.unwrap();
            assert!(idle.active_turn.is_none());
            assert_eq!(idle.background_tasks.len(), 1);
            let id = &idle.background_tasks[0].id;
            fs::write(dir.path().join("release-task"), "").unwrap();
            terminal.see(&format!("[task] {id} completed")).await;
            terminal.see(&format!("[task notification] task_id: {id}")).await;
            terminal.see("● Processed background completion").await;
            terminal.see("> ").await;
            terminal.type_line("/quit");
        },
    ).await;
    assert_eq!(output.matches("[task notification]").count(), 1);
    assert_eq!(output.matches("[Completed]").count(), 2);
    assert!(output.contains("output_summary (truncated: false):\nbackground log\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lagged_repl_recovers_a_finished_turn_and_its_active_successor() {
    let dir = project();
    let (resume, pause) = std::sync::mpsc::channel();
    let (release, start_burst) = oneshot::channel();
    let (end_second, second) = oneshot::channel();
    let second_step: Step = Box::new(move |_, _| {
        let (tx, rx) = mpsc::channel(4);
        tx.try_send(Ok(ModelEvent::TextDelta("second turn".into())))
            .unwrap();
        tokio::spawn(async move {
            second.await.unwrap();
            tx.send(Ok(ModelEvent::Done {
                stop_reason: StopReason::EndTurn,
            }))
            .await
            .unwrap();
        });
        rx
    });
    let output = run_app(
        dir.path(),
        vec![burst(start_burst, |_| report("first turn")), second_step],
        true,
        (false, false),
        Some(pause),
        None,
        async |mut terminal| {
            terminal.see("> ").await;
            terminal.type_line("first");
            terminal.see("● lag-anchor").await;
            let session = terminal.handle.list_sessions().await.unwrap().remove(0).id;
            terminal
                .handle
                .send(Command::Submit {
                    command_id: "second".into(),
                    session_id: session.clone(),
                    text: "next".into(),
                    mode: Default::default(),
                })
                .await
                .unwrap();
            release.send(()).unwrap();
            loop {
                let snapshot = terminal.handle.subscribe(&session).await.unwrap().0;
                if snapshot.active_turn.is_some() && snapshot.last_turn.is_some() {
                    break;
                }
                sleep(Duration::from_millis(1)).await;
            }
            resume.send(()).unwrap();
            terminal.see("● second turn").await;
            end_second.send(()).unwrap();
            terminal.see("> ").await;
            terminal.type_line("/quit");
        },
    )
    .await;
    assert_eq!(output.matches("[Completed]").count(), 2);
    assert_eq!(output.matches("● second turn").count(), 1);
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
            (false, false),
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
        let (header, prompt) = output.split_once('\n').unwrap();
        assert!(header.starts_with("[session] "));
        assert!(header.ends_with(" (script / script-model)"));
        assert_eq!(prompt, "> ");
    }
}

async fn one_turn(handle: &Harness, target: SessionTarget<'_>, prompt: &str) -> String {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let exit = timeout(
        Duration::from_secs(5),
        CliApp {
            handle,
            input: mpsc::unbounded_channel().1,
            cancel: mpsc::unbounded_channel().1,
            out: &mut out,
            err: &mut err,
            yolo: true,
            tty: false,
            color: false,
        }
        .run(target, Some(prompt.into())),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
    assert_eq!(exit, ExitCode::SUCCESS);
    String::from_utf8(out).unwrap()
}

fn sqlite_store(path: &Path) -> Arc<SqliteSessionStore> {
    Arc::new(SqliteSessionStore::new(SqliteDb::open(path).unwrap()))
}

#[tokio::test]
async fn sqlite_restart_resumes_history_usage_and_warns_about_unreplayed_side_effects() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let store = sqlite_store(&path);
    let handle = build_harness(
        Arc::new(Script(Mutex::new([step(|_| report("Saved reply"))].into()))),
        store.clone(),
        dir.path(),
        None,
        true,
        &Handle::current(),
    );
    let output = one_turn(
        &handle,
        SessionTarget::New {
            workspace: dir.path(),
            provider: "script",
            model: "script-model",
        },
        "Save this",
    )
    .await;
    assert_eq!(output, "● Saved reply\n[Completed] tokens: 3 in, 2 out\n");
    let session = handle.list_sessions().await.unwrap().pop().unwrap();
    handle.shutdown().await.unwrap();

    // Simulate a crash after the execution intent reached disk, before its result was recorded.
    let turn_id = felo::protocol::TurnId::new("crashed-turn");
    let item_id = felo::protocol::ItemId::new("crashed-tool");
    store
        .append_entries(
            &session.id,
            vec![
                JournalEntry::TurnStarted {
                    turn_id: turn_id.clone(),
                    inputs: vec![CommittedInput {
                        input_id: None,
                        item_id: "crashed-user".into(),
                        source: InputSource::User,
                        text: "Write a file".into(),
                    }],
                },
                JournalEntry::ToolCallProposed {
                    turn_id: turn_id.clone(),
                    item_id: item_id.clone(),
                    tool_call_id: "write".into(),
                    tool_name: "write".into(),
                    arguments: json!({"path": "side-effect.txt", "content": "must not replay"}),
                },
                JournalEntry::ToolCallPrepared {
                    turn_id: turn_id.clone(),
                    item_id: item_id.clone(),
                    preview: ToolPreview {
                        summary: "Write side-effect.txt".into(),
                        file_path: None,
                        cwd: None,
                        detail: None,
                    },
                },
                JournalEntry::ToolExecutionStarted { turn_id, item_id },
            ],
        )
        .await
        .unwrap();
    drop(store);

    let handle = build_harness(
        Arc::new(Script(Mutex::new([step(|request| {
            assert!(request.messages.iter().any(|message| matches!(message, ChatMessage::User { text } if text == "Save this")));
            assert!(request.messages.iter().any(|message| matches!(message, ChatMessage::Assistant { text, .. } if text == "Saved reply")));
            assert!(request.messages.iter().any(|message| matches!(message, ChatMessage::ToolResult { outcome: ToolCallOutcome::InterruptedUnknown, .. })));
            assert!(matches!(request.messages.last(), Some(ChatMessage::User { text }) if text == "Continue"));
            report("Continued")
        })].into()))),
        sqlite_store(&path), dir.path(), None, true, &Handle::current(),
    );
    let mut colored = Vec::new();
    let mut err = Vec::new();
    let (_, input) = mpsc::unbounded_channel();
    let exit = timeout(
        Duration::from_secs(5),
        CliApp {
            handle: &handle,
            input,
            cancel: mpsc::unbounded_channel().1,
            out: &mut colored,
            err: &mut err,
            yolo: true,
            tty: true,
            color: true,
        }
        .run(SessionTarget::Resume(session.id.clone()), None),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(exit, ExitCode::SUCCESS);
    assert!(err.is_empty());
    let colored = String::from_utf8(colored).unwrap();
    assert!(colored.starts_with("\x1b[36m[resumed]\x1b[0m "));
    assert!(colored.contains(concat!(
        "\n\x1b[31m[warning]\x1b[0m Interrupted tool side effects were NOT replayed (InterruptedUnknown).\n",
        "\x1b[32m>\x1b[0m ",
    )));
    strip_sgr(&colored);
    let output = one_turn(
        &handle,
        SessionTarget::Resume(session.id.clone()),
        "Continue",
    )
    .await;
    assert!(output.starts_with(&format!(
        "[resumed] {} (script / script-model) workspace: {}",
        session.id,
        dir.path().display()
    )));
    assert!(output.contains("[history] 4 items | session: 3 in, 2 out"));
    assert!(output.contains(
        "[warning] Interrupted tool side effects were NOT replayed (InterruptedUnknown)."
    ));
    assert!(output.contains("● Continued\n[Completed] tokens: 3 in, 2 out | session: 6 in, 4 out"));
    assert!(!dir.path().join("side-effect.txt").exists());
    let (snapshot, _) = handle.subscribe(&session.id).await.unwrap();
    assert!(snapshot.items.iter().any(|item| matches!(
        item,
        Item::ToolCall {
            status: ToolCallStatus::Finished {
                outcome: ToolCallOutcome::InterruptedUnknown
            },
            ..
        }
    )));
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn sqlite_session_switches_provider_and_routes_the_next_turn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let openai = Arc::new(Script(Mutex::new(
        [step(|request| {
            assert_eq!(request.provider, "openai_chat");
            assert_eq!(request.model, "first-model");
            report("From OpenAI")
        })]
        .into(),
    )));
    let router = ModelProviderRouter::new().with_provider("openai_chat", openai);
    let handle = build_harness(
        Arc::new(router),
        sqlite_store(&path),
        dir.path(),
        None,
        true,
        &Handle::current(),
    );
    let output = one_turn(
        &handle,
        SessionTarget::New {
            workspace: dir.path(),
            provider: "openai_chat",
            model: "first-model",
        },
        "First",
    )
    .await;
    assert!(output.contains("● From OpenAI"));
    let session = handle.list_sessions().await.unwrap().pop().unwrap();
    handle.shutdown().await.unwrap();

    let anthropic = Arc::new(Script(Mutex::new([step(|request| {
        assert_eq!(request.provider, "anthropic");
        assert_eq!(request.model, "second-model");
        assert!(request.messages.iter().any(|message| matches!(message, ChatMessage::Assistant { text, .. } if text == "From OpenAI")));
        report("From Anthropic")
    })].into())));
    let router = ModelProviderRouter::new().with_provider("anthropic", anthropic);
    let store = sqlite_store(&path);
    let handle = build_harness(
        Arc::new(router),
        store.clone(),
        dir.path(),
        None,
        true,
        &Handle::current(),
    );
    handle
        .send(Command::UpdateSessionModel {
            command_id: "switch".into(),
            session_id: session.id.clone(),
            provider: "anthropic".into(),
            model: "second-model".into(),
        })
        .await
        .unwrap();
    let output = one_turn(&handle, SessionTarget::Resume(session.id.clone()), "Second").await;
    assert!(output.starts_with(&format!(
        "[resumed] {} (anthropic / second-model)",
        session.id
    )));
    assert!(output.contains("● From Anthropic"));
    let saved = store.get_session(&session.id).await.unwrap();
    assert_eq!(
        (saved.provider.as_str(), saved.model.as_str()),
        ("anthropic", "second-model")
    );
    assert_eq!(store.list_sessions().await.unwrap().len(), 1);
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn renders_base_and_scoped_instructions_once_per_source() {
    let dir = project();
    fs::write(dir.path().join("AGENTS.md"), "Base rule").unwrap();
    fs::write(dir.path().join("src/AGENTS.md"), "Scoped rule").unwrap();
    let global = dir.path().join("global.md");
    fs::write(&global, "Global rule").unwrap();
    let steps = [
        step(|request| {
            let system = request.system_prompt.unwrap();
            assert!(system.contains("Base rule"));
            assert!(system.contains("Global rule"));
            read("first")
        }),
        step(|request| {
            assert!(success(&request, "read").contains("Scoped rule"));
            read("second")
        }),
        step(|request| {
            assert!(!success(&request, "read").contains("Scoped rule"));
            assert_eq!(
                request
                    .messages
                    .iter()
                    .filter(|message| matches!(
                        message, ChatMessage::ToolResult {
                            outcome: ToolCallOutcome::Succeeded { output }, ..
                        } if output.content.contains("Scoped rule")
                    ))
                    .count(),
                1
            );
            report("Read twice")
        }),
    ];
    let handle = build_harness(
        Arc::new(Script(Mutex::new(steps.into()))),
        Arc::new(InMemorySessionStore::new()),
        dir.path(),
        Some(global.clone()),
        true,
        &Handle::current(),
    );
    let output = one_turn(
        &handle,
        SessionTarget::New {
            workspace: dir.path(),
            provider: "script",
            model: "script-model",
        },
        "Read twice",
    )
    .await;
    assert!(output.starts_with(&format!(
        "[instructions] {} (11 B), AGENTS.md (9 B)\n",
        global.display()
    )));
    assert_eq!(output.matches("[instructions]").count(), 2);
    assert_eq!(
        output
            .matches("│ [instructions] src/AGENTS.md (11 B)")
            .count(),
        1
    );
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn interleaved_thinking_and_text_match_the_committed_blocks() {
    for (tty, color) in [(false, false), (true, false), (true, true)] {
        let dir = project();
        let steps = vec![step(|_| {
            vec![
                ModelEvent::ThinkingDelta("Plan".into()),
                ModelEvent::ThinkingDelta(" carefully".into()),
                ModelEvent::TextDelta("First".into()),
                ModelEvent::ThinkingRedacted,
                ModelEvent::ThinkingRedacted,
                ModelEvent::ThinkingDelta("Check".into()),
                ModelEvent::TextDelta("Second".into()),
                ModelEvent::Done {
                    stop_reason: StopReason::EndTurn,
                },
            ]
        })];
        let output = run_app(
            dir.path(),
            steps,
            true,
            (tty, color),
            None,
            Some("Run"),
            async |_| {},
        )
        .await;
        let expected = if color {
            concat!(
                "\x1b[2m◌ Plan\x1b[0m\x1b[2m carefully\x1b[0m\n",
                "\x1b[32m●\x1b[0m First\n\x1b[2m◌ [redacted thinking]\x1b[0m\n",
                "\x1b[2m◌ Check\x1b[0m\n\x1b[32m●\x1b[0m Second\n",
            )
        } else {
            "◌ Plan carefully\n● First\n◌ [redacted thinking]\n◌ Check\n● Second\n"
        };
        let completed = if color {
            COLOR_COMPLETED
        } else {
            "[Completed]"
        };
        assert_eq!(
            output,
            format!("{expected}{completed} tokens: 0 in, 0 out\n")
        );
    }
}

#[tokio::test]
async fn cancelling_thinking_leaves_no_active_terminal_style() {
    let dir = project();
    let think = Box::new(|_: ModelRequest, cancel: CancellationToken| {
        let (tx, rx) = mpsc::channel(2);
        for delta in ["Plan", "\x1b[31m\r more"] {
            tx.try_send(Ok(ModelEvent::ThinkingDelta(delta.into())))
                .unwrap();
        }
        tokio::spawn(async move {
            cancel.cancelled().await;
            drop(tx);
        });
        rx
    });
    let output = run_app(
        dir.path(),
        vec![think],
        true,
        (true, true),
        None,
        Some("Run"),
        async |mut terminal| {
            terminal.see(" more\x1b[0m").await;
            terminal.cancel.send(()).unwrap();
            terminal.see("\x1b[33m[Cancelled]\x1b[0m").await;
        },
    )
    .await;
    assert_eq!(
        output,
        concat!(
            "\x1b[2m◌ Plan\x1b[0m\x1b[2m\\u{1b}[31m\\r more\x1b[0m\n",
            "\x1b[33m[cancelling...]\x1b[0m\n\x1b[33m[Cancelled]\x1b[0m tokens: 0 in, 0 out\n",
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn lagged_thinking_restores_draft_and_commit_without_duplicate_blocks() {
    let dir = project();
    let (resume, pause) = std::sync::mpsc::channel();
    let (release, start_burst) = oneshot::channel();
    let (finish, can_finish) = oneshot::channel();
    let (draft_ready, wait_for_draft) = oneshot::channel();
    let stream = Box::new(move |_: ModelRequest, _: CancellationToken| {
        let (tx, rx) = mpsc::channel(32);
        tx.try_send(Ok(ModelEvent::ThinkingDelta("lag-anchor".into())))
            .unwrap();
        tokio::spawn(async move {
            start_burst.await.unwrap();
            for _ in 0..512 {
                tx.send(Ok(ModelEvent::ThinkingDelta("é".into())))
                    .await
                    .unwrap();
            }
            for event in [
                ModelEvent::TextDelta("Draft text".into()),
                ModelEvent::ThinkingRedacted,
                ModelEvent::ThinkingDelta("Next thought".into()),
                ModelEvent::Usage(TokenUsage {
                    input_tokens: 9,
                    output_tokens: 1,
                    cache_read_tokens: Some(4),
                    cache_write_tokens: None,
                }),
            ] {
                tx.send(Ok(event)).await.unwrap();
            }
            draft_ready.send(()).unwrap();
            can_finish.await.unwrap();
            tx.send(Ok(ModelEvent::ThinkingDelta(" continued".into())))
                .await
                .unwrap();
            for event in report("Final text") {
                tx.send(Ok(event)).await.unwrap();
            }
        });
        rx
    });
    let output = run(dir.path(), vec![stream], true, Some(pause), async |mut terminal| {
        terminal.see("◌ lag-anchor").await;
        release.send(()).unwrap();
        wait_for_draft.await.unwrap();
        let session = terminal.handle.list_sessions().await.unwrap().pop().unwrap();
        loop {
            let (snapshot, _) = terminal.handle.subscribe(&session.id).await.unwrap();
            if snapshot.usage.input_tokens == 9
                && snapshot.assistant_draft.is_some_and(|draft| matches!(
                    draft.blocks.last(), Some(AssistantBlock::Thinking { text, .. }) if text == "Next thought"
                ))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        resume.send(()).unwrap();
        assert!(terminal.see("◌ Next thought").await.contains("[resyncing after"));
        finish.send(()).unwrap();
        terminal.see("[Completed]").await;
    }).await;
    for text in [
        "lag-anchor",
        "Draft text",
        "[redacted thinking]",
        "Next thought",
        " continued",
        "Final text",
    ] {
        assert_eq!(output.matches(text).count(), 1, "{text} in {output}");
    }
    assert_eq!(output.matches('é').count(), 512);
    assert!(output.contains(&format!(
        "\n◌ {}\n● Draft text\n◌ [redacted thinking]\n",
        "é".repeat(512)
    )));
    assert!(output.contains(
        "[Completed] observed tokens: 3 in, 2 out | session: 12 in (cache: 4 read), 3 out"
    ));
}

#[tokio::test]
async fn cache_usage_accumulates_across_turns_with_reported_zero_counts() {
    let dir = project();
    let steps = vec![
        step(|_| {
            with_usage(
                "First",
                TokenUsage {
                    input_tokens: 11,
                    output_tokens: 4,
                    cache_read_tokens: None,
                    cache_write_tokens: Some(5),
                },
            )
        }),
        step(|_| {
            with_usage(
                "Second",
                TokenUsage {
                    input_tokens: 20,
                    output_tokens: 6,
                    cache_read_tokens: Some(0),
                    cache_write_tokens: Some(2),
                },
            )
        }),
    ];
    let output = run_app(
        dir.path(),
        steps,
        true,
        (false, false),
        None,
        None,
        async |mut terminal| {
            for prompt in ["first", "second"] {
                terminal.see("> ").await;
                terminal.type_line(prompt);
            }
            terminal.see("> ").await;
            terminal.type_line("/exit");
        },
    )
    .await;
    assert!(output.contains("[Completed] tokens: 11 in (cache: 5 write), 4 out\n"));
    assert!(output.contains("[Completed] tokens: 20 in (cache: 0 read, 2 write), 6 out | session: 31 in (cache: 0 read, 7 write), 10 out\n"));
}

fn with_usage(text: &str, usage: TokenUsage) -> Vec<ModelEvent> {
    vec![
        ModelEvent::TextDelta(text.into()),
        ModelEvent::Usage(usage),
        ModelEvent::Done {
            stop_reason: StopReason::EndTurn,
        },
    ]
}

#[tokio::test]
async fn binary_lists_saved_sessions_and_does_not_create_a_missing_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let list = || {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_felo"))
            .env_remove("FELO_DB_PATH")
            .args(["--list-sessions", "--db", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(list(), "No sessions found.\n");
    assert!(!path.exists());
    let store = sqlite_store(&path);
    assert_eq!(list(), "No sessions found.\n");
    store
        .create_session(Session {
            id: "known-session".into(),
            provider: "anthropic".into(),
            model: "claude".into(),
            workspace_path: dir.path().to_str().unwrap().into(),
            created_at_ms: 0,
            updated_at_ms: 951_827_696_999,
        })
        .await
        .unwrap();
    let output = list();
    let mut lines = output.lines();
    let header = lines.next().unwrap();
    let row = lines.next().unwrap();
    for (column, value) in [
        ("SESSION_ID", "known-session"),
        ("UPDATED_AT", "2000-02-29 12:34:56Z"),
        ("PROVIDER", "anthropic"),
        ("MODEL", "claude"),
        ("WORKSPACE", dir.path().to_str().unwrap()),
    ] {
        assert!(
            row[header.find(column).unwrap()..].starts_with(value),
            "{output}"
        );
    }
    assert!(lines.next().is_none());
}

#[tokio::test]
async fn prints_and_escapes_model_update_events() {
    let dir = project();
    let output = run_app(
        dir.path(),
        vec![step(|request| {
            assert_eq!(request.model, "model\x1b[2K");
            report("Updated")
        })],
        true,
        (false, false),
        None,
        None,
        async |mut terminal| {
            terminal.see("> ").await;
            let session = terminal
                .handle
                .list_sessions()
                .await
                .unwrap()
                .pop()
                .unwrap();
            terminal
                .handle
                .send(Command::UpdateSessionModel {
                    command_id: "switch".into(),
                    session_id: session.id,
                    provider: "script".into(),
                    model: "model\x1b[2K".into(),
                })
                .await
                .unwrap();
            terminal.type_line("Run");
            terminal.see("> ").await;
            terminal.type_line("/quit");
        },
    )
    .await;
    assert_eq!(
        output.matches("[model] script / model\\u{1b}[2K\n").count(),
        1
    );
    assert!(output.contains("● Updated"));
}

#[tokio::test]
async fn binary_resumes_and_switches_providers_before_mounting() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("data").join("sessions.db");
    let global = dir.path().join("global.md");
    let run = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_felo"))
            .current_dir(dir.path())
            .env("FELO_PROVIDER", "ignored")
            .env("FELO_DB_PATH", &db)
            .env("FELO_GLOBAL_INSTRUCTIONS", &global)
            .env("OPENAI_BASE_URL", "https://openai.example/v1")
            .env("ANTHROPIC_BASE_URL", "https://anthropic.example/v1")
            .env_remove("OPENAI_API_KEY")
            .env_remove("ANTHROPIC_API_KEY")
            .env("ANTHROPIC_MODEL", "custom-claude")
            .args(args)
            .output()
            .unwrap();
        let err = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{err}");
        (String::from_utf8(output.stdout).unwrap(), err)
    };
    assert!(!db.exists());
    let (out, err) = run(&["--provider", "openai", "--model", "first"]);
    assert!(err.is_empty());
    assert!(out.starts_with("[session] "));
    let store = sqlite_store(&db);
    let session = store.list_sessions().await.unwrap().pop().unwrap();
    assert_eq!(session.provider, "openai_chat");
    let (out, err) = run(&[
        "--session",
        session.id.as_str(),
        "--provider",
        "anthropic",
        "--thinking",
        "auto",
    ]);
    assert!(out.starts_with(&format!(
        "[resumed] {} (anthropic / custom-claude)",
        session.id
    )));
    assert_eq!(
        err,
        "[thinking] unrecognized model \"custom-claude\"; omitting thinking parameter (use --thinking adaptive|<tokens> to force)\n"
    );
    let saved = store.get_session(&session.id).await.unwrap();
    assert_eq!(
        (saved.provider.as_str(), saved.model.as_str()),
        ("anthropic", "custom-claude")
    );
}
