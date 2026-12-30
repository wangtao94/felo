use std::{fs, path::Path, sync::Arc, time::Duration};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_protocol::ToolOutput;
use felo_tools::{
    CapturedStream, OutputBudget, ShellConfig, ShellExecution, ShellExecutor, ShellExitStatus,
    ShellRequest, ShellTool,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn context(root: &Path) -> ToolContext {
    ToolContext {
        workspace_root: root.into(),
        ..ToolContext::default()
    }
}

async fn prepare(
    tool: &ShellTool,
    root: &Path,
    args: Value,
) -> Result<PreparedToolCall, ToolError> {
    tool.prepare(&context(root), args, CancellationToken::new())
        .await
}

async fn run(tool: &ShellTool, root: &Path, args: Value) -> Result<ToolOutput, ToolError> {
    prepare(tool, root, args)
        .await?
        .execute(CancellationToken::new())
        .await
}

struct FakeExecutor {
    execution: ShellExecution,
    expected_request: Option<ShellRequest>,
}

#[async_trait]
impl ShellExecutor for FakeExecutor {
    async fn execute(
        &self,
        request: ShellRequest,
        cancel: CancellationToken,
    ) -> Result<ShellExecution, ToolError> {
        assert!(!cancel.is_cancelled());
        if let Some(expected) = &self.expected_request {
            assert_eq!(&request, expected);
        }
        Ok(self.execution.clone())
    }
}

struct UnexpectedExecutor;

#[async_trait]
impl ShellExecutor for UnexpectedExecutor {
    async fn execute(
        &self,
        _request: ShellRequest,
        _cancel: CancellationToken,
    ) -> Result<ShellExecution, ToolError> {
        panic!("shell executor must not run")
    }
}

fn fake_tool(execution: ShellExecution, config: ShellConfig) -> ShellTool {
    ShellTool::with_executor(
        Arc::new(FakeExecutor {
            execution,
            expected_request: None,
        }),
        config,
    )
}

fn capture(bytes: &[u8]) -> CapturedStream {
    CapturedStream {
        head: bytes.to_vec(),
        tail: Vec::new(),
        total_bytes: bytes.len() as u64,
        truncated: false,
    }
}

#[tokio::test]
async fn validates_arguments_schema_and_working_directory() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "").unwrap();
    let tool = ShellTool::new();
    let spec = tool.spec();
    assert_eq!(spec.name, "shell");
    let timeout = &spec.input_schema["properties"]["timeout_secs"];
    assert_eq!(timeout["minimum"], 1);
    assert!(timeout["description"].as_str().unwrap().contains("300s"));
    assert_eq!(spec.input_schema["additionalProperties"], false);
    for args in [
        json!([]),
        json!({}),
        json!({"command":" \t\n"}),
        json!({"command":"echo a\0b"}),
        json!({"command":"echo a", "extra":true}),
        json!({"command":"echo a", "timeout_secs":0}),
    ] {
        assert!(matches!(
            prepare(&tool, root.path(), args).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
    for cwd in ["missing", "file"] {
        let Err(ToolError::ExecutionFailed(message)) =
            prepare(&tool, root.path(), json!({"command":"pwd", "cwd":cwd})).await
        else {
            panic!("expected cwd error for {cwd}");
        };
        assert!(message.contains(cwd));
        if cwd == "file" {
            assert!(message.contains("cwd must be a directory"));
        }
    }
}

#[tokio::test]
async fn previews_canonical_directories_and_executes_with_clamped_timeout() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir_all(root.join("inner")).unwrap();
    let outside = temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let config = ShellConfig {
        max_timeout: Duration::from_secs(5),
        head_bytes: 16,
        tail_bytes: 32,
        ..ShellConfig::default()
    };
    for (args, cwd, display) in [
        (
            json!({"command":" pwd ", "cwd":"inner/./", "timeout_secs":u64::MAX}),
            root.join("inner"),
            "inner".into(),
        ),
        (
            json!({"command":" pwd ", "cwd":"../outside"}),
            outside.clone(),
            outside.canonicalize().unwrap().display().to_string(),
        ),
        (json!({"command":" pwd "}), root.clone(), ".".into()),
    ] {
        let cwd = cwd.canonicalize().unwrap();
        let command = " pwd ".to_owned();
        let tool = ShellTool::with_executor(
            Arc::new(FakeExecutor {
                execution: ShellExecution::Cancelled,
                expected_request: Some(ShellRequest {
                    cwd: cwd.clone(),
                    command: command.clone(),
                    timeout: Duration::from_secs(5),
                    output_budget: OutputBudget {
                        head_bytes: 16,
                        tail_bytes: 32,
                    },
                }),
            }),
            config,
        );
        let prepared = prepare(&tool, &root, args).await.unwrap();
        assert_eq!(prepared.action(), &ToolAction::Shell { cwd, command });
        let preview = prepared.preview();
        assert_eq!(preview.cwd.as_deref(), Some(display.as_str()));
        assert_eq!(preview.file_path, None);
        assert_eq!(preview.detail.as_deref(), Some(" pwd "));
        assert_eq!(
            preview.summary,
            format!("Run `pwd` in {display} (timeout 5s; executes directly on host)")
        );
        assert!(matches!(
            prepared.execute(CancellationToken::new()).await,
            Err(ToolError::Cancelled)
        ));
    }
}

#[tokio::test]
async fn summarizes_multiline_commands_without_changing_approval_detail() {
    let root = tempfile::tempdir().unwrap();
    for (count, abbreviated) in [(55, "界".repeat(55)), (56, format!("{}…", "界".repeat(54)))] {
        let command = format!("\ttrue  \r\n{}  ", "界".repeat(count));
        let prepared = prepare(&ShellTool::new(), root.path(), json!({"command": command}))
            .await
            .unwrap();
        let preview = prepared.preview();
        assert!(
            preview
                .summary
                .starts_with(&format!("Run `true {abbreviated}` in "))
        );
        assert_eq!(preview.detail.as_deref(), Some(command.as_str()));
    }
}

#[tokio::test]
async fn previews_the_full_byte_limit_and_rejects_longer_commands() {
    let root = tempfile::tempdir().unwrap();
    let command = format!("{}界", "a".repeat(4093));
    let prepared = prepare(&ShellTool::new(), root.path(), json!({"command":command}))
        .await
        .unwrap();
    let detail = prepared.preview().detail.as_deref().unwrap();
    assert_eq!(detail, command);
    let too_long = format!("{command}a");
    assert!(matches!(
        prepare(&ShellTool::new(), root.path(), json!({"command": too_long})).await,
        Err(ToolError::InvalidArguments(message))
            if message.contains("4097 bytes") && message.contains("4096-byte limit")
    ));
    assert_eq!(
        prepared.action(),
        &ToolAction::Shell {
            cwd: root.path().canonicalize().unwrap(),
            command,
        }
    );
}

#[tokio::test]
async fn checks_cancel_during_preparation_and_before_executor() {
    let root = tempfile::tempdir().unwrap();
    let tool = ShellTool::with_executor(Arc::new(UnexpectedExecutor), ShellConfig::default());
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        tool.prepare(&context(root.path()), json!(null), cancel.clone())
            .await,
        Err(ToolError::Cancelled)
    ));
    let prepared = prepare(&tool, root.path(), json!({"command":"pwd"}))
        .await
        .unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
}

async fn assert_cwd_conflict(replace: impl FnOnce(&Path, &Path)) {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().join("cwd");
    fs::create_dir(&cwd).unwrap();
    let tool = ShellTool::with_executor(Arc::new(UnexpectedExecutor), ShellConfig::default());
    let prepared = prepare(&tool, root.path(), json!({"command":"pwd", "cwd":"cwd"}))
        .await
        .unwrap();
    fs::remove_dir(&cwd).unwrap();
    replace(root.path(), &cwd);
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
}

#[tokio::test]
async fn rejects_deleted_and_file_replaced_cwd() {
    assert_cwd_conflict(|_, _| {}).await;
    assert_cwd_conflict(|_, cwd| fs::write(cwd, "").unwrap()).await;
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_a_cwd_replaced_with_a_symlink() {
    assert_cwd_conflict(|root, cwd| std::os::unix::fs::symlink(root, cwd).unwrap()).await;
}

#[tokio::test]
async fn formats_nonzero_and_signal_exits_with_stream_metadata() {
    let root = tempfile::tempdir().unwrap();
    for (status, header) in [
        (ShellExitStatus::Code(7), "exit_code: 7"),
        (ShellExitStatus::Signal(9), "terminated_by_signal: 9"),
    ] {
        let tool = fake_tool(
            ShellExecution::Completed {
                status,
                stdout: CapturedStream {
                    head: b"start".to_vec(),
                    tail: b"end".to_vec(),
                    total_bytes: 20,
                    truncated: true,
                },
                stderr: capture(b"error"),
                drain_incomplete: true,
            },
            ShellConfig::default(),
        );
        let output = run(&tool, root.path(), json!({"command":"example"}))
            .await
            .unwrap();
        assert_eq!(
            output.content,
            format!(
                "{header}\ndrain_incomplete: output pipes did not reach EOF\nstdout:\nstart\n[stdout truncated: 12 bytes omitted]\nend\nstderr:\nerror"
            )
        );
        assert!(output.truncated);
        assert_eq!(output.original_bytes, Some(25));
    }
}

#[tokio::test]
async fn renders_utf8_across_adjacent_slices_and_at_truncation_boundaries() {
    let root = tempfile::tempdir().unwrap();
    for (stdout, expected) in [
        (
            CapturedStream {
                head: vec![b'a', 0xe7],
                tail: vec![0x95, 0x8c, b'z'],
                total_bytes: 5,
                truncated: false,
            },
            "a界z",
        ),
        (
            CapturedStream {
                head: vec![b'a', 0xe7, 0x95],
                tail: vec![0x95, 0x8c, b'z', 0xff],
                total_bytes: 9,
                truncated: true,
            },
            "a\n[stdout truncated: 6 bytes omitted]\nz�",
        ),
        (
            CapturedStream {
                head: vec![b'a'],
                tail: vec![0x80; 5],
                total_bytes: 10,
                truncated: true,
            },
            "a\n[stdout truncated: 4 bytes omitted]\n�����",
        ),
    ] {
        let total_bytes = stdout.total_bytes;
        let truncated = stdout.truncated;
        let tool = fake_tool(
            ShellExecution::Completed {
                status: ShellExitStatus::Code(0),
                stdout,
                stderr: capture(b""),
                drain_incomplete: false,
            },
            ShellConfig::default(),
        );
        let output = run(&tool, root.path(), json!({"command":"example"}))
            .await
            .unwrap();
        assert_eq!(
            output.content,
            format!("exit_code: 0\nstdout:\n{expected}\nstderr:\n")
        );
        assert_eq!(output.truncated, truncated);
        assert_eq!(output.original_bytes, Some(total_bytes));
    }
}

#[tokio::test]
async fn bounds_lossy_decoding_in_completed_and_timed_out_results() {
    let root = tempfile::tempdir().unwrap();
    let stdout = capture(&[0xff; 128]);
    let stderr = capture(b"error");
    let limit = 160;
    let marker = "\n[output truncated at display limit]";
    let config = ShellConfig {
        max_display_bytes: limit,
        ..ShellConfig::default()
    };
    let tool = fake_tool(
        ShellExecution::Completed {
            status: ShellExitStatus::Code(0),
            stdout: stdout.clone(),
            stderr: stderr.clone(),
            drain_incomplete: false,
        },
        config,
    );
    let output = run(&tool, root.path(), json!({"command":"example"}))
        .await
        .unwrap();
    assert_eq!(
        output.content,
        format!("exit_code: 0\nstdout:\n{}{marker}", "�".repeat(34))
    );
    assert!(output.content.len() <= limit);
    assert!(output.truncated);
    assert_eq!(output.original_bytes, Some(133));

    let timeout = Duration::from_millis(250);
    let tool = fake_tool(
        ShellExecution::TimedOut {
            timeout,
            stdout,
            stderr,
        },
        config,
    );
    let Err(ToolError::Timeout(message)) =
        run(&tool, root.path(), json!({"command":"example"})).await
    else {
        panic!("expected bounded timeout output");
    };
    assert!(message.starts_with("Shell command timed out after 0.25s\nstdout:\n�"));
    assert!(message.ends_with(marker));
    assert!((limit - 2..=limit).contains(&message.len()));

    let tool = fake_tool(
        ShellExecution::Completed {
            status: ShellExitStatus::Code(0),
            stdout: capture(b""),
            stderr: capture(b""),
            drain_incomplete: false,
        },
        ShellConfig {
            max_display_bytes: 0,
            ..config
        },
    );
    let output = run(&tool, root.path(), json!({"command":"example"}))
        .await
        .unwrap();
    assert!(output.content.is_empty());
    assert!(output.truncated);
    assert_eq!(output.original_bytes, Some(0));
}

#[cfg(not(unix))]
#[tokio::test]
async fn reports_that_the_platform_executor_is_unavailable() {
    let root = tempfile::tempdir().unwrap();
    let result = run(&ShellTool::new(), root.path(), json!({"command":"example"})).await;
    assert!(matches!(result, Err(ToolError::ExecutionFailed(message))
        if message == "shell executor is not supported on this platform yet"));
}

#[cfg(unix)]
mod unix {
    use std::{os::unix::process::CommandExt, time::Instant};

    use felo_tools::UnixShellExecutor;
    use rustix::{
        io::Errno,
        process::{Pid, Signal, kill_process, setsid, test_kill_process},
    };
    use tokio::time::{sleep, timeout};

    use super::*;

    #[tokio::test]
    async fn runs_commands_with_null_stdin_and_reports_signal_termination() {
        let root = tempfile::tempdir().unwrap();
        let tool = ShellTool::new();
        for (command, content, bytes) in [
            (
                "printf out; printf err >&2",
                "exit_code: 0\nstdout:\nout\nstderr:\nerr",
                6,
            ),
            ("exit 7", "exit_code: 7\nstdout:\n\nstderr:\n", 0),
            (
                "kill -KILL $$",
                "terminated_by_signal: 9\nstdout:\n\nstderr:\n",
                0,
            ),
            ("cat", "exit_code: 0\nstdout:\n\nstderr:\n", 0),
        ] {
            let result = run(
                &tool,
                root.path(),
                json!({"command":command, "timeout_secs":2}),
            )
            .await
            .unwrap();
            assert_eq!(result.content, content);
            assert_eq!(result.original_bytes, Some(bytes));
            assert!(!result.truncated);
        }
    }

    #[tokio::test]
    async fn drains_large_stdout_and_stderr_concurrently() {
        let root = tempfile::tempdir().unwrap();
        let command = r#"
            (printf A; dd if=/dev/zero bs=1024 count=300 2>/dev/null | tr '\000' a; printf Z) &
            (printf B; dd if=/dev/zero bs=1024 count=300 2>/dev/null | tr '\000' b; printf Y) >&2 &
            wait
        "#;
        let tool = ShellTool::with_config(ShellConfig {
            head_bytes: 4,
            tail_bytes: 4,
            ..ShellConfig::default()
        });
        let output = run(
            &tool,
            root.path(),
            json!({"command":command, "timeout_secs":3}),
        )
        .await
        .unwrap();
        assert!(output.content.starts_with("exit_code: 0\n"));
        assert!(
            output
                .content
                .contains("stdout:\nAaaa\n[stdout truncated: 307194 bytes omitted]\naaaZ")
        );
        assert!(
            output
                .content
                .contains("stderr:\nBbbb\n[stderr truncated: 307194 bytes omitted]\nbbbY")
        );
        assert_eq!(output.original_bytes, Some(2 * (300 * 1024 + 2)));
        assert!(output.truncated);
    }

    const GROUP_COMMAND: &str = r#"
        sh -c '
            trap "" TERM
            printf "partial stdout\n"
            printf "partial stderr\n" >&2
            exec >/dev/null 2>&1
            sleep 12 &
            printf "%s %s\n" "$$" "$!" > group.pids
            wait
        ' &
        wait
    "#;

    fn prepare_reaping() {
        // PID 1 in a Linux container may leave orphans unreaped. The test process adopts and reaps test descendants by PID.
        #[cfg(target_os = "linux")]
        {
            static INSTALL: std::sync::Once = std::sync::Once::new();
            INSTALL.call_once(|| {
                rustix::process::set_child_subreaper(Some(rustix::process::getpid())).unwrap();
            });
        }
    }

    struct TestProcess(Option<Pid>);

    impl TestProcess {
        async fn assert_killed(mut self) {
            let pid = self.0.unwrap();
            timeout(Duration::from_secs(2), async {
                loop {
                    #[cfg(target_os = "linux")]
                    if let Ok(Some((_, status))) =
                        rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::NOHANG)
                    {
                        assert_eq!(status.terminating_signal(), Some(Signal::KILL.as_raw()));
                        break;
                    }
                    if test_kill_process(pid) == Err(Errno::SRCH) {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("process group descendant survived cleanup");
            self.0 = None;
            assert_eq!(test_kill_process(pid), Err(Errno::SRCH));
        }
    }

    impl Drop for TestProcess {
        fn drop(&mut self) {
            if let Some(pid) = self.0.take() {
                let _ = kill_process(pid, Signal::KILL);
                #[cfg(target_os = "linux")]
                let _ = rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::empty());
            }
        }
    }

    fn read_pids(path: &Path) -> Option<Vec<Pid>> {
        let text = fs::read_to_string(path).ok()?;
        text.strip_suffix('\n')?
            .split_whitespace()
            .map(|pid| Pid::from_raw(pid.parse().ok()?))
            .collect()
    }

    async fn wait_for_pids<const N: usize>(path: &Path) -> [Pid; N] {
        timeout(Duration::from_secs(3), async {
            loop {
                if let Some(pids) = read_pids(path) {
                    return pids.try_into().expect("fixture PID count");
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fixture never published its PIDs")
    }

    #[tokio::test]
    async fn timeout_kills_the_group_and_keeps_partial_output() {
        prepare_reaping();
        let root = tempfile::tempdir().unwrap();
        let tool = ShellTool::new();
        let result = run(
            &tool,
            root.path(),
            json!({"command":GROUP_COMMAND, "timeout_secs":1}),
        )
        .await;
        let [child, grandchild] = wait_for_pids(&root.path().join("group.pids"))
            .await
            .map(|pid| TestProcess(Some(pid)));
        grandchild.assert_killed().await;
        child.assert_killed().await;
        let Err(ToolError::Timeout(message)) = result else {
            panic!("expected shell timeout, got {result:?}");
        };
        assert!(message.contains("timed out after 1s"));
        assert!(message.contains("partial stdout"));
        assert!(message.contains("partial stderr"));
    }

    #[tokio::test]
    async fn cancellation_kills_the_group_after_the_grace_period() {
        prepare_reaping();
        let root = tempfile::tempdir().unwrap();
        let tool = ShellTool::new();
        let prepared = prepare(
            &tool,
            root.path(),
            json!({"command":GROUP_COMMAND, "timeout_secs":5}),
        )
        .await
        .unwrap();
        let cancel = CancellationToken::new();
        let pid_path = root.path().join("group.pids");
        let cancel_after_spawn = async {
            let pids: [_; 2] = wait_for_pids(&pid_path).await;
            let start = Instant::now();
            cancel.cancel();
            (pids.map(|pid| TestProcess(Some(pid))), start)
        };
        let (result, ([child, grandchild], start)) =
            tokio::join!(prepared.execute(cancel.clone()), cancel_after_spawn,);
        assert!(start.elapsed() >= Duration::from_millis(200));
        grandchild.assert_killed().await;
        child.assert_killed().await;
        assert!(matches!(result, Err(ToolError::Cancelled)));
    }

    #[test]
    fn escaped_pipe_holder() {
        if std::env::var_os("FELO_SHELL_TEST_PIPE_HOLDER").is_some() {
            setsid().unwrap();
            fs::write("escaped.pid", format!("{}\n", std::process::id())).unwrap();
            panic!(
                "unable to exec sleep: {}",
                std::process::Command::new("sleep").arg("12").exec()
            );
        }
    }

    fn escaped_command() -> String {
        let executable = std::env::current_exe().unwrap();
        let quoted = executable.to_str().unwrap().replace('\'', "'\"'\"'");
        format!(
            "FELO_SHELL_TEST_PIPE_HOLDER=1 '{quoted}' --exact unix::escaped_pipe_holder --nocapture &\n\
             while [ ! -s escaped.pid ]; do sleep 0.01; done\n\
             printf '%s\\n' \"$$\" > leader.pid\n\
             printf 'before exit'\n\
             printf 'stderr before exit' >&2"
        )
    }

    #[tokio::test]
    async fn normal_exit_bounds_drain_and_keeps_captured_output() {
        prepare_reaping();
        let root = tempfile::tempdir().unwrap();
        let executor = UnixShellExecutor::with_timeouts(Duration::ZERO, Duration::from_millis(75));
        let tool = ShellTool::with_executor(Arc::new(executor), ShellConfig::default());
        let start = Instant::now();
        let output = run(
            &tool,
            root.path(),
            json!({"command":escaped_command(), "timeout_secs":5}),
        )
        .await;
        let elapsed = start.elapsed();
        let [pid] = wait_for_pids(&root.path().join("escaped.pid")).await;
        let _escaped = TestProcess(Some(pid));
        let output = output.unwrap();
        assert!(elapsed < Duration::from_secs(2));
        assert!(
            output
                .content
                .starts_with("exit_code: 0\ndrain_incomplete:")
        );
        assert!(
            output
                .content
                .contains("before exit\nstderr:\nstderr before exit")
        );
        assert!(output.truncated);
    }

    #[tokio::test]
    async fn cancellation_stops_drain_after_the_leader_has_exited() {
        prepare_reaping();
        let root = tempfile::tempdir().unwrap();
        let executor = UnixShellExecutor::with_timeouts(Duration::ZERO, Duration::from_secs(5));
        let tool = ShellTool::with_executor(Arc::new(executor), ShellConfig::default());
        let prepared = prepare(
            &tool,
            root.path(),
            json!({"command":escaped_command(), "timeout_secs":5}),
        )
        .await
        .unwrap();
        let cancel = CancellationToken::new();
        let cancel_after_exit = async {
            let [pid] = wait_for_pids(&root.path().join("escaped.pid")).await;
            let escaped = TestProcess(Some(pid));
            let [leader] = wait_for_pids(&root.path().join("leader.pid")).await;
            timeout(Duration::from_secs(2), async {
                while test_kill_process(leader) != Err(Errno::SRCH) {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("shell leader did not exit");
            let start = Instant::now();
            cancel.cancel();
            (escaped, start)
        };
        let (result, (_escaped, start)) =
            tokio::join!(prepared.execute(cancel.clone()), cancel_after_exit);
        assert!(matches!(result, Err(ToolError::Cancelled)));
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}
