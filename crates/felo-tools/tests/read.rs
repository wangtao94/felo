use std::{fs, path::Path};

use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_protocol::ToolOutput;
use felo_tools::ReadTool;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn prepare(root: &Path, args: Value) -> Result<PreparedToolCall, ToolError> {
    ReadTool
        .prepare(
            &ToolContext {
                workspace_root: root.into(),
                ..ToolContext::default()
            },
            args,
            CancellationToken::new(),
        )
        .await
}

async fn read(root: &Path, args: Value) -> Result<ToolOutput, ToolError> {
    prepare(root, args)
        .await?
        .execute(CancellationToken::new())
        .await
}

#[tokio::test]
async fn reads_small_text_with_anchors_and_no_phantom_final_line() {
    let root = tempfile::tempdir().unwrap();
    let contents = "abc\r\n\n  中文\nlast\n";
    fs::write(root.path().join("file.txt"), contents).unwrap();
    let prepared = prepare(root.path(), json!({"path":"file.txt"}))
        .await
        .unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), Some("file.txt"));
    let output = prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(
        output.content,
        "file.txt (lines 1-4)\n1:ba7|abc\n2:e3b|\n3:d95|  中文\n4:354|last"
    );
    assert!(!output.truncated);
    assert_eq!(output.original_bytes, Some(contents.len() as u64));
}

#[tokio::test]
async fn paginates_and_reports_offsets_past_eof() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "one\ntwo\nthree\nfour").unwrap();
    let page = read(root.path(), json!({"path":"file", "offset":2, "limit":2}))
        .await
        .unwrap();
    assert_eq!(
        page.content,
        "file (lines 2-3; continue with offset=4)\n2:3fc|two\n3:8b5|three"
    );
    assert!(page.truncated);
    let last = read(root.path(), json!({"path":"file", "offset":4}))
        .await
        .unwrap();
    assert_eq!(last.content, "file (lines 4-4)\n4:04e|four");
    assert!(last.truncated);
    let past = read(root.path(), json!({"path":"file", "offset":5}))
        .await
        .unwrap();
    assert_eq!(
        past.content,
        "file (offset=5 is past end of file, 4 total lines)"
    );
    assert!(past.truncated);
}

#[tokio::test]
async fn defaults_to_200_lines_and_clamps_to_500() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "x\n".repeat(501)).unwrap();
    let default = read(root.path(), json!({"path":"file"})).await.unwrap();
    assert_eq!(default.content.lines().count(), 201);
    assert!(default.content.contains("offset=201"));
    assert!(default.truncated);
    let clamped = read(root.path(), json!({"path":"file", "limit":1000}))
        .await
        .unwrap();
    assert_eq!(clamped.content.lines().count(), 501);
    assert!(clamped.content.contains("offset=501"));
    assert!(clamped.truncated);
}

#[tokio::test]
async fn reports_an_empty_file() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("empty"), "").unwrap();
    let output = read(root.path(), json!({"path":"empty", "offset":10}))
        .await
        .unwrap();
    assert_eq!(output.content, "empty (empty file, 0 lines)");
    assert_eq!(output.original_bytes, Some(0));
    assert!(!output.truncated);
}

#[tokio::test]
async fn output_budget_includes_header_and_continues_at_the_first_omitted_line() {
    let root = tempfile::tempdir().unwrap();
    let line = "x".repeat(2000);
    fs::write(root.path().join("file"), format!("{line}\n").repeat(17)).unwrap();
    let output = read(root.path(), json!({"path":"file"})).await.unwrap();
    assert!(output.content.len() <= 32 * 1024);
    assert_eq!(output.content.lines().count(), 17);
    assert!(
        output.content.starts_with(
            "file (lines 1-16; 32 KiB output limit reached, continue with offset=17)\n"
        )
    );
    assert!(output.truncated);
    let next = read(root.path(), json!({"path":"file", "offset":17}))
        .await
        .unwrap();
    assert_eq!(next.content, format!("file (lines 17-17)\n17:5c0|{line}"));
}

#[tokio::test]
async fn truncates_display_at_a_utf8_boundary_and_hashes_the_full_line() {
    let root = tempfile::tempdir().unwrap();
    let prefix = "界".repeat(666);
    let clean = format!("{prefix}😀{}", "x".repeat(32 * 1024));
    let contents = format!("{clean}\r\n");
    fs::write(root.path().join("file"), &contents).unwrap();
    let output = read(root.path(), json!({"path":"file"})).await.unwrap();
    assert_eq!(
        output.content,
        format!("file (lines 1-1)\n1:234|{prefix} [...truncated]")
    );
    assert!(output.truncated);
    assert_eq!(output.original_bytes, Some(contents.len() as u64));
}

#[tokio::test]
async fn rejects_binary_files_and_invalid_utf8_on_later_lines() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("binary"), b"text\nbin\0ary").unwrap();
    assert!(
        matches!(read(root.path(), json!({"path":"binary", "limit":1})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("binary"))
    );
    let mut late_nul = b"x".repeat(8 * 1024);
    late_nul.extend_from_slice(b"\nlate\0nul\n");
    fs::write(root.path().join("late-nul"), late_nul).unwrap();
    assert!(
        matches!(read(root.path(), json!({"path":"late-nul", "offset":2})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("binary") && message.contains("line 2"))
    );
    let mut contents = b"x".repeat(8 * 1024);
    contents.extend_from_slice(b"\n\xff\n");
    fs::write(root.path().join("invalid"), contents).unwrap();
    assert!(
        matches!(read(root.path(), json!({"path":"invalid", "offset":2})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("invalid UTF-8 at line 2"))
    );
    fs::write(
        root.path().join("huge-line"),
        vec![b'a'; 4 * 1024 * 1024 + 1],
    )
    .unwrap();
    assert!(
        matches!(read(root.path(), json!({"path":"huge-line"})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("line 1") && message.contains("exceeds"))
    );
}

#[tokio::test]
async fn rejects_directories_and_invalid_arguments_during_preparation() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "content").unwrap();
    assert!(matches!(prepare(root.path(), json!({"path":"."})).await,
        Err(ToolError::ExecutionFailed(message)) if message == "cannot read .: path is a directory; use glob to list files"));
    for args in [
        json!({"path":"file", "unknown":true}),
        json!({"path":"file", "offset":0}),
        json!({"path":"file", "limit":0}),
        json!({"offset":1}),
        json!(["file"]),
    ] {
        assert!(matches!(
            prepare(root.path(), args).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_a_device_during_preparation_and_after_replacing_a_regular_file() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("file");
    fs::write(&path, "content").unwrap();
    let prepared = prepare(root.path(), json!({"path":"file"})).await.unwrap();
    fs::remove_file(&path).unwrap();
    symlink("/dev/null", &path).unwrap();

    for result in [
        prepare(root.path(), json!({"path":"file"}))
            .await
            .map(|_| ()),
        prepared.execute(CancellationToken::new()).await.map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(ToolError::ExecutionFailed(message)) if message.contains("expected a regular file")
        ));
    }
}

#[tokio::test]
async fn uses_the_absolute_target_for_an_outside_read() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir(&root).unwrap();
    let outside = temp.path().join("outside");
    fs::write(&outside, "abc").unwrap();
    let real = outside.canonicalize().unwrap();
    let prepared = prepare(&root, json!({"path":"../outside"})).await.unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), real.to_str());
    assert_eq!(prepared.action(), &ToolAction::Read { path: real.clone() });
    let output = prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(
        output.content,
        format!("{} (lines 1-1)\n1:ba7|abc", real.display())
    );
}

#[tokio::test]
async fn observes_cancellation_in_preparation_and_blocking_execution() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "content").unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        ReadTool
            .prepare(
                &ToolContext {
                    workspace_root: root.path().into(),
                    ..ToolContext::default()
                },
                json!({}),
                cancel.clone()
            )
            .await,
        Err(ToolError::Cancelled)
    ));
    let prepared = prepare(root.path(), json!({"path":"file"})).await.unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
}

#[tokio::test]
async fn hashes_lines_independently_of_line_endings_and_preserves_whitespace() {
    let root = tempfile::tempdir().unwrap();
    for (contents, expected) in [
        ("abc\n", "1:ba7|abc"),
        ("abc\r\n", "1:ba7|abc"),
        ("abc", "1:ba7|abc"),
        ("\n", "1:e3b|"),
        ("  abc\n", "1:1e7|  abc"),
        ("  abc\r\n", "1:1e7|  abc"),
        ("abc\r", "1:e2a|abc\r"),
    ] {
        fs::write(root.path().join("file"), contents).unwrap();
        let output = read(root.path(), json!({"path":"file"})).await.unwrap();
        assert_eq!(output.content, format!("file (lines 1-1)\n{expected}"));
    }
    fs::write(
        root.path().join("file"),
        format!("\n{}abc", "\n".repeat(40)),
    )
    .unwrap();
    let output = read(root.path(), json!({"path":"file", "offset":42}))
        .await
        .unwrap();
    assert_eq!(output.content, "file (lines 42-42)\n42:ba7|abc");
}

#[tokio::test]
async fn resolves_relative_and_absolute_paths_with_canonical_actions_and_previews() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let inside = root.join("sub/file.txt");
    let outside = temp.path().join("outside.txt");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::write(&inside, "inside").unwrap();
    fs::write(&outside, "outside").unwrap();

    let real_inside = inside.canonicalize().unwrap();
    for raw in ["sub/./file.txt", inside.to_str().unwrap()] {
        let prepared = prepare(&root, json!({"path":raw})).await.unwrap();
        assert_eq!(
            prepared.action(),
            &ToolAction::Read {
                path: real_inside.clone()
            }
        );
        assert_eq!(
            prepared.preview().file_path.as_deref(),
            Some("sub/file.txt")
        );
    }

    let real_outside = outside.canonicalize().unwrap();
    for raw in ["../outside.txt", outside.to_str().unwrap()] {
        let prepared = prepare(&root, json!({"path":raw})).await.unwrap();
        assert_eq!(
            prepared.action(),
            &ToolAction::Read {
                path: real_outside.clone()
            }
        );
        assert_eq!(
            prepared.preview().file_path.as_deref(),
            real_outside.to_str()
        );
    }
}

#[tokio::test]
async fn rejects_invalid_paths_and_failed_canonicalization() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "text").unwrap();
    for raw in ["", " \t\n", "has\0nul"] {
        assert!(
            matches!(
                prepare(root.path(), json!({"path":raw})).await,
                Err(ToolError::InvalidArguments(_))
            ),
            "{raw:?}"
        );
    }
    assert!(matches!(
        prepare(&file, json!({"path":"file"})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("workspace must be a directory")
    ));
    let missing_workspace = root.path().join("missing");
    assert!(matches!(
        prepare(&missing_workspace, json!({"path":file})).await,
        Err(ToolError::ExecutionFailed(_))
    ));
    assert!(matches!(
        prepare(root.path(), json!({"path":"missing"})).await,
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_use_real_targets_for_read_actions_and_previews() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let inside = root.join("sub/inside.txt");
    let outside = temp.path().join("outside");
    let existing = outside.join("existing.txt");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(&inside, "inside").unwrap();
    fs::write(&existing, "outside").unwrap();
    symlink(&inside, root.join("inside-link")).unwrap();
    symlink(&outside, root.join("outside-link")).unwrap();

    let prepared = prepare(&root, json!({"path":"inside-link"})).await.unwrap();
    assert_eq!(
        prepared.action(),
        &ToolAction::Read {
            path: inside.canonicalize().unwrap()
        }
    );
    assert_eq!(
        prepared.preview().file_path.as_deref(),
        Some("sub/inside.txt")
    );
    let prepared = prepare(&root, json!({"path":"outside-link/existing.txt"}))
        .await
        .unwrap();
    let real = existing.canonicalize().unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), real.to_str());
    assert_eq!(prepared.action(), &ToolAction::Read { path: real });
}
