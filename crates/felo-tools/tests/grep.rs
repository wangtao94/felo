use std::{fs, path::Path, time::Duration};

use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_protocol::ToolOutput;
use felo_tools::GrepTool;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn prepare(root: &Path, args: Value) -> Result<PreparedToolCall, ToolError> {
    GrepTool::new()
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

async fn grep(root: &Path, args: Value) -> ToolOutput {
    prepare(root, args)
        .await
        .unwrap()
        .execute(CancellationToken::new())
        .await
        .unwrap()
}

fn write(root: &Path, name: &str, content: impl AsRef<[u8]>) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn hit(path: &str, line: usize, hashline: &str) -> String {
    format!("{path}:{line}:{hashline}")
}

#[tokio::test]
async fn outputs_sorted_file_paths_and_read_compatible_anchors() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "z.txt", "miss\nneedle needle");
    write(root.path(), "a/n.txt", "needle 界\r\nmiss\nneedle\n");
    let output = grep(root.path(), json!({"pattern":"needle"})).await;
    assert_eq!(
        output.content,
        [
            ". (3 matches)".into(),
            hit("a/n.txt", 1, "6b3|needle 界"),
            hit("a/n.txt", 3, "098|needle"),
            hit("z.txt", 2, "a48|needle needle")
        ]
        .join("\n")
    );
    assert!(!output.truncated);
    assert_eq!(output.original_bytes, None);

    let output = grep(root.path(), json!({"pattern":"needle","path":"z.txt"})).await;
    assert_eq!(
        output.content,
        format!(
            "z.txt (1 matches)\n{}",
            hit("z.txt", 2, "a48|needle needle")
        )
    );
    let empty = grep(root.path(), json!({"pattern":"missing","path":"z.txt"})).await;
    assert_eq!(empty.content, "z.txt (0 matches for 'missing')");
    assert!(!empty.truncated);
}

#[tokio::test]
async fn combines_ignore_rules_with_hidden_switch_and_git_exclusion() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    for name in [
        "visible.txt",
        "ignored.txt",
        "local.txt",
        ".hidden.txt",
        ".private/item.txt",
    ] {
        write(&root, name, "needle");
    }
    write(temp.path(), ".gitignore", "visible.txt\n");
    write(&root, ".gitignore", "ignored.txt\n");
    write(&root, ".ignore", "local.txt\n");

    let output = grep(&root, json!({"pattern":"needle","glob":"*.txt"})).await;
    assert_eq!(
        output.content,
        format!(". (1 matches)\n{}", hit("visible.txt", 1, "098|needle"))
    );

    write(&root, ".git/private.txt", "needle");
    write(&root, "excluded.txt", "needle");
    write(&root, ".git/info/exclude", "excluded.txt\n");
    let output = grep(
        &root,
        json!({"pattern":"needle","glob":"*.txt","hidden":true}),
    )
    .await;
    assert_eq!(
        output.content,
        [
            ". (3 matches)".into(),
            hit(".hidden.txt", 1, "098|needle"),
            hit(".private/item.txt", 1, "098|needle"),
            hit("visible.txt", 1, "098|needle")
        ]
        .join("\n")
    );
    let output = grep(
        &root,
        json!({"pattern":"needle","path":".git/private.txt","hidden":true}),
    )
    .await;
    assert_eq!(output.content, ".git/private.txt (0 matches for 'needle')");
}

#[tokio::test]
async fn applies_positive_and_negative_globs_to_files_and_directories() {
    let root = tempfile::tempdir().unwrap();
    for name in ["src/a.rs", "src/b.txt", "src/nested/c.rs"] {
        write(root.path(), name, "needle");
    }
    for (args, expected) in [
        (
            json!({"pattern":"needle","glob":"src/*.rs"}),
            vec!["src/a.rs"],
        ),
        (
            json!({"pattern":"needle","glob":"*.rs"}),
            vec!["src/a.rs", "src/nested/c.rs"],
        ),
        (
            json!({"pattern":"needle","glob":"!*.rs"}),
            vec!["src/b.txt"],
        ),
        (
            json!({"pattern":"needle","glob":"!src/nested/"}),
            vec!["src/a.rs", "src/b.txt"],
        ),
        (
            json!({"pattern":"needle","path":"src/a.rs","glob":"/a.rs"}),
            vec!["src/a.rs"],
        ),
        (
            json!({"pattern":"needle","path":"src/a.rs","glob":"!*.txt"}),
            vec!["src/a.rs"],
        ),
        (
            json!({"pattern":"needle","path":"src/a.rs","glob":"*.txt"}),
            vec![],
        ),
        (
            json!({"pattern":"needle","path":"src/a.rs","glob":"!*.rs"}),
            vec![],
        ),
    ] {
        let output = grep(root.path(), args).await;
        let expected: Vec<_> = expected
            .into_iter()
            .map(|path| hit(path, 1, "098|needle"))
            .collect();
        assert_eq!(output.content.lines().skip(1).collect::<Vec<_>>(), expected);
        assert!(!output.truncated);
    }
}

#[tokio::test]
async fn applies_ignore_case_before_smart_case() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "file", "needle\nNEEDLE\n");
    for (args, expected) in [
        (
            json!({"pattern":"NEEDLE"}),
            vec![hit("file", 2, "2c9|NEEDLE")],
        ),
        (
            json!({"pattern":"NEEDLE","ignore_case":true}),
            vec![hit("file", 1, "098|needle"), hit("file", 2, "2c9|NEEDLE")],
        ),
        (
            json!({"pattern":"NEEDLE","smart_case":true}),
            vec![hit("file", 2, "2c9|NEEDLE")],
        ),
        (
            json!({"pattern":"needle","smart_case":true}),
            vec![hit("file", 1, "098|needle"), hit("file", 2, "2c9|NEEDLE")],
        ),
        (
            json!({"pattern":"NEEDLE","smart_case":true,"ignore_case":true}),
            vec![hit("file", 1, "098|needle"), hit("file", 2, "2c9|NEEDLE")],
        ),
    ] {
        let output = grep(root.path(), args).await;
        assert_eq!(output.content.lines().skip(1).collect::<Vec<_>>(), expected);
    }
}

#[tokio::test]
async fn skips_binary_data_and_invalid_utf8_and_preserves_utf8_bom_in_the_anchor() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "binary", b"needle\n\0needle");
    write(root.path(), "utf16", b"\xff\xfen\0e\0e\0d\0l\0e\0");
    write(root.path(), "mixed", b"needle \xff\nneedle\n");
    write(root.path(), "bom", "\u{feff}needle");
    let output = grep(root.path(), json!({"pattern":"needle"})).await;
    assert_eq!(
        output.content,
        [
            ". (2 matches)".into(),
            hit("bom", 1, "935|\u{feff}needle"),
            hit("mixed", 2, "098|needle")
        ]
        .join("\n")
    );
    assert!(!output.truncated);
}

#[tokio::test]
async fn truncates_only_at_a_utf8_boundary_and_hashes_the_unshortened_line() {
    let root = tempfile::tempdir().unwrap();
    let prefix = "界".repeat(666);
    let line = format!("{prefix}😀needle");
    write(root.path(), "file", format!("{line}\r\n"));
    let output = grep(root.path(), json!({"pattern":"needle","path":"file"})).await;
    assert_eq!(
        output.content,
        format!("file (1 matches)\nfile:1:a9e|{prefix} [...truncated]")
    );
    assert!(output.truncated);
    assert_eq!(output.original_bytes, None);
}

#[tokio::test]
async fn uses_absolute_paths_for_outside_searches() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir(&root).unwrap();
    write(temp.path(), "outside/file", "needle");
    let outside = temp.path().join("outside").canonicalize().unwrap();
    let file = outside.join("file");
    for (path, real) in [
        ("../outside", outside.as_path()),
        ("../outside/file", file.as_path()),
    ] {
        let prepared = prepare(&root, json!({"path":path,"pattern":"needle"}))
            .await
            .unwrap();
        assert_eq!(prepared.preview().file_path.as_deref(), real.to_str());
        assert_eq!(
            prepared.action(),
            &ToolAction::Read {
                path: real.to_path_buf()
            }
        );
        let output = prepared.execute(CancellationToken::new()).await.unwrap();
        assert_eq!(
            output.content,
            format!(
                "{} (1 matches)\n{}",
                real.display(),
                hit(file.to_str().unwrap(), 1, "098|needle")
            )
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn skips_discovered_symlinks_and_uses_the_real_target_for_an_explicit_path() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    write(&root, "keep", "needle");
    write(temp.path(), "outside/file", "needle");
    let outside = temp.path().join("outside").canonicalize().unwrap();
    symlink(outside.join("file"), root.join("file-link")).unwrap();
    symlink(&outside, root.join("dir-link")).unwrap();
    symlink(&root, root.join("loop")).unwrap();
    let output = grep(&root, json!({"pattern":"needle","hidden":true})).await;
    assert_eq!(
        output.content,
        format!(". (1 matches)\n{}", hit("keep", 1, "098|needle"))
    );

    let prepared = prepare(&root, json!({"pattern":"needle","path":"file-link"}))
        .await
        .unwrap();
    let real = outside.join("file");
    assert_eq!(prepared.preview().file_path.as_deref(), real.to_str());
    assert_eq!(prepared.action(), &ToolAction::Read { path: real });
}

#[tokio::test]
async fn defaults_to_100_clamps_to_500_and_probes_across_files() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "a", "x\n".repeat(500));
    write(root.path(), "b", b"x\xff\n");
    let exact = grep(root.path(), json!({"pattern":"x","limit":1000})).await;
    assert_eq!(exact.content.lines().count(), 501);
    assert!(!exact.truncated);
    write(root.path(), "b", "x");
    let clamped = grep(root.path(), json!({"pattern":"x","limit":1000})).await;
    assert_eq!(clamped.content.lines().count(), 501);
    assert!(clamped.content.contains("match limit reached"));
    assert!(clamped.truncated);
    let default = grep(root.path(), json!({"pattern":"x"})).await;
    assert_eq!(default.content.lines().count(), 101);
    assert_eq!(
        default.content.lines().last(),
        Some(hit("a", 100, "2d7|x").as_str())
    );
    assert!(default.truncated);
}

#[tokio::test]
async fn stops_at_the_byte_budget_including_the_header() {
    let root = tempfile::tempdir().unwrap();
    let line = "x".repeat(2000);
    write(root.path(), "file", format!("{line}\n").repeat(17));
    let output = grep(root.path(), json!({"pattern":"x","path":"file"})).await;
    assert!(output.truncated);
    assert!(output.content.contains("32 KiB output limit reached"));
    assert!(output.content.len() <= 32 * 1024);
    assert_eq!(output.content.lines().count(), 17);
    assert_eq!(
        output.content.lines().last(),
        Some(format!("file:16:5c0|{line}").as_str())
    );
}

#[tokio::test]
async fn rejects_invalid_arguments_and_unusable_roots() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "file", "needle");
    for args in [
        json!({"pattern":"needle","unknown":true}),
        json!({"pattern":""}),
        json!({"pattern":"["}),
        json!({"pattern":"needle","glob":"["}),
        json!({"pattern":"needle","glob":""}),
        json!({"pattern":"needle","limit":0}),
        json!({}),
        json!(["needle"]),
    ] {
        assert!(matches!(
            prepare(root.path(), args).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
    assert!(matches!(
        prepare(root.path(), json!({"pattern":"needle","path":"missing"})).await,
        Err(ToolError::ExecutionFailed(_))
    ));
    let prepared = prepare(root.path(), json!({"pattern":"needle","path":"file"}))
        .await
        .unwrap();
    fs::remove_file(root.path().join("file")).unwrap();
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[tokio::test]
async fn observes_prepare_cancellation_execution_cancellation_and_timeout() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "file", "needle");
    let ctx = ToolContext {
        workspace_root: root.path().into(),
        ..ToolContext::default()
    };
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        GrepTool::default()
            .prepare(&ctx, json!({}), cancel.clone())
            .await,
        Err(ToolError::Cancelled)
    ));
    let args = json!({"pattern":"needle"});
    let prepared = prepare(root.path(), args.clone()).await.unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
    let prepared = GrepTool::with_timeout(Duration::ZERO)
        .prepare(&ctx, args, CancellationToken::new())
        .await
        .unwrap();
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::Timeout(_))
    ));
}
