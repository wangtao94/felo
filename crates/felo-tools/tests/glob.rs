use std::{fs, path::Path, time::Duration};

use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_protocol::ToolOutput;
use felo_tools::GlobTool;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn prepare(root: &Path, args: Value) -> Result<PreparedToolCall, ToolError> {
    GlobTool::new()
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

async fn glob(root: &Path, args: Value) -> ToolOutput {
    prepare(root, args)
        .await
        .unwrap()
        .execute(CancellationToken::new())
        .await
        .unwrap()
}

fn write(root: &Path, name: &str) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "").unwrap();
}

#[tokio::test]
async fn matches_relative_to_search_root_in_sorted_order() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    for name in [
        "z.rs",
        "src/z.rs",
        "src/a/inner.rs",
        "lib/new.rs",
        "src/a.txt",
    ] {
        write(root, name);
    }
    for (args, expected) in [
        (
            json!({"pattern":"./*.rs"}),
            ". (4 files)\nlib/new.rs\nsrc/a/inner.rs\nsrc/z.rs\nz.rs",
        ),
        (json!({"pattern":"src/*.rs"}), ". (1 files)\nsrc/z.rs"),
        (
            json!({"pattern":"src/**/*.rs"}),
            ". (2 files)\nsrc/a/inner.rs\nsrc/z.rs",
        ),
        (
            json!({"path":"src","pattern":"a/*.rs"}),
            "src (1 files)\nsrc/a/inner.rs",
        ),
        (
            json!({"pattern":"*.md"}),
            ". (0 files matched pattern '*.md')",
        ),
    ] {
        let output = glob(root, args).await;
        assert_eq!(output.content, expected);
        assert!(!output.truncated);
        assert_eq!(output.original_bytes, None);
    }
}

#[tokio::test]
async fn combines_ignore_rules_with_hidden_switch_and_git_exclusion() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    for name in [
        "visible.rs",
        "ignored.rs",
        "local.rs",
        ".hidden.rs",
        ".private/item.rs",
    ] {
        write(&root, name);
    }
    fs::write(temp.path().join(".gitignore"), "visible.rs\n").unwrap();
    fs::write(root.join(".gitignore"), "ignored.rs\n").unwrap();
    fs::write(root.join(".ignore"), "local.rs\n").unwrap();

    let output = glob(&root, json!({"pattern":"*.rs"})).await;
    assert_eq!(output.content, ". (1 files)\nvisible.rs");

    write(&root, ".git/private.rs");
    write(&root, "excluded.rs");
    write(&root, ".git/info/exclude");
    fs::write(root.join(".git/info/exclude"), "excluded.rs\n").unwrap();
    let output = glob(&root, json!({"pattern":"*.rs","hidden":true})).await;
    assert_eq!(
        output.content,
        ". (3 files)\n.hidden.rs\n.private/item.rs\nvisible.rs"
    );
    let output = glob(&root, json!({"pattern":"*.rs","path":".git","hidden":true})).await;
    assert_eq!(output.content, ".git (0 files matched pattern '*.rs')");
}

#[tokio::test]
async fn uses_absolute_paths_for_an_outside_directory() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir(&root).unwrap();
    let outside = temp.path().join("outside");
    write(&outside, "nested/file.rs");
    let real = outside.canonicalize().unwrap();
    let prepared = prepare(&root, json!({"path":"../outside","pattern":"*.rs"}))
        .await
        .unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), real.to_str());
    assert_eq!(prepared.action(), &ToolAction::Read { path: real.clone() });
    let output = prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(
        output.content,
        format!(
            "{} (1 files)\n{}",
            real.display(),
            real.join("nested/file.rs").display()
        )
    );
}

#[cfg(unix)]
#[tokio::test]
async fn skips_discovered_file_and_directory_symlinks() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    write(&root, "keep.rs");
    write(temp.path(), "outside/file.rs");
    symlink(
        temp.path().join("outside/file.rs"),
        root.join("file-link.rs"),
    )
    .unwrap();
    symlink(temp.path().join("outside"), root.join("dir-link")).unwrap();
    symlink(&root, root.join("loop")).unwrap();
    let output = glob(&root, json!({"pattern":"*.rs","hidden":true})).await;
    assert_eq!(output.content, ". (1 files)\nkeep.rs");
}

#[tokio::test]
async fn defaults_to_200_clamps_to_500_and_probes_for_an_extra_match() {
    let root = tempfile::tempdir().unwrap();
    for number in (0..500).rev() {
        write(root.path(), &format!("{number:03}.rs"));
    }
    let exact = glob(root.path(), json!({"pattern":"*.rs","limit":1000})).await;
    assert_eq!(exact.content.lines().count(), 501);
    assert!(!exact.truncated);
    write(root.path(), "500.rs");
    let clamped = glob(root.path(), json!({"pattern":"*.rs","limit":1000})).await;
    assert_eq!(clamped.content.lines().count(), 501);
    assert!(clamped.content.contains("match limit reached"));
    assert!(clamped.truncated);
    let default = glob(root.path(), json!({"pattern":"*.rs"})).await;
    assert_eq!(default.content.lines().count(), 201);
    assert_eq!(default.content.lines().last(), Some("199.rs"));
    assert!(default.truncated);
}

#[tokio::test]
async fn stops_at_the_byte_budget_including_the_header() {
    let root = tempfile::tempdir().unwrap();
    let prefix = "a".repeat(240);
    for number in 0..140 {
        write(root.path(), &format!("{prefix}{number:03}.rs"));
    }
    let output = glob(root.path(), json!({"pattern":"*.rs"})).await;
    assert!(output.truncated);
    assert!(output.content.contains("32 KiB output limit reached"));
    assert!(output.content.len() <= 32 * 1024);
    assert_eq!(output.content.lines().count(), 133);
    assert_eq!(
        output.content.lines().nth(1),
        Some(format!("{prefix}000.rs").as_str())
    );
    assert_eq!(
        output.content.lines().last(),
        Some(format!("{prefix}131.rs").as_str())
    );
}

#[tokio::test]
async fn rejects_invalid_arguments_and_unusable_roots() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "file");
    for args in [
        json!({"pattern":"*.rs","unknown":true}),
        json!({"pattern":"  "}),
        json!({"pattern":"./"}),
        json!({"pattern":"["}),
        json!({"pattern":"*.rs","limit":0}),
        json!({}),
        json!(["*.rs"]),
    ] {
        assert!(matches!(
            prepare(root.path(), args).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
    for path in ["file", "missing"] {
        assert!(matches!(
            prepare(root.path(), json!({"pattern":"*","path":path})).await,
            Err(ToolError::ExecutionFailed(_))
        ));
    }
    let prepared = prepare(root.path(), json!({"pattern":"*"})).await.unwrap();
    root.close().unwrap();
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[tokio::test]
async fn observes_prepare_cancellation_execution_cancellation_and_timeout() {
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "file.rs");
    let ctx = ToolContext {
        workspace_root: root.path().into(),
        ..ToolContext::default()
    };
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        GlobTool::default()
            .prepare(&ctx, json!({}), cancel.clone())
            .await,
        Err(ToolError::Cancelled)
    ));
    let args = json!({"pattern":"*.rs"});
    let prepared = prepare(root.path(), args.clone()).await.unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
    let prepared = GlobTool::with_timeout(Duration::ZERO)
        .prepare(&ctx, args, CancellationToken::new())
        .await
        .unwrap();
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::Timeout(_))
    ));
}
