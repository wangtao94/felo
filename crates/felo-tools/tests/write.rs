use std::{fs, path::Path};

use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_tools::WriteTool;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn prepare(root: &Path, args: Value) -> Result<PreparedToolCall, ToolError> {
    WriteTool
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

#[tokio::test]
async fn creates_text_and_empty_files_with_unified_previews() {
    let root = tempfile::tempdir().unwrap();
    for (path, content, diff) in [
        (
            "file",
            "one\ntwo\n",
            "--- /dev/null\n+++ b/file\n@@ -0,0 +1,2 @@\n+one\n+two\n",
        ),
        ("empty", "", "--- /dev/null\n+++ b/empty\n"),
    ] {
        let target = root.path().join(path);
        let prepared = prepare(root.path(), json!({"path": path, "content": content}))
            .await
            .unwrap();
        assert!(!target.exists());
        assert_eq!(prepared.preview().detail.as_deref(), Some(diff));
        assert_eq!(prepared.preview().file_path.as_deref(), Some(path));
        assert_eq!(prepared.preview().cwd, None);
        assert_eq!(
            prepared.action(),
            &ToolAction::Create {
                path: root.path().canonicalize().unwrap().join(path)
            }
        );
        if content.is_empty() {
            assert!(prepared.preview().summary.contains("+0/-0 lines"));
        }
        let output = prepared.execute(CancellationToken::new()).await.unwrap();
        assert_eq!(fs::read_to_string(target).unwrap(), content);
        assert_eq!(output.content, format!("Created {path}"));
        assert_eq!(output.original_bytes, Some(content.len() as u64));
        assert!(!output.truncated);
    }
}

#[tokio::test]
async fn previews_only_missing_parent_directories_and_creates_them_after_prepare() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("existing")).unwrap();
    let path = "existing/first/second/file";
    let prepared = prepare(
        root.path(),
        json!({"path": path, "content": "without newline"}),
    )
    .await
    .unwrap();
    assert!(
        prepared
            .preview()
            .summary
            .contains("create 2 parent directories")
    );
    assert_eq!(prepared.preview().file_path.as_deref(), Some(path));
    assert!(!root.path().join("existing/first").exists());
    prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(
        fs::read_to_string(root.path().join(path)).unwrap(),
        "without newline"
    );
}

#[tokio::test]
async fn preview_caps_lines_and_utf8_bytes_without_truncating_file() {
    let root = tempfile::tempdir().unwrap();
    for (path, content, count, hit_line_cap) in [
        ("many", "new\n".repeat(250), 250, true),
        ("wide", "界😀".repeat(3000), 1, false),
    ] {
        let prepared = prepare(root.path(), json!({"path": path, "content": content}))
            .await
            .unwrap();
        let diff = prepared.preview().detail.as_ref().unwrap();
        assert!(diff.starts_with(&format!("--- /dev/null\n+++ b/{path}\n")));
        assert!(diff.ends_with(&format!("... [diff truncated: +{count}/-0 lines total]")));
        assert!(diff.lines().count() <= 200);
        assert!(diff.len() <= 16 * 1024);
        if hit_line_cap {
            assert_eq!(diff.lines().count(), 200);
        } else {
            assert!(diff.len() >= 16 * 1024 - 4);
        }
        let output = prepared.execute(CancellationToken::new()).await.unwrap();
        assert!(!output.truncated);
        assert_eq!(fs::read_to_string(root.path().join(path)).unwrap(), content);
    }
}

#[tokio::test]
async fn exact_preview_line_budget_needs_no_truncation_marker() {
    let root = tempfile::tempdir().unwrap();
    let prepared = prepare(
        root.path(),
        json!({"path": "file", "content": "line\n".repeat(197)}),
    )
    .await
    .unwrap();
    let diff = prepared.preview().detail.as_ref().unwrap();
    assert_eq!(diff.lines().count(), 200);
    assert!(diff.ends_with("+line\n"));
}

#[tokio::test]
async fn rejects_existing_files_and_directories_during_prepare() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let directory = root.path().join("directory");
    fs::write(&file, "existing").unwrap();
    fs::create_dir(&directory).unwrap();
    for path in ["file", "directory"] {
        assert!(matches!(
            prepare(root.path(), json!({"path": path, "content": "new"})).await,
            Err(ToolError::ExecutionFailed(message)) if message.contains("already exists")
        ));
    }
    assert!(matches!(
        prepare(root.path(), json!({"path":"file/child", "content":"new"})).await,
        Err(ToolError::ExecutionFailed(_))
    ));
    assert_eq!(fs::read_to_string(file).unwrap(), "existing");
    assert!(directory.is_dir());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_an_existing_dangling_symlink() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("missing");
    let link = root.path().join("link");
    symlink(&target, &link).unwrap();
    assert!(matches!(
        prepare(root.path(), json!({"path": "link", "content": "new"})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("already exists")
    ));
    assert_eq!(fs::read_link(link).unwrap(), target);
    assert!(!target.exists());
}

#[tokio::test]
async fn external_creation_after_prepare_does_not_clobber_target() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("file");
    let prepared = prepare(root.path(), json!({"path": "file", "content": "new"}))
        .await
        .unwrap();
    fs::write(&target, "external").unwrap();
    assert!(matches!(
        prepared.execute(CancellationToken::new()).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
    assert_eq!(fs::read_to_string(target).unwrap(), "external");
}

#[tokio::test]
async fn concurrent_creates_leave_exactly_one_complete_file() {
    let root = tempfile::tempdir().unwrap();
    let path = "new/dir/file";
    let first = prepare(root.path(), json!({"path": path, "content": "first"}))
        .await
        .unwrap();
    let second = prepare(root.path(), json!({"path": path, "content": "second"}))
        .await
        .unwrap();
    let results = tokio::join!(
        first.execute(CancellationToken::new()),
        second.execute(CancellationToken::new())
    );
    let expected = match results {
        (Ok(_), Err(ToolError::OptimisticLockConflict(_))) => "first",
        (Err(ToolError::OptimisticLockConflict(_)), Ok(_)) => "second",
        other => panic!("expected one successful creation, got {other:?}"),
    };
    let target = root.path().join(path);
    assert_eq!(fs::read_to_string(&target).unwrap(), expected);
    assert_eq!(fs::read_dir(target.parent().unwrap()).unwrap().count(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_parent_redirection_before_creating_directories_or_files() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    for existed in [false, true] {
        let parent = if existed { "existing" } else { "missing" };
        if existed {
            fs::create_dir(root.join(parent)).unwrap();
        }
        let prepared = prepare(
            &root,
            json!({
                "path": format!("{parent}/nested/file"),
                "content": "new"
            }),
        )
        .await
        .unwrap();
        if existed {
            fs::rename(root.join(parent), root.join("old")).unwrap();
        }
        symlink(&outside, root.join(parent)).unwrap();
        assert!(matches!(
            prepared.execute(CancellationToken::new()).await,
            Err(ToolError::OptimisticLockConflict(_))
        ));
        assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn outside_target_uses_absolute_action_and_display() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir(&root).unwrap();
    let path = temp.path().canonicalize().unwrap().join("outside");
    let prepared = prepare(&root, json!({"path": "../outside", "content": "new"}))
        .await
        .unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), path.to_str());
    assert_eq!(
        prepared.action(),
        &ToolAction::Create { path: path.clone() }
    );
    prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(fs::read_to_string(path).unwrap(), "new");
}

#[tokio::test]
async fn validates_arguments_and_applies_size_limit_in_bytes() {
    let root = tempfile::tempdir().unwrap();
    for args in [
        json!([]),
        json!({"path": "file", "content": "", "unknown": 1}),
        json!({"path": "file"}),
        json!({"path": "", "content": ""}),
        json!({"path": "bad\0path", "content": ""}),
        json!({"path": " \t\n", "content": ""}),
        json!({"path": "file", "content": "bad\0text"}),
        json!({"path": "file", "content": "😀".repeat(2 * 1024 * 1024 + 1)}),
    ] {
        assert!(matches!(
            prepare(root.path(), args).await,
            Err(ToolError::InvalidArguments(_))
        ));
    }
    let content = "😀".repeat(2 * 1024 * 1024);
    let prepared = prepare(root.path(), json!({"path": "file", "content": content}))
        .await
        .unwrap();
    let output = prepared.execute(CancellationToken::new()).await.unwrap();
    assert_eq!(output.original_bytes, Some(8 * 1024 * 1024));
    assert_eq!(
        fs::read_to_string(root.path().join("file")).unwrap(),
        content
    );
}

#[tokio::test]
async fn observes_cancellation_at_prepare_and_execute() {
    let root = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        WriteTool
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
    let prepared = prepare(
        root.path(),
        json!({"path": "nested/file", "content": "new"}),
    )
    .await
    .unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
    assert!(!root.path().join("nested").exists());
}

#[tokio::test]
async fn resolves_missing_parents_inside_and_outside_the_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    fs::create_dir(&root).unwrap();

    let inside = root.canonicalize().unwrap().join("nested/parent/new.txt");
    let outside = temp.path().canonicalize().unwrap().join("missing/new.txt");
    for (raw, path, display) in [
        ("nested/parent/new.txt", &inside, "nested/parent/new.txt"),
        ("../missing/new.txt", &outside, outside.to_str().unwrap()),
    ] {
        let prepared = prepare(&root, json!({"path":raw, "content":""}))
            .await
            .unwrap();
        assert_eq!(prepared.preview().file_path.as_deref(), Some(display));
        assert_eq!(
            prepared.action(),
            &ToolAction::Create { path: path.clone() }
        );
    }
}

#[tokio::test]
async fn accepts_dot_segments_but_rejects_parent_traversal_through_a_missing_dir() {
    let root = tempfile::tempdir().unwrap();
    let prepared = prepare(root.path(), json!({"path":"./sub/./new.txt", "content":""}))
        .await
        .unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), Some("sub/new.txt"));
    assert_eq!(
        prepared.action(),
        &ToolAction::Create {
            path: root.path().canonicalize().unwrap().join("sub/new.txt")
        }
    );
    assert!(matches!(
        prepare(
            root.path(),
            json!({"path":"missing/../new.txt", "content":""})
        )
        .await,
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn follows_symlink_ancestors_before_parent_traversal() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    let nested = outside.join("nested");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(&nested).unwrap();
    let file = root.join("file");
    fs::write(&file, "text").unwrap();
    symlink(&nested, root.join("nested-link")).unwrap();
    symlink(&file, root.join("file-link")).unwrap();

    let prepared = prepare(
        &root,
        json!({"path":"nested-link/../new.txt", "content":""}),
    )
    .await
    .unwrap();
    let path = outside.canonicalize().unwrap().join("new.txt");
    assert_eq!(prepared.preview().file_path.as_deref(), path.to_str());
    assert_eq!(prepared.action(), &ToolAction::Create { path });
    assert!(matches!(
        prepare(&root, json!({"path":"file-link/child", "content":""})).await,
        Err(ToolError::ExecutionFailed(_))
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_use_real_create_targets_and_reserve_existing_paths() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("existing.txt"), "outside").unwrap();
    symlink(&outside, root.join("outside-link")).unwrap();
    symlink(outside.join("missing"), outside.join("dangling")).unwrap();
    symlink(outside.join("missing"), root.join("dangling")).unwrap();

    let prepared = prepare(
        &root,
        json!({"path":"outside-link/new-dir/new.txt", "content":""}),
    )
    .await
    .unwrap();
    let path = outside.canonicalize().unwrap().join("new-dir/new.txt");
    assert_eq!(prepared.preview().file_path.as_deref(), path.to_str());
    assert_eq!(prepared.action(), &ToolAction::Create { path });
    for raw in [
        "dangling",
        "dangling/child",
        "outside-link/existing.txt",
        "outside-link/dangling",
    ] {
        assert!(
            matches!(
                prepare(&root, json!({"path":raw, "content":""})).await,
                Err(ToolError::ExecutionFailed(_))
            ),
            "{raw}"
        );
    }
}
