use std::{fs, path::Path};

use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError};
use felo_protocol::ToolOutput;
use felo_tools::{EditTool, ReadTool};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

async fn read_anchors(root: &Path, path: &str) -> Vec<String> {
    let prepared = ReadTool
        .prepare(
            &ToolContext {
                workspace_root: root.into(),
                ..ToolContext::default()
            },
            json!({"path": path, "limit": 500}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    execute(prepared)
        .await
        .unwrap()
        .content
        .lines()
        .skip(1)
        .map(|line| line.split_once('|').unwrap().0.to_owned())
        .collect()
}

async fn prepare(root: &Path, args: Value) -> Result<PreparedToolCall, ToolError> {
    EditTool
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

async fn prepare_edits(root: &Path, edits: Value) -> Result<PreparedToolCall, ToolError> {
    prepare(root, json!({"path": "file", "edits": edits})).await
}

async fn execute(prepared: PreparedToolCall) -> Result<ToolOutput, ToolError> {
    prepared.execute(CancellationToken::new()).await
}

#[tokio::test]
async fn applies_mixed_edits_against_original_lines_in_one_replacement() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let before = "one\ntwo\nthree\nfour\nfive\nsix\nseven\n";
    fs::write(&file, before).unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let prepared = prepare_edits(
        root.path(),
        json!([
            {"op": "insert_after", "anchor": anchors[1], "content": "after"},
            {"op": "replace", "start": anchors[3], "end": anchors[4], "content": "four-five"},
            {"op": "insert_before", "anchor": anchors[0], "content": "first"},
            {"op": "delete", "start": anchors[6]},
            {"op": "insert_before", "anchor": anchors[1], "content": "before"},
            {"op": "replace", "start": anchors[2], "content": "THREE"}
        ]),
    )
    .await
    .unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), before);
    assert_eq!(prepared.preview().file_path.as_deref(), Some("file"));
    assert_eq!(prepared.preview().cwd, None);
    assert_eq!(
        prepared.action(),
        &ToolAction::Modify {
            path: file.canonicalize().unwrap()
        }
    );
    let detail = prepared.preview().detail.as_deref().unwrap();
    assert!(detail.starts_with("--- a/file\n+++ b/file\n@@ "));
    assert!(detail.contains("-three\n-four\n-five\n+after\n+THREE\n+four-five\n"));

    let output = execute(prepared).await.unwrap();
    let after = "first\none\nbefore\ntwo\nafter\nTHREE\nfour-five\nsix\n";
    assert_eq!(fs::read_to_string(file).unwrap(), after);
    assert_eq!(output.original_bytes, Some(after.len() as u64));
    assert_eq!(output.content, "Edited file (+5/-4 lines, 8 total)");
    assert!(!output.truncated);
}

#[tokio::test]
async fn deletes_all_lines_without_leaving_a_newline() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "one\r\ntwo\r\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let prepared = prepare_edits(
        root.path(),
        json!([
            {"op": "delete", "start": anchors[0], "end": anchors[1]}
        ]),
    )
    .await
    .unwrap();
    let output = execute(prepared).await.unwrap();
    assert_eq!(fs::read(file).unwrap(), b"");
    assert_eq!(output.original_bytes, Some(0));
    assert_eq!(output.content, "Edited file (+0/-2 lines, 0 total)");
}

#[tokio::test]
async fn preserves_crlf_and_missing_final_newline_and_normalizes_content() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    for (final_eol, expected_eol) in [("", ""), ("\r\n", "\r\n")] {
        fs::write(&file, format!("one\r\ntwo\r\nthree{final_eol}")).unwrap();
        let anchors = read_anchors(root.path(), "file").await;
        let prepared = prepare_edits(
            root.path(),
            json!([
                {"op": "replace", "start": anchors[1], "content": ""},
                {"op": "insert_after", "anchor": anchors[2], "content": "four\r\nfive\n"}
            ]),
        )
        .await
        .unwrap();
        if final_eol.is_empty() {
            assert!(
                prepared
                    .preview()
                    .detail
                    .as_ref()
                    .unwrap()
                    .contains("\\ No newline at end of file")
            );
        }
        execute(prepared).await.unwrap();
        assert_eq!(
            fs::read_to_string(&file).unwrap(),
            format!("one\r\n\r\nthree\r\nfour\r\nfive{expected_eol}")
        );
    }
}

#[tokio::test]
async fn preserves_a_deliberate_extra_blank_line_in_content() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "one\ntwo\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let prepared = prepare_edits(
        root.path(),
        json!([
            {"op": "insert_before", "anchor": anchors[1], "content": "insert\n\n"}
        ]),
    )
    .await
    .unwrap();
    execute(prepared).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), "one\ninsert\n\ntwo\n");
}

#[tokio::test]
async fn preview_shows_three_lines_of_context_on_each_side() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "1\n2\n3\n4\n5\n6\n7\n8\n9\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let prepared = prepare_edits(
        root.path(),
        json!([
            {"op": "replace", "start": anchors[4], "content": "five"}
        ]),
    )
    .await
    .unwrap();
    assert_eq!(
        prepared.preview().detail.as_deref(),
        Some("--- a/file\n+++ b/file\n@@ -2,7 +2,7 @@\n 2\n 3\n 4\n-5\n+five\n 6\n 7\n 8\n")
    );
}

#[tokio::test]
async fn preview_caps_lines_and_utf8_bytes_with_full_diff_counts() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    for (before, after, marker, hit_line_cap) in [
        ("old\n".repeat(240), "new\n".repeat(250), "+250/-240", true),
        (
            "old\n".into(),
            format!("{}\n", "界😀".repeat(3000)),
            "+1/-1",
            false,
        ),
    ] {
        fs::write(&file, &before).unwrap();
        let anchors = read_anchors(root.path(), "file").await;
        let prepared = prepare_edits(root.path(), json!([
            {"op": "replace", "start": anchors[0], "end": anchors.last().unwrap(), "content": after}
        ])).await.unwrap();
        let detail = prepared.preview().detail.as_ref().unwrap();
        assert!(detail.starts_with("--- a/file\n+++ b/file\n"));
        assert!(detail.ends_with(&format!("... [diff truncated: {marker} lines total]")));
        assert!(detail.len() <= 16 * 1024);
        assert!(detail.lines().count() <= 200);
        if hit_line_cap {
            assert_eq!(detail.lines().count(), 200);
        } else {
            assert!(detail.len() >= 16 * 1024 - 4);
        }
        assert_eq!(fs::read_to_string(&file).unwrap(), before);
        let output = execute(prepared).await.unwrap();
        assert!(!output.truncated);
        assert_eq!(fs::read_to_string(&file).unwrap(), after);
    }
}

#[tokio::test]
async fn rejects_overlaps_shared_gaps_and_no_op() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let before = "one\ntwo\nthree\nfour\n";
    fs::write(&file, before).unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let one = &anchors[0];
    let two = &anchors[1];
    let three = &anchors[2];
    let four = &anchors[3];
    let replace = json!({"op": "replace", "start": two, "end": three, "content": "change"});
    let delete = json!({"op": "delete", "start": three, "end": four});
    let insert_before = json!({"op": "insert_before", "anchor": three, "content": "before"});
    let insert_after = json!({"op": "insert_after", "anchor": two, "content": "after"});
    for edits in [
        json!([delete, replace]),
        json!([insert_before, insert_before]),
        json!([insert_after, insert_after]),
        json!([replace, insert_before]),
        json!([insert_after, replace]),
        json!([delete, insert_before]),
        json!([delete, {"op": "insert_after", "anchor": four, "content": "after"}]),
        json!([insert_before, insert_after]),
        json!([{"op": "replace", "start": one, "content": "one\n"}]),
        json!([{"op": "delete", "start": two, "end": one}]),
    ] {
        assert!(
            matches!(
                prepare_edits(root.path(), edits.clone()).await,
                Err(ToolError::InvalidArguments(_))
            ),
            "{edits}"
        );
        assert_eq!(fs::read_to_string(&file).unwrap(), before);
    }
}

#[tokio::test]
async fn rejects_invalid_arguments_and_copied_hashline_prefixes() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "one").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let one = &anchors[0];
    for args in [
        json!([]),
        json!({"path": "file", "edits": [], "unknown": 1}),
        json!({"path": "file", "edits": []}),
        json!({"path": "", "edits": [{"op": "delete", "start": one}]}),
        json!({"path": "file", "edits": [{"op": "delete", "start": one, "content": "extra"}]}),
        json!({"path": "file", "edits": [{"op": "delete", "start": one, "end": "1:bad|text"}]}),
        json!({"path": "file", "edits": [{"op": "insert_after", "anchor": "0:abc", "content": "x"}]}),
        json!({"path": "file", "edits": [{"op": "insert_after", "anchor": one, "content": "x\0y"}]}),
        json!({"path": "file", "edits": [{"op": "insert_after", "anchor": one, "content": format!("first\n{one}|one")}]}),
    ] {
        assert!(
            matches!(
                prepare(root.path(), args.clone()).await,
                Err(ToolError::InvalidArguments(_))
            ),
            "{args}"
        );
    }
}

#[tokio::test]
async fn stale_and_out_of_range_anchors_report_current_state() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("file"), "one\ntwo\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let hash = &anchors[1];
    assert!(matches!(
        prepare_edits(root.path(), json!([{"op": "delete", "start": anchors[0], "end": "2:000"}])).await,
        Err(ToolError::OptimisticLockConflict(message))
            if message.contains("line 2 expected hash 000") && message.contains(&hash[2..])
    ));
    assert!(matches!(
        prepare_edits(root.path(), json!([{"op": "delete", "start": "3:abc"}])).await,
        Err(ToolError::OptimisticLockConflict(message))
            if message.contains("line 3 expected hash abc") && message.contains("2 lines")
    ));
}

#[tokio::test]
async fn external_changes_after_prepare_are_never_overwritten() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "one\noriginal second line\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let edit = json!([{"op": "replace", "start": anchors[0], "content": "replace"}]);
    let prepared = prepare_edits(root.path(), edit.clone()).await.unwrap();
    fs::write(&file, "one\nexternally modified second line\n").unwrap();
    assert!(matches!(
        execute(prepared).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
    assert_eq!(
        fs::read_to_string(&file).unwrap(),
        "one\nexternally modified second line\n"
    );

    let prepared = prepare_edits(root.path(), edit.clone()).await.unwrap();
    fs::remove_file(&file).unwrap();
    assert!(matches!(
        execute(prepared).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
    assert!(!file.exists());

    fs::write(&file, "one").unwrap();
    let prepared = prepare_edits(root.path(), edit).await.unwrap();
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    assert!(matches!(
        execute(prepared).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
    assert!(file.is_dir());
}

#[tokio::test]
async fn rejects_unsupported_targets_and_oversized_files() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let edit = json!([{"op": "delete", "start": "1:abc"}]);
    for (bytes, reason) in [
        (&b"text\0"[..], "binary"),
        (&b"text\n\xff"[..], "invalid UTF-8"),
        (&b""[..], "no lines to anchor"),
        (&vec![b'x'; 8 * 1024 * 1024 + 1][..], "exceeds 8 MiB"),
    ] {
        fs::write(&file, bytes).unwrap();
        assert!(
            matches!(
                prepare_edits(root.path(), edit.clone()).await,
                Err(ToolError::ExecutionFailed(message)) if message.contains(reason)
            ),
            "{reason}"
        );
    }
    fs::remove_file(&file).unwrap();
    assert!(matches!(
        prepare_edits(root.path(), edit.clone()).await,
        Err(ToolError::ExecutionFailed(_))
    ));
    fs::create_dir(&file).unwrap();
    assert!(matches!(
        prepare_edits(root.path(), edit).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("regular file")
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_a_special_file_and_preserves_executable_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let edit = json!([{"op": "replace", "start": "1:769", "content": "two"}]);
    assert!(matches!(
        prepare(root.path(), json!({"path": "/dev/null", "edits": edit})).await,
        Err(ToolError::ExecutionFailed(message)) if message.contains("regular file")
    ));
    fs::write(&file, "one\n").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let edit = json!([{"op": "replace", "start": anchors[0], "content": "two"}]);
    fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
    execute(prepare_edits(root.path(), edit).await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert_eq!(fs::read_to_string(file).unwrap(), "two\n");
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_redirected_ancestor_even_if_file_bytes_match() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let directory = root.join("dir");
    let outside = temp.path().join("outside");
    fs::create_dir_all(&directory).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(directory.join("file"), "one\n").unwrap();
    fs::write(outside.join("file"), "one\n").unwrap();
    let anchors = read_anchors(&root, "dir/file").await;
    let prepared = prepare(
        &root,
        json!({
            "path": "dir/file",
            "edits": [{"op": "replace", "start": anchors[0], "content": "two"}]
        }),
    )
    .await
    .unwrap();
    fs::rename(&directory, root.join("old")).unwrap();
    symlink(&outside, &directory).unwrap();
    assert!(matches!(
        execute(prepared).await,
        Err(ToolError::OptimisticLockConflict(_))
    ));
    assert_eq!(fs::read_to_string(outside.join("file")).unwrap(), "one\n");
    assert_eq!(fs::read_to_string(root.join("old/file")).unwrap(), "one\n");
}

#[tokio::test]
async fn outside_target_uses_absolute_action_and_display() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("workspace");
    let outside = temp.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::write(&outside, "one").unwrap();
    let path = outside.canonicalize().unwrap();
    let anchors = read_anchors(&root, "../outside").await;
    let prepared = prepare(
        &root,
        json!({
            "path": "../outside",
            "edits": [{"op": "replace", "start": anchors[0], "content": "two"}]
        }),
    )
    .await
    .unwrap();
    assert_eq!(prepared.preview().file_path.as_deref(), path.to_str());
    assert_eq!(prepared.action(), &ToolAction::Modify { path });
    execute(prepared).await.unwrap();
    assert_eq!(fs::read_to_string(outside).unwrap(), "two");
}

#[tokio::test]
async fn observes_cancellation_at_prepare_and_execute() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "one").unwrap();
    let anchors = read_anchors(root.path(), "file").await;
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        EditTool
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
    let prepared = prepare_edits(
        root.path(),
        json!([
            {"op": "replace", "start": anchors[0], "content": "two"}
        ]),
    )
    .await
    .unwrap();
    assert!(matches!(
        prepared.execute(cancel).await,
        Err(ToolError::Cancelled)
    ));
    assert_eq!(fs::read_to_string(file).unwrap(), "one");
}

#[tokio::test]
async fn accepts_only_complete_positive_line_anchors() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    let prefix = "filler\n".repeat(41);
    fs::write(&file, format!("{prefix}line 15893\n")).unwrap();

    for raw in [
        "0:abc",
        "1:AbC",
        "1:ab",
        "1:abcd",
        "1:abg",
        "1abc",
        "1:abc:text",
        " 1:abc",
        "1: abc",
        "1:abc ",
        "1:abc\n",
        "+1:abc",
        "-1:abc",
        ":abc",
        "99999999999999999999999999999999999:abc",
    ] {
        assert!(
            matches!(
                prepare_edits(root.path(), json!([{"op": "delete", "start": raw}])).await,
                Err(ToolError::InvalidArguments(_))
            ),
            "{raw:?}"
        );
    }

    let prepared = prepare_edits(root.path(), json!([{"op": "delete", "start": "42:0af"}]))
        .await
        .unwrap();
    execute(prepared).await.unwrap();
    assert_eq!(fs::read_to_string(file).unwrap(), prefix);
}
