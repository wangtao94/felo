use felo::protocol::{ApprovalRequest, ErrorInfo, TokenUsage, ToolPreview, TurnOutcome};

use crate::render::{TerminalView, format_bytes, format_tokens, format_usage};

#[test]
fn error_code_escapes_terminal_controls() {
    // Provider errors have fixed codes, so the CLI cannot receive this code through a model.
    let mut out = Vec::new();
    let mut err = Vec::new();
    TerminalView::new(&mut out, &mut err, false, false)
        .error(&ErrorInfo {
            code: "broken\x1b[2K".into(),
            message: "failed".into(),
            recoverable: false,
            params: Default::default(),
        })
        .unwrap();
    assert!(out.is_empty());
    assert_eq!(
        String::from_utf8(err).unwrap(),
        "[broken\\u{1b}[2K] failed\n"
    );
}

#[test]
fn approval_diff_and_prompts_follow_color_setting() {
    let request = ApprovalRequest {
        approval_id: "approval".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        tool_call_id: "call".into(),
        tool_name: "edit".into(),
        preview: ToolPreview {
            summary: "Edit file".into(),
            detail: Some("--- old\n+++ new\n@@ -1 +1 @@\n-old\n+new\n context".into()),
            file_path: None,
            cwd: None,
        },
    };
    for color in [true, false] {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut view = TerminalView::new(&mut out, &mut err, true, color);
        view.show_approval(&request).unwrap();
        view.close_approval_prompt().unwrap();
        view.prompt_deny_reason().unwrap();
        let expected = if color {
            concat!(
                "\x1b[1;33m? [edit]\x1b[0m Edit file\n",
                "│ \x1b[2m--- old\x1b[0m\n│ \x1b[2m+++ new\x1b[0m\n",
                "│ \x1b[36m@@ -1 +1 @@\x1b[0m\n",
                "│ \x1b[31m-old\x1b[0m\n│ \x1b[32m+new\x1b[0m\n│  context\n",
                "│ \x1b[33mApprove? [y/n]: \x1b[0m\n│ \x1b[33mReason (optional): \x1b[0m",
            )
        } else {
            concat!(
                "? [edit] Edit file\n│ --- old\n│ +++ new\n│ @@ -1 +1 @@\n",
                "│ -old\n│ +new\n│  context\n│ Approve? [y/n]: \n│ Reason (optional): ",
            )
        };
        assert_eq!(String::from_utf8(out).unwrap(), expected);
        assert!(err.is_empty());
    }
}

#[test]
fn styles_error_code_on_stderr_and_failed_status_on_stdout() {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut view = TerminalView::new(&mut out, &mut err, true, true);
    view.error(&ErrorInfo {
        code: "broken\x1b[2K".into(),
        message: "failed".into(),
        recoverable: false,
        params: Default::default(),
    })
    .unwrap();
    let usage = TokenUsage::default();
    view.finish_turn(TurnOutcome::Failed, &usage, &usage, false)
        .unwrap();
    assert_eq!(err, b"\x1b[31m[broken\\u{1b}[2K]\x1b[0m failed\n");
    assert_eq!(out, b"\x1b[31m[Failed]\x1b[0m tokens: 0 in, 0 out\n");
}

#[test]
fn formats_bytes_and_tokens_with_compact_units() {
    assert_eq!(format_bytes(0), "0 B");
    assert_eq!(format_bytes(1023), "1023 B");
    assert_eq!(format_bytes(1024), "1 KiB");
    assert_eq!(format_bytes(1978), "1.9 KiB");
    assert_eq!(format_bytes(1024 * 1024 - 1), "1 MiB");
    assert_eq!(format_bytes(5 * 1024 * 1024 / 2), "2.5 MiB");
    assert_eq!(format_bytes(1024 * 1024 * 1024), "1 GiB");

    assert_eq!(format_tokens(0), "0");
    assert_eq!(format_tokens(999), "999");
    assert_eq!(format_tokens(1_000), "1k");
    assert_eq!(format_tokens(1_420), "1.4k");
    assert_eq!(format_tokens(999_950), "1M");
    assert_eq!(format_tokens(2_500_000), "2.5M");
    assert_eq!(format_tokens(1_500_000_000), "1.5B");

    assert_eq!(
        format_usage(&TokenUsage {
            input_tokens: 12_450,
            output_tokens: 850,
            cache_read_tokens: Some(9_800),
            cache_write_tokens: Some(1_200),
        }),
        "12.5k in (cache: 9.8k read, 1.2k write), 850 out"
    );
}
