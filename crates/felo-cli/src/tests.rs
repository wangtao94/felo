use felo::protocol::{ErrorInfo, TokenUsage};

use crate::render::{TerminalView, format_bytes, format_tokens, format_usage};

#[test]
fn error_code_escapes_terminal_controls() {
    // Provider errors have fixed codes, so the CLI cannot receive this code through a model.
    let mut out = Vec::new();
    let mut err = Vec::new();
    TerminalView::new(&mut out, &mut err, false)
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
