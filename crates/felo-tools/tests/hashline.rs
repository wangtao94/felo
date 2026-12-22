use felo_core::ToolError;
use felo_tools::hashline::{LineAnchor, format_line, line_hash, parse_anchor, strip_line_ending};

#[test]
fn line_hash_ignores_lf_and_crlf_but_preserves_indentation() {
    for line in ["abc\n", "abc\r\n", "abc"] {
        assert_eq!(line_hash(strip_line_ending(line).as_bytes()), "ba7");
    }
    assert_ne!(line_hash(b"  abc"), line_hash(b"abc"));
    assert_eq!(strip_line_ending("abc\r"), "abc\r");
    assert_eq!(format_line(42, "abc"), "42:ba7|abc");
    assert_eq!(format_line(1, ""), "1:e3b|");
}

#[test]
fn parses_only_complete_positive_line_anchors() {
    assert_eq!(
        parse_anchor("42:0af").unwrap(),
        LineAnchor {
            line: 42,
            hash: "0af".into()
        }
    );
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
            matches!(parse_anchor(raw), Err(ToolError::InvalidArguments(_))),
            "{raw:?}"
        );
    }
}
