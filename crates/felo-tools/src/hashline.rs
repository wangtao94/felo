//! Formats line hashes for read results and parses line anchors for edits.

use felo_core::ToolError;
use sha2::{Digest, Sha256};

/// Content anchor made from a one-based line number and three hexadecimal digits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LineAnchor {
    pub(crate) line: usize,
    pub(crate) hash: String,
}

pub(crate) fn strip_line_ending(line: &str) -> &str {
    if let Some(line) = line.strip_suffix('\n') {
        return line.strip_suffix('\r').unwrap_or(line);
    }
    line
}

pub(crate) fn line_hash(line_without_eol: &[u8]) -> String {
    let digest = Sha256::digest(line_without_eol);
    format!("{:02x}{:x}", digest[0], digest[1] >> 4)
}

fn format_line(line_no: usize, line_without_eol: &str) -> String {
    let hash = line_hash(line_without_eol.as_bytes());
    format!("{line_no}:{hash}|{line_without_eol}")
}

pub(crate) fn parse_anchor(raw: &str) -> Result<LineAnchor, ToolError> {
    let invalid = || {
        ToolError::InvalidArguments(
            "expected a positive line number and 3 lowercase hex digits (line:hash)".into(),
        )
    };
    let (line, hash) = raw.split_once(':').ok_or_else(invalid)?;
    if !line.bytes().all(|byte| byte.is_ascii_digit())
        || hash.len() != 3
        || !hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid());
    }
    let line = line
        .parse()
        .ok()
        .filter(|&line| line >= 1)
        .ok_or_else(invalid)?;
    Ok(LineAnchor {
        line,
        hash: hash.into(),
    })
}

pub(crate) const MAX_LINE_DISPLAY_BYTES: usize = 2000;

pub(crate) fn format_display_line(line_no: usize, clean: &str, max_bytes: usize) -> (String, bool) {
    if clean.len() <= max_bytes {
        return (format_line(line_no, clean), false);
    }
    let end = clean.floor_char_boundary(max_bytes);
    // Hash the original line so display truncation leaves edit validation intact.
    let hash = line_hash(clean.as_bytes());
    (
        format!("{line_no}:{hash}|{} [...truncated]", &clean[..end]),
        true,
    )
}
