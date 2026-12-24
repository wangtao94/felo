//! Builds bounded approval previews with full counts of added and removed lines.

use std::fmt::{self, Write as _};

use similar::{DiffTag, TextDiff};

const MAX_LINES: usize = 200;
const MAX_BYTES: usize = 16 * 1024;

pub(crate) struct DiffPreview {
    pub text: String,
    pub added: usize,
    pub removed: usize,
    pub truncated: bool,
}

pub(crate) fn unified_diff(display_path: &str, before: &str, after: &str) -> DiffPreview {
    preview(&format!("a/{display_path}"), display_path, before, after)
}

pub(crate) fn create_diff(display_path: &str, content: &str) -> DiffPreview {
    preview("/dev/null", display_path, "", content)
}

fn preview(old_path: &str, display_path: &str, before: &str, after: &str) -> DiffPreview {
    let diff = TextDiff::from_lines(before, after);
    let (mut added, mut removed) = (0, 0);
    for op in diff.ops() {
        let (tag, old, new) = op.as_tag_tuple();
        if tag != DiffTag::Equal {
            added += new.len();
            removed += old.len();
        }
    }

    // Format into a bounded buffer to avoid materializing the entire diff for approval.
    let mut buffer = PreviewBuffer::default();
    let truncated = write!(
        buffer,
        "--- {old_path}\n+++ b/{display_path}\n{}",
        diff.unified_diff().context_radius(3)
    )
    .is_err();
    let mut text = buffer.text;
    if truncated {
        let marker = format!("... [diff truncated: +{added}/-{removed} lines total]");
        let line_end = text.match_indices('\n').nth(MAX_LINES - 2);
        let limit = line_end.map_or(text.len(), |(end, _)| end + 1);
        let limit = limit.min(MAX_BYTES - marker.len() - 1);
        text.truncate(text.floor_char_boundary(limit));
        if !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&marker);
    }
    DiffPreview {
        text,
        added,
        removed,
        truncated,
    }
}

#[derive(Default)]
struct PreviewBuffer {
    text: String,
    newlines: usize,
}

impl fmt::Write for PreviewBuffer {
    fn write_str(&mut self, chunk: &str) -> fmt::Result {
        for part in chunk.split_inclusive('\n') {
            if self.newlines == MAX_LINES {
                return Err(fmt::Error);
            }
            let remaining = MAX_BYTES - self.text.len();
            if part.len() > remaining {
                self.text
                    .push_str(&part[..part.floor_char_boundary(remaining)]);
                return Err(fmt::Error);
            }
            self.text.push_str(part);
            self.newlines += usize::from(part.ends_with('\n'));
        }
        Ok(())
    }
}
