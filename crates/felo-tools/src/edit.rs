//! Binds line anchors to the file snapshot used for approval, then replaces the file atomically.

use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read as _, Write as _},
    ops::Range,
};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError, ToolSpec};
use felo_protocol::{ToolOutput, ToolPreview};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

use crate::{
    MAX_FILE_BYTES,
    diff::unified_diff,
    hashline::{LineAnchor, line_hash, parse_anchor, strip_line_ending},
    path::{ResolvedPath, path_error, resolve_existing, verify_directory},
    search::check_cancel,
};

pub struct EditTool;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    path: String,
    edits: Vec<EditOp>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum EditOp {
    Replace {
        start: String,
        end: Option<String>,
        content: String,
    },
    InsertBefore {
        anchor: String,
        content: String,
    },
    InsertAfter {
        anchor: String,
        content: String,
    },
    Delete {
        start: String,
        end: Option<String>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Position {
    Before,
    Range,
    After,
}

struct Edit {
    position: Position,
    start: LineAnchor,
    end: Option<LineAnchor>,
    content: Option<String>,
}

impl Edit {
    fn parse(op: EditOp) -> Result<Self, ToolError> {
        let (position, start, end, content) = match op {
            EditOp::Replace {
                start,
                end,
                content,
            } => (Position::Range, start, end, Some(content)),
            EditOp::InsertBefore { anchor, content } => {
                (Position::Before, anchor, None, Some(content))
            }
            EditOp::InsertAfter { anchor, content } => {
                (Position::After, anchor, None, Some(content))
            }
            EditOp::Delete { start, end } => (Position::Range, start, end, None),
        };
        if let Some(text) = &content {
            if text.contains('\0') {
                return Err(ToolError::InvalidArguments(
                    "content must contain no NUL bytes".into(),
                ));
            }
            if text.lines().any(|line| {
                line.split_once('|')
                    .is_some_and(|(prefix, _)| parse_anchor(prefix).is_ok())
            }) {
                return Err(ToolError::InvalidArguments(
                    "content must omit {line}:{hash}| prefixes".into(),
                ));
            }
        }
        let start = parse_anchor(&start)?;
        let end = end.as_deref().map(parse_anchor).transpose()?;
        if end.as_ref().is_some_and(|end| end.line < start.line) {
            return Err(ToolError::InvalidArguments(
                "end line precedes start line".into(),
            ));
        }
        Ok(Self {
            position,
            start,
            end,
            content,
        })
    }

    fn end_line(&self) -> usize {
        self.end.as_ref().map_or(self.start.line, |end| end.line)
    }

    fn span(&self) -> Range<usize> {
        let line = self.start.line;
        match self.position {
            Position::Before => line - 1..line - 1,
            Position::Range => line - 1..self.end_line(),
            Position::After => line..line,
        }
    }

    fn conflicts_with_next(&self, next: &Self) -> bool {
        let end = self.end_line();
        let start = next.start.line;
        if end >= start {
            return (self.position, next.position) != (Position::Before, Position::After);
        }
        (self.position, next.position) == (Position::After, Position::Before) && start - end == 1
    }
}

#[async_trait]
impl Tool for EditTool {
    fn spec(&self) -> ToolSpec {
        let anchor =
            json!({"type": "string", "description": "An anchor from read or grep: {line}:{hash}."});
        let end = json!({"type": ["string", "null"], "description": "Inclusive end anchor; omit for a single line."});
        let content =
            json!({"type": "string", "description": "Raw text without {line}:{hash}| prefixes."});
        ToolSpec {
            name: "edit".into(),
            description: "Atomically apply one or more edits using {line}:{hash} anchors from read or grep. Never include {line}:{hash}| prefixes in content.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "edits": {"type": "array", "minItems": 1, "items": {"oneOf": [
                        {"type": "object", "properties": {
                            "op": {"const": "replace"}, "start": anchor, "end": end, "content": content
                        }, "required": ["op", "start", "content"], "additionalProperties": false},
                        {"type": "object", "properties": {
                            "op": {"const": "insert_before"}, "anchor": anchor, "content": content
                        }, "required": ["op", "anchor", "content"], "additionalProperties": false},
                        {"type": "object", "properties": {
                            "op": {"const": "insert_after"}, "anchor": anchor, "content": content
                        }, "required": ["op", "anchor", "content"], "additionalProperties": false},
                        {"type": "object", "properties": {
                            "op": {"const": "delete"}, "start": anchor, "end": end
                        }, "required": ["op", "start"], "additionalProperties": false}
                    ]}}
                },
                "required": ["path", "edits"],
                "additionalProperties": false
            }),
        }
    }

    async fn prepare(
        &self,
        ctx: &ToolContext,
        args: Value,
        cancel: CancellationToken,
    ) -> Result<PreparedToolCall, ToolError> {
        check_cancel(&cancel)?;
        if !args.is_object() {
            return Err(ToolError::InvalidArguments(
                "edit expects a JSON object".into(),
            ));
        }
        let args: EditArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        if args.edits.is_empty() {
            return Err(ToolError::InvalidArguments(
                "edits must not be empty".into(),
            ));
        }
        let edits = args
            .edits
            .into_iter()
            .map(Edit::parse)
            .collect::<Result<Vec<_>, _>>()?;
        let root = ctx.workspace_root.clone();
        tokio::task::spawn_blocking(move || {
            check_cancel(&cancel)?;
            prepare_edit(resolve_existing(&root, &args.path)?, edits, &cancel)
        })
        .await
        .map_err(|error| {
            ToolError::ExecutionFailed(format!("edit preparation task failed: {error}"))
        })?
    }
}

fn prepare_edit(
    resolved: ResolvedPath,
    mut edits: Vec<Edit>,
    cancel: &CancellationToken,
) -> Result<PreparedToolCall, ToolError> {
    let target = resolved.absolute();
    let metadata = fs::symlink_metadata(target).map_err(|error| path_error(target, error))?;
    if !metadata.is_file() {
        return Err(path_error(target, "expected a regular file"));
    }
    let raw = read_bounded(File::open(target).map_err(|error| path_error(target, error))?)
        .map_err(|error| path_error(target, error))?;
    if raw.len() > MAX_FILE_BYTES {
        return Err(path_error(target, "file exceeds 8 MiB"));
    }
    if raw.contains(&0) {
        return Err(path_error(target, "binary file contains NUL bytes"));
    }
    let before = std::str::from_utf8(&raw)
        .map_err(|error| path_error(target, format!("invalid UTF-8: {error}")))?;
    let expected_sha256 = Sha256::digest(&raw).into();
    if before.is_empty() {
        return Err(path_error(target, "empty file has no lines to anchor"));
    }

    let lines: Vec<_> = before
        .split_inclusive('\n')
        .map(strip_line_ending)
        .collect();
    for anchor in edits
        .iter()
        .flat_map(|edit| std::iter::once(&edit.start).chain(edit.end.as_ref()))
    {
        check_cancel(cancel)?;
        verify_anchor(resolved.display(), &lines, anchor)?;
    }
    edits.sort_unstable_by_key(|edit| (edit.start.line, edit.position));
    // Sorting by original line and offset puts overlaps and shared insertion points next to each other.
    for pair in edits.windows(2) {
        if pair[0].conflicts_with_next(&pair[1]) {
            return Err(ToolError::InvalidArguments(format!(
                "conflicting edits at lines {} and {}",
                pair[0].start.line, pair[1].start.line
            )));
        }
    }

    let after = apply_edits(before, &lines, &edits);
    if after == before {
        return Err(ToolError::InvalidArguments("edit makes no changes".into()));
    }
    let final_line_count = after.split_inclusive('\n').count();
    check_cancel(cancel)?;
    let diff = unified_diff(resolved.display(), before, &after);
    check_cancel(cancel)?;
    let (added, removed) = (diff.added, diff.removed);
    let suffix = if diff.truncated {
        " (diff truncated)"
    } else {
        ""
    };
    let preview = ToolPreview {
        summary: format!(
            "Edit {} (+{added}/-{removed} lines){suffix}",
            resolved.display()
        ),
        detail: Some(diff.text),
        cwd: None,
        file_path: Some(resolved.display().to_owned()),
    };
    let action = ToolAction::Modify {
        path: target.to_path_buf(),
    };
    let after_bytes = after.into_bytes();
    Ok(PreparedToolCall::new(
        preview,
        action,
        move |cancel| async move {
            tokio::task::spawn_blocking(move || {
                replace_file(&resolved, expected_sha256, &after_bytes, &cancel)?;
                Ok(ToolOutput {
                    content: format!(
                        "Edited {} (+{added}/-{removed} lines, {final_line_count} total)",
                        resolved.display()
                    ),
                    truncated: false,
                    original_bytes: Some(after_bytes.len() as u64),
                })
            })
            .await
            .map_err(|error| ToolError::ExecutionFailed(format!("edit task failed: {error}")))?
        },
    ))
}

fn verify_anchor(display: &str, lines: &[&str], anchor: &LineAnchor) -> Result<(), ToolError> {
    let LineAnchor { line, hash } = anchor;
    let actual = match lines.get(line - 1) {
        Some(text) => {
            let actual = line_hash(text.as_bytes());
            if actual == *hash {
                return Ok(());
            }
            format!("current hash is {actual}")
        }
        None => format!("file has {} lines", lines.len()),
    };
    Err(ToolError::OptimisticLockConflict(format!(
        "{display}: line {line} expected hash {hash}; {actual}"
    )))
}

fn apply_edits(before: &str, lines: &[&str], edits: &[Edit]) -> String {
    let eol = match before.split_once('\n') {
        Some((first, _)) if first.ends_with('\r') => "\r\n",
        _ => "\n",
    };
    // Work backward so insertions and deletions leave earlier offsets valid.
    let mut reversed = Vec::new();
    let mut cursor = lines.len();
    for edit in edits.iter().rev() {
        let span = edit.span();
        reversed.extend(lines[span.end..cursor].iter().rev().copied());
        if let Some(text) = edit.content.as_deref() {
            let text = text.strip_suffix('\n').unwrap_or(text);
            reversed.extend(
                text.rsplit('\n')
                    .map(|line| line.strip_suffix('\r').unwrap_or(line)),
            );
        }
        cursor = span.start;
    }
    reversed.extend(lines[..cursor].iter().rev().copied());
    reversed.reverse();
    let mut after = reversed.join(eol);
    if before.ends_with('\n') && !reversed.is_empty() {
        after.push_str(eol);
    }
    after
}

fn read_bounded(file: File) -> io::Result<Vec<u8>> {
    let mut raw = Vec::new();
    file.take(MAX_FILE_BYTES as u64 + 1).read_to_end(&mut raw)?;
    Ok(raw)
}

fn replace_file(
    resolved: &ResolvedPath,
    expected_sha256: [u8; 32],
    after_bytes: &[u8],
    cancel: &CancellationToken,
) -> Result<(), ToolError> {
    check_cancel(cancel)?;
    let target = resolved.absolute();
    let parent = target.parent().expect("edit target has a parent");
    verify_directory(parent)?;
    let conflict = || {
        ToolError::OptimisticLockConflict(format!(
            "{}: file changed since preparation; read it again",
            resolved.display()
        ))
    };
    let check_error = |error: io::Error| match error.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::IsADirectory => conflict(),
        _ => path_error(target, error),
    };
    let verify_target = || {
        let metadata = fs::symlink_metadata(target).map_err(check_error)?;
        if !metadata.is_file() {
            return Err(conflict());
        }
        let raw = read_bounded(File::open(target).map_err(check_error)?).map_err(check_error)?;
        if raw.len() > MAX_FILE_BYTES || <[u8; 32]>::from(Sha256::digest(&raw)) != expected_sha256 {
            return Err(conflict());
        }
        Ok(metadata)
    };
    let metadata = verify_target()?;
    check_cancel(cancel)?;

    let io_error = |error| path_error(target, error);
    let mut temp = NamedTempFile::new_in(parent).map_err(io_error)?;
    temp.write_all(after_bytes).map_err(io_error)?;
    temp.as_file()
        .set_permissions(metadata.permissions())
        .map_err(io_error)?;
    temp.flush().map_err(io_error)?;
    temp.as_file().sync_all().map_err(io_error)?;
    verify_directory(parent)?;
    verify_target()?;
    check_cancel(cancel)?;
    temp.persist(target)
        .map_err(|error| io_error(error.error))?;
    Ok(())
}
