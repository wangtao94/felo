//! Reads pages of UTF-8 text with line hashes.

use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Seek},
};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError, ToolSpec};
use felo_protocol::{ToolOutput, ToolPreview};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    hashline::{MAX_LINE_DISPLAY_BYTES, format_display_line, strip_line_ending},
    path::{ResolvedPath, resolve_existing},
};

const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 500;
const MAX_OUTPUT_BYTES: usize = 32 * 1024;
const MAX_SINGLE_LINE_BYTES: usize = 4 * 1024 * 1024;
const BINARY_SNIFF_BYTES: usize = 8 * 1024;

/// Prepares the approval path and preview, then reads the file on a blocking thread after approval.
pub struct ReadTool;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    path: String,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[async_trait]
impl Tool for ReadTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read".into(),
            description: "Read a page of UTF-8 text as {line}:{hash}|{content}.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "offset": {"type": "integer", "minimum": 1, "default": 1},
                    "limit": {"type": "integer", "minimum": 1, "default": DEFAULT_LIMIT,
                              "description": "Limits above 500 are clamped to 500."}
                },
                "required": ["path"],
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
                "read expects a JSON object".into(),
            ));
        }
        let args: ReadArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let offset = args.offset.unwrap_or(1);
        let limit = args.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
        if offset == 0 || limit == 0 {
            return Err(ToolError::InvalidArguments(
                "offset and limit must be positive".into(),
            ));
        }
        let resolved = resolve_existing(&ctx.workspace_root, &args.path)?;
        check_regular_file(&resolved)?;
        let preview = ToolPreview {
            summary: format!(
                "Read {} from line {offset} (up to {limit} lines)",
                resolved.display()
            ),
            detail: None,
            cwd: None,
            file_path: Some(resolved.display().to_owned()),
        };
        let action = ToolAction::Read {
            path: resolved.absolute().to_path_buf(),
        };
        Ok(PreparedToolCall::new(
            preview,
            action,
            move |cancel| async move {
                tokio::task::spawn_blocking(move || {
                    read_file_blocking(&resolved, offset, limit, &cancel)
                })
                .await
                .map_err(|error| ToolError::ExecutionFailed(format!("read task failed: {error}")))?
            },
        ))
    }
}

fn check_regular_file(resolved: &ResolvedPath) -> Result<(), ToolError> {
    let display = resolved.display();
    let metadata =
        fs::symlink_metadata(resolved.absolute()).map_err(|error| read_error(display, error))?;
    if metadata.is_dir() {
        return Err(read_error(
            display,
            "path is a directory; use glob to list files",
        ));
    }
    if !metadata.is_file() {
        return Err(read_error(display, "expected a regular file"));
    }
    Ok(())
}

fn read_file_blocking(
    resolved: &ResolvedPath,
    offset: usize,
    limit: usize,
    cancel: &CancellationToken,
) -> Result<ToolOutput, ToolError> {
    check_cancel(cancel)?;
    let display = resolved.display();
    let io_error = |error: std::io::Error| read_error(display, error);
    check_regular_file(resolved)?;
    let mut file = File::open(resolved.absolute()).map_err(io_error)?;
    let file_len = file.metadata().map_err(io_error)?.len();
    let mut output = ToolOutput {
        content: String::new(),
        truncated: false,
        original_bytes: Some(file_len),
    };
    if file_len == 0 {
        output.content = format!("{display} (empty file, 0 lines)");
        return Ok(output);
    }

    reject_if_binary(&mut file, display)?;
    let mut reader = BufReader::new(file);
    let mut buf = Vec::new();

    let mut line_no = 0;
    let mut emitted = 0;
    let mut stop = PageStop::Eof;
    let mut lines = String::new();
    while emitted < limit {
        check_cancel(cancel)?;
        if !read_bounded_line(&mut reader, &mut buf, line_no + 1, display)? {
            stop = PageStop::Eof;
            break;
        }
        check_cancel(cancel)?;
        line_no += 1;
        let line = std::str::from_utf8(&buf).map_err(|error| {
            read_error(display, format!("invalid UTF-8 at line {line_no}: {error}"))
        })?;
        if line_no < offset {
            output.truncated = true;
            continue;
        }

        let (formatted, line_truncated) =
            format_display_line(line_no, strip_line_ending(line), MAX_LINE_DISPLAY_BYTES);
        let has_more = !reader.fill_buf().map_err(io_error)?.is_empty();
        // Allow for the longest header after adding this line so the page still fits
        // if it hits the byte cap.
        let worst_stop = if !has_more {
            PageStop::Eof
        } else if emitted + 1 == limit {
            PageStop::LineLimit
        } else {
            PageStop::ByteBudget
        };
        let header = page_header(display, offset, line_no, worst_stop);
        if emitted > 0 && header.len() + lines.len() + 1 + formatted.len() > MAX_OUTPUT_BYTES {
            stop = PageStop::ByteBudget;
            break;
        }
        output.truncated |= line_truncated;
        lines.push('\n');
        lines.push_str(&formatted);
        emitted += 1;
        if !has_more {
            stop = PageStop::Eof;
            break;
        }
        stop = PageStop::LineLimit;
    }

    if emitted == 0 {
        output.content =
            format!("{display} (offset={offset} is past end of file, {line_no} total lines)");
    } else {
        output.content = page_header(display, offset, offset + (emitted - 1), stop);
        output.content.push_str(&lines);
    }
    output.truncated |= stop != PageStop::Eof;
    Ok(output)
}

fn reject_if_binary(file: &mut File, display: &str) -> Result<(), ToolError> {
    let io_error = |error: std::io::Error| read_error(display, error);
    let mut sample = Vec::with_capacity(BINARY_SNIFF_BYTES);
    file.by_ref()
        .take(BINARY_SNIFF_BYTES as u64)
        .read_to_end(&mut sample)
        .map_err(io_error)?;
    if sample.contains(&0) {
        return Err(read_error(display, "binary file contains NUL bytes"));
    }
    file.rewind().map_err(io_error)?;
    Ok(())
}

fn read_bounded_line(
    reader: &mut BufReader<File>,
    buf: &mut Vec<u8>,
    line_no: usize,
    display: &str,
) -> Result<bool, ToolError> {
    buf.clear();
    // Cap each line so a long run without newlines beyond the 8 KiB binary check cannot exhaust memory.
    let read = reader
        .by_ref()
        .take(MAX_SINGLE_LINE_BYTES as u64 + 1)
        .read_until(b'\n', buf)
        .map_err(|error| read_error(display, error))?;
    if read == 0 {
        return Ok(false);
    }
    if buf.contains(&0) {
        return Err(read_error(
            display,
            format!("binary file contains NUL bytes at line {line_no}"),
        ));
    }
    if buf.len() > MAX_SINGLE_LINE_BYTES && !buf.ends_with(b"\n") {
        return Err(read_error(
            display,
            format!("line {line_no} exceeds {MAX_SINGLE_LINE_BYTES} byte limit"),
        ));
    }
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PageStop {
    Eof,
    LineLimit,
    ByteBudget,
}

fn page_header(display: &str, start: usize, end: usize, stop: PageStop) -> String {
    match stop {
        PageStop::Eof => format!("{display} (lines {start}-{end})"),
        PageStop::LineLimit => format!(
            "{display} (lines {start}-{end}; continue with offset={})",
            end + 1
        ),
        PageStop::ByteBudget => format!(
            "{display} (lines {start}-{end}; 32 KiB output limit reached, continue with offset={})",
            end + 1
        ),
    }
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), ToolError> {
    if cancel.is_cancelled() {
        Err(ToolError::Cancelled)
    } else {
        Ok(())
    }
}

fn read_error(display: &str, error: impl std::fmt::Display) -> ToolError {
    ToolError::ExecutionFailed(format!("cannot read {display}: {error}"))
}
