//! Renders terminal output, deduplicates text, and updates TTY lines in place.

use std::{
    collections::HashMap,
    io::{self, Write},
};

use felo::protocol::{
    ApprovalRequest, ErrorInfo, ItemId, TokenUsage, ToolCallOutcome, ToolCallStatus, ToolPreview,
    TurnOutcome,
};

const APPROVAL_PROMPT: &str = "│ Approve? [y/n]: ";
const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const REWRITE_LINE: &str = "\r\x1b[2K";
const MAX_TOOL_LINE_CHARS: usize = 100;

pub(crate) struct TerminalView<'a> {
    out: &'a mut (dyn Write + Send),
    err: &'a mut (dyn Write + Send),
    tty: bool,
    open_line: Option<OpenLine>,
    approved_item: Option<ItemId>,
    printed: HashMap<ItemId, usize>,
}

enum OpenLine {
    Text(ItemId),
    Tool {
        item_id: ItemId,
        label: String,
        frame: usize,
    },
}

impl<'a> TerminalView<'a> {
    pub(crate) fn new(
        out: &'a mut (dyn Write + Send),
        err: &'a mut (dyn Write + Send),
        tty: bool,
    ) -> Self {
        Self {
            out,
            err,
            tty,
            open_line: None,
            approved_item: None,
            printed: HashMap::new(),
        }
    }

    pub(crate) fn prompt(&mut self) -> io::Result<()> {
        write!(self.out, "> ")?;
        self.out.flush()
    }

    pub(crate) fn text_delta(&mut self, item_id: ItemId, delta: &str) -> io::Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        self.approved_item = None;
        if !matches!(&self.open_line, Some(OpenLine::Text(id)) if *id == item_id) {
            self.end_line()?;
        }
        write_text(
            self.out,
            self.printed.entry(item_id.clone()).or_default(),
            delta,
        )?;
        self.out.flush()?;
        self.open_line = (!delta.ends_with('\n')).then_some(OpenLine::Text(item_id));
        Ok(())
    }

    pub(crate) fn commit_text(&mut self, item_id: ItemId, text: &str) -> io::Result<()> {
        self.end_line()?;
        self.restore_text(item_id, text)
    }

    pub(crate) fn restore_text(&mut self, item_id: ItemId, text: &str) -> io::Result<()> {
        // Deltas and snapshots share the same text. Print only the UTF-8 suffix missed by the subscriber.
        let seen = self.printed.get(&item_id).copied().unwrap_or_default();
        let suffix = text.get(seen..).unwrap_or("");
        if !suffix.is_empty() {
            self.end_line()?;
            self.approved_item = None;
            write_text(self.out, self.printed.entry(item_id).or_default(), suffix)?;
            if !suffix.ends_with('\n') {
                writeln!(self.out)?;
            }
        }
        Ok(())
    }

    pub(crate) fn tool_updated(
        &mut self,
        item_id: ItemId,
        tool_name: &str,
        preview: Option<&ToolPreview>,
        status: ToolCallStatus,
    ) -> io::Result<()> {
        match status {
            ToolCallStatus::AwaitingApproval => return Ok(()),
            ToolCallStatus::Pending if preview.is_none() => return Ok(()),
            _ => {}
        }
        let approved = self.approved_item.as_ref() == Some(&item_id);
        if !approved {
            self.approved_item = None;
        }
        let replacing =
            matches!(&self.open_line, Some(OpenLine::Tool { item_id: id, .. }) if *id == item_id);
        if replacing {
            self.open_line = None;
            self.out.write_all(REWRITE_LINE.as_bytes())?;
        } else {
            self.end_line()?;
        }
        let summary = preview.map_or_else(String::new, |preview| terminal_text(&preview.summary));
        let tool_name = terminal_text(tool_name);
        match status {
            ToolCallStatus::Pending | ToolCallStatus::Running if self.tty => {
                let label = if approved {
                    "running".to_owned()
                } else {
                    tool_status_line(&format!("[{tool_name}] {summary}"), MAX_TOOL_LINE_CHARS - 4)
                };
                write!(self.out, "│ {} {label}", SPINNER_FRAMES[0])?;
                self.open_line = Some(OpenLine::Tool {
                    item_id,
                    label,
                    frame: 0,
                });
                self.out.flush()?;
            }
            ToolCallStatus::Pending | ToolCallStatus::Running => {
                if approved {
                    writeln!(self.out, "│ running")?;
                } else {
                    let summary = summary.replace('\n', "\n│ ");
                    writeln!(self.out, "│ [{tool_name} ...] {summary}")?;
                }
            }
            ToolCallStatus::Finished { outcome } => {
                self.approved_item = None;
                if !approved {
                    let title = format!("│ [{tool_name}] {summary}");
                    let title = if self.tty {
                        tool_status_line(&title, MAX_TOOL_LINE_CHARS)
                    } else {
                        title.replace('\n', "\n│ ")
                    };
                    writeln!(self.out, "{title}")?;
                }
                let finished = render_tool_outcome(outcome);
                if let Some(line) = finished.as_deref() {
                    writeln!(self.out, "{line}")?;
                } else if approved && replacing {
                    writeln!(self.out, "│ done")?;
                }
            }
            ToolCallStatus::AwaitingApproval => unreachable!(),
        }
        Ok(())
    }

    pub(crate) fn is_spinning(&self) -> bool {
        matches!(self.open_line, Some(OpenLine::Tool { .. }))
    }

    pub(crate) fn tick(&mut self) -> io::Result<()> {
        if let Some(OpenLine::Tool { label, frame, .. }) = &mut self.open_line {
            *frame = (*frame + 1) % SPINNER_FRAMES.len();
            write!(
                self.out,
                "{REWRITE_LINE}│ {} {label}",
                SPINNER_FRAMES[*frame]
            )?;
            self.out.flush()?;
        }
        Ok(())
    }

    pub(crate) fn prepare_approval(&mut self) -> io::Result<()> {
        self.end_line()
    }

    pub(crate) fn show_approval(&mut self, request: &ApprovalRequest) -> io::Result<()> {
        self.approved_item = Some(request.item_id.clone());
        let preview = &request.preview;
        let summary = terminal_text(&preview.summary).replace('\n', "\n│ ");
        let tool_name = terminal_text(&request.tool_name).replace('\n', "\n│ ");
        writeln!(self.out, "? [{tool_name}] {summary}")?;
        if let Some(path) = &preview.file_path {
            writeln!(
                self.out,
                "│ File: {}",
                terminal_text(path).replace('\n', "\n│ ")
            )?;
        }
        if let Some(cwd) = &preview.cwd {
            writeln!(
                self.out,
                "│ Directory: {}",
                terminal_text(cwd).replace('\n', "\n│ ")
            )?;
        }
        if let Some(detail) = &preview.detail {
            for line in terminal_text(detail).lines() {
                writeln!(self.out, "│ {line}")?;
            }
        }
        self.reprompt_approval()
    }

    pub(crate) fn reprompt_approval(&mut self) -> io::Result<()> {
        self.out.write_all(APPROVAL_PROMPT.as_bytes())?;
        self.out.flush()
    }

    pub(crate) fn prompt_deny_reason(&mut self) -> io::Result<()> {
        write!(self.out, "│ Reason (optional): ")?;
        self.out.flush()
    }

    pub(crate) fn close_approval_prompt(&mut self) -> io::Result<()> {
        writeln!(self.out)
    }

    pub(crate) fn cancelling(&mut self, approval_pending: bool) -> io::Result<()> {
        self.end_line()?;
        if approval_pending {
            self.close_approval_prompt()?;
        }
        writeln!(self.out, "[cancelling...]")?;
        self.out.flush()
    }

    pub(crate) fn resyncing(
        &mut self,
        skipped: Option<u64>,
        approval_pending: bool,
    ) -> io::Result<()> {
        self.end_line()?;
        if approval_pending {
            self.close_approval_prompt()?;
        }
        match skipped {
            Some(skipped) => writeln!(self.out, "[resyncing after {skipped} skipped events]"),
            None => writeln!(
                self.out,
                "[resyncing after the session event stream closed]"
            ),
        }
    }

    pub(crate) fn error(&mut self, error: &ErrorInfo) -> io::Result<()> {
        self.end_line()?;
        self.out.flush()?;
        writeln!(
            self.err,
            "[{}] {}",
            terminal_text(&error.code),
            terminal_text(&error.message)
        )
    }

    pub(crate) fn finish_turn(
        &mut self,
        outcome: TurnOutcome,
        usage: &TokenUsage,
        lagged: bool,
    ) -> io::Result<()> {
        self.end_line()?;
        let coverage = if lagged { "observed " } else { "" };
        writeln!(
            self.out,
            "[{outcome:?}] {coverage}tokens: {} in, {} out",
            usage.input_tokens, usage.output_tokens
        )?;
        self.out.flush()
    }

    fn end_line(&mut self) -> io::Result<()> {
        if self.open_line.take().is_some() {
            writeln!(self.out)?;
        }
        Ok(())
    }
}

fn terminal_text(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_control() && !matches!(c, '\n' | '\t') {
            escaped.extend(c.escape_default());
        } else {
            escaped.push(c);
        }
    }
    escaped
}

fn write_text(out: &mut dyn Write, seen: &mut usize, text: &str) -> io::Result<()> {
    if *seen == 0 {
        out.write_all("● ".as_bytes())?;
    }
    out.write_all(text.as_bytes())?;
    *seen += text.len();
    Ok(())
}

fn tool_status_line(line: &str, max_chars: usize) -> String {
    let mut line = line
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let mut chars = line.char_indices();
    if let (Some((end, _)), Some(_)) = (chars.nth(max_chars - 1), chars.next()) {
        line.truncate(end);
        line.push('…');
    }
    line
}

fn render_tool_outcome(outcome: ToolCallOutcome) -> Option<String> {
    let error_or_state = match outcome {
        ToolCallOutcome::Succeeded { output } => {
            let result_line = output
                .content
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty());
            return match result_line {
                Some(result) => {
                    let result = terminal_text(result);
                    if output.truncated && !result.contains("truncated") {
                        Some(format!("│ {result} (truncated)"))
                    } else {
                        Some(format!("│ {result}"))
                    }
                }
                None if output.truncated => Some("│ truncated".into()),
                None => None,
            };
        }
        ToolCallOutcome::Failed { code, message } => format!("Failed: {code}: {message}"),
        ToolCallOutcome::Denied {
            reason: Some(reason),
        } => format!("Denied: {reason}"),
        ToolCallOutcome::Denied { reason: None } => "Denied".into(),
        ToolCallOutcome::CancelledBeforeExecution => "CancelledBeforeExecution".into(),
        ToolCallOutcome::CancelledDuringExecution => "CancelledDuringExecution".into(),
        ToolCallOutcome::InterruptedUnknown => "InterruptedUnknown".into(),
    };
    Some(format!(
        "× {}",
        terminal_text(&error_or_state).replace('\n', "\n│ ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approval_escapes_control_characters_in_every_preview_field() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut view = TerminalView::new(&mut out, &mut err, false);
        let request = ApprovalRequest {
            approval_id: "approval".into(),
            turn_id: "turn".into(),
            item_id: "item".into(),
            tool_call_id: "call".into(),
            tool_name: "shell".into(),
            preview: ToolPreview {
                summary: "Run\x1b[2J\n\tnext".into(),
                file_path: Some("file\rname".into()),
                cwd: Some("dir\u{9b}2K".into()),
                detail: Some("first\x07\n\tsecond\x7f".into()),
            },
        };
        view.show_approval(&request).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            concat!(
                "? [shell] Run\\u{1b}[2J\n│ \tnext\n",
                "│ File: file\\rname\n",
                "│ Directory: dir\\u{9b}2K\n",
                "│ first\\u{7}\n│ \tsecond\\u{7f}\n",
                "│ Approve? [y/n]: ",
            )
        );
    }

    #[test]
    fn error_output_escapes_terminal_controls_and_keeps_newlines_and_tabs() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        TerminalView::new(&mut out, &mut err, false)
            .error(&ErrorInfo {
                code: "broken\x1b[2K".into(),
                message: "failed\r\n\twhy\u{85}\x00".into(),
                recoverable: false,
                params: Default::default(),
            })
            .unwrap();
        assert_eq!(
            String::from_utf8(err).unwrap(),
            "[broken\\u{1b}[2K] failed\\r\n\twhy\\u{85}\\u{0}\n"
        );
        assert_eq!(
            render_tool_outcome(ToolCallOutcome::Failed {
                code: "timeout".into(),
                message: "output\x1b[2K\r".into(),
            })
            .as_deref(),
            Some("× Failed: timeout: output\\u{1b}[2K\\r")
        );
        assert_eq!(
            render_tool_outcome(ToolCallOutcome::Succeeded {
                output: felo::protocol::ToolOutput {
                    content: "ok\x1b[2J\rmid".into(),
                    truncated: false,
                    original_bytes: None,
                },
            })
            .as_deref(),
            Some("│ ok\\u{1b}[2J\\rmid")
        );
    }
}
