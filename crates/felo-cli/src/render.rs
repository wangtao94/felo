//! Renders terminal output, deduplicates text, and updates TTY lines in place.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::{self, Write},
};

use felo::protocol::{
    ApprovalRequest, AssistantBlock, BackgroundTaskStatus, CommittedInput, ErrorInfo, InputId,
    InputMode, InputSource, ItemId, LoadedInstruction, TaskSummary, TokenUsage, ToolCallOutcome,
    ToolCallStatus, ToolPreview, TurnOutcome,
};

const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const REWRITE_LINE: &str = "\r\x1b[2K";
const MAX_TOOL_LINE_CHARS: usize = 100;

pub(crate) struct TerminalView<'a> {
    out: &'a mut (dyn Write + Send),
    err: &'a mut (dyn Write + Send),
    tty: bool,
    color: bool,
    open_line: Option<OpenLine>,
    approved_item: Option<ItemId>,
    printed: HashMap<ItemId, Vec<BlockProgress>>,
    task_notifications: HashSet<ItemId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockKind {
    Text,
    Thinking,
    Redacted,
}

struct BlockProgress {
    kind: BlockKind,
    bytes: usize,
}

enum OpenLine {
    Assistant(ItemId),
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
        color: bool,
    ) -> Self {
        Self {
            out,
            err,
            tty,
            color: tty && color,
            open_line: None,
            approved_item: None,
            printed: HashMap::new(),
            task_notifications: HashSet::new(),
        }
    }

    fn paint<'text>(&self, sgr: &str, text: &'text str) -> Cow<'text, str> {
        paint(self.color, sgr, text)
    }

    pub(crate) fn prompt(&mut self) -> io::Result<()> {
        let marker = self.paint("32", ">");
        write!(self.out, "{marker} ")?;
        self.out.flush()
    }

    pub(crate) fn input_mode_changed(&mut self, id: &InputId, mode: InputMode) -> io::Result<()> {
        self.end_line()?;
        let mode = match mode {
            InputMode::Followup => "followup",
            InputMode::Steer => "steer",
            InputMode::Interrupt => "interrupt",
        };
        writeln!(self.out, "[input {}] {mode}", terminal_text(id.as_str()))?;
        self.out.flush()
    }

    pub(crate) fn inputs_committed(
        &mut self,
        inputs: &[CommittedInput],
        steered: bool,
    ) -> io::Result<()> {
        for input in inputs {
            match input.source {
                InputSource::User if steered => {
                    self.end_line()?;
                    writeln!(self.out, "[steer] {}", terminal_text(&input.text))?;
                }
                InputSource::User => {}
                InputSource::TaskCompleted { .. } => {
                    self.task_notification(input.item_id.clone(), &input.text)?;
                }
            }
        }
        self.out.flush()
    }

    pub(crate) fn task_notification(&mut self, id: ItemId, text: &str) -> io::Result<()> {
        if self.task_notifications.insert(id) {
            self.end_line()?;
            let tag = self.paint("36", "[task notification]");
            writeln!(self.out, "{tag} {}", terminal_text(text))?;
        }
        Ok(())
    }

    pub(crate) fn assistant_delta(
        &mut self,
        item_id: ItemId,
        kind: BlockKind,
        delta: &str,
    ) -> io::Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        let blocks = self.printed.entry(item_id.clone()).or_default();
        let starts_block = blocks.last().is_none_or(|block| block.kind != kind);
        if starts_block {
            blocks.push(BlockProgress { kind, bytes: 0 });
        } else if kind == BlockKind::Redacted {
            return Ok(());
        }
        blocks.last_mut().expect("current block").bytes += delta.len();
        self.write_assistant(&item_id, kind, starts_block, delta)
    }

    pub(crate) fn commit_assistant(
        &mut self,
        item_id: ItemId,
        blocks: &[AssistantBlock],
    ) -> io::Result<()> {
        self.end_line()?;
        self.restore_assistant(item_id, blocks)
    }

    pub(crate) fn restore_assistant(
        &mut self,
        item_id: ItemId,
        blocks: &[AssistantBlock],
    ) -> io::Result<()> {
        // The core coalesces adjacent deltas of the same kind into one block.
        for (index, block) in blocks.iter().enumerate() {
            let (kind, text) = match block {
                AssistantBlock::Text { text } => (BlockKind::Text, text.as_str()),
                AssistantBlock::Thinking { text, .. } => (BlockKind::Thinking, text.as_str()),
                AssistantBlock::RedactedThinking => (BlockKind::Redacted, "[redacted thinking]"),
            };
            let printed = self.printed.entry(item_id.clone()).or_default();
            let seen = printed.get(index).map_or(0, |block| block.bytes);
            if let Some(suffix) = text.get(seen..).filter(|suffix| !suffix.is_empty()) {
                if seen == 0 {
                    printed.push(BlockProgress {
                        kind,
                        bytes: text.len(),
                    });
                } else {
                    printed[index].bytes = text.len();
                }
                self.write_assistant(&item_id, kind, seen == 0, suffix)?;
            }
        }
        self.end_line()
    }

    fn write_assistant(
        &mut self,
        item_id: &ItemId,
        kind: BlockKind,
        starts_block: bool,
        delta: &str,
    ) -> io::Result<()> {
        self.approved_item = None;
        let same_line = matches!(&self.open_line, Some(OpenLine::Assistant(id)) if id == item_id);
        if starts_block || !same_line {
            self.end_line()?;
        }
        let delta = terminal_text(delta);
        if kind == BlockKind::Text {
            if starts_block {
                let marker = self.paint("32", "●");
                write!(self.out, "{marker} ")?;
            }
            self.out.write_all(delta.as_bytes())?;
        } else {
            let prefix = if starts_block || !same_line {
                "◌ "
            } else {
                ""
            };
            if self.color {
                let text = format!("{prefix}{delta}");
                let thinking = self.paint("2", &text);
                self.out.write_all(thinking.as_bytes())?;
            } else {
                write!(self.out, "{prefix}{delta}")?;
            }
        }
        self.open_line = (!delta.ends_with('\n')).then(|| OpenLine::Assistant(item_id.clone()));
        self.out.flush()
    }

    pub(crate) fn instructions(
        &mut self,
        instructions: &[LoadedInstruction],
        seen: &mut HashSet<String>,
        during_turn: bool,
    ) -> io::Result<()> {
        let summaries: Vec<_> = instructions
            .iter()
            .filter(|instruction| seen.insert(instruction.source.clone()))
            .map(|instruction| {
                let source = terminal_text(&instruction.source).replace('\n', "\\n");
                let truncated = if instruction.truncated {
                    ", truncated"
                } else {
                    ""
                };
                format!("{source} ({}{truncated})", format_bytes(instruction.bytes))
            })
            .collect();
        if !summaries.is_empty() {
            self.end_line()?;
            let prefix = if during_turn { "│ " } else { "" };
            let tag = self.paint("35", "[instructions]");
            writeln!(self.out, "{prefix}{tag} {}", summaries.join(", "))?;
        }
        Ok(())
    }

    pub(crate) fn model_updated(&mut self, provider: &str, model: &str) -> io::Result<()> {
        self.end_line()?;
        let tag = self.paint("36", "[model]");
        writeln!(
            self.out,
            "{tag} {} / {}",
            terminal_text(provider),
            terminal_text(model)
        )
    }

    pub(crate) fn task_updated(&mut self, task: &TaskSummary) -> io::Result<()> {
        self.end_line()?;
        let status = match task.status {
            BackgroundTaskStatus::Running => "running",
            BackgroundTaskStatus::Stopping => "stopping",
            BackgroundTaskStatus::Completed => "completed",
            BackgroundTaskStatus::Failed => "failed",
            BackgroundTaskStatus::Stopped => "stopped",
            BackgroundTaskStatus::InterruptedUnknown => "interrupted (outcome unknown)",
        };
        let tag = self.paint("36", "[task]");
        writeln!(
            self.out,
            "{tag} {} {status} · {}",
            terminal_text(task.id.as_str()),
            terminal_text(&task.command_summary),
        )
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
                    self.tty_tool_label(&tool_name, &summary, MAX_TOOL_LINE_CHARS - 4)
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
                    let label = if self.tty {
                        self.tty_tool_label(&tool_name, &summary, MAX_TOOL_LINE_CHARS - 2)
                    } else {
                        format!("[{tool_name}] {summary}").replace('\n', "\n│ ")
                    };
                    writeln!(self.out, "│ {label}")?;
                }
                if let Some(line) = render_tool_outcome(outcome, self.color) {
                    writeln!(self.out, "{line}")?;
                } else if approved && replacing {
                    writeln!(self.out, "│ done")?;
                }
            }
            ToolCallStatus::AwaitingApproval => unreachable!(),
        }
        Ok(())
    }

    fn tty_tool_label(&self, tool_name: &str, summary: &str, max_chars: usize) -> String {
        let mut label = tool_status_line(&format!("[{tool_name}] {summary}"), max_chars);
        if !self.color {
            return label;
        }
        let tag = tool_status_line(&format!("[{tool_name}]"), max_chars);
        // Truncate the visible label before adding escape codes. A long tag can fill the line.
        let tag_end = if label.starts_with(&tag) {
            tag.len()
        } else {
            label.len()
        };
        let styled = self.paint("1;36", &label[..tag_end]);
        if let Cow::Owned(styled) = styled {
            label.replace_range(..tag_end, &styled);
        }
        label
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
        let header = format!("? [{tool_name}]");
        let header = self.paint("1;33", &header);
        writeln!(self.out, "{header} {summary}")?;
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
                let line = if line.starts_with("--- ") || line.starts_with("+++ ") {
                    self.paint("2", line)
                } else if line.starts_with("@@ ") {
                    self.paint("36", line)
                } else if line.starts_with('+') {
                    self.paint("32", line)
                } else if line.starts_with('-') {
                    self.paint("31", line)
                } else {
                    Cow::Borrowed(line)
                };
                writeln!(self.out, "│ {line}")?;
            }
        }
        self.reprompt_approval()
    }

    pub(crate) fn reprompt_approval(&mut self) -> io::Result<()> {
        let prompt = self.paint("33", "Approve? [y/n]: ");
        write!(self.out, "│ {prompt}")?;
        self.out.flush()
    }

    pub(crate) fn prompt_deny_reason(&mut self) -> io::Result<()> {
        let prompt = self.paint("33", "Reason (optional): ");
        write!(self.out, "│ {prompt}")?;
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
        let tag = self.paint("33", "[cancelling...]");
        writeln!(self.out, "{tag}")?;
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
        let tag = format!("[{}]", terminal_text(&error.code));
        let tag = self.paint("31", &tag);
        writeln!(self.err, "{tag} {}", terminal_text(&error.message))
    }

    pub(crate) fn finish_turn(
        &mut self,
        outcome: TurnOutcome,
        turn_usage: &TokenUsage,
        session_usage: &TokenUsage,
        lagged: bool,
    ) -> io::Result<()> {
        self.end_line()?;
        let coverage = if lagged { "observed " } else { "" };
        let tag = match outcome {
            TurnOutcome::Completed => self.paint("32", "[Completed]"),
            TurnOutcome::Cancelled => self.paint("33", "[Cancelled]"),
            TurnOutcome::Failed => self.paint("31", "[Failed]"),
        };
        write!(
            self.out,
            "{tag} {coverage}tokens: {}",
            format_usage(turn_usage)
        )?;
        if session_usage != turn_usage {
            write!(self.out, " | session: {}", format_usage(session_usage))?;
        }
        writeln!(self.out)?;
        self.out.flush()
    }

    fn end_line(&mut self) -> io::Result<()> {
        if self.open_line.take().is_some() {
            writeln!(self.out)?;
        }
        Ok(())
    }
}

pub(crate) fn paint<'a>(color: bool, sgr: &str, text: &'a str) -> Cow<'a, str> {
    if color && !text.is_empty() {
        Cow::Owned(format!("\x1b[{sgr}m{text}\x1b[0m"))
    } else {
        Cow::Borrowed(text)
    }
}

pub(crate) fn terminal_text(text: &str) -> String {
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

pub(crate) fn format_usage(usage: &TokenUsage) -> String {
    let mut cache = Vec::new();
    if let Some(read) = usage.cache_read_tokens {
        cache.push(format!("{} read", format_tokens(read)));
    }
    if let Some(write) = usage.cache_write_tokens {
        cache.push(format!("{} write", format_tokens(write)));
    }
    let cache = if cache.is_empty() {
        String::new()
    } else {
        format!(" (cache: {})", cache.join(", "))
    };
    format!(
        "{} in{cache}, {} out",
        format_tokens(usage.input_tokens),
        format_tokens(usage.output_tokens)
    )
}

pub(crate) fn format_bytes(bytes: u64) -> String {
    format_scaled(bytes, 1024, &["B", "KiB", "MiB", "GiB"], " ")
}

pub(crate) fn format_tokens(count: u64) -> String {
    format_scaled(count, 1000, &["", "k", "M", "B"], "")
}

fn format_scaled(value: u64, base: u64, units: &[&str], sep: &str) -> String {
    if value < base {
        return format!("{value}{sep}{}", units[0]);
    }
    let mut scaled = value as f64;
    let mut idx = 0;
    while idx + 1 < units.len() && scaled >= base as f64 {
        scaled /= base as f64;
        idx += 1;
    }
    // Round to 1 decimal place and promote if rounding reaches the next unit boundary.
    let mut tenths = (scaled * 10.0).round() as u64;
    while idx + 1 < units.len() && tenths >= base * 10 {
        tenths = (tenths + base / 2) / base;
        idx += 1;
    }
    let whole = tenths / 10;
    let frac = tenths % 10;
    if frac == 0 {
        format!("{whole}{sep}{}", units[idx])
    } else {
        format!("{whole}.{frac}{sep}{}", units[idx])
    }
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

fn render_tool_outcome(outcome: ToolCallOutcome, color: bool) -> Option<String> {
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
    let line = format!("× {}", terminal_text(&error_or_state).replace('\n', "\n│ "));
    Some(if color {
        paint(color, "31", &line).into_owned()
    } else {
        line
    })
}
