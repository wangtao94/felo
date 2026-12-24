//! Shares path, traversal, and output limits across read-only searches.

use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use felo_core::{PreparedToolCall, ToolAction, ToolContext, ToolError};
use felo_protocol::{ToolOutput, ToolPreview};
use ignore::{WalkBuilder, overrides::Override};
use tokio_util::sync::CancellationToken;

use crate::path::{ResolvedPath, canonicalize_workspace, resolve_existing};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_OUTPUT_BYTES: usize = 32 * 1024;

pub(crate) fn check_cancel(cancel: &CancellationToken) -> Result<(), ToolError> {
    if cancel.is_cancelled() {
        return Err(ToolError::Cancelled);
    }
    Ok(())
}

pub(crate) fn search_limit(limit: Option<usize>, default: usize) -> Result<usize, ToolError> {
    match limit {
        Some(0) => Err(ToolError::InvalidArguments("limit must be positive".into())),
        limit => Ok(limit.unwrap_or(default).min(500)),
    }
}

#[derive(Clone)]
pub(crate) struct SearchControl {
    cancel: CancellationToken,
    deadline: Option<Instant>,
    name: &'static str,
}

impl SearchControl {
    pub(crate) fn check(&self) -> Result<(), ToolError> {
        check_cancel(&self.cancel)?;
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(ToolError::Timeout(format!(
                "{} search timed out",
                self.name
            )));
        }
        Ok(())
    }
}

pub(crate) struct SearchTarget {
    pub(crate) resolved: ResolvedPath,
    pub(crate) workspace: PathBuf,
    pub(crate) is_dir: bool,
}

impl SearchTarget {
    pub(crate) fn resolve(ctx: &ToolContext, raw: Option<&str>) -> Result<Self, ToolError> {
        let resolved = resolve_existing(&ctx.workspace_root, raw.unwrap_or("."))?;
        let workspace = canonicalize_workspace(&ctx.workspace_root)?;
        let metadata = fs::symlink_metadata(resolved.absolute())
            .map_err(|error| search_error(resolved.absolute(), error))?;
        if !metadata.is_dir() && !metadata.is_file() {
            return Err(search_error(
                resolved.absolute(),
                "expected a directory or regular file",
            ));
        }
        Ok(Self {
            resolved,
            workspace,
            is_dir: metadata.is_dir(),
        })
    }

    pub(crate) fn prepare(
        self,
        name: &'static str,
        summary: String,
        timeout: Duration,
        run: impl FnOnce(&Self, &SearchControl) -> Result<ToolOutput, ToolError> + Send + 'static,
    ) -> PreparedToolCall {
        let preview = ToolPreview {
            summary,
            detail: None,
            cwd: None,
            file_path: Some(self.resolved.display().to_owned()),
        };
        let action = ToolAction::Read {
            path: self.resolved.absolute().to_path_buf(),
        };
        PreparedToolCall::new(preview, action, move |cancel| async move {
            let control = SearchControl {
                cancel,
                deadline: Instant::now().checked_add(timeout),
                name,
            };
            tokio::task::spawn_blocking(move || {
                control.check()?;
                run(&self, &control)
            })
            .await
            .map_err(|error| ToolError::ExecutionFailed(format!("{name} task failed: {error}")))?
        })
    }

    pub(crate) fn walk_files(
        &self,
        hidden: bool,
        glob: Option<Override>,
        control: &SearchControl,
        mut visit: impl FnMut(&Path) -> Result<bool, ToolError>,
    ) -> Result<(), ToolError> {
        control.check()?;
        let root = self.resolved.absolute();
        let metadata = fs::symlink_metadata(root).map_err(|error| search_error(root, error))?;
        if (self.is_dir && !metadata.is_dir()) || (!self.is_dir && !metadata.is_file()) {
            return Err(search_error(root, "search target changed type"));
        }

        // Walkers always include the explicit root, so reject roots inside `.git` here.
        if root.components().any(|part| part.as_os_str() == ".git") {
            return Ok(());
        }
        if !self.is_dir {
            let name = root.file_name().expect("regular file has a name");
            if (hidden || !name.to_string_lossy().starts_with('.'))
                && !glob
                    .as_ref()
                    .is_some_and(|glob| glob.matched(root, false).is_ignore())
            {
                visit(root)?;
            }
            return control.check();
        }

        let filter_control = control.clone();
        let mut walk = WalkBuilder::new(root)
            .follow_links(false)
            .hidden(!hidden)
            .git_ignore(true)
            .git_exclude(true)
            .ignore(true)
            .require_git(false)
            .git_global(false)
            .parents(false)
            .sort_by_file_path(|a, b| a.cmp(b))
            .filter_entry(move |entry| {
                filter_control.check().is_ok()
                    && entry.file_name() != ".git"
                    && !glob.as_ref().is_some_and(|glob| {
                        let is_dir = entry.file_type().is_some_and(|kind| kind.is_dir());
                        glob.matched(entry.path(), is_dir).is_ignore()
                    })
            })
            .build();

        loop {
            control.check()?;
            let entry = walk.next();
            control.check()?;
            match entry {
                None => break,
                Some(Ok(entry)) if entry.file_type().is_some_and(|kind| kind.is_file()) => {
                    if !visit(entry.path())? {
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    if !error.depth().is_some_and(|depth| depth > 0)
                        || !error.io_error().is_some_and(skip_child_error)
                    {
                        return Err(search_error(root, error));
                    }
                }
            }
        }
        control.check()
    }
}

pub(crate) fn skip_child_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::NotFound
    )
}

pub(crate) fn search_error(path: &Path, error: impl std::fmt::Display) -> ToolError {
    ToolError::ExecutionFailed(format!("cannot search {}: {error}", path.display()))
}

pub(crate) struct SearchOutput<'a> {
    display: &'a str,
    label: &'static str,
    limit: usize,
    lines: Vec<String>,
    line_bytes: usize,
    stop: &'static str,
    line_truncated: bool,
}

impl<'a> SearchOutput<'a> {
    pub(crate) fn new(display: &'a str, label: &'static str, limit: usize) -> Self {
        Self {
            display,
            label,
            limit,
            lines: Vec::new(),
            line_bytes: 0,
            stop: "",
            line_truncated: false,
        }
    }

    const BYTE_STOP: &str = "; 32 KiB output limit reached";

    pub(crate) fn push(&mut self, line: String, line_truncated: bool) -> bool {
        let count = self.lines.len();
        if count == self.limit {
            self.stop = "; match limit reached";
            return false;
        }
        let header = self.header(count + 1, "");
        if count > 0 && header.len() + self.line_bytes + 1 + line.len() > MAX_OUTPUT_BYTES {
            self.stop = Self::BYTE_STOP;
            return false;
        }
        self.line_bytes += 1 + line.len();
        self.lines.push(line);
        self.line_truncated |= line_truncated;
        true
    }

    pub(crate) fn stopped(&self) -> bool {
        !self.stop.is_empty()
    }

    pub(crate) fn finish(mut self, empty_message: impl FnOnce() -> String) -> ToolOutput {
        // Make room for the truncation notice only when matches were omitted, and always retain the first match.
        while self.lines.len() > 1
            && self.header(self.lines.len(), self.stop).len() + self.line_bytes > MAX_OUTPUT_BYTES
        {
            let last = self.lines.pop().expect("output has multiple lines");
            self.line_bytes -= 1 + last.len();
        }

        let mut content = if self.lines.is_empty() {
            let mut message = empty_message();
            if message.len() > MAX_OUTPUT_BYTES {
                message.truncate(message.floor_char_boundary(MAX_OUTPUT_BYTES - 3));
                message.push_str("...");
            }
            message
        } else {
            self.header(self.lines.len(), self.stop)
        };
        let truncated = self.stopped() || self.line_truncated;
        for line in self.lines {
            content.push('\n');
            content.push_str(&line);
        }
        ToolOutput {
            content,
            truncated,
            original_bytes: None,
        }
    }

    fn header(&self, count: usize, stop: &str) -> String {
        format!("{} ({count} {}{stop})", self.display, self.label)
    }
}
