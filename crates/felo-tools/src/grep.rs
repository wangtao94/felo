//! Searches text files and gives each match a line anchor for edits.

use std::{
    fs::File,
    io::{self, Read},
    time::Duration,
};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolContext, ToolError, ToolSpec};
use grep_regex::RegexMatcherBuilder;
use grep_searcher::{BinaryDetection, Searcher, SearcherBuilder, Sink, SinkMatch};
use ignore::overrides::OverrideBuilder;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    hashline::{MAX_LINE_DISPLAY_BYTES, format_display_line, strip_line_ending},
    path::format_display_path,
    search::{
        DEFAULT_TIMEOUT, SearchControl, SearchOutput, SearchTarget, check_cancel, search_error,
        search_limit, skip_child_error,
    },
};

const DEFAULT_LIMIT: usize = 100;

/// Prepares a file or directory read action and runs a bounded regex search after approval.
pub struct GrepTool {
    timeout: Duration,
}

impl Default for GrepTool {
    fn default() -> Self {
        Self::with_timeout(DEFAULT_TIMEOUT)
    }
}

impl GrepTool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(timeout: Duration) -> Self {
        Self { timeout }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GrepArgs {
    pattern: String,
    path: Option<String>,
    glob: Option<String>,
    ignore_case: Option<bool>,
    smart_case: Option<bool>,
    hidden: Option<bool>,
    limit: Option<usize>,
}

#[async_trait]
impl Tool for GrepTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "grep".into(),
            description:
                "Search UTF-8 text with a regex and return {path}:{line}:{hash}|{content}.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "pattern": {"type": "string", "minLength": 1},
                    "path": {"type": "string", "default": "."},
                    "glob": {"type": "string", "minLength": 1},
                    "ignore_case": {"type": "boolean", "default": false},
                    "smart_case": {"type": "boolean", "default": false},
                    "hidden": {"type": "boolean", "default": false},
                    "limit": {"type": "integer", "minimum": 1, "default": DEFAULT_LIMIT,
                              "description": "Limits above 500 are clamped to 500."}
                },
                "required": ["pattern"],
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
                "grep expects a JSON object".into(),
            ));
        }
        let args: GrepArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        if args.pattern.is_empty() {
            return Err(ToolError::InvalidArguments(
                "pattern must be nonempty".into(),
            ));
        }
        let ignore_case = args.ignore_case.unwrap_or(false);
        let matcher = RegexMatcherBuilder::new()
            .case_insensitive(ignore_case)
            .case_smart(!ignore_case && args.smart_case.unwrap_or(false))
            .build(&args.pattern)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let limit = search_limit(args.limit, DEFAULT_LIMIT)?;
        let target = SearchTarget::resolve(ctx, args.path.as_deref())?;
        let glob = if let Some(pattern) = &args.glob {
            if pattern.trim().is_empty() {
                return Err(ToolError::InvalidArguments("glob must be nonblank".into()));
            }
            let root = target.resolved.absolute();
            let base = if target.is_dir {
                root
            } else {
                root.parent().expect("regular file has a parent")
            };
            let mut builder = OverrideBuilder::new(base);
            let glob = builder
                .add(pattern)
                .and_then(|builder| builder.build())
                .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
            Some(glob)
        } else {
            None
        };
        check_cancel(&cancel)?;
        let summary = format!(
            "Search {} for '{}'",
            target.resolved.display(),
            args.pattern
        );
        Ok(
            target.prepare("grep", summary, self.timeout, move |target, control| {
                let display = target.resolved.display();
                let mut output = SearchOutput::new(display, "matches", limit);
                let mut searcher = SearcherBuilder::new()
                    .binary_detection(BinaryDetection::quit(b'\x00'))
                    .line_number(true)
                    // Transcoding or stripping a BOM would change line hashes relative to the read tool.
                    .bom_sniffing(false)
                    .build();

                target.walk_files(args.hidden.unwrap_or(false), glob, control, |path| {
                    let result = File::open(path).and_then(|file| {
                        searcher.search_reader(
                            &matcher,
                            SearchReader { file, control },
                            MatchSink {
                                control,
                                path: &format_display_path(&target.workspace, path),
                                output: &mut output,
                            },
                        )
                    });
                    control.check()?;
                    if let Err(error) = result
                        && (!target.is_dir || !skip_child_error(&error))
                    {
                        return Err(search_error(path, error));
                    }
                    Ok(!output.stopped())
                })?;
                Ok(output.finish(|| format!("{display} (0 matches for '{}')", args.pattern)))
            }),
        )
    }
}

struct SearchReader<'a> {
    file: File,
    control: &'a SearchControl,
}

impl Read for SearchReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Files with no matches can still be large, and the sink gets no callbacks for them.
        self.control.check().map_err(io::Error::other)?;
        self.file.read(buf)
    }
}

struct MatchSink<'a, 'output> {
    control: &'a SearchControl,
    path: &'a str,
    output: &'a mut SearchOutput<'output>,
}

impl Sink for MatchSink<'_, '_> {
    type Error = io::Error;

    fn matched(&mut self, _searcher: &Searcher, matched: &SinkMatch<'_>) -> io::Result<bool> {
        self.control.check().map_err(io::Error::other)?;
        let Ok(line) = std::str::from_utf8(matched.bytes()) else {
            return Ok(true);
        };
        let line_no = usize::try_from(matched.line_number().expect("line numbers enabled"))
            .map_err(io::Error::other)?;
        let (text, truncated) =
            format_display_line(line_no, strip_line_ending(line), MAX_LINE_DISPLAY_BYTES);
        Ok(self.output.push(format!("{}:{text}", self.path), truncated))
    }
}
