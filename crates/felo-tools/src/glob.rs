//! Lists files under a search root that match a glob pattern.

use std::time::Duration;

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolContext, ToolError, ToolSpec};
use globset::GlobBuilder;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{
    path::format_display_path,
    search::{
        DEFAULT_TIMEOUT, SearchOutput, SearchTarget, check_cancel, search_error, search_limit,
    },
};

const DEFAULT_LIMIT: usize = 200;

/// Prepares a directory read action and runs a bounded glob search after approval.
pub struct GlobTool {
    timeout: Duration,
}

impl Default for GlobTool {
    fn default() -> Self {
        Self::with_timeout(DEFAULT_TIMEOUT)
    }
}

impl GlobTool {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(timeout: Duration) -> Self {
        Self { timeout }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GlobArgs {
    pattern: String,
    path: Option<String>,
    hidden: Option<bool>,
    limit: Option<usize>,
}

#[async_trait]
impl Tool for GlobTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "glob".into(),
            description: "List files matching a glob relative to a search directory.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "pattern": {"type": "string", "minLength": 1},
                    "path": {"type": "string", "default": "."},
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
                "glob expects a JSON object".into(),
            ));
        }
        let args: GlobArgs = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        let pattern = args.pattern.trim_start_matches("./");
        if pattern.trim().is_empty() {
            return Err(ToolError::InvalidArguments(
                "pattern must be nonblank".into(),
            ));
        }
        let pattern = if pattern.contains('/') {
            pattern.to_owned()
        } else {
            format!("**/{pattern}")
        };
        let matcher = GlobBuilder::new(&pattern)
            .literal_separator(true)
            .build()
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?
            .compile_matcher();
        let limit = search_limit(args.limit, DEFAULT_LIMIT)?;
        let target = SearchTarget::resolve(ctx, args.path.as_deref())?;
        if !target.is_dir {
            return Err(search_error(
                target.resolved.absolute(),
                "expected a directory",
            ));
        }
        check_cancel(&cancel)?;
        let summary = format!(
            "List files in {} matching '{}'",
            target.resolved.display(),
            args.pattern
        );
        Ok(
            target.prepare("glob", summary, self.timeout, move |target, control| {
                let display = target.resolved.display();
                let mut output = SearchOutput::new(display, "files", limit);
                target.walk_files(args.hidden.unwrap_or(false), None, control, |path| {
                    let relative = path
                        .strip_prefix(target.resolved.absolute())
                        .expect("entry is below search root");
                    // `globset` normalizes platform separators to '/' when matching a path.
                    Ok(!matcher.is_match(relative)
                        || output.push(format_display_path(&target.workspace, path), false))
                })?;
                Ok(output
                    .finish(|| format!("{display} (0 files matched pattern '{}')", args.pattern)))
            }),
        )
    }
}
