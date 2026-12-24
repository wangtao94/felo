//! Creates a file exclusively after approval, preserving any existing target.

use std::{
    fs,
    io::{ErrorKind, Write as _},
    path::Path,
};

use async_trait::async_trait;
use felo_core::{PreparedToolCall, Tool, ToolAction, ToolContext, ToolError, ToolSpec};
use felo_protocol::{ToolOutput, ToolPreview};
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

use crate::{
    MAX_FILE_BYTES,
    diff::create_diff,
    path::{ResolvedPath, path_error, resolve_for_create, verify_directory},
    search::check_cancel,
};

pub struct WriteTool;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    path: String,
    content: String,
}

#[async_trait]
impl Tool for WriteTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write".into(),
            description: "Create a new file exclusively, creating missing parent directories. Never overwrite an existing file; use read and edit to modify it.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "content": {"type": "string", "description": "UTF-8 text up to 8 MiB, without NUL bytes."}
                },
                "required": ["path", "content"],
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
                "write expects a JSON object".into(),
            ));
        }
        let WriteArgs { path, content } = serde_json::from_value(args)
            .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
        if content.contains('\0') || content.len() > MAX_FILE_BYTES {
            return Err(ToolError::InvalidArguments(
                "content must be at most 8 MiB and contain no NUL bytes".into(),
            ));
        }
        let resolved = resolve_for_create(&ctx.workspace_root, &path)?;
        let parent = resolved
            .absolute()
            .parent()
            .expect("create target has a parent");
        let (_, missing) = existing_ancestor(parent)?;
        let diff = create_diff(resolved.display(), &content);
        check_cancel(&cancel)?;
        let mut summary = format!(
            "Create {} (+{}/-{} lines)",
            resolved.display(),
            diff.added,
            diff.removed
        );
        if missing > 0 {
            summary.push_str(&format!(
                " and create {missing} parent director{}",
                if missing == 1 { "y" } else { "ies" }
            ));
        }
        if diff.truncated {
            summary.push_str(" (diff truncated)");
        }
        let preview = ToolPreview {
            summary,
            detail: Some(diff.text),
            cwd: None,
            file_path: Some(resolved.display().to_owned()),
        };
        let action = ToolAction::Create {
            path: resolved.absolute().to_path_buf(),
        };
        Ok(PreparedToolCall::new(
            preview,
            action,
            move |cancel| async move {
                tokio::task::spawn_blocking(move || write_file(&resolved, &content, &cancel))
                    .await
                    .map_err(|error| {
                        ToolError::ExecutionFailed(format!("write task failed: {error}"))
                    })?
            },
        ))
    }
}

fn existing_ancestor(parent: &Path) -> Result<(&Path, usize), ToolError> {
    for (missing, ancestor) in parent.ancestors().enumerate() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => return Ok((ancestor, missing)),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(path_error(ancestor, error)),
        }
    }
    Err(path_error(parent, "no existing ancestor"))
}

fn write_file(
    resolved: &ResolvedPath,
    content: &str,
    cancel: &CancellationToken,
) -> Result<ToolOutput, ToolError> {
    check_cancel(cancel)?;
    let target = resolved.absolute();
    let conflict = || {
        ToolError::OptimisticLockConflict(format!("{}: target already exists", resolved.display()))
    };
    let io_error = |error| path_error(target, error);
    match fs::symlink_metadata(target) {
        Ok(_) => return Err(conflict()),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) if error.kind() == ErrorKind::NotADirectory => {
            return Err(ToolError::OptimisticLockConflict(format!(
                "{}: parent changed since preparation",
                resolved.display()
            )));
        }
        Err(error) => return Err(io_error(error)),
    }

    let parent = target.parent().expect("create target has a parent");
    let (ancestor, missing) = existing_ancestor(parent)?;
    // Validate existing ancestors before creating directories so a link added after approval cannot redirect the write.
    verify_directory(ancestor)?;
    check_cancel(cancel)?;
    if missing > 0 {
        fs::create_dir_all(parent).map_err(io_error)?;
        verify_directory(parent)?;
    }

    let mut temp = NamedTempFile::new_in(parent).map_err(io_error)?;
    temp.write_all(content.as_bytes()).map_err(io_error)?;
    temp.flush().map_err(io_error)?;
    temp.as_file().sync_all().map_err(io_error)?;
    verify_directory(parent)?;
    check_cancel(cancel)?;
    temp.persist_noclobber(target).map_err(|error| {
        if error.error.kind() == ErrorKind::AlreadyExists {
            conflict()
        } else {
            io_error(error.error)
        }
    })?;
    Ok(ToolOutput {
        content: format!("Created {}", resolved.display()),
        truncated: false,
        original_bytes: Some(content.len() as u64),
    })
}
