//! Resolves tool targets to real paths and display paths for approval previews.

use std::{
    fs,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};

use felo_core::ToolError;

/// A single target shared by filesystem operations and tool previews.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedPath {
    absolute: PathBuf,
    display: String,
}

impl ResolvedPath {
    pub(crate) fn absolute(&self) -> &Path {
        &self.absolute
    }

    pub(crate) fn display(&self) -> &str {
        &self.display
    }
}

pub(crate) fn canonicalize_workspace(workspace_root: &Path) -> Result<PathBuf, ToolError> {
    let root = canonicalize(workspace_root)?;
    let metadata = fs::metadata(&root).map_err(|error| path_error(&root, error))?;
    if !metadata.is_dir() {
        return Err(path_error(&root, "workspace must be a directory"));
    }
    Ok(root)
}

pub(crate) fn format_display_path(canonical_root: &Path, target: &Path) -> String {
    match target.strip_prefix(canonical_root) {
        Ok(relative) if relative.as_os_str().is_empty() => ".".into(),
        Ok(relative) => relative
            .components()
            .map(|part| part.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/"),
        Err(_) => target.to_string_lossy().into_owned(),
    }
}

pub(crate) fn resolve_existing(
    workspace_root: &Path,
    raw: &str,
) -> Result<ResolvedPath, ToolError> {
    let CandidatePath { root, target } = CandidatePath::prepare(workspace_root, raw)?;
    let absolute = canonicalize(&target)?;
    let display = format_display_path(&root, &absolute);
    Ok(ResolvedPath { absolute, display })
}

pub(crate) fn resolve_for_create(
    workspace_root: &Path,
    raw: &str,
) -> Result<ResolvedPath, ToolError> {
    let CandidatePath { root, target } = CandidatePath::prepare(workspace_root, raw)?;
    require_missing(&target)?;

    // Symlinks in existing ancestors determine where `..` resolves.
    for ancestor in target.ancestors().skip(1) {
        match fs::symlink_metadata(ancestor) {
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(path_error(ancestor, error)),
            Ok(_) => {}
        }
        let canonical = canonicalize(ancestor)?;
        let metadata = fs::metadata(&canonical).map_err(|error| path_error(&canonical, error))?;
        if !metadata.is_dir() {
            return Err(path_error(ancestor, "ancestor must be a directory"));
        }

        let suffix = target.strip_prefix(ancestor).expect("target ancestor");
        let mut remaining = PathBuf::new();
        for part in suffix.components() {
            match part {
                Component::CurDir => {}
                Component::Normal(name) => remaining.push(name),
                _ => {
                    return Err(path_error(&target, "invalid path after existing ancestor"));
                }
            }
        }
        if remaining.as_os_str().is_empty() {
            return Err(path_error(&target, "missing path after existing ancestor"));
        }
        let absolute = canonical.join(remaining);
        require_missing(&absolute)?;
        return Ok(ResolvedPath {
            display: format_display_path(&root, &absolute),
            absolute,
        });
    }
    Err(path_error(&target, "no existing ancestor"))
}

struct CandidatePath {
    root: PathBuf,
    target: PathBuf,
}

impl CandidatePath {
    fn prepare(workspace_root: &Path, raw: &str) -> Result<Self, ToolError> {
        if raw.trim().is_empty() || raw.contains('\0') {
            return Err(ToolError::InvalidArguments(
                "path must be nonblank and contain no NUL bytes".into(),
            ));
        }
        let root = canonicalize_workspace(workspace_root)?;
        let path = Path::new(raw);
        let target = if path.is_absolute() {
            path.to_path_buf()
        } else {
            root.join(path)
        };
        Ok(Self { root, target })
    }
}

fn require_missing(path: &Path) -> Result<(), ToolError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(path_error(path, "path already exists")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(path_error(path, error)),
    }
}

fn canonicalize(path: &Path) -> Result<PathBuf, ToolError> {
    fs::canonicalize(path).map_err(|error| path_error(path, error))
}

pub(crate) fn verify_directory(path: &Path) -> Result<(), ToolError> {
    let changed = || {
        ToolError::OptimisticLockConflict(format!(
            "{}: directory changed since preparation",
            path.display()
        ))
    };
    match fs::canonicalize(path) {
        Ok(canonical) if canonical == path => {}
        Ok(_) => return Err(changed()),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Err(changed());
        }
        Err(error) => return Err(path_error(path, error)),
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(changed()),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Err(changed())
        }
        Err(error) => Err(path_error(path, error)),
    }
}

pub(crate) fn path_error(path: &Path, error: impl std::fmt::Display) -> ToolError {
    ToolError::ExecutionFailed(format!("{}: {error}", path.display()))
}
