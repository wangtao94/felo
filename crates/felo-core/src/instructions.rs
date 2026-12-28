//! Discovers bounded project instructions and formats them for model context.

use std::{
    collections::HashSet,
    fs::{self, File},
    io::Read,
    path::{MAIN_SEPARATOR, Path, PathBuf},
};

use felo_protocol::LoadedInstruction;

const DEFAULT_MAX_INSTRUCTION_FILE_BYTES: usize = 32 * 1024;
const DEFAULT_MAX_BASE_INSTRUCTION_BYTES: usize = 32 * 1024;
pub(crate) const DEFAULT_MAX_SCOPED_INSTRUCTION_BYTES: usize = 32 * 1024;

/// Project instruction text with its display path and truncation status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectInstruction {
    pub source: String,
    pub content: String,
    pub truncated: bool,
}

impl ProjectInstruction {
    pub(crate) fn summary(&self) -> LoadedInstruction {
        LoadedInstruction {
            source: self.source.clone(),
            bytes: self.content.len() as u64,
            truncated: self.truncated,
        }
    }
}

pub(crate) fn load_base(
    global_file: Option<&Path>,
    workspace_root: &Path,
) -> Vec<ProjectInstruction> {
    let mut instructions = Vec::new();
    let mut remaining = DEFAULT_MAX_BASE_INSTRUCTION_BYTES;
    let mut global_canonical = None;
    if let Some(path) = global_file.filter(|path| is_regular_file(path)) {
        global_canonical = path.canonicalize().ok();
        if let Some(instruction) = read_instruction(path, display_path(path), &mut remaining) {
            instructions.push(instruction);
        }
    }

    let Ok(root) = workspace_root.canonicalize() else {
        return instructions;
    };
    if !root.is_dir() {
        return instructions;
    }
    let search_root = root
        .ancestors()
        .find(|dir| fs::metadata(dir.join(".git")).is_ok_and(|m| m.is_dir() || m.is_file()))
        .unwrap_or(&root);
    let depth = root
        .strip_prefix(search_root)
        .expect("search root is an ancestor")
        .components()
        .count();
    let dirs: Vec<_> = root.ancestors().take(depth + 1).collect();
    for (levels_up, dir) in dirs.into_iter().enumerate().rev() {
        if remaining == 0 {
            break;
        }
        if let Some(path) = instruction_file(dir) {
            if global_canonical.as_ref().is_some_and(|global| {
                path.canonicalize()
                    .as_ref()
                    .is_ok_and(|local| local == global)
            }) {
                continue;
            }
            let source = format!(
                "{}{}",
                "../".repeat(levels_up),
                display_path(Path::new(path.file_name().expect("instruction filename")))
            );
            instructions.extend(read_instruction(&path, source, &mut remaining));
        }
    }
    instructions
}

pub(crate) fn load_scoped(
    workspace_root: &Path,
    target_path: &Path,
    is_dir: bool,
    ignored: &HashSet<String>,
    mut remaining_budget: usize,
) -> Vec<ProjectInstruction> {
    let mut instructions = Vec::new();
    if remaining_budget == 0 {
        return instructions;
    }
    let target_dir = if is_dir || target_path.is_dir() {
        Some(target_path)
    } else {
        target_path.parent()
    };
    let (Ok(root), Some(Ok(target))) = (
        workspace_root.canonicalize(),
        target_dir.map(Path::canonicalize),
    ) else {
        return instructions;
    };
    if !target.is_dir() || !target.starts_with(&root) {
        return instructions;
    }

    let dirs: Vec<_> = target.ancestors().take_while(|dir| *dir != root).collect();
    for dir in dirs.into_iter().rev() {
        if remaining_budget == 0 {
            break;
        }
        if let Some(path) = instruction_file(dir) {
            let source = display_path(
                path.strip_prefix(&root)
                    .expect("instruction is inside workspace"),
            );
            if !ignored.contains(&source) {
                instructions.extend(read_instruction(&path, source, &mut remaining_budget));
            }
        }
    }
    instructions
}

fn instruction_file(dir: &Path) -> Option<PathBuf> {
    ["AGENTS.md", "CLAUDE.md"]
        .into_iter()
        .map(|name| dir.join(name))
        .find(|path| is_regular_file(path))
}

fn is_regular_file(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|meta| meta.is_file())
}

fn display_path(path: &Path) -> String {
    path.to_string_lossy().replace(MAIN_SEPARATOR, "/")
}

fn read_instruction(
    path: &Path,
    source: String,
    remaining: &mut usize,
) -> Option<ProjectInstruction> {
    let limit = DEFAULT_MAX_INSTRUCTION_FILE_BYTES.min(*remaining);
    let mut buf = Vec::new();
    File::open(path)
        .ok()?
        .take((limit + 1) as u64)
        .read_to_end(&mut buf)
        .ok()?;
    let truncated = buf.len() > limit;
    buf.truncate(limit);
    let content = match std::str::from_utf8(&buf) {
        Ok(content) => content,
        Err(error) if truncated && error.error_len().is_none() => {
            std::str::from_utf8(&buf[..error.valid_up_to()]).ok()?
        }
        Err(_) => return None,
    };
    if content.trim().is_empty() {
        return None;
    }
    *remaining -= content.len();
    Some(ProjectInstruction {
        source,
        content: content.to_owned(),
        truncated,
    })
}

pub(crate) fn format_base(instructions: &[ProjectInstruction]) -> String {
    instructions
        .iter()
        .map(format_block)
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub(crate) fn format_scoped(instructions: &[ProjectInstruction]) -> String {
    format!(
        "<system-reminder>\n{}\n</system-reminder>",
        format_base(instructions)
    )
}

fn format_block(instruction: &ProjectInstruction) -> String {
    let source = instruction
        .source
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let mut block = format!("<project-instructions source=\"{source}\"");
    if instruction.truncated {
        block.push_str(" truncated=\"true\"");
    }
    block.push_str(">\n");
    block.push_str(&instruction.content);
    if instruction.truncated {
        block.push_str(&format!("\nInstruction file {source} was truncated."));
    }
    block.push_str("\n</project-instructions>");
    block
}
