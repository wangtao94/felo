//! 区分同步权限裁决与异步交互审批。

use std::{
    collections::{HashMap, hash_map::Entry},
    fmt, fs,
    future::Future,
    io::ErrorKind,
    path::{Component, Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
};

use felo_protocol::{ApprovalDecision, ApprovalId, ApprovalRequest};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{error::CoreError, tool::ToolAction};

pub(crate) struct PermissionInput<'a> {
    #[expect(dead_code, reason = "M0 默认裁决无需工具名")]
    pub(crate) tool_name: &'a str,
    pub(crate) action: &'a ToolAction,
    pub(crate) workspace_root: &'a Path,
}

pub(crate) enum PermissionVerdict {
    Allow,
    Ask,
    #[cfg_attr(not(test), expect(dead_code, reason = "默认策略尚无拒绝规则"))]
    Deny {
        reason: String,
    },
}

#[derive(Default)]
pub(crate) struct PermissionEvaluator {
    #[cfg(test)]
    denial_reason: Option<String>,
}

impl PermissionEvaluator {
    pub(crate) fn evaluate(&self, input: &PermissionInput<'_>) -> PermissionVerdict {
        #[cfg(test)]
        if let Some(reason) = &self.denial_reason {
            return PermissionVerdict::Deny {
                reason: reason.clone(),
            };
        }

        match input.action {
            ToolAction::Read { path } if is_within_workspace(path, input.workspace_root) => {
                PermissionVerdict::Allow
            }
            ToolAction::Read { .. }
            | ToolAction::Create { .. }
            | ToolAction::Modify { .. }
            | ToolAction::Shell { .. } => PermissionVerdict::Ask,
        }
    }

    #[cfg(test)]
    pub(crate) fn deny_all(reason: impl Into<String>) -> Self {
        Self {
            denial_reason: Some(reason.into()),
        }
    }
}

fn is_within_workspace(target: &Path, workspace_root: &Path) -> bool {
    let root = fs::canonicalize(workspace_root)
        .ok()
        .or_else(|| resolve_for_comparison(workspace_root));
    match (root, resolve_for_comparison(target)) {
        (Some(root), Some(path)) => path.starts_with(&root),
        _ => false,
    }
}

fn resolve_for_comparison(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }

    for ancestor in path.ancestors() {
        match fs::canonicalize(ancestor) {
            Ok(canonical) => {
                // 先解析真实祖先，再消解缺失路径中的 `..`，保留符号链接的实际指向。
                let suffix = path.strip_prefix(ancestor).expect("path ancestor");
                return normalize_absolute(&canonical.join(suffix));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // 只有确实缺失才回退，悬空链接和权限错误均交给审批。
                if !matches!(fs::symlink_metadata(ancestor), Err(error) if error.kind() == ErrorKind::NotFound)
                {
                    return None;
                }
            }
            Err(_) => return None,
        }
    }
    normalize_absolute(path)
}

fn normalize_absolute(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            _ => normalized.push(component.as_os_str()),
        }
    }
    Some(normalized)
}

type ApprovalFuture =
    Pin<Box<dyn Future<Output = Result<ApprovalDecision, CoreError>> + Send + 'static>>;

/// 发起审批请求。同步返回即表示已就绪接收决定（交互实现须在此完成等待者注册），
/// 确保外部收到审批事件后可立即提交决定。
pub trait ApprovalGate: Send + Sync {
    fn request(&self, request: ApprovalRequest) -> Result<PendingApproval, CoreError>;

    /// 向挂起的交互审批投递决定；无挂起实现默认返回 `false`。
    fn resolve(&self, _approval_id: &ApprovalId, _decision: ApprovalDecision) -> bool {
        false
    }
}

/// 持有审批决定的 Future，并统一处理等待期间的取消。
pub struct PendingApproval {
    decision: ApprovalFuture,
}

impl fmt::Debug for PendingApproval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingApproval").finish_non_exhaustive()
    }
}

impl PendingApproval {
    pub fn new<F>(decision: F) -> Self
    where
        F: Future<Output = Result<ApprovalDecision, CoreError>> + Send + 'static,
    {
        Self {
            decision: Box::pin(decision),
        }
    }

    pub fn immediate(decision: ApprovalDecision) -> Self {
        Self::new(std::future::ready(Ok(decision)))
    }

    pub async fn wait(self, cancel: CancellationToken) -> Result<ApprovalDecision, CoreError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(CoreError::Cancelled),
            result = self.decision => result,
        }
    }
}

type PendingRequests = Arc<Mutex<HashMap<ApprovalId, oneshot::Sender<ApprovalDecision>>>>;

struct PendingGuard {
    pending: PendingRequests,
    id: ApprovalId,
    rx: oneshot::Receiver<ApprovalDecision>,
}

impl PendingGuard {
    async fn wait(mut self) -> Result<ApprovalDecision, CoreError> {
        (&mut self.rx)
            .await
            .map_err(|_| CoreError::Approval("approval channel closed".into()))
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        let mut pending = self.pending.lock().unwrap();
        // 在锁内关闭接收端，避免已解决的等待者误删随后注册的同 ID 请求。
        self.rx.close();
        if pending
            .get(&self.id)
            .is_some_and(oneshot::Sender::is_closed)
        {
            pending.remove(&self.id);
        }
    }
}

#[derive(Default)]
pub struct InteractiveApprovalGate {
    pending: PendingRequests,
}

impl InteractiveApprovalGate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pending_count(&self) -> usize {
        self.pending.lock().unwrap().len()
    }
}

impl ApprovalGate for InteractiveApprovalGate {
    fn request(&self, request: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        let id = request.approval_id;
        let rx = {
            let mut pending = self.pending.lock().unwrap();
            let Entry::Vacant(entry) = pending.entry(id.clone()) else {
                return Err(CoreError::Approval(format!("duplicate approval id: {id}")));
            };
            let (tx, rx) = oneshot::channel();
            entry.insert(tx);
            rx
        };
        let guard = PendingGuard {
            pending: self.pending.clone(),
            id,
            rx,
        };
        Ok(PendingApproval::new(guard.wait()))
    }

    fn resolve(&self, approval_id: &ApprovalId, decision: ApprovalDecision) -> bool {
        let sender = self.pending.lock().unwrap().remove(approval_id);
        sender.is_some_and(|sender| sender.send(decision).is_ok())
    }
}

pub struct YoloApproveGate;

impl ApprovalGate for YoloApproveGate {
    fn request(&self, _request: ApprovalRequest) -> Result<PendingApproval, CoreError> {
        Ok(PendingApproval::immediate(ApprovalDecision::AllowOnce))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verdict(workspace_root: &Path, action: ToolAction) -> PermissionVerdict {
        PermissionEvaluator::default().evaluate(&PermissionInput {
            tool_name: "file tool",
            action: &action,
            workspace_root,
        })
    }

    #[test]
    fn reads_require_normalized_workspace_containment() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("virtual-workspace");
        let read = |path| verdict(&root, ToolAction::Read { path });
        for inside in [root.join("file"), root.join("missing/../file")] {
            assert!(matches!(read(inside), PermissionVerdict::Allow));
        }
        for outside in [
            temp.path().join("outside"),
            root.join("../outside"),
            temp.path().join("virtual-workspace-other/file"),
        ] {
            assert!(matches!(read(outside), PermissionVerdict::Ask));
        }
        assert!(matches!(
            verdict(
                Path::new("missing/relative/root"),
                ToolAction::Read {
                    path: root.join("file")
                }
            ),
            PermissionVerdict::Ask
        ));
    }

    #[cfg(unix)]
    #[test]
    fn virtual_workspace_under_a_symlinked_parent_allows_reads() {
        let temp = tempfile::tempdir().unwrap();
        let alias = temp.path().join("alias");
        let real = temp.path().join("real");
        fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let root = alias.join("virtual-ws");

        assert!(matches!(
            verdict(
                &root,
                ToolAction::Read {
                    path: root.join("file")
                }
            ),
            PermissionVerdict::Allow
        ));
    }

    #[test]
    fn relative_read_target_asks_even_if_it_exists_in_the_current_directory() {
        let root = std::env::current_dir().unwrap();
        let path = PathBuf::from("Cargo.toml");
        assert!(path.is_file());
        assert!(matches!(
            verdict(&root, ToolAction::Read { path }),
            PermissionVerdict::Ask
        ));
        assert!(matches!(
            verdict(
                Path::new("."),
                ToolAction::Read {
                    path: root.join("Cargo.toml")
                }
            ),
            PermissionVerdict::Allow
        ));
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_use_their_real_workspace_location() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("workspace");
        let outside = temp.path().join("outside");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(root.join("file"), "inside").unwrap();
        fs::write(outside.join("file"), "outside").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("escape")).unwrap();
        std::os::unix::fs::symlink(&root, temp.path().join("alias")).unwrap();
        std::os::unix::fs::symlink(outside.join("missing"), root.join("dangling")).unwrap();

        assert!(matches!(
            verdict(
                &temp.path().join("alias"),
                ToolAction::Read {
                    path: root.join("file")
                }
            ),
            PermissionVerdict::Allow
        ));
        for path in [
            root.join("escape/file"),
            root.join("escape/missing/file"),
            root.join("dangling/file"),
        ] {
            assert!(matches!(
                verdict(&root, ToolAction::Read { path }),
                PermissionVerdict::Ask
            ));
        }
    }

    #[test]
    fn writes_and_shell_always_ask() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("workspace");
        for path in [root.join("file"), temp.path().join("outside")] {
            for action in [
                ToolAction::Create { path: path.clone() },
                ToolAction::Modify { path },
            ] {
                assert!(matches!(verdict(&root, action), PermissionVerdict::Ask));
            }
        }
        assert!(matches!(
            verdict(
                &root,
                ToolAction::Shell {
                    cwd: root.clone(),
                    command: "pwd".into()
                }
            ),
            PermissionVerdict::Ask
        ));
    }

    #[tokio::test]
    async fn pending_guard_reports_closed_channel() {
        let (tx, rx) = oneshot::channel();
        let guard = PendingGuard {
            pending: PendingRequests::default(),
            id: "approval".into(),
            rx,
        };
        drop(tx);
        assert!(matches!(
            guard.wait().await,
            Err(CoreError::Approval(message)) if message == "approval channel closed"
        ));
    }
}
