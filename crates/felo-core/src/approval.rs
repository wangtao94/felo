//! 区分同步权限裁决与异步交互审批。

use std::{
    collections::{HashMap, hash_map::Entry},
    fmt,
    future::Future,
    path::Path,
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
    #[expect(dead_code, reason = "M0 默认裁决无需工作区根路径")]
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
            ToolAction::Read { .. } => PermissionVerdict::Allow,
            ToolAction::Create { .. } | ToolAction::Modify { .. } | ToolAction::Shell { .. } => {
                PermissionVerdict::Ask
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn deny_all(reason: impl Into<String>) -> Self {
        Self {
            denial_reason: Some(reason.into()),
        }
    }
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
