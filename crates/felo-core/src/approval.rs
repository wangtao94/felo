//! 将审批策略与工具执行解耦。

use async_trait::async_trait;
use felo_protocol::{ApprovalDecision, ApprovalRequest};
use tokio_util::sync::CancellationToken;

use crate::error::CoreError;

/// 根据确定的工具动作预览等待审批决定。
#[async_trait]
pub trait ApprovalGate: Send + Sync {
    async fn request(
        &self,
        request: ApprovalRequest,
        cancel: CancellationToken,
    ) -> Result<ApprovalDecision, CoreError>;
}

pub struct YoloApproveGate;

#[async_trait]
impl ApprovalGate for YoloApproveGate {
    async fn request(
        &self,
        _request: ApprovalRequest,
        cancel: CancellationToken,
    ) -> Result<ApprovalDecision, CoreError> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        Ok(ApprovalDecision::AllowOnce)
    }
}
