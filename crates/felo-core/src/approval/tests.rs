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
