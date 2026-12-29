//! Distinguishes tool errors the model can recover from, provider errors that end
//! the turn, and harness runtime errors.

use felo_protocol::{ErrorInfo, SessionId, ToolCallOutcome};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ToolError {
    #[error("{0}")]
    InvalidArguments(String),
    #[error("{0}")]
    OptimisticLockConflict(String),
    #[error("{0}")]
    ExecutionFailed(String),
    #[error("{0}")]
    Timeout(String),
    #[error("tool cancelled")]
    Cancelled,
}

impl ToolError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArguments(_) => "invalid_arguments",
            Self::OptimisticLockConflict(_) => "optimistic_lock_conflict",
            Self::ExecutionFailed(_) => "execution_failed",
            Self::Timeout(_) => "timeout",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn into_outcome(self) -> ToolCallOutcome {
        if matches!(self, Self::Cancelled) {
            return ToolCallOutcome::CancelledDuringExecution;
        }
        ToolCallOutcome::Failed {
            code: self.code().into(),
            message: self.to_string(),
        }
    }
}

#[derive(Debug, Error)]
pub enum ProviderError {
    #[error("{0}")]
    Auth(String),
    #[error("{0}")]
    RateLimited(String),
    #[error("{0}")]
    Network(String),
    #[error("{0}")]
    StreamBroken(String),
    #[error("{0}")]
    Protocol(String),
}

impl ProviderError {
    pub fn to_error_info(&self) -> ErrorInfo {
        // Provider errors end the current turn. Callers can start a new turn after transient failures.
        let (code, recoverable) = match self {
            Self::Auth(_) => ("auth", false),
            Self::RateLimited(_) => ("rate_limited", true),
            Self::Network(_) => ("network", true),
            Self::StreamBroken(_) => ("stream_broken", true),
            Self::Protocol(_) => ("protocol", false),
        };
        ErrorInfo {
            code: code.into(),
            message: self.to_string(),
            recoverable,
            params: Default::default(),
        }
    }
}

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("session not found: {0}")]
    SessionNotFound(SessionId),
    #[error("session already exists: {0}")]
    SessionAlreadyExists(SessionId),
    #[error("session busy: {0}")]
    SessionBusy(SessionId),
    #[error("unsupported provider: {provider}{}", session_id.as_ref().map(|id| format!(" (session {id})")).unwrap_or_default())]
    UnsupportedProvider {
        session_id: Option<SessionId>,
        provider: String,
    },
    /// The harness control channel is closed.
    #[error("harness closed")]
    HarnessClosed,
    #[error("session store: {0}")]
    Store(String),
    #[error("invalid journal history: {0}")]
    InvalidHistory(String),
    #[error("approval: {0}")]
    Approval(String),
    #[error("cancelled")]
    Cancelled,
}
