//! Session journal and its in-memory implementation.

use std::{
    collections::{HashMap, hash_map::Entry},
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use felo_protocol::{
    ApprovalDecision, ApprovalId, AssistantBlock, BackgroundStartReason, CommittedInput, ErrorInfo,
    InputSource, ItemId, OpaqueBlock, SessionId, TaskSummary, TokenUsage, ToolCallId,
    ToolCallOutcome, ToolPreview, TurnId, TurnOutcome,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;

use crate::error::CoreError;

pub const JOURNAL_SCHEMA_VERSION: u32 = 1;

pub(crate) fn now_ms() -> Result<i64, CoreError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| CoreError::Store(error.to_string()))?;
    i64::try_from(elapsed.as_millis()).map_err(|error| CoreError::Store(error.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub id: SessionId,
    pub workspace_path: String,
    pub provider: String,
    pub model: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRecord {
    pub record_seq: u64,
    pub schema_version: u32,
    pub created_at_ms: i64,
    pub entry: JournalEntry,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JournalEntry {
    #[serde(deserialize_with = "deserialize_turn_started")]
    TurnStarted {
        turn_id: TurnId,
        inputs: Vec<CommittedInput>,
    },
    InputsCommitted {
        turn_id: TurnId,
        inputs: Vec<CommittedInput>,
    },
    AssistantMessageCommitted {
        turn_id: TurnId,
        item_id: ItemId,
        blocks: Vec<AssistantBlock>,
        opaque_blocks: Vec<OpaqueBlock>,
    },
    ToolCallProposed {
        turn_id: TurnId,
        item_id: ItemId,
        tool_call_id: ToolCallId,
        tool_name: String,
        arguments: Value,
    },
    /// Commit the prepared preview with the first approval request, execution intent,
    /// or early result.
    /// This journal entry leaves protocol events and turn phases unchanged.
    ToolCallPrepared {
        turn_id: TurnId,
        item_id: ItemId,
        preview: ToolPreview,
    },
    ApprovalRequested {
        turn_id: TurnId,
        item_id: ItemId,
        approval_id: ApprovalId,
    },
    ApprovalResolved {
        turn_id: TurnId,
        approval_id: ApprovalId,
        item_id: ItemId,
        decision: ApprovalDecision,
    },
    /// Commit execution intent before side effects so recovery can identify calls
    /// with unknown outcomes and avoid replaying them.
    ToolExecutionStarted {
        turn_id: TurnId,
        item_id: ItemId,
    },
    ToolExecutionFinished {
        turn_id: TurnId,
        item_id: ItemId,
        outcome: ToolCallOutcome,
    },
    /// Committed in the same batch immediately after the successful tool result.
    ScopedInstructionsLoaded {
        turn_id: TurnId,
        item_id: ItemId,
        source: String,
        content: String,
        truncated: bool,
    },
    BackgroundTaskStarted {
        task: TaskSummary,
        log_path: PathBuf,
        reason: BackgroundStartReason,
    },
    BackgroundTaskFinished {
        task: TaskSummary,
    },
    UsageRecorded {
        turn_id: TurnId,
        usage: TokenUsage,
    },
    ErrorRecorded {
        turn_id: TurnId,
        item_id: Option<ItemId>,
        error: ErrorInfo,
    },
    TurnFinished {
        turn_id: TurnId,
        outcome: TurnOutcome,
    },
}

fn deserialize_turn_started<'de, D>(
    deserializer: D,
) -> Result<(TurnId, Vec<CommittedInput>), D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged, deny_unknown_fields)]
    enum TurnStart {
        Batch {
            turn_id: TurnId,
            inputs: Vec<CommittedInput>,
        },
        Single {
            turn_id: TurnId,
            user_item_id: ItemId,
            text: String,
        },
    }

    Ok(match TurnStart::deserialize(deserializer)? {
        TurnStart::Batch { turn_id, inputs } => (turn_id, inputs),
        TurnStart::Single {
            turn_id,
            user_item_id,
            text,
        } => (
            turn_id,
            vec![CommittedInput {
                input_id: None,
                item_id: user_item_id,
                source: InputSource::User,
                text,
            }],
        ),
    })
}

/// Manages session metadata and reads and appends journal records in session order.
///
/// Each session's `record_seq` starts at 1 and is contiguous. Write records with
/// [`JOURNAL_SCHEMA_VERSION`] and validate the sequence and `schema_version` when
/// loading a journal. Return [`CoreError::InvalidHistory`] for malformed history
/// or unsupported record versions and [`CoreError::Store`] for storage failures.
///
/// A session mounted in a [`Harness`](crate::Harness) has that harness as its sole
/// writer. Other harnesses and callers must not write to the session while it is mounted.
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn create_session(&self, session: Session) -> Result<(), CoreError>;
    async fn get_session(&self, session_id: &SessionId) -> Result<Session, CoreError>;
    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError>;
    /// Updates a session's provider, model, and modification timestamp.
    async fn update_session_model(
        &self,
        session_id: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError>;
    async fn append_entry(
        &self,
        session_id: &SessionId,
        entry: JournalEntry,
    ) -> Result<JournalRecord, CoreError> {
        let [record] = self
            .append_entries(session_id, vec![entry])
            .await?
            .try_into()
            .map_err(|_| CoreError::Store("single append must return exactly one record".into()))?;
        Ok(record)
    }
    /// Atomically appends a transition and returns exactly one [`JournalRecord`]
    /// for each input entry, in input order. An empty batch still requires an
    /// existing session.
    async fn append_entries(
        &self,
        session_id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError>;
    async fn load_journal(&self, session_id: &SessionId) -> Result<Vec<JournalRecord>, CoreError>;
}

#[derive(Default)]
pub struct InMemorySessionStore {
    sessions: RwLock<HashMap<SessionId, (Session, Vec<JournalRecord>)>>,
}

impl InMemorySessionStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        match self.sessions.write().await.entry(session.id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert((session, Vec::new()));
                Ok(())
            }
            Entry::Occupied(entry) => Err(CoreError::SessionAlreadyExists(entry.key().clone())),
        }
    }

    async fn get_session(&self, session_id: &SessionId) -> Result<Session, CoreError> {
        self.sessions
            .read()
            .await
            .get(session_id)
            .map(|(session, _)| session.clone())
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        Ok(self
            .sessions
            .read()
            .await
            .values()
            .map(|(session, _)| session.clone())
            .collect())
    }

    async fn update_session_model(
        &self,
        session_id: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        let mut sessions = self.sessions.write().await;
        let (session, _) = sessions
            .get_mut(session_id)
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))?;
        session.updated_at_ms = now_ms()?;
        session.provider = provider;
        session.model = model;
        Ok(session.clone())
    }

    async fn append_entries(
        &self,
        session_id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        let mut sessions = self.sessions.write().await;
        let (session, records) = sessions
            .get_mut(session_id)
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))?;
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let created_at_ms = now_ms()?;
        // One write lock keeps sequence allocation, appends, and timestamp updates from interleaving.
        let first_seq = records.len() as u64 + 1;
        let appended: Vec<_> = entries
            .into_iter()
            .enumerate()
            .map(|(index, entry)| JournalRecord {
                record_seq: first_seq + index as u64,
                schema_version: JOURNAL_SCHEMA_VERSION,
                created_at_ms,
                entry,
            })
            .collect();
        records.extend(appended.iter().cloned());
        session.updated_at_ms = created_at_ms;
        Ok(appended)
    }

    async fn load_journal(&self, session_id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        self.sessions
            .read()
            .await
            .get(session_id)
            .map(|(_, records)| records.clone())
            .ok_or_else(|| CoreError::SessionNotFound(session_id.clone()))
    }
}
