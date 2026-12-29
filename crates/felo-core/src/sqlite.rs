//! SQLite session metadata and append-only journal storage.

use std::{
    fmt::Display,
    path::Path,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use felo_protocol::SessionId;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::{
    error::CoreError,
    store::{JOURNAL_SCHEMA_VERSION, JournalEntry, JournalRecord, Session, SessionStore, now_ms},
};

/// A shared SQLite connection with serialized access and WAL for file databases.
#[derive(Clone)]
pub struct SqliteDb {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteDb {
    /// Opens or creates a database file. Its parent directory must already exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CoreError> {
        Self::initialize(Connection::open(path).map_err(store_error)?, "wal")
    }

    /// Opens an ephemeral database shared by clones of this handle.
    pub fn open_in_memory() -> Result<Self, CoreError> {
        Self::initialize(Connection::open_in_memory().map_err(store_error)?, "memory")
    }

    fn initialize(conn: Connection, expected_mode: &str) -> Result<Self, CoreError> {
        conn.execute_batch("PRAGMA busy_timeout = 5000;")
            .map_err(store_error)?;
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(store_error)?;
        if mode != expected_mode {
            return Err(CoreError::Store(format!(
                "expected SQLite journal mode {expected_mode}, got {mode}"
            )));
        }
        conn.execute_batch(
            "PRAGMA synchronous = NORMAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA foreign_keys = ON;

             CREATE TABLE IF NOT EXISTS sessions (
                 session_id TEXT PRIMARY KEY,
                 workspace_path TEXT NOT NULL,
                 provider TEXT NOT NULL,
                 model TEXT NOT NULL,
                 created_at_ms INTEGER NOT NULL,
                 updated_at_ms INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS journal_records (
                 session_id TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
                 record_seq INTEGER NOT NULL CHECK (record_seq >= 1),
                 schema_version INTEGER NOT NULL,
                 created_at_ms INTEGER NOT NULL,
                 payload_json TEXT NOT NULL,
                 PRIMARY KEY (session_id, record_seq)
             );",
        )
        .map_err(store_error)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T, CoreError> + Send + 'static,
    ) -> Result<T, CoreError> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = db.conn.lock().map_err(store_error)?;
            operation(&mut conn)
        })
        .await
        .map_err(store_error)?
    }
}

/// Stores session metadata and atomically appends journal batches in sequence order.
pub struct SqliteSessionStore {
    db: SqliteDb,
}

impl SqliteSessionStore {
    /// Creates a session store using the given database connection.
    pub fn new(db: SqliteDb) -> Self {
        Self { db }
    }
}

#[async_trait]
impl SessionStore for SqliteSessionStore {
    async fn create_session(&self, session: Session) -> Result<(), CoreError> {
        self.db
            .run(move |conn| {
                let inserted = conn
                    .execute(
                        "INSERT INTO sessions (
                             session_id, workspace_path, provider, model, created_at_ms, updated_at_ms
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                         ON CONFLICT (session_id) DO NOTHING",
                        params![
                            session.id.as_str(),
                            session.workspace_path,
                            session.provider,
                            session.model,
                            session.created_at_ms,
                            session.updated_at_ms,
                        ],
                    )
                    .map_err(store_error)?;
                if inserted == 0 {
                    return Err(CoreError::SessionAlreadyExists(session.id));
                }
                Ok(())
            })
            .await
    }

    async fn get_session(&self, session_id: &SessionId) -> Result<Session, CoreError> {
        let id = session_id.clone();
        self.db
            .run(move |conn| {
                conn.query_row(
                    "SELECT session_id, workspace_path, provider, model, created_at_ms, updated_at_ms
                     FROM sessions WHERE session_id = ?1",
                    [id.as_str()],
                    read_session,
                )
                .optional()
                .map_err(store_error)?
                .ok_or(CoreError::SessionNotFound(id))
            })
            .await
    }

    async fn list_sessions(&self) -> Result<Vec<Session>, CoreError> {
        self.db
            .run(|conn| {
                let mut stmt = conn
                    .prepare(
                        "SELECT session_id, workspace_path, provider, model, created_at_ms, updated_at_ms
                         FROM sessions ORDER BY updated_at_ms DESC, session_id ASC",
                    )
                    .map_err(store_error)?;
                stmt.query_map([], read_session)
                    .map_err(store_error)?
                    .collect::<Result<_, _>>()
                    .map_err(store_error)
            })
            .await
    }

    async fn update_session_model(
        &self,
        session_id: &SessionId,
        provider: String,
        model: String,
    ) -> Result<Session, CoreError> {
        let id = session_id.clone();
        self.db
            .run(move |conn| {
                conn.query_row(
                    "UPDATE sessions SET provider = ?1, model = ?2, updated_at_ms = ?3
                     WHERE session_id = ?4
                     RETURNING session_id, workspace_path, provider, model, created_at_ms, updated_at_ms",
                    params![provider, model, now_ms()?, id.as_str()],
                    read_session,
                )
                .optional()
                .map_err(store_error)?
                .ok_or(CoreError::SessionNotFound(id))
            })
            .await
    }

    async fn append_entries(
        &self,
        session_id: &SessionId,
        entries: Vec<JournalEntry>,
    ) -> Result<Vec<JournalRecord>, CoreError> {
        let id = session_id.clone();
        self.db
            .run(move |conn| {
                // Acquire the write lock before allocating sequences across connections.
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(store_error)?;
                require_session(&tx, &id)?;
                if entries.is_empty() {
                    tx.commit().map_err(store_error)?;
                    return Ok(Vec::new());
                }

                let first_seq: u64 = tx
                    .query_row(
                        "SELECT COALESCE(MAX(record_seq), 0) + 1
                         FROM journal_records WHERE session_id = ?1",
                        [id.as_str()],
                        |row| row.get(0),
                    )
                    .map_err(store_error)?;
                let created_at_ms = now_ms()?;
                let mut records = Vec::with_capacity(entries.len());
                {
                    let mut insert = tx
                        .prepare_cached(
                            "INSERT INTO journal_records (
                                 session_id, record_seq, schema_version, created_at_ms, payload_json
                             ) VALUES (?1, ?2, ?3, ?4, ?5)",
                        )
                        .map_err(store_error)?;
                    for (index, entry) in entries.into_iter().enumerate() {
                        let record_seq = first_seq + index as u64;
                        let payload = serde_json::to_string(&entry).map_err(store_error)?;
                        insert
                            .execute(params![
                                id.as_str(),
                                record_seq,
                                JOURNAL_SCHEMA_VERSION,
                                created_at_ms,
                                payload,
                            ])
                            .map_err(store_error)?;
                        records.push(JournalRecord {
                            record_seq,
                            schema_version: JOURNAL_SCHEMA_VERSION,
                            created_at_ms,
                            entry,
                        });
                    }
                }
                tx.execute(
                    "UPDATE sessions SET updated_at_ms = ?1 WHERE session_id = ?2",
                    params![created_at_ms, id.as_str()],
                )
                .map_err(store_error)?;
                tx.commit().map_err(store_error)?;
                Ok(records)
            })
            .await
    }

    async fn load_journal(&self, session_id: &SessionId) -> Result<Vec<JournalRecord>, CoreError> {
        let id = session_id.clone();
        self.db.run(move |conn| {
            // Read session existence and records from the same snapshot.
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .map_err(store_error)?;
            require_session(&tx, &id)?;
            let mut stmt = tx
                .prepare(
                    "SELECT record_seq, schema_version, created_at_ms, payload_json
                     FROM journal_records WHERE session_id = ?1 ORDER BY record_seq ASC",
                )
                .map_err(store_error)?;
            let mut rows = stmt.query([id.as_str()]).map_err(store_error)?;
            let mut records = Vec::new();
            while let Some(row) = rows.next().map_err(store_error)? {
                let record_seq: u64 = row.get(0).map_err(store_error)?;
                let schema_version: u32 = row.get(1).map_err(store_error)?;
                let expected_seq = records.len() as u64 + 1;
                if record_seq != expected_seq {
                    return Err(CoreError::InvalidHistory(format!(
                        "session {id}: expected record {expected_seq}, found {record_seq}"
                    )));
                }
                if schema_version != JOURNAL_SCHEMA_VERSION {
                    return Err(CoreError::InvalidHistory(format!(
                        "session {id} record {record_seq}: unsupported schema version {schema_version}"
                    )));
                }
                let payload: String = row.get(3).map_err(store_error)?;
                records.push(JournalRecord {
                    record_seq,
                    schema_version,
                    created_at_ms: row.get(2).map_err(store_error)?,
                    entry: serde_json::from_str(&payload).map_err(|error| {
                        CoreError::InvalidHistory(format!(
                            "session {id} record {record_seq}: invalid payload: {error}"
                        ))
                    })?,
                });
            }
            Ok(records)
        })
        .await
    }
}

fn require_session(conn: &Connection, id: &SessionId) -> Result<(), CoreError> {
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sessions WHERE session_id = ?1)",
            [id.as_str()],
            |row| row.get(0),
        )
        .map_err(store_error)?;
    if !exists {
        return Err(CoreError::SessionNotFound(id.clone()));
    }
    Ok(())
}

fn read_session(row: &Row<'_>) -> rusqlite::Result<Session> {
    Ok(Session {
        id: row.get::<_, String>(0)?.into(),
        workspace_path: row.get(1)?,
        provider: row.get(2)?,
        model: row.get(3)?,
        created_at_ms: row.get(4)?,
        updated_at_ms: row.get(5)?,
    })
}

fn store_error(error: impl Display) -> CoreError {
    CoreError::Store(error.to_string())
}
