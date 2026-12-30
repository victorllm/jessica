//! Event-sourced persistence for Jessica sessions.
//!
//! [`EventStore`] appends [`AgentEvent`]s to a SQLite table in per-session
//! sequence order and reads them back without rewriting the log. The table is
//! append-only at the database level: triggers reject `UPDATE` and `DELETE`.
//!
//! Each row carries the session id, a one-based sequence number, the serde type
//! tag, the exact JSON payload, and a caller-supplied millisecond timestamp:
//!
//! | column | meaning |
//! | --- | --- |
//! | `session_id` | owning session |
//! | `seq` | one-based position within the session |
//! | `event_type` | serde tag such as `tool_call_finished` |
//! | `payload_json` | serialized [`AgentEvent`] |
//! | `timestamp` | milliseconds since the Unix epoch |
//!
//! The store also keeps immutable session bootstrap metadata (the system and
//! user messages a session started with) in a `sessions` table. `AgentEvent`
//! has no user-message variant, so those messages cannot be recovered from the
//! event log alone; recording them separately lets recovery rebuild the exact
//! conversation without changing the frozen core event model.
//!
//! The API is synchronous because SQLite is synchronous. Callers inside a Tokio
//! runtime must invoke it through `tokio::task::spawn_blocking`, and the store
//! never reads the host clock itself so callers control event timestamps.
//!
//! File databases use WAL journaling with `synchronous = FULL`. WAL lets
//! readers proceed while the single writer commits, and every commit is
//! fsynced; the `-wal` and `-shm` sidecars exist while the store is open and a
//! clean close checkpoints and removes them. In-memory databases keep the
//! `memory` journal mode.
//!
//! [`MemoryLog`] is the append-only storage foundation for layered memory. It
//! stores raw entries scoped by session and workspace, indexes them with FTS5,
//! and permits only one-way soft deletion.
//!
//! [`Embedder`] and [`VectorIndex`] add the deterministic vector layer:
//! [`DeterministicEmbedder`] produces reproducible, non-semantic vectors and
//! [`BruteForceIndex`] ranks stored vectors by cosine similarity.
//!
//! [`SqliteMemoryStore`] is the asynchronous adapter that implements the frozen
//! [`jessica_core::memory::MemoryStore`] contract. It fuses short-term session
//! entries, mid-term workspace keyword matches, and long-term vector matches
//! with reciprocal rank fusion while degrading individual failures to warnings.

#![allow(deprecated)]
#![deny(missing_docs)]

mod audit;
mod data_lifecycle;
mod embedding;
mod fts_query;
mod lifecycle;
mod memory_log;
mod memory_store;
mod skill_jobs;
mod skill_log;
mod trace_chain;
mod trace_store;
mod workspace;

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use jessica_core::types::{AgentEvent, Message, SessionId};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use thiserror::Error;

pub use audit::{
    MAX_AUDIT_ROWS, TraceAuditClosedMismatch, TraceAuditHeadMismatch, TraceAuditReport,
    TraceAuditSeq, TraceAuditTombstoneConflict,
};
pub use data_lifecycle::{
    DataOperation, DataOperationKind, DataOperationStatus, DataReceipt, DataReceiptStatus,
    DataStore, NewDataOperation, NewDataReceipt,
};
pub use embedding::{
    BruteForceIndex, DeterministicEmbedder, EmbedError, Embedder, VectorError, VectorIndex,
    VectorIndexError, VectorMatch, decode_vector, encode_vector,
};
pub use lifecycle::{
    ForgetReport, ForgetRequest, LifecycleTurn, LifecycleTurnRequest, PruneReport, PruneRequest,
    SkippedTurn, TombstoneKind, TraceTombstone, TraceTurnMetrics, lifecycle_digest,
};
pub use memory_log::{
    MemoryEntryId, MemoryLog, MemoryLogError, MemoryRecord, NewMemoryEntry, WorkspaceScope,
};
pub use memory_store::{RecallRequest, SqliteMemoryStore, SqliteMemoryStoreError};
pub use skill_jobs::{
    MAX_LAST_ERROR_BYTES, MAX_SOURCE_JSON_BYTES, NewSkillJob, SKILL_JOB_EVENT_ATTEMPT_FAILED,
    SKILL_JOB_EVENT_CLAIMED, SKILL_JOB_EVENT_COMPLETED, SKILL_JOB_EVENT_ENQUEUED,
    SKILL_JOB_EVENT_FAILED, SKILL_JOB_EVENT_RECLAIMED, SKILL_JOB_EVENT_SKILL_WRITTEN,
    SKILL_JOB_EVENT_VERSION, SkillJob, SkillJobAttemptFailedEvent, SkillJobClaimedEvent,
    SkillJobCompletedEvent, SkillJobEnqueuedEvent, SkillJobError, SkillJobEvent,
    SkillJobFailedEvent, SkillJobId, SkillJobReclaimedEvent, SkillJobSkillWrittenEvent,
    SkillJobStatus, SkillProjectionRebuild, register_skill_job_event_schemas, skill_job_key,
};
pub use skill_log::{
    NewSkill, Skill, SkillId, SkillLog, SkillLogError, SkillSource, SkillStatus, SqliteSkillStore,
    SqliteSkillStoreError,
};
pub use trace_store::{
    StoredTraceEvent, StoredTraceTurn, TraceEvidenceEntry, TraceTurnSummary, TracedWrite,
    trace_bundle_digest, verify_exported_trace,
};

/// SQLite schema and the append-only guards installed on every open.
const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq >= 1),
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    PRIMARY KEY (session_id, seq)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS events_append_only_update
BEFORE UPDATE ON events
BEGIN
    SELECT RAISE(ABORT, 'events are append-only: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS events_append_only_delete
BEFORE DELETE ON events
WHEN NOT EXISTS (
    SELECT 1 FROM forgotten_sessions WHERE session_id = OLD.session_id
)
BEGIN
    SELECT RAISE(ABORT, 'events require a forgotten-session receipt to delete');
END;

CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    messages_json TEXT NOT NULL,
    started_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS sessions_append_only_update
BEFORE UPDATE ON sessions
BEGIN
    SELECT RAISE(ABORT, 'sessions are immutable: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS sessions_append_only_delete
BEFORE DELETE ON sessions
WHEN NOT EXISTS (
    SELECT 1 FROM forgotten_sessions WHERE session_id = OLD.session_id
)
BEGIN
    SELECT RAISE(ABORT, 'sessions require a forgotten-session receipt to delete');
END;
"#;

/// How long SQLite waits for a competing writer before returning `Busy`.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Schema version stored in the event database's `user_version` pragma.
///
/// Version 1 adds the versioned trace tables without changing or rewriting the
/// legacy `events` and `sessions` tables. Version 2 adds the append-only
/// `trace_chain` table and backfills one SHA-256 link per existing trace entry.
/// Version 3 adds `trace_tombstones` and `forgotten_sessions`; the delete
/// triggers now require these receipts, so ordinary deletes remain rejected.
/// Version 4 adds `data_operations` and `data_receipts` for cross-store
/// lifecycle auditing. Migrations are applied one version at a time inside a
/// transaction; a schema change bumps this constant and adds the matching arm
/// in `apply_migration`.
const SCHEMA_VERSION: i64 = 4;

/// Milliseconds since the Unix epoch, supplied by the caller.
///
/// The store never reads the host clock itself. Recording an explicit timestamp
/// keeps event capture deterministic and lets replay preserve the original
/// wall-clock values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Creates a timestamp from milliseconds since the Unix epoch.
    pub const fn from_millis(millis: i64) -> Self {
        Self(millis)
    }

    /// Returns milliseconds since the Unix epoch.
    pub const fn as_millis(self) -> i64 {
        self.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// One event recovered from the store.
///
/// The exact JSON text is retained alongside the decoded event so replay and
/// audit paths can reproduce the persisted bytes without re-serializing.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    /// Owning session.
    session_id: SessionId,
    /// One-based position within the session.
    seq: u64,
    /// Serde tag of the event.
    event_type: String,
    /// Exact JSON text persisted in the store.
    payload_json: String,
    /// Caller-supplied event timestamp.
    timestamp: Timestamp,
    /// Decoded event.
    event: AgentEvent,
}

impl StoredEvent {
    /// Returns the session this event belongs to.
    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// Returns the one-based position within the session's event stream.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Returns the serde tag of the event, such as `"tool_call_finished"`.
    pub fn event_type(&self) -> &str {
        &self.event_type
    }

    /// Returns the exact JSON text persisted in the store.
    pub fn payload_json(&self) -> &str {
        &self.payload_json
    }

    /// Returns the caller-supplied event timestamp.
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Returns the decoded event.
    pub fn event(&self) -> &AgentEvent {
        &self.event
    }
}

/// Append-only event log backed by SQLite.
///
/// Opening a database installs or migrates the schema and enables WAL
/// journaling with `synchronous = FULL` for file databases. Appends allocate
/// the next sequence number in a transaction; reads never modify the log.
#[derive(Debug)]
pub struct EventStore {
    /// SQLite connection used for every operation on this store.
    connection: Connection,
}

impl EventStore {
    /// Opens or creates a database at `path`.
    ///
    /// Missing parent directories are not created. The schema and append-only
    /// triggers are installed or migrated if needed, and file databases use WAL
    /// journaling with `synchronous = FULL`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, EventStoreError> {
        let path = path.as_ref();
        let existed = path.exists();
        let connection = Connection::open(path).map_err(|source| EventStoreError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        let store = Self::initialize(connection)?;
        if !existed {
            set_private_file_permissions(path)?;
        }
        Ok(store)
    }

    /// Opens a private in-memory database, primarily for tests and short-lived
    /// tools.
    pub fn open_in_memory() -> Result<Self, EventStoreError> {
        let connection = Connection::open_in_memory().map_err(EventStoreError::InMemory)?;
        Self::initialize(connection)
    }

    /// Opens an existing database without creating, migrating, or modifying it.
    ///
    /// This is the audit path used by `jessica trace verify` and
    /// `jessica trace digest`. Unlike [`EventStore::open`], a missing file is an
    /// error rather than a new database, and a database without the current
    /// trace schema is rejected instead of being upgraded. A database written by
    /// the previous schema version must be opened once by a current read-write
    /// build to run the trace-chain migration; auditing never migrates evidence
    /// itself. Databases written by a newer build are rejected for the same
    /// reason as [`EventStore::open`].
    ///
    /// The database is opened through a `file:...?mode=ro&immutable=1` URI, so
    /// SQLite takes no locks and never creates `-shm` or `-wal` sidecars. This
    /// makes the audit usable on a read-only directory. `immutable=1` also
    /// ignores uncheckpointed WAL frames, so a non-empty `-wal` sidecar is
    /// rejected with [`EventStoreError::PendingWal`] instead of silently
    /// omitting committed events. The path must be valid UTF-8.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, EventStoreError> {
        let path = path.as_ref();
        reject_pending_wal(path)?;
        let uri = immutable_uri(path)?;
        let connection = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(|source| EventStoreError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        connection
            .busy_timeout(BUSY_TIMEOUT)
            .map_err(EventStoreError::Schema)?;
        validate_audit_connection(&connection, path)?;
        Ok(Self { connection })
    }

    /// Opens an audit view even when a writer left committed WAL frames.
    ///
    /// A clean database is opened through [`EventStore::open_read_only`]:
    /// immutable, lock-free, and without creating sidecars. A non-empty `-wal`
    /// sidecar cannot be read by `immutable=1`, so this method copies a
    /// consistent snapshot of the committed state into a private in-memory
    /// database with SQLite's online backup API. The source database and its
    /// WAL are never modified; when the directory is writable, SQLite may
    /// create or reuse the `-shm` sidecar needed to read the WAL. A read-only
    /// directory that cannot provide the SHM state returns
    /// [`EventStoreError::AuditSnapshot`].
    ///
    /// The returned store is a snapshot: mutations through it affect only the
    /// in-memory copy.
    pub fn open_audit(path: impl AsRef<Path>) -> Result<Self, EventStoreError> {
        let path = path.as_ref();
        if pending_wal_bytes(path)?.is_none() {
            return Self::open_read_only(path);
        }
        let uri = read_only_uri(path, false)?;
        let source = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(|source| EventStoreError::AuditSnapshot {
            path: path.to_path_buf(),
            source,
        })?;
        source
            .busy_timeout(BUSY_TIMEOUT)
            .map_err(|source| EventStoreError::AuditSnapshot {
                path: path.to_path_buf(),
                source,
            })?;

        let mut destination = Connection::open_in_memory().map_err(EventStoreError::InMemory)?;
        {
            let backup =
                rusqlite::backup::Backup::new(&source, &mut destination).map_err(|source| {
                    EventStoreError::AuditSnapshot {
                        path: path.to_path_buf(),
                        source,
                    }
                })?;
            backup
                .run_to_completion(100, Duration::from_millis(10), None)
                .map_err(|source| EventStoreError::AuditSnapshot {
                    path: path.to_path_buf(),
                    source,
                })?;
        }
        drop(source);
        validate_audit_connection(&destination, path)?;
        Ok(Self {
            connection: destination,
        })
    }

    /// Installs or upgrades the schema, enables WAL, and wraps the connection.
    ///
    /// The schema version is read before any write, so a database from a newer
    /// build is rejected without changing its journal mode. Databases written
    /// before trace support report `user_version = 0`; they gain the trace
    /// tables without any event rewrite. Migrations and their `user_version`
    /// updates commit in one transaction.
    fn initialize(mut connection: Connection) -> Result<Self, EventStoreError> {
        connection
            .busy_timeout(BUSY_TIMEOUT)
            .map_err(EventStoreError::Schema)?;
        let version = read_user_version(&connection)?;
        if version > SCHEMA_VERSION {
            return Err(EventStoreError::UnsupportedVersion {
                found: version,
                supported: SCHEMA_VERSION,
            });
        }
        configure_wal(&connection)?;
        install_schema(&mut connection, version)?;
        Ok(Self { connection })
    }

    /// Records the immutable bootstrap messages for `session_id`.
    ///
    /// Recording the same session with byte-identical messages twice is
    /// idempotent. Recording different messages for an existing session returns
    /// [`EventStoreError::SessionConflict`] and leaves the original metadata in
    /// place.
    pub fn record_session(
        &mut self,
        session_id: &SessionId,
        messages: &[Message],
        timestamp: Timestamp,
    ) -> Result<(), EventStoreError> {
        let messages_json = serde_json::to_string(messages)?;
        let transaction = self
            .connection
            .transaction()
            .map_err(|source| session_error(session_id, source))?;
        transaction
            .execute(
                "INSERT OR IGNORE INTO sessions (session_id, messages_json, started_at) \
                 VALUES (?1, ?2, ?3)",
                params![session_id.as_str(), messages_json, timestamp.as_millis()],
            )
            .map_err(|source| session_error(session_id, source))?;
        let stored: String = transaction
            .query_row(
                "SELECT messages_json FROM sessions WHERE session_id = ?1",
                [session_id.as_str()],
                |row| row.get(0),
            )
            .map_err(|source| session_error(session_id, source))?;
        if stored != messages_json {
            return Err(EventStoreError::SessionConflict {
                session_id: session_id.to_string(),
            });
        }
        transaction
            .commit()
            .map_err(|source| session_error(session_id, source))?;
        Ok(())
    }

    /// Returns the bootstrap messages recorded for `session_id`.
    ///
    /// Returns `None` when the session has no metadata row.
    pub fn session_messages(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<Vec<Message>>, EventStoreError> {
        let messages_json: Option<String> = self
            .connection
            .query_row(
                "SELECT messages_json FROM sessions WHERE session_id = ?1",
                [session_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| session_error(session_id, source))?;
        messages_json
            .map(|json| {
                serde_json::from_str(&json).map_err(|source| EventStoreError::SessionDecode {
                    session_id: session_id.to_string(),
                    source,
                })
            })
            .transpose()
    }

    /// Appends `event` to `session_id`'s stream and returns the stored record.
    ///
    /// Sequence numbers start at 1 and are allocated inside a transaction, so
    /// the log for a session has no gaps. Any append error leaves the log
    /// unchanged.
    pub fn append(
        &mut self,
        session_id: &SessionId,
        event: &AgentEvent,
        timestamp: Timestamp,
    ) -> Result<StoredEvent, EventStoreError> {
        let transaction = self
            .connection
            .transaction()
            .map_err(|source| append_error(session_id, source))?;
        let stored = append_in_transaction(&transaction, session_id, event, timestamp)?;
        transaction
            .commit()
            .map_err(|source| append_error(session_id, source))?;
        Ok(stored)
    }

    /// Returns every event for `session_id` in ascending sequence order.
    ///
    /// Payloads are decoded on read. A payload that is not a valid
    /// [`AgentEvent`], or whose tag disagrees with the stored `event_type`,
    /// produces an error instead of silently skipping the row.
    pub fn events(&self, session_id: &SessionId) -> Result<Vec<StoredEvent>, EventStoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT seq, event_type, payload_json, timestamp FROM events \
                 WHERE session_id = ?1 ORDER BY seq ASC",
            )
            .map_err(|source| read_error(session_id, source))?;
        let mut rows = statement
            .query([session_id.as_str()])
            .map_err(|source| read_error(session_id, source))?;

        let mut events = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| read_error(session_id, source))?
        {
            let seq_value: i64 = row
                .get(0)
                .map_err(|source| read_error(session_id, source))?;
            let seq = u64::try_from(seq_value).map_err(|_| EventStoreError::Sequence {
                session_id: session_id.to_string(),
                value: seq_value,
            })?;
            let stored_type: String = row
                .get(1)
                .map_err(|source| read_error(session_id, source))?;
            let payload_json: String = row
                .get(2)
                .map_err(|source| read_error(session_id, source))?;
            let timestamp_millis: i64 = row
                .get(3)
                .map_err(|source| read_error(session_id, source))?;
            let event: AgentEvent =
                serde_json::from_str(&payload_json).map_err(|source| EventStoreError::Decode {
                    session_id: session_id.to_string(),
                    seq,
                    source,
                })?;
            let payload_type = event_type_tag(&event);
            if payload_type != stored_type {
                return Err(EventStoreError::EventTypeMismatch {
                    session_id: session_id.to_string(),
                    seq,
                    stored: stored_type,
                    payload: payload_type.to_owned(),
                });
            }
            events.push(StoredEvent {
                session_id: session_id.clone(),
                seq,
                event_type: stored_type,
                payload_json,
                timestamp: Timestamp::from_millis(timestamp_millis),
                event,
            });
        }
        Ok(events)
    }

    /// Returns the highest sequence number stored for `session_id`.
    ///
    /// Returns `None` when the session has no events.
    pub fn last_seq(&self, session_id: &SessionId) -> Result<Option<u64>, EventStoreError> {
        let value: Option<i64> = self
            .connection
            .query_row(
                "SELECT MAX(seq) FROM events WHERE session_id = ?1",
                [session_id.as_str()],
                |row| row.get(0),
            )
            .map_err(|source| read_error(session_id, source))?;
        match value {
            None => Ok(None),
            Some(value) => u64::try_from(value)
                .map(Some)
                .map_err(|_| EventStoreError::Sequence {
                    session_id: session_id.to_string(),
                    value,
                }),
        }
    }
}

/// Applies pending migrations, then repairs the current schema idempotently.
///
/// Each migration runs inside its own transaction together with the
/// `user_version` update, so an interrupted or failing upgrade leaves the
/// previous version intact. A database already at [`SCHEMA_VERSION`] only gets
/// `IF NOT EXISTS` structural repair; data repair, including chain backfill, is
/// confined to migrations and never rewrites or recomputes evidence on an
/// ordinary open.
fn install_schema(connection: &mut Connection, version: i64) -> Result<(), EventStoreError> {
    let mut current = version;
    while current < SCHEMA_VERSION {
        let next = current + 1;
        let transaction = connection.transaction().map_err(EventStoreError::Schema)?;
        apply_migration(&transaction, next)?;
        transaction
            .pragma_update(None, "user_version", next)
            .map_err(EventStoreError::Schema)?;
        transaction.commit().map_err(EventStoreError::Schema)?;
        current = next;
    }

    if version == SCHEMA_VERSION {
        let transaction = connection.transaction().map_err(EventStoreError::Schema)?;
        repair_schema(&transaction)?;
        transaction.commit().map_err(EventStoreError::Schema)?;
    }
    Ok(())
}

/// Applies the schema changes for one target version inside `transaction`.
fn apply_migration(
    transaction: &rusqlite::Transaction<'_>,
    version: i64,
) -> Result<(), EventStoreError> {
    match version {
        1 => {
            lifecycle::install(transaction)?;
            transaction
                .execute_batch(SCHEMA)
                .map_err(EventStoreError::Schema)?;
            trace_store::install(transaction)
        }
        2 => {
            trace_chain::install(transaction)?;
            trace_chain::backfill(transaction)
        }
        3 => install_v3_guards(transaction),
        4 => data_lifecycle::install(transaction),
        _ => Err(EventStoreError::MigrationUnavailable { version }),
    }
}

/// Replaces the four append-only delete triggers with tombstone guards.
fn install_v3_guards(transaction: &rusqlite::Transaction<'_>) -> Result<(), EventStoreError> {
    transaction
        .execute_batch(
            "DROP TRIGGER IF EXISTS events_append_only_delete;\
             DROP TRIGGER IF EXISTS sessions_append_only_delete;\
             DROP TRIGGER IF EXISTS trace_events_append_only_delete;\
             DROP TRIGGER IF EXISTS trace_heads_append_only_delete;\
             DROP TRIGGER IF EXISTS trace_chain_append_only_delete;",
        )
        .map_err(EventStoreError::Schema)?;
    lifecycle::install(transaction)?;
    transaction
        .execute_batch(SCHEMA)
        .map_err(EventStoreError::Schema)?;
    trace_store::install(transaction)?;
    trace_chain::install(transaction)
}

/// Reinstalls the current schema's tables and triggers without touching data.
///
/// The repair is intentionally limited to `IF NOT EXISTS` DDL. It never
/// backfills, recomputes, or repairs chain rows, so a missing or edited chain
/// link remains a detectable audit failure.
fn repair_schema(transaction: &rusqlite::Transaction<'_>) -> Result<(), EventStoreError> {
    install_v3_guards(transaction)?;
    data_lifecycle::install(transaction)
}

/// Configures WAL journaling and full write durability on a writable connection.
///
/// File databases must report `wal`; in-memory databases report `memory`.
/// `synchronous = FULL` makes every commit fsync the WAL, trading throughput for
/// durability.
fn configure_wal(connection: &Connection) -> Result<(), EventStoreError> {
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .map_err(EventStoreError::Schema)?;
    let journal_mode: String = connection
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .map_err(EventStoreError::Schema)?;
    if journal_mode != "wal" && journal_mode != "memory" {
        return Err(EventStoreError::JournalMode {
            found: journal_mode,
        });
    }
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(EventStoreError::Schema)?;
    Ok(())
}

/// Reads the database's `user_version` pragma.
fn read_user_version(connection: &Connection) -> Result<i64, EventStoreError> {
    connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(EventStoreError::Schema)
}

/// Validates that an audit connection has the current trace schema.
fn validate_audit_connection(connection: &Connection, path: &Path) -> Result<(), EventStoreError> {
    let version = read_user_version(connection)?;
    if version > SCHEMA_VERSION {
        return Err(EventStoreError::UnsupportedVersion {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    if version == 0 {
        return Err(EventStoreError::TraceSchemaMissing {
            path: path.to_path_buf(),
            version,
        });
    }
    if version < SCHEMA_VERSION {
        return Err(EventStoreError::TraceSchemaOutdated {
            path: path.to_path_buf(),
            found: version,
            required: SCHEMA_VERSION,
        });
    }
    let trace_table_count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master \
             WHERE type = 'table' AND name IN ('trace_events', 'trace_heads', 'trace_chain')",
            [],
            |row| row.get(0),
        )
        .map_err(EventStoreError::Schema)?;
    if trace_table_count != 3 {
        return Err(EventStoreError::TraceSchemaMissing {
            path: path.to_path_buf(),
            version,
        });
    }
    Ok(())
}

/// Returns the size of a non-empty `-wal` sidecar, if any.
fn pending_wal_bytes(path: &Path) -> Result<Option<u64>, EventStoreError> {
    let wal = sidecar_path(path, "-wal");
    match std::fs::metadata(&wal) {
        Ok(metadata) if metadata.len() > 0 => Ok(Some(metadata.len())),
        Ok(_) => Ok(None),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(EventStoreError::WalInspect { path: wal, source }),
    }
}

/// Rejects a database with uncheckpointed WAL frames before an immutable audit
/// open.
///
/// `immutable=1` ignores the WAL entirely, so opening while frames are pending
/// would return a silently stale snapshot. A missing or zero-length sidecar is
/// safe: it contains no frames.
fn reject_pending_wal(path: &Path) -> Result<(), EventStoreError> {
    match pending_wal_bytes(path)? {
        Some(bytes) => Err(EventStoreError::PendingWal {
            path: path.to_path_buf(),
            bytes,
        }),
        None => Ok(()),
    }
}

/// Builds a read-only URI for an audit connection.
///
/// The path is percent-encoded so URI separators such as `?`, `#`, and `%`
/// remain part of the file name, and a UTF-8 path is required so the encoding is
/// lossless.
fn read_only_uri(path: &Path, immutable: bool) -> Result<String, EventStoreError> {
    let raw = path.to_str().ok_or_else(|| EventStoreError::NonUtf8Path {
        path: path.to_path_buf(),
    })?;
    let mut uri = String::with_capacity(raw.len() + 24);
    uri.push_str("file:");
    for &byte in raw.as_bytes() {
        if matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' | b':'
        ) {
            uri.push(char::from(byte));
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            uri.push('%');
            uri.push(char::from(HEX[usize::from(byte >> 4)]));
            uri.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    uri.push_str(if immutable {
        "?mode=ro&immutable=1"
    } else {
        "?mode=ro"
    });
    Ok(uri)
}

/// Builds the read-only `immutable` URI used by the strict audit path.
fn immutable_uri(path: &Path) -> Result<String, EventStoreError> {
    read_only_uri(path, true)
}

/// Restricts a newly created evidence file to its owner on Unix.
fn set_private_file_permissions(path: &Path) -> Result<(), EventStoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(
            |source| EventStoreError::Permissions {
                path: path.to_path_buf(),
                source,
            },
        )?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Returns the path of a SQLite sidecar file such as `-wal`.
fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

/// Returns the next legacy event sequence for `session_id` inside a transaction.
///
/// Batch writers query this once per session and then advance the returned
/// value locally, instead of issuing `MAX(seq)` for every event in the batch.
pub(crate) fn next_legacy_sequence(
    transaction: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
) -> Result<i64, EventStoreError> {
    transaction
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE session_id = ?1",
            [session_id.as_str()],
            |row| row.get(0),
        )
        .map_err(|source| append_error(session_id, source))
}

/// Appends one legacy event at a caller-supplied sequence number.
///
/// Used by batch writers that cached the next per-session sequence across a
/// transaction. The sequence still has to be the next contiguous number; the
/// database primary key rejects collisions.
pub(crate) fn append_in_transaction_with_sequence(
    transaction: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
    event: &AgentEvent,
    timestamp: Timestamp,
    next_seq: i64,
) -> Result<StoredEvent, EventStoreError> {
    let payload_json = serde_json::to_string(event)?;
    let event_type = event_type_tag(event);
    transaction
        .execute(
            "INSERT INTO events (session_id, seq, event_type, payload_json, timestamp) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                session_id.as_str(),
                next_seq,
                event_type,
                payload_json,
                timestamp.as_millis()
            ],
        )
        .map_err(|source| append_error(session_id, source))?;

    let seq = u64::try_from(next_seq).map_err(|_| EventStoreError::Sequence {
        session_id: session_id.to_string(),
        value: next_seq,
    })?;
    Ok(StoredEvent {
        session_id: session_id.clone(),
        seq,
        event_type: event_type.to_owned(),
        payload_json,
        timestamp,
        event: event.clone(),
    })
}

/// Appends one legacy event through an already-open transaction.
///
/// Both [`EventStore::append`] and the trace dual-write path use this helper so
/// legacy sequence allocation and payload encoding stay identical.
pub(crate) fn append_in_transaction(
    transaction: &rusqlite::Transaction<'_>,
    session_id: &SessionId,
    event: &AgentEvent,
    timestamp: Timestamp,
) -> Result<StoredEvent, EventStoreError> {
    let next_seq = next_legacy_sequence(transaction, session_id)?;
    append_in_transaction_with_sequence(transaction, session_id, event, timestamp, next_seq)
}

/// Returns the serde tag stored in the `event_type` column.
pub(crate) fn event_type_tag(event: &AgentEvent) -> &'static str {
    match event {
        AgentEvent::SessionStarted { .. } => "session_started",
        AgentEvent::RoundStarted { .. } => "round_started",
        AgentEvent::RoundFinished { .. } => "round_finished",
        AgentEvent::ModelDelta { .. } => "model_delta",
        AgentEvent::ToolCallStarted { .. } => "tool_call_started",
        AgentEvent::ToolCallFinished { .. } => "tool_call_finished",
        AgentEvent::PermissionDecided { .. } => "permission_decided",
        AgentEvent::ChildSessionStarted { .. } => "child_session_started",
        AgentEvent::ChildSessionEnded { .. } => "child_session_ended",
        AgentEvent::ContextCompressed { .. } => "context_compressed",
        AgentEvent::PolicyDenied { .. } => "policy_denied",
        AgentEvent::BudgetExceeded { .. } => "budget_exceeded",
        AgentEvent::AcceptanceFailed { .. } => "acceptance_failed",
        AgentEvent::Error { .. } => "error",
        AgentEvent::SessionEnded { .. } => "session_ended",
    }
}

/// Builds an append error for `session_id`.
fn append_error(session_id: &SessionId, source: rusqlite::Error) -> EventStoreError {
    EventStoreError::Append {
        session_id: session_id.to_string(),
        source,
    }
}

/// Builds a read error for `session_id`.
fn read_error(session_id: &SessionId, source: rusqlite::Error) -> EventStoreError {
    EventStoreError::Read {
        session_id: session_id.to_string(),
        source,
    }
}

/// Builds a session-metadata error for `session_id`.
fn session_error(session_id: &SessionId, source: rusqlite::Error) -> EventStoreError {
    EventStoreError::Session {
        session_id: session_id.to_string(),
        source,
    }
}

/// Errors raised while opening, appending to, or reading the event store.
#[derive(Debug, Error)]
pub enum EventStoreError {
    /// The database file could not be opened.
    #[error("failed to open event store `{path}`: {source}")]
    Open {
        /// Requested database path.
        path: PathBuf,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// The in-memory database could not be created.
    #[error("failed to create an in-memory event store: {0}")]
    InMemory(#[source] rusqlite::Error),
    /// The schema or append-only triggers could not be installed.
    #[error("failed to initialize the event store schema: {0}")]
    Schema(#[source] rusqlite::Error),
    /// SQLite did not enable WAL journaling for a file database.
    #[error("event store journal mode is `{found}`, expected `wal` or `memory`")]
    JournalMode {
        /// Journal mode reported by SQLite.
        found: String,
    },
    /// No migration is registered for a version the store needs to apply.
    #[error("no migration is registered for event store schema version {version}")]
    MigrationUnavailable {
        /// Target version without a registered migration.
        version: i64,
    },
    /// The database was written by a build with a newer schema.
    ///
    /// The store refuses to open it rather than guessing at semantics it does
    /// not know.
    #[error("event store schema version {found} is newer than the supported version {supported}")]
    UnsupportedVersion {
        /// Version stored in the database's `user_version`.
        found: i64,
        /// Highest version this build supports.
        supported: i64,
    },
    /// A read-only open found a database without the trace schema.
    ///
    /// The caller asked for audit access, so silently creating or migrating the
    /// database would change the evidence being inspected.
    #[error(
        "event store `{path}` has no trace schema (user_version = {version}); open it once with a current read-write build"
    )]
    TraceSchemaMissing {
        /// Database path that was opened.
        path: PathBuf,
        /// Version stored in the database's `user_version`.
        version: i64,
    },
    /// A read-only open found a database from the previous trace schema.
    ///
    /// Auditing requires the hash chain added in the current version, so the
    /// database must be opened once with a current read-write build to migrate.
    /// The read-only path never changes the evidence it is inspecting.
    #[error(
        "event store `{path}` uses schema version {found}, but auditing requires version {required}; open it once with a current read-write build to migrate"
    )]
    TraceSchemaOutdated {
        /// Database path that was opened.
        path: PathBuf,
        /// Version stored in the database's `user_version`.
        found: i64,
        /// Schema version required by the audit path.
        required: i64,
    },
    /// A read-only open found uncheckpointed WAL frames.
    ///
    /// The immutable audit URI ignores the WAL, so opening anyway could omit
    /// committed events from the snapshot.
    #[error(
        "event store `{path}` has a non-empty WAL sidecar ({bytes} bytes); open it once with a read-write build to checkpoint it before auditing"
    )]
    PendingWal {
        /// Database path whose sidecar is pending.
        path: PathBuf,
        /// Size in bytes of the `-wal` sidecar.
        bytes: u64,
    },
    /// The WAL sidecar could not be inspected before a read-only open.
    #[error("failed to inspect event store WAL sidecar `{path}`: {source}")]
    WalInspect {
        /// Path of the sidecar that could not be inspected.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// A pending-WAL audit snapshot could not be created.
    #[error("failed to snapshot event store `{path}` with pending WAL: {source}")]
    AuditSnapshot {
        /// Database path whose snapshot failed.
        path: PathBuf,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// A newly created evidence file could not be restricted to its owner.
    #[error("failed to set owner-only permissions on `{path}`: {source}")]
    Permissions {
        /// Path whose permissions could not be changed.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// A data-lifecycle operation was refused without changing the store.
    #[error("data lifecycle operation refused: {reason}")]
    DataLifecycleRefused {
        /// Human-readable validation or state failure.
        reason: String,
    },
    /// Data-lifecycle rows could not be read or written.
    #[error("failed to access data lifecycle records: {source}")]
    DataLifecycleDatabase {
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// A trace lifecycle operation was refused without changing the store.
    #[error("trace lifecycle operation refused: {reason}")]
    LifecycleRefused {
        /// Human-readable conflict or validation failure.
        reason: String,
    },
    /// The trace tables disagree about which turns exist.
    #[error("trace store contains orphaned turns: {turns}")]
    TraceOrphans {
        /// Comma-separated orphan turn ids.
        turns: String,
    },
    /// A stored trace head has an invalid `closed` flag.
    #[error("stored trace head `{turn_id}` has an invalid closed flag")]
    TraceHeadClosed {
        /// Turn with the invalid head.
        turn_id: String,
    },
    /// A stored lifecycle value is out of range.
    #[error("trace tombstone `{turn_id}` has an invalid {field}")]
    TraceTombstoneValue {
        /// Turn whose metadata is invalid.
        turn_id: String,
        /// Field that failed validation.
        field: &'static str,
    },
    /// A read-only open received a path that cannot be represented in a URI.
    #[error("event store path `{path}` is not valid UTF-8 and cannot be opened read-only")]
    NonUtf8Path {
        /// Path that could not be encoded.
        path: PathBuf,
    },
    /// The event could not be serialized to JSON.
    #[error("failed to serialize the agent event: {0}")]
    Serialize(#[from] serde_json::Error),
    /// The event could not be appended.
    #[error("failed to append an event for session `{session_id}`: {source}")]
    Append {
        /// Session the append targeted.
        session_id: String,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// Events could not be read.
    #[error("failed to read events for session `{session_id}`: {source}")]
    Read {
        /// Session the read targeted.
        session_id: String,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// Session metadata could not be recorded or read.
    #[error("failed to access metadata for session `{session_id}`: {source}")]
    Session {
        /// Session the operation targeted.
        session_id: String,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// Stored session metadata is not valid JSON for a list of messages.
    #[error("metadata for session `{session_id}` is not a valid message list: {source}")]
    SessionDecode {
        /// Session whose metadata is corrupt.
        session_id: String,
        /// Underlying JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// An attempt was made to change the immutable bootstrap messages of a
    /// session that already has metadata.
    #[error("session `{session_id}` already has different bootstrap messages")]
    SessionConflict {
        /// Session whose metadata was rejected.
        session_id: String,
    },
    /// A stored payload is not a valid [`AgentEvent`].
    #[error("event {seq} for session `{session_id}` is not a valid agent event: {source}")]
    Decode {
        /// Session the event belongs to.
        session_id: String,
        /// Sequence number of the corrupt row.
        seq: u64,
        /// Underlying JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// The stored type tag disagrees with the payload's serde tag.
    #[error(
        "event {seq} for session `{session_id}` has type `{stored}` but its payload is `{payload}`"
    )]
    EventTypeMismatch {
        /// Session the event belongs to.
        session_id: String,
        /// Sequence number of the inconsistent row.
        seq: u64,
        /// Value stored in the `event_type` column.
        stored: String,
        /// Serde tag found in `payload_json`.
        payload: String,
    },
    /// SQLite returned a sequence number outside the `u64` range.
    #[error("event sequence {value} for session `{session_id}` is out of range")]
    Sequence {
        /// Session the sequence belongs to.
        session_id: String,
        /// Value read from SQLite.
        value: i64,
    },
    /// A trace envelope could not be serialized to JSON.
    #[error("failed to serialize an entry for turn `{turn_id}`: {source}")]
    TraceSerialize {
        /// Turn whose envelope could not be serialized.
        turn_id: String,
        /// Underlying JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// Trace rows could not be written or read for one turn.
    #[error("failed to access trace turn `{turn_id}`: {source}")]
    TraceStore {
        /// Turn the operation targeted.
        turn_id: String,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// The trace transaction could not be started, committed, or read.
    #[error("failed to access stored traces: {source}")]
    TraceDatabase {
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// A stored trace payload is not valid JSON for a [`jessica_core::trace::TraceEvent`].
    #[error("trace entry {seq} for turn `{turn_id}` is not a valid trace event: {source}")]
    TraceDecode {
        /// Turn whose row is corrupt.
        turn_id: String,
        /// Sequence number of the corrupt row.
        seq: u64,
        /// Underlying JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// A trace envelope or stored row violates the trace contract.
    ///
    /// `seq` is the offending entry, or `0` when the envelope as a whole is
    /// invalid.
    #[error("trace entry {seq} for turn `{turn_id}` is invalid: {message}")]
    TraceInvalid {
        /// Turn whose entry is invalid.
        turn_id: String,
        /// Offending sequence number, or `0` for an envelope-level problem.
        seq: u64,
        /// Description of the violated rule.
        message: String,
    },
    /// Stored trace sequence numbers are not contiguous.
    #[error("trace turn `{turn_id}` expected sequence {expected} but found {found}")]
    TraceSequence {
        /// Turn whose sequence is broken.
        turn_id: String,
        /// Next sequence number required for a complete trace.
        expected: u64,
        /// Sequence number found in the store.
        found: u64,
    },
    /// A trace lifecycle invariant is broken.
    #[error("trace turn `{turn_id}` has an invalid lifecycle: {message}")]
    TraceLifecycle {
        /// Turn whose lifecycle is invalid.
        turn_id: String,
        /// Description of the violated invariant.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// Unique database file removed when the test finishes.
    struct TempDatabase {
        /// Path passed to [`EventStore::open`].
        path: PathBuf,
    }

    impl TempDatabase {
        /// Creates an unused path in the system temporary directory.
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "jessica-memory-unit-{label}-{}-{unique}.sqlite",
                std::process::id()
            ));
            let _ = std::fs::remove_file(&path);
            Self { path }
        }

        /// Returns the database path.
        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDatabase {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            for suffix in ["-journal", "-wal", "-shm"] {
                let _ = std::fs::remove_file(sidecar_path(&self.path, suffix));
            }
        }
    }

    #[test]
    fn in_memory_databases_use_the_memory_journal_and_full_synchronous() {
        let store = EventStore::open_in_memory().expect("in-memory store should open");

        let journal_mode: String = store
            .connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal mode should read");
        assert_eq!(journal_mode, "memory");

        let synchronous: i64 = store
            .connection
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .expect("synchronous level should read");
        assert_eq!(synchronous, 2, "SQLite encodes synchronous=FULL as 2");
    }

    #[test]
    fn a_full_database_rolls_back_the_append_and_stays_usable() {
        let database = TempDatabase::new("disk-full");
        let session = SessionId::new("disk-full-session");
        let mut store = EventStore::open(database.path()).expect("store should open");
        store
            .append(
                &session,
                &AgentEvent::ModelDelta {
                    text: "baseline".to_owned(),
                },
                Timestamp::from_millis(1),
            )
            .expect("the baseline append should succeed");

        let pages: i64 = store
            .connection
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .expect("page count should read");
        store
            .connection
            .pragma_update(None, "max_page_count", pages + 1)
            .expect("the page limit should apply");

        let error = store
            .append(
                &session,
                &AgentEvent::ModelDelta {
                    text: "x".repeat(256 * 1024),
                },
                Timestamp::from_millis(2),
            )
            .expect_err("a full database must reject a large append");
        match &error {
            EventStoreError::Append {
                source: rusqlite::Error::SqliteFailure(code, _),
                ..
            } => assert_eq!(
                code.code,
                rusqlite::ErrorCode::DiskFull,
                "unexpected SQLite error: {error:?}"
            ),
            other => panic!("expected a SQLite disk-full append failure, found {other:?}"),
        }
        assert_eq!(
            store.events(&session).expect("events should read").len(),
            1,
            "the failed append must not leave a row"
        );
        assert_eq!(
            store.last_seq(&session).expect("sequence should read"),
            Some(1),
            "the failed append must not allocate a sequence"
        );

        store
            .connection
            .pragma_update(None, "max_page_count", 1_000_000i64)
            .expect("the page limit should lift");
        store
            .append(
                &session,
                &AgentEvent::ModelDelta {
                    text: "after".to_owned(),
                },
                Timestamp::from_millis(3),
            )
            .expect("the store should accept writes after the rollback");
        assert_eq!(
            store.last_seq(&session).expect("sequence should read"),
            Some(2)
        );
    }
}
