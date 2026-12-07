//! Cross-store data-lifecycle receipts.
//!
//! `data_operations` records one `forget` or `prune` request. Each store then
//! appends an immutable `data_receipts` row as its deletion completes. The
//! tables live in the append-only event store so the audit trail survives the
//! deletion of the session's trace rows. Receipts never contain memory text,
//! prompts, tool arguments, or file contents.

use rusqlite::{Connection, OptionalExtension, params};

use crate::{EventStore, EventStoreError, Timestamp};

/// Maximum UTF-8 byte length of an operation selector.
const MAX_SELECTOR_BYTES: usize = 512;
/// Maximum UTF-8 byte length of a deletion reason.
const MAX_REASON_BYTES: usize = 512;
/// Maximum UTF-8 byte length of one receipt target.
const MAX_TARGET_BYTES: usize = 512;
/// Maximum UTF-8 byte length of a receipt detail string.
const MAX_DETAIL_BYTES: usize = 1024;

/// Data-lifecycle tables and their immutable receipt guards.
pub(crate) const DATA_LIFECYCLE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS data_operations (
    op_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('forget', 'prune')),
    selector TEXT NOT NULL,
    reason TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('planned', 'partial', 'complete'))
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS data_operations_status_transition
BEFORE UPDATE ON data_operations
WHEN NOT (
    NEW.op_id IS OLD.op_id
    AND NEW.kind IS OLD.kind
    AND NEW.selector IS OLD.selector
    AND NEW.reason IS OLD.reason
    AND NEW.started_at IS OLD.started_at
    AND (
        (OLD.status = 'planned' AND NEW.status IN ('partial', 'complete'))
        OR (OLD.status = 'partial' AND NEW.status = 'complete')
    )
)
BEGIN
    SELECT RAISE(ABORT, 'data operations allow only planned-to-partial/complete or partial-to-complete');
END;

CREATE TRIGGER IF NOT EXISTS data_operations_append_only_delete
BEFORE DELETE ON data_operations
BEGIN
    SELECT RAISE(ABORT, 'data operations are immutable: DELETE is not allowed');
END;

CREATE TABLE IF NOT EXISTS data_receipts (
    receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL,
    store TEXT NOT NULL CHECK (store IN
        ('memory', 'skills', 'skill_jobs', 'acp', 'trace', 'artifacts')),
    target TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN
        ('deleted', 'already_absent', 'skipped', 'failed')),
    deleted_rows INTEGER NOT NULL DEFAULT 0 CHECK (deleted_rows >= 0),
    released_bytes INTEGER NOT NULL DEFAULT 0 CHECK (released_bytes >= 0),
    detail TEXT,
    recorded_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS data_receipts_operation
ON data_receipts (op_id, recorded_at, receipt_id);

CREATE TRIGGER IF NOT EXISTS data_receipts_append_only_update
BEFORE UPDATE ON data_receipts
BEGIN
    SELECT RAISE(ABORT, 'data receipts are immutable: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS data_receipts_append_only_delete
BEFORE DELETE ON data_receipts
BEGIN
    SELECT RAISE(ABORT, 'data receipts are immutable: DELETE is not allowed');
END;
"#;

/// Installs the data-lifecycle tables and their immutable receipts.
pub(crate) fn install(connection: &Connection) -> Result<(), EventStoreError> {
    connection
        .execute_batch(DATA_LIFECYCLE_SCHEMA)
        .map_err(EventStoreError::Schema)
}

/// What kind of data-lifecycle operation a receipt belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataOperationKind {
    /// Explicit privacy deletion.
    Forget,
    /// Retention/capacity deletion.
    Prune,
}

impl DataOperationKind {
    /// Returns the stable database label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Forget => "forget",
            Self::Prune => "prune",
        }
    }

    /// Parses a stored label.
    pub fn from_db_label(value: &str) -> Option<Self> {
        match value {
            "forget" => Some(Self::Forget),
            "prune" => Some(Self::Prune),
            _ => None,
        }
    }
}

/// Lifecycle state of one data operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataOperationStatus {
    /// The operation was recorded and has not finished.
    Planned,
    /// At least one store failed or was skipped.
    Partial,
    /// Every selected store completed.
    Complete,
}

impl DataOperationStatus {
    /// Returns the stable database label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::Partial => "partial",
            Self::Complete => "complete",
        }
    }

    /// Parses a stored label.
    pub fn from_db_label(value: &str) -> Option<Self> {
        match value {
            "planned" => Some(Self::Planned),
            "partial" => Some(Self::Partial),
            "complete" => Some(Self::Complete),
            _ => None,
        }
    }
}

/// One storage covered by a data-lifecycle operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataStore {
    /// Layered memory entries and embeddings.
    Memory,
    /// Distilled skills.
    Skills,
    /// Distillation jobs.
    SkillJobs,
    /// ACP per-session index files.
    Acp,
    /// Trace and legacy event evidence.
    Trace,
    /// Content-addressed result artifacts.
    Artifacts,
}

impl DataStore {
    /// Returns the stable database label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Skills => "skills",
            Self::SkillJobs => "skill_jobs",
            Self::Acp => "acp",
            Self::Trace => "trace",
            Self::Artifacts => "artifacts",
        }
    }

    /// Parses a stored label.
    pub fn from_db_label(value: &str) -> Option<Self> {
        match value {
            "memory" => Some(Self::Memory),
            "skills" => Some(Self::Skills),
            "skill_jobs" => Some(Self::SkillJobs),
            "acp" => Some(Self::Acp),
            "trace" => Some(Self::Trace),
            "artifacts" => Some(Self::Artifacts),
            _ => None,
        }
    }
}

/// Outcome recorded for one store and target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataReceiptStatus {
    /// The target was removed.
    Deleted,
    /// The target was already absent; the operation is idempotent.
    AlreadyAbsent,
    /// The target was deliberately skipped.
    Skipped,
    /// The store operation failed.
    Failed,
}

impl DataReceiptStatus {
    /// Returns the stable database label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Deleted => "deleted",
            Self::AlreadyAbsent => "already_absent",
            Self::Skipped => "skipped",
            Self::Failed => "failed",
        }
    }

    /// Parses a stored label.
    pub fn from_db_label(value: &str) -> Option<Self> {
        match value {
            "deleted" => Some(Self::Deleted),
            "already_absent" => Some(Self::AlreadyAbsent),
            "skipped" => Some(Self::Skipped),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// A new data-lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDataOperation {
    op_id: String,
    kind: DataOperationKind,
    selector: String,
    reason: String,
    started_at: Timestamp,
}

impl NewDataOperation {
    /// Validates and builds a new operation.
    pub fn new(
        op_id: impl Into<String>,
        kind: DataOperationKind,
        selector: impl Into<String>,
        reason: impl Into<String>,
        started_at: Timestamp,
    ) -> Result<Self, EventStoreError> {
        let op_id = op_id.into();
        if op_id.len() != 32
            || !op_id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(EventStoreError::DataLifecycleRefused {
                reason: "operation id must be 32 lowercase hex characters".to_owned(),
            });
        }
        let selector = selector.into();
        validate_text("selector", &selector, MAX_SELECTOR_BYTES)?;
        let reason = reason.into();
        validate_text("reason", &reason, MAX_REASON_BYTES)?;
        Ok(Self {
            op_id,
            kind,
            selector,
            reason,
            started_at,
        })
    }

    /// Returns the operation id.
    pub fn op_id(&self) -> &str {
        &self.op_id
    }
}

/// A stored data-lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataOperation {
    /// Operation id.
    pub op_id: String,
    /// Operation kind.
    pub kind: DataOperationKind,
    /// Explicit selector.
    pub selector: String,
    /// Deletion reason.
    pub reason: String,
    /// Caller-supplied start time.
    pub started_at: Timestamp,
    /// Current status.
    pub status: DataOperationStatus,
}

/// A new immutable receipt for one store and target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDataReceipt {
    op_id: String,
    store: DataStore,
    target: String,
    status: DataReceiptStatus,
    deleted_rows: u64,
    released_bytes: u64,
    detail: Option<String>,
    recorded_at: Timestamp,
}

impl NewDataReceipt {
    /// Validates and builds one receipt.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        op_id: impl Into<String>,
        store: DataStore,
        target: impl Into<String>,
        status: DataReceiptStatus,
        deleted_rows: u64,
        released_bytes: u64,
        detail: Option<String>,
        recorded_at: Timestamp,
    ) -> Result<Self, EventStoreError> {
        let op_id = op_id.into();
        if op_id.len() != 32 {
            return Err(EventStoreError::DataLifecycleRefused {
                reason: "operation id must be 32 lowercase hex characters".to_owned(),
            });
        }
        let target = target.into();
        validate_text("receipt target", &target, MAX_TARGET_BYTES)?;
        if let Some(detail) = &detail
            && detail.len() > MAX_DETAIL_BYTES
        {
            return Err(EventStoreError::DataLifecycleRefused {
                reason: format!("receipt detail exceeds {MAX_DETAIL_BYTES} bytes"),
            });
        }
        Ok(Self {
            op_id,
            store,
            target,
            status,
            deleted_rows,
            released_bytes,
            detail,
            recorded_at,
        })
    }
}

/// One stored immutable receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataReceipt {
    /// Monotonic receipt id.
    pub receipt_id: i64,
    /// Operation id.
    pub op_id: String,
    /// Store that produced the receipt.
    pub store: DataStore,
    /// Store-specific target.
    pub target: String,
    /// Outcome.
    pub status: DataReceiptStatus,
    /// Rows removed or soft-deleted.
    pub deleted_rows: u64,
    /// Bytes released.
    pub released_bytes: u64,
    /// Optional stable detail.
    pub detail: Option<String>,
    /// Caller-supplied recording time.
    pub recorded_at: Timestamp,
}

impl EventStore {
    /// Records a new planned data-lifecycle operation.
    pub fn begin_data_operation(
        &mut self,
        operation: NewDataOperation,
    ) -> Result<(), EventStoreError> {
        self.connection
            .execute(
                "INSERT INTO data_operations \
                 (op_id, kind, selector, reason, started_at, status) \
                 VALUES (?1, ?2, ?3, ?4, ?5, 'planned')",
                params![
                    operation.op_id,
                    operation.kind.as_str(),
                    operation.selector,
                    operation.reason,
                    operation.started_at.as_millis(),
                ],
            )
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?;
        Ok(())
    }

    /// Advances an operation to `partial` or `complete`.
    ///
    /// A completed operation cannot be reopened. A planned operation may move
    /// directly to either state; a partial operation may still complete.
    pub fn finish_data_operation(
        &mut self,
        op_id: &str,
        status: DataOperationStatus,
    ) -> Result<(), EventStoreError> {
        if status == DataOperationStatus::Planned {
            return Err(EventStoreError::DataLifecycleRefused {
                reason: "an operation cannot be finished as planned".to_owned(),
            });
        }
        let changed = self
            .connection
            .execute(
                "UPDATE data_operations SET status = ?1 WHERE op_id = ?2",
                params![status.as_str(), op_id],
            )
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?;
        if changed == 0 {
            return Err(EventStoreError::DataLifecycleRefused {
                reason: format!("data operation `{op_id}` does not exist"),
            });
        }
        Ok(())
    }

    /// Appends one immutable receipt, returning its row id.
    pub fn append_data_receipt(&mut self, receipt: NewDataReceipt) -> Result<i64, EventStoreError> {
        let deleted_rows = i64::try_from(receipt.deleted_rows).map_err(|_| {
            EventStoreError::DataLifecycleRefused {
                reason: "receipt deleted_rows is out of range".to_owned(),
            }
        })?;
        let released_bytes = i64::try_from(receipt.released_bytes).map_err(|_| {
            EventStoreError::DataLifecycleRefused {
                reason: "receipt released_bytes is out of range".to_owned(),
            }
        })?;
        self.connection
            .execute(
                "INSERT INTO data_receipts \
                 (op_id, store, target, status, deleted_rows, released_bytes, detail, recorded_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    receipt.op_id,
                    receipt.store.as_str(),
                    receipt.target,
                    receipt.status.as_str(),
                    deleted_rows,
                    released_bytes,
                    receipt.detail,
                    receipt.recorded_at.as_millis(),
                ],
            )
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?;
        Ok(self.connection.last_insert_rowid())
    }

    /// Reads one operation, if it exists.
    pub fn data_operation(&self, op_id: &str) -> Result<Option<DataOperation>, EventStoreError> {
        self.connection
            .query_row(
                "SELECT op_id, kind, selector, reason, started_at, status \
                 FROM data_operations WHERE op_id = ?1",
                [op_id],
                |row| {
                    let kind: String = row.get(1)?;
                    let status: String = row.get(5)?;
                    Ok(DataOperation {
                        op_id: row.get(0)?,
                        kind: DataOperationKind::from_db_label(&kind).ok_or_else(|| {
                            rusqlite::Error::InvalidColumnType(
                                1,
                                "kind".to_owned(),
                                rusqlite::types::Type::Text,
                            )
                        })?,
                        selector: row.get(2)?,
                        reason: row.get(3)?,
                        started_at: Timestamp::from_millis(row.get(4)?),
                        status: DataOperationStatus::from_db_label(&status).ok_or_else(|| {
                            rusqlite::Error::InvalidColumnType(
                                5,
                                "status".to_owned(),
                                rusqlite::types::Type::Text,
                            )
                        })?,
                    })
                },
            )
            .optional()
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })
    }

    /// Reads every receipt for one operation in append order.
    pub fn data_receipts(&self, op_id: &str) -> Result<Vec<DataReceipt>, EventStoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT receipt_id, op_id, store, target, status, deleted_rows, \
                        released_bytes, detail, recorded_at \
                 FROM data_receipts WHERE op_id = ?1 ORDER BY receipt_id ASC",
            )
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?;
        let mut rows = statement
            .query([op_id])
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?;
        let mut receipts = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?
        {
            receipts.push(
                row_to_receipt(row)
                    .map_err(|source| EventStoreError::DataLifecycleDatabase { source })?,
            );
        }
        Ok(receipts)
    }
}

fn row_to_receipt(row: &rusqlite::Row<'_>) -> Result<DataReceipt, rusqlite::Error> {
    let store: String = row.get(2)?;
    let status: String = row.get(4)?;
    Ok(DataReceipt {
        receipt_id: row.get(0)?,
        op_id: row.get(1)?,
        store: DataStore::from_db_label(&store).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(2, "store".to_owned(), rusqlite::types::Type::Text)
        })?,
        target: row.get(3)?,
        status: DataReceiptStatus::from_db_label(&status).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(4, "status".to_owned(), rusqlite::types::Type::Text)
        })?,
        deleted_rows: row.get::<_, i64>(5)?.try_into().unwrap_or(0),
        released_bytes: row.get::<_, i64>(6)?.try_into().unwrap_or(0),
        detail: row.get(7)?,
        recorded_at: Timestamp::from_millis(row.get(8)?),
    })
}

fn validate_text(name: &str, value: &str, max_bytes: usize) -> Result<(), EventStoreError> {
    if value.trim().is_empty() {
        return Err(EventStoreError::DataLifecycleRefused {
            reason: format!("{name} must not be empty"),
        });
    }
    if value.len() > max_bytes {
        return Err(EventStoreError::DataLifecycleRefused {
            reason: format!("{name} exceeds {max_bytes} bytes"),
        });
    }
    Ok(())
}
