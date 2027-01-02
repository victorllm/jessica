//! Persistent skill-job event stream and materialized projection.
//!
//! Skill jobs live in `skills.db` independently from the agent turn trace.
//! Lifecycle facts are append-only rows in `skill_job_events`; source
//! documents are content-addressed in `skill_job_sources`; and `skill_jobs` is
//! a materialized projection rebuilt from the event stream.
//!
//! `job_key` is a deterministic hash of
//! `(workspace_scope, session_id, turn_index)`. Every enqueue, claim, reclaim,
//! completion, and failure appends its event and updates the projection in one
//! SQLite transaction. Enqueue is idempotent: a duplicate tuple returns the
//! existing row without appending another event.
//!
//! # Consistency boundary
//!
//! - Turn trace (`events.db`) and skill jobs (`skills.db`) are separate
//!   authority domains and have no cross-database transaction.
//! - Skill enqueue after a completed turn remains fail-open and at-least-once;
//!   the deterministic `job_key` absorbs retries.
//! - Replay never opens `skills.db`, and skill events are
//!   `ReplayRole::NonReplayable`.
//! - `rebuild_from_events()` reconstructs the projection; event payloads carry
//!   only digests, counts, and redacted errors, never raw source text.
//!
//! # Concurrency
//!
//! Claims use `BEGIN IMMEDIATE` so two claimers cannot select the same row.
//! Multiple processes may still process the same logical job after stale-claim
//! recovery; idempotent skill writes absorb duplicate work. `last_error` is
//! redacted for common credential forms and truncated to
//! [`MAX_LAST_ERROR_BYTES`] before storage.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jessica_core::event::{EventData, EventRegistry, LegacyMirrorPolicy, ReplayRole};
use jessica_core::types::SessionId;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::Timestamp;
use crate::memory_log::WorkspaceScope;
use crate::skill_log::{SkillLog, SqliteSkillStore};

/// Maximum byte length of one persisted `source_json` document.
pub const MAX_SOURCE_JSON_BYTES: usize = 64 * 1024;

/// Maximum byte length of a persisted `last_error` after redaction.
pub const MAX_LAST_ERROR_BYTES: usize = 512;

/// Schema version of all built-in skill-job event payloads.
pub const SKILL_JOB_EVENT_VERSION: u16 = 1;

/// Event kind for a newly enqueued skill job.
pub const SKILL_JOB_EVENT_ENQUEUED: &str = "skill.job.enqueued";
/// Event kind for a successful claim.
pub const SKILL_JOB_EVENT_CLAIMED: &str = "skill.job.claimed";
/// Event kind for one failed worker attempt.
pub const SKILL_JOB_EVENT_ATTEMPT_FAILED: &str = "skill.job.attempt_failed";
/// Event kind for a successfully completed job.
pub const SKILL_JOB_EVENT_COMPLETED: &str = "skill.job.completed";
/// Event kind for a permanently failed job.
pub const SKILL_JOB_EVENT_FAILED: &str = "skill.job.failed";
/// Event kind for stale-claim recovery.
pub const SKILL_JOB_EVENT_RECLAIMED: &str = "skill.job.reclaimed";
/// Event kind for a distilled skill written for a job.
pub const SKILL_JOB_EVENT_SKILL_WRITTEN: &str = "skill.job.skill_written";

/// Payload for `skill.job.enqueued`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobEnqueuedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// SHA-256 digest of the content-addressed source document.
    pub source_digest: String,
    /// Workspace partition.
    pub workspace_scope: String,
    /// Session that produced the source.
    pub session_id: SessionId,
    /// Turn index within the session.
    pub turn_index: u64,
    /// Enqueue time in Unix milliseconds.
    pub created_at: i64,
    /// Stable trigger label, for example `turn_completed`.
    pub trigger: String,
}

impl EventData for SkillJobEnqueuedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_ENQUEUED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        validate_event_identity(&self.job_key, &self.source_digest)
    }
}

/// Payload for `skill.job.claimed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobClaimedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// One-based claim attempt number.
    pub attempt: u32,
    /// Stable worker identifier.
    pub worker_id: String,
    /// Claim time in Unix milliseconds.
    pub claimed_at: i64,
}

impl EventData for SkillJobClaimedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_CLAIMED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        if self.attempt == 0 {
            return Err("skill job claim attempts start at one".to_owned());
        }
        if self.job_key.is_empty() {
            return Err("skill job event must name its job_key".to_owned());
        }
        Ok(())
    }
}

/// Payload for `skill.job.attempt_failed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobAttemptFailedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// One-based worker attempt number.
    pub attempt: u32,
    /// Whether the failure classification allowed another retry.
    pub retryable: bool,
    /// Redacted and bounded error text.
    pub redacted_error: String,
    /// Failure time in Unix milliseconds.
    pub failed_at: i64,
}

impl EventData for SkillJobAttemptFailedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_ATTEMPT_FAILED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        if self.attempt == 0 {
            return Err("skill job attempts start at one".to_owned());
        }
        validate_event_identity(&self.job_key, "")
    }
}

/// Payload for `skill.job.completed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobCompletedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// Claim attempt that completed.
    pub attempt: u32,
    /// Content digest of the written skill.
    pub skill_digest: String,
    /// Completion time in Unix milliseconds.
    pub completed_at: i64,
}

impl EventData for SkillJobCompletedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_COMPLETED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        validate_event_identity(&self.job_key, &self.skill_digest)
    }
}

/// Payload for `skill.job.failed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobFailedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// Claim attempt that failed.
    pub attempt: u32,
    /// Redacted and bounded terminal error.
    pub redacted_error: String,
    /// Failure time in Unix milliseconds.
    pub failed_at: i64,
}

impl EventData for SkillJobFailedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_FAILED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        validate_event_identity(&self.job_key, "")
    }
}

/// Payload for `skill.job.reclaimed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobReclaimedEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// Attempt count before the stale claim was recovered.
    pub previous_attempt: u32,
    /// Stale threshold in milliseconds.
    pub stale_after_ms: i64,
    /// Reclaim time in Unix milliseconds.
    pub reclaimed_at: i64,
}

impl EventData for SkillJobReclaimedEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_RECLAIMED;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        validate_event_identity(&self.job_key, "")
    }
}

/// Payload for `skill.job.skill_written`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillJobSkillWrittenEvent {
    /// Deterministic job-stream key.
    pub job_key: String,
    /// Content digest of the written skill.
    pub skill_digest: String,
    /// Write time in Unix milliseconds.
    pub written_at: i64,
}

impl EventData for SkillJobSkillWrittenEvent {
    const KIND: &'static str = SKILL_JOB_EVENT_SKILL_WRITTEN;
    const VERSION: u16 = SKILL_JOB_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::NonReplayable
    }

    fn validate(&self) -> Result<(), String> {
        validate_event_identity(&self.job_key, &self.skill_digest)
    }
}

/// Validates the common identity fields of a skill-job event.
fn validate_event_identity(job_key: &str, digest: &str) -> Result<(), String> {
    if job_key.is_empty() {
        return Err("skill job event must name its job_key".to_owned());
    }
    if digest.len() > 64 {
        return Err("skill job digest must be at most 64 bytes".to_owned());
    }
    Ok(())
}

/// Registers every built-in skill-job event schema in a caller-owned core registry.
///
/// Runtime event codecs do not register these schemas automatically; hosts and
/// contract tests that want `EventRegistry::validate` coverage must call this
/// explicitly.
pub fn register_skill_job_event_schemas(registry: &mut EventRegistry) -> Result<(), String> {
    registry.register::<SkillJobEnqueuedEvent>()?;
    registry.register::<SkillJobClaimedEvent>()?;
    registry.register::<SkillJobAttemptFailedEvent>()?;
    registry.register::<SkillJobCompletedEvent>()?;
    registry.register::<SkillJobFailedEvent>()?;
    registry.register::<SkillJobReclaimedEvent>()?;
    registry.register::<SkillJobSkillWrittenEvent>()?;
    Ok(())
}

/// Exact fields produced by a serialized `DistillSource` from Task 5.2.2a.
const SOURCE_FIELDS: [&str; 8] = [
    "session_id",
    "turn_index",
    "user_goal",
    "final_answer",
    "tool_summaries",
    "tool_call_count",
    "assistant_rounds",
    "acceptance_failures",
];

/// Columns selected for one [`SkillJob`].
const JOB_COLUMNS: &str = "id, job_key, source_digest, workspace_scope, session_id, turn_index, \
                           source_json, status, attempts, last_error, created_at, updated_at, \
                           claimed_at";

/// Identifier of one stored skill job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SkillJobId(i64);

impl SkillJobId {
    /// Wraps a raw SQLite row id.
    ///
    /// Callers normally receive identifiers from [`SkillLog::enqueue_job`];
    /// this constructor exists for storage adapters and tests that read raw
    /// rows.
    pub const fn from_raw(value: i64) -> Self {
        Self(value)
    }

    /// Returns the raw SQLite row id.
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for SkillJobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Lifecycle state of a stored skill job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkillJobStatus {
    /// Waiting to be claimed.
    Pending,
    /// Claimed by a worker; may be reclaimed after the stale threshold.
    Processing,
    /// Successfully distilled and persisted by the worker.
    Done,
    /// Permanently failed after the worker's retry budget was exhausted.
    Failed,
}

impl SkillJobStatus {
    /// Returns the database representation of this status.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    /// Decodes a status read from SQLite.
    fn from_db(id: i64, value: &str) -> Result<Self, SkillJobError> {
        match value {
            "pending" => Ok(Self::Pending),
            "processing" => Ok(Self::Processing),
            "done" => Ok(Self::Done),
            "failed" => Ok(Self::Failed),
            other => Err(SkillJobError::Corrupt {
                id,
                message: format!("unknown status `{other}`"),
            }),
        }
    }
}

/// Input for one idempotent enqueue.
///
/// The source document is the bounded, escaped JSON representation of a Task
/// 5.2.2a `DistillSource`. It must contain exactly the fields in
/// the serialized `DistillSource` fields and its `session_id`/`turn_index`
/// must match the queue tuple. Raw session transcripts and full tool outputs
/// are not valid inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSkillJob {
    /// Workspace partition for this job.
    workspace_scope: WorkspaceScope,
    /// Session that produced the source.
    session_id: SessionId,
    /// Stable turn index within the session.
    turn_index: u64,
    /// Bounded, serialized `DistillSource`.
    source_json: String,
    /// Caller-supplied enqueue time.
    created_at: Timestamp,
}

impl NewSkillJob {
    /// Builds and validates a job input.
    ///
    /// `source_json` is bounded by [`MAX_SOURCE_JSON_BYTES`] and must be a JSON
    /// object containing exactly the serialized `DistillSource` fields. Its
    /// `session_id` and `turn_index` must match the supplied tuple, which keeps
    /// the queue key aligned with the provenance embedded in the source.
    pub fn new(
        workspace_scope: WorkspaceScope,
        session_id: SessionId,
        turn_index: u64,
        source_json: impl Into<String>,
        created_at: Timestamp,
    ) -> Result<Self, SkillJobError> {
        let source_json = source_json.into();
        if source_json.len() > MAX_SOURCE_JSON_BYTES {
            return Err(SkillJobError::SourceTooLarge {
                max_bytes: MAX_SOURCE_JSON_BYTES,
                actual: source_json.len(),
            });
        }
        if i64::try_from(turn_index).is_err() {
            return Err(SkillJobError::ValueOutOfRange {
                field: "turn_index",
                value: turn_index,
            });
        }
        validate_source_json(&source_json, &session_id, turn_index)
            .map_err(|message| SkillJobError::InvalidSource { message })?;

        Ok(Self {
            workspace_scope,
            session_id,
            turn_index,
            source_json,
            created_at,
        })
    }

    /// Returns the workspace partition.
    pub fn workspace_scope(&self) -> &WorkspaceScope {
        &self.workspace_scope
    }

    /// Returns the source session identifier.
    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// Returns the source turn index.
    pub fn turn_index(&self) -> u64 {
        self.turn_index
    }

    /// Returns the bounded serialized source document.
    pub fn source_json(&self) -> &str {
        &self.source_json
    }

    /// Returns the caller-supplied enqueue time.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

/// One stored skill job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillJob {
    /// SQLite row id.
    id: SkillJobId,
    /// Deterministic job-stream key.
    job_key: String,
    /// SHA-256 digest of the content-addressed source document.
    source_digest: String,
    /// Workspace partition.
    workspace_scope: WorkspaceScope,
    /// Source session identifier.
    session_id: SessionId,
    /// Source turn index.
    turn_index: u64,
    /// Bounded serialized `DistillSource`.
    source_json: String,
    /// Current lifecycle state.
    status: SkillJobStatus,
    /// Number of successful claims so far.
    attempts: u32,
    /// Redacted and truncated terminal error, if any.
    last_error: Option<String>,
    /// Caller-supplied enqueue time.
    created_at: Timestamp,
    /// Caller-supplied time of the latest transition.
    updated_at: Timestamp,
    /// Caller-supplied time of the latest claim.
    claimed_at: Option<Timestamp>,
}

impl SkillJob {
    /// Returns the job identifier.
    pub fn id(&self) -> SkillJobId {
        self.id
    }

    /// Returns the deterministic job-stream key.
    pub fn job_key(&self) -> &str {
        &self.job_key
    }

    /// Returns the SHA-256 digest of the content-addressed source document.
    pub fn source_digest(&self) -> &str {
        &self.source_digest
    }

    /// Returns the workspace partition.
    pub fn workspace_scope(&self) -> &WorkspaceScope {
        &self.workspace_scope
    }

    /// Returns the source session identifier.
    pub fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// Returns the source turn index.
    pub fn turn_index(&self) -> u64 {
        self.turn_index
    }

    /// Returns the bounded serialized source document.
    pub fn source_json(&self) -> &str {
        &self.source_json
    }

    /// Returns the current lifecycle state.
    pub fn status(&self) -> SkillJobStatus {
        self.status
    }

    /// Returns how many times this job has been claimed.
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Returns the redacted terminal error, if the job failed.
    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Returns the caller-supplied enqueue time.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }

    /// Returns the caller-supplied time of the latest transition.
    pub fn updated_at(&self) -> Timestamp {
        self.updated_at
    }

    /// Returns the caller-supplied time of the latest claim.
    pub fn claimed_at(&self) -> Option<Timestamp> {
        self.claimed_at
    }
}

/// One append-only skill-job event read from `skill_job_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillJobEvent {
    /// Storage sequence number.
    seq: i64,
    /// Deterministic job-stream key.
    job_key: String,
    /// Stable event kind.
    kind: String,
    /// Event schema version.
    version: u16,
    /// Exact JSON payload.
    payload_json: String,
    /// Caller-supplied event time.
    occurred_at: Timestamp,
}

impl SkillJobEvent {
    /// Returns the storage sequence number.
    pub fn seq(&self) -> i64 {
        self.seq
    }

    /// Returns the deterministic job-stream key.
    pub fn job_key(&self) -> &str {
        &self.job_key
    }

    /// Returns the stable event kind.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// Returns the event schema version.
    pub fn version(&self) -> u16 {
        self.version
    }

    /// Returns the exact stored payload JSON.
    pub fn payload_json(&self) -> &str {
        &self.payload_json
    }

    /// Parses the stored payload as JSON.
    pub fn payload(&self) -> Result<Value, SkillJobError> {
        serde_json::from_str(&self.payload_json).map_err(|error| SkillJobError::Corrupt {
            id: self.seq,
            message: format!("skill job event payload is not valid JSON: {error}"),
        })
    }

    /// Returns the caller-supplied event time.
    pub fn occurred_at(&self) -> Timestamp {
        self.occurred_at
    }
}

/// Counts returned by [`SkillLog::rebuild_from_events`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkillProjectionRebuild {
    /// Number of events replayed.
    pub events: u64,
    /// Projection rows inserted.
    pub inserted: u64,
    /// Projection rows updated.
    pub updated: u64,
    /// Projection rows removed because no event stream exists for them.
    pub removed: u64,
}

/// Errors raised while validating, enqueueing, claiming, or transitioning
/// skill jobs.
#[derive(Debug, Error)]
pub enum SkillJobError {
    /// The source document was not a valid serialized `DistillSource`.
    #[error("invalid skill job source: {message}")]
    InvalidSource {
        /// Description of the violated source contract.
        message: String,
    },
    /// The source document exceeded the storage bound.
    #[error("skill job source exceeds {max_bytes} bytes (got {actual})")]
    SourceTooLarge {
        /// Maximum allowed bytes.
        max_bytes: usize,
        /// Observed bytes.
        actual: usize,
    },
    /// A stored job row violates an invariant enforced by this layer.
    #[error("skill job {id} is corrupt: {message}")]
    Corrupt {
        /// Row id of the corrupt job.
        id: i64,
        /// Description of the violated invariant.
        message: String,
    },
    /// The requested job does not exist in the requested workspace.
    #[error("skill job {id} does not exist")]
    NotFound {
        /// Requested row id.
        id: i64,
    },
    /// A transition was attempted from the wrong state.
    #[error("skill job {id} cannot transition from {from:?} to {to:?}")]
    InvalidTransition {
        /// Row id.
        id: i64,
        /// State found before the transition.
        from: SkillJobStatus,
        /// Requested target state.
        to: SkillJobStatus,
    },
    /// An insert succeeded or conflicted but the row could not be read back.
    #[error("enqueued skill job could not be read back")]
    EnqueueLookup,
    /// A numeric value could not be represented in SQLite.
    #[error("skill job field {field} value {value} is out of range")]
    ValueOutOfRange {
        /// Field name.
        field: &'static str,
        /// Rejected value.
        value: u64,
    },
    /// A skill-job event payload could not be encoded.
    #[error("failed to encode skill job event: {0}")]
    Encode(#[source] serde_json::Error),
    /// A stored skill-job event payload could not be decoded.
    #[error("failed to decode skill job event: {0}")]
    Decode(#[source] serde_json::Error),
    /// A read or write query failed.
    #[error("failed to query skill jobs: {0}")]
    Query(#[source] rusqlite::Error),
    /// The atomic claim transaction failed.
    #[error("failed to claim a skill job: {0}")]
    Claim(#[source] rusqlite::Error),
    /// A session still has pending or processing jobs.
    #[error("session `{session_id}` still has {active} active skill job(s)")]
    ActiveJobs {
        /// Session with active jobs.
        session_id: String,
        /// Number of pending or processing jobs.
        active: u64,
    },
    /// A session-wide skill-job deletion failed.
    #[error("failed to delete skill jobs for session `{session_id}`: {source}")]
    DeleteSession {
        /// Session whose jobs were targeted.
        session_id: String,
        /// Underlying SQLite error.
        #[source]
        source: rusqlite::Error,
    },
    /// A job was submitted to an adapter bound to another workspace.
    #[error("skill job does not belong to this store's workspace")]
    WorkspaceMismatch,
    /// The connection mutex was poisoned by a panicking caller.
    #[error("skill job store connection mutex is poisoned")]
    ConnectionPoisoned,
    /// The blocking task failed to complete.
    #[error("skill job blocking task failed: {message}")]
    TaskJoin {
        /// Join error text.
        message: String,
    },
}

impl SkillLog {
    /// Counts pending or processing jobs for `workspace`.
    pub fn count_active_jobs(&self, workspace: &WorkspaceScope) -> Result<u64, SkillJobError> {
        let count: i64 = self
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM skill_jobs WHERE workspace_scope = ?1 AND status IN ('pending', 'processing')",
                [workspace.as_str()],
                |row| row.get(0),
            )
            .map_err(SkillJobError::Query)?;
        u64::try_from(count)
            .map_err(|_| SkillJobError::Query(rusqlite::Error::IntegralValueOutOfRange(0, count)))
    }

    /// Counts pending or processing jobs for `session`.
    pub fn count_active_jobs_for_session(&self, session: &SessionId) -> Result<u64, SkillJobError> {
        let count: i64 = self
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM skill_jobs                  WHERE session_id = ?1 AND status IN ('pending', 'processing')",
                [session.as_str()],
                |row| row.get(0),
            )
            .map_err(SkillJobError::Query)?;
        u64::try_from(count)
            .map_err(|_| SkillJobError::Query(rusqlite::Error::IntegralValueOutOfRange(0, count)))
    }

    /// Counts terminal (`done` or `failed`) jobs for `session`.
    pub fn count_terminal_jobs_for_session(
        &self,
        session: &SessionId,
    ) -> Result<u64, SkillJobError> {
        let count: i64 = self
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM skill_jobs                  WHERE session_id = ?1 AND status IN ('done', 'failed')",
                [session.as_str()],
                |row| row.get(0),
            )
            .map_err(SkillJobError::Query)?;
        u64::try_from(count)
            .map_err(|_| SkillJobError::Query(rusqlite::Error::IntegralValueOutOfRange(0, count)))
    }

    /// Deletes terminal (`done` or `failed`) jobs for `session`.
    ///
    /// Active jobs are deliberately left untouched; callers must check
    /// [`Self::count_active_jobs_for_session`] first and refuse the operation.
    pub fn delete_terminal_jobs_for_session(
        &self,
        session: &SessionId,
    ) -> Result<usize, SkillJobError> {
        let connection = self.connection();
        let session_id = session.to_string();
        let map_error = |source| SkillJobError::DeleteSession {
            session_id: session_id.clone(),
            source,
        };
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_error)?;
        let result = (|| -> Result<usize, SkillJobError> {
            let rows: Vec<(String, String)> = {
                let mut statement = connection
                    .prepare(
                        "SELECT job_key, source_digest FROM skill_jobs                          WHERE session_id = ?1 AND status IN ('done', 'failed')",
                    )
                    .map_err(SkillJobError::Query)?;
                let mapped = statement
                    .query_map([session.as_str()], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(SkillJobError::Query)?;
                let mut rows = Vec::new();
                for row in mapped {
                    rows.push(row.map_err(SkillJobError::Query)?);
                }
                rows
            };
            let count = connection
                .execute(
                    "DELETE FROM skill_jobs                      WHERE session_id = ?1 AND status IN ('done', 'failed')",
                    [session.as_str()],
                )
                .map_err(map_error)?;
            for (job_key, digest) in rows {
                connection
                    .execute(
                        "DELETE FROM skill_job_events WHERE job_key = ?1",
                        [&job_key],
                    )
                    .map_err(SkillJobError::Query)?;
                connection
                    .execute(
                        "DELETE FROM skill_job_sources                          WHERE digest = ?1                            AND NOT EXISTS (SELECT 1 FROM skill_jobs WHERE source_digest = ?1)",
                        [&digest],
                    )
                    .map_err(SkillJobError::Query)?;
            }
            Ok(count)
        })();
        match result {
            Ok(count) => {
                connection.execute_batch("COMMIT").map_err(map_error)?;
                Ok(count)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }
}

/// Raw row values before status and source decoding.
#[derive(Debug)]
struct RawSkillJob {
    /// SQLite row id.
    id: i64,
    /// Deterministic job-stream key.
    job_key: String,
    /// Content-addressed source digest.
    source_digest: String,
    /// Workspace partition.
    workspace_scope: String,
    /// Source session id.
    session_id: String,
    /// Source turn index.
    turn_index: i64,
    /// Bounded serialized source.
    source_json: String,
    /// Lifecycle state.
    status: String,
    /// Claim count.
    attempts: i64,
    /// Terminal error.
    last_error: Option<String>,
    /// Enqueue time.
    created_at: i64,
    /// Latest transition time.
    updated_at: i64,
    /// Latest claim time.
    claimed_at: Option<i64>,
}

impl SkillLog {
    /// Enqueues `job`, returning the stored job.
    ///
    /// Enqueue is idempotent on `(workspace_scope, session_id, turn_index)`.
    /// A duplicate returns the existing row unchanged; it never replaces a
    /// `pending`, `processing`, `done`, or `failed` row and never changes its
    /// `source_json` or `created_at`.
    pub fn enqueue_job(&self, job: NewSkillJob) -> Result<SkillJob, SkillJobError> {
        let turn_index =
            i64::try_from(job.turn_index).map_err(|_| SkillJobError::ValueOutOfRange {
                field: "turn_index",
                value: job.turn_index,
            })?;
        let job_key = skill_job_key(&job.workspace_scope, &job.session_id, job.turn_index);
        let source_digest = sha256_hex(job.source_json.as_bytes());
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Query)?;
        let result = (|| -> Result<SkillJob, SkillJobError> {
            let inserted = connection
                .execute(
                    "INSERT INTO skill_jobs \
                     (job_key, source_digest, workspace_scope, session_id, turn_index, source_json, \
                      status, attempts, last_error, created_at, updated_at, claimed_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', 0, NULL, ?7, ?7, NULL) \
                     ON CONFLICT(workspace_scope, session_id, turn_index) DO NOTHING",
                    params![
                        job_key,
                        source_digest,
                        job.workspace_scope.as_str(),
                        job.session_id.as_str(),
                        turn_index,
                        &job.source_json,
                        job.created_at.as_millis(),
                    ],
                )
                .map_err(SkillJobError::Query)?;
            if inserted > 0 {
                connection
                    .execute(
                        "INSERT OR IGNORE INTO skill_job_sources \
                         (digest, source_json, created_at) VALUES (?1, ?2, ?3)",
                        params![source_digest, &job.source_json, job.created_at.as_millis(),],
                    )
                    .map_err(SkillJobError::Query)?;
                let event = SkillJobEnqueuedEvent {
                    job_key: job_key.clone(),
                    source_digest,
                    workspace_scope: job.workspace_scope.as_str().to_owned(),
                    session_id: job.session_id.clone(),
                    turn_index: job.turn_index,
                    created_at: job.created_at.as_millis(),
                    trigger: "turn_completed".to_owned(),
                };
                append_job_event(connection, &job_key, &event, job.created_at.as_millis())?;
            }
            self.find_job_by_source(&job.workspace_scope, &job.session_id, job.turn_index)?
                .ok_or(SkillJobError::EnqueueLookup)
        })();
        match result {
            Ok(job) => {
                connection
                    .execute_batch("COMMIT")
                    .map_err(SkillJobError::Query)?;
                Ok(job)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Returns the job with `id`, including terminal jobs.
    ///
    /// Returns `Ok(None)` when no row has that identifier. Workspace isolation
    /// is enforced by [`SqliteSkillStore`] at the asynchronous boundary.
    pub fn get_job(&self, id: SkillJobId) -> Result<Option<SkillJob>, SkillJobError> {
        let sql = format!("SELECT {JOB_COLUMNS} FROM skill_jobs WHERE id = ?1");
        let raw = self
            .connection()
            .query_row(&sql, [id.get()], decode_raw_job)
            .optional()
            .map_err(SkillJobError::Query)?;
        raw.map(decode_job).transpose()
    }

    /// Returns up to `limit` jobs in `workspace`, oldest first.
    pub fn list_jobs(
        &self,
        workspace: &WorkspaceScope,
        limit: usize,
    ) -> Result<Vec<SkillJob>, SkillJobError> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM skill_jobs WHERE workspace_scope = ?1 \
             ORDER BY created_at ASC, id ASC LIMIT ?2"
        );
        let mut statement = self
            .connection()
            .prepare(&sql)
            .map_err(SkillJobError::Query)?;
        let rows = statement
            .query_map(params![workspace.as_str(), limit], decode_raw_job)
            .map_err(SkillJobError::Query)?;

        let mut jobs = Vec::new();
        for row in rows {
            jobs.push(decode_job(row.map_err(SkillJobError::Query)?)?);
        }
        Ok(jobs)
    }

    /// Atomically claims the next runnable job in `workspace`.
    ///
    /// A job is runnable when it is `pending`, or when it is `processing` and
    /// its `claimed_at` is at or before `now - stale_after` (a null
    /// `claimed_at` is also treated as stale). The oldest `created_at`, then
    /// the oldest id, wins. The selected row becomes `processing`, `attempts`
    /// is incremented, and `claimed_at`/`updated_at` are set to `now`.
    ///
    /// The claim runs in a `BEGIN IMMEDIATE` transaction and uses
    /// `UPDATE ... RETURNING`, so two claims cannot both receive the same row.
    /// Returns `Ok(None)` when no runnable job exists.
    pub fn claim_next_job(
        &self,
        workspace: &WorkspaceScope,
        now: Timestamp,
        stale_after: Duration,
    ) -> Result<Option<SkillJob>, SkillJobError> {
        let stale_before = stale_before(now, stale_after);
        let stale_after_ms = i64::try_from(stale_after.as_millis()).unwrap_or(i64::MAX);
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Claim)?;

        let result = (|| -> Result<Option<SkillJob>, SkillJobError> {
            let candidate = connection
                .query_row(
                    "SELECT id, job_key, status, attempts FROM skill_jobs \
                     WHERE workspace_scope = ?1 \
                       AND ( \
                           status = 'pending' \
                           OR (status = 'processing' \
                               AND (claimed_at IS NULL OR claimed_at <= ?2)) \
                       ) \
                     ORDER BY created_at ASC, id ASC \
                     LIMIT 1",
                    params![workspace.as_str(), stale_before],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    },
                )
                .optional()
                .map_err(SkillJobError::Claim)?;
            let Some((id, job_key, previous_status, previous_attempts)) = candidate else {
                return Ok(None);
            };
            if previous_status == "processing" {
                let previous_attempt =
                    u32::try_from(previous_attempts).map_err(|_| SkillJobError::Corrupt {
                        id,
                        message: "attempts is negative or too large".to_owned(),
                    })?;
                let event = SkillJobReclaimedEvent {
                    job_key: job_key.clone(),
                    previous_attempt,
                    stale_after_ms,
                    reclaimed_at: now.as_millis(),
                };
                append_job_event(connection, &job_key, &event, now.as_millis())?;
            }

            let sql = format!(
                "UPDATE skill_jobs \
                 SET status = 'processing', attempts = attempts + 1, claimed_at = ?2, \
                     updated_at = ?2 \
                 WHERE id = ?1 \
                 RETURNING {JOB_COLUMNS}"
            );
            let raw = connection
                .query_row(&sql, params![id, now.as_millis()], decode_raw_job)
                .optional()
                .map_err(SkillJobError::Claim)?;
            let Some(raw) = raw else {
                return Ok(None);
            };
            let job = decode_job(raw)?;
            let event = SkillJobClaimedEvent {
                job_key: job.job_key().to_owned(),
                attempt: job.attempts(),
                worker_id: "skill-worker".to_owned(),
                claimed_at: now.as_millis(),
            };
            append_job_event(connection, job.job_key(), &event, now.as_millis())?;
            Ok(Some(job))
        })();
        match result {
            Ok(job) => {
                if let Err(source) = connection.execute_batch("COMMIT") {
                    let _ = connection.execute_batch("ROLLBACK");
                    return Err(SkillJobError::Claim(source));
                }
                Ok(job)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Marks a `processing` job as `done`.
    ///
    /// The transition is rejected with [`SkillJobError::InvalidTransition`] if
    /// the job is not currently processing. `last_error` is cleared and
    /// `updated_at` is set to `updated_at`.
    pub fn complete_job(
        &self,
        workspace: &WorkspaceScope,
        id: SkillJobId,
        updated_at: Timestamp,
    ) -> Result<SkillJob, SkillJobError> {
        self.transition_job(workspace, id, SkillJobStatus::Done, None, updated_at)
    }

    /// Marks a `processing` job as `failed`.
    ///
    /// `last_error` is redacted for common credential forms and truncated to
    /// [`MAX_LAST_ERROR_BYTES`] before it is stored. Callers must still pass a
    /// short summary, never a raw provider response, secret, or full tool
    /// output. The transition is rejected with
    /// [`SkillJobError::InvalidTransition`] unless the job is processing.
    pub fn fail_job(
        &self,
        workspace: &WorkspaceScope,
        id: SkillJobId,
        updated_at: Timestamp,
        last_error: &str,
    ) -> Result<SkillJob, SkillJobError> {
        let last_error = redact_and_truncate_error(last_error);
        let last_error = if last_error.is_empty() {
            None
        } else {
            Some(last_error)
        };
        self.transition_job(
            workspace,
            id,
            SkillJobStatus::Failed,
            last_error,
            updated_at,
        )
    }

    /// Records one failed worker attempt for a claimed job.
    ///
    /// The error is redacted and bounded before it is appended to the event
    /// stream and reflected in the projection. The job remains `processing` so
    /// the worker can retry or record a terminal transition.
    pub fn record_attempt_failed(
        &self,
        workspace: &WorkspaceScope,
        id: SkillJobId,
        attempt: u32,
        retryable: bool,
        last_error: &str,
        at: Timestamp,
    ) -> Result<SkillJob, SkillJobError> {
        let redacted = redact_and_truncate_error(last_error);
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Query)?;
        let result = (|| -> Result<SkillJob, SkillJobError> {
            let job = self
                .get_job(id)?
                .filter(|job| job.workspace_scope() == workspace)
                .ok_or(SkillJobError::NotFound { id: id.get() })?;
            let event = SkillJobAttemptFailedEvent {
                job_key: job.job_key().to_owned(),
                attempt,
                retryable,
                redacted_error: redacted.clone(),
                failed_at: at.as_millis(),
            };
            append_job_event(connection, job.job_key(), &event, at.as_millis())?;
            connection
                .execute(
                    "UPDATE skill_jobs SET last_error = ?2, updated_at = ?3 \
                     WHERE id = ?1 AND workspace_scope = ?4",
                    params![id.get(), redacted, at.as_millis(), workspace.as_str()],
                )
                .map_err(SkillJobError::Query)?;
            self.get_job(id)?
                .ok_or(SkillJobError::NotFound { id: id.get() })
        })();
        match result {
            Ok(job) => {
                connection
                    .execute_batch("COMMIT")
                    .map_err(SkillJobError::Query)?;
                Ok(job)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Records that the worker wrote a distilled skill for `id`.
    ///
    /// The event stores only the content digest. Repeated writes with the same
    /// digest are idempotent and do not append duplicate events.
    pub fn record_skill_written(
        &self,
        workspace: &WorkspaceScope,
        id: SkillJobId,
        skill_digest: &str,
        at: Timestamp,
    ) -> Result<(), SkillJobError> {
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Query)?;
        let result = (|| -> Result<(), SkillJobError> {
            let job = self
                .get_job(id)?
                .filter(|job| job.workspace_scope() == workspace)
                .ok_or(SkillJobError::NotFound { id: id.get() })?;
            if latest_skill_digest(connection, job.job_key())?.as_deref() == Some(skill_digest) {
                return Ok(());
            }
            let event = SkillJobSkillWrittenEvent {
                job_key: job.job_key().to_owned(),
                skill_digest: skill_digest.to_owned(),
                written_at: at.as_millis(),
            };
            append_job_event(connection, job.job_key(), &event, at.as_millis())?;
            connection
                .execute(
                    "UPDATE skill_jobs SET updated_at = ?2 WHERE id = ?1",
                    params![id.get(), at.as_millis()],
                )
                .map_err(SkillJobError::Query)?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                connection
                    .execute_batch("COMMIT")
                    .map_err(SkillJobError::Query)?;
                Ok(())
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Returns every recorded event for `job_key` in sequence order.
    pub fn list_job_events(&self, job_key: &str) -> Result<Vec<SkillJobEvent>, SkillJobError> {
        let mut statement = self
            .connection()
            .prepare(
                "SELECT seq, job_key, kind, version, payload_json, occurred_at \
                 FROM skill_job_events WHERE job_key = ?1 ORDER BY seq ASC",
            )
            .map_err(SkillJobError::Query)?;
        let rows = statement
            .query_map([job_key], decode_skill_job_event)
            .map_err(SkillJobError::Query)?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row.map_err(SkillJobError::Query)?);
        }
        Ok(events)
    }

    /// Rebuilds the `skill_jobs` projection from `skill_job_events`.
    ///
    /// Existing rows keep their SQLite ids and are updated in place. Missing
    /// rows are inserted and rows with no event stream are removed. All changes
    /// commit in one `BEGIN IMMEDIATE` transaction.
    pub fn rebuild_from_events(&self) -> Result<SkillProjectionRebuild, SkillJobError> {
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Query)?;
        let result = (|| -> Result<SkillProjectionRebuild, SkillJobError> {
            let expected = fold_job_events(connection)?;
            let event_count: i64 = connection
                .query_row("SELECT COUNT(*) FROM skill_job_events", [], |row| {
                    row.get(0)
                })
                .map_err(SkillJobError::Query)?;
            let existing = load_projection_raw(connection)?;
            let mut inserted = 0_u64;
            let mut updated = 0_u64;
            let mut removed = 0_u64;

            for (job_key, projected) in &expected {
                let source_json: String = connection
                    .query_row(
                        "SELECT source_json FROM skill_job_sources WHERE digest = ?1",
                        [&projected.source_digest],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(SkillJobError::Query)?
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: 0,
                        message: format!(
                            "missing source document for digest `{}`",
                            projected.source_digest
                        ),
                    })?;
                if let Some(raw) = existing.get(job_key) {
                    if raw.source_digest != projected.source_digest
                        || raw.workspace_scope != projected.workspace_scope
                        || raw.session_id != projected.session_id.as_str()
                        || raw.turn_index != i64::try_from(projected.turn_index).unwrap_or(i64::MAX)
                        || raw.source_json != source_json
                        || raw.status != projected.status.as_str()
                        || raw.attempts != i64::from(projected.attempts)
                        || raw.last_error != projected.last_error
                        || raw.created_at != projected.created_at
                        || raw.updated_at != projected.updated_at
                        || raw.claimed_at != projected.claimed_at
                    {
                        connection
                            .execute(
                                "UPDATE skill_jobs SET job_key = ?2, source_digest = ?3, \
                                 workspace_scope = ?4, session_id = ?5, turn_index = ?6, \
                                 source_json = ?7, status = ?8, attempts = ?9, last_error = ?10, \
                                 created_at = ?11, updated_at = ?12, claimed_at = ?13 \
                                 WHERE id = ?1",
                                params![
                                    raw.id,
                                    projected.job_key,
                                    projected.source_digest,
                                    projected.workspace_scope,
                                    projected.session_id.as_str(),
                                    i64::try_from(projected.turn_index).unwrap_or(i64::MAX),
                                    source_json,
                                    projected.status.as_str(),
                                    i64::from(projected.attempts),
                                    projected.last_error,
                                    projected.created_at,
                                    projected.updated_at,
                                    projected.claimed_at,
                                ],
                            )
                            .map_err(SkillJobError::Query)?;
                        updated += 1;
                    }
                } else {
                    connection
                        .execute(
                            "INSERT INTO skill_jobs \
                             (job_key, source_digest, workspace_scope, session_id, turn_index, \
                              source_json, status, attempts, last_error, created_at, updated_at, \
                              claimed_at) \
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                            params![
                                projected.job_key,
                                projected.source_digest,
                                projected.workspace_scope,
                                projected.session_id.as_str(),
                                i64::try_from(projected.turn_index).unwrap_or(i64::MAX),
                                source_json,
                                projected.status.as_str(),
                                i64::from(projected.attempts),
                                projected.last_error,
                                projected.created_at,
                                projected.updated_at,
                                projected.claimed_at,
                            ],
                        )
                        .map_err(SkillJobError::Query)?;
                    inserted += 1;
                }
            }

            for (job_key, raw) in existing {
                if !expected.contains_key(&job_key) {
                    connection
                        .execute("DELETE FROM skill_jobs WHERE id = ?1", [raw.id])
                        .map_err(SkillJobError::Query)?;
                    connection
                        .execute(
                            "DELETE FROM skill_job_sources WHERE digest = ?1 \
                             AND NOT EXISTS (SELECT 1 FROM skill_jobs WHERE source_digest = ?1)",
                            [&raw.source_digest],
                        )
                        .map_err(SkillJobError::Query)?;
                    removed += 1;
                }
            }

            Ok(SkillProjectionRebuild {
                events: u64::try_from(event_count).unwrap_or(u64::MAX),
                inserted,
                updated,
                removed,
            })
        })();
        match result {
            Ok(report) => {
                connection
                    .execute_batch("COMMIT")
                    .map_err(SkillJobError::Query)?;
                Ok(report)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Compares the live `skill_jobs` projection with the event stream.
    pub fn projection_matches_events(&self) -> Result<bool, SkillJobError> {
        let connection = self.connection();
        let expected = fold_job_events(connection)?;
        let existing = load_projection_raw(connection)?;
        if expected.len() != existing.len() {
            return Ok(false);
        }
        for (job_key, projected) in &expected {
            let Some(raw) = existing.get(job_key) else {
                return Ok(false);
            };
            let source_json: Option<String> = connection
                .query_row(
                    "SELECT source_json FROM skill_job_sources WHERE digest = ?1",
                    [&projected.source_digest],
                    |row| row.get(0),
                )
                .optional()
                .map_err(SkillJobError::Query)?;
            let turn_index = i64::try_from(projected.turn_index).unwrap_or(i64::MAX);
            let matches = raw.source_digest == projected.source_digest
                && raw.workspace_scope == projected.workspace_scope
                && raw.session_id == projected.session_id.as_str()
                && raw.turn_index == turn_index
                && source_json.as_deref() == Some(raw.source_json.as_str())
                && raw.status == projected.status.as_str()
                && raw.attempts == i64::from(projected.attempts)
                && raw.last_error == projected.last_error
                && raw.created_at == projected.created_at
                && raw.updated_at == projected.updated_at
                && raw.claimed_at == projected.claimed_at;
            if !matches {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Conditional update shared by the terminal transitions.
    fn transition_job(
        &self,
        workspace: &WorkspaceScope,
        id: SkillJobId,
        target: SkillJobStatus,
        last_error: Option<String>,
        updated_at: Timestamp,
    ) -> Result<SkillJob, SkillJobError> {
        let connection = self.connection();
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(SkillJobError::Query)?;
        let result = (|| -> Result<SkillJob, SkillJobError> {
            let sql = format!(
                "UPDATE skill_jobs \
                 SET status = ?3, last_error = ?4, updated_at = ?5 \
                 WHERE id = ?1 AND workspace_scope = ?2 AND status = 'processing' \
                 RETURNING {JOB_COLUMNS}"
            );
            let raw = connection
                .query_row(
                    &sql,
                    params![
                        id.get(),
                        workspace.as_str(),
                        target.as_str(),
                        last_error,
                        updated_at.as_millis(),
                    ],
                    decode_raw_job,
                )
                .optional()
                .map_err(SkillJobError::Query)?;

            if let Some(raw) = raw {
                let job = decode_job(raw)?;
                match target {
                    SkillJobStatus::Done => {
                        let skill_digest = latest_skill_digest(connection, job.job_key())?
                            .unwrap_or_else(|| job.source_digest().to_owned());
                        let event = SkillJobCompletedEvent {
                            job_key: job.job_key().to_owned(),
                            attempt: job.attempts(),
                            skill_digest,
                            completed_at: updated_at.as_millis(),
                        };
                        append_job_event(
                            connection,
                            job.job_key(),
                            &event,
                            updated_at.as_millis(),
                        )?;
                    }
                    SkillJobStatus::Failed => {
                        let event = SkillJobFailedEvent {
                            job_key: job.job_key().to_owned(),
                            attempt: job.attempts(),
                            redacted_error: job.last_error().unwrap_or_default().to_owned(),
                            failed_at: updated_at.as_millis(),
                        };
                        append_job_event(
                            connection,
                            job.job_key(),
                            &event,
                            updated_at.as_millis(),
                        )?;
                    }
                    SkillJobStatus::Pending | SkillJobStatus::Processing => {}
                }
                return Ok(job);
            }

            match self.get_job(id)? {
                Some(job) if job.workspace_scope() == workspace => {
                    Err(SkillJobError::InvalidTransition {
                        id: id.get(),
                        from: job.status(),
                        to: target,
                    })
                }
                _ => Err(SkillJobError::NotFound { id: id.get() }),
            }
        })();
        match result {
            Ok(job) => {
                connection
                    .execute_batch("COMMIT")
                    .map_err(SkillJobError::Query)?;
                Ok(job)
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    /// Reads one job by its idempotency key.
    fn find_job_by_source(
        &self,
        workspace: &WorkspaceScope,
        session_id: &SessionId,
        turn_index: u64,
    ) -> Result<Option<SkillJob>, SkillJobError> {
        let turn_index = i64::try_from(turn_index).map_err(|_| SkillJobError::ValueOutOfRange {
            field: "turn_index",
            value: turn_index,
        })?;
        let sql = format!(
            "SELECT {JOB_COLUMNS} FROM skill_jobs \
             WHERE workspace_scope = ?1 AND session_id = ?2 AND turn_index = ?3"
        );
        let raw = self
            .connection()
            .query_row(
                &sql,
                params![workspace.as_str(), session_id.as_str(), turn_index],
                decode_raw_job,
            )
            .optional()
            .map_err(SkillJobError::Query)?;
        raw.map(decode_job).transpose()
    }
}

impl SqliteSkillStore {
    /// Enqueues `job` if it belongs to this store's workspace.
    ///
    /// Duplicate handling matches [`SkillLog::enqueue_job`].
    pub async fn enqueue_job(&self, job: NewSkillJob) -> Result<SkillJob, SkillJobError> {
        if job.workspace_scope() != self.workspace_scope() {
            return Err(SkillJobError::WorkspaceMismatch);
        }
        let log = self.shared_log();
        run_blocking_job(log, move |log| log.enqueue_job(job)).await
    }

    /// Returns the job with `id` if it belongs to this store's workspace.
    pub async fn get_job(&self, id: SkillJobId) -> Result<Option<SkillJob>, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            Ok(log
                .get_job(id)?
                .filter(|job| job.workspace_scope() == &workspace))
        })
        .await
    }

    /// Counts pending or processing jobs in this store's workspace.
    pub async fn count_active_jobs(&self) -> Result<u64, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| log.count_active_jobs(&workspace)).await
    }

    /// Returns up to `limit` jobs in this store's workspace, oldest first.
    pub async fn list_jobs(&self, limit: usize) -> Result<Vec<SkillJob>, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| log.list_jobs(&workspace, limit)).await
    }

    /// Claims the next runnable job in this store's workspace.
    ///
    /// Semantics match [`SkillLog::claim_next_job`].
    pub async fn claim_next_job(
        &self,
        now: Timestamp,
        stale_after: Duration,
    ) -> Result<Option<SkillJob>, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            log.claim_next_job(&workspace, now, stale_after)
        })
        .await
    }

    /// Marks a processing job in this store's workspace as `done`.
    pub async fn complete_job(
        &self,
        id: SkillJobId,
        updated_at: Timestamp,
    ) -> Result<SkillJob, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| log.complete_job(&workspace, id, updated_at)).await
    }

    /// Marks a processing job in this store's workspace as `failed`.
    ///
    /// Error redaction and truncation match [`SkillLog::fail_job`].
    pub async fn fail_job(
        &self,
        id: SkillJobId,
        updated_at: Timestamp,
        last_error: &str,
    ) -> Result<SkillJob, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let last_error = last_error.to_owned();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            log.fail_job(&workspace, id, updated_at, &last_error)
        })
        .await
    }

    /// Records one failed worker attempt for a job in this store's workspace.
    pub async fn record_attempt_failed(
        &self,
        id: SkillJobId,
        attempt: u32,
        retryable: bool,
        last_error: &str,
        at: Timestamp,
    ) -> Result<SkillJob, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let last_error = last_error.to_owned();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            log.record_attempt_failed(&workspace, id, attempt, retryable, &last_error, at)
        })
        .await
    }

    /// Records that a distilled skill was written for a job in this workspace.
    pub async fn record_skill_written(
        &self,
        id: SkillJobId,
        skill_digest: &str,
        at: Timestamp,
    ) -> Result<(), SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let skill_digest = skill_digest.to_owned();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            log.record_skill_written(&workspace, id, &skill_digest, at)
        })
        .await
    }

    /// Returns every recorded event for `id` in sequence order.
    pub async fn list_job_events(
        &self,
        id: SkillJobId,
    ) -> Result<Vec<SkillJobEvent>, SkillJobError> {
        let workspace = self.workspace_scope().clone();
        let log = self.shared_log();
        run_blocking_job(log, move |log| {
            let Some(job) = log
                .get_job(id)?
                .filter(|job| job.workspace_scope() == &workspace)
            else {
                return Err(SkillJobError::NotFound { id: id.get() });
            };
            log.list_job_events(job.job_key())
        })
        .await
    }

    /// Rebuilds the projection in this store's database from its event stream.
    pub async fn rebuild_from_events(&self) -> Result<SkillProjectionRebuild, SkillJobError> {
        let log = self.shared_log();
        run_blocking_job(log, |log| log.rebuild_from_events()).await
    }

    /// Returns whether the projection matches the event stream.
    pub async fn projection_matches_events(&self) -> Result<bool, SkillJobError> {
        let log = self.shared_log();
        run_blocking_job(log, |log| log.projection_matches_events()).await
    }
}

/// Runs one synchronous skill-job operation on the blocking pool.
async fn run_blocking_job<T, F>(log: Arc<Mutex<SkillLog>>, operation: F) -> Result<T, SkillJobError>
where
    T: Send + 'static,
    F: FnOnce(&mut SkillLog) -> Result<T, SkillJobError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let mut log = log.lock().map_err(|_| SkillJobError::ConnectionPoisoned)?;
        operation(&mut log)
    })
    .await
    .map_err(|source| SkillJobError::TaskJoin {
        message: source.to_string(),
    })?
}

/// Reads one row in [`JOB_COLUMNS`] order.
fn decode_raw_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawSkillJob> {
    Ok(RawSkillJob {
        id: row.get(0)?,
        job_key: row.get(1)?,
        source_digest: row.get(2)?,
        workspace_scope: row.get(3)?,
        session_id: row.get(4)?,
        turn_index: row.get(5)?,
        source_json: row.get(6)?,
        status: row.get(7)?,
        attempts: row.get(8)?,
        last_error: row.get(9)?,
        created_at: row.get(10)?,
        updated_at: row.get(11)?,
        claimed_at: row.get(12)?,
    })
}

/// Decodes one raw row into a public job, validating every stored invariant.
fn decode_job(raw: RawSkillJob) -> Result<SkillJob, SkillJobError> {
    let status = SkillJobStatus::from_db(raw.id, &raw.status)?;
    let workspace_scope =
        WorkspaceScope::new(raw.workspace_scope).map_err(|_| SkillJobError::Corrupt {
            id: raw.id,
            message: "workspace scope is empty".to_owned(),
        })?;
    let turn_index = u64::try_from(raw.turn_index).map_err(|_| SkillJobError::Corrupt {
        id: raw.id,
        message: "turn_index is negative".to_owned(),
    })?;
    let attempts = u32::try_from(raw.attempts).map_err(|_| SkillJobError::Corrupt {
        id: raw.id,
        message: "attempts is negative or too large".to_owned(),
    })?;
    let session_id = SessionId::new(raw.session_id);
    validate_source_json(&raw.source_json, &session_id, turn_index).map_err(|message| {
        SkillJobError::Corrupt {
            id: raw.id,
            message,
        }
    })?;
    if raw.job_key.is_empty() || raw.source_digest.is_empty() {
        return Err(SkillJobError::Corrupt {
            id: raw.id,
            message: "job_key and source_digest must be non-empty".to_owned(),
        });
    }

    Ok(SkillJob {
        id: SkillJobId::from_raw(raw.id),
        job_key: raw.job_key,
        source_digest: raw.source_digest,
        workspace_scope,
        session_id,
        turn_index,
        source_json: raw.source_json,
        status,
        attempts,
        last_error: raw.last_error,
        created_at: Timestamp::from_millis(raw.created_at),
        updated_at: Timestamp::from_millis(raw.updated_at),
        claimed_at: raw.claimed_at.map(Timestamp::from_millis),
    })
}

/// Validates the bounded serialized `DistillSource` contract.
fn validate_source_json(
    source_json: &str,
    session_id: &SessionId,
    turn_index: u64,
) -> Result<(), String> {
    if source_json.len() > MAX_SOURCE_JSON_BYTES {
        return Err(format!(
            "source JSON exceeds {MAX_SOURCE_JSON_BYTES} bytes (got {})",
            source_json.len()
        ));
    }

    let value: Value = serde_json::from_str(source_json)
        .map_err(|error| format!("source JSON is not valid JSON: {error}"))?;
    let object = value
        .as_object()
        .ok_or_else(|| "source JSON must be an object".to_owned())?;
    if object.len() != SOURCE_FIELDS.len()
        || SOURCE_FIELDS
            .iter()
            .any(|field| !object.contains_key(*field))
    {
        return Err(format!(
            "source JSON must contain exactly these fields: {}",
            SOURCE_FIELDS.join(", ")
        ));
    }

    let document_session = object
        .get("session_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "source JSON field `session_id` must be a string".to_owned())?;
    if document_session != session_id.as_str() {
        return Err(format!(
            "source JSON session_id `{document_session}` does not match job session_id `{}`",
            session_id.as_str()
        ));
    }

    let document_turn = object
        .get("turn_index")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            "source JSON field `turn_index` must be a non-negative integer".to_owned()
        })?;
    if document_turn != turn_index {
        return Err(format!(
            "source JSON turn_index {document_turn} does not match job turn_index {turn_index}"
        ));
    }

    for field in ["user_goal", "final_answer"] {
        if object.get(field).and_then(Value::as_str).is_none() {
            return Err(format!("source JSON field `{field}` must be a string"));
        }
    }

    let summaries = object
        .get("tool_summaries")
        .and_then(Value::as_array)
        .ok_or_else(|| "source JSON field `tool_summaries` must be an array".to_owned())?;
    if summaries.iter().any(|summary| !summary.is_string()) {
        return Err("source JSON field `tool_summaries` must contain only strings".to_owned());
    }

    for field in ["tool_call_count", "assistant_rounds", "acceptance_failures"] {
        if object.get(field).and_then(Value::as_u64).is_none() {
            return Err(format!(
                "source JSON field `{field}` must be a non-negative integer"
            ));
        }
    }

    Ok(())
}

/// Folded projection state for one job stream.
struct ProjectedJob {
    /// Deterministic job-stream key.
    job_key: String,
    /// Content-addressed source digest.
    source_digest: String,
    /// Workspace partition.
    workspace_scope: String,
    /// Source session identifier.
    session_id: SessionId,
    /// Source turn index.
    turn_index: u64,
    /// Current lifecycle state.
    status: SkillJobStatus,
    /// Claim count.
    attempts: u32,
    /// Terminal or latest redacted error.
    last_error: Option<String>,
    /// Enqueue time.
    created_at: i64,
    /// Latest transition time.
    updated_at: i64,
    /// Latest claim time.
    claimed_at: Option<i64>,
}

/// Computes the deterministic job-stream key for one enqueue tuple.
///
/// The key is stable across processes and resume runs, which makes it the
/// event-stream primary key and the idempotency boundary.
pub fn skill_job_key(
    workspace_scope: &WorkspaceScope,
    session_id: &SessionId,
    turn_index: u64,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"jessica.skill.job.v1");
    hasher.update([0]);
    hasher.update(workspace_scope.as_str().as_bytes());
    hasher.update([0]);
    hasher.update(session_id.as_str().as_bytes());
    hasher.update([0]);
    hasher.update(turn_index.to_be_bytes());
    let digest = hex_lower(&hasher.finalize());
    format!("job-{}", &digest[..32])
}

/// Returns the lowercase hexadecimal encoding of `bytes`.
fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

/// Returns the SHA-256 hex digest of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

/// Appends one typed skill-job event using the caller's open transaction.
fn append_job_event<T: EventData>(
    connection: &Connection,
    job_key: &str,
    payload: &T,
    occurred_at: i64,
) -> Result<(), SkillJobError> {
    let payload_json = serde_json::to_string(payload).map_err(SkillJobError::Encode)?;
    connection
        .execute(
            "INSERT INTO skill_job_events \
             (job_key, kind, version, payload_json, occurred_at) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                job_key,
                T::KIND,
                i64::from(T::VERSION),
                payload_json,
                occurred_at,
            ],
        )
        .map_err(SkillJobError::Query)?;
    Ok(())
}

/// Returns the latest written-skill digest for a job, when one exists.
fn latest_skill_digest(
    connection: &Connection,
    job_key: &str,
) -> Result<Option<String>, SkillJobError> {
    let payload: Option<String> = connection
        .query_row(
            "SELECT payload_json FROM skill_job_events \
             WHERE job_key = ?1 AND kind = ?2 ORDER BY seq DESC LIMIT 1",
            params![job_key, SKILL_JOB_EVENT_SKILL_WRITTEN],
            |row| row.get(0),
        )
        .optional()
        .map_err(SkillJobError::Query)?;
    match payload {
        Some(payload) => {
            let event: SkillJobSkillWrittenEvent =
                serde_json::from_str(&payload).map_err(SkillJobError::Decode)?;
            Ok(Some(event.skill_digest))
        }
        None => Ok(None),
    }
}

/// Decodes one raw event row.
fn decode_skill_job_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<SkillJobEvent> {
    let seq: i64 = row.get(0)?;
    let job_key: String = row.get(1)?;
    let kind: String = row.get(2)?;
    let version_value: i64 = row.get(3)?;
    let version = u16::try_from(version_value)
        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(3, version_value))?;
    let payload_json: String = row.get(4)?;
    let occurred_at: i64 = row.get(5)?;
    Ok(SkillJobEvent {
        seq,
        job_key,
        kind,
        version,
        payload_json,
        occurred_at: Timestamp::from_millis(occurred_at),
    })
}

/// Loads all raw projection rows keyed by `job_key`.
fn load_projection_raw(
    connection: &Connection,
) -> Result<std::collections::BTreeMap<String, RawSkillJob>, SkillJobError> {
    let sql = format!("SELECT {JOB_COLUMNS} FROM skill_jobs");
    let mut statement = connection.prepare(&sql).map_err(SkillJobError::Query)?;
    let rows = statement
        .query_map([], decode_raw_job)
        .map_err(SkillJobError::Query)?;
    let mut jobs = std::collections::BTreeMap::new();
    for row in rows {
        let raw = row.map_err(SkillJobError::Query)?;
        jobs.insert(raw.job_key.clone(), raw);
    }
    Ok(jobs)
}

/// Folds `skill_job_events` into the expected projection state.
fn fold_job_events(
    connection: &Connection,
) -> Result<std::collections::BTreeMap<String, ProjectedJob>, SkillJobError> {
    let mut statement = connection
        .prepare(
            "SELECT seq, job_key, kind, version, payload_json, occurred_at \
             FROM skill_job_events ORDER BY seq ASC",
        )
        .map_err(SkillJobError::Query)?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .map_err(SkillJobError::Query)?;
    let mut jobs: std::collections::BTreeMap<String, ProjectedJob> =
        std::collections::BTreeMap::new();
    for row in rows {
        let (seq, job_key, kind, version, payload_json) = row.map_err(SkillJobError::Query)?;
        if version <= 0 || u16::try_from(version).is_err() {
            return Err(SkillJobError::Corrupt {
                id: seq,
                message: "skill job event version is out of range".to_owned(),
            });
        }
        let payload: Value =
            serde_json::from_str(&payload_json).map_err(|error| SkillJobError::Corrupt {
                id: seq,
                message: format!("skill job event payload is not valid JSON: {error}"),
            })?;
        let decode_error = |error: serde_json::Error| SkillJobError::Corrupt {
            id: seq,
            message: format!("skill job event `{kind}` payload is invalid: {error}"),
        };
        match kind.as_str() {
            SKILL_JOB_EVENT_ENQUEUED => {
                let event: SkillJobEnqueuedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                if event.job_key != job_key {
                    return Err(SkillJobError::Corrupt {
                        id: seq,
                        message: "enqueued event job_key disagrees with its stream".to_owned(),
                    });
                }
                let workspace_scope = WorkspaceScope::new(event.workspace_scope).map_err(|_| {
                    SkillJobError::Corrupt {
                        id: seq,
                        message: "enqueued event has an empty workspace scope".to_owned(),
                    }
                })?;
                jobs.insert(
                    job_key.clone(),
                    ProjectedJob {
                        job_key,
                        source_digest: event.source_digest,
                        workspace_scope: workspace_scope.as_str().to_owned(),
                        session_id: event.session_id,
                        turn_index: event.turn_index,
                        status: SkillJobStatus::Pending,
                        attempts: 0,
                        last_error: None,
                        created_at: event.created_at,
                        updated_at: event.created_at,
                        claimed_at: None,
                    },
                );
            }
            SKILL_JOB_EVENT_CLAIMED => {
                let event: SkillJobClaimedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "claimed event arrived before enqueued".to_owned(),
                    })?;
                job.status = SkillJobStatus::Processing;
                job.attempts = event.attempt;
                job.claimed_at = Some(event.claimed_at);
                job.updated_at = event.claimed_at;
            }
            SKILL_JOB_EVENT_RECLAIMED => {
                let event: SkillJobReclaimedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "reclaimed event arrived before enqueued".to_owned(),
                    })?;
                job.status = SkillJobStatus::Pending;
                job.updated_at = event.reclaimed_at;
            }
            SKILL_JOB_EVENT_ATTEMPT_FAILED => {
                let event: SkillJobAttemptFailedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "attempt_failed event arrived before enqueued".to_owned(),
                    })?;
                job.last_error = (!event.redacted_error.is_empty()).then_some(event.redacted_error);
                job.updated_at = event.failed_at;
            }
            SKILL_JOB_EVENT_COMPLETED => {
                let event: SkillJobCompletedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "completed event arrived before enqueued".to_owned(),
                    })?;
                job.status = SkillJobStatus::Done;
                job.attempts = job.attempts.max(event.attempt);
                job.last_error = None;
                job.updated_at = event.completed_at;
            }
            SKILL_JOB_EVENT_FAILED => {
                let event: SkillJobFailedEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "failed event arrived before enqueued".to_owned(),
                    })?;
                job.status = SkillJobStatus::Failed;
                job.attempts = job.attempts.max(event.attempt);
                job.last_error = (!event.redacted_error.is_empty()).then_some(event.redacted_error);
                job.updated_at = event.failed_at;
            }
            SKILL_JOB_EVENT_SKILL_WRITTEN => {
                let event: SkillJobSkillWrittenEvent =
                    serde_json::from_value(payload).map_err(decode_error)?;
                let job = jobs
                    .get_mut(&job_key)
                    .ok_or_else(|| SkillJobError::Corrupt {
                        id: seq,
                        message: "skill_written event arrived before enqueued".to_owned(),
                    })?;
                job.updated_at = event.written_at;
            }
            _ => {
                // Unknown future event kinds are preserved in the stream and
                // ignored by the current projection.
            }
        }
    }
    Ok(jobs)
}

/// Returns whether `table` has a column named `column`.
fn table_has_column(connection: &Connection, table: &str, column: &str) -> rusqlite::Result<bool> {
    let mut statement = connection.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Installs additive skill-job event columns, indexes, triggers, and backfill.
///
/// Raw legacy skill-job row read before the v5 event columns are backfilled.
struct LegacySkillJobRow {
    /// SQLite row id.
    id: i64,
    /// Workspace partition.
    workspace_scope: String,
    /// Source session id.
    session_id: String,
    /// Source turn index.
    turn_index: i64,
    /// Serialized source document.
    source_json: String,
    /// Lifecycle state.
    status: String,
    /// Claim count.
    attempts: i64,
    /// Last redacted error.
    last_error: Option<String>,
    /// Enqueue time.
    created_at: i64,
    /// Latest transition time.
    updated_at: i64,
    /// Latest claim time.
    claimed_at: Option<i64>,
}

/// Existing version-1 databases receive the new columns and synthesized
/// lifecycle events without rewriting compatible `skill_jobs` data.
pub(crate) fn migrate_skill_job_schema(connection: &Connection) -> rusqlite::Result<()> {
    if !table_has_column(connection, "skill_jobs", "job_key")? {
        connection.execute_batch("ALTER TABLE skill_jobs ADD COLUMN job_key TEXT")?;
    }
    if !table_has_column(connection, "skill_jobs", "source_digest")? {
        connection.execute_batch("ALTER TABLE skill_jobs ADD COLUMN source_digest TEXT")?;
    }

    let legacy_rows: Vec<LegacySkillJobRow> = {
        let mut statement = connection.prepare(
            "SELECT id, workspace_scope, session_id, turn_index, source_json, status, attempts, \
                    last_error, created_at, updated_at, claimed_at \
             FROM skill_jobs WHERE job_key IS NULL OR source_digest IS NULL",
        )?;
        let mapped = statement.query_map([], |row| {
            Ok(LegacySkillJobRow {
                id: row.get(0)?,
                workspace_scope: row.get(1)?,
                session_id: row.get(2)?,
                turn_index: row.get(3)?,
                source_json: row.get(4)?,
                status: row.get(5)?,
                attempts: row.get(6)?,
                last_error: row.get(7)?,
                created_at: row.get(8)?,
                updated_at: row.get(9)?,
                claimed_at: row.get(10)?,
            })
        })?;
        let mut rows = Vec::new();
        for row in mapped {
            rows.push(row?);
        }
        rows
    };

    for row in legacy_rows {
        let LegacySkillJobRow {
            id,
            workspace_scope,
            session_id,
            turn_index,
            source_json,
            status,
            attempts,
            last_error,
            created_at,
            updated_at,
            claimed_at,
        } = row;
        let workspace = WorkspaceScope::new(workspace_scope.clone())
            .map_err(|_| rusqlite::Error::InvalidQuery)?;
        let turn = u64::try_from(turn_index).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let job_key = skill_job_key(&workspace, &SessionId::new(session_id.clone()), turn);
        let source_digest = sha256_hex(source_json.as_bytes());
        connection.execute(
            "INSERT OR IGNORE INTO skill_job_sources (digest, source_json, created_at) \
             VALUES (?1, ?2, ?3)",
            params![source_digest, source_json, created_at],
        )?;
        connection.execute(
            "UPDATE skill_jobs SET job_key = ?2, source_digest = ?3 WHERE id = ?1",
            params![id, job_key, source_digest],
        )?;

        let existing_events: i64 = connection.query_row(
            "SELECT COUNT(*) FROM skill_job_events WHERE job_key = ?1",
            [&job_key],
            |row| row.get(0),
        )?;
        if existing_events == 0 {
            let enqueued = serde_json::json!({
                "job_key": job_key,
                "source_digest": source_digest,
                "workspace_scope": workspace_scope,
                "session_id": session_id,
                "turn_index": turn,
                "created_at": created_at,
                "trigger": "legacy_migration",
            });
            connection.execute(
                "INSERT INTO skill_job_events \
                 (job_key, kind, version, payload_json, occurred_at) \
                 VALUES (?1, ?2, 1, ?3, ?4)",
                params![
                    job_key,
                    SKILL_JOB_EVENT_ENQUEUED,
                    enqueued.to_string(),
                    created_at,
                ],
            )?;
            if attempts > 0 {
                let attempt = u32::try_from(attempts).map_err(|_| rusqlite::Error::InvalidQuery)?;
                let claimed = serde_json::json!({
                    "job_key": job_key,
                    "attempt": attempt,
                    "worker_id": "legacy_migration",
                    "claimed_at": claimed_at.unwrap_or(created_at),
                });
                connection.execute(
                    "INSERT INTO skill_job_events \
                     (job_key, kind, version, payload_json, occurred_at) \
                     VALUES (?1, ?2, 1, ?3, ?4)",
                    params![
                        job_key,
                        SKILL_JOB_EVENT_CLAIMED,
                        claimed.to_string(),
                        claimed_at.unwrap_or(created_at),
                    ],
                )?;
            }
            match status.as_str() {
                "done" => {
                    let completed = serde_json::json!({
                        "job_key": job_key,
                        "attempt": attempts,
                        "skill_digest": source_digest,
                        "completed_at": updated_at,
                    });
                    connection.execute(
                        "INSERT INTO skill_job_events \
                         (job_key, kind, version, payload_json, occurred_at) \
                         VALUES (?1, ?2, 1, ?3, ?4)",
                        params![
                            job_key,
                            SKILL_JOB_EVENT_COMPLETED,
                            completed.to_string(),
                            updated_at,
                        ],
                    )?;
                }
                "failed" => {
                    let failed = serde_json::json!({
                        "job_key": job_key,
                        "attempt": attempts,
                        "redacted_error": last_error.unwrap_or_default(),
                        "failed_at": updated_at,
                    });
                    connection.execute(
                        "INSERT INTO skill_job_events \
                         (job_key, kind, version, payload_json, occurred_at) \
                         VALUES (?1, ?2, 1, ?3, ?4)",
                        params![
                            job_key,
                            SKILL_JOB_EVENT_FAILED,
                            failed.to_string(),
                            updated_at,
                        ],
                    )?;
                }
                _ => {}
            }
        }
    }

    connection.execute_batch(
        r#"
CREATE UNIQUE INDEX IF NOT EXISTS skill_jobs_job_key
ON skill_jobs (job_key);

CREATE TRIGGER IF NOT EXISTS skill_job_events_append_only_update
BEFORE UPDATE ON skill_job_events
BEGIN
    SELECT RAISE(ABORT, 'skill job events are append-only');
END;

CREATE TRIGGER IF NOT EXISTS skill_job_events_delete_only_orphans
BEFORE DELETE ON skill_job_events
WHEN EXISTS (SELECT 1 FROM skill_jobs WHERE job_key = OLD.job_key)
BEGIN
    SELECT RAISE(ABORT, 'skill job events are append-only while their job exists');
END;
"#,
    )?;
    Ok(())
}

/// Computes the inclusive stale-claim boundary.
fn stale_before(now: Timestamp, stale_after: Duration) -> i64 {
    let millis = i64::try_from(stale_after.as_millis()).unwrap_or(i64::MAX);
    now.as_millis().saturating_sub(millis)
}

/// Removes common credential forms and truncates to the storage bound.
fn redact_and_truncate_error(message: &str) -> String {
    let redacted = redact_sensitive_values(message);
    truncate_on_char_boundary(&redacted, MAX_LAST_ERROR_BYTES).to_owned()
}

/// Replaces recognizable credential values with `[REDACTED]`.
fn redact_sensitive_values(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let mut spans = Vec::new();

    collect_token_prefix_spans(input, &lower, "sk-", &mut spans);
    collect_bearer_spans(input, &lower, &mut spans);
    for marker in [
        "authorization",
        "api_key",
        "api-key",
        "apikey",
        "access_token",
        "refresh_token",
        "secret",
        "password",
        "token",
    ] {
        collect_key_value_spans(input, &lower, marker, &mut spans);
    }

    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::new();
    for (start, end) in spans {
        if let Some((_, last_end)) = merged.last_mut()
            && start <= *last_end
        {
            *last_end = (*last_end).max(end);
            continue;
        }
        merged.push((start, end));
    }

    if merged.is_empty() {
        return input.to_owned();
    }

    let mut redacted = String::with_capacity(input.len());
    let mut cursor = 0;
    for (start, end) in merged {
        redacted.push_str(&input[cursor..start]);
        redacted.push_str("[REDACTED]");
        cursor = end;
    }
    redacted.push_str(&input[cursor..]);
    redacted
}

/// Collects spans for a bare token prefix such as `sk-`.
fn collect_token_prefix_spans(
    input: &str,
    lower: &str,
    marker: &str,
    spans: &mut Vec<(usize, usize)>,
) {
    let mut search_from = 0;
    while let Some(relative) = lower[search_from..].find(marker) {
        let start = search_from + relative;
        let end = scan_secret_value(input, start);
        if end > start {
            spans.push((start, end));
            search_from = end;
        } else {
            search_from = start + marker.len();
        }
    }
}

/// Collects spans for `Bearer <token>`.
fn collect_bearer_spans(input: &str, lower: &str, spans: &mut Vec<(usize, usize)>) {
    let marker = "bearer";
    let mut search_from = 0;
    while let Some(relative) = lower[search_from..].find(marker) {
        let start = search_from + relative;
        let after = start + marker.len();
        let Some(next) = input[after..].chars().next() else {
            break;
        };
        if next.is_whitespace() {
            let value_start = skip_whitespace(input, after);
            let end = scan_secret_value(input, value_start);
            if end > value_start {
                spans.push((start, end));
                search_from = end;
                continue;
            }
        }
        search_from = after;
    }
}

/// Collects spans for `key: value` and `key=value` credential forms.
fn collect_key_value_spans(
    input: &str,
    lower: &str,
    marker: &str,
    spans: &mut Vec<(usize, usize)>,
) {
    let mut search_from = 0;
    while let Some(relative) = lower[search_from..].find(marker) {
        let start = search_from + relative;
        let after = start + marker.len();
        let mut cursor = skip_whitespace(input, after);
        let Some(separator) = input[cursor..].chars().next() else {
            break;
        };
        if separator != ':' && separator != '=' {
            search_from = after;
            continue;
        }
        cursor += separator.len_utf8();
        cursor = skip_whitespace(input, cursor);
        cursor = skip_quote(input, cursor);
        let end = scan_secret_value(input, cursor);
        if end > cursor {
            spans.push((start, end));
            search_from = end;
        } else {
            search_from = after;
        }
    }
}

/// Skips Unicode whitespace from a character boundary.
fn skip_whitespace(input: &str, mut index: usize) -> usize {
    while let Some(character) = input[index..].chars().next() {
        if !character.is_whitespace() {
            break;
        }
        index += character.len_utf8();
    }
    index
}

/// Skips one optional opening quote.
fn skip_quote(input: &str, index: usize) -> usize {
    match input[index..].chars().next() {
        Some(character @ ('"' | '\'')) => index + character.len_utf8(),
        _ => index,
    }
}

/// Returns the end of a credential-like token starting at `start`.
fn scan_secret_value(input: &str, start: usize) -> usize {
    let mut end = start;
    for (offset, character) in input[start..].char_indices() {
        if character.is_whitespace()
            || matches!(
                character,
                ',' | ';' | '"' | '\'' | ')' | ']' | '}' | '<' | '>' | '&'
            )
        {
            break;
        }
        end = start + offset + character.len_utf8();
    }
    end
}

/// Returns the longest prefix of `text` of at most `max_bytes` bytes that ends
/// on a UTF-8 character boundary.
fn truncate_on_char_boundary(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
