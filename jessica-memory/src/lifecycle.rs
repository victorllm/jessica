//! Trace lifecycle metadata, pruning, and privacy deletion.
//!
//! Live trace and legacy rows remain append-only: the schema's delete triggers
//! only allow a row to disappear when the same transaction has already written
//! a matching receipt. A [`TraceTombstone`] records the deleted turn's original
//! digest and bounded metadata; a `forgotten_sessions` row records that a
//! session's legacy rows were released. Both receipts are immutable.
//!
//! [`EventStore::prune_turns`] implements retention: it deletes only closed,
//! structurally valid turns whose digest still matches the caller's snapshot,
//! skips turns whose sessions are still referenced by a surviving turn, and
//! never deletes an open or corrupt turn. [`EventStore::forget_turns`] is the
//! privacy path: it refuses the whole request on any conflict instead of
//! partially deleting.
//!
//! These operations are offline and single-writer. They validate structure,
//! closed state, the hash chain, and the expected digest at the storage layer;
//! the caller is responsible for running the full semantic and legacy-mirror
//! verification before requesting deletion.

use std::collections::{BTreeMap, BTreeSet};

use jessica_core::trace::TurnId;
use jessica_core::types::SessionId;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::{EventStore, EventStoreError, StoredTraceTurn, Timestamp};

/// Domain tag for the full-state lifecycle digest.
const LIFECYCLE_DIGEST_DOMAIN: &[u8] = b"jessica.trace.lifecycle.v1";

/// Maximum byte length of a lifecycle reason.
const MAX_REASON_BYTES: usize = 512;

/// Lifecycle tables and their immutable receipts.
pub(crate) const LIFECYCLE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS trace_tombstones (
    turn_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('pruned', 'forgotten')),
    original_digest TEXT NOT NULL CHECK (length(original_digest) = 64),
    original_last_seq INTEGER NOT NULL CHECK (original_last_seq >= 1),
    original_created_at INTEGER NOT NULL,
    removed_at INTEGER NOT NULL,
    reason TEXT NOT NULL,
    released_bytes INTEGER NOT NULL CHECK (released_bytes >= 0)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS trace_tombstones_append_only_update
BEFORE UPDATE ON trace_tombstones
BEGIN
    SELECT RAISE(ABORT, 'trace tombstones are immutable: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS trace_tombstones_append_only_delete
BEFORE DELETE ON trace_tombstones
BEGIN
    SELECT RAISE(ABORT, 'trace tombstones are immutable: DELETE is not allowed');
END;

CREATE TABLE IF NOT EXISTS forgotten_sessions (
    session_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('pruned', 'forgotten')),
    removed_at INTEGER NOT NULL,
    reason TEXT NOT NULL
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS forgotten_sessions_append_only_update
BEFORE UPDATE ON forgotten_sessions
BEGIN
    SELECT RAISE(ABORT, 'forgotten sessions are immutable: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS forgotten_sessions_append_only_delete
BEFORE DELETE ON forgotten_sessions
BEGIN
    SELECT RAISE(ABORT, 'forgotten sessions are immutable: DELETE is not allowed');
END;
"#;

/// Installs the lifecycle tables and their immutable receipts.
pub(crate) fn install(connection: &Connection) -> Result<(), EventStoreError> {
    connection
        .execute_batch(LIFECYCLE_SCHEMA)
        .map_err(EventStoreError::Schema)
}

/// Why a turn was removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TombstoneKind {
    /// Removed by a retention/capacity policy.
    Pruned,
    /// Removed by an explicit privacy request.
    Forgotten,
}

impl TombstoneKind {
    /// Returns the stable database label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pruned => "pruned",
            Self::Forgotten => "forgotten",
        }
    }

    /// Parses a stored label.
    pub fn from_db_label(value: &str) -> Option<Self> {
        match value {
            "pruned" => Some(Self::Pruned),
            "forgotten" => Some(Self::Forgotten),
            _ => None,
        }
    }
}

/// Immutable receipt for one deleted turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceTombstone {
    /// Turn that was removed.
    pub turn_id: TurnId,
    /// Whether the turn was pruned or forgotten.
    pub kind: TombstoneKind,
    /// Digest of the complete turn chain before deletion.
    pub original_digest: String,
    /// Number of trace entries before deletion.
    pub original_last_seq: u64,
    /// Creation timestamp stored in the turn head.
    pub original_created_at: Timestamp,
    /// Caller-supplied removal timestamp.
    pub removed_at: Timestamp,
    /// Caller-supplied reason.
    pub reason: String,
    /// Payload JSON bytes released from trace and legacy rows.
    pub released_bytes: u64,
}

/// Size and time metrics for one live turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceTurnMetrics {
    /// Turn head identifier.
    pub turn_id: TurnId,
    /// Whether the trace ends with `turn_ended`.
    pub closed: bool,
    /// Creation timestamp stored in the turn head.
    pub created_at: Timestamp,
    /// Last trace-entry timestamp, or `created_at` for an empty trace.
    pub ended_at: Timestamp,
    /// Total trace payload JSON bytes.
    pub payload_bytes: u64,
}

/// One turn deleted by a lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleTurn {
    /// Deleted turn.
    pub turn_id: TurnId,
    /// Digest recorded in the tombstone.
    pub digest: String,
    /// Payload JSON bytes released.
    pub released_bytes: u64,
    /// Sessions whose legacy rows were released with the turn.
    pub sessions: Vec<SessionId>,
}

/// One turn skipped by retention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedTurn {
    /// Turn that was not deleted.
    pub turn_id: TurnId,
    /// Stable explanation.
    pub reason: String,
}

/// Result of one prune pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PruneReport {
    /// Turns deleted by this pass.
    pub pruned: Vec<LifecycleTurn>,
    /// Turns that were not eligible.
    pub skipped: Vec<SkippedTurn>,
    /// Turns that already had a tombstone and no rows.
    pub already: Vec<TurnId>,
}

/// Result of one forget request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForgetReport {
    /// Turns deleted by this request.
    pub forgotten: Vec<LifecycleTurn>,
    /// Turns that were already deleted.
    pub already: Vec<TurnId>,
}

/// One turn selected for deletion, with the digest observed by the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleTurnRequest {
    /// Turn to delete.
    pub turn_id: TurnId,
    /// Digest observed before the deletion transaction.
    pub expected_digest: String,
}

/// Request one retention pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneRequest {
    /// Candidate turns. Duplicate identifiers are processed once.
    pub turns: Vec<LifecycleTurnRequest>,
    /// Caller-supplied removal timestamp.
    pub removed_at: Timestamp,
    /// Caller-supplied reason.
    pub reason: String,
}

/// Request one privacy deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetRequest {
    /// Turns to delete. Duplicate identifiers are processed once.
    pub turns: Vec<LifecycleTurnRequest>,
    /// Caller-supplied removal timestamp.
    pub removed_at: Timestamp,
    /// Caller-supplied reason.
    pub reason: String,
}

/// One validated turn ready for deletion.
struct DeletePlan {
    turn_id: TurnId,
    digest: String,
    last_seq: u64,
    created_at: Timestamp,
    released_bytes: u64,
    sessions: Vec<SessionId>,
}

/// Computes a canonical full-state digest over live turn digests and tombstones.
///
/// This is the `jessica.trace.lifecycle.v1` domain: records are sorted by turn
/// id, fields are length-prefixed, and a turn must not appear both live and as
/// a tombstone. Live per-turn digests must be canonical lowercase SHA-256 hex.
pub fn lifecycle_digest(
    turns: &[(TurnId, String)],
    tombstones: &[TraceTombstone],
) -> Result<String, EventStoreError> {
    let mut records: BTreeMap<String, DigestRecord> = BTreeMap::new();
    for (turn_id, digest) in turns {
        if !is_canonical_digest(digest) {
            return Err(EventStoreError::TraceTombstoneValue {
                turn_id: turn_id.to_string(),
                field: "live digest",
            });
        }
        records.insert(
            turn_id.to_string(),
            DigestRecord::Live {
                turn_id: turn_id.to_string(),
                digest: digest.clone(),
            },
        );
    }
    for tombstone in tombstones {
        if !is_canonical_digest(&tombstone.original_digest) {
            return Err(EventStoreError::TraceTombstoneValue {
                turn_id: tombstone.turn_id.to_string(),
                field: "original_digest",
            });
        }
        if records
            .insert(
                tombstone.turn_id.to_string(),
                DigestRecord::Tombstone(tombstone.clone()),
            )
            .is_some()
        {
            return Err(EventStoreError::LifecycleRefused {
                reason: format!(
                    "turn `{}` appears both live and as a tombstone",
                    tombstone.turn_id
                ),
            });
        }
    }

    let mut hasher = Sha256::new();
    put_digest_bytes(&mut hasher, LIFECYCLE_DIGEST_DOMAIN);
    put_digest_u64(
        &mut hasher,
        u64::try_from(records.len()).unwrap_or(u64::MAX),
    );
    for record in records.values() {
        match record {
            DigestRecord::Live { turn_id, digest } => {
                hasher.update(b"L");
                put_digest_bytes(&mut hasher, turn_id.as_bytes());
                put_digest_bytes(&mut hasher, digest.as_bytes());
            }
            DigestRecord::Tombstone(tombstone) => {
                hasher.update(b"P");
                put_digest_bytes(&mut hasher, tombstone.turn_id.as_str().as_bytes());
                put_digest_bytes(&mut hasher, tombstone.kind.as_str().as_bytes());
                put_digest_bytes(&mut hasher, tombstone.original_digest.as_bytes());
                put_digest_u64(&mut hasher, tombstone.original_last_seq);
                put_digest_i64(&mut hasher, tombstone.original_created_at.as_millis());
                put_digest_i64(&mut hasher, tombstone.removed_at.as_millis());
                put_digest_bytes(&mut hasher, tombstone.reason.as_bytes());
                put_digest_u64(&mut hasher, tombstone.released_bytes);
            }
        }
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

enum DigestRecord {
    Live { turn_id: String, digest: String },
    Tombstone(TraceTombstone),
}

fn put_digest_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    put_digest_u64(hasher, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    hasher.update(bytes);
}

fn put_digest_u64(hasher: &mut Sha256, value: u64) {
    hasher.update(value.to_le_bytes());
}

fn put_digest_i64(hasher: &mut Sha256, value: i64) {
    hasher.update(value.to_le_bytes());
}

fn is_canonical_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

impl EventStore {
    /// Computes the full-state lifecycle digest for this store.
    pub fn trace_lifecycle_digest(&self) -> Result<String, EventStoreError> {
        let summaries = self.trace_turns(usize::MAX)?;
        let mut turns = Vec::with_capacity(summaries.len());
        for summary in summaries {
            let trace = self.trace_turn(summary.turn_id())?.ok_or_else(|| {
                EventStoreError::LifecycleRefused {
                    reason: format!(
                        "live turn `{}` disappeared while computing the lifecycle digest",
                        summary.turn_id()
                    ),
                }
            })?;
            turns.push((summary.turn_id().clone(), trace.digest().to_owned()));
        }
        let tombstones = self.trace_tombstones()?;
        lifecycle_digest(&turns, &tombstones)
    }

    /// Reads every immutable tombstone, sorted by turn id.
    pub fn trace_tombstones(&self) -> Result<Vec<TraceTombstone>, EventStoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT turn_id, kind, original_digest, original_last_seq, \
                        original_created_at, removed_at, reason, released_bytes \
                 FROM trace_tombstones ORDER BY turn_id ASC",
            )
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut rows = statement
            .query([])
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut tombstones = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| EventStoreError::TraceDatabase { source })?
        {
            tombstones.push(
                row_to_tombstone(row)
                    .map_err(|source| EventStoreError::TraceDatabase { source })?,
            );
        }
        Ok(tombstones)
    }

    /// Reads one tombstone, if the turn has been removed.
    pub fn trace_tombstone(
        &self,
        turn_id: &TurnId,
    ) -> Result<Option<TraceTombstone>, EventStoreError> {
        read_tombstone(&self.connection, turn_id.as_str())
    }

    /// Returns the receipt kind for a session whose legacy rows were deleted.
    pub fn forgotten_session(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<TombstoneKind>, EventStoreError> {
        let kind: Option<String> = self
            .connection
            .query_row(
                "SELECT kind FROM forgotten_sessions WHERE session_id = ?1",
                [session_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        match kind {
            None => Ok(None),
            Some(value) => TombstoneKind::from_db_label(&value)
                .map(Some)
                .ok_or_else(|| EventStoreError::LifecycleRefused {
                    reason: format!(
                        "session `{session_id}` has an invalid forgotten-session kind `{value}`"
                    ),
                }),
        }
    }

    /// Returns size and time metrics for every live turn head.
    ///
    /// Results are ordered by end time and then turn id, which is the
    /// deterministic order used by retention selection.
    pub fn trace_turn_metrics(&self) -> Result<Vec<TraceTurnMetrics>, EventStoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT h.turn_id, h.closed, h.created_at, \
                        COALESCE(MAX(e.timestamp), h.created_at) AS ended_at, \
                        COALESCE(SUM(LENGTH(CAST(e.payload_json AS BLOB))), 0) AS bytes \
                 FROM trace_heads h LEFT JOIN trace_events e ON e.turn_id = h.turn_id \
                 GROUP BY h.turn_id ORDER BY ended_at ASC, h.turn_id ASC",
            )
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut rows = statement
            .query([])
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut metrics = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| EventStoreError::TraceDatabase { source })?
        {
            let turn_id: String = row
                .get(0)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            let closed_value: i64 = row
                .get(1)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            let closed = match closed_value {
                0 => false,
                1 => true,
                _ => {
                    return Err(EventStoreError::TraceHeadClosed {
                        turn_id: turn_id.clone(),
                    });
                }
            };
            let created_at: i64 = row
                .get(2)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            let ended_at: i64 = row
                .get(3)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            let payload_bytes: i64 = row
                .get(4)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            metrics.push(TraceTurnMetrics {
                turn_id: TurnId::new(turn_id),
                closed,
                created_at: Timestamp::from_millis(created_at),
                ended_at: Timestamp::from_millis(ended_at),
                payload_bytes: u64::try_from(payload_bytes).unwrap_or(0),
            });
        }
        Ok(metrics)
    }

    /// Returns turn ids whose trace tables disagree with each other.
    ///
    /// A non-empty result means retention cannot safely enumerate the store;
    /// callers must refuse to delete until the orphan is repaired.
    pub fn trace_orphans(&self) -> Result<Vec<TurnId>, EventStoreError> {
        read_orphans(&self.connection)
    }

    /// Returns every live turn that references `session_id` in a trace row.
    pub fn turns_for_session(
        &self,
        session_id: &SessionId,
    ) -> Result<Vec<TurnId>, EventStoreError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT turn_id FROM trace_events WHERE session_id = ?1 \
                 ORDER BY turn_id ASC",
            )
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut rows = statement
            .query([session_id.as_str()])
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut turns = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| EventStoreError::TraceDatabase { source })?
        {
            let turn_id: String = row
                .get(0)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            turns.push(TurnId::new(turn_id));
        }
        Ok(turns)
    }

    /// Deletes eligible turns and releases their session legacy rows.
    ///
    /// Every candidate must be closed, structurally valid, and still match its
    /// expected digest. Eligible turns whose sessions are still referenced by a
    /// surviving turn are skipped and reported. The whole pass is one
    /// `BEGIN IMMEDIATE` transaction; tombstones and session receipts commit
    /// together with the deletions.
    pub fn prune_turns(&mut self, request: &PruneRequest) -> Result<PruneReport, EventStoreError> {
        validate_reason(&request.reason)?;
        if request.turns.is_empty() {
            return Err(EventStoreError::LifecycleRefused {
                reason: "no turns were selected for pruning".to_owned(),
            });
        }

        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        refuse_orphans(&transaction)?;

        let mut skipped = Vec::new();
        let mut already = Vec::new();
        let mut eligible: BTreeMap<String, StoredTraceTurn> = BTreeMap::new();
        let mut seen = BTreeSet::new();

        for candidate in &request.turns {
            let turn = candidate.turn_id.as_str().to_owned();
            if !seen.insert(turn.clone()) {
                continue;
            }
            if let Some(_tombstone) = read_tombstone(&transaction, &turn)? {
                if turn_has_rows(&transaction, &turn)? {
                    return Err(EventStoreError::LifecycleRefused {
                        reason: format!(
                            "turn `{turn}` already has a tombstone but still has trace rows"
                        ),
                    });
                }
                already.push(candidate.turn_id.clone());
                continue;
            }
            let Some(trace) =
                crate::trace_store::load_trace_turn(&transaction, &candidate.turn_id)?
            else {
                skipped.push(SkippedTurn {
                    turn_id: candidate.turn_id.clone(),
                    reason: "the turn is not present in the trace heads".to_owned(),
                });
                continue;
            };
            if !trace.closed() {
                skipped.push(SkippedTurn {
                    turn_id: candidate.turn_id.clone(),
                    reason: "the trace is not closed".to_owned(),
                });
                continue;
            }
            if trace.digest() != candidate.expected_digest {
                skipped.push(SkippedTurn {
                    turn_id: candidate.turn_id.clone(),
                    reason: "the trace digest changed since selection".to_owned(),
                });
                continue;
            }
            eligible.insert(turn, trace);
        }

        remove_shared_turns(&transaction, &mut eligible, &mut skipped)?;

        let mut plans = Vec::with_capacity(eligible.len());
        for (turn, trace) in &eligible {
            let turn_id = TurnId::new(turn.clone());
            let sessions = turn_sessions(&transaction, turn)?;
            let last_seq = u64::try_from(trace.events().len()).map_err(|_| {
                EventStoreError::LifecycleRefused {
                    reason: format!("turn `{turn}` has too many entries to count"),
                }
            })?;
            let created_at = head_created_at(&transaction, turn)?;
            let released_bytes = released_bytes(&transaction, turn, &sessions)?;
            plans.push(DeletePlan {
                turn_id,
                digest: trace.digest().to_owned(),
                last_seq,
                created_at,
                released_bytes,
                sessions,
            });
        }

        for plan in &plans {
            insert_tombstone(
                &transaction,
                plan,
                TombstoneKind::Pruned,
                request.removed_at,
                &request.reason,
            )?;
        }
        for plan in &plans {
            for session in &plan.sessions {
                insert_forgotten_session(
                    &transaction,
                    session,
                    TombstoneKind::Pruned,
                    request.removed_at,
                    &request.reason,
                )?;
            }
        }
        for plan in &plans {
            delete_trace_turn(&transaction, plan.turn_id.as_str())?;
            for session in &plan.sessions {
                delete_legacy_session(&transaction, session)?;
            }
        }

        transaction
            .commit()
            .map_err(|source| EventStoreError::TraceDatabase { source })?;

        Ok(PruneReport {
            pruned: plans.into_iter().map(plan_report).collect(),
            skipped,
            already,
        })
    }

    /// Deletes the requested turns and releases their session legacy rows.
    ///
    /// Unlike [`EventStore::prune_turns`], any missing, open, invalid, or shared
    /// turn refuses the whole request. Already-deleted turns are reported as
    /// idempotent successes.
    pub fn forget_turns(
        &mut self,
        request: &ForgetRequest,
    ) -> Result<ForgetReport, EventStoreError> {
        validate_reason(&request.reason)?;
        if request.turns.is_empty() {
            return Err(EventStoreError::LifecycleRefused {
                reason: "no turns were selected for forgetting".to_owned(),
            });
        }

        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        refuse_orphans(&transaction)?;

        let mut already = Vec::new();
        let mut eligible: BTreeMap<String, StoredTraceTurn> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for candidate in &request.turns {
            let turn = candidate.turn_id.as_str().to_owned();
            if !seen.insert(turn.clone()) {
                continue;
            }
            if let Some(_tombstone) = read_tombstone(&transaction, &turn)? {
                if turn_has_rows(&transaction, &turn)? {
                    return Err(EventStoreError::LifecycleRefused {
                        reason: format!(
                            "turn `{turn}` already has a tombstone but still has trace rows"
                        ),
                    });
                }
                already.push(candidate.turn_id.clone());
                continue;
            }
            let Some(trace) =
                crate::trace_store::load_trace_turn(&transaction, &candidate.turn_id)?
            else {
                return Err(EventStoreError::LifecycleRefused {
                    reason: format!("turn `{turn}` is not present in the trace heads"),
                });
            };
            if !trace.closed() {
                return Err(EventStoreError::LifecycleRefused {
                    reason: format!("turn `{turn}` is not closed"),
                });
            }
            if trace.digest() != candidate.expected_digest {
                return Err(EventStoreError::LifecycleRefused {
                    reason: format!("turn `{turn}` changed since selection"),
                });
            }
            eligible.insert(turn, trace);
        }

        let deletion_set: BTreeSet<String> = eligible.keys().cloned().collect();
        for turn in &deletion_set {
            for session in turn_sessions(&transaction, turn)? {
                for other in session_turns(&transaction, session.as_str())? {
                    if !deletion_set.contains(&other) {
                        return Err(EventStoreError::LifecycleRefused {
                            reason: format!(
                                "session `{session}` is still referenced by live turn `{other}`"
                            ),
                        });
                    }
                }
            }
        }

        let mut plans = Vec::with_capacity(eligible.len());
        for (turn, trace) in &eligible {
            let turn_id = TurnId::new(turn.clone());
            let sessions = turn_sessions(&transaction, turn)?;
            let last_seq = u64::try_from(trace.events().len()).map_err(|_| {
                EventStoreError::LifecycleRefused {
                    reason: format!("turn `{turn}` has too many entries to count"),
                }
            })?;
            let created_at = head_created_at(&transaction, turn)?;
            let released_bytes = released_bytes(&transaction, turn, &sessions)?;
            plans.push(DeletePlan {
                turn_id,
                digest: trace.digest().to_owned(),
                last_seq,
                created_at,
                released_bytes,
                sessions,
            });
        }

        for plan in &plans {
            insert_tombstone(
                &transaction,
                plan,
                TombstoneKind::Forgotten,
                request.removed_at,
                &request.reason,
            )?;
        }
        for plan in &plans {
            for session in &plan.sessions {
                insert_forgotten_session(
                    &transaction,
                    session,
                    TombstoneKind::Forgotten,
                    request.removed_at,
                    &request.reason,
                )?;
            }
        }
        for plan in &plans {
            delete_trace_turn(&transaction, plan.turn_id.as_str())?;
            for session in &plan.sessions {
                delete_legacy_session(&transaction, session)?;
            }
        }

        transaction
            .commit()
            .map_err(|source| EventStoreError::TraceDatabase { source })?;

        Ok(ForgetReport {
            forgotten: plans.into_iter().map(plan_report).collect(),
            already,
        })
    }
}

fn plan_report(plan: DeletePlan) -> LifecycleTurn {
    LifecycleTurn {
        turn_id: plan.turn_id,
        digest: plan.digest,
        released_bytes: plan.released_bytes,
        sessions: plan.sessions,
    }
}

fn validate_reason(reason: &str) -> Result<(), EventStoreError> {
    if reason.trim().is_empty() {
        return Err(EventStoreError::LifecycleRefused {
            reason: "a non-empty lifecycle reason is required".to_owned(),
        });
    }
    if reason.len() > MAX_REASON_BYTES {
        return Err(EventStoreError::LifecycleRefused {
            reason: format!("the lifecycle reason must not exceed {MAX_REASON_BYTES} bytes"),
        });
    }
    Ok(())
}

fn refuse_orphans(connection: &Connection) -> Result<(), EventStoreError> {
    let orphans = read_orphans(connection)?;
    if orphans.is_empty() {
        return Ok(());
    }
    let turns = orphans
        .iter()
        .map(|turn| turn.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    Err(EventStoreError::TraceOrphans { turns })
}

fn read_orphans(connection: &Connection) -> Result<Vec<TurnId>, EventStoreError> {
    let mut statement = connection
        .prepare(
            "SELECT turn_id FROM trace_events \
             WHERE turn_id NOT IN (SELECT turn_id FROM trace_heads) \
             UNION \
             SELECT turn_id FROM trace_heads \
             WHERE turn_id NOT IN (SELECT turn_id FROM trace_events) \
             UNION \
             SELECT turn_id FROM trace_chain \
             WHERE turn_id NOT IN (SELECT turn_id FROM trace_events) \
             UNION \
             SELECT turn_id FROM trace_events \
             WHERE turn_id NOT IN (SELECT turn_id FROM trace_chain) \
             ORDER BY turn_id ASC",
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut turns = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn_id: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        turns.push(TurnId::new(turn_id));
    }
    Ok(turns)
}

/// Removes turns whose sessions are still referenced by a surviving turn.
fn remove_shared_turns(
    connection: &Connection,
    eligible: &mut BTreeMap<String, StoredTraceTurn>,
    skipped: &mut Vec<SkippedTurn>,
) -> Result<(), EventStoreError> {
    loop {
        let deletion_set: BTreeSet<String> = eligible.keys().cloned().collect();
        let mut conflicts = Vec::new();
        for turn in &deletion_set {
            let sessions = turn_sessions(connection, turn)?;
            let mut conflict = None;
            for session in &sessions {
                for other in session_turns(connection, session.as_str())? {
                    if !deletion_set.contains(&other) {
                        conflict = Some(format!(
                            "session `{session}` is still referenced by live turn `{other}`"
                        ));
                        break;
                    }
                }
                if conflict.is_some() {
                    break;
                }
            }
            if let Some(reason) = conflict {
                conflicts.push((turn.clone(), reason));
            }
        }
        if conflicts.is_empty() {
            return Ok(());
        }
        for (turn, reason) in conflicts {
            eligible.remove(&turn);
            skipped.push(SkippedTurn {
                turn_id: TurnId::new(turn),
                reason,
            });
        }
    }
}

fn turn_sessions(connection: &Connection, turn: &str) -> Result<Vec<SessionId>, EventStoreError> {
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT session_id FROM trace_events \
             WHERE turn_id = ?1 AND session_id IS NOT NULL ORDER BY session_id ASC",
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([turn])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut sessions = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let session: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        sessions.push(SessionId::new(session));
    }
    Ok(sessions)
}

fn session_turns(connection: &Connection, session: &str) -> Result<Vec<String>, EventStoreError> {
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT turn_id FROM trace_events WHERE session_id = ?1 \
             ORDER BY turn_id ASC",
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([session])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut turns = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        turns.push(turn);
    }
    Ok(turns)
}

fn turn_has_rows(connection: &Connection, turn: &str) -> Result<bool, EventStoreError> {
    let exists: i64 = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM trace_events WHERE turn_id = ?1)",
            [turn],
            |row| row.get(0),
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    Ok(exists != 0)
}

fn head_created_at(connection: &Connection, turn: &str) -> Result<Timestamp, EventStoreError> {
    let created_at: Option<i64> = connection
        .query_row(
            "SELECT created_at FROM trace_heads WHERE turn_id = ?1",
            [turn],
            |row| row.get(0),
        )
        .optional()
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    created_at
        .map(Timestamp::from_millis)
        .ok_or_else(|| EventStoreError::LifecycleRefused {
            reason: format!("turn `{turn}` disappeared from the trace heads"),
        })
}

fn released_bytes(
    connection: &Connection,
    turn: &str,
    sessions: &[SessionId],
) -> Result<u64, EventStoreError> {
    let trace_bytes: i64 = connection
        .query_row(
            "SELECT COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))), 0) \
             FROM trace_events WHERE turn_id = ?1",
            [turn],
            |row| row.get(0),
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut total = u64::try_from(trace_bytes).unwrap_or(0);
    for session in sessions {
        let legacy_bytes: i64 = connection
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(CAST(payload_json AS BLOB))), 0) \
                 FROM events WHERE session_id = ?1",
                [session.as_str()],
                |row| row.get(0),
            )
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        total = total.saturating_add(u64::try_from(legacy_bytes).unwrap_or(0));
    }
    Ok(total)
}

fn insert_tombstone(
    connection: &Connection,
    plan: &DeletePlan,
    kind: TombstoneKind,
    removed_at: Timestamp,
    reason: &str,
) -> Result<(), EventStoreError> {
    let last_seq = i64::try_from(plan.last_seq).unwrap_or(i64::MAX);
    let released_bytes = i64::try_from(plan.released_bytes).unwrap_or(i64::MAX);
    connection
        .execute(
            "INSERT INTO trace_tombstones (\
                 turn_id, kind, original_digest, original_last_seq, \
                 original_created_at, removed_at, reason, released_bytes\
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                plan.turn_id.as_str(),
                kind.as_str(),
                plan.digest,
                last_seq,
                plan.created_at.as_millis(),
                removed_at.as_millis(),
                reason,
                released_bytes,
            ],
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    Ok(())
}

fn insert_forgotten_session(
    connection: &Connection,
    session: &SessionId,
    kind: TombstoneKind,
    removed_at: Timestamp,
    reason: &str,
) -> Result<(), EventStoreError> {
    connection
        .execute(
            "INSERT OR IGNORE INTO forgotten_sessions \
                 (session_id, kind, removed_at, reason) VALUES (?1, ?2, ?3, ?4)",
            params![
                session.as_str(),
                kind.as_str(),
                removed_at.as_millis(),
                reason
            ],
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    Ok(())
}

fn delete_trace_turn(connection: &Connection, turn: &str) -> Result<(), EventStoreError> {
    connection
        .execute("DELETE FROM trace_chain WHERE turn_id = ?1", [turn])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    connection
        .execute("DELETE FROM trace_events WHERE turn_id = ?1", [turn])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    connection
        .execute("DELETE FROM trace_heads WHERE turn_id = ?1", [turn])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    Ok(())
}

fn delete_legacy_session(
    connection: &Connection,
    session: &SessionId,
) -> Result<(), EventStoreError> {
    connection
        .execute(
            "DELETE FROM events WHERE session_id = ?1",
            [session.as_str()],
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    connection
        .execute(
            "DELETE FROM sessions WHERE session_id = ?1",
            [session.as_str()],
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    Ok(())
}

fn read_tombstone(
    connection: &Connection,
    turn: &str,
) -> Result<Option<TraceTombstone>, EventStoreError> {
    connection
        .query_row(
            "SELECT turn_id, kind, original_digest, original_last_seq, \
                    original_created_at, removed_at, reason, released_bytes \
             FROM trace_tombstones WHERE turn_id = ?1",
            [turn],
            row_to_tombstone,
        )
        .optional()
        .map_err(|source| EventStoreError::TraceDatabase { source })
}

fn row_to_tombstone(row: &rusqlite::Row<'_>) -> rusqlite::Result<TraceTombstone> {
    let turn_id: String = row.get(0)?;
    let kind_value: String = row.get(1)?;
    let kind = TombstoneKind::from_db_label(&kind_value).ok_or_else(|| {
        rusqlite::Error::InvalidColumnType(1, "kind".to_owned(), rusqlite::types::Type::Text)
    })?;
    let original_digest: String = row.get(2)?;
    let original_last_seq: i64 = row.get(3)?;
    let original_created_at: i64 = row.get(4)?;
    let removed_at: i64 = row.get(5)?;
    let reason: String = row.get(6)?;
    let released_bytes: i64 = row.get(7)?;
    Ok(TraceTombstone {
        turn_id: TurnId::new(turn_id),
        kind,
        original_digest,
        original_last_seq: u64::try_from(original_last_seq)
            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(3, original_last_seq))?,
        original_created_at: Timestamp::from_millis(original_created_at),
        removed_at: Timestamp::from_millis(removed_at),
        reason,
        released_bytes: u64::try_from(released_bytes)
            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(7, released_bytes))?,
    })
}
