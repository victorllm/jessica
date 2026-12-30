//! Versioned trace storage layered beside the legacy event log.
//!
//! A turn trace is identified by a [`TurnId`] and consists of one-based,
//! contiguous entries. [`EventStore::append_traced`] writes one entry and
//! [`EventStore::append_traced_batch`] writes a batch in one SQLite
//! transaction, together with optional legacy [`AgentEvent`] mirrors, so a
//! trace can never claim an event that the legacy log rejected, or vice versa.
//! Batch writes cache per-turn heads, chain hashes, and per-session legacy
//! sequence numbers and roll back as a whole on any failure.
//!
//! Reads validate the stored rows rather than trusting them: sequence numbers
//! must be contiguous, the envelope must agree with every mirrored column, the
//! first entry must be `turn_started`, and `closed` must be true exactly when
//! the last entry is `turn_ended`. A trace with no `turn_ended` remains
//! readable and reports `closed = false`; it is never silently upgraded to a
//! complete trace.

#![allow(deprecated)]
use std::collections::BTreeMap;

use jessica_core::event::LegacyMirrorPolicy;
use jessica_core::trace::{
    MIN_SUPPORTED_TRACE_SCHEMA_VERSION, TRACE_SCHEMA_VERSION, TraceEvent, TracePayload, TurnId,
    is_supported_trace_schema_version,
};
use jessica_core::types::{AgentEvent, SessionId};
use rusqlite::{Connection, OptionalExtension, params};

use crate::trace_chain::{
    ChainEntry, GENESIS_HASH, decode_hex_32, encode_hex, entry_hash, turn_digest,
};
use crate::{
    EventStore, EventStoreError, Timestamp, append_in_transaction_with_sequence, event_type_tag,
    next_legacy_sequence,
};

/// Trace tables and their append-only guards.
///
/// `trace_heads` is mutable only to advance `last_seq` and to flip `closed`
/// from zero to one; triggers reject deletes, rewinds, and reopening.
pub(crate) const TRACE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS trace_events (
    turn_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq >= 1),
    schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
    payload_kind TEXT NOT NULL,
    event_type TEXT,
    attempt INTEGER,
    session_id TEXT,
    payload_json TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    PRIMARY KEY (turn_id, seq)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS trace_events_append_only_update
BEFORE UPDATE ON trace_events
BEGIN
    SELECT RAISE(ABORT, 'trace events are append-only: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS trace_events_append_only_delete
BEFORE DELETE ON trace_events
WHEN NOT EXISTS (
    SELECT 1 FROM trace_tombstones WHERE turn_id = OLD.turn_id
)
BEGIN
    SELECT RAISE(ABORT, 'trace events require a tombstone to delete');
END;

CREATE TABLE IF NOT EXISTS trace_heads (
    turn_id TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL CHECK (last_seq >= 1),
    closed INTEGER NOT NULL CHECK (closed IN (0, 1)),
    created_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS trace_heads_advance_only
BEFORE UPDATE ON trace_heads
WHEN NEW.turn_id <> OLD.turn_id
    OR NEW.last_seq <= OLD.last_seq
    OR NEW.closed < OLD.closed
    OR NEW.created_at <> OLD.created_at
BEGIN
    SELECT RAISE(ABORT, 'trace heads only advance');
END;

CREATE TRIGGER IF NOT EXISTS trace_heads_append_only_delete
BEFORE DELETE ON trace_heads
WHEN NOT EXISTS (
    SELECT 1 FROM trace_tombstones WHERE turn_id = OLD.turn_id
)
BEGIN
    SELECT RAISE(ABORT, 'trace heads require a tombstone to delete');
END;
"#;

/// Installs the trace tables on `connection`.
pub(crate) fn install(connection: &Connection) -> Result<(), EventStoreError> {
    connection
        .execute_batch(TRACE_SCHEMA)
        .map_err(EventStoreError::Schema)
}

/// One trace entry and optional legacy mirror in a batch write.
#[derive(Debug, Clone, Copy)]
pub struct TracedWrite<'a> {
    /// Trace envelope to append.
    pub trace: &'a TraceEvent,
    /// Optional legacy event mirror committed in the same transaction.
    pub legacy: Option<(&'a SessionId, &'a AgentEvent)>,
    /// Caller-supplied timestamp for both trace and legacy rows.
    pub timestamp: Timestamp,
}

/// Prevalidated, serialized batch entry ready for one transaction.
struct PreparedTracedWrite<'a> {
    /// Original trace envelope.
    trace: &'a TraceEvent,
    /// Turn identifier as a string.
    turn_id: String,
    /// Exact JSON text persisted in `trace_events.payload_json`.
    payload_json: String,
    /// Stable payload kind.
    payload_kind: &'static str,
    /// Agent event kind, when the payload carries an event.
    event_type: Option<&'static str>,
    /// Optional legacy mirror.
    legacy: Option<(&'a SessionId, &'a AgentEvent)>,
    /// Caller-supplied timestamp.
    timestamp: Timestamp,
}

/// Mutable per-turn state cached for the duration of one batch transaction.
struct TurnCursor {
    /// Next one-based trace sequence number.
    next_seq: u64,
    /// Previous chain hash, or genesis for a new turn.
    previous_hash: [u8; 32],
    /// Whether the turn has already been closed by `turn_ended`.
    closed: bool,
    /// Schema version already used by the stored trace, when known.
    schema_version: Option<i64>,
    /// Timestamp of the first row, used only when inserting a new head.
    created_at: i64,
    /// Whether this cursor already describes at least one stored/queued entry.
    has_entries: bool,
}

/// One trace entry recovered from the store.
///
/// The exact JSON text is retained so audit and replay paths can reproduce the
/// persisted bytes without re-serializing.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredTraceEvent {
    /// Turn this entry belongs to.
    turn_id: TurnId,
    /// One-based position within the turn.
    seq: u64,
    /// Exact JSON text persisted in the store.
    payload_json: String,
    /// Caller-supplied entry timestamp.
    timestamp: Timestamp,
    /// Decoded envelope.
    event: TraceEvent,
}

impl StoredTraceEvent {
    /// Returns the turn this entry belongs to.
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Returns the one-based position within the turn's trace.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Returns the exact JSON text persisted in the store.
    pub fn payload_json(&self) -> &str {
        &self.payload_json
    }

    /// Returns the caller-supplied entry timestamp.
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Returns the decoded trace envelope.
    pub fn event(&self) -> &TraceEvent {
        &self.event
    }
}

/// One trace entry supplied by a portable evidence bundle.
///
/// The bundle carries only the sequence number, timestamp, and exact JSON text.
/// Mirrored storage columns are derived from the decoded envelope during
/// [`verify_exported_trace`], so an offline reader cannot claim a column value
/// that disagrees with the payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceEvidenceEntry {
    /// One-based position within the turn.
    seq: u64,
    /// Caller-supplied entry timestamp.
    timestamp: Timestamp,
    /// Exact JSON text carried by the bundle.
    payload_json: String,
}

impl TraceEvidenceEntry {
    /// Creates one entry from a decoded bundle row.
    pub fn new(seq: u64, timestamp: Timestamp, payload_json: String) -> Self {
        Self {
            seq,
            timestamp,
            payload_json,
        }
    }

    /// Returns the one-based position within the turn.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Returns the caller-supplied entry timestamp.
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Returns the exact JSON text carried by the bundle.
    pub fn payload_json(&self) -> &str {
        &self.payload_json
    }
}

/// A complete, validated read of one turn trace.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredTraceTurn {
    /// Turn that was read.
    turn_id: TurnId,
    /// Whether the trace ended with `turn_ended` at the time of the read.
    closed: bool,
    /// Lowercase hex digest of the validated hash chain.
    digest: String,
    /// Entries in ascending sequence order.
    events: Vec<StoredTraceEvent>,
}

impl StoredTraceTurn {
    /// Returns the turn that was read.
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Returns whether the trace ends with `turn_ended`.
    ///
    /// `false` means the trace is incomplete, for example because the process
    /// stopped or a persistence failure prevented the closing marker.
    pub fn closed(&self) -> bool {
        self.closed
    }

    /// Returns the lowercase hex SHA-256 digest of the validated entry chain.
    ///
    /// The digest covers the exact stored trace-entry columns and changes if an
    /// entry is modified, inserted, or removed. It does not cover `trace_heads`
    /// metadata or the legacy event log, and it is not a signature: a writer
    /// able to rewrite the whole database can recompute it. Compare it with an
    /// externally recorded value, for example through
    /// `jessica trace verify --expect`, to detect that case.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Returns the entries in ascending sequence order.
    pub fn events(&self) -> &[StoredTraceEvent] {
        &self.events
    }
}

/// Head metadata for one stored turn, without decoding its entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceTurnSummary {
    /// Turn this summary describes.
    turn_id: TurnId,
    /// Highest stored sequence number.
    last_seq: u64,
    /// Whether the trace ends with `turn_ended`.
    closed: bool,
    /// Timestamp of the turn's first entry.
    created_at: Timestamp,
}

impl TraceTurnSummary {
    /// Returns the turn this summary describes.
    pub fn turn_id(&self) -> &TurnId {
        &self.turn_id
    }

    /// Returns the highest stored sequence number.
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    /// Returns whether the trace ends with `turn_ended`.
    pub fn closed(&self) -> bool {
        self.closed
    }

    /// Returns the timestamp of the turn's first entry.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

impl EventStore {
    /// Appends one trace entry, optionally mirroring it into the legacy log.
    ///
    /// The first entry for a turn must be [`TracePayload::TurnStarted`], the
    /// last may be [`TracePayload::TurnEnded`], and no entry may follow the
    /// terminal marker. `legacy` is required for agent payloads that belong to
    /// a session, except audit-only facts that replay cannot reconstruct:
    /// [`AgentEvent::AcceptanceFailed`] is trace-only because writing it would
    /// place an event after that attempt's `session_ended` and break recovery;
    /// [`AgentEvent::PermissionDecided`], [`AgentEvent::ChildSessionStarted`],
    /// and [`AgentEvent::ChildSessionEnded`] are trace-only because replay does
    /// not re-run permission gates or child sessions.
    /// [`AgentEvent::ContextCompressed`] is trace-only because it describes a
    /// provider-call view that never rewrites the runtime transcript; writing it
    /// to the legacy log would make recovery load an event replay cannot
    /// reproduce.
    /// [`TracePayload::ChildAgent`] entries are always trace-only. When a
    /// legacy event is supplied, both writes commit in one transaction or
    /// neither does.
    ///
    /// The returned entry carries the allocated sequence number and the exact
    /// JSON text persisted.
    pub fn append_traced(
        &mut self,
        trace: &TraceEvent,
        legacy: Option<(&SessionId, &AgentEvent)>,
        timestamp: Timestamp,
    ) -> Result<StoredTraceEvent, EventStoreError> {
        let mut stored = self.append_traced_batch(&[TracedWrite {
            trace,
            legacy,
            timestamp,
        }])?;
        stored.pop().ok_or_else(|| {
            lifecycle_error(
                &trace.turn_id.to_string(),
                "the trace batch returned no stored entry",
            )
        })
    }

    /// Appends a batch of trace entries in one SQLite transaction.
    ///
    /// All entries are prevalidated and serialized before the transaction
    /// starts. Within the transaction, per-turn heads, chain hashes, and
    /// per-session legacy sequences are cached in memory and advanced in input
    /// order. Any failure rolls back the whole batch, leaving previously
    /// committed batches untouched.
    ///
    /// The returned entries carry the allocated sequence number and exact JSON
    /// text persisted for each input, in the same order.
    pub fn append_traced_batch(
        &mut self,
        writes: &[TracedWrite<'_>],
    ) -> Result<Vec<StoredTraceEvent>, EventStoreError> {
        if writes.is_empty() {
            return Ok(Vec::new());
        }

        let prepared: Vec<PreparedTracedWrite<'_>> = writes
            .iter()
            .map(|write| prepare_traced_write(write))
            .collect::<Result<_, _>>()?;

        let transaction = self
            .connection
            .transaction()
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut turns: BTreeMap<String, TurnCursor> = BTreeMap::new();
        let mut legacy_next: BTreeMap<SessionId, i64> = BTreeMap::new();
        let mut stored = Vec::with_capacity(prepared.len());

        for entry in prepared {
            let turn_id = entry.turn_id.clone();
            let cursor = match turns.get_mut(&turn_id) {
                Some(cursor) => cursor,
                None => {
                    let cursor =
                        match load_turn_cursor(&transaction, &turn_id, entry.trace.schema_version)?
                        {
                            Some(cursor) => cursor,
                            None => {
                                if !matches!(&entry.trace.payload, TracePayload::TurnStarted { .. })
                                {
                                    return Err(lifecycle_error(
                                        &turn_id,
                                        "the first trace entry must be `turn_started`",
                                    ));
                                }
                                TurnCursor {
                                    next_seq: 1,
                                    previous_hash: GENESIS_HASH,
                                    closed: false,
                                    schema_version: Some(i64::from(entry.trace.schema_version)),
                                    created_at: entry.timestamp.as_millis(),
                                    has_entries: false,
                                }
                            }
                        };
                    turns.insert(turn_id.clone(), cursor);
                    turns
                        .get_mut(&turn_id)
                        .ok_or_else(|| lifecycle_error(&turn_id, "turn cursor disappeared"))?
                }
            };

            let seq = if cursor.has_entries {
                if let Some(previous) = cursor.schema_version
                    && previous != i64::from(entry.trace.schema_version)
                {
                    return Err(lifecycle_error(
                        &turn_id,
                        "every entry in a turn trace must use the same schema version",
                    ));
                }
                if cursor.closed {
                    return Err(lifecycle_error(
                        &turn_id,
                        "the trace already ended and accepts no further entries",
                    ));
                }
                if matches!(&entry.trace.payload, TracePayload::TurnStarted { .. }) {
                    return Err(lifecycle_error(
                        &turn_id,
                        "the trace already has a `turn_started` entry",
                    ));
                }
                cursor.next_seq
            } else {
                1
            };

            let seq_value = i64::try_from(seq)
                .map_err(|_| lifecycle_error(&turn_id, "the trace sequence is out of range"))?;
            let attempt_value = entry.trace.attempt.map(i64::from);
            let session_value = entry.trace.session_id.as_ref().map(SessionId::as_str);
            let timestamp_value = entry.timestamp.as_millis();
            let previous_hash = cursor.previous_hash;
            let entry_hash_value = {
                let chain_entry = ChainEntry {
                    turn_id: &turn_id,
                    seq: seq_value,
                    schema_version: i64::from(entry.trace.schema_version),
                    payload_kind: entry.payload_kind,
                    event_type: entry.event_type,
                    attempt: attempt_value,
                    session_id: session_value,
                    payload_json: &entry.payload_json,
                    timestamp: timestamp_value,
                };
                entry_hash(&previous_hash, &chain_entry)
            };

            if let Some((session_id, event)) = entry.legacy {
                let next_seq = if let Some(next) = legacy_next.get_mut(session_id) {
                    let value = *next;
                    *next = value
                        .checked_add(1)
                        .ok_or_else(|| EventStoreError::Sequence {
                            session_id: session_id.to_string(),
                            value,
                        })?;
                    value
                } else {
                    let value = next_legacy_sequence(&transaction, session_id)?;
                    legacy_next.insert(
                        session_id.clone(),
                        value
                            .checked_add(1)
                            .ok_or_else(|| EventStoreError::Sequence {
                                session_id: session_id.to_string(),
                                value,
                            })?,
                    );
                    value
                };
                append_in_transaction_with_sequence(
                    &transaction,
                    session_id,
                    event,
                    entry.timestamp,
                    next_seq,
                )?;
            }

            transaction
                .execute(
                    "INSERT INTO trace_events (\
                         turn_id, seq, schema_version, payload_kind, event_type, attempt, session_id, \
                         payload_json, timestamp\
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        turn_id.as_str(),
                        seq_value,
                        i64::from(entry.trace.schema_version),
                        entry.payload_kind,
                        entry.event_type,
                        attempt_value,
                        session_value,
                        entry.payload_json,
                        timestamp_value,
                    ],
                )
                .map_err(|source| store_error(&turn_id, source))?;
            transaction
                .execute(
                    "INSERT INTO trace_chain (turn_id, seq, prev_hash, entry_hash) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![
                        turn_id.as_str(),
                        seq_value,
                        encode_hex(&previous_hash),
                        encode_hex(&entry_hash_value)
                    ],
                )
                .map_err(|source| store_error(&turn_id, source))?;

            cursor.has_entries = true;
            cursor.next_seq = seq
                .checked_add(1)
                .ok_or_else(|| lifecycle_error(&turn_id, "the trace sequence would overflow"))?;
            cursor.previous_hash = entry_hash_value;
            cursor.schema_version = Some(i64::from(entry.trace.schema_version));
            cursor.closed = matches!(&entry.trace.payload, TracePayload::TurnEnded { .. });

            stored.push(StoredTraceEvent {
                turn_id: entry.trace.turn_id.clone(),
                seq,
                payload_json: entry.payload_json,
                timestamp: entry.timestamp,
                event: entry.trace.clone(),
            });
        }

        for (turn_id, cursor) in turns {
            if !cursor.has_entries {
                continue;
            }
            let last_seq = cursor.next_seq.saturating_sub(1);
            let last_seq_value = i64::try_from(last_seq)
                .map_err(|_| lifecycle_error(&turn_id, "the trace sequence is out of range"))?;
            transaction
                .execute(
                    "INSERT INTO trace_heads (turn_id, last_seq, closed, created_at) \
                     VALUES (?1, ?2, ?3, ?4) \
                     ON CONFLICT(turn_id) DO UPDATE SET \
                         last_seq = excluded.last_seq, closed = excluded.closed",
                    params![
                        turn_id.as_str(),
                        last_seq_value,
                        i64::from(cursor.closed),
                        cursor.created_at
                    ],
                )
                .map_err(|source| store_error(&turn_id, source))?;
        }

        transaction
            .commit()
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        Ok(stored)
    }

    /// Reads and validates a turn trace.
    ///
    /// Returns `None` when the turn has never been recorded. An incomplete
    /// trace is returned with [`StoredTraceTurn::closed`] set to `false`; a
    /// structurally corrupt trace returns an error instead of partial data.
    pub fn trace_turn(&self, turn_id: &TurnId) -> Result<Option<StoredTraceTurn>, EventStoreError> {
        load_trace_turn(&self.connection, turn_id)
    }

    /// Lists stored turn heads in descending creation order.
    ///
    /// At most `limit` summaries are returned; `limit == 0` returns an empty
    /// vector. Incomplete traces are included and report `closed = false`.
    pub fn trace_turns(&self, limit: usize) -> Result<Vec<TraceTurnSummary>, EventStoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut statement = self
            .connection
            .prepare(
                "SELECT turn_id, last_seq, closed, created_at FROM trace_heads \
                 ORDER BY created_at DESC, turn_id DESC LIMIT ?1",
            )
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut rows = statement
            .query([limit])
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let mut turns = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|source| EventStoreError::TraceDatabase { source })?
        {
            let turn_id: String = row
                .get(0)
                .map_err(|source| EventStoreError::TraceDatabase { source })?;
            let last_seq_value: i64 = row.get(1).map_err(|source| store_error(&turn_id, source))?;
            let closed_value: i64 = row.get(2).map_err(|source| store_error(&turn_id, source))?;
            let created_at: i64 = row.get(3).map_err(|source| store_error(&turn_id, source))?;
            let last_seq = u64::try_from(last_seq_value).map_err(|_| {
                lifecycle_error(&turn_id, "the stored trace head has a negative sequence")
            })?;
            let closed = match closed_value {
                0 => false,
                1 => true,
                _ => {
                    return Err(lifecycle_error(
                        &turn_id,
                        "the stored trace head has an invalid `closed` flag",
                    ));
                }
            };
            turns.push(TraceTurnSummary {
                turn_id: TurnId::new(turn_id),
                last_seq,
                closed,
                created_at: Timestamp::from_millis(created_at),
            });
        }
        Ok(turns)
    }
}

/// Reads and validates a turn trace from an existing connection or transaction.
pub(crate) fn load_trace_turn(
    connection: &Connection,
    turn_id: &TurnId,
) -> Result<Option<StoredTraceTurn>, EventStoreError> {
    {
        let turn = turn_id.as_str();
        let head: Option<(i64, i64)> = connection
            .query_row(
                "SELECT last_seq, closed FROM trace_heads WHERE turn_id = ?1",
                [turn],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|source| store_error(turn, source))?;
        let Some((last_seq_value, closed_value)) = head else {
            return Ok(None);
        };
        let last_seq = u64::try_from(last_seq_value)
            .map_err(|_| lifecycle_error(turn, "the stored trace head has a negative sequence"))?;
        let closed = match closed_value {
            0 => false,
            1 => true,
            _ => {
                return Err(lifecycle_error(
                    turn,
                    "the stored trace head has an invalid `closed` flag",
                ));
            }
        };

        let mut statement = connection
            .prepare(
                "SELECT seq, schema_version, payload_kind, event_type, attempt, session_id, \
                        payload_json, timestamp \
                 FROM trace_events WHERE turn_id = ?1 ORDER BY seq ASC",
            )
            .map_err(|source| store_error(turn, source))?;
        let mut rows = statement
            .query([turn])
            .map_err(|source| store_error(turn, source))?;

        let mut events = Vec::new();
        let mut expected = 1_u64;
        let mut ended_at: Option<u64> = None;
        let mut turn_version: Option<u16> = None;
        while let Some(row) = rows.next().map_err(|source| store_error(turn, source))? {
            let seq_value: i64 = row.get(0).map_err(|source| store_error(turn, source))?;
            let seq = u64::try_from(seq_value)
                .map_err(|_| invalid_error(turn, 0, "a stored sequence is negative"))?;
            if seq != expected {
                return Err(EventStoreError::TraceSequence {
                    turn_id: turn.to_owned(),
                    expected,
                    found: seq,
                });
            }
            if ended_at.is_some() {
                return Err(lifecycle_error(turn, "an entry follows `turn_ended`"));
            }

            let schema_version_value: i64 =
                row.get(1).map_err(|source| store_error(turn, source))?;
            let schema_version = u16::try_from(schema_version_value).map_err(|_| {
                invalid_error(turn, seq, "the stored schema version is out of range")
            })?;
            let payload_kind: String = row.get(2).map_err(|source| store_error(turn, source))?;
            let event_type: Option<String> =
                row.get(3).map_err(|source| store_error(turn, source))?;
            let attempt_value: Option<i64> =
                row.get(4).map_err(|source| store_error(turn, source))?;
            let session_value: Option<String> =
                row.get(5).map_err(|source| store_error(turn, source))?;
            let payload_json: String = row.get(6).map_err(|source| store_error(turn, source))?;
            let timestamp_millis: i64 = row.get(7).map_err(|source| store_error(turn, source))?;

            let event: TraceEvent = serde_json::from_str(&payload_json).map_err(|source| {
                EventStoreError::TraceDecode {
                    turn_id: turn.to_owned(),
                    seq,
                    source,
                }
            })?;
            validate_envelope(&event)?;
            if schema_version != event.schema_version {
                return Err(invalid_error(
                    turn,
                    seq,
                    "the stored schema version disagrees with the payload",
                ));
            }
            match turn_version {
                None => turn_version = Some(event.schema_version),
                Some(version) if version != event.schema_version => {
                    return Err(invalid_error(turn, seq, "the trace mixes schema versions"));
                }
                Some(_) => {}
            }
            if event.turn_id.as_str() != turn {
                return Err(invalid_error(
                    turn,
                    seq,
                    "the stored turn id disagrees with the payload",
                ));
            }
            if event.payload.kind() != payload_kind {
                return Err(invalid_error(
                    turn,
                    seq,
                    "the stored payload kind disagrees with the payload",
                ));
            }
            let attempt =
                match attempt_value {
                    None => None,
                    Some(value) => Some(u32::try_from(value).map_err(|_| {
                        invalid_error(turn, seq, "the stored attempt is out of range")
                    })?),
                };
            if attempt != event.attempt {
                return Err(invalid_error(
                    turn,
                    seq,
                    "the stored attempt disagrees with the payload",
                ));
            }
            let session_matches = match (&session_value, &event.session_id) {
                (None, None) => true,
                (Some(stored), Some(decoded)) => stored == decoded.as_str(),
                _ => false,
            };
            if !session_matches {
                return Err(invalid_error(
                    turn,
                    seq,
                    "the stored session id disagrees with the payload",
                ));
            }
            match (&event.payload, &event_type) {
                (
                    TracePayload::Agent { event: agent }
                    | TracePayload::ChildAgent { event: agent, .. },
                    Some(stored),
                ) => {
                    if event_type_tag(agent) != stored.as_str() {
                        return Err(invalid_error(
                            turn,
                            seq,
                            "the stored event type disagrees with the payload",
                        ));
                    }
                }
                (TracePayload::Agent { .. } | TracePayload::ChildAgent { .. }, None) => {
                    return Err(invalid_error(
                        turn,
                        seq,
                        "an agent payload has no stored event type",
                    ));
                }
                (_, None) => {}
                (_, Some(_)) => {
                    return Err(invalid_error(
                        turn,
                        seq,
                        "a non-agent payload has a stored event type",
                    ));
                }
            }

            match &event.payload {
                TracePayload::TurnStarted { .. } => {
                    if seq != 1 {
                        return Err(lifecycle_error(
                            turn,
                            "`turn_started` must be the first entry",
                        ));
                    }
                }
                TracePayload::TurnEnded { .. } => {
                    ended_at = Some(seq);
                }
                TracePayload::Agent { .. }
                | TracePayload::ChildAgent { .. }
                | TracePayload::Event { .. }
                | TracePayload::Gap { .. } => {}
            }

            events.push(StoredTraceEvent {
                turn_id: event.turn_id.clone(),
                seq,
                payload_json,
                timestamp: Timestamp::from_millis(timestamp_millis),
                event,
            });
            expected += 1;
        }

        let count = u64::try_from(events.len())
            .map_err(|_| lifecycle_error(turn, "the trace has too many entries to count"))?;
        if count != last_seq {
            return Err(lifecycle_error(
                turn,
                "the stored trace head disagrees with the number of entries",
            ));
        }
        if events.is_empty()
            || !events.first().is_some_and(|entry| {
                matches!(&entry.event.payload, TracePayload::TurnStarted { .. })
            })
        {
            return Err(lifecycle_error(
                turn,
                "the trace does not begin with `turn_started`",
            ));
        }
        if ended_at.is_some() != closed {
            return Err(lifecycle_error(
                turn,
                "the stored `closed` flag disagrees with the terminal entry",
            ));
        }

        let digest = verify_chain(connection, turn, &events)?;
        Ok(Some(StoredTraceTurn {
            turn_id: turn_id.clone(),
            closed,
            digest,
            events,
        }))
    }
}

/// Computes the aggregate digest of a portable trace evidence bundle.
///
/// Turns are sorted by turn id before hashing, so caller order does not affect
/// the result. Every turn must be unique and its digest must be the canonical
/// lowercase hexadecimal form produced by [`StoredTraceTurn::digest`].
///
/// The digest covers the validated trace chains only. Legacy mirror evidence is
/// not hashed directly; offline verification binds those rows to the trace
/// payloads through the mirror check, and the payload bytes are covered by the
/// per-turn chains.
pub fn trace_bundle_digest(turns: &[&StoredTraceTurn]) -> Result<String, EventStoreError> {
    let mut sorted = turns.to_vec();
    sorted.sort_by(|left, right| left.turn_id().as_str().cmp(right.turn_id().as_str()));
    for pair in sorted.windows(2) {
        if pair[0].turn_id() == pair[1].turn_id() {
            return Err(invalid_error(
                pair[0].turn_id().as_str(),
                0,
                "a bundle must not contain the same turn twice",
            ));
        }
    }

    let mut decoded = Vec::with_capacity(sorted.len());
    for turn in sorted {
        let digest = decode_hex_32(turn.digest()).ok_or_else(|| {
            invalid_error(
                turn.turn_id().as_str(),
                0,
                "the turn digest is not canonical lowercase hexadecimal",
            )
        })?;
        decoded.push((turn.turn_id().as_str(), digest));
    }
    Ok(crate::trace_chain::bundle_digest(&decoded))
}

/// Validates a turn trace reconstructed from portable bundle entries.
///
/// The entries are inserted into a private in-memory event store and validated
/// by the same [`EventStore::trace_turn`] path used for stored traces. This
/// reuses the structural, lifecycle, mirrored-column, and hash-chain checks
/// instead of duplicating them offline.
///
/// The returned trace carries the recomputed digest. The caller is responsible
/// for comparing it with the digest declared by the bundle. No legacy mirror is
/// available here; the caller must run the semantic and mirror checks against
/// the bundle's exported legacy rows.
pub fn verify_exported_trace(
    turn_id: &TurnId,
    closed: bool,
    entries: &[TraceEvidenceEntry],
) -> Result<StoredTraceTurn, EventStoreError> {
    let turn = turn_id.as_str();
    if turn.is_empty() {
        return Err(invalid_error(turn, 0, "the turn id must not be empty"));
    }
    if entries.is_empty() {
        return Err(lifecycle_error(
            turn,
            "the trace does not begin with `turn_started`",
        ));
    }

    let mut store = EventStore::open_in_memory()?;
    let transaction = store
        .connection
        .transaction()
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut previous_hash = GENESIS_HASH;
    for (index, entry) in entries.iter().enumerate() {
        let expected = u64::try_from(index)
            .ok()
            .and_then(|index| index.checked_add(1))
            .ok_or_else(|| lifecycle_error(turn, "the trace has too many entries to count"))?;
        if entry.seq != expected {
            return Err(EventStoreError::TraceSequence {
                turn_id: turn.to_owned(),
                expected,
                found: entry.seq,
            });
        }
        let seq_value = i64::try_from(entry.seq)
            .map_err(|_| lifecycle_error(turn, "the trace sequence is out of range"))?;
        let event: TraceEvent = serde_json::from_str(&entry.payload_json).map_err(|source| {
            EventStoreError::TraceDecode {
                turn_id: turn.to_owned(),
                seq: entry.seq,
                source,
            }
        })?;
        validate_envelope(&event)?;
        if event.turn_id.as_str() != turn {
            return Err(invalid_error(
                turn,
                entry.seq,
                "the exported turn id disagrees with the payload",
            ));
        }
        let payload_kind = event.payload.kind();
        let event_type = match &event.payload {
            TracePayload::Agent { event } | TracePayload::ChildAgent { event, .. } => {
                Some(event_type_tag(event))
            }
            TracePayload::Event { .. }
            | TracePayload::Gap { .. }
            | TracePayload::TurnStarted { .. }
            | TracePayload::TurnEnded { .. } => None,
        };
        let attempt_value = event.attempt.map(i64::from);
        let session_value = event.session_id.as_ref().map(SessionId::as_str);
        let timestamp_value = entry.timestamp.as_millis();
        transaction
            .execute(
                "INSERT INTO trace_events (\
                     turn_id, seq, schema_version, payload_kind, event_type, attempt, session_id, \
                     payload_json, timestamp\
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    turn,
                    seq_value,
                    i64::from(event.schema_version),
                    payload_kind,
                    event_type,
                    attempt_value,
                    session_value,
                    entry.payload_json.as_str(),
                    timestamp_value,
                ],
            )
            .map_err(|source| store_error(turn, source))?;
        let hash = entry_hash(
            &previous_hash,
            &ChainEntry {
                turn_id: turn,
                seq: seq_value,
                schema_version: i64::from(event.schema_version),
                payload_kind,
                event_type,
                attempt: attempt_value,
                session_id: session_value,
                payload_json: &entry.payload_json,
                timestamp: timestamp_value,
            },
        );
        transaction
            .execute(
                "INSERT INTO trace_chain (turn_id, seq, prev_hash, entry_hash) \
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    turn,
                    seq_value,
                    encode_hex(&previous_hash),
                    encode_hex(&hash)
                ],
            )
            .map_err(|source| store_error(turn, source))?;
        previous_hash = hash;
    }

    let last_seq = i64::try_from(entries.len())
        .map_err(|_| lifecycle_error(turn, "the trace has too many entries to count"))?;
    transaction
        .execute(
            "INSERT INTO trace_heads (turn_id, last_seq, closed, created_at) \
             VALUES (?1, ?2, ?3, ?4)",
            params![
                turn,
                last_seq,
                i64::from(closed),
                entries[0].timestamp.as_millis()
            ],
        )
        .map_err(|source| store_error(turn, source))?;
    transaction
        .commit()
        .map_err(|source| EventStoreError::TraceDatabase { source })?;

    store
        .trace_turn(turn_id)?
        .ok_or_else(|| invalid_error(turn, 0, "the exported trace disappeared after validation"))
}

/// Recomputes and validates the hash chain for one structurally valid turn.
///
/// Every chain row must exist, align with an entry's sequence number, point at
/// the previous entry hash, and match the hash recomputed from the stored
/// columns. Anything else is evidence corruption, not a storage failure.
fn verify_chain(
    connection: &Connection,
    turn: &str,
    events: &[StoredTraceEvent],
) -> Result<String, EventStoreError> {
    let mut statement = connection
        .prepare(
            "SELECT seq, prev_hash, entry_hash FROM trace_chain \
             WHERE turn_id = ?1 ORDER BY seq ASC",
        )
        .map_err(|source| store_error(turn, source))?;
    let mut rows = statement
        .query([turn])
        .map_err(|source| store_error(turn, source))?;
    let mut chain = Vec::new();
    while let Some(row) = rows.next().map_err(|source| store_error(turn, source))? {
        let seq: i64 = row.get(0).map_err(|source| store_error(turn, source))?;
        let previous: String = row.get(1).map_err(|source| store_error(turn, source))?;
        let entry: String = row.get(2).map_err(|source| store_error(turn, source))?;
        chain.push((seq, previous, entry));
    }

    if chain.len() != events.len() {
        return Err(invalid_error(
            turn,
            0,
            "the trace hash chain does not match the stored entries",
        ));
    }

    let mut previous_hash = GENESIS_HASH;
    for (index, event) in events.iter().enumerate() {
        let (chain_seq, stored_previous, stored_entry) = &chain[index];
        let expected_seq = i64::try_from(event.seq()).map_err(|_| {
            invalid_error(
                turn,
                event.seq(),
                "the trace sequence is out of the hash chain range",
            )
        })?;
        if *chain_seq != expected_seq {
            return Err(invalid_error(
                turn,
                event.seq(),
                "the trace hash chain sequence disagrees with the stored entries",
            ));
        }
        let stored_previous = decode_hex_32(stored_previous).ok_or_else(|| {
            invalid_error(
                turn,
                event.seq(),
                "the stored previous chain hash is malformed",
            )
        })?;
        if stored_previous != previous_hash {
            return Err(invalid_error(
                turn,
                event.seq(),
                "the trace hash chain link is broken",
            ));
        }
        let entry = chain_entry(event)?;
        let computed = entry_hash(&previous_hash, &entry);
        let stored_entry = decode_hex_32(stored_entry).ok_or_else(|| {
            invalid_error(
                turn,
                event.seq(),
                "the stored entry chain hash is malformed",
            )
        })?;
        if stored_entry != computed {
            return Err(invalid_error(
                turn,
                event.seq(),
                "the stored entry chain hash does not match the trace entry",
            ));
        }
        previous_hash = computed;
    }

    Ok(turn_digest(turn, &previous_hash))
}

/// Builds the exact chain input for one already-validated stored entry.
///
/// The stored-row validation has already proved that every mirrored column
/// agrees with the decoded envelope, so rebuilding the input from the envelope
/// hashes the same bytes that were inserted or backfilled.
fn chain_entry(event: &StoredTraceEvent) -> Result<ChainEntry<'_>, EventStoreError> {
    let trace = event.event();
    let seq = i64::try_from(event.seq()).map_err(|_| {
        invalid_error(
            trace.turn_id.as_str(),
            event.seq(),
            "the trace sequence is out of the hash chain range",
        )
    })?;
    let event_type = match &trace.payload {
        TracePayload::Agent { event } | TracePayload::ChildAgent { event, .. } => {
            Some(event_type_tag(event))
        }
        TracePayload::Event { .. }
        | TracePayload::Gap { .. }
        | TracePayload::TurnStarted { .. }
        | TracePayload::TurnEnded { .. } => None,
    };
    Ok(ChainEntry {
        turn_id: trace.turn_id.as_str(),
        seq,
        schema_version: i64::from(trace.schema_version),
        payload_kind: trace.payload.kind(),
        event_type,
        attempt: trace.attempt.map(i64::from),
        session_id: trace.session_id.as_ref().map(SessionId::as_str),
        payload_json: event.payload_json(),
        timestamp: event.timestamp().as_millis(),
    })
}

/// Validates the context rules an envelope must satisfy before storage.
fn validate_envelope(trace: &TraceEvent) -> Result<(), EventStoreError> {
    let turn_id = trace.turn_id.to_string();
    if turn_id.is_empty() {
        return Err(invalid_error(&turn_id, 0, "the turn id must not be empty"));
    }
    if !is_supported_trace_schema_version(trace.schema_version) {
        return Err(invalid_error(
            &turn_id,
            0,
            &format!(
                "unsupported trace schema version {}; this build supports {}..={}",
                trace.schema_version, MIN_SUPPORTED_TRACE_SCHEMA_VERSION, TRACE_SCHEMA_VERSION
            ),
        ));
    }
    let required = trace.payload.required_trace_schema_version();
    if required > trace.schema_version {
        return Err(invalid_error(
            &turn_id,
            0,
            &format!(
                "payload requires trace schema version {required} but the envelope is version {}",
                trace.schema_version
            ),
        ));
    }
    match &trace.payload {
        TracePayload::TurnStarted { .. } => {
            if trace.attempt.is_some() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "`turn_started` must not be attributed to an attempt",
                ));
            }
            if trace.session_id.is_none() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "`turn_started` must name the first session",
                ));
            }
        }
        TracePayload::TurnEnded { .. } => {
            if trace.attempt.is_some() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "`turn_ended` must not be attributed to an attempt",
                ));
            }
            if trace.session_id.is_some() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "`turn_ended` must not be attributed to a session",
                ));
            }
        }
        TracePayload::Agent { event } => {
            if let AgentEvent::ContextCompressed {
                provider_call,
                strategy_version,
                range_start,
                range_end,
                replaced_digest,
                summary,
                summary_digest,
                view_digest,
                before_tokens,
                after_tokens,
                trigger,
                summary_provider,
                ..
            } = event
            {
                if trace.attempt.is_none() || trace.session_id.is_none() {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression evidence must be attributed to an attempt and session",
                    ));
                }
                if *provider_call == 0 {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression evidence must name a one-based provider call",
                    ));
                }
                if *strategy_version == 0 {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression strategy version must be non-zero",
                    ));
                }
                if range_start >= range_end {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression range must be non-empty",
                    ));
                }
                if summary.is_empty() {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression evidence must include the summary message",
                    ));
                }
                if !is_sha256_hex(replaced_digest)
                    || !is_sha256_hex(summary_digest)
                    || !is_sha256_hex(view_digest)
                {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression digests must be lowercase SHA-256 hex",
                    ));
                }
                if before_tokens <= after_tokens {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context compression must reduce the estimated token count",
                    ));
                }
                if trigger.is_empty() || summary_provider.is_empty() {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "context-compression evidence must name its trigger and summary provider",
                    ));
                }
            }
        }
        TracePayload::ChildAgent { call_id, event } => {
            if call_id.is_empty() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a child-agent payload must name the parent tool call",
                ));
            }
            if trace.attempt.is_none() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a child-agent payload must be attributed to its parent attempt",
                ));
            }
            if trace.session_id.is_none() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a child-agent payload must name the child session",
                ));
            }
            if matches!(
                event,
                AgentEvent::ChildSessionStarted { .. } | AgentEvent::ChildSessionEnded { .. }
            ) {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a child-agent payload must not nest another child lifecycle event",
                ));
            }
        }
        TracePayload::Event {
            event_kind,
            version,
            ..
        } => {
            if event_kind.as_str().is_empty() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a generic event payload must name its event kind",
                ));
            }
            if *version == 0 {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a generic event payload version must be non-zero",
                ));
            }
            if let Some(parent_call_id) = &trace.parent_call_id {
                if parent_call_id.is_empty() {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "a child event must name its parent tool call",
                    ));
                }
                if trace.attempt.is_none() || trace.session_id.is_none() {
                    return Err(invalid_error(
                        &turn_id,
                        0,
                        "a child event must be attributed to an attempt and session",
                    ));
                }
            }
        }
        TracePayload::Gap { skipped, .. } => {
            if *skipped == 0 {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a gap must report at least one skipped event",
                ));
            }
        }
    }
    if trace.parent_call_id.is_some()
        && !matches!(
            trace.payload,
            TracePayload::Event { .. } | TracePayload::ChildAgent { .. }
        )
    {
        return Err(invalid_error(
            &turn_id,
            0,
            "only child event payloads may name a parent tool call",
        ));
    }
    Ok(())
}

/// Returns whether `value` is a lowercase SHA-256 hex digest.
fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Enforces the relationship between a trace entry and its legacy mirror.
fn validate_legacy_mirror(
    trace: &TraceEvent,
    legacy: Option<(&SessionId, &AgentEvent)>,
) -> Result<(), EventStoreError> {
    let turn_id = trace.turn_id.to_string();
    match (&trace.payload, legacy) {
        (
            TracePayload::Agent {
                event: AgentEvent::AcceptanceFailed { .. } | AgentEvent::ContextCompressed { .. },
            },
            Some(_),
        ) => Err(invalid_error(
            &turn_id,
            0,
            "this agent event must be trace-only",
        )),
        (TracePayload::Agent { event }, Some((session_id, legacy_event))) => {
            if Some(session_id) != trace.session_id.as_ref() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "the legacy session does not match the trace envelope",
                ));
            }
            if event != legacy_event {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "the legacy event does not match the trace payload",
                ));
            }
            Ok(())
        }
        (TracePayload::Agent { event }, None) => {
            if matches!(
                event,
                AgentEvent::AcceptanceFailed { .. }
                    | AgentEvent::PermissionDecided { .. }
                    | AgentEvent::ChildSessionStarted { .. }
                    | AgentEvent::ChildSessionEnded { .. }
                    | AgentEvent::ContextCompressed { .. }
            ) {
                return Ok(());
            }
            if trace.session_id.is_some() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "an agent payload that names a session must be mirrored into the legacy log unless it is trace-only",
                ));
            }
            Ok(())
        }
        (TracePayload::ChildAgent { .. }, Some(_)) => Err(invalid_error(
            &turn_id,
            0,
            "a child-agent payload must be trace-only",
        )),
        (TracePayload::Event { .. }, Some((session_id, legacy_event))) => {
            if trace.parent_call_id.is_some() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a child event payload must be trace-only",
                ));
            }
            if Some(session_id) != trace.session_id.as_ref() {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "the legacy session does not match the trace envelope",
                ));
            }
            let Some(legacy_payload) = trace.payload.event_payload() else {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a generic event payload with no event body cannot mirror a legacy event",
                ));
            };
            if legacy_payload.legacy_mirror_policy() == LegacyMirrorPolicy::Forbidden {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "this domain event must be trace-only",
                ));
            }
            match legacy_payload.to_legacy_agent_event() {
                Some(event) if event == *legacy_event => Ok(()),
                Some(_) => Err(invalid_error(
                    &turn_id,
                    0,
                    "the legacy event does not match the generic event payload",
                )),
                None => Err(invalid_error(
                    &turn_id,
                    0,
                    "only a legacy-compatible event may mirror into the legacy log",
                )),
            }
        }
        (TracePayload::Event { .. }, None) => {
            if trace.parent_call_id.is_some() {
                return Ok(());
            }
            let Some(payload) = trace.payload.event_payload() else {
                return Ok(());
            };
            if payload.legacy_mirror_policy() == LegacyMirrorPolicy::Required
                && trace.session_id.is_some()
            {
                return Err(invalid_error(
                    &turn_id,
                    0,
                    "a session-scoped event with a required legacy mirror must be mirrored",
                ));
            }
            Ok(())
        }
        (_, Some(_)) => Err(invalid_error(
            &turn_id,
            0,
            "only agent or generic event payloads may mirror a legacy event",
        )),
        (_, None) => Ok(()),
    }
}

/// Builds a per-turn trace storage error.
/// Validates and serializes one batch entry before the transaction starts.
fn prepare_traced_write<'a>(
    write: &TracedWrite<'a>,
) -> Result<PreparedTracedWrite<'a>, EventStoreError> {
    validate_envelope(write.trace)?;
    let turn_id = write.trace.turn_id.to_string();
    let payload_json =
        serde_json::to_string(write.trace).map_err(|source| EventStoreError::TraceSerialize {
            turn_id: turn_id.clone(),
            source,
        })?;
    let payload_kind = write.trace.payload.kind();
    let event_type = match &write.trace.payload {
        TracePayload::Agent { event } | TracePayload::ChildAgent { event, .. } => {
            Some(event_type_tag(event))
        }
        TracePayload::Event { .. }
        | TracePayload::Gap { .. }
        | TracePayload::TurnStarted { .. }
        | TracePayload::TurnEnded { .. } => None,
    };
    validate_legacy_mirror(write.trace, write.legacy)?;
    Ok(PreparedTracedWrite {
        trace: write.trace,
        turn_id,
        payload_json,
        payload_kind,
        event_type,
        legacy: write.legacy,
        timestamp: write.timestamp,
    })
}

/// Loads the cached state for an existing turn, or `None` when it is new.
fn load_turn_cursor(
    transaction: &rusqlite::Transaction<'_>,
    turn_id: &str,
    current_schema_version: u16,
) -> Result<Option<TurnCursor>, EventStoreError> {
    let head = transaction
        .query_row(
            "SELECT last_seq, closed, created_at FROM trace_heads WHERE turn_id = ?1",
            [turn_id],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()
        .map_err(|source| store_error(turn_id, source))?;
    let Some((last_seq, closed_value, created_at)) = head else {
        return Ok(None);
    };

    let previous_version: Option<i64> = transaction
        .query_row(
            "SELECT schema_version FROM trace_events \
             WHERE turn_id = ?1 ORDER BY seq DESC LIMIT 1",
            [turn_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|source| store_error(turn_id, source))?;
    if let Some(previous_version) = previous_version
        && previous_version != i64::from(current_schema_version)
    {
        return Err(lifecycle_error(
            turn_id,
            "every entry in a turn trace must use the same schema version",
        ));
    }
    if closed_value != 0 && closed_value != 1 {
        return Err(lifecycle_error(
            turn_id,
            "the stored trace head has an invalid `closed` flag",
        ));
    }
    let last_seq = u64::try_from(last_seq)
        .map_err(|_| lifecycle_error(turn_id, "the stored trace head has a negative sequence"))?;
    if last_seq == 0 {
        return Err(lifecycle_error(
            turn_id,
            "the stored trace head has a zero sequence",
        ));
    }
    let next_seq = last_seq
        .checked_add(1)
        .ok_or_else(|| lifecycle_error(turn_id, "the trace sequence would overflow"))?;
    let chain: Option<(i64, String)> = transaction
        .query_row(
            "SELECT seq, entry_hash FROM trace_chain \
             WHERE turn_id = ?1 ORDER BY seq DESC LIMIT 1",
            [turn_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|source| store_error(turn_id, source))?;
    let previous_hash = match chain {
        Some((chain_seq, hash)) if chain_seq == i64::try_from(last_seq).unwrap_or(i64::MAX) => {
            decode_hex_32(&hash).ok_or_else(|| {
                invalid_error(
                    turn_id,
                    next_seq,
                    "the stored trace chain hash is malformed",
                )
            })?
        }
        Some(_) => {
            return Err(invalid_error(
                turn_id,
                next_seq,
                "the trace hash chain disagrees with the stored head",
            ));
        }
        None => {
            return Err(invalid_error(
                turn_id,
                next_seq,
                "the trace hash chain is missing for an existing turn",
            ));
        }
    };

    Ok(Some(TurnCursor {
        next_seq,
        previous_hash,
        closed: closed_value == 1,
        schema_version: previous_version,
        created_at,
        has_entries: true,
    }))
}

fn store_error(turn_id: &str, source: rusqlite::Error) -> EventStoreError {
    EventStoreError::TraceStore {
        turn_id: turn_id.to_owned(),
        source,
    }
}

/// Builds a trace-contract error.
fn invalid_error(turn_id: &str, seq: u64, message: &str) -> EventStoreError {
    EventStoreError::TraceInvalid {
        turn_id: turn_id.to_owned(),
        seq,
        message: message.to_owned(),
    }
}

/// Builds a trace-lifecycle error.
fn lifecycle_error(turn_id: &str, message: &str) -> EventStoreError {
    EventStoreError::TraceLifecycle {
        turn_id: turn_id.to_owned(),
        message: message.to_owned(),
    }
}
