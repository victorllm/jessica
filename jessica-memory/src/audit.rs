//! Read-only consistency audit for the trace tables.
//!
//! The audit never repairs, migrates, or writes. It reports mismatches between
//! `trace_heads`, `trace_events`, and `trace_chain`, plus tombstone conflicts,
//! so a caller can make an inconsistent store visible without changing the
//! existing `trace verify` / `trace digest` / `trace export` enumeration rules.

use std::collections::BTreeMap;

use rusqlite::Connection;

use crate::{EventStore, EventStoreError};

/// Maximum number of detailed rows returned per finding category.
pub const MAX_AUDIT_ROWS: usize = 1024;

/// One event/chain sequence mismatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceAuditSeq {
    /// Turn containing the mismatch.
    pub turn_id: String,
    /// One-based sequence number.
    pub seq: u64,
}

/// A head whose recorded last sequence disagrees with the events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceAuditHeadMismatch {
    /// Turn containing the mismatch.
    pub turn_id: String,
    /// Sequence stored in `trace_heads`.
    pub head_last_seq: u64,
    /// Highest sequence present in `trace_events`.
    pub event_last_seq: u64,
}

/// A head whose closed flag disagrees with its final payload kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceAuditClosedMismatch {
    /// Turn containing the mismatch.
    pub turn_id: String,
    /// Whether the head says the turn is closed.
    pub head_closed: bool,
    /// Payload kind of the highest-sequence event.
    pub last_payload_kind: String,
}

/// A tombstone that still has live trace rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceAuditTombstoneConflict {
    /// Turn with the conflict.
    pub turn_id: String,
    /// `pruned` or `forgotten`.
    pub kind: String,
    /// Whether a head row still exists.
    pub has_head: bool,
    /// Whether event rows still exist.
    pub has_events: bool,
    /// Whether chain rows still exist.
    pub has_chain: bool,
}

/// Result of one read-only trace audit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TraceAuditReport {
    /// Number of `trace_heads` rows.
    pub heads: u64,
    /// Number of distinct `trace_events` turns.
    pub event_turns: u64,
    /// Number of distinct `trace_chain` turns.
    pub chain_turns: u64,
    /// Event turns without a head.
    pub orphan_event_turns: Vec<String>,
    /// Heads without any event.
    pub head_without_events: Vec<String>,
    /// Events without a matching chain row.
    pub event_without_chain: Vec<TraceAuditSeq>,
    /// Chain rows without a matching event.
    pub chain_without_event: Vec<TraceAuditSeq>,
    /// Heads whose `last_seq` differs from the highest event sequence.
    pub head_sequence_mismatches: Vec<TraceAuditHeadMismatch>,
    /// Heads whose `closed` flag disagrees with the final payload.
    pub closed_mismatches: Vec<TraceAuditClosedMismatch>,
    /// Tombstones that still have live rows.
    pub tombstone_conflicts: Vec<TraceAuditTombstoneConflict>,
    /// Tombstoned turn ids, sorted.
    pub tombstoned_turns: Vec<String>,
    /// Whether a finding category was truncated at [`MAX_AUDIT_ROWS`].
    pub truncated: bool,
}

impl TraceAuditReport {
    /// Returns whether no consistency finding was produced.
    pub fn is_clean(&self) -> bool {
        self.orphan_event_turns.is_empty()
            && self.head_without_events.is_empty()
            && self.event_without_chain.is_empty()
            && self.chain_without_event.is_empty()
            && self.head_sequence_mismatches.is_empty()
            && self.closed_mismatches.is_empty()
            && self.tombstone_conflicts.is_empty()
    }

    /// Returns the number of findings reported, excluding summary counts.
    pub fn finding_count(&self) -> usize {
        self.orphan_event_turns.len()
            + self.head_without_events.len()
            + self.event_without_chain.len()
            + self.chain_without_event.len()
            + self.head_sequence_mismatches.len()
            + self.closed_mismatches.len()
            + self.tombstone_conflicts.len()
    }
}

impl EventStore {
    /// Returns whether `turn_id` appears in any trace or tombstone table.
    ///
    /// This is a read-only existence check for `trace audit --turn`; it does not
    /// validate the turn's contents.
    pub fn trace_turn_known(&self, turn_id: &str) -> Result<bool, EventStoreError> {
        self.connection
            .query_row(
                "SELECT EXISTS( \
                   SELECT 1 FROM trace_heads WHERE turn_id = ?1 \
                   UNION SELECT 1 FROM trace_events WHERE turn_id = ?1 \
                   UNION SELECT 1 FROM trace_chain WHERE turn_id = ?1 \
                   UNION SELECT 1 FROM trace_tombstones WHERE turn_id = ?1 \
                 )",
                [turn_id],
                |row| row.get::<_, i64>(0),
            )
            .map(|value| value != 0)
            .map_err(|source| EventStoreError::TraceDatabase { source })
    }

    /// Audits head/event/chain consistency without modifying the store.
    ///
    /// The caller should open the store with [`EventStore::open_audit`] so a
    /// pending WAL is snapshotted and the database remains read-only.
    pub fn audit_trace_integrity(&self) -> Result<TraceAuditReport, EventStoreError> {
        audit_connection(&self.connection)
    }
}

fn audit_connection(connection: &Connection) -> Result<TraceAuditReport, EventStoreError> {
    let mut report = TraceAuditReport::default();
    let heads = read_heads(connection)?;
    let events = read_group_stats(connection, "trace_events")?;
    let chain = read_group_stats(connection, "trace_chain")?;
    let tombstones = read_tombstones(connection)?;

    report.heads = u64::try_from(heads.len()).unwrap_or(u64::MAX);
    report.event_turns = u64::try_from(events.len()).unwrap_or(u64::MAX);
    report.chain_turns = u64::try_from(chain.len()).unwrap_or(u64::MAX);
    report.tombstoned_turns = tombstones.keys().cloned().collect();

    for turn in events.keys() {
        if !heads.contains_key(turn) {
            report.orphan_event_turns.push(turn.clone());
        }
    }
    for turn in heads.keys() {
        if !events.contains_key(turn) {
            report.head_without_events.push(turn.clone());
        }
    }
    for (turn, head) in &heads {
        if let Some(stat) = events.get(turn)
            && stat.max_seq != head.last_seq
        {
            report
                .head_sequence_mismatches
                .push(TraceAuditHeadMismatch {
                    turn_id: turn.clone(),
                    head_last_seq: head.last_seq,
                    event_last_seq: stat.max_seq,
                });
        }
    }

    let (mut event_without_chain, truncated_a) = read_event_chain_mismatches(connection, false)?;
    let (mut chain_without_event, truncated_b) = read_event_chain_mismatches(connection, true)?;
    report.event_without_chain.append(&mut event_without_chain);
    report.chain_without_event.append(&mut chain_without_event);
    report.truncated |= truncated_a || truncated_b;

    report.closed_mismatches = read_closed_mismatches(connection)?;

    for (turn, kind) in &tombstones {
        let has_head = heads.contains_key(turn);
        let has_events = events.contains_key(turn);
        let has_chain = chain.contains_key(turn);
        if has_head || has_events || has_chain {
            report
                .tombstone_conflicts
                .push(TraceAuditTombstoneConflict {
                    turn_id: turn.clone(),
                    kind: kind.clone(),
                    has_head,
                    has_events,
                    has_chain,
                });
        }
    }

    Ok(report)
}

#[derive(Debug, Clone, Copy)]
struct HeadStat {
    last_seq: u64,
}

#[derive(Debug, Clone, Copy)]
struct GroupStat {
    max_seq: u64,
}

fn read_heads(connection: &Connection) -> Result<BTreeMap<String, HeadStat>, EventStoreError> {
    let mut statement = connection
        .prepare("SELECT turn_id, last_seq, closed FROM trace_heads ORDER BY turn_id ASC")
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut heads = BTreeMap::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let last_seq: i64 = row
            .get(1)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        heads.insert(
            turn,
            HeadStat {
                last_seq: u64::try_from(last_seq).unwrap_or(0),
            },
        );
    }
    Ok(heads)
}

fn read_group_stats(
    connection: &Connection,
    table: &str,
) -> Result<BTreeMap<String, GroupStat>, EventStoreError> {
    let sql =
        format!("SELECT turn_id, MAX(seq) FROM {table} GROUP BY turn_id ORDER BY turn_id ASC");
    let mut statement = connection
        .prepare(&sql)
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut stats = BTreeMap::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let max_seq: i64 = row
            .get(1)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        stats.insert(
            turn,
            GroupStat {
                max_seq: u64::try_from(max_seq).unwrap_or(0),
            },
        );
    }
    Ok(stats)
}

fn read_tombstones(connection: &Connection) -> Result<BTreeMap<String, String>, EventStoreError> {
    let mut statement = connection
        .prepare("SELECT turn_id, kind FROM trace_tombstones ORDER BY turn_id ASC")
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut tombstones = BTreeMap::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let kind: String = row
            .get(1)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        tombstones.insert(turn, kind);
    }
    Ok(tombstones)
}

/// Reads sequence mismatches in one direction.
///
/// `chain_side = false` returns events without chain rows; `true` returns chain
/// rows without events.
fn read_event_chain_mismatches(
    connection: &Connection,
    chain_side: bool,
) -> Result<(Vec<TraceAuditSeq>, bool), EventStoreError> {
    let sql = if chain_side {
        "SELECT c.turn_id, c.seq FROM trace_chain c \
         LEFT JOIN trace_events e ON e.turn_id = c.turn_id AND e.seq = c.seq \
         WHERE e.turn_id IS NULL ORDER BY c.turn_id ASC, c.seq ASC LIMIT ?1"
    } else {
        "SELECT e.turn_id, e.seq FROM trace_events e \
         LEFT JOIN trace_chain c ON c.turn_id = e.turn_id AND c.seq = e.seq \
         WHERE c.turn_id IS NULL ORDER BY e.turn_id ASC, e.seq ASC LIMIT ?1"
    };
    let limit = i64::try_from(MAX_AUDIT_ROWS + 1).unwrap_or(i64::MAX);
    let mut statement = connection
        .prepare(sql)
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([limit])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut issues = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let seq: i64 = row
            .get(1)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        issues.push(TraceAuditSeq {
            turn_id: turn,
            seq: u64::try_from(seq).unwrap_or(0),
        });
    }
    let truncated = issues.len() > MAX_AUDIT_ROWS;
    issues.truncate(MAX_AUDIT_ROWS);
    Ok((issues, truncated))
}

fn read_closed_mismatches(
    connection: &Connection,
) -> Result<Vec<TraceAuditClosedMismatch>, EventStoreError> {
    let mut statement = connection
        .prepare(
            "SELECT h.turn_id, h.closed, e.payload_kind \
             FROM trace_heads h \
             JOIN trace_events e ON e.turn_id = h.turn_id \
             WHERE e.seq = (SELECT MAX(seq) FROM trace_events WHERE turn_id = h.turn_id) \
             ORDER BY h.turn_id ASC",
        )
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut rows = statement
        .query([])
        .map_err(|source| EventStoreError::TraceDatabase { source })?;
    let mut mismatches = Vec::new();
    while let Some(row) = rows
        .next()
        .map_err(|source| EventStoreError::TraceDatabase { source })?
    {
        let turn: String = row
            .get(0)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let closed: i64 = row
            .get(1)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let last_payload_kind: String = row
            .get(2)
            .map_err(|source| EventStoreError::TraceDatabase { source })?;
        let expected_closed = last_payload_kind == "turn_ended";
        if (closed != 0) != expected_closed {
            mismatches.push(TraceAuditClosedMismatch {
                turn_id: turn,
                head_closed: closed != 0,
                last_payload_kind,
            });
        }
    }
    Ok(mismatches)
}
