//! Behavior tests for the read-only trace consistency audit.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_memory::EventStore;
use rusqlite::Connection;

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

struct TempDatabase {
    path: PathBuf,
}

impl TempDatabase {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "jessica-trace-audit-{label}-{}-{nanos}-{id}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for TempDatabase {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
        }
    }
}

fn insert_orphan_event(connection: &Connection, turn: &str, seq: i64) {
    connection
        .execute(
            "INSERT INTO trace_events \
             (turn_id, seq, schema_version, payload_kind, event_type, attempt, session_id, \
              payload_json, timestamp) \
             VALUES (?1, ?2, 4, 'agent', NULL, NULL, NULL, '{}', 1)",
            rusqlite::params![turn, seq],
        )
        .expect("orphan event");
}

#[test]
fn a_clean_empty_store_has_no_findings_and_tombstones_are_not_findings() {
    let store = EventStore::open_in_memory().expect("store");
    let report = store.audit_trace_integrity().expect("audit");
    assert!(report.is_clean());
    assert_eq!(report.heads, 0);
    assert_eq!(report.finding_count(), 0);
}

#[test]
fn audit_reports_event_head_chain_and_tombstone_inconsistencies() {
    let database = TempDatabase::new("inconsistent");
    EventStore::open(database.path()).expect("create schema");
    let connection = Connection::open(database.path()).expect("raw connection");

    // Orphan event with no head or chain row.
    insert_orphan_event(&connection, "event-orphan", 1);
    // Head with no events.
    connection
        .execute(
            "INSERT INTO trace_heads (turn_id, last_seq, closed, created_at) \
             VALUES ('head-orphan', 1, 0, 1)",
            [],
        )
        .expect("head");
    // Chain row with no event.
    connection
        .execute(
            "INSERT INTO trace_chain (turn_id, seq, prev_hash, entry_hash) \
             VALUES ('chain-orphan', 1, ?1, ?1)",
            ["0".repeat(64)],
        )
        .expect("chain");
    // Head sequence / closed mismatch: two events, head says last_seq 1 and
    // closed=1 while the highest event is an open agent payload.
    insert_orphan_event(&connection, "mismatch", 1);
    insert_orphan_event(&connection, "mismatch", 2);
    connection
        .execute(
            "INSERT INTO trace_heads (turn_id, last_seq, closed, created_at) \
             VALUES ('mismatch', 1, 1, 1)",
            [],
        )
        .expect("mismatch head");
    connection
        .execute(
            "INSERT INTO trace_chain (turn_id, seq, prev_hash, entry_hash) \
             VALUES ('mismatch', 1, ?1, ?1), ('mismatch', 2, ?1, ?1)",
            ["0".repeat(64)],
        )
        .expect("mismatch chain");
    // Tombstone that still has a head and event.
    insert_orphan_event(&connection, "tombstone-live", 1);
    connection
        .execute(
            "INSERT INTO trace_tombstones \
             (turn_id, kind, original_digest, original_last_seq, original_created_at, \
              removed_at, reason, released_bytes) \
             VALUES ('tombstone-live', 'pruned', ?1, 1, 1, 2, 'test', 1)",
            ["0".repeat(64)],
        )
        .expect("tombstone");
    drop(connection);

    let store = EventStore::open_audit(database.path()).expect("audit store");
    let report = store.audit_trace_integrity().expect("audit");

    assert!(
        report
            .orphan_event_turns
            .contains(&"event-orphan".to_owned())
    );
    assert!(
        report
            .head_without_events
            .contains(&"head-orphan".to_owned())
    );
    assert!(
        report
            .chain_without_event
            .iter()
            .any(|issue| issue.turn_id == "chain-orphan" && issue.seq == 1)
    );
    assert!(
        report
            .event_without_chain
            .iter()
            .any(|issue| issue.turn_id == "event-orphan" && issue.seq == 1)
    );
    assert!(
        report
            .head_sequence_mismatches
            .iter()
            .any(|mismatch| mismatch.turn_id == "mismatch"
                && mismatch.head_last_seq == 1
                && mismatch.event_last_seq == 2)
    );
    assert!(
        report
            .closed_mismatches
            .iter()
            .any(|mismatch| mismatch.turn_id == "mismatch"
                && mismatch.head_closed
                && mismatch.last_payload_kind == "agent")
    );
    assert!(
        report
            .tombstone_conflicts
            .iter()
            .any(|conflict| conflict.turn_id == "tombstone-live"
                && !conflict.has_head
                && conflict.has_events)
    );
    assert!(!report.is_clean());
    assert!(store.trace_turn_known("event-orphan").expect("known"));
    assert!(!store.trace_turn_known("missing").expect("missing"));
}

#[test]
fn a_tombstone_without_live_rows_is_reported_but_not_a_finding() {
    let database = TempDatabase::new("tombstone-only");
    EventStore::open(database.path()).expect("create schema");
    let connection = Connection::open(database.path()).expect("raw connection");
    connection
        .execute(
            "INSERT INTO trace_tombstones \
             (turn_id, kind, original_digest, original_last_seq, original_created_at, \
              removed_at, reason, released_bytes) \
             VALUES ('removed', 'forgotten', ?1, 1, 1, 2, 'test', 1)",
            ["0".repeat(64)],
        )
        .expect("tombstone");
    drop(connection);

    let store = EventStore::open_audit(database.path()).expect("audit store");
    let report = store.audit_trace_integrity().expect("audit");
    assert_eq!(report.tombstoned_turns, vec!["removed".to_owned()]);
    assert!(report.tombstone_conflicts.is_empty());
    assert!(report.is_clean());
}
