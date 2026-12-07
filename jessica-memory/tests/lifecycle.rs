//! Behavioral tests for trace tombstones, retention, and privacy deletion.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use jessica_core::trace::{TraceEvent, TracePayload, TraceTurnMode, TurnId};
use jessica_core::types::{AgentEvent, Message, SessionEndReason, SessionId};
use jessica_memory::{
    EventStore, EventStoreError, ForgetRequest, LifecycleTurnRequest, PruneRequest, Timestamp,
    TombstoneKind,
};
use rusqlite::Connection;

/// Unique database file removed when the test finishes.
struct TempDatabase {
    path: PathBuf,
}

impl TempDatabase {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-lifecycle-{label}-{}-{unique}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDatabase {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        for suffix in ["-journal", "-wal", "-shm"] {
            let mut sidecar = self.path.as_os_str().to_owned();
            sidecar.push(suffix);
            let _ = std::fs::remove_file(PathBuf::from(sidecar));
        }
    }
}

fn started(turn: &TurnId, session: &SessionId) -> TraceEvent {
    TraceEvent::new(
        turn.clone(),
        None,
        Some(session.clone()),
        TracePayload::TurnStarted {
            mode: TraceTurnMode::Fresh,
            messages: vec![Message::system("system"), Message::user("bootstrap")],
        },
    )
}

fn agent(turn: &TurnId, session: &SessionId, event: &AgentEvent) -> TraceEvent {
    TraceEvent::new(
        turn.clone(),
        Some(1),
        Some(session.clone()),
        TracePayload::Agent {
            event: event.clone(),
        },
    )
}

fn ended(turn: &TurnId) -> TraceEvent {
    TraceEvent::new(
        turn.clone(),
        None,
        None,
        TracePayload::TurnEnded {
            reason: SessionEndReason::Completed,
        },
    )
}

/// Seeds one closed turn with a legacy mirrored event and returns its digest.
fn seed_closed_turn(
    store: &mut EventStore,
    turn: &TurnId,
    session: &SessionId,
    text: &str,
    timestamp: i64,
) -> String {
    store
        .record_session(
            session,
            &[Message::system("system"), Message::user("bootstrap")],
            Timestamp::from_millis(timestamp),
        )
        .expect("session metadata should be recorded");
    store
        .append_traced(
            &started(turn, session),
            None,
            Timestamp::from_millis(timestamp),
        )
        .expect("turn_started should be recorded");
    let event = AgentEvent::ModelDelta {
        text: text.to_owned(),
    };
    store
        .append_traced(
            &agent(turn, session, &event),
            Some((session, &event)),
            Timestamp::from_millis(timestamp + 1),
        )
        .expect("mirrored agent event should be recorded");
    store
        .append_traced(&ended(turn), None, Timestamp::from_millis(timestamp + 2))
        .expect("turn_ended should be recorded");
    store
        .trace_turn(turn)
        .expect("trace should read")
        .expect("trace should exist")
        .digest()
        .to_owned()
}

fn prune_request(turns: Vec<(&TurnId, &str)>, reason: &str) -> PruneRequest {
    PruneRequest {
        turns: turns
            .into_iter()
            .map(|(turn, digest)| LifecycleTurnRequest {
                turn_id: turn.clone(),
                expected_digest: digest.to_owned(),
            })
            .collect(),
        removed_at: Timestamp::from_millis(9_000),
        reason: reason.to_owned(),
    }
}

fn forget_request(turns: Vec<(&TurnId, &str)>, reason: &str) -> ForgetRequest {
    ForgetRequest {
        turns: turns
            .into_iter()
            .map(|(turn, digest)| LifecycleTurnRequest {
                turn_id: turn.clone(),
                expected_digest: digest.to_owned(),
            })
            .collect(),
        removed_at: Timestamp::from_millis(9_000),
        reason: reason.to_owned(),
    }
}

#[test]
fn prune_deletes_selected_turns_and_preserves_survivors() {
    let database = TempDatabase::new("prune");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let first = TurnId::new("turn-first");
    let second = TurnId::new("turn-second");
    let survivor = TurnId::new("turn-survivor");
    let first_session = SessionId::new("session-first");
    let second_session = SessionId::new("session-second");
    let survivor_session = SessionId::new("session-survivor");
    let first_digest = seed_closed_turn(&mut store, &first, &first_session, "first", 1_000);
    let second_digest = seed_closed_turn(&mut store, &second, &second_session, "second", 2_000);
    let survivor_digest =
        seed_closed_turn(&mut store, &survivor, &survivor_session, "survivor", 3_000);

    let report = store
        .prune_turns(&prune_request(
            vec![(&first, &first_digest), (&second, &second_digest)],
            "retention",
        ))
        .expect("prune should succeed");
    assert_eq!(report.pruned.len(), 2);
    assert!(report.skipped.is_empty());
    assert_eq!(report.pruned[0].sessions, vec![first_session.clone()]);
    assert_eq!(report.pruned[1].sessions, vec![second_session.clone()]);

    assert!(store.trace_turn(&first).expect("lookup").is_none());
    assert!(store.trace_turn(&second).expect("lookup").is_none());
    let survivor_trace = store
        .trace_turn(&survivor)
        .expect("survivor should read")
        .expect("survivor should exist");
    assert_eq!(survivor_trace.digest(), survivor_digest);

    let tombstones = store.trace_tombstones().expect("tombstones should read");
    assert_eq!(tombstones.len(), 2);
    assert_eq!(tombstones[0].kind, TombstoneKind::Pruned);
    assert_eq!(tombstones[0].original_digest, first_digest);
    assert_eq!(tombstones[1].original_digest, second_digest);

    assert!(
        store
            .events(&first_session)
            .expect("legacy events should read")
            .is_empty(),
        "pruned session events must be gone"
    );
    assert!(
        store
            .session_messages(&first_session)
            .expect("session metadata should read")
            .is_none(),
        "pruned session metadata must be gone"
    );
    assert_eq!(
        store
            .events(&survivor_session)
            .expect("survivor events should read")
            .len(),
        1,
        "survivor legacy events must remain"
    );

    let connection = Connection::open(database.path()).expect("raw connection should open");
    let trace_rows: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM trace_events WHERE turn_id IN (?1, ?2)",
            ["turn-first", "turn-second"],
            |row| row.get(0),
        )
        .expect("trace rows should count");
    assert_eq!(trace_rows, 0, "pruned trace rows must be physically gone");
}

#[test]
fn prune_skips_open_and_digest_mismatched_turns() {
    let database = TempDatabase::new("skip");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let closed = TurnId::new("turn-closed");
    let open = TurnId::new("turn-open");
    let closed_session = SessionId::new("session-closed");
    let open_session = SessionId::new("session-open");
    let closed_digest = seed_closed_turn(&mut store, &closed, &closed_session, "closed", 1_000);
    store
        .append_traced(
            &started(&open, &open_session),
            None,
            Timestamp::from_millis(2_000),
        )
        .expect("open turn should be recorded");
    let open_digest = store
        .trace_turn(&open)
        .expect("open trace should read")
        .expect("open trace should exist")
        .digest()
        .to_owned();

    let report = store
        .prune_turns(&prune_request(
            vec![
                (&closed, &closed_digest),
                (&open, &open_digest),
                (&TurnId::new("turn-missing"), "00"),
                (&TurnId::new("turn-mismatch"), "00"),
            ],
            "retention",
        ))
        .expect("prune should report skips");
    assert_eq!(report.pruned.len(), 1);
    assert_eq!(report.pruned[0].turn_id, closed);
    assert_eq!(report.skipped.len(), 3);
    assert!(
        report
            .skipped
            .iter()
            .any(|skip| skip.turn_id == open && skip.reason.contains("not closed"))
    );
    assert!(store.trace_turn(&open).expect("lookup").is_some());
}

#[test]
fn prune_skips_a_turn_whose_session_is_still_live() {
    let database = TempDatabase::new("shared");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let shared = SessionId::new("session-shared");
    let first = TurnId::new("turn-shared-first");
    let second = TurnId::new("turn-shared-second");
    let first_digest = seed_closed_turn(&mut store, &first, &shared, "first", 1_000);
    let second_digest = seed_closed_turn(&mut store, &second, &shared, "second", 2_000);

    let report = store
        .prune_turns(&prune_request(vec![(&first, &first_digest)], "retention"))
        .expect("prune should report the conflict");
    assert!(report.pruned.is_empty());
    assert_eq!(report.skipped.len(), 1);
    assert!(report.skipped[0].reason.contains("still referenced"));
    assert!(store.trace_turn(&first).expect("lookup").is_some());
    assert_eq!(
        store
            .events(&shared)
            .expect("shared events should read")
            .len(),
        2,
        "shared legacy rows must remain"
    );

    let second_report = store
        .prune_turns(&prune_request(
            vec![(&first, &first_digest), (&second, &second_digest)],
            "retention",
        ))
        .expect("pruning both shared turns should succeed");
    assert_eq!(second_report.pruned.len(), 2);
    assert!(second_report.skipped.is_empty());
}

#[test]
fn forget_deletes_evidence_and_is_idempotent() {
    let database = TempDatabase::new("forget");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let turn = TurnId::new("turn-forget");
    let session = SessionId::new("session-forget");
    let digest = seed_closed_turn(&mut store, &turn, &session, "secret", 1_000);

    let report = store
        .forget_turns(&forget_request(vec![(&turn, &digest)], "privacy request"))
        .expect("forget should succeed");
    assert_eq!(report.forgotten.len(), 1);
    assert_eq!(report.already.len(), 0);
    assert!(report.forgotten[0].released_bytes > 0);

    let tombstone = store
        .trace_tombstone(&turn)
        .expect("tombstone should read")
        .expect("tombstone should exist");
    assert_eq!(tombstone.kind, TombstoneKind::Forgotten);
    assert_eq!(tombstone.original_digest, digest);
    assert!(store.trace_turn(&turn).expect("lookup").is_none());
    assert!(
        store
            .events(&session)
            .expect("events should read")
            .is_empty()
    );
    assert!(
        store
            .session_messages(&session)
            .expect("metadata should read")
            .is_none()
    );

    let again = store
        .forget_turns(&forget_request(vec![(&turn, &digest)], "privacy request"))
        .expect("repeating forget must be idempotent");
    assert!(again.forgotten.is_empty());
    assert_eq!(again.already, vec![turn]);
}

#[test]
fn forget_refuses_shared_sessions_without_deleting_anything() {
    let database = TempDatabase::new("forget-shared");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let shared = SessionId::new("session-shared-forget");
    let first = TurnId::new("turn-forget-first");
    let second = TurnId::new("turn-forget-second");
    let first_digest = seed_closed_turn(&mut store, &first, &shared, "first", 1_000);
    let _second_digest = seed_closed_turn(&mut store, &second, &shared, "second", 2_000);

    let error = store
        .forget_turns(&forget_request(
            vec![(&first, &first_digest)],
            "privacy request",
        ))
        .expect_err("a shared session must refuse forget");
    assert!(
        matches!(error, EventStoreError::LifecycleRefused { ref reason } if reason.contains("still referenced")),
        "unexpected error: {error:?}"
    );
    assert!(store.trace_turn(&first).expect("lookup").is_some());
    assert_eq!(
        store
            .events(&shared)
            .expect("shared events should read")
            .len(),
        2
    );
}

#[test]
fn a_direct_delete_without_a_receipt_is_still_rejected() {
    let database = TempDatabase::new("guards");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let turn = TurnId::new("turn-guarded");
    let session = SessionId::new("session-guarded");
    seed_closed_turn(&mut store, &turn, &session, "guarded", 1_000);
    drop(store);

    let connection = Connection::open(database.path()).expect("raw connection should open");
    let trace_error = connection
        .execute(
            "DELETE FROM trace_events WHERE turn_id = 'turn-guarded'",
            [],
        )
        .expect_err("a trace delete without a tombstone must fail");
    assert!(
        trace_error.to_string().contains("tombstone"),
        "unexpected trace delete error: {trace_error}"
    );
    let legacy_error = connection
        .execute(
            "DELETE FROM events WHERE session_id = 'session-guarded'",
            [],
        )
        .expect_err("a legacy delete without a receipt must fail");
    assert!(
        legacy_error.to_string().contains("receipt"),
        "unexpected legacy delete error: {legacy_error}"
    );
}

#[test]
fn orphaned_trace_rows_refuse_prune() {
    let database = TempDatabase::new("orphans");
    let mut store = EventStore::open(database.path()).expect("store should open");
    let turn = TurnId::new("turn-valid");
    let session = SessionId::new("session-valid");
    let digest = seed_closed_turn(&mut store, &turn, &session, "valid", 1_000);
    drop(store);

    let connection = Connection::open(database.path()).expect("raw connection should open");
    connection
        .execute(
            "INSERT INTO trace_events \
                 (turn_id, seq, schema_version, payload_kind, payload_json, timestamp) \
             VALUES ('turn-orphan', 1, 4, 'turn_started', '{}', 0)",
            [],
        )
        .expect("an orphan row should be insertable");

    let mut store = EventStore::open(database.path()).expect("store should reopen");
    let error = store
        .prune_turns(&prune_request(vec![(&turn, &digest)], "retention"))
        .expect_err("orphans must refuse prune");
    assert!(
        matches!(error, EventStoreError::TraceOrphans { ref turns } if turns.contains("turn-orphan")),
        "unexpected error: {error:?}"
    );
    assert!(store.trace_turn(&turn).expect("lookup").is_some());
}

#[test]
fn metrics_report_end_time_and_payload_bytes() {
    let mut store = EventStore::open_in_memory().expect("store should open");
    let first = TurnId::new("turn-metrics-first");
    let second = TurnId::new("turn-metrics-second");
    let first_session = SessionId::new("session-metrics-first");
    let second_session = SessionId::new("session-metrics-second");
    seed_closed_turn(&mut store, &first, &first_session, "one", 1_000);
    seed_closed_turn(&mut store, &second, &second_session, "two", 2_000);

    let metrics = store.trace_turn_metrics().expect("metrics should read");
    assert_eq!(metrics.len(), 2);
    assert_eq!(metrics[0].turn_id, first);
    assert_eq!(metrics[1].turn_id, second);
    assert!(metrics[0].closed && metrics[1].closed);
    assert!(metrics[0].ended_at < metrics[1].ended_at);
    assert!(metrics[0].payload_bytes > 0);
}
