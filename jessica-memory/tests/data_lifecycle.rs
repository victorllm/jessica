//! Behavior tests for cross-store data-lifecycle receipts and store adapters.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_core::types::SessionId;
use jessica_memory::{
    DataOperationKind, DataOperationStatus, DataReceiptStatus, DataStore, EventStore,
    EventStoreError, MemoryLog, NewDataOperation, NewDataReceipt, NewMemoryEntry, NewSkill,
    NewSkillJob, SkillJobStatus, SkillLog, SkillSource, Timestamp, WorkspaceScope,
};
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
            "jessica-data-lifecycle-{label}-{}-{nanos}-{id}.sqlite",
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

fn operation(op_id: &str) -> NewDataOperation {
    NewDataOperation::new(
        op_id,
        DataOperationKind::Forget,
        "session:session-a",
        "user requested deletion",
        Timestamp::from_millis(1_000),
    )
    .expect("operation must validate")
}

fn workspace() -> WorkspaceScope {
    WorkspaceScope::new("workspace-a").expect("workspace scope")
}

#[test]
fn data_operations_and_receipts_are_append_only_and_forward_only() {
    let database = TempDatabase::new("receipts");
    let op_id = "a".repeat(32);
    {
        let mut store = EventStore::open(database.path()).expect("store must open");
        store
            .begin_data_operation(operation(&op_id))
            .expect("begin operation");

        let planned = store
            .data_operation(&op_id)
            .expect("read operation")
            .expect("operation must exist");
        assert_eq!(planned.status, DataOperationStatus::Planned);
        assert_eq!(planned.selector, "session:session-a");

        let duplicate = store
            .begin_data_operation(operation(&op_id))
            .expect_err("a duplicate operation id must fail");
        assert!(
            matches!(duplicate, EventStoreError::DataLifecycleDatabase { .. }),
            "unexpected error: {duplicate:?}"
        );

        let first = NewDataReceipt::new(
            &op_id,
            DataStore::Memory,
            "session-a",
            DataReceiptStatus::Deleted,
            3,
            120,
            Some("three memory rows".to_owned()),
            Timestamp::from_millis(1_001),
        )
        .expect("receipt");
        let second = NewDataReceipt::new(
            &op_id,
            DataStore::Memory,
            "session-a",
            DataReceiptStatus::AlreadyAbsent,
            0,
            0,
            None,
            Timestamp::from_millis(1_002),
        )
        .expect("receipt");
        assert!(store.append_data_receipt(first).expect("first receipt") > 0);
        assert!(store.append_data_receipt(second).expect("second receipt") > 0);

        let receipts = store.data_receipts(&op_id).expect("read receipts");
        assert_eq!(receipts.len(), 2, "receipts are an append-only history");
        assert_eq!(receipts[0].status, DataReceiptStatus::Deleted);
        assert_eq!(receipts[1].status, DataReceiptStatus::AlreadyAbsent);

        store
            .finish_data_operation(&op_id, DataOperationStatus::Partial)
            .expect("partial status");
        store
            .finish_data_operation(&op_id, DataOperationStatus::Complete)
            .expect("complete status");
        let completed = store
            .data_operation(&op_id)
            .expect("read operation")
            .expect("operation");
        assert_eq!(completed.status, DataOperationStatus::Complete);

        let completed_again = store
            .finish_data_operation(&op_id, DataOperationStatus::Partial)
            .expect_err("a completed operation must not reopen");
        assert!(
            matches!(
                completed_again,
                EventStoreError::DataLifecycleDatabase { .. }
                    | EventStoreError::DataLifecycleRefused { .. }
            ),
            "unexpected error: {completed_again:?}"
        );
    }

    let connection = Connection::open(database.path()).expect("raw connection");
    let version: i64 = connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("version");
    assert_eq!(version, 4);
    let tables: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master \
             WHERE type = 'table' AND name IN ('data_operations', 'data_receipts')",
            [],
            |row| row.get(0),
        )
        .expect("table count");
    assert_eq!(tables, 2);

    let update_receipt = connection
        .execute(
            "UPDATE data_receipts SET status = 'failed' WHERE receipt_id = 1",
            [],
        )
        .expect_err("receipt updates must be rejected");
    assert!(update_receipt.to_string().contains("immutable"));
    let delete_receipt = connection
        .execute("DELETE FROM data_receipts WHERE receipt_id = 1", [])
        .expect_err("receipt deletes must be rejected");
    assert!(delete_receipt.to_string().contains("immutable"));
    let update_operation = connection
        .execute("UPDATE data_operations SET reason = 'changed'", [])
        .expect_err("operation metadata updates must be rejected");
    assert!(update_operation.to_string().contains("only"));
    let delete_operation = connection
        .execute("DELETE FROM data_operations", [])
        .expect_err("operation deletes must be rejected");
    assert!(delete_operation.to_string().contains("immutable"));
}

#[test]
fn memory_session_soft_delete_is_idempotent_and_scoped() {
    let mut log = MemoryLog::open_in_memory().expect("memory log");
    let workspace = workspace();
    let first = SessionId::new("session-a");
    let second = SessionId::new("session-b");
    for (session, content) in [(&first, "first"), (&first, "second"), (&second, "other")] {
        log.append(
            NewMemoryEntry::new(
                session.clone(),
                workspace.clone(),
                content,
                Timestamp::from_millis(10),
            )
            .expect("memory entry"),
        )
        .expect("append memory");
    }

    assert_eq!(
        log.soft_delete_session(&first, Timestamp::from_millis(20))
            .expect("delete first session"),
        2
    );
    assert_eq!(
        log.soft_delete_session(&first, Timestamp::from_millis(21))
            .expect("repeat delete"),
        0,
        "a repeated session delete must be idempotent"
    );
    assert!(
        log.recent_for_session(&first, &workspace, 10)
            .expect("recent first")
            .is_empty(),
        "deleted entries must be excluded from recall"
    );
    assert_eq!(
        log.recent_for_session(&second, &workspace, 10)
            .expect("recent second")
            .len(),
        1,
        "another session must be untouched"
    );
}

#[test]
fn skills_soft_delete_by_source_session_is_idempotent() {
    let mut log = SkillLog::open_in_memory().expect("skill log");
    let workspace = workspace();
    let first = SessionId::new("session-a");
    let second = SessionId::new("session-b");
    for (session, name) in [(&first, "first-skill"), (&second, "second-skill")] {
        let skill = NewSkill::new(
            workspace.clone(),
            SkillSource::new(session.clone(), 1, 0, 1, 0),
            name,
            "description",
            "instructions",
            Vec::new(),
            Timestamp::from_millis(10),
        )
        .expect("skill");
        log.append(skill).expect("append skill");
    }

    assert_eq!(
        log.soft_delete_session(&first, Timestamp::from_millis(20))
            .expect("delete first session skills"),
        1
    );
    assert_eq!(
        log.soft_delete_session(&first, Timestamp::from_millis(21))
            .expect("repeat delete"),
        0
    );
    let live = log.list_recent(&workspace, 10).expect("list live skills");
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].name(), "second-skill");
}

#[test]
fn skill_jobs_are_counted_active_and_only_terminal_jobs_are_deleted() {
    let log = SkillLog::open_in_memory().expect("skill log");
    let workspace = workspace();
    let session = SessionId::new("session-a");
    let source = format!(
        r#"{{"session_id":"{}","turn_index":1,"user_goal":"goal","final_answer":"answer","tool_summaries":[],"tool_call_count":0,"assistant_rounds":1,"acceptance_failures":0}}"#,
        session.as_str()
    );
    let job = log
        .enqueue_job(
            NewSkillJob::new(
                workspace.clone(),
                session.clone(),
                1,
                source,
                Timestamp::from_millis(10),
            )
            .expect("job"),
        )
        .expect("enqueue");
    assert_eq!(
        log.count_active_jobs_for_session(&session)
            .expect("active count"),
        1
    );
    assert_eq!(
        log.delete_terminal_jobs_for_session(&session)
            .expect("delete terminal jobs"),
        0,
        "a pending job must not be deleted"
    );

    let claimed = log
        .claim_next_job(
            &workspace,
            Timestamp::from_millis(11),
            std::time::Duration::ZERO,
        )
        .expect("claim")
        .expect("one job");
    assert_eq!(claimed.id(), job.id());
    log.complete_job(&workspace, job.id(), Timestamp::from_millis(12))
        .expect("complete job");
    assert_eq!(
        log.count_active_jobs_for_session(&session)
            .expect("active count"),
        0
    );
    assert_eq!(
        log.delete_terminal_jobs_for_session(&session)
            .expect("delete terminal jobs"),
        1
    );
    assert!(
        log.get_job(job.id()).expect("get job").is_none(),
        "the terminal job must be gone"
    );
    assert_eq!(job.status(), SkillJobStatus::Pending);
}
