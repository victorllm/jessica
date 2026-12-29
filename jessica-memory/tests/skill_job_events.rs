//! Behavioral tests for the append-only skill-job event stream and projection.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jessica_core::event::{DomainEvent, EventData, EventRegistry, LegacyMirrorPolicy, ReplayRole};
use jessica_core::types::SessionId;
use jessica_memory::{
    MAX_LAST_ERROR_BYTES, NewSkillJob, SKILL_JOB_EVENT_ATTEMPT_FAILED, SKILL_JOB_EVENT_CLAIMED,
    SKILL_JOB_EVENT_COMPLETED, SKILL_JOB_EVENT_ENQUEUED, SKILL_JOB_EVENT_FAILED,
    SKILL_JOB_EVENT_RECLAIMED, SKILL_JOB_EVENT_SKILL_WRITTEN, SkillJob, SkillJobCompletedEvent,
    SkillJobEnqueuedEvent, SkillJobError, SkillJobEvent, SkillJobStatus, SkillLog,
    register_skill_job_event_schemas, skill_job_key,
};
use jessica_memory::{Timestamp, WorkspaceScope};
use rusqlite::Connection;
use serde_json::json;

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

struct TempDatabase {
    path: PathBuf,
}

impl TempDatabase {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-skill-events-{label}-{}-{id}.db",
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
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = self.path.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

fn workspace(scope: &str) -> WorkspaceScope {
    WorkspaceScope::new(scope).expect("test workspace scope should be valid")
}

fn source_json(session: &str, turn_index: u64, goal: &str) -> String {
    json!({
        "session_id": session,
        "turn_index": turn_index,
        "user_goal": goal,
        "final_answer": "private final answer",
        "tool_summaries": ["summary"],
        "tool_call_count": 2,
        "assistant_rounds": 1,
        "acceptance_failures": 0,
    })
    .to_string()
}

fn new_job(scope: &WorkspaceScope, session: &str, turn: u64, created_at: i64) -> NewSkillJob {
    NewSkillJob::new(
        scope.clone(),
        SessionId::new(session),
        turn,
        source_json(session, turn, "goal"),
        Timestamp::from_millis(created_at),
    )
    .expect("job input must validate")
}

fn enqueue(log: &SkillLog, scope: &WorkspaceScope, session: &str, turn: u64) -> SkillJob {
    log.enqueue_job(new_job(scope, session, turn, 100))
        .expect("enqueue must succeed")
}

fn event_kinds(events: &[SkillJobEvent]) -> Vec<&str> {
    events.iter().map(SkillJobEvent::kind).collect()
}

fn projection_signature(
    job: &SkillJob,
) -> (String, String, String, Option<String>, u32, Option<String>) {
    (
        job.job_key().to_owned(),
        job.session_id().to_string(),
        job.status().as_str().to_owned(),
        job.last_error().map(str::to_owned),
        job.attempts(),
        job.claimed_at().map(|time| time.as_millis().to_string()),
    )
}

#[test]
fn skill_job_lifecycle_appends_versioned_events_and_redacts_errors() {
    let log = SkillLog::open_in_memory().expect("skill log must open");
    let scope = workspace("workspace-skill-events");

    let job = enqueue(&log, &scope, "session-events", 1);
    assert_eq!(
        job.job_key(),
        skill_job_key(&scope, &SessionId::new("session-events"), 1)
    );
    let events = log
        .list_job_events(job.job_key())
        .expect("events must list");
    assert_eq!(event_kinds(&events), vec![SKILL_JOB_EVENT_ENQUEUED]);
    assert_eq!(events[0].version(), 1);
    let enqueued: SkillJobEnqueuedEvent =
        serde_json::from_str(events[0].payload_json()).expect("enqueued payload must decode");
    assert_eq!(enqueued.job_key, job.job_key());
    assert_eq!(enqueued.source_digest, job.source_digest());
    assert!(
        !events[0].payload_json().contains("private final answer"),
        "event payloads must not duplicate raw source content"
    );

    let duplicate = log
        .enqueue_job(new_job(&scope, "session-events", 1, 999))
        .expect("duplicate enqueue must be idempotent");
    assert_eq!(duplicate.id(), job.id());
    assert_eq!(
        log.list_job_events(job.job_key())
            .expect("events must list")
            .len(),
        1,
        "duplicate enqueue must not append another event"
    );

    let claimed = log
        .claim_next_job(&scope, Timestamp::from_millis(110), Duration::from_secs(60))
        .expect("claim must succeed")
        .expect("job must be claimable");
    assert_eq!(claimed.attempts(), 1);

    let secret = "Authorization: Bearer sk-supersecret-99999 next-value";
    let failed_attempt = log
        .record_attempt_failed(
            &scope,
            job.id(),
            1,
            true,
            secret,
            Timestamp::from_millis(120),
        )
        .expect("attempt failure must record")
        .last_error()
        .expect("projection must keep the latest redacted error")
        .to_owned();
    assert!(failed_attempt.contains("[REDACTED]"));
    assert!(!failed_attempt.contains("sk-supersecret-99999"));
    assert!(failed_attempt.len() <= MAX_LAST_ERROR_BYTES);

    log.record_skill_written(
        &scope,
        job.id(),
        "skill-content-digest",
        Timestamp::from_millis(130),
    )
    .expect("skill_written must record");
    log.record_skill_written(
        &scope,
        job.id(),
        "skill-content-digest",
        Timestamp::from_millis(131),
    )
    .expect("repeated identical skill_written must be idempotent");

    let completed = log
        .complete_job(&scope, job.id(), Timestamp::from_millis(140))
        .expect("completion must succeed");
    assert_eq!(completed.status(), SkillJobStatus::Done);
    assert_eq!(completed.last_error(), None);

    let events = log
        .list_job_events(job.job_key())
        .expect("events must list");
    assert_eq!(
        event_kinds(&events),
        vec![
            SKILL_JOB_EVENT_ENQUEUED,
            SKILL_JOB_EVENT_CLAIMED,
            SKILL_JOB_EVENT_ATTEMPT_FAILED,
            SKILL_JOB_EVENT_SKILL_WRITTEN,
            SKILL_JOB_EVENT_COMPLETED,
        ]
    );
    let attempt_event: serde_json::Value =
        serde_json::from_str(events[2].payload_json()).expect("attempt payload must decode");
    assert_eq!(attempt_event["retryable"], json!(true));
    assert!(
        !attempt_event["redacted_error"]
            .as_str()
            .expect("redacted error string")
            .contains("sk-supersecret-99999")
    );
    let completed_event: SkillJobCompletedEvent =
        serde_json::from_str(events[4].payload_json()).expect("completed payload must decode");
    assert_eq!(completed_event.skill_digest, "skill-content-digest");
    assert_eq!(completed_event.attempt, 1);
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );
}

#[test]
fn stale_claim_recovery_and_terminal_failure_are_evented_atomically() {
    let log = SkillLog::open_in_memory().expect("skill log must open");
    let scope = workspace("workspace-stale-events");
    let job = enqueue(&log, &scope, "session-stale-events", 1);
    log.claim_next_job(&scope, Timestamp::from_millis(10), Duration::from_secs(60))
        .expect("first claim must succeed")
        .expect("job must be claimable");

    let reclaimed = log
        .claim_next_job(
            &scope,
            Timestamp::from_millis(200),
            Duration::from_millis(100),
        )
        .expect("stale claim must recover")
        .expect("stale job must be claimable");
    assert_eq!(reclaimed.id(), job.id());
    assert_eq!(reclaimed.attempts(), 2);

    let events = log
        .list_job_events(job.job_key())
        .expect("events must list");
    assert_eq!(
        event_kinds(&events),
        vec![
            SKILL_JOB_EVENT_ENQUEUED,
            SKILL_JOB_EVENT_CLAIMED,
            SKILL_JOB_EVENT_RECLAIMED,
            SKILL_JOB_EVENT_CLAIMED,
        ]
    );
    let reclaimed_event: serde_json::Value =
        serde_json::from_str(events[2].payload_json()).expect("reclaim payload must decode");
    assert_eq!(reclaimed_event["previous_attempt"], json!(1));
    assert_eq!(reclaimed_event["stale_after_ms"], json!(100));

    let failed = log
        .fail_job(
            &scope,
            job.id(),
            Timestamp::from_millis(210),
            "provider api_key=top-secret failed",
        )
        .expect("failure must succeed");
    assert_eq!(failed.status(), SkillJobStatus::Failed);
    assert!(
        failed
            .last_error()
            .expect("failed job stores an error")
            .contains("[REDACTED]")
    );

    let events = log
        .list_job_events(job.job_key())
        .expect("events must list");
    assert_eq!(
        event_kinds(&events).last().copied(),
        Some(SKILL_JOB_EVENT_FAILED)
    );
    let failed_event: serde_json::Value =
        serde_json::from_str(events.last().expect("failed event").payload_json())
            .expect("failed payload must decode");
    assert!(
        !failed_event["redacted_error"]
            .as_str()
            .expect("redacted error")
            .contains("top-secret")
    );

    let event_count = events.len();
    let error = log
        .complete_job(&scope, job.id(), Timestamp::from_millis(220))
        .expect_err("a failed job cannot complete");
    assert!(matches!(error, SkillJobError::InvalidTransition { .. }));
    assert_eq!(
        log.list_job_events(job.job_key())
            .expect("events must list")
            .len(),
        event_count,
        "a rejected transition must not append an event"
    );
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );
}

#[test]
fn rebuild_from_events_restores_the_projection_without_losing_history() {
    let database = TempDatabase::new("rebuild");
    let scope = workspace("workspace-rebuild-events");
    let (first, second) = {
        let log = SkillLog::open(database.path()).expect("skill log must open");
        let first = enqueue(&log, &scope, "session-rebuild-a", 1);
        let second = enqueue(&log, &scope, "session-rebuild-b", 1);
        log.claim_next_job(&scope, Timestamp::from_millis(10), Duration::from_secs(60))
            .expect("claim must succeed")
            .expect("first job must claim");
        log.record_skill_written(&scope, first.id(), "digest-a", Timestamp::from_millis(11))
            .expect("skill write must record");
        log.complete_job(&scope, first.id(), Timestamp::from_millis(12))
            .expect("first job must complete");
        log.claim_next_job(&scope, Timestamp::from_millis(20), Duration::from_secs(60))
            .expect("claim must succeed")
            .expect("second job must claim");
        log.fail_job(
            &scope,
            second.id(),
            Timestamp::from_millis(21),
            "permanent failure",
        )
        .expect("second job must fail");
        let before: Vec<SkillJob> = log
            .list_jobs(&scope, 10)
            .expect("jobs must list")
            .into_iter()
            .inspect(|job| assert!(job.job_key().starts_with("job-")))
            .collect();
        assert_eq!(before.len(), 2);
        (before[0].clone(), before[1].clone())
    };

    let raw = Connection::open(database.path()).expect("raw connection must open");
    raw.execute("DELETE FROM skill_jobs", [])
        .expect("projection can be dropped during rebuild test");
    drop(raw);

    let log = SkillLog::open(database.path()).expect("skill log must reopen");
    assert_eq!(log.list_jobs(&scope, 10).expect("jobs must list").len(), 0);
    let rebuilt = log
        .rebuild_from_events()
        .expect("projection must rebuild from events");
    assert_eq!(rebuilt.inserted, 2);
    assert_eq!(rebuilt.events, 7);
    let after = log.list_jobs(&scope, 10).expect("jobs must list");
    assert_eq!(after.len(), 2);
    let mut before_signatures = vec![projection_signature(&first), projection_signature(&second)];
    let mut after_signatures: Vec<_> = after.iter().map(projection_signature).collect();
    before_signatures.sort();
    after_signatures.sort();
    assert_eq!(after_signatures, before_signatures);
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );

    // Corrupt one projected row and prove both detection and repair.
    let corrupt_id = after[0].id().get();
    let raw = Connection::open(database.path()).expect("raw connection must open");
    raw.execute(
        "UPDATE skill_jobs SET status = 'processing', attempts = 99 WHERE id = ?1",
        [corrupt_id],
    )
    .expect("raw projection corruption must succeed");
    drop(raw);
    let log = SkillLog::open(database.path()).expect("skill log must reopen");
    assert!(
        !log.projection_matches_events()
            .expect("projection check must run"),
        "a corrupted projection must disagree with its event stream"
    );
    let repaired = log
        .rebuild_from_events()
        .expect("repair rebuild must succeed");
    assert_eq!(repaired.updated, 1);
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );
}

#[test]
fn events_reject_mutation_and_terminal_lifecycle_purges_history() {
    let database = TempDatabase::new("append-only");
    let scope = workspace("workspace-append-only");
    let log = SkillLog::open(database.path()).expect("skill log must open");
    let done_job = enqueue(&log, &scope, "session-purge-a", 1);
    let active_job = enqueue(&log, &scope, "session-purge-b", 1);
    log.claim_next_job(&scope, Timestamp::from_millis(10), Duration::from_secs(60))
        .expect("claim must succeed")
        .expect("first job must claim");
    log.complete_job(&scope, done_job.id(), Timestamp::from_millis(11))
        .expect("first job must complete");

    let raw = Connection::open(database.path()).expect("raw connection must open");
    let update = raw.execute(
        "UPDATE skill_job_events SET payload_json = '{}' WHERE job_key = ?1",
        [done_job.job_key()],
    );
    assert!(update.is_err(), "skill job events must reject UPDATE");
    let delete = raw.execute(
        "DELETE FROM skill_job_events WHERE job_key = ?1",
        [done_job.job_key()],
    );
    assert!(
        delete.is_err(),
        "events for a live projection row must reject DELETE"
    );
    drop(raw);

    assert_eq!(
        log.delete_terminal_jobs_for_session(&SessionId::new("session-purge-a"))
            .expect("terminal purge must succeed"),
        1
    );
    assert!(
        log.list_job_events(done_job.job_key())
            .expect("events must list")
            .is_empty()
    );
    assert!(
        !log.list_job_events(active_job.job_key())
            .expect("active events must list")
            .is_empty(),
        "active jobs keep their history"
    );
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );
}

#[test]
fn skill_job_event_schemas_register_with_core_registry() {
    let mut registry = EventRegistry::new();
    register_skill_job_event_schemas(&mut registry).expect("schemas must register");
    for kind in [
        SKILL_JOB_EVENT_ENQUEUED,
        SKILL_JOB_EVENT_CLAIMED,
        SKILL_JOB_EVENT_ATTEMPT_FAILED,
        SKILL_JOB_EVENT_COMPLETED,
        SKILL_JOB_EVENT_FAILED,
        SKILL_JOB_EVENT_RECLAIMED,
        SKILL_JOB_EVENT_SKILL_WRITTEN,
    ] {
        let schema = registry
            .get(&jessica_core::event::EventKind::new(kind), 1)
            .expect("built-in skill schema must exist");
        assert_eq!(schema.legacy_mirror_policy, LegacyMirrorPolicy::Forbidden);
        assert_eq!(schema.replay_role, ReplayRole::NonReplayable);
    }
    assert_eq!(
        <SkillJobEnqueuedEvent as EventData>::KIND,
        SKILL_JOB_EVENT_ENQUEUED
    );

    let log = SkillLog::open_in_memory().expect("skill log must open");
    let scope = workspace("workspace-schema");
    let job = enqueue(&log, &scope, "session-schema", 1);
    let event = log
        .list_job_events(job.job_key())
        .expect("events must list")
        .remove(0);
    let domain = DomainEvent::new(
        event.kind(),
        event.version(),
        event.payload().expect("payload"),
    );
    registry
        .validate(&domain)
        .expect("persisted event must validate against the registered schema");
}

#[test]
fn legacy_skill_jobs_are_backfilled_into_the_event_stream() {
    let database = TempDatabase::new("legacy-migration");
    let scope = workspace("workspace-legacy-migration");
    let source = source_json("session-legacy", 1, "legacy goal");
    {
        let raw = Connection::open(database.path()).expect("raw connection must open");
        raw.execute_batch(
            r#"
            PRAGMA user_version = 1;
            CREATE TABLE skill_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workspace_scope TEXT NOT NULL,
                session_id TEXT NOT NULL,
                turn_index INTEGER NOT NULL,
                source_json TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('pending','processing','done','failed')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                last_error TEXT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                claimed_at INTEGER NULL,
                UNIQUE (workspace_scope, session_id, turn_index)
            );
            "#,
        )
        .expect("legacy schema must install");
        raw.execute(
            "INSERT INTO skill_jobs \
             (workspace_scope, session_id, turn_index, source_json, status, attempts, \
              last_error, created_at, updated_at, claimed_at) \
             VALUES (?1, 'session-legacy', 1, ?2, 'done', 1, NULL, 100, 120, 110)",
            rusqlite::params![scope.as_str(), source],
        )
        .expect("legacy row must insert");
    }

    let log = SkillLog::open(database.path()).expect("legacy database must open");
    let jobs = log.list_jobs(&scope, 10).expect("jobs must list");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status(), SkillJobStatus::Done);
    assert!(jobs[0].job_key().starts_with("job-"));
    assert!(!jobs[0].source_digest().is_empty());
    assert!(
        log.projection_matches_events()
            .expect("projection check must run")
    );
    let events = log
        .list_job_events(jobs[0].job_key())
        .expect("backfilled events must list");
    assert_eq!(
        event_kinds(&events),
        vec![
            SKILL_JOB_EVENT_ENQUEUED,
            SKILL_JOB_EVENT_CLAIMED,
            SKILL_JOB_EVENT_COMPLETED,
        ]
    );
}
