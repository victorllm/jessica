//! End-to-end tests for `jessica data forget`.

#![allow(deprecated)]
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_core::trace::{TraceEvent, TracePayload, TraceTurnMode, TurnId};
use jessica_core::types::{
    AgentEvent, Message, PermissionDecision, SessionEndReason, SessionId, TokenUsage, ToolCall,
    ToolResult,
};
use jessica_memory::{
    EventStore, MemoryLog, NewMemoryEntry, NewSkill, NewSkillJob, SkillLog, SkillSource, Timestamp,
    WorkspaceScope,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "jessica-data-e2e-{label}-{}-{nanos}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace")
        .to_path_buf()
}

fn config(temp: &TempDir) -> PathBuf {
    let config = temp.path.join("harness.toml");
    let events = temp.path.join("events.db");
    let memory = temp.path.join("memory.db");
    let skills = temp.path.join("skills.db");
    std::fs::write(
        &config,
        format!(
            "[events]\npath = \"{}\"\n[memory]\npath = \"{}\"\n[skills]\npath = \"{}\"\n",
            events.display(),
            memory.display(),
            skills.display()
        ),
    )
    .expect("config");
    config
}

fn run(config: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(workspace_root())
        .env_remove("JESSICA_PROVIDER")
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENAI_BASE_URL")
        .env_remove("OPENAI_MODEL")
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("ANTHROPIC_BASE_URL")
        .env_remove("ANTHROPIC_MODEL")
        .arg("--config")
        .arg(config)
        .args(arguments)
        .output()
        .expect("CLI should run")
}

fn run_in(cwd: &Path, config: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(cwd)
        .env_remove("JESSICA_PROVIDER")
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENAI_BASE_URL")
        .env_remove("OPENAI_MODEL")
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("ANTHROPIC_BASE_URL")
        .env_remove("ANTHROPIC_MODEL")
        .arg("--config")
        .arg(config)
        .args(arguments)
        .output()
        .expect("CLI should run")
}

fn report(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "stdout is not JSON: {error}\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn seed_valid_turn(store: &mut EventStore, turn: &str, session_name: &str) {
    let turn_id = TurnId::new(turn);
    let session = SessionId::new(session_name);
    append(
        store,
        &TraceEvent::new(
            turn_id.clone(),
            None,
            Some(session.clone()),
            TracePayload::TurnStarted {
                mode: TraceTurnMode::Fresh,
                messages: vec![Message::user("data forget")],
            },
        ),
        None,
        1_000,
    );
    let session_started = AgentEvent::SessionStarted {
        session_id: session.clone(),
        messages: Vec::new(),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, session_started.clone()),
        Some((&session, &session_started)),
        1_001,
    );
    let round_started = AgentEvent::RoundStarted { round: 1 };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, round_started.clone()),
        Some((&session, &round_started)),
        1_002,
    );
    let delta = AgentEvent::ModelDelta {
        text: "hello".to_owned(),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, delta.clone()),
        Some((&session, &delta)),
        1_003,
    );
    let round_finished = AgentEvent::RoundFinished {
        round: 1,
        usage: Some(TokenUsage::new(12, 3)),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, round_finished.clone()),
        Some((&session, &round_finished)),
        1_004,
    );
    let call = ToolCall::new("call-1", "read_file", json!({"path": "README.md"}));
    let tool_started = AgentEvent::ToolCallStarted { call: call.clone() };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, tool_started.clone()),
        Some((&session, &tool_started)),
        1_005,
    );
    let permission = AgentEvent::PermissionDecided {
        call: call.clone(),
        decision: PermissionDecision::Allow,
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, permission),
        None,
        1_006,
    );
    let tool_finished = AgentEvent::ToolCallFinished {
        result: ToolResult::success("call-1", "ok"),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, tool_finished.clone()),
        Some((&session, &tool_finished)),
        1_007,
    );
    let session_ended = AgentEvent::SessionEnded {
        session_id: session.clone(),
        reason: SessionEndReason::Completed,
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, session_ended.clone()),
        Some((&session, &session_ended)),
        1_008,
    );
    append(
        store,
        &TraceEvent::new(
            turn_id,
            None,
            None,
            TracePayload::TurnEnded {
                reason: SessionEndReason::Completed,
            },
        ),
        None,
        1_009,
    );
}

fn traced_agent(turn: &TurnId, session: &SessionId, attempt: u32, event: AgentEvent) -> TraceEvent {
    TraceEvent::new(
        turn.clone(),
        Some(attempt),
        Some(session.clone()),
        TracePayload::Agent { event },
    )
}

fn append(
    store: &mut EventStore,
    trace: &TraceEvent,
    legacy: Option<(&SessionId, &AgentEvent)>,
    millis: i64,
) {
    store
        .append_traced(trace, legacy, Timestamp::from_millis(millis))
        .expect("append trace");
}

fn seed_other_stores(temp: &TempDir, session: &SessionId) {
    let workspace = WorkspaceScope::new("workspace").expect("workspace");
    {
        let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory log");
        memory
            .append(
                NewMemoryEntry::new(
                    session.clone(),
                    workspace.clone(),
                    "private memory",
                    Timestamp::from_millis(2_000),
                )
                .expect("memory entry"),
            )
            .expect("append memory");
    }
    {
        let skills = SkillLog::open(temp.path.join("skills.db")).expect("skill log");
        skills
            .append(
                NewSkill::new(
                    workspace.clone(),
                    SkillSource::new(session.clone(), 1, 0, 1, 0),
                    "forgotten-skill",
                    "description",
                    "instructions",
                    Vec::new(),
                    Timestamp::from_millis(2_000),
                )
                .expect("skill"),
            )
            .expect("append skill");
        let source = format!(
            r#"{{"session_id":"{}","turn_index":1,"user_goal":"goal","final_answer":"answer","tool_summaries":[],"tool_call_count":0,"assistant_rounds":1,"acceptance_failures":0}}"#,
            session.as_str()
        );
        let job = skills
            .enqueue_job(
                NewSkillJob::new(
                    workspace.clone(),
                    session.clone(),
                    1,
                    source,
                    Timestamp::from_millis(2_000),
                )
                .expect("job"),
            )
            .expect("enqueue job");
        let claimed = skills
            .claim_next_job(
                &workspace,
                Timestamp::from_millis(2_001),
                std::time::Duration::ZERO,
            )
            .expect("claim")
            .expect("job");
        skills
            .complete_job(&workspace, claimed.id(), Timestamp::from_millis(2_002))
            .expect("complete job");
        let _ = job;
    }
}

#[test]
fn forget_session_removes_all_owned_stores_and_keeps_receipts() {
    let temp = TempDir::new("session");
    let config = config(&temp);
    let session = SessionId::new("session-a");
    {
        let mut store = EventStore::open(temp.path.join("events.db")).expect("event store");
        seed_valid_turn(&mut store, "turn-a", session.as_str());
    }
    seed_other_stores(&temp, &session);

    let output = run(
        &config,
        &[
            "data",
            "forget",
            "--session",
            session.as_str(),
            "--reason",
            "user request",
            "--yes",
            "--json",
        ],
    );
    assert!(
        output.status.success(),
        "data forget failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let parsed = report(&output);
    assert_eq!(parsed["status"], "complete");
    assert_eq!(parsed["kind"], "forget");

    let store = EventStore::open(temp.path.join("events.db")).expect("event store");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("trace read")
            .is_none(),
        "the trace turn must be deleted"
    );
    assert!(
        store
            .trace_tombstone(&TurnId::new("turn-a"))
            .expect("tombstone read")
            .is_some(),
        "the trace tombstone must remain"
    );
    let operation_id = parsed["operation_id"].as_str().expect("operation id");
    let operation = store
        .data_operation(operation_id)
        .expect("operation read")
        .expect("operation");
    assert_eq!(
        operation.status,
        jessica_memory::DataOperationStatus::Complete
    );
    let receipts = store.data_receipts(operation_id).expect("receipts");
    assert!(
        receipts.iter().any(|receipt| {
            receipt.store == jessica_memory::DataStore::Trace
                && receipt.status == jessica_memory::DataReceiptStatus::Deleted
        }),
        "the trace receipt must be recorded"
    );

    let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory log");
    assert_eq!(
        memory
            .recent_for_session(
                &session,
                &WorkspaceScope::new("workspace").expect("scope"),
                10
            )
            .expect("memory recall")
            .len(),
        0,
        "memory must be excluded from recall"
    );
    let skills = SkillLog::open(temp.path.join("skills.db")).expect("skill log");
    assert!(
        skills
            .list_recent(&WorkspaceScope::new("workspace").expect("scope"), 10)
            .expect("skill list")
            .is_empty(),
        "skills must be excluded from the live list"
    );
    assert!(
        skills
            .list_jobs(&WorkspaceScope::new("workspace").expect("scope"), 10)
            .expect("job list")
            .is_empty(),
        "terminal skill jobs must be deleted"
    );

    let again = run(
        &config,
        &[
            "data",
            "forget",
            "--session",
            session.as_str(),
            "--reason",
            "retry",
            "--yes",
            "--json",
        ],
    );
    assert!(again.status.success());
    let again_report = report(&again);
    assert_eq!(again_report["status"], "complete");
    let receipts = store
        .data_receipts(again_report["operation_id"].as_str().expect("operation id"))
        .expect("receipts");
    assert!(
        receipts
            .iter()
            .any(|receipt| receipt.status == jessica_memory::DataReceiptStatus::AlreadyAbsent),
        "a rerun must record already_absent receipts"
    );
}

#[test]
fn dry_run_does_not_delete_and_active_jobs_refuse_the_operation() {
    let temp = TempDir::new("dry-run");
    let config = config(&temp);
    let session = SessionId::new("session-a");
    {
        let mut store = EventStore::open(temp.path.join("events.db")).expect("event store");
        seed_valid_turn(&mut store, "turn-a", session.as_str());
    }
    let workspace = WorkspaceScope::new("workspace").expect("workspace");
    {
        let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory");
        memory
            .append(
                NewMemoryEntry::new(
                    session.clone(),
                    workspace.clone(),
                    "kept on dry run",
                    Timestamp::from_millis(2_000),
                )
                .expect("entry"),
            )
            .expect("append");
    }
    let dry = run(
        &config,
        &[
            "data",
            "forget",
            "--session",
            session.as_str(),
            "--reason",
            "dry run",
            "--dry-run",
            "--json",
        ],
    );
    assert!(dry.status.success());
    assert_eq!(report(&dry)["status"], "planned");
    let store = EventStore::open(temp.path.join("events.db")).expect("event store");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("trace")
            .is_some(),
        "dry run must not delete trace"
    );
    drop(store);
    let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory");
    assert_eq!(
        memory.count_live_for_session(&session).expect("count"),
        1,
        "dry run must not delete memory"
    );
    drop(memory);

    // A pending job must refuse the whole deletion before any store changes.
    let skills = SkillLog::open(temp.path.join("skills.db")).expect("skills");
    let source = format!(
        r#"{{"session_id":"{}","turn_index":1,"user_goal":"goal","final_answer":"answer","tool_summaries":[],"tool_call_count":0,"assistant_rounds":1,"acceptance_failures":0}}"#,
        session.as_str()
    );
    skills
        .enqueue_job(
            NewSkillJob::new(
                workspace.clone(),
                session.clone(),
                1,
                source,
                Timestamp::from_millis(2_000),
            )
            .expect("job"),
        )
        .expect("enqueue");
    drop(skills);

    let refused = run(
        &config,
        &[
            "data",
            "forget",
            "--session",
            session.as_str(),
            "--reason",
            "active job",
            "--yes",
            "--json",
        ],
    );
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("active skill job"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let store = EventStore::open(temp.path.join("events.db")).expect("event store");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("trace")
            .is_some(),
        "refusal must preserve trace evidence"
    );
}

#[test]
fn artifact_forget_verifies_the_digest_and_removes_data_and_sidecar() {
    let temp = TempDir::new("artifact");
    let config = config(&temp);
    EventStore::open(temp.path.join("events.db")).expect("event store");
    let artifacts = temp.path.join("artifacts");
    let content = b"artifact content";
    let digest = format!("sha256:{}", hex(&Sha256::digest(content)));
    let hex = digest.strip_prefix("sha256:").expect("prefix");
    let shard = artifacts.join(&hex[..2]);
    std::fs::create_dir_all(&shard).expect("shard");
    let data = shard.join(hex);
    let sidecar = shard.join(format!("{hex}.json"));
    std::fs::write(&data, content).expect("artifact");
    std::fs::write(&sidecar, b"{}").expect("sidecar");
    let config_text = std::fs::read_to_string(&config).expect("config");
    std::fs::write(
        &config,
        format!("{config_text}[tools]\nartifact_dir = \"artifacts\"\n"),
    )
    .expect("artifact config");

    let output = run_in(
        &temp.path,
        &config,
        &[
            "data",
            "forget",
            "--artifact",
            &digest,
            "--reason",
            "artifact request",
            "--yes",
            "--json",
        ],
    );
    assert!(
        output.status.success(),
        "artifact forget failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let parsed = report(&output);
    assert_eq!(parsed["status"], "complete");
    assert!(!data.exists());
    assert!(!sidecar.exists());

    let wrong_hex = "0".repeat(64);
    let wrong_digest = format!("sha256:{wrong_hex}");
    let wrong_shard = artifacts.join("00");
    std::fs::create_dir_all(&wrong_shard).expect("wrong shard");
    let wrong_data = wrong_shard.join(&wrong_hex);
    std::fs::write(&wrong_data, content).expect("wrong artifact");
    let refused = run_in(
        &temp.path,
        &config,
        &[
            "data",
            "forget",
            "--artifact",
            &wrong_digest,
            "--reason",
            "wrong digest",
            "--yes",
        ],
    );
    assert!(!refused.status.success());
    assert!(
        wrong_data.exists(),
        "a digest mismatch must not delete the artifact"
    );
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn prune_removes_old_memory_skills_and_artifacts_but_keeps_recent_entries() {
    let temp = TempDir::new("prune");
    let config = config(&temp);
    let config_text = std::fs::read_to_string(&config).expect("config");
    std::fs::write(
        &config,
        format!("{config_text}[tools]\nartifact_dir = \"artifacts\"\n"),
    )
    .expect("prune config");
    EventStore::open(temp.path.join("events.db")).expect("event store");

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let old = now - 2 * 3_600_000;
    let recent = now - 60_000;
    let workspace = WorkspaceScope::new("workspace").expect("scope");
    let old_session = SessionId::new("old-session");
    let recent_session = SessionId::new("recent-session");

    {
        let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory");
        for (session, created_at, text) in [
            (&old_session, old, "old memory"),
            (&recent_session, recent, "recent memory"),
        ] {
            memory
                .append(
                    NewMemoryEntry::new(
                        session.clone(),
                        workspace.clone(),
                        text,
                        Timestamp::from_millis(created_at),
                    )
                    .expect("memory entry"),
                )
                .expect("append memory");
        }
    }
    {
        let skills = SkillLog::open(temp.path.join("skills.db")).expect("skills");
        for (session, created_at, name) in [
            (&old_session, old, "old-skill"),
            (&recent_session, recent, "recent-skill"),
        ] {
            skills
                .append(
                    NewSkill::new(
                        workspace.clone(),
                        SkillSource::new(session.clone(), 1, 0, 1, 0),
                        name,
                        "description",
                        "instructions",
                        Vec::new(),
                        Timestamp::from_millis(created_at),
                    )
                    .expect("skill"),
                )
                .expect("append skill");
        }
    }

    let artifacts = temp.path.join("artifacts");
    let content = b"old artifact";
    let digest = format!("sha256:{}", hex(&Sha256::digest(content)));
    let hex = digest.strip_prefix("sha256:").expect("prefix");
    let shard = artifacts.join(&hex[..2]);
    std::fs::create_dir_all(&shard).expect("shard");
    let data = shard.join(hex);
    let sidecar = shard.join(format!("{hex}.json"));
    std::fs::write(&data, content).expect("artifact");
    std::fs::write(
        &sidecar,
        serde_json::to_vec(&json!({
            "version": 1,
            "digest": digest,
            "size": content.len(),
            "tool": "bash",
            "created_at": now - 10 * 86_400_000,
            "original_bytes": content.len(),
            "truncated": false,
        }))
        .expect("sidecar"),
    )
    .expect("write sidecar");

    let output = run_in(
        &temp.path,
        &config,
        &[
            "data",
            "prune",
            "--memory",
            "--skills",
            "--older-than",
            "1h",
            "--yes",
            "--json",
        ],
    );
    assert!(
        output.status.success(),
        "memory/skill prune failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let parsed = report(&output);
    assert_eq!(parsed["status"], "complete");
    let memory = MemoryLog::open(temp.path.join("memory.db")).expect("memory");
    assert_eq!(
        memory
            .count_live_for_session(&old_session)
            .expect("old count"),
        0
    );
    assert_eq!(
        memory
            .count_live_for_session(&recent_session)
            .expect("recent count"),
        1
    );
    drop(memory);
    let skills = SkillLog::open(temp.path.join("skills.db")).expect("skills");
    let live = skills.list_recent(&workspace, 10).expect("list");
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].name(), "recent-skill");
    drop(skills);

    let artifact_prune = run_in(
        &temp.path,
        &config,
        &["data", "prune", "--artifacts", "--yes", "--json"],
    );
    assert!(
        artifact_prune.status.success(),
        "artifact prune failed:\n{}",
        String::from_utf8_lossy(&artifact_prune.stderr)
    );
    assert!(!data.exists(), "old artifact data must be removed");
    assert!(!sidecar.exists(), "old artifact sidecar must be removed");
}
