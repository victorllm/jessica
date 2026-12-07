//! End-to-end acceptance for `trace prune` and `trace forget`.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

use jessica_core::trace::{TraceEvent, TracePayload, TraceTurnMode, TurnId};
use jessica_core::types::{AgentEvent, Message, SessionEndReason, SessionId, TokenUsage};
use jessica_memory::{EventStore, Timestamp, TombstoneKind};
use serde_json::Value;

/// Temporary workspace removed when the test finishes.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-lifecycle-e2e-{label}-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temporary workspace should be created");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn write_config(workspace: &Path) -> PathBuf {
    let config = workspace.join("harness.toml");
    std::fs::write(
        &config,
        "[events]\npath = \"events.db\"\n\n[profile]\ntrace = \"strict\"\n",
    )
    .expect("configuration should be written");
    config
}

fn run_cli(workspace: &Path, config: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(workspace)
        .arg("--config")
        .arg(config)
        .args(args)
        .output()
        .expect("the CLI should run")
}

fn parse_json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).expect("the command must emit JSON")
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
        .expect("trace append should satisfy the storage contract");
}

fn seed_closed_turn(store: &mut EventStore, turn: &str, session_name: &str, base: i64) {
    let turn_id = TurnId::new(turn);
    let session = SessionId::new(session_name);
    store
        .record_session(
            &session,
            &[Message::system("system"), Message::user("bootstrap")],
            Timestamp::from_millis(base),
        )
        .expect("session metadata should be recorded");
    append(
        store,
        &TraceEvent::new(
            turn_id.clone(),
            None,
            Some(session.clone()),
            TracePayload::TurnStarted {
                mode: TraceTurnMode::Fresh,
                messages: vec![Message::user("bootstrap")],
            },
        ),
        None,
        base,
    );
    let session_started = AgentEvent::SessionStarted {
        session_id: session.clone(),
        messages: Vec::new(),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, session_started.clone()),
        Some((&session, &session_started)),
        base + 1,
    );
    let round_started = AgentEvent::RoundStarted { round: 1 };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, round_started.clone()),
        Some((&session, &round_started)),
        base + 2,
    );
    let delta = AgentEvent::ModelDelta {
        text: "hello".to_owned(),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, delta.clone()),
        Some((&session, &delta)),
        base + 3,
    );
    let round_finished = AgentEvent::RoundFinished {
        round: 1,
        usage: Some(TokenUsage::new(5, 2)),
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, round_finished.clone()),
        Some((&session, &round_finished)),
        base + 4,
    );
    let session_ended = AgentEvent::SessionEnded {
        session_id: session.clone(),
        reason: SessionEndReason::Completed,
    };
    append(
        store,
        &traced_agent(&turn_id, &session, 1, session_ended.clone()),
        Some((&session, &session_ended)),
        base + 5,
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
        base + 6,
    );
}

fn seed_open_turn(store: &mut EventStore, turn: &str, session_name: &str, base: i64) {
    let turn_id = TurnId::new(turn);
    let session = SessionId::new(session_name);
    append(
        store,
        &TraceEvent::new(
            turn_id,
            None,
            Some(session),
            TracePayload::TurnStarted {
                mode: TraceTurnMode::Fresh,
                messages: vec![Message::user("open")],
            },
        ),
        None,
        base,
    );
}

#[test]
fn prune_dry_run_apply_and_idempotence() {
    let workspace = TempDir::new("prune");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
        seed_closed_turn(&mut store, "turn-c", "session-c", 3_000);
    }

    let dry = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--dry-run", "--json"],
    );
    assert!(
        dry.status.success(),
        "dry-run must succeed: {}",
        String::from_utf8_lossy(&dry.stderr)
    );
    let report = parse_json(&dry);
    assert_eq!(report["dry_run"], true);
    assert_eq!(report["selected"].as_array().expect("selected").len(), 2);
    assert_eq!(report["pruned"].as_array().expect("pruned").len(), 0);
    {
        let store = EventStore::open(&database).expect("store should reopen");
        assert_eq!(store.trace_turns(usize::MAX).expect("turns").len(), 3);
    }

    let applied = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--yes", "--json"],
    );
    assert!(
        applied.status.success(),
        "apply must succeed: {}",
        String::from_utf8_lossy(&applied.stderr)
    );
    let report = parse_json(&applied);
    assert_eq!(report["dry_run"], false);
    assert_eq!(report["pruned"].as_array().expect("pruned").len(), 2);

    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("lookup")
            .is_none()
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-b"))
            .expect("lookup")
            .is_none()
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-c"))
            .expect("lookup")
            .is_some()
    );
    let tombstones = store.trace_tombstones().expect("tombstones should read");
    assert_eq!(tombstones.len(), 2);
    assert!(tombstones.iter().all(|t| t.kind == TombstoneKind::Pruned));
    assert!(
        store
            .events(&SessionId::new("session-a"))
            .expect("legacy events")
            .is_empty()
    );
    assert!(
        store
            .session_messages(&SessionId::new("session-a"))
            .expect("metadata")
            .is_none()
    );
    drop(store);

    let again = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--yes", "--json"],
    );
    assert!(again.status.success());
    let report = parse_json(&again);
    assert_eq!(report["selected"].as_array().expect("selected").len(), 0);
    assert_eq!(report["pruned"].as_array().expect("pruned").len(), 0);
}

#[test]
fn prune_without_yes_is_refused() {
    let workspace = TempDir::new("prune-no-yes");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
    }
    let output = run_cli(&workspace.path, &config, &["trace", "prune", "--keep", "0"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("without `--yes`"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("lookup")
            .is_some()
    );
}

#[test]
fn prune_never_deletes_an_open_turn() {
    let workspace = TempDir::new("prune-open");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-closed", "session-closed", 1_000);
        seed_open_turn(&mut store, "turn-open", "session-open", 2_000);
    }
    let output = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--older-than", "0s", "--yes", "--json"],
    );
    assert!(
        output.status.success(),
        "prune must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = parse_json(&output);
    assert_eq!(report["pruned"].as_array().expect("pruned").len(), 1);
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-open"))
            .expect("lookup")
            .is_some(),
        "open turns are never deleted"
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-closed"))
            .expect("lookup")
            .is_none()
    );
}

#[test]
fn verify_and_replay_report_pruned_evidence() {
    let workspace = TempDir::new("pruned-verify");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
    }
    let pruned = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--yes", "--json"],
    );
    assert!(pruned.status.success());

    let refused = run_cli(
        &workspace.path,
        &config,
        &["trace", "verify", "--turn", "turn-a", "--json"],
    );
    assert!(!refused.status.success());
    let report = parse_json(&refused);
    assert_eq!(report["report_version"], 4);
    assert_eq!(report["turns"][0]["status"], "pruned");
    assert_eq!(report["turns"][0]["tombstone"]["kind"], "pruned");
    assert_eq!(
        report["turns"][0]["tombstone"]["original_digest"]
            .as_str()
            .expect("digest")
            .len(),
        64
    );
    assert_eq!(report["summary"]["pruned"], 1);

    let allowed = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify",
            "--turn",
            "turn-a",
            "--allow-pruned",
            "--json",
        ],
    );
    assert!(
        allowed.status.success(),
        "allow-pruned should accept the tombstone: {}",
        String::from_utf8_lossy(&allowed.stderr)
    );

    let all_refused = run_cli(
        &workspace.path,
        &config,
        &["trace", "verify", "--all", "--json"],
    );
    assert!(!all_refused.status.success());
    let report = parse_json(&all_refused);
    assert_eq!(report["summary"]["pruned"], 1);
    let all_allowed = run_cli(
        &workspace.path,
        &config,
        &["trace", "verify", "--all", "--allow-pruned", "--json"],
    );
    assert!(all_allowed.status.success());

    let replay_refused = run_cli(
        &workspace.path,
        &config,
        &["trace", "verify", "--turn", "turn-a", "--replay", "--json"],
    );
    assert!(!replay_refused.status.success());
    let report = parse_json(&replay_refused);
    assert_eq!(report["turns"][0]["replay"]["status"], "unsupported");
    assert!(
        report["turns"][0]["replay"]["reason"]
            .as_str()
            .expect("reason")
            .contains("pruned")
    );
    let replay_allowed = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify",
            "--turn",
            "turn-a",
            "--replay",
            "--allow-pruned",
            "--json",
        ],
    );
    assert!(
        replay_allowed.status.success(),
        "allow-pruned should skip pruned replay: {}",
        String::from_utf8_lossy(&replay_allowed.stderr)
    );

    let batch_refused = run_cli(
        &workspace.path,
        &config,
        &["trace", "verify", "--all", "--replay", "--json"],
    );
    assert!(!batch_refused.status.success());
    assert!(
        String::from_utf8_lossy(&batch_refused.stderr).contains("cannot be replay-verified"),
        "stderr: {}",
        String::from_utf8_lossy(&batch_refused.stderr)
    );
    let batch_allowed = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify",
            "--all",
            "--replay",
            "--allow-pruned",
            "--json",
        ],
    );
    assert!(batch_allowed.status.success());
}

#[test]
fn digest_reports_pruned_and_full_state_evidence() {
    let workspace = TempDir::new("pruned-digest");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
    }
    let pruned = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--yes", "--json"],
    );
    assert!(pruned.status.success());

    let refused = run_cli(
        &workspace.path,
        &config,
        &["trace", "digest", "--turn", "turn-a", "--json"],
    );
    assert!(!refused.status.success());
    let report = parse_json(&refused);
    assert_eq!(report["report_version"], 2);
    assert_eq!(report["pruned"][0]["turn_id"], "turn-a");
    assert_eq!(
        report["pruned"][0]["original_digest"]
            .as_str()
            .expect("digest")
            .len(),
        64
    );
    let allowed = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "digest",
            "--turn",
            "turn-a",
            "--allow-pruned",
            "--json",
        ],
    );
    assert!(allowed.status.success());

    let live_only = run_cli(
        &workspace.path,
        &config,
        &["trace", "digest", "--all", "--json"],
    );
    assert!(
        live_only.status.success(),
        "live digest must succeed: {}",
        String::from_utf8_lossy(&live_only.stderr)
    );
    let report = parse_json(&live_only);
    assert_eq!(report["turns"].as_array().expect("turns").len(), 1);
    assert!(report.get("pruned").is_none());
    assert!(report.get("lifecycle_digest").is_none());
    assert!(
        String::from_utf8_lossy(&live_only.stderr).contains("pruned turn(s) are excluded"),
        "stderr: {}",
        String::from_utf8_lossy(&live_only.stderr)
    );

    let full = run_cli(
        &workspace.path,
        &config,
        &["trace", "digest", "--all", "--include-pruned", "--json"],
    );
    assert!(
        full.status.success(),
        "full-state digest must succeed: {}",
        String::from_utf8_lossy(&full.stderr)
    );
    let report = parse_json(&full);
    assert_eq!(report["report_version"], 2);
    assert_eq!(report["pruned"].as_array().expect("pruned").len(), 1);
    assert_eq!(
        report["lifecycle_digest"]
            .as_str()
            .expect("lifecycle digest")
            .len(),
        64
    );
    assert_eq!(
        report["lifecycle_digest_format"],
        "jessica.trace.lifecycle.v1"
    );

    let text = run_cli(
        &workspace.path,
        &config,
        &["trace", "digest", "--all", "--include-pruned"],
    );
    let stdout = String::from_utf8_lossy(&text.stdout);
    assert!(stdout.contains("turn-a\tpruned\t"), "stdout: {stdout}");
    assert!(stdout.contains("lifecycle\t"), "stdout: {stdout}");
}

#[test]
fn export_and_verify_bundle_v2_with_tombstones() {
    let workspace = TempDir::new("pruned-bundle");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
    }
    let pruned = run_cli(
        &workspace.path,
        &config,
        &["trace", "prune", "--keep", "1", "--yes", "--json"],
    );
    assert!(pruned.status.success());

    let bundle = workspace.path.join("evidence.json");
    let exported = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "export",
            "--all",
            "--out",
            bundle.to_str().expect("utf-8 path"),
        ],
    );
    let stdout = String::from_utf8_lossy(&exported.stdout);
    assert!(
        exported.status.success(),
        "export must succeed\nstdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&exported.stderr)
    );
    assert!(stdout.contains("and 1 tombstone(s)"), "stdout: {stdout}");
    let parsed: Value =
        serde_json::from_slice(&std::fs::read(&bundle).expect("bundle should read"))
            .expect("bundle should be JSON");
    assert_eq!(parsed["bundle_version"], 2);
    assert_eq!(parsed["bundle_format"], "jessica.trace.bundle.v2");
    assert_eq!(parsed["turns"].as_array().expect("turns").len(), 1);
    assert_eq!(
        parsed["tombstones"].as_array().expect("tombstones").len(),
        1
    );
    let aggregate = parsed["aggregate_digest"]
        .as_str()
        .expect("aggregate")
        .to_owned();

    let verified = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify-bundle",
            "--bundle",
            bundle.to_str().expect("utf-8 path"),
            "--json",
        ],
    );
    assert!(
        verified.status.success(),
        "v2 bundle must verify\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&verified.stdout),
        String::from_utf8_lossy(&verified.stderr)
    );
    let report = parse_json(&verified);
    assert_eq!(report["report_version"], 2);
    assert_eq!(report["summary"]["pruned"], 1);
    assert_eq!(report["bundle"]["computed_digest"], aggregate);

    let anchored = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify-bundle",
            "--bundle",
            bundle.to_str().expect("utf-8 path"),
            "--expect",
            &aggregate,
            "--json",
        ],
    );
    assert!(anchored.status.success());

    let mut tampered = parsed;
    tampered["tombstones"][0]["reason"] = serde_json::json!("tampered");
    let tampered_path = workspace.path.join("tampered.json");
    std::fs::write(
        &tampered_path,
        serde_json::to_vec_pretty(&tampered).expect("tampered JSON"),
    )
    .expect("tampered bundle should write");
    let rejected = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "verify-bundle",
            "--bundle",
            tampered_path.to_str().expect("utf-8 path"),
            "--json",
        ],
    );
    assert!(!rejected.status.success());
    let report = parse_json(&rejected);
    assert!(
        report["bundle"]["problems"]
            .as_array()
            .expect("problems")
            .iter()
            .any(|problem| problem["kind"] == "digest_mismatch"),
        "report: {report}"
    );

    let single = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "export",
            "--turn",
            "turn-a",
            "--out",
            workspace.path.join("single.json").to_str().expect("path"),
        ],
    );
    assert!(!single.status.success());
    assert!(
        String::from_utf8_lossy(&single.stderr).contains("was pruned"),
        "stderr: {}",
        String::from_utf8_lossy(&single.stderr)
    );
}

#[test]
fn forget_turn_dry_run_apply_and_idempotence() {
    let workspace = TempDir::new("forget-turn");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
    }

    let dry = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "forget",
            "--turn",
            "turn-a",
            "--reason",
            "privacy",
            "--dry-run",
            "--json",
        ],
    );
    assert!(dry.status.success());
    let report = parse_json(&dry);
    assert_eq!(report["selected"].as_array().expect("selected").len(), 1);
    assert_eq!(report["forgotten"].as_array().expect("forgotten").len(), 0);
    {
        let store = EventStore::open(&database).expect("store should reopen");
        assert!(
            store
                .trace_turn(&TurnId::new("turn-a"))
                .expect("lookup")
                .is_some()
        );
    }

    let applied = run_cli(
        &workspace.path,
        &config,
        &[
            "trace", "forget", "--turn", "turn-a", "--reason", "privacy", "--yes", "--json",
        ],
    );
    assert!(
        applied.status.success(),
        "forget must succeed: {}",
        String::from_utf8_lossy(&applied.stderr)
    );
    let report = parse_json(&applied);
    assert_eq!(report["forgotten"].as_array().expect("forgotten").len(), 1);
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("lookup")
            .is_none()
    );
    let tombstone = store
        .trace_tombstone(&TurnId::new("turn-a"))
        .expect("tombstone should read")
        .expect("tombstone should exist");
    assert_eq!(tombstone.kind, TombstoneKind::Forgotten);
    assert!(
        store
            .events(&SessionId::new("session-a"))
            .expect("legacy events")
            .is_empty()
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-b"))
            .expect("lookup")
            .is_some()
    );
    drop(store);

    let again = run_cli(
        &workspace.path,
        &config,
        &[
            "trace", "forget", "--turn", "turn-a", "--reason", "privacy", "--yes", "--json",
        ],
    );
    assert!(again.status.success());
    let report = parse_json(&again);
    assert_eq!(
        report["already_turns"]
            .as_array()
            .expect("already_turns")
            .len(),
        1
    );
}

#[test]
fn forget_session_deletes_all_referencing_turns() {
    let workspace = TempDir::new("forget-session");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-a", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-b", 2_000);
    }
    let output = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "forget",
            "--session",
            "session-a",
            "--reason",
            "privacy",
            "--yes",
            "--json",
        ],
    );
    assert!(
        output.status.success(),
        "forget by session must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = parse_json(&output);
    assert_eq!(report["forgotten"].as_array().expect("forgotten").len(), 1);
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("lookup")
            .is_none()
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-b"))
            .expect("lookup")
            .is_some()
    );
}

#[test]
fn forget_refuses_shared_sessions_without_deleting() {
    let workspace = TempDir::new("forget-shared");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_closed_turn(&mut store, "turn-a", "session-shared", 1_000);
        seed_closed_turn(&mut store, "turn-b", "session-shared", 2_000);
    }
    let output = run_cli(
        &workspace.path,
        &config,
        &[
            "trace", "forget", "--turn", "turn-a", "--reason", "privacy", "--yes",
        ],
    );
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("still referenced"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-a"))
            .expect("lookup")
            .is_some()
    );
    assert!(
        store
            .trace_turn(&TurnId::new("turn-b"))
            .expect("lookup")
            .is_some()
    );
}

#[test]
fn forget_refuses_open_turns_and_requires_reason_and_confirmation() {
    let workspace = TempDir::new("forget-refusals");
    let database = workspace.path.join("events.db");
    let config = write_config(&workspace.path);
    {
        let mut store = EventStore::open(&database).expect("store should open");
        seed_open_turn(&mut store, "turn-open", "session-open", 1_000);
    }

    let missing_reason = run_cli(
        &workspace.path,
        &config,
        &["trace", "forget", "--turn", "turn-open", "--yes"],
    );
    assert!(!missing_reason.status.success());

    let no_yes = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "forget",
            "--turn",
            "turn-open",
            "--reason",
            "privacy",
        ],
    );
    assert!(!no_yes.status.success());
    assert!(
        String::from_utf8_lossy(&no_yes.stderr).contains("without `--yes`"),
        "stderr: {}",
        String::from_utf8_lossy(&no_yes.stderr)
    );

    let open = run_cli(
        &workspace.path,
        &config,
        &[
            "trace",
            "forget",
            "--turn",
            "turn-open",
            "--reason",
            "privacy",
            "--yes",
        ],
    );
    assert!(!open.status.success());
    assert!(
        String::from_utf8_lossy(&open.stderr).contains("not closed"),
        "stderr: {}",
        String::from_utf8_lossy(&open.stderr)
    );
    let store = EventStore::open(&database).expect("store should reopen");
    assert!(
        store
            .trace_turn(&TurnId::new("turn-open"))
            .expect("lookup")
            .is_some()
    );
}
