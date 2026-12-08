//! End-to-end tests for `jessica trace audit`.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_memory::EventStore;
use rusqlite::Connection;
use serde_json::Value;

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
            "jessica-trace-audit-e2e-{label}-{}-{nanos}-{id}",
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

fn config(temp: &TempDir) -> PathBuf {
    let config = temp.path.join("harness.toml");
    let events = temp.path.join("events.db");
    std::fs::write(
        &config,
        format!("[events]\npath = \"{}\"\n", events.display()),
    )
    .expect("config");
    config
}

fn run(config: &Path, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .expect("workspace"),
        )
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

#[test]
fn audit_reports_clean_and_orphan_stores_with_stable_exit_codes() {
    let temp = TempDir::new("clean");
    let config = config(&temp);
    EventStore::open(temp.path.join("events.db")).expect("event store");

    let clean = run(&config, &["trace", "audit", "--json"]);
    assert!(
        clean.status.success(),
        "{}",
        String::from_utf8_lossy(&clean.stderr)
    );
    let clean_report = report(&clean);
    assert_eq!(clean_report["summary"]["findings"], 0);
    assert!(
        clean_report["findings"]
            .as_array()
            .expect("findings")
            .is_empty()
    );

    let connection = Connection::open(temp.path.join("events.db")).expect("raw connection");
    connection
        .execute(
            "INSERT INTO trace_events \
             (turn_id, seq, schema_version, payload_kind, event_type, attempt, session_id, \
              payload_json, timestamp) \
             VALUES ('orphan-turn', 1, 4, 'agent', NULL, NULL, NULL, '{}', 1)",
            [],
        )
        .expect("orphan event");
    drop(connection);

    let dirty = run(&config, &["trace", "audit", "--json"]);
    assert!(!dirty.status.success());
    let dirty_report = report(&dirty);
    assert_eq!(dirty_report["summary"]["findings"], 2);
    let kinds = dirty_report["findings"]
        .as_array()
        .expect("findings")
        .iter()
        .map(|finding| finding["kind"].as_str().expect("kind"))
        .collect::<Vec<_>>();
    assert!(kinds.contains(&"orphan_event_turn"));
    assert!(kinds.contains(&"event_without_chain"));
    assert!(
        dirty_report["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .all(|finding| finding["turn_id"] == "orphan-turn")
    );

    let scoped = run(
        &config,
        &["trace", "audit", "--turn", "orphan-turn", "--json"],
    );
    assert!(!scoped.status.success());
    let scoped_report = report(&scoped);
    assert_eq!(scoped_report["scope"]["turn"], "orphan-turn");
    assert_eq!(scoped_report["summary"]["findings"], 2);
    assert!(
        scoped_report["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .all(|finding| finding["turn_id"] == "orphan-turn")
    );

    let missing = run(
        &config,
        &["trace", "audit", "--turn", "missing-turn", "--json"],
    );
    assert!(!missing.status.success());
    let missing_report = report(&missing);
    assert_eq!(missing_report["scope"]["turn"], "missing-turn");
    assert_eq!(missing_report["findings"][0]["kind"], "turn_not_found");
}
