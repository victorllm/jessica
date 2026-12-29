//! End-to-end acceptance for Task 13.2: a parent turn that is cancelled or
//! fails while a delegated child is still in flight must leave exactly one
//! parent-side `ChildSessionEnded` for every started child.
//!
//! Every scenario records a real trace through [`TurnJournal`] and the SQLite
//! [`EventRecorder`], then runs the compiled `jessica trace verify` command over
//! the stored evidence. The synthesized child terminal must satisfy the
//! verifier's bracket and count rules, while replaying the dropped child must
//! stay `unsupported`: the child recorded no terminal and must never be
//! reported as `ok`.
//!
//! The parent event sequences mirror the runtime boundary: a model round
//! requests `delegate_task`, the delegate call starts, the child starts before
//! the parent tool call finishes, and then the parent is cancelled (the tool
//! future is dropped without a result) or fails after the outer tool timeout
//! returned an error result and the next provider call failed.

#![allow(deprecated)]
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use jessica_core::trace::{TraceTurnMode, TurnId};
use jessica_core::types::{AgentEvent, Message, SessionEndReason, SessionId, ToolCall, ToolResult};
use jessica_engine::replay::{ReplayError, replay_session};
use jessica_engine::{EventRecorder, StoredSession, TurnJournal};
use jessica_memory::{EventStore, StoredTraceEvent};
use jessica_runtime::{
    CHILD_AGENT_SYSTEM_PROMPT, ParentCapabilities, RecordedEvent, child_session_hash, narrow_tools,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

/// Overall budget for one CLI child process.
const CLI_TIMEOUT: Duration = Duration::from_secs(30);
/// Provider tool-call id that triggered the delegation.
const DELEGATE_CALL: &str = "call_delegate";
/// Tool call id executed inside the delegated child.
const CHILD_CALL: &str = "child_call";
/// Task delegated to the child.
const TASK: &str = "summarize the note";
/// Parent session that owns the turn.
const PARENT_SESSION: &str = "parent-session";

/// Temporary directory removed when the test finishes.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "jessica-cli-child-closure-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("temporary directory should be created");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// One journal emission in a scenario's interleaved order.
enum Step {
    /// An event emitted by the parent agent.
    Parent(AgentEvent),
    /// An event observed inside the delegated child.
    Child(AgentEvent),
}

/// Parent bootstrap conversation.
fn bootstrap() -> Vec<Message> {
    vec![
        Message::system("system"),
        Message::user("delegate the work"),
    ]
}

/// Deterministic child session for the delegated task and tool request.
fn child_session() -> SessionId {
    let parent = ParentCapabilities::new(["read_file".to_owned()], ["read_file".to_owned()]);
    let narrowed = narrow_tools(&parent, &["read_file".to_owned()]).expect("child tools narrow");
    SessionId::new(child_session_hash(TASK, &narrowed))
}

/// Parent `delegate_task` call requesting the child subset.
fn delegate_call() -> ToolCall {
    ToolCall::new(
        DELEGATE_CALL,
        jessica_runtime::DELEGATE_TASK_TOOL_NAME,
        json!({"task": TASK, "tools": ["read_file"]}),
    )
}

/// Child bootstrap messages recorded as evidence.
fn child_bootstrap() -> Vec<Message> {
    vec![
        Message::system(CHILD_AGENT_SYSTEM_PROMPT),
        Message::user(TASK),
    ]
}

/// Parent rounds and delegate call that precede the child lifecycle.
fn delegate_round(child: &SessionId) -> Vec<Step> {
    vec![
        Step::Parent(AgentEvent::RoundStarted { round: 1 }),
        Step::Parent(AgentEvent::RoundFinished {
            round: 1,
            usage: None,
        }),
        Step::Parent(AgentEvent::ToolCallStarted {
            call: delegate_call(),
        }),
        Step::Parent(AgentEvent::ChildSessionStarted {
            child_session_id: child.clone(),
            call_id: DELEGATE_CALL.to_owned(),
        }),
    ]
}

/// Records one scenario through the production journal and closes the turn.
async fn record_turn(
    database: &Path,
    turn: &str,
    steps: &[Step],
    reason: SessionEndReason,
) -> SessionId {
    let recorder = EventRecorder::open(database.to_path_buf())
        .await
        .expect("recorder must open");
    let journal = TurnJournal::new(Some(Arc::new(recorder)), CancellationToken::new());
    let parent = SessionId::new(PARENT_SESSION);
    let child = child_session();
    let messages = bootstrap();

    journal
        .begin_turn(
            TurnId::new(turn),
            TraceTurnMode::Fresh,
            messages.clone(),
            parent.clone(),
        )
        .await
        .expect("turn must start");
    journal.begin_attempt(1, &parent).expect("attempt");
    journal
        .record_session_start(&parent, &messages)
        .await
        .expect("bootstrap must be recorded");

    let sink = journal.sink().expect("agent sink");
    let child_sink = journal.child_sink().expect("child sink");
    sink.emit(AgentEvent::SessionStarted {
        session_id: parent.clone(),
        messages,
    })
    .await
    .expect("parent session start");
    for step in steps {
        match step {
            Step::Parent(event) => sink.emit(event.clone()).await.expect("parent event"),
            Step::Child(event) => child_sink
                .emit(child.clone(), DELEGATE_CALL.to_owned(), event.clone())
                .await
                .expect("child event"),
        }
    }

    journal
        .finish_turn(reason)
        .await
        .expect("the synthesized closure must satisfy the open-child check");
    journal.shutdown();
    child
}

/// Reads one closed turn trace from the event store.
fn trace_entries(database: &Path, turn: &str) -> Vec<StoredTraceEvent> {
    let store = EventStore::open(database).expect("event store must open");
    let trace = store
        .trace_turn(&TurnId::new(turn))
        .expect("trace lookup must succeed")
        .expect("trace must exist");
    assert!(trace.closed(), "the turn must close");
    trace.events().to_vec()
}

/// Returns the parent-side `ChildSessionEnded` indices for `call_id`.
fn child_terminal_indices(entries: &[StoredTraceEvent], call_id: &str) -> Vec<usize> {
    entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| {
            entry.event().child_call_id().is_none()
                && matches!(
                    entry.event().legacy_agent_event(),
                    Some(AgentEvent::ChildSessionEnded {
                        call_id: recorded,
                        ..
                    }) if recorded == call_id
                )
        })
        .map(|(index, _)| index)
        .collect()
}

/// Asserts the bracket order and returns the parent-side terminal event.
fn assert_bracket_closure(entries: &[StoredTraceEvent], child: &SessionId) -> AgentEvent {
    let terminals = child_terminal_indices(entries, DELEGATE_CALL);
    assert_eq!(
        terminals.len(),
        1,
        "every started child must close exactly once: {terminals:?}"
    );
    let end_index = terminals[0];
    let start_index = entries
        .iter()
        .position(|entry| {
            entry.event().child_call_id().is_none()
                && matches!(
                    entry.event().legacy_agent_event(),
                    Some(AgentEvent::ChildSessionStarted {
                        child_session_id,
                        call_id,
                    }) if &child_session_id == child && call_id == DELEGATE_CALL
                )
        })
        .expect("the parent must bracket the child start");
    let parent_end = entries
        .iter()
        .position(|entry| {
            entry.event().child_call_id().is_none()
                && matches!(
                    entry.event().legacy_agent_event(),
                    Some(AgentEvent::SessionEnded { .. })
                )
        })
        .expect("the parent terminal event must be recorded");
    assert!(
        start_index < end_index,
        "the child must close after it starts"
    );
    assert!(
        end_index < parent_end,
        "the synthesized child end must precede the parent end"
    );
    assert!(
        !entries[end_index + 1..]
            .iter()
            .any(|entry| entry.event().child_call_id().is_some()),
        "no child evidence may follow the synthesized closure"
    );

    let envelope = entries[end_index].event();
    assert_eq!(envelope.attempt, Some(1));
    assert_eq!(
        envelope.session_id.as_ref(),
        Some(&SessionId::new(PARENT_SESSION))
    );
    envelope
        .legacy_agent_event()
        .unwrap_or_else(|| panic!("the closure must be a parent-side event: {envelope:?}"))
}

/// Rebuilds the child session from its `ChildAgent` trace lane.
fn child_stored_session(entries: &[StoredTraceEvent]) -> StoredSession {
    let mut initial_messages = Vec::new();
    let mut events = Vec::new();
    for entry in entries {
        if entry.event().child_call_id() != Some(DELEGATE_CALL) {
            continue;
        }
        let Some(event) = entry.event().legacy_agent_event() else {
            continue;
        };
        if let AgentEvent::SessionStarted { messages, .. } = &event {
            initial_messages = messages.clone();
        }
        events.push(RecordedEvent::new(entry.seq(), event.clone()));
    }
    StoredSession {
        initial_messages,
        events,
    }
}

/// Asserts that the dropped child cannot be replayed as a successful session.
fn assert_child_replay_unsupported(
    runtime: &tokio::runtime::Runtime,
    child: &SessionId,
    entries: &[StoredTraceEvent],
) {
    let stored = child_stored_session(entries);
    let error = runtime
        .block_on(replay_session(child, &stored))
        .expect_err("a dropped child must not replay as a successful session");
    assert!(
        matches!(error, ReplayError::MissingSessionEnd),
        "child replay must stay unsupported, found: {error}"
    );
}

/// Writes the minimal configuration needed by offline trace commands.
fn write_config(path: &Path) {
    std::fs::write(path, "[events]\npath = \"events.sqlite\"\n")
        .expect("configuration must be written");
}

/// Runs one `jessica trace` subcommand without provider configuration.
fn run_trace_command(workspace: &Path, config: &Path, arguments: &[&str]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(workspace)
        .env_remove("JESSICA_PROVIDER")
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENAI_BASE_URL")
        .env_remove("OPENAI_MODEL")
        .arg("--config")
        .arg(config)
        .arg("trace")
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("CLI should start");

    let deadline = Instant::now() + CLI_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().expect("CLI status should be readable") {
            let mut output = child
                .wait_with_output()
                .expect("CLI output should be collected");
            output.status = status;
            return output;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("CLI exceeded {CLI_TIMEOUT:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Renders one failed command for an assertion message.
fn failure(output: &Output) -> String {
    format!(
        "status: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_cancelled_parent_during_a_child_model_round_closes_the_bracket() {
    let temp = TempDir::new("cancel-model-round");
    let database = temp.path.join("events.sqlite");
    let config = temp.path.join("harness.toml");
    write_config(&config);
    let turn = "turn-cancel-model-round";
    let child = child_session();

    let mut steps = delegate_round(&child);
    steps.extend([
        Step::Child(AgentEvent::SessionStarted {
            session_id: child.clone(),
            messages: child_bootstrap(),
        }),
        Step::Child(AgentEvent::RoundStarted { round: 1 }),
        Step::Child(AgentEvent::ModelDelta {
            text: "partial".to_owned(),
        }),
        // The parent is cancelled while the child model call is in flight.
        Step::Parent(AgentEvent::SessionEnded {
            session_id: SessionId::new(PARENT_SESSION),
            reason: SessionEndReason::Cancelled,
        }),
    ]);

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(record_turn(
        &database,
        turn,
        &steps,
        SessionEndReason::Cancelled,
    ));

    let entries = trace_entries(&database, turn);
    match assert_bracket_closure(&entries, &child) {
        AgentEvent::ChildSessionEnded {
            reason,
            rounds,
            tool_calls,
            tool_errors,
            ..
        } => {
            assert_eq!(reason, SessionEndReason::Cancelled);
            assert_eq!(
                (rounds, tool_calls, tool_errors),
                (0, 0, 0),
                "an interrupted model round has no finished evidence"
            );
        }
        other => panic!("expected the child terminal, found {other:?}"),
    }
    let store = EventStore::open(&database).expect("event store must open");
    assert!(
        store
            .events(&child)
            .expect("legacy events must be readable")
            .is_empty(),
        "child evidence must stay trace-only"
    );
    drop(store);
    assert_child_replay_unsupported(&runtime, &child, &entries);

    let verified = run_trace_command(&temp.path, &config, &["verify", "--turn", turn]);
    assert!(
        verified.status.success(),
        "the synthesized closure must verify: {}",
        failure(&verified)
    );
    let replayed = run_trace_command(&temp.path, &config, &["verify", "--turn", turn, "--replay"]);
    assert!(
        !replayed.status.success(),
        "a cancelled attempt must not be reported as replayable: {}",
        failure(&replayed)
    );
    let stderr = String::from_utf8_lossy(&replayed.stderr);
    assert!(
        stderr.contains("cannot be replay-verified") && stderr.contains("was cancelled"),
        "unexpected replay refusal: {stderr}"
    );
    assert!(
        String::from_utf8_lossy(&replayed.stdout).contains("replay: unsupported"),
        "the report must name replay as unsupported: {}",
        failure(&replayed)
    );
}

#[test]
fn a_cancelled_parent_during_child_tool_execution_counts_the_started_call() {
    let temp = TempDir::new("cancel-child-tool");
    let database = temp.path.join("events.sqlite");
    let config = temp.path.join("harness.toml");
    write_config(&config);
    let turn = "turn-cancel-child-tool";
    let child = child_session();

    let mut steps = delegate_round(&child);
    steps.extend([
        Step::Child(AgentEvent::SessionStarted {
            session_id: child.clone(),
            messages: child_bootstrap(),
        }),
        Step::Child(AgentEvent::RoundStarted { round: 1 }),
        Step::Child(AgentEvent::RoundFinished {
            round: 1,
            usage: None,
        }),
        Step::Child(AgentEvent::ToolCallStarted {
            call: ToolCall::new(CHILD_CALL, "read_file", json!({"path": "NOTE.txt"})),
        }),
        // The tool future is dropped with the cancellation: no result and no
        // child terminal event reach the journal.
        Step::Parent(AgentEvent::SessionEnded {
            session_id: SessionId::new(PARENT_SESSION),
            reason: SessionEndReason::Cancelled,
        }),
    ]);

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(record_turn(
        &database,
        turn,
        &steps,
        SessionEndReason::Cancelled,
    ));

    let entries = trace_entries(&database, turn);
    match assert_bracket_closure(&entries, &child) {
        AgentEvent::ChildSessionEnded {
            reason,
            rounds,
            tool_calls,
            tool_errors,
            ..
        } => {
            assert_eq!(reason, SessionEndReason::Cancelled);
            assert_eq!(
                (rounds, tool_calls, tool_errors),
                (1, 1, 0),
                "the finished round and the in-flight tool call are evidence"
            );
        }
        other => panic!("expected the child terminal, found {other:?}"),
    }
    assert_child_replay_unsupported(&runtime, &child, &entries);

    let verified = run_trace_command(&temp.path, &config, &["verify", "--turn", turn]);
    assert!(
        verified.status.success(),
        "the synthesized closure must verify: {}",
        failure(&verified)
    );
    let replayed = run_trace_command(&temp.path, &config, &["verify", "--turn", turn, "--replay"]);
    assert!(
        !replayed.status.success(),
        "a cancelled attempt must not be reported as replayable: {}",
        failure(&replayed)
    );
    assert!(
        String::from_utf8_lossy(&replayed.stdout).contains("replay: unsupported"),
        "the report must name replay as unsupported: {}",
        failure(&replayed)
    );
}

#[test]
fn a_failed_parent_after_a_dropped_child_closes_the_bracket() {
    let temp = TempDir::new("parent-provider-error");
    let database = temp.path.join("events.sqlite");
    let config = temp.path.join("harness.toml");
    write_config(&config);
    let turn = "turn-parent-provider-error";
    let child = child_session();

    let mut steps = delegate_round(&child);
    steps.extend([
        Step::Child(AgentEvent::SessionStarted {
            session_id: child.clone(),
            messages: child_bootstrap(),
        }),
        Step::Child(AgentEvent::RoundStarted { round: 1 }),
        Step::Child(AgentEvent::ModelDelta {
            text: "partial".to_owned(),
        }),
        // The outer parent tool timeout drops the delegate future, so the
        // child never emits a terminal event; the following provider call
        // then fails.
        Step::Parent(AgentEvent::ToolCallFinished {
            result: ToolResult::error(DELEGATE_CALL, "delegate_task timed out"),
        }),
        Step::Parent(AgentEvent::RoundStarted { round: 2 }),
        Step::Parent(AgentEvent::Error {
            message: "provider failed".to_owned(),
        }),
        Step::Parent(AgentEvent::SessionEnded {
            session_id: SessionId::new(PARENT_SESSION),
            reason: SessionEndReason::Error,
        }),
    ]);

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(record_turn(
        &database,
        turn,
        &steps,
        SessionEndReason::Error,
    ));

    let entries = trace_entries(&database, turn);
    match assert_bracket_closure(&entries, &child) {
        AgentEvent::ChildSessionEnded {
            reason,
            rounds,
            tool_calls,
            tool_errors,
            ..
        } => {
            assert_eq!(
                reason,
                SessionEndReason::Cancelled,
                "a dropped child has no recorded terminal; the journal must not pretend it errored"
            );
            assert_eq!(
                (rounds, tool_calls, tool_errors),
                (0, 0, 0),
                "an interrupted model round has no finished evidence"
            );
        }
        other => panic!("expected the child terminal, found {other:?}"),
    }
    assert_child_replay_unsupported(&runtime, &child, &entries);

    let verified = run_trace_command(&temp.path, &config, &["verify", "--turn", turn]);
    assert!(
        verified.status.success(),
        "the synthesized closure must verify: {}",
        failure(&verified)
    );
    let replayed = run_trace_command(&temp.path, &config, &["verify", "--turn", turn, "--replay"]);
    assert!(
        !replayed.status.success(),
        "a child outside the replayable subset must make the turn partial: {}",
        failure(&replayed)
    );
    let stdout = String::from_utf8_lossy(&replayed.stdout);
    assert!(
        stdout.contains("replay: partial"),
        "the parent attempt must replay while the child stays unsupported: {}",
        failure(&replayed)
    );
    assert!(
        stdout.contains(&format!(
            "child attempt=1 call={DELEGATE_CALL} session={child}: unsupported"
        )),
        "the report must name the unsupported child: {}",
        failure(&replayed)
    );
    let stderr = String::from_utf8_lossy(&replayed.stderr);
    assert!(
        stderr.contains("replay is partial"),
        "the CLI must report partial replay: {stderr}"
    );

    let json = run_trace_command(
        &temp.path,
        &config,
        &["verify", "--turn", turn, "--replay", "--json"],
    );
    assert!(
        !json.status.success(),
        "partial replay must exit non-zero: {}",
        failure(&json)
    );
    let report: serde_json::Value =
        serde_json::from_slice(&json.stdout).expect("the report must be JSON");
    let turn_report = &report["turns"][0];
    assert_eq!(turn_report["replay"]["status"], "partial");
    let children = turn_report["replay"]["children"]
        .as_array()
        .expect("partial replay must list child statuses");
    assert_eq!(children.len(), 1, "{children:?}");
    assert_eq!(children[0]["status"], "unsupported", "{children:?}");
    assert_eq!(children[0]["call_id"], DELEGATE_CALL, "{children:?}");
    assert_eq!(children[0]["session_id"], child.as_str(), "{children:?}");
}
