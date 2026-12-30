//! Behaviour tests for the sensor pipeline and acceptance orchestration.

#![allow(deprecated)]
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jessica_core::acceptance::{AcceptanceCheck, AcceptanceContext, AcceptanceResult};
use jessica_core::events::{EventSink, EventSinkError};
use jessica_core::sensor::{Sensor, SensorContext, SensorResult};
use jessica_core::types::{AgentEvent, Message, Role, SessionEndReason, ToolCall, ToolResult};
use jessica_harness::{
    AcceptanceRunner, CommandMetrics, CommandSensor, Harness, IsolationPolicy, SensorPipeline,
    SessionAttempt,
};
use serde_json::json;
use tokio::sync::broadcast;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct MockSensor {
    name: &'static str,
    result: SensorResult,
    calls: AtomicU32,
}

impl MockSensor {
    fn new(name: &'static str, result: SensorResult) -> Self {
        Self {
            name,
            result,
            calls: AtomicU32::new(0),
        }
    }
}

#[async_trait]
impl Sensor for MockSensor {
    fn name(&self) -> &str {
        self.name
    }

    async fn observe(&self, _context: &SensorContext<'_>) -> SensorResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.result.clone()
    }
}

#[tokio::test]
async fn sensor_pipeline_passes_when_every_sensor_passes() {
    let first = std::sync::Arc::new(MockSensor::new("first", SensorResult::pass("first ok")));
    let second = std::sync::Arc::new(MockSensor::new("second", SensorResult::pass("second ok")));
    let pipeline = SensorPipeline::new(vec![
        std::sync::Arc::clone(&first) as std::sync::Arc<dyn Sensor>,
        std::sync::Arc::clone(&second) as std::sync::Arc<dyn Sensor>,
    ]);
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let report = pipeline
        .run(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(report.passed());
    assert_eq!(report.failures().count(), 0);
    let observations = report.observations();
    assert_eq!(observations.len(), 2);
    assert_eq!(observations[0].sensor, "first");
    assert_eq!(observations[0].result.output, "first ok");
    assert_eq!(observations[1].sensor, "second");
    assert_eq!(observations[1].result.output, "second ok");
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn harness_sensor_pipeline_reports_failures_and_still_runs_later_sensors() {
    let passing = std::sync::Arc::new(MockSensor::new("passing", SensorResult::pass("ok")));
    let failing = std::sync::Arc::new(MockSensor::new("failing", SensorResult::fail("bad state")));
    let harness = Harness::new(Vec::new()).with_sensors(vec![
        std::sync::Arc::clone(&passing) as std::sync::Arc<dyn Sensor>,
        std::sync::Arc::clone(&failing) as std::sync::Arc<dyn Sensor>,
    ]);
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let report = harness.run_sensors(&call, &result).await;

    assert!(!report.passed());
    let failures: Vec<_> = report.failures().collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].sensor, "failing");
    assert_eq!(failures[0].result.output, "bad state");
    assert_eq!(passing.calls.load(Ordering::SeqCst), 1);
    assert_eq!(failing.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn command_sensor_passes_on_zero_exit_and_reports_output() {
    let sensor = CommandSensor::new("echo", "sh").args(["-c", "printf hello"]);
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert_eq!(sensor.name(), "echo");
    assert!(observed.passed);
    assert!(observed.output.contains("stdout:"));
    assert!(observed.output.contains("hello"));
}

#[tokio::test]
async fn command_sensor_fails_on_nonzero_exit_and_reports_stderr() {
    let sensor = CommandSensor::new("failing", "sh").args(["-c", "printf boom >&2; exit 7"]);
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(!observed.passed);
    assert!(observed.output.contains("failed with"));
    assert!(observed.output.contains("stderr:"));
    assert!(observed.output.contains("boom"));
    assert!(observed.output.contains('7'));
}

#[tokio::test]
async fn command_sensor_reports_spawn_failure_without_panicking() {
    let sensor = CommandSensor::new("missing", "/definitely/not/a/jessica-command");
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(!observed.passed);
    assert!(observed.output.contains("could not start"));
    assert!(
        observed
            .output
            .contains("/definitely/not/a/jessica-command")
    );
}

#[tokio::test]
async fn a_hung_command_sensor_times_out_instead_of_blocking_the_pipeline() {
    let sensor = CommandSensor::new("slow", "sh")
        .args(["-c", "exec sleep 30"])
        .with_timeout(Duration::from_millis(100));
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");
    let started = Instant::now();

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(!observed.passed);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the sensor must return instead of hanging the turn"
    );
    assert!(
        observed.output.contains("timed out"),
        "the failure must name the timeout: {}",
        observed.output
    );
}

#[tokio::test]
async fn command_sensor_passes_only_the_environment_allowlist() {
    let extension = std::env::vars_os().find_map(|(name, _)| {
        let name = name.to_str()?.to_owned();
        let is_default = jessica_harness::DEFAULT_ENV_ALLOWLIST
            .iter()
            .any(|allowed| *allowed == name);
        (!is_default
            && jessica_harness::is_valid_env_name(&name)
            && !jessica_harness::is_sensitive_env_name(&name))
        .then_some(name)
    });
    let mut sensor = CommandSensor::new("environment", "env");
    if let Some(name) = &extension {
        sensor = sensor.with_env_allowlist([name.clone()]);
    }
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(observed.passed, "env must run: {}", observed.output);
    assert!(
        observed.output.contains("PATH="),
        "PATH is a default allowlist entry and must be present: {}",
        observed.output
    );
    if let Some(name) = extension {
        assert!(
            observed.output.contains(&format!("{name}=")),
            "configured extension `{name}` must be present: {}",
            observed.output
        );
    }
    for (name, _) in std::env::vars_os() {
        let Some(name) = name.to_str() else {
            continue;
        };
        if jessica_harness::is_sensitive_env_name(name) {
            assert!(
                !observed
                    .output
                    .lines()
                    .any(|line| line.starts_with(&format!("{name}="))),
                "sensitive variable `{name}` must never be inherited"
            );
        }
    }
}

#[tokio::test]
async fn command_sensor_output_is_capped_and_marked_truncated() {
    let sensor = CommandSensor::new("noisy", "sh")
        .args([
            "-c",
            "i=0; while [ $i -lt 200 ]; do printf 'abcdefghij'; i=$((i+1)); done",
        ])
        .with_output_limit(128);
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(observed.passed);
    assert!(
        observed.output.len() <= 128,
        "the rendered output must respect the cap: {} bytes",
        observed.output.len()
    );
    assert!(
        observed.output.contains("truncated"),
        "truncation must be observable: {}",
        observed.output
    );
    assert!(
        observed.output.contains("of "),
        "the notice must record the original size: {}",
        observed.output
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn command_sensor_applies_the_configured_isolation_policy() {
    let outside =
        std::env::temp_dir().join(format!("jessica-sensor-outside-{}", std::process::id()));
    let _ = std::fs::remove_file(&outside);
    let sensor = CommandSensor::new("isolated", "sh")
        .args([
            "-c",
            &format!(
                "test \"$(ulimit -n)\" = 32 && ! (printf x > '{}' 2>/dev/null)",
                outside.display()
            ),
        ])
        .with_isolation(IsolationPolicy::isolated().with_max_open_files(32));
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(
        observed.passed,
        "the isolated sensor command must observe the rlimit: {}",
        observed.output
    );
    assert!(
        !outside.exists(),
        "the isolated sensor must not write outside the workspace"
    );
}

#[tokio::test]
async fn command_sensor_fails_closed_and_records_denial_when_isolation_is_invalid() {
    let registry = jessica_observability::metrics::MetricsRegistry::new();
    let sensor = CommandSensor::new("denied", "sh")
        .args(["-c", "printf should-not-run"])
        .with_isolation(IsolationPolicy::isolated().with_max_open_files(0))
        .with_metrics(CommandMetrics::from_registry(&registry));
    let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
    let result = ToolResult::success("call-1", "ok");

    let observed = sensor
        .observe(&SensorContext {
            tool_call: &call,
            tool_result: &result,
        })
        .await;

    assert!(!observed.passed, "invalid isolation must fail the sensor");
    assert!(
        observed.output.contains("isolation"),
        "the failure must identify isolation: {}",
        observed.output
    );
    let snapshot = registry.snapshot();
    let denials = snapshot
        .metrics
        .iter()
        .find(|metric| metric.name == "jessica_sandbox_denials_total")
        .unwrap_or_else(|| panic!("missing denial metric in {snapshot:?}"));
    assert_eq!(denials.counter, Some(1));
}

struct ScriptedCheck {
    results: Mutex<VecDeque<AcceptanceResult>>,
    seen: Mutex<Vec<(Vec<Message>, String)>>,
}

impl ScriptedCheck {
    fn new(results: Vec<AcceptanceResult>) -> Self {
        Self {
            results: Mutex::new(results.into()),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> usize {
        lock(&self.seen).len()
    }

    fn seen(&self) -> Vec<(Vec<Message>, String)> {
        lock(&self.seen).clone()
    }
}

#[async_trait]
impl AcceptanceCheck for ScriptedCheck {
    fn name(&self) -> &str {
        "scripted"
    }

    async fn check(&self, context: &AcceptanceContext<'_>) -> AcceptanceResult {
        lock(&self.seen).push((context.messages.to_vec(), context.last_output.to_owned()));
        lock(&self.results)
            .pop_front()
            .unwrap_or_else(|| AcceptanceResult::fail("scripted check exhausted"))
    }
}

#[tokio::test]
async fn acceptance_passes_on_the_first_attempt_without_a_failure_event() {
    let (events, mut receiver) = broadcast::channel(8);
    let check = std::sync::Arc::new(ScriptedCheck::new(vec![AcceptanceResult::pass("accepted")]));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        2,
        events,
    );
    let inputs = Mutex::new(Vec::new());
    let attempts = AtomicU32::new(0);

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| {
            attempts.fetch_add(1, Ordering::SeqCst);
            lock(&inputs).push(messages.clone());
            async {
                SessionAttempt {
                    messages: vec![Message::user("fix it"), Message::assistant("done")],
                    last_output: "done".to_owned(),
                    reason: SessionEndReason::Completed,
                }
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.attempts, 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(check.calls(), 1);
    let seen = check.seen();
    assert_eq!(seen[0].1, "done");
    assert!(seen[0].0.iter().any(|message| message.content == "done"));
    assert_eq!(lock(&inputs).len(), 1);
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn acceptance_failure_injects_feedback_and_reenters_once() {
    let (events, mut receiver) = broadcast::channel(8);
    let check = std::sync::Arc::new(ScriptedCheck::new(vec![
        AcceptanceResult::fail("missing test"),
        AcceptanceResult::pass("accepted"),
    ]));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        2,
        events,
    );
    let inputs = Mutex::new(Vec::new());
    let attempts = AtomicU32::new(0);

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| {
            lock(&inputs).push(messages.clone());
            let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                let mut messages = messages;
                messages.push(Message::assistant(format!("attempt {attempt}")));
                SessionAttempt {
                    messages,
                    last_output: format!("attempt {attempt}"),
                    reason: SessionEndReason::Completed,
                }
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.attempts, 2);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(check.calls(), 2);

    let inputs = lock(&inputs);
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0], vec![Message::user("fix it")]);
    assert_eq!(inputs[1].len(), 3);
    assert_eq!(inputs[1][0], Message::user("fix it"));
    assert_eq!(inputs[1][1], Message::assistant("attempt 1"));
    assert_eq!(inputs[1][2].role, Role::User);
    assert_eq!(inputs[1][2].content, "missing test");
    drop(inputs);

    let seen = check.seen();
    assert_eq!(seen[0].1, "attempt 1");
    assert_eq!(seen[1].1, "attempt 2");

    match receiver.try_recv() {
        Ok(AgentEvent::AcceptanceFailed { attempt, feedback }) => {
            assert_eq!(attempt, 1);
            assert_eq!(feedback, "missing test");
        }
        other => panic!("expected one AcceptanceFailed event, got {other:?}"),
    }
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn acceptance_exhaustion_stops_after_max_retries_and_emits_every_failure() {
    let (events, mut receiver) = broadcast::channel(8);
    let check = std::sync::Arc::new(ScriptedCheck::new(vec![
        AcceptanceResult::fail("fail 1"),
        AcceptanceResult::fail("fail 2"),
        AcceptanceResult::fail("fail 3"),
    ]));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        2,
        events,
    );
    let inputs = Mutex::new(Vec::new());
    let attempts = AtomicU32::new(0);

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| {
            lock(&inputs).push(messages.clone());
            let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                let mut messages = messages;
                messages.push(Message::assistant(format!("attempt {attempt}")));
                SessionAttempt {
                    messages,
                    last_output: format!("attempt {attempt}"),
                    reason: SessionEndReason::Completed,
                }
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::AcceptanceFailed);
    assert_eq!(outcome.attempts, 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(check.calls(), 3);

    let inputs = lock(&inputs);
    assert_eq!(inputs.len(), 3);
    assert!(
        inputs[1]
            .iter()
            .any(|message| message.role == Role::User && message.content == "fail 1")
    );
    assert!(
        inputs[2]
            .iter()
            .any(|message| message.role == Role::User && message.content == "fail 2")
    );
    drop(inputs);

    let mut failures = Vec::new();
    loop {
        match receiver.try_recv() {
            Ok(AgentEvent::AcceptanceFailed { attempt, feedback }) => {
                failures.push((attempt, feedback));
            }
            Ok(other) => panic!("unexpected event {other:?}"),
            Err(broadcast::error::TryRecvError::Empty) => break,
            Err(broadcast::error::TryRecvError::Closed) => break,
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                panic!("receiver lagged by {skipped} events");
            }
        }
    }
    assert_eq!(
        failures,
        vec![
            (1, "fail 1".to_owned()),
            (2, "fail 2".to_owned()),
            (3, "fail 3".to_owned()),
        ]
    );
}

#[tokio::test]
async fn acceptance_is_skipped_when_the_attempt_does_not_complete() {
    let (events, mut receiver) = broadcast::channel(8);
    let check = std::sync::Arc::new(ScriptedCheck::new(Vec::new()));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        2,
        events,
    );

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| async move {
            SessionAttempt {
                messages,
                last_output: "cancelled".to_owned(),
                reason: SessionEndReason::Cancelled,
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::Cancelled);
    assert_eq!(outcome.attempts, 1);
    assert_eq!(check.calls(), 0);
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

/// Sink double that rejects every acceptance failure.
struct RejectingAcceptanceSink;

#[async_trait]
impl EventSink for RejectingAcceptanceSink {
    async fn emit(&self, _event: AgentEvent) -> Result<(), EventSinkError> {
        Err(EventSinkError::new("injected acceptance sink failure"))
    }
}

#[tokio::test]
async fn a_rejected_acceptance_failure_stops_without_retrying() {
    let (events, mut receiver) = broadcast::channel(8);
    let check = std::sync::Arc::new(ScriptedCheck::new(vec![AcceptanceResult::fail("bad")]));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        3,
        events,
    )
    .with_event_sink(std::sync::Arc::new(RejectingAcceptanceSink));
    let attempts = AtomicU32::new(0);

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                SessionAttempt {
                    messages,
                    last_output: "answer".to_owned(),
                    reason: SessionEndReason::Completed,
                }
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::Error);
    assert_eq!(outcome.attempts, 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(check.calls(), 1);
    assert!(
        matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ),
        "a rejected acceptance failure must not be broadcast"
    );
}

/// Sink double that verifies no acceptance failure has been broadcast yet.
struct BeforeBroadcastSink {
    observer: Mutex<broadcast::Receiver<AgentEvent>>,
    saw_broadcast: AtomicU32,
}

#[async_trait]
impl EventSink for BeforeBroadcastSink {
    async fn emit(&self, _event: AgentEvent) -> Result<(), EventSinkError> {
        if !matches!(
            lock(&self.observer).try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ) {
            self.saw_broadcast.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[tokio::test]
async fn an_acceptance_failure_reaches_the_sink_before_the_broadcast() {
    let (events, _receiver) = broadcast::channel(8);
    let sink = std::sync::Arc::new(BeforeBroadcastSink {
        observer: Mutex::new(events.subscribe()),
        saw_broadcast: AtomicU32::new(0),
    });
    let check = std::sync::Arc::new(ScriptedCheck::new(vec![AcceptanceResult::fail("bad")]));
    let runner = AcceptanceRunner::new(
        std::sync::Arc::clone(&check) as std::sync::Arc<dyn AcceptanceCheck>,
        0,
        events,
    )
    .with_event_sink(std::sync::Arc::clone(&sink) as std::sync::Arc<dyn EventSink>);

    let outcome = runner
        .run(vec![Message::user("fix it")], |messages| async move {
            SessionAttempt {
                messages,
                last_output: "answer".to_owned(),
                reason: SessionEndReason::Completed,
            }
        })
        .await;

    assert_eq!(outcome.reason, SessionEndReason::AcceptanceFailed);
    assert_eq!(sink.saw_broadcast.load(Ordering::SeqCst), 0);
}
