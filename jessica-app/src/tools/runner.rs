//! Adapter from `jessica-tools` command requests to the execution supervisor.
//!
//! `jessica-tools` cannot depend on `jessica-harness`, so command-backed native
//! tools accept a [`CommandRunner`]. This adapter is the production
//! implementation: it maps a tool request onto
//! [`jessica_harness::run_supervised_with_policy`], which clears the
//! environment, filters credential-bearing variables, enforces one deadline for
//! spawn/read/wait, caps both streams, and applies the configured isolation
//! policy. No shell is involved.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use jessica_harness::{
    CommandMetrics, CommandSpec, IsolationPolicy, SupervisorError, run_supervised_with_policy,
};
use jessica_tools::{CommandError, CommandOutput, CommandRequest, CommandRunner, CommandStream};

/// Runs native-tool command requests through the Phase 9.2 supervisor.
#[derive(Debug, Clone, Default)]
pub struct HarnessCommandRunner {
    /// Isolation policy applied to every request.
    isolation: IsolationPolicy,
}

impl HarnessCommandRunner {
    /// Creates a runner that applies `isolation` to every command.
    pub fn new(isolation: IsolationPolicy) -> Self {
        Self { isolation }
    }

    /// Returns the policy applied to commands.
    pub fn isolation_policy(&self) -> &IsolationPolicy {
        &self.isolation
    }
}

/// Decorates a [`CommandRunner`] with command execution metrics.
pub struct ObservedCommandRunner {
    /// Underlying runner.
    inner: Arc<dyn CommandRunner>,
    /// Metric handles updated after every call.
    metrics: CommandMetrics,
}

impl ObservedCommandRunner {
    /// Wraps `inner` and records each command attempt.
    pub fn new(inner: Arc<dyn CommandRunner>, metrics: CommandMetrics) -> Self {
        Self { inner, metrics }
    }
}

#[async_trait]
impl CommandRunner for ObservedCommandRunner {
    async fn run(&self, request: CommandRequest) -> Result<CommandOutput, CommandError> {
        let started = Instant::now();
        let result = self.inner.run(request).await;
        let timed_out = matches!(&result, Err(CommandError::Timeout { .. }));
        let denied = matches!(&result, Err(CommandError::IsolationUnavailable { .. }));
        self.metrics.record(started.elapsed(), timed_out);
        if denied {
            self.metrics.record_denial();
        }
        result
    }
}

#[async_trait]
impl CommandRunner for HarnessCommandRunner {
    async fn run(&self, request: CommandRequest) -> Result<CommandOutput, CommandError> {
        let spec = CommandSpec::new(request.program)
            .with_args(request.args)
            .with_current_dir(request.cwd)
            .with_env_allowlist(request.env_allowlist)
            .with_output_limit(request.output_limit);
        match run_supervised_with_policy(&spec, request.timeout, &self.isolation).await {
            Ok(output) => Ok(CommandOutput {
                exit_code: output.status.code(),
                signal: signal_name(&output.status),
                status: output.status,
                merged: false,
                stdout: convert_stream(output.stdout),
                stderr: convert_stream(output.stderr),
            }),
            Err(error) => Err(convert_error(error)),
        }
    }
}

/// Returns the terminating signal number when the platform exposes one.
#[cfg(unix)]
fn signal_name(status: &std::process::ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;
    status.signal().map(|signal| signal.to_string())
}

/// Returns no signal information on platforms without Unix signals.
#[cfg(not(unix))]
fn signal_name(status: &std::process::ExitStatus) -> Option<String> {
    let _ = status;
    None
}

/// Converts one captured supervisor stream.
fn convert_stream(stream: jessica_harness::CapturedStream) -> CommandStream {
    CommandStream {
        bytes: stream.bytes,
        truncated: stream.truncated,
        total_bytes: stream.total_bytes,
    }
}

/// Converts a supervisor failure without losing its structured variant.
fn convert_error(error: SupervisorError) -> CommandError {
    match error {
        SupervisorError::Spawn { program, source } => CommandError::Spawn { program, source },
        SupervisorError::Timeout {
            program,
            timeout_ms,
        } => CommandError::Timeout {
            program,
            timeout_ms,
        },
        SupervisorError::Read { program, source } => CommandError::Read { program, source },
        SupervisorError::Wait { program, source } => CommandError::Wait { program, source },
        SupervisorError::IsolationUnavailable(error) => CommandError::IsolationUnavailable {
            mode: error.mode.as_str().to_owned(),
            reason: error.reason,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use super::*;

    fn request(program: &str, args: &[&str], timeout: Duration) -> CommandRequest {
        CommandRequest {
            program: program.to_owned(),
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            cwd: std::env::current_dir().expect("current directory must be readable"),
            env_allowlist: Vec::new(),
            timeout,
            output_limit: 4096,
            call_id: None,
        }
    }

    #[tokio::test]
    async fn a_nonzero_exit_is_returned_as_a_completed_output() {
        let output = HarnessCommandRunner::default()
            .run(request(
                "sh",
                &["-c", "printf out; printf err >&2; exit 7"],
                Duration::from_secs(5),
            ))
            .await
            .expect("a non-zero exit is not a supervision error");

        assert_eq!(output.status.code(), Some(7));
        assert_eq!(output.stdout.bytes, b"out");
        assert_eq!(output.stderr.bytes, b"err");
        assert!(!output.stdout.truncated);
    }

    #[tokio::test]
    async fn literal_arguments_are_passed_without_shell_parsing() {
        let output = HarnessCommandRunner::default()
            .run(request(
                "printf",
                &["%s", "a b; $(echo injected) *"],
                Duration::from_secs(5),
            ))
            .await
            .expect("printf must run");

        assert_eq!(output.stdout.bytes, b"a b; $(echo injected) *");
    }

    #[tokio::test]
    async fn a_timeout_is_structured_and_names_the_program() {
        let error = HarnessCommandRunner::default()
            .run(request("sleep", &["5"], Duration::from_millis(50)))
            .await
            .expect_err("sleep must time out");

        assert!(
            matches!(&error, CommandError::Timeout { program, timeout_ms }
                if program == "sleep" && *timeout_ms == 50),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn a_missing_program_is_a_spawn_error() {
        let missing = format!("jessica-missing-{}", std::process::id());
        let error = HarnessCommandRunner::default()
            .run(request(&missing, &[], Duration::from_secs(5)))
            .await
            .expect_err("a missing program must fail");

        assert!(
            matches!(&error, CommandError::Spawn { program, .. } if program == &missing),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn a_missing_working_directory_is_a_spawn_error() {
        let mut request = request("true", &[], Duration::from_secs(5));
        request.cwd = PathBuf::from(format!(
            "/definitely-missing-jessica-{}",
            std::process::id()
        ));

        let error = HarnessCommandRunner::default()
            .run(request)
            .await
            .expect_err("a missing cwd must fail");

        assert!(
            matches!(error, CommandError::Spawn { .. }),
            "unexpected error: {error}"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn isolated_policy_is_applied_to_runner_commands() {
        let outside =
            std::env::temp_dir().join(format!("jessica-runner-outside-{}", std::process::id()));
        let _ = std::fs::remove_file(&outside);
        let runner = HarnessCommandRunner::new(IsolationPolicy::isolated().with_max_open_files(32));
        let command = format!(
            "test \"$(ulimit -n)\" = 32 && ! (printf x > '{}' 2>/dev/null) && printf isolated",
            outside.display()
        );
        let output = runner
            .run(request("sh", &["-c", &command], Duration::from_secs(5)))
            .await
            .expect("isolated runner must execute the command");

        assert_eq!(output.status.code(), Some(0));
        assert_eq!(output.stdout.bytes, b"isolated");
        assert!(
            !outside.exists(),
            "the isolated runner must deny writes outside the workspace"
        );
        assert_eq!(
            runner.isolation_policy().mode,
            jessica_harness::IsolationMode::Isolated
        );
    }
}

#[cfg(test)]
mod observed_metrics_tests {
    use std::time::Duration;

    use jessica_harness::CommandMetrics;
    use jessica_observability::metrics::MetricsRegistry;
    use jessica_tools::{CommandError, CommandOutput, CommandRequest, CommandRunner};

    use super::*;

    struct TimeoutRunner;

    #[async_trait]
    impl CommandRunner for TimeoutRunner {
        async fn run(&self, _request: CommandRequest) -> Result<CommandOutput, CommandError> {
            Err(CommandError::Timeout {
                program: "blocked".to_owned(),
                timeout_ms: 1,
            })
        }
    }

    struct DeniedRunner;

    #[async_trait]
    impl CommandRunner for DeniedRunner {
        async fn run(&self, _request: CommandRequest) -> Result<CommandOutput, CommandError> {
            Err(CommandError::IsolationUnavailable {
                mode: "isolated".to_owned(),
                reason: "unsupported".to_owned(),
            })
        }
    }

    fn request() -> CommandRequest {
        CommandRequest {
            program: "blocked".to_owned(),
            args: Vec::new(),
            cwd: std::env::current_dir().expect("current directory"),
            env_allowlist: Vec::new(),
            timeout: Duration::from_millis(1),
            output_limit: 1024,
            call_id: None,
        }
    }

    #[tokio::test]
    async fn observed_runner_records_timeout_metrics() {
        let registry = MetricsRegistry::new();
        let runner = ObservedCommandRunner::new(
            Arc::new(TimeoutRunner),
            CommandMetrics::from_registry(&registry),
        );
        let result = runner.run(request()).await;
        assert!(matches!(result, Err(CommandError::Timeout { .. })));

        let snapshot = registry.snapshot();
        let find = |name: &str| {
            snapshot
                .metrics
                .iter()
                .find(|metric| metric.name == name)
                .unwrap_or_else(|| panic!("missing `{name}` in {snapshot:?}"))
        };
        assert_eq!(find("jessica_command_runs_total").counter, Some(1));
        assert_eq!(find("jessica_command_timeouts_total").counter, Some(1));
        assert_eq!(
            find("jessica_command_duration_ms")
                .histogram
                .as_ref()
                .expect("duration histogram")
                .count,
            1
        );
    }

    #[tokio::test]
    async fn observed_runner_records_isolation_denial_metrics() {
        let registry = MetricsRegistry::new();
        let runner = ObservedCommandRunner::new(
            Arc::new(DeniedRunner),
            CommandMetrics::from_registry(&registry),
        );
        let result = runner.run(request()).await;
        assert!(matches!(
            result,
            Err(CommandError::IsolationUnavailable { .. })
        ));

        let snapshot = registry.snapshot();
        let denials = snapshot
            .metrics
            .iter()
            .find(|metric| metric.name == "jessica_sandbox_denials_total")
            .unwrap_or_else(|| panic!("missing denial metric in {snapshot:?}"));
        assert_eq!(denials.counter, Some(1));
    }
}
