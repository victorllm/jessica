//! Bounded, environment-isolated command execution for host-side checks.
//!
//! Every supervised command starts with an empty environment and receives only
//! explicitly allowlisted variables. Credential-bearing names are filtered even
//! when a caller adds them, so provider keys and Jessica credentials never reach
//! a child process through inheritance.
//!
//! The whole lifecycle — spawn, pipe reads, and exit wait — runs under one
//! deadline. The default `process` policy preserves the compatibility behavior
//! and kills the direct child on drop. The explicit `isolated` policy adds a
//! fresh session/process group, `SIGTERM`→`SIGKILL` tree cleanup, rlimits, and
//! `no_new_privs` on Linux; unsupported platforms fail closed.

use std::path::PathBuf;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};

use jessica_observability::metrics::{Counter, Histogram, MetricsRegistry};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};

use crate::isolation::{
    self, IsolationBackend, IsolationPolicy, IsolationUnavailable, TERMINATION_GRACE, preflight_for,
};

/// Environment variable names passed to supervised commands by default.
///
/// These variables are needed by ordinary command-line programs and do not
/// carry credentials. Configuration may add names but cannot remove these.
pub const DEFAULT_ENV_ALLOWLIST: &[&str] = &["PATH", "HOME", "LANG", "TERM", "TMPDIR"];

/// Default wall-clock deadline for one supervised command.
pub const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// Default capture limit for each output stream, in bytes.
pub const DEFAULT_OUTPUT_LIMIT: usize = 64 * 1024;

/// Environment-variable prefixes whose values are never inherited.
///
/// The prefixes cover provider credentials, Jessica's own configuration, cloud
/// credentials, source-control tokens, SSH agent sockets, and dynamic-linker
/// injection variables.
const SENSITIVE_ENV_PREFIXES: &[&str] = &[
    "OPENAI_",
    "ANTHROPIC_",
    "JESSICA_",
    "AWS_",
    "AZURE_",
    "GOOGLE_",
    "GCP_",
    "GITHUB_",
    "GH_",
    "GITLAB_",
    "SLACK_",
    "SSH_",
    "LD_",
    "DYLD_",
];

/// Environment-variable name fragments that mark a value as credential-bearing.
const SENSITIVE_ENV_MARKERS: &[&str] = &[
    "KEY",
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
];

/// Exact environment-variable names that can change command execution.
const SENSITIVE_ENV_NAMES: &[&str] = &["BASH_ENV", "ENV", "PROMPT_COMMAND"];

/// Returns whether `name` is a syntactically usable environment variable name.
///
/// A usable name is non-empty, contains no whitespace, and contains none of
/// `=`, NUL, `*`, or `?`. The wildcard characters are rejected so an allowlist
/// cannot accidentally request a whole prefix.
pub fn is_valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && !name.chars().any(|character| {
            character.is_whitespace() || matches!(character, '=' | '\0' | '*' | '?')
        })
}

/// Returns whether `name` never may be inherited by a supervised command.
///
/// Credential detection is intentionally conservative: a false positive only
/// withholds a variable, while a false negative could leak a secret. Callers
/// may not override this with configuration.
pub fn is_sensitive_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    SENSITIVE_ENV_NAMES.contains(&upper.as_str())
        || SENSITIVE_ENV_PREFIXES
            .iter()
            .any(|prefix| upper.starts_with(prefix))
        || SENSITIVE_ENV_MARKERS
            .iter()
            .any(|marker| upper.contains(marker))
}

/// Returns the effective allowlist: built-in defaults followed by configured
/// extensions, with duplicates removed.
///
/// Order is deterministic: defaults keep their declaration order and extensions
/// keep configuration order. Sensitive names are not filtered here so callers
/// can validate and reject them; [`run_supervised`] filters them again as a
/// defense-in-depth measure.
pub fn effective_env_allowlist(extensions: &[String]) -> Vec<String> {
    let mut names: Vec<String> = DEFAULT_ENV_ALLOWLIST
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    for name in extensions {
        if !names.iter().any(|existing| existing == name) {
            names.push(name.clone());
        }
    }
    names
}

/// One command to run under supervision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    /// Program to execute directly, without a shell.
    pub program: String,
    /// Program arguments in order.
    pub args: Vec<String>,
    /// Working directory. When absent, the process current directory is used.
    pub current_dir: Option<PathBuf>,
    /// Additional environment names on top of [`DEFAULT_ENV_ALLOWLIST`].
    pub env_allowlist: Vec<String>,
    /// Maximum captured bytes per output stream.
    pub output_limit: usize,
}

impl CommandSpec {
    /// Creates a command with the default output limit and no environment
    /// extensions.
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            current_dir: None,
            env_allowlist: Vec::new(),
            output_limit: DEFAULT_OUTPUT_LIMIT,
        }
    }

    /// Appends program arguments in iteration order.
    pub fn with_args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Sets the working directory.
    pub fn with_current_dir(mut self, directory: impl Into<PathBuf>) -> Self {
        self.current_dir = Some(directory.into());
        self
    }

    /// Adds environment names on top of the built-in defaults.
    pub fn with_env_allowlist<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.env_allowlist.extend(names.into_iter().map(Into::into));
        self
    }

    /// Sets the per-stream capture limit.
    pub fn with_output_limit(mut self, limit: usize) -> Self {
        self.output_limit = limit;
        self
    }
}

/// One captured output stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedStream {
    /// Retained bytes, at most the configured limit.
    pub bytes: Vec<u8>,
    /// Whether any bytes were discarded.
    pub truncated: bool,
    /// Total bytes the stream produced, including discarded bytes.
    pub total_bytes: u64,
}

/// A supervised command that ran to completion.
///
/// A non-zero [`status`](Self::status) means the command executed but failed;
/// it is not a supervisor error.
#[derive(Debug, Clone)]
pub struct SupervisedOutput {
    /// Exit status of the command.
    pub status: ExitStatus,
    /// Captured standard output.
    pub stdout: CapturedStream,
    /// Captured standard error.
    pub stderr: CapturedStream,
}

/// A failure to start, supervise, or collect a command.
///
/// Spawn failures, timeouts, pipe-read failures, and wait failures are distinct
/// from a non-zero exit status, which is returned as a successful
/// [`SupervisedOutput`].
#[derive(Debug, Error)]
pub enum SupervisorError {
    /// The program could not be started.
    #[error("could not start `{program}`: {source}")]
    Spawn {
        /// Program that failed to start.
        program: String,
        /// Operating-system error.
        #[source]
        source: std::io::Error,
    },
    /// The command exceeded its deadline and was killed.
    #[error("command `{program}` timed out after {timeout_ms} ms")]
    Timeout {
        /// Program that timed out.
        program: String,
        /// Deadline that expired.
        timeout_ms: u64,
    },
    /// Reading a captured stream failed.
    #[error("could not read output from `{program}`: {source}")]
    Read {
        /// Program whose output failed.
        program: String,
        /// Operating-system error.
        #[source]
        source: std::io::Error,
    },
    /// Waiting for the command to exit failed.
    #[error("could not wait for `{program}`: {source}")]
    Wait {
        /// Program whose wait failed.
        program: String,
        /// Operating-system error.
        #[source]
        source: std::io::Error,
    },
    /// Requested OS isolation could not be enforced, so the command did not run.
    #[error(transparent)]
    IsolationUnavailable(#[from] IsolationUnavailable),
}

/// Metric handles for supervised command execution.
///
/// A no-op value is used when no registry is injected. Handles are atomics;
/// recording one command outcome does not allocate or take a lock.
#[derive(Debug, Clone, Default)]
pub struct CommandMetrics {
    /// Total supervised command attempts.
    runs: Counter,
    /// Attempts terminated by the wall-clock deadline.
    timeouts: Counter,
    /// End-to-end spawn/read/wait duration.
    duration: Histogram,
    /// Attempts rejected because requested isolation was unavailable.
    sandbox_denials: Counter,
}

impl CommandMetrics {
    /// Creates metric handles registered in `registry`.
    pub fn from_registry(registry: &MetricsRegistry) -> Self {
        Self {
            runs: registry.counter("jessica_command_runs_total", &[]),
            timeouts: registry.counter("jessica_command_timeouts_total", &[]),
            duration: registry.histogram("jessica_command_duration_ms", &[]),
            sandbox_denials: registry.counter("jessica_sandbox_denials_total", &[]),
        }
    }

    /// Records one command attempt.
    pub fn record(&self, elapsed: Duration, timed_out: bool) {
        self.runs.increment();
        if timed_out {
            self.timeouts.increment();
        }
        self.duration.observe_duration(elapsed);
    }

    /// Records one command rejected before execution by isolation preflight.
    pub fn record_denial(&self) {
        self.sandbox_denials.increment();
    }

    /// Records the outcome of a supervised command call.
    pub fn record_result<T>(&self, result: &Result<T, SupervisorError>, elapsed: Duration) {
        let timed_out = matches!(result, Err(SupervisorError::Timeout { .. }));
        let denied = matches!(result, Err(SupervisorError::IsolationUnavailable(_)));
        self.record(elapsed, timed_out);
        if denied {
            self.record_denial();
        }
    }
}

/// Runs `spec` under `timeout` with a cleared environment.
///
/// The deadline covers spawning, reading both pipes, and waiting for exit. On
/// timeout the child is dropped with `kill_on_drop` set, which terminates the
/// direct child. This compatibility entry point uses [`IsolationPolicy::process`];
/// callers that need OS isolation use [`run_supervised_with_policy`].
/// Arguments and environment values are never included in error messages.
pub async fn run_supervised(
    spec: &CommandSpec,
    timeout: Duration,
) -> Result<SupervisedOutput, SupervisorError> {
    run_supervised_with_policy(spec, timeout, &IsolationPolicy::process()).await
}

/// Runs `spec` under `timeout` with an explicit isolation policy.
///
/// The policy is preflighted before spawning and again enforced in the child.
/// When `isolated` is requested and the host cannot enforce it, the command is
/// not started and [`SupervisorError::IsolationUnavailable`] is returned; it
/// never silently falls back to `process`. Logs include the effective mode,
/// deadline, and failure kind, but never command arguments or environment
/// values.
pub async fn run_supervised_with_policy(
    spec: &CommandSpec,
    timeout: Duration,
    policy: &IsolationPolicy,
) -> Result<SupervisedOutput, SupervisorError> {
    run_supervised_with_backend(spec, timeout, policy, IsolationBackend::current()).await
}

/// Runs with an explicit compiled-in backend so tests can prove fail-closed
/// behavior without spawning an unsupported host process.
async fn run_supervised_with_backend(
    spec: &CommandSpec,
    timeout: Duration,
    policy: &IsolationPolicy,
    backend: IsolationBackend,
) -> Result<SupervisedOutput, SupervisorError> {
    let started = Instant::now();
    let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
    tracing::debug!(
        isolation_mode = %policy.mode,
        timeout_ms,
        "starting supervised command"
    );
    if let Err(error) = preflight_for(policy, backend) {
        tracing::warn!(
            isolation_mode = %policy.mode,
            error_kind = "isolation_unavailable",
            reason = %error.reason,
            "refusing to run command because isolation is unavailable"
        );
        return Err(SupervisorError::IsolationUnavailable(error));
    }

    let result = run_with_timeout(spec, timeout, started, policy).await;
    match &result {
        Err(SupervisorError::Timeout { timeout_ms, .. }) => tracing::warn!(
            isolation_mode = %policy.mode,
            timeout_ms,
            error_kind = "timeout",
            "supervised command timed out"
        ),
        Err(SupervisorError::IsolationUnavailable(error)) => tracing::warn!(
            isolation_mode = %policy.mode,
            error_kind = "isolation_unavailable",
            reason = %error.reason,
            "command isolation could not be applied"
        ),
        _ => {}
    }
    result
}

/// Spawns the command, drains both pipes, waits for exit, and cleans the
/// process tree according to `policy`.
async fn run_with_timeout(
    spec: &CommandSpec,
    timeout: Duration,
    started: Instant,
    policy: &IsolationPolicy,
) -> Result<SupervisedOutput, SupervisorError> {
    let mut command = Command::new(&spec.program);
    command
        .args(&spec.args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear();
    apply_environment(&mut command, &spec.env_allowlist);
    if let Some(directory) = &spec.current_dir {
        command.current_dir(directory);
    }
    let mut prepared = if policy.is_isolated() {
        let policy_for_prepare = policy.clone();
        let working_dir = spec.current_dir.clone();
        let mode = policy.mode;
        let prepared = tokio::task::spawn_blocking(move || {
            isolation::prepare_command(&policy_for_prepare, working_dir.as_deref())
        })
        .await
        .map_err(|source| {
            SupervisorError::IsolationUnavailable(IsolationUnavailable {
                mode,
                reason: format!("isolation preparation task failed: {source}"),
            })
        })?
        .map_err(|source| match source.kind() {
            std::io::ErrorKind::NotFound => SupervisorError::Spawn {
                program: spec.program.clone(),
                source,
            },
            _ => SupervisorError::IsolationUnavailable(IsolationUnavailable {
                mode,
                reason: format!("could not prepare command isolation: {source}"),
            }),
        })?;
        Some(prepared)
    } else {
        None
    };
    if let Some(prepared) = &prepared
        && let Some(temp_dir) = prepared.temp_dir()
    {
        command.env("TMPDIR", temp_dir);
    }
    isolation::configure_command(&mut command, policy, prepared.as_ref()).map_err(|source| {
        if policy.is_isolated() && isolation::is_isolation_setup_error(&source) {
            SupervisorError::IsolationUnavailable(IsolationUnavailable {
                mode: policy.mode,
                reason: format!("could not configure isolation before exec: {source}"),
            })
        } else {
            SupervisorError::Spawn {
                program: spec.program.clone(),
                source,
            }
        }
    })?;

    let mut child = command.spawn().map_err(|source| {
        if policy.is_isolated() && isolation::is_isolation_setup_error(&source) {
            SupervisorError::IsolationUnavailable(IsolationUnavailable {
                mode: policy.mode,
                reason: format!("could not apply isolation before exec: {source}"),
            })
        } else {
            SupervisorError::Spawn {
                program: spec.program.clone(),
                source,
            }
        }
    })?;
    if let Some(prepared) = prepared.as_mut() {
        prepared.close_ruleset();
    }
    let mut guard = ProcessTreeGuard::new(child.id(), policy.is_isolated());
    let stdout = child.stdout.take().ok_or_else(|| SupervisorError::Read {
        program: spec.program.clone(),
        source: std::io::Error::other("stdout pipe was not captured"),
    })?;
    let stderr = child.stderr.take().ok_or_else(|| SupervisorError::Read {
        program: spec.program.clone(),
        source: std::io::Error::other("stderr pipe was not captured"),
    })?;

    let remaining = timeout.saturating_sub(started.elapsed());
    let completed = {
        let capture = async {
            let (stdout, stderr) = tokio::join!(
                read_capped(stdout, spec.output_limit),
                read_capped(stderr, spec.output_limit),
            );
            // Always wait for the direct child so a pipe error cannot leave a
            // running child behind. The outer deadline still bounds the wait.
            let status = child.wait().await;
            let stdout = stdout.map_err(|source| SupervisorError::Read {
                program: spec.program.clone(),
                source,
            })?;
            let stderr = stderr.map_err(|source| SupervisorError::Read {
                program: spec.program.clone(),
                source,
            })?;
            let status = status.map_err(|source| SupervisorError::Wait {
                program: spec.program.clone(),
                source,
            })?;
            Ok(SupervisedOutput {
                status,
                stdout,
                stderr,
            })
        };
        tokio::select! {
            result = capture => Some(result),
            _ = tokio::time::sleep(remaining) => None,
        }
    };

    let outcome = match completed {
        Some(result) => {
            guard.cleanup_after_exit().await;
            guard.disarm();
            result
        }
        None => {
            let termination = guard.terminate(&mut child, &spec.program).await;
            guard.disarm();
            match termination {
                Ok(()) => Err(SupervisorError::Timeout {
                    program: spec.program.clone(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                }),
                Err(error) => Err(error),
            }
        }
    };
    if let Some(mut prepared) = prepared {
        prepared.cleanup().await;
    }
    outcome
}

/// Ensures isolated process groups are signalled even when the future is
/// dropped or cancelled. Timeout and normal completion paths disarm the guard
/// after running their asynchronous cleanup.
struct ProcessTreeGuard {
    pid: Option<u32>,
    isolated: bool,
}

impl ProcessTreeGuard {
    fn new(pid: Option<u32>, isolated: bool) -> Self {
        Self {
            pid: if isolated { pid } else { None },
            isolated,
        }
    }

    fn disarm(&mut self) {
        self.pid = None;
    }

    /// Removes descendants left in the group after the direct child exits.
    async fn cleanup_after_exit(&mut self) {
        let Some(pid) = self.pid else {
            return;
        };
        if !self.isolated || !isolation::process_group_exists(pid) {
            return;
        }
        isolation::terminate_process_group(pid);
        wait_for_group_exit(pid, TERMINATION_GRACE).await;
        if isolation::process_group_exists(pid) {
            isolation::kill_process_group(pid);
            wait_for_group_exit(pid, Duration::from_millis(250)).await;
        }
    }

    /// Stops the direct child and its process group after a deadline expiry.
    async fn terminate(&mut self, child: &mut Child, program: &str) -> Result<(), SupervisorError> {
        if !self.isolated {
            child.kill().await.map_err(|source| SupervisorError::Wait {
                program: program.to_owned(),
                source,
            })?;
            return Ok(());
        }
        let Some(pid) = self.pid else {
            child.kill().await.map_err(|source| SupervisorError::Wait {
                program: program.to_owned(),
                source,
            })?;
            return Ok(());
        };

        if isolation::process_group_exists(pid) {
            isolation::terminate_process_group(pid);
        }
        let grace_deadline = tokio::time::Instant::now() + TERMINATION_GRACE;
        let mut status = None;
        loop {
            if status.is_none() {
                status = child.try_wait().map_err(|source| SupervisorError::Wait {
                    program: program.to_owned(),
                    source,
                })?;
            }
            if status.is_some() && !isolation::process_group_exists(pid) {
                break;
            }
            if tokio::time::Instant::now() >= grace_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        if isolation::process_group_exists(pid) {
            isolation::kill_process_group(pid);
        }
        if status.is_none() {
            let _ = child.start_kill();
            child.wait().await.map_err(|source| SupervisorError::Wait {
                program: program.to_owned(),
                source,
            })?;
        }
        wait_for_group_exit(pid, Duration::from_millis(250)).await;
        Ok(())
    }
}

impl Drop for ProcessTreeGuard {
    fn drop(&mut self) {
        if self.isolated
            && let Some(pid) = self.pid
        {
            isolation::terminate_group_on_drop(pid, TERMINATION_GRACE);
        }
    }
}

/// Polls until the process group no longer exists or `timeout` expires.
async fn wait_for_group_exit(pid: u32, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while isolation::process_group_exists(pid) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Applies the effective allowlist to a command whose environment is empty.
fn apply_environment(command: &mut Command, extensions: &[String]) {
    for name in effective_env_allowlist(extensions) {
        if !is_valid_env_name(&name) || is_sensitive_env_name(&name) {
            continue;
        }
        if let Some(value) = std::env::var_os(&name) {
            command.env(name, value);
        }
    }
}

/// Reads `reader` to EOF, retaining at most `limit` bytes.
async fn read_capped<R>(mut reader: R, limit: usize) -> std::io::Result<CapturedStream>
where
    R: AsyncRead + Unpin,
{
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 8192];
    let mut truncated = false;
    let mut total_bytes = 0_u64;

    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        total_bytes = total_bytes.saturating_add(read as u64);
        if bytes.len() < limit {
            let remaining = limit - bytes.len();
            let take = read.min(remaining);
            bytes.extend_from_slice(&buffer[..take]);
            if take < read {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }

    Ok(CapturedStream {
        bytes,
        truncated,
        total_bytes,
    })
}

/// Caps `rendered` at `max_bytes`, appending a truncation notice that records
/// the retained and rendered byte counts.
///
/// The cut always lands on a UTF-8 boundary. When `max_bytes` is too small for
/// the notice itself, only as much of the notice as fits is returned.
pub fn cap_rendered_output(rendered: &str, max_bytes: usize) -> String {
    cap_rendered_output_with_total(rendered, max_bytes, rendered.len() as u64)
}

/// Caps `rendered` at `max_bytes` and records how many bytes the command
/// itself produced.
///
/// Use this when stream-level truncation may already have discarded bytes:
/// `source_total` is the sum of both streams' original sizes, so the notice
/// still reports the true command output size even when the per-stream
/// truncation notice is cut off.
pub fn cap_rendered_output_with_total(
    rendered: &str,
    max_bytes: usize,
    source_total: u64,
) -> String {
    if rendered.len() <= max_bytes {
        return rendered.to_owned();
    }

    let rendered_total = rendered.len();
    let mut kept = max_bytes;
    loop {
        let notice = truncation_notice(kept, rendered_total, source_total);
        if kept.saturating_add(notice.len()) <= max_bytes {
            let mut capped = String::with_capacity(kept + notice.len());
            capped.push_str(&rendered[..kept]);
            capped.push_str(&notice);
            return capped;
        }
        let next = floor_char_boundary(rendered, max_bytes.saturating_sub(notice.len()));
        if next == kept {
            let mut capped = String::with_capacity(max_bytes);
            capped.push_str(&rendered[..kept]);
            capped.push_str(&notice);
            let end = floor_char_boundary(&capped, max_bytes);
            return capped[..end].to_owned();
        }
        kept = next;
    }
}

/// Builds the truncation notice used by [`cap_rendered_output_with_total`].
fn truncation_notice(kept: usize, rendered_total: usize, source_total: u64) -> String {
    if source_total == rendered_total as u64 {
        format!("\n[output truncated: kept {kept} of {rendered_total} bytes]")
    } else {
        format!(
            "\n[output truncated: kept {kept} of {rendered_total} rendered bytes; command produced {source_total} bytes]"
        )
    }
}

/// Returns the largest index at or below `index` that is a UTF-8 boundary.
fn floor_char_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;
    use jessica_observability::metrics::MetricsRegistry;

    #[test]
    fn command_metrics_record_runs_timeouts_and_duration() {
        let registry = MetricsRegistry::new();
        let metrics = CommandMetrics::from_registry(&registry);
        metrics.record_result::<()>(&Ok(()), Duration::from_millis(5));
        metrics.record_result::<()>(
            &Err(SupervisorError::Timeout {
                program: "blocked".to_owned(),
                timeout_ms: 1,
            }),
            Duration::from_millis(20),
        );
        metrics.record_result::<()>(
            &Err(SupervisorError::IsolationUnavailable(
                IsolationUnavailable {
                    mode: crate::isolation::IsolationMode::Isolated,
                    reason: "unsupported".to_owned(),
                },
            )),
            Duration::from_millis(1),
        );

        let snapshot = registry.snapshot();
        let find = |name: &str| {
            snapshot
                .metrics
                .iter()
                .find(|metric| metric.name == name)
                .unwrap_or_else(|| panic!("missing `{name}` in {snapshot:?}"))
        };
        assert_eq!(find("jessica_command_runs_total").counter, Some(3));
        assert_eq!(find("jessica_command_timeouts_total").counter, Some(1));
        assert_eq!(find("jessica_sandbox_denials_total").counter, Some(1));
        let histogram = find("jessica_command_duration_ms")
            .histogram
            .as_ref()
            .expect("duration histogram");
        assert_eq!(histogram.count, 3);
        assert_eq!(histogram.sum_ms, 26);
    }

    #[tokio::test]
    async fn unsupported_backend_refuses_to_spawn_an_isolated_command() {
        let marker = std::env::temp_dir().join(format!(
            "jessica-unsupported-isolation-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&marker);
        let spec = CommandSpec::new("sh")
            .with_args([
                "-c".to_owned(),
                format!("printf ran > '{}'", marker.display()),
            ])
            .with_output_limit(1024);
        let policy = IsolationPolicy::isolated();

        let result = run_supervised_with_backend(
            &spec,
            Duration::from_secs(5),
            &policy,
            IsolationBackend::Unsupported,
        )
        .await;

        assert!(
            matches!(result, Err(SupervisorError::IsolationUnavailable(_))),
            "unsupported isolation must fail closed: {result:?}"
        );
        assert!(
            !marker.exists(),
            "the command must not be spawned when preflight fails"
        );
    }

    #[tokio::test]
    async fn process_mode_preserves_the_compatibility_path() {
        let spec = CommandSpec::new("sh")
            .with_args(["-c".to_owned(), "printf compatible".to_owned()])
            .with_output_limit(1024);
        let output =
            run_supervised_with_policy(&spec, Duration::from_secs(5), &IsolationPolicy::process())
                .await
                .expect("process mode must still run commands");
        assert!(output.status.success());
        assert_eq!(output.stdout.bytes, b"compatible");
    }
}
