//! `bash` tool with a wall-clock timeout and bounded output.
//!
//! Execution always goes through an injected [`CommandRunner`]. The tool never
//! spawns `bash` directly, so the host supervisor remains the single place that
//! applies environment, deadline, output, and OS-isolation policy.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jessica_core::tool::{Tool, ToolSchema};
use jessica_core::types::{ToolCall, ToolResult};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::command::{CommandError, CommandOutput as RunnerOutput, CommandRequest, CommandRunner};
use crate::{failure, success};

/// Default wall-clock timeout for one command.
pub const DEFAULT_BASH_TIMEOUT: Duration = Duration::from_secs(10);
/// Default cap for each captured stream.
const DEFAULT_OUTPUT_LIMIT: usize = 64 * 1024;

/// Runs bash commands with a hard timeout and bounded stdout/stderr capture.
///
/// The tool has no enable gate of its own: the host decides whether to expose
/// it. The CLI hides it unless `tools.bash.enabled` is explicitly true.
///
/// The host supplies a [`CommandRunner`] that owns environment clearing,
/// credential filtering, the wall-clock deadline, process-group cleanup,
/// rlimits, and OS isolation. A command that exits non-zero is reported as a
/// failed [`ToolResult`] whose content still contains the captured output.
/// Output beyond the per-stream limit is discarded and marked with a
/// truncation notice; the rendered result can additionally be capped at a
/// total byte limit so it never trips the harness result-size guard.
pub struct BashTool {
    timeout: Duration,
    output_limit: usize,
    content_limit: Option<usize>,
    env_allowlist: Vec<String>,
    current_dir: Option<PathBuf>,
    runner: Option<Arc<dyn CommandRunner>>,
}

impl BashTool {
    /// Creates a tool with a 10-second timeout, a 64 KiB per-stream limit, and
    /// a 64 KiB rendered-content limit.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a tool with explicit per-stream limits.
    ///
    /// `output_limit` applies separately to stdout and stderr. A zero limit
    /// keeps no output while still draining the pipes. The rendered result is
    /// not additionally capped; use [`BashTool::with_content_limit`] for that.
    pub fn with_limits(timeout: Duration, output_limit: usize) -> Self {
        Self {
            timeout,
            output_limit,
            content_limit: None,
            env_allowlist: Vec::new(),
            current_dir: None,
            runner: None,
        }
    }

    /// Caps the rendered result at `limit` bytes after truncation notices are
    /// added.
    ///
    /// The cut lands on a UTF-8 boundary and the retained result records the
    /// original byte count. This is the limit that keeps a bash result within
    /// `budget.max_result_bytes`.
    pub fn with_content_limit(mut self, limit: usize) -> Self {
        self.content_limit = Some(limit);
        self
    }

    /// Adds environment variable names on top of the built-in defaults.
    ///
    /// Credential-bearing names are always filtered, even when listed here.
    pub fn with_env_allowlist<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.env_allowlist.extend(names.into_iter().map(Into::into));
        self
    }

    /// Sets the directory in which commands are spawned.
    ///
    /// This is additive: a tool built by [`BashTool::new`] keeps using the
    /// process current directory when no directory is set. A path that does not
    /// exist is reported as a spawn failure when the command runs, not when the
    /// tool is built.
    pub fn with_current_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.current_dir = Some(dir.into());
        self
    }

    /// Injects the command runner used for execution.
    ///
    /// Execution fails closed when no runner is configured: `BashTool` never
    /// bypasses the host supervisor with a direct `spawn`.
    pub fn with_runner(mut self, runner: Arc<dyn CommandRunner>) -> Self {
        self.runner = Some(runner);
        self
    }
}

impl Default for BashTool {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_BASH_TIMEOUT,
            output_limit: DEFAULT_OUTPUT_LIMIT,
            content_limit: Some(DEFAULT_OUTPUT_LIMIT),
            env_allowlist: Vec::new(),
            current_dir: None,
            runner: None,
        }
    }
}

#[derive(Deserialize)]
struct BashArgs {
    command: String,
}

#[async_trait]
impl Tool for BashTool {
    fn name(&self) -> &str {
        "bash"
    }

    fn schema(&self) -> ToolSchema {
        json!({
            "type": "function",
            "function": {
                "name": "bash",
                "description": format!(
                    "Run a bash command in the current directory with a cleared environment. The command is killed after {} seconds; stdout and stderr are each capped at {} bytes{}.",
                    self.timeout.as_secs_f64(),
                    self.output_limit,
                    self.content_limit.map_or_else(String::new, |limit| format!(
                        " and the rendered result is capped at {limit} bytes"
                    ))
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": {
                            "type": "string",
                            "description": "Bash command to execute."
                        }
                    },
                    "required": ["command"]
                }
            }
        })
    }

    async fn execute(&self, args: Value) -> ToolResult {
        self.execute_with_id(args, None).await
    }

    async fn execute_with_call(&self, call: &ToolCall) -> ToolResult {
        self.execute_with_id(call.arguments.clone(), Some(call.id.clone()))
            .await
    }
}

impl BashTool {
    /// Executes one request, optionally carrying the originating call id.
    async fn execute_with_id(&self, args: Value, call_id: Option<String>) -> ToolResult {
        let args: BashArgs = match serde_json::from_value(args) {
            Ok(args) => args,
            Err(error) => return failure(format!("invalid bash arguments: {error}")),
        };

        match &self.runner {
            Some(runner) => self.run_with_runner(runner, &args.command, call_id).await,
            None => failure(
                "bash requires an injected CommandRunner; refusing to run without the execution supervisor",
            ),
        }
    }

    /// Runs through an injected [`CommandRunner`].
    async fn run_with_runner(
        &self,
        runner: &Arc<dyn CommandRunner>,
        command: &str,
        call_id: Option<String>,
    ) -> ToolResult {
        let cwd = match &self.current_dir {
            Some(dir) => dir.clone(),
            None => match std::env::current_dir() {
                Ok(dir) => dir,
                Err(error) => {
                    return failure(format!("failed to resolve the current directory: {error}"));
                }
            },
        };
        let request = CommandRequest {
            program: "bash".to_owned(),
            args: vec!["-c".to_owned(), command.to_owned()],
            cwd,
            env_allowlist: self.env_allowlist.clone(),
            timeout: self.timeout,
            output_limit: self.output_limit,
            call_id,
        };

        match runner.run(request).await {
            Err(CommandError::Timeout { .. }) => failure(format!(
                "command timed out after {} seconds",
                self.timeout.as_secs_f64()
            )),
            Err(error) => failure(format!("failed to run command: {error}")),
            Ok(output) => {
                let rendered = render_runner_output(&output);
                let rendered = match self.content_limit {
                    Some(limit) => {
                        let source_total = output
                            .stdout
                            .total_bytes
                            .saturating_add(output.stderr.total_bytes);
                        cap_content(&rendered, limit, source_total)
                    }
                    None => rendered,
                };
                if output.exit_code == Some(0) {
                    success(rendered)
                } else {
                    failure(rendered)
                }
            }
        }
    }
}

/// Renders a runner-produced result in the existing bash text shape.
fn render_runner_output(output: &RunnerOutput) -> String {
    let mut rendered = String::new();

    match output.exit_code {
        Some(code) => rendered.push_str(&format!("exit code: {code}\n")),
        None => match &output.signal {
            Some(signal) => {
                rendered.push_str(&format!("exit code: terminated by signal {signal}\n"))
            }
            None => rendered.push_str("exit code: terminated by signal\n"),
        },
    }

    rendered.push_str("stdout:\n");
    rendered.push_str(&String::from_utf8_lossy(&output.stdout.bytes));
    if output.stdout.truncated {
        rendered.push_str(&format!(
            "\n[stdout truncated at {} bytes: {} bytes total]",
            output.stdout.bytes.len(),
            output.stdout.total_bytes
        ));
    }
    if output.merged {
        rendered.push_str("\n[stdout and stderr merged by the execution backend]");
    }

    rendered.push_str("\nstderr:\n");
    rendered.push_str(&String::from_utf8_lossy(&output.stderr.bytes));
    if output.stderr.truncated {
        rendered.push_str(&format!(
            "\n[stderr truncated at {} bytes: {} bytes total]",
            output.stderr.bytes.len(),
            output.stderr.total_bytes
        ));
    }

    rendered
}

/// Caps a rendered result at `max_bytes` on a UTF-8 boundary.
///
/// `source_total` is the number of bytes the command produced before
/// per-stream truncation, so the notice still reports the true output size when
/// the per-stream notice itself is cut off. When the limit is too small for the
/// notice, only as much of the notice as fits is returned.
fn cap_content(rendered: &str, max_bytes: usize, source_total: u64) -> String {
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

/// Builds the truncation notice for a capped rendered result.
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

    use std::path::Path;
    use std::time::{SystemTime, UNIX_EPOCH};

    /// Temporary directory removed when the test ends.
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        /// Creates a unique directory and stores its canonical path.
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "jessica-bash-{label}-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("the clock must be after the epoch")
                    .as_nanos()
            ));
            std::fs::create_dir_all(&path).expect("temporary directory must be creatable");
            let path = std::fs::canonicalize(&path).expect("temporary directory must resolve");
            Self { path }
        }

        /// Returns the canonical path.
        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    #[tokio::test]
    async fn an_injected_runner_receives_bash_c_and_the_call_id() {
        use crate::test_support::{RecordingRunner, exit_status, stream};

        let temp = TempDir::new("injected-runner");
        let output = RunnerOutput {
            status: exit_status(0),
            exit_code: Some(0),
            signal: None,
            merged: false,
            stdout: stream(b"ok"),
            stderr: stream(b""),
        };
        let runner = Arc::new(RecordingRunner::repeating(output));
        let tool = BashTool::with_limits(Duration::from_secs(5), 4096)
            .with_current_dir(temp.path())
            .with_runner(Arc::clone(&runner) as Arc<dyn CommandRunner>);
        let call = ToolCall::new("call-bash", "bash", json!({"command": "printf ok"}));

        let result = tool.execute_with_call(&call).await;

        assert!(!result.is_error, "unexpected failure: {}", result.content);
        assert!(result.content.contains("ok"));
        let requests = runner.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].program, "bash");
        assert_eq!(requests[0].args, ["-c", "printf ok"]);
        assert_eq!(requests[0].cwd, temp.path());
        assert_eq!(requests[0].call_id.as_deref(), Some("call-bash"));
    }

    #[tokio::test]
    async fn an_explicit_current_directory_is_used_by_spawned_commands() {
        use crate::test_support::ProcessRunner;

        let temp = TempDir::new("explicit-cwd");
        std::fs::write(temp.path().join("marker.txt"), "inside")
            .expect("marker file must be writable");
        let tool = BashTool::with_limits(Duration::from_secs(10), 4096)
            .with_current_dir(temp.path())
            .with_runner(Arc::new(ProcessRunner));

        let result = tool
            .execute(json!({"command": "pwd -P && test -f marker.txt && echo marker-present"}))
            .await;

        assert!(!result.is_error, "unexpected failure: {}", result.content);
        assert!(
            result.content.contains("marker-present"),
            "the command must observe the configured directory: {}",
            result.content
        );
        assert!(
            result
                .content
                .contains(temp.path().to_str().expect("temp path must be UTF-8")),
            "pwd must report the configured directory: {}",
            result.content
        );
    }

    #[tokio::test]
    async fn an_unset_current_directory_keeps_inheriting_the_process_directory() {
        use crate::test_support::ProcessRunner;

        let expected =
            std::env::current_dir().expect("the process current directory must be readable");
        let expected = std::fs::canonicalize(expected).expect("current directory must resolve");
        let tool = BashTool::new().with_runner(Arc::new(ProcessRunner));

        let result = tool.execute(json!({"command": "pwd -P"})).await;

        assert!(!result.is_error, "unexpected failure: {}", result.content);
        assert!(
            result
                .content
                .contains(expected.to_str().expect("current path must be UTF-8")),
            "an unset directory must keep the original behavior: {}",
            result.content
        );
    }

    #[tokio::test]
    async fn a_missing_current_directory_is_reported_as_a_spawn_failure() {
        use crate::test_support::ProcessRunner;

        let missing = std::env::temp_dir().join(format!(
            "jessica-bash-missing-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("the clock must be after the epoch")
                .as_nanos()
        ));
        let tool = BashTool::new()
            .with_current_dir(&missing)
            .with_runner(Arc::new(ProcessRunner));

        let result = tool.execute(json!({"command": "true"})).await;

        assert!(result.is_error, "a missing cwd must fail the tool call");
        assert!(
            result.content.contains("failed to run command"),
            "the failure must surface the runner spawn error: {}",
            result.content
        );
    }

    #[tokio::test]
    async fn bash_without_a_runner_fails_closed_instead_of_spawning() {
        let temp = TempDir::new("no-runner");
        let marker = temp.path().join("marker.txt");
        let tool =
            BashTool::with_limits(Duration::from_secs(5), 4096).with_current_dir(temp.path());

        let result = tool
            .execute(json!({"command": format!("printf spawned > '{}'", marker.display())}))
            .await;

        assert!(result.is_error, "bash must require an injected runner");
        assert!(
            result.content.contains("CommandRunner"),
            "the failure must explain the missing supervisor: {}",
            result.content
        );
        assert!(
            !marker.exists(),
            "the tool must not fall back to a direct spawn"
        );
    }
}
