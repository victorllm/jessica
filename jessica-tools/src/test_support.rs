//! Shared helpers for native-tool behavior tests.

use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::command::{CommandError, CommandOutput, CommandRequest, CommandRunner, CommandStream};

/// Temporary directory removed when the test ends.
pub(crate) struct TempDir {
    path: PathBuf,
}

impl TempDir {
    /// Creates a unique directory and stores its canonical path.
    pub(crate) fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-tools-{label}-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("the clock must be after the epoch")
                .as_nanos(),
            unique
        ));
        std::fs::create_dir_all(&path).expect("temporary directory must be creatable");
        let path = std::fs::canonicalize(&path).expect("temporary directory must resolve");
        Self { path }
    }

    /// Returns the canonical path.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Returns a successful exit status for `code`.
pub(crate) fn exit_status(code: i32) -> ExitStatus {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        ExitStatus::from_raw(code << 8)
    }
    #[cfg(not(unix))]
    {
        std::process::Command::new(if code == 0 { "true" } else { "false" })
            .status()
            .expect("test helper command must run")
    }
}

/// Builds one captured stream.
pub(crate) fn stream(bytes: &[u8]) -> CommandStream {
    CommandStream {
        bytes: bytes.to_vec(),
        truncated: false,
        total_bytes: bytes.len() as u64,
    }
}

/// A runner that records every request and repeats one canned output.
pub(crate) struct RecordingRunner {
    responses: Mutex<Vec<CommandOutput>>,
    requests: Mutex<Vec<CommandRequest>>,
}

impl RecordingRunner {
    /// Builds a runner that returns `output` for every call.
    pub(crate) fn repeating(output: CommandOutput) -> Self {
        Self {
            responses: Mutex::new(vec![output]),
            requests: Mutex::new(Vec::new()),
        }
    }

    /// Returns every request observed so far.
    pub(crate) fn requests(&self) -> Vec<CommandRequest> {
        self.requests
            .lock()
            .expect("request lock must not be poisoned")
            .clone()
    }
}

#[async_trait]
impl CommandRunner for RecordingRunner {
    async fn run(&self, request: CommandRequest) -> Result<CommandOutput, CommandError> {
        self.requests
            .lock()
            .expect("request lock must not be poisoned")
            .push(request);
        let responses = self
            .responses
            .lock()
            .expect("response lock must not be poisoned");
        let output = responses
            .first()
            .cloned()
            .expect("the runner must have a canned output");
        Ok(output)
    }
}

/// Test-only runner that executes a request with the host's real process API
/// while preserving the production request contract. Production paths always
/// use `jessica-harness`'s supervised runner instead.
pub(crate) struct ProcessRunner;

#[async_trait]
impl CommandRunner for ProcessRunner {
    async fn run(&self, request: CommandRequest) -> Result<CommandOutput, CommandError> {
        let mut command = tokio::process::Command::new(&request.program);
        command
            .args(&request.args)
            .current_dir(&request.cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .env_clear();
        for name in ["PATH", "HOME", "LANG", "TERM", "TMPDIR"]
            .into_iter()
            .map(str::to_owned)
            .chain(request.env_allowlist.iter().cloned())
        {
            if let Some(value) = std::env::var_os(&name) {
                command.env(name, value);
            }
        }
        let output = tokio::time::timeout(request.timeout, command.output())
            .await
            .map_err(|_| CommandError::Timeout {
                program: request.program.clone(),
                timeout_ms: u64::try_from(request.timeout.as_millis()).unwrap_or(u64::MAX),
            })?
            .map_err(|source| CommandError::Spawn {
                program: request.program.clone(),
                source,
            })?;
        let stdout = cap_stream(output.stdout, request.output_limit);
        let stderr = cap_stream(output.stderr, request.output_limit);
        Ok(CommandOutput {
            exit_code: output.status.code(),
            signal: signal_name(&output.status),
            status: output.status,
            merged: false,
            stdout,
            stderr,
        })
    }
}

fn cap_stream(bytes: Vec<u8>, limit: usize) -> CommandStream {
    let total_bytes = bytes.len() as u64;
    if bytes.len() <= limit {
        CommandStream {
            bytes,
            truncated: false,
            total_bytes,
        }
    } else {
        CommandStream {
            bytes: bytes[..limit].to_vec(),
            truncated: true,
            total_bytes,
        }
    }
}

#[cfg(unix)]
fn signal_name(status: &ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;
    status.signal().map(|signal| signal.to_string())
}

#[cfg(not(unix))]
fn signal_name(_status: &ExitStatus) -> Option<String> {
    None
}
