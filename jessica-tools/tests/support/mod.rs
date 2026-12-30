//! Shared test-only command runner for bash-tool integration tests.

use std::process::Stdio;

use async_trait::async_trait;
use jessica_tools::{CommandError, CommandOutput, CommandRequest, CommandRunner, CommandStream};

/// Executes a request with the host process API for tests. Production paths
/// always use the host-supervised runner supplied by `jessica-app`.
pub(crate) struct TestProcessRunner;

#[async_trait]
impl CommandRunner for TestProcessRunner {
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
fn signal_name(status: &std::process::ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;
    status.signal().map(|signal| signal.to_string())
}

#[cfg(not(unix))]
fn signal_name(_status: &std::process::ExitStatus) -> Option<String> {
    None
}
