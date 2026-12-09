//! ACP client-terminal command backend.
//!
//! The backend implements [`CommandRunner`] by asking the ACP client to create
//! a terminal and run the command. The client owns the process, output, and
//! environment; Jessica only waits for the exit status, reads the bounded
//! output, and releases the terminal. ACP v1 has no stdin method, so commands
//! are non-interactive.

use std::collections::HashSet;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, PoisonError};

use agent_client_protocol::Client;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    CreateTerminalRequest, EnvVariable, KillTerminalRequest, ReleaseTerminalRequest,
    SessionId as AcpSessionId, SessionNotification, SessionUpdate, Terminal, TerminalExitStatus,
    TerminalId, TerminalOutputRequest, ToolCallContent, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, WaitForTerminalExitRequest,
};
use async_trait::async_trait;
use jessica_tools::{CommandError, CommandOutput, CommandRequest, CommandRunner, CommandStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::acp::WriterMessage;

/// Environment-variable names that must never be forwarded to a client
/// terminal by this backend.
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

/// Environment-variable prefixes whose values are never forwarded.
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

/// Tracks the terminals owned by one ACP session.
pub(crate) struct TerminalRegistry {
    /// Agent-to-client connection used to reclaim terminals.
    connection: ConnectionTo<Client>,
    /// ACP session that owns the terminals.
    session_id: AcpSessionId,
    /// Maximum concurrent terminals.
    max_terminals: usize,
    /// Terminals created by this session and not yet released.
    active: Mutex<HashSet<TerminalId>>,
}

impl TerminalRegistry {
    /// Creates a registry for one ACP session.
    pub(crate) fn new(
        connection: ConnectionTo<Client>,
        session_id: AcpSessionId,
        max_terminals: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection,
            session_id,
            max_terminals: max_terminals.max(1),
            active: Mutex::new(HashSet::new()),
        })
    }

    /// Registers a created terminal without exceeding the session bound.
    pub(crate) fn register(&self, terminal_id: &TerminalId) -> Result<(), CommandError> {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        if active.len() >= self.max_terminals {
            return Err(CommandError::Unavailable {
                message: format!(
                    "session terminal limit reached (maximum {})",
                    self.max_terminals
                ),
            });
        }
        active.insert(terminal_id.clone());
        Ok(())
    }

    /// Removes a terminal from the session registry.
    pub(crate) fn unregister(&self, terminal_id: &TerminalId) {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(terminal_id);
    }

    /// Kills and releases every terminal still owned by the session.
    pub(crate) async fn shutdown(&self) {
        let terminals: Vec<TerminalId> = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect();
        for terminal_id in terminals {
            let kill = KillTerminalRequest::new(self.session_id.clone(), terminal_id.clone());
            let _ = self.connection.send_request(kill).block_task().await;
            let release = ReleaseTerminalRequest::new(self.session_id.clone(), terminal_id.clone());
            let _ = self.connection.send_request(release).block_task().await;
            self.unregister(&terminal_id);
        }
    }

    /// Spawns a best-effort shutdown from a synchronous session path.
    pub(crate) fn spawn_shutdown(self: &Arc<Self>) {
        let registry = Arc::clone(self);
        tokio::spawn(async move { registry.shutdown().await });
    }
}

/// Runs command requests through the ACP client's `terminal/*` methods.
pub(crate) struct AcpTerminalCommandRunner {
    /// Agent-to-client connection used for terminal requests.
    connection: ConnectionTo<Client>,
    /// ACP session that owns the terminal.
    session_id: AcpSessionId,
    /// Cancellation token for the prompt using this backend.
    cancel: CancellationToken,
    /// FIFO writer used for terminal tool-call content.
    updates: mpsc::UnboundedSender<WriterMessage>,
    /// Session-owned terminal registry.
    registry: Arc<TerminalRegistry>,
}

impl AcpTerminalCommandRunner {
    /// Creates a runner bound to one ACP session and prompt.
    pub(crate) fn new(
        connection: ConnectionTo<Client>,
        session_id: AcpSessionId,
        cancel: CancellationToken,
        updates: mpsc::UnboundedSender<WriterMessage>,
        registry: Arc<TerminalRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection,
            session_id,
            cancel,
            updates,
            registry,
        })
    }

    /// Creates one terminal for `request`.
    async fn create_terminal(&self, request: &CommandRequest) -> Result<TerminalId, CommandError> {
        let mut create =
            CreateTerminalRequest::new(self.session_id.clone(), request.program.clone())
                .args(request.args.clone())
                .cwd(Some(request.cwd.clone()))
                .output_byte_limit(Some(
                    u64::try_from(request.output_limit).unwrap_or(u64::MAX),
                ));
        let env = environment(&request.env_allowlist);
        if !env.is_empty() {
            create = create.env(env);
        }
        let response = self
            .connection
            .send_request(create)
            .block_task()
            .await
            .map_err(remote_error)?;
        Ok(response.terminal_id)
    }

    /// Publishes the terminal reference on the originating tool call.
    fn publish_terminal(&self, call_id: &str, terminal_id: &TerminalId) {
        let fields = ToolCallUpdateFields::new()
            .status(ToolCallStatus::InProgress)
            .content(vec![ToolCallContent::Terminal(Terminal::new(
                terminal_id.clone(),
            ))]);
        let update = ToolCallUpdate::new(call_id.to_owned(), fields);
        let notification = SessionNotification::new(
            self.session_id.clone(),
            SessionUpdate::ToolCallUpdate(update),
        );
        let _ = self
            .updates
            .send(WriterMessage::Update(Box::new(notification)));
    }

    /// Reads the terminal's bounded output.
    async fn terminal_output(
        &self,
        terminal_id: &TerminalId,
    ) -> Result<(String, bool), CommandError> {
        let request = TerminalOutputRequest::new(self.session_id.clone(), terminal_id.clone());
        let response = self
            .connection
            .send_request(request)
            .block_task()
            .await
            .map_err(remote_error)?;
        Ok((response.output, response.truncated))
    }

    /// Waits for a terminal to exit, respecting the command deadline and
    /// prompt cancellation.
    async fn wait_for_exit(
        &self,
        terminal_id: &TerminalId,
        request: &CommandRequest,
    ) -> Result<TerminalExitStatus, CommandError> {
        let wait = WaitForTerminalExitRequest::new(self.session_id.clone(), terminal_id.clone());
        let sent = self.connection.send_request(wait);
        let waited = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                self.kill_and_release(terminal_id).await;
                return Err(CommandError::Remote {
                    message: "command cancelled".to_owned(),
                });
            }
            result = tokio::time::timeout(request.timeout, sent.block_task()) => result,
        };
        match waited {
            Err(_) => {
                self.kill_and_release(terminal_id).await;
                Err(CommandError::Timeout {
                    program: request.program.clone(),
                    timeout_ms: u64::try_from(request.timeout.as_millis()).unwrap_or(u64::MAX),
                })
            }
            Ok(Err(error)) => {
                self.release(terminal_id).await;
                Err(remote_error(error))
            }
            Ok(Ok(response)) => Ok(response.exit_status),
        }
    }

    /// Kills and releases one terminal, ignoring cleanup failures.
    async fn kill_and_release(&self, terminal_id: &TerminalId) {
        let kill = KillTerminalRequest::new(self.session_id.clone(), terminal_id.clone());
        let _ = self.connection.send_request(kill).block_task().await;
        self.release(terminal_id).await;
    }

    /// Releases one terminal, ignoring cleanup failures.
    async fn release(&self, terminal_id: &TerminalId) {
        let release = ReleaseTerminalRequest::new(self.session_id.clone(), terminal_id.clone());
        let _ = self.connection.send_request(release).block_task().await;
        self.registry.unregister(terminal_id);
    }
}

#[async_trait]
impl CommandRunner for AcpTerminalCommandRunner {
    async fn run(&self, request: CommandRequest) -> Result<CommandOutput, CommandError> {
        let terminal_id = self.create_terminal(&request).await?;
        if let Err(error) = self.registry.register(&terminal_id) {
            self.release(&terminal_id).await;
            return Err(error);
        }
        if let Some(call_id) = request.call_id.as_deref() {
            self.publish_terminal(call_id, &terminal_id);
        }

        let exit_status = self.wait_for_exit(&terminal_id, &request).await?;
        let (output, truncated) = match self.terminal_output(&terminal_id).await {
            Ok(output) => output,
            Err(error) => {
                self.release(&terminal_id).await;
                return Err(error);
            }
        };
        self.release(&terminal_id).await;

        let exit_code = exit_status
            .exit_code
            .and_then(|code| i32::try_from(code).ok());
        let signal = exit_status.signal.clone();
        let status = synthetic_status(exit_code, signal.as_deref());
        let bytes = output.into_bytes();
        let total_bytes = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        Ok(CommandOutput {
            status,
            exit_code,
            signal,
            merged: true,
            stdout: CommandStream {
                bytes,
                truncated,
                total_bytes,
            },
            stderr: CommandStream {
                bytes: Vec::new(),
                truncated: false,
                total_bytes: 0,
            },
        })
    }
}

/// Builds the explicit environment overlay from the local allowlist.
fn environment(names: &[String]) -> Vec<EnvVariable> {
    let mut variables = Vec::new();
    for name in names {
        if is_sensitive_env_name(name) {
            continue;
        }
        if let Ok(value) = std::env::var(name) {
            variables.push(EnvVariable::new(name.clone(), value));
        }
    }
    variables
}

/// Returns whether an environment name must not be forwarded.
fn is_sensitive_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    SENSITIVE_ENV_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
        || SENSITIVE_ENV_MARKERS
            .iter()
            .any(|marker| upper.contains(marker))
}

/// Maps an ACP request error to a content-free command error.
fn remote_error(error: agent_client_protocol::Error) -> CommandError {
    CommandError::Remote {
        message: format!("acp terminal request failed (code {})", error.code),
    }
}

/// Builds a local `ExitStatus` for a remote result.
fn synthetic_status(exit_code: Option<i32>, signal: Option<&str>) -> ExitStatus {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(code) = exit_code {
            return ExitStatus::from_raw(code << 8);
        }
        if let Some(signal) = signal
            && let Ok(number) = signal.parse::<i32>()
        {
            return ExitStatus::from_raw(number);
        }
        ExitStatus::from_raw(0)
    }
    #[cfg(not(unix))]
    {
        let success = exit_code == Some(0);
        std::process::Command::new(if success { "true" } else { "false" })
            .status()
            .unwrap_or_else(|_| std::process::ExitStatus::from_raw(0))
    }
}

/// Command runner used when `backend = "acp"` is configured but the client
/// did not advertise the terminal capability.
pub(crate) struct UnavailableCommandRunner;

#[async_trait]
impl CommandRunner for UnavailableCommandRunner {
    async fn run(&self, _request: CommandRequest) -> Result<CommandOutput, CommandError> {
        Err(CommandError::Unavailable {
            message: "the ACP client does not support terminal execution".to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sensitive_environment_names_are_not_forwarded() {
        for name in [
            "OPENAI_API_KEY",
            "ANTHROPIC_MODEL",
            "JESSICA_HOME",
            "AWS_SECRET_ACCESS_KEY",
            "GITHUB_TOKEN",
            "SSH_AUTH_SOCK",
        ] {
            assert!(
                is_sensitive_env_name(name),
                "`{name}` must not be forwarded to a client terminal"
            );
        }
        for name in ["PATH", "HOME", "LANG", "TERM", "TMPDIR"] {
            assert!(
                !is_sensitive_env_name(name),
                "`{name}` is part of the normal command environment"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn synthetic_status_preserves_a_normal_exit_code() {
        let status = synthetic_status(Some(7), None);
        assert_eq!(status.code(), Some(7));
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[test]
    fn synthetic_status_treats_zero_as_success() {
        let status = synthetic_status(Some(0), None);
        assert_eq!(status.code(), Some(0));
        assert!(status.success());
    }
}
