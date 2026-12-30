//! CLI-facing terminal renderer and interactive approval gate.
//!
//! These adapters live in the composition root so library crates never write
//! directly to stdout/stderr or prompt on stdin.

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jessica_app::approval::approval_request_input;
use jessica_app::governance::{ToolPermissionDecision, ToolPermissionGate};
use jessica_core::types::ToolCall;
use jessica_engine::PumpConsole;
use tokio::io::AsyncBufReadExt;

/// Terminal renderer preserving the original CLI output.
pub(crate) struct CliConsole;

impl PumpConsole for CliConsole {
    fn line(&self, text: &str) {
        println!("{text}");
    }

    fn inline(&self, text: &str) {
        print!("{text}");
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }

    fn diagnostic(&self, text: &str) {
        eprintln!("{text}");
    }
}

/// Interactive terminal gate for policy `ask` verdicts.
///
/// One-shot and REPL turns have no protocol client. If stdin is a terminal, the
/// CLI prompts for a one-time decision; otherwise no gate is installed and an
/// `ask` verdict fails closed. Legacy sensitive-tool approval retains its
/// pre-v2 behavior because this gate is installed only as the ask gate.
pub(crate) fn ask_gate(root: &Path) -> Option<Arc<dyn ToolPermissionGate>> {
    if !std::io::stdin().is_terminal() {
        return None;
    }
    Some(Arc::new(CliPermissionGate {
        root: root.to_path_buf(),
        timeout: Duration::from_secs(120),
    }))
}

/// Permission gate that prompts on stderr and reads one line from stdin.
struct CliPermissionGate {
    /// Workspace root used for the bounded approval summary.
    root: PathBuf,
    /// Maximum time to wait for an answer.
    timeout: Duration,
}

#[async_trait]
impl ToolPermissionGate for CliPermissionGate {
    async fn request_permission(&self, call: &ToolCall) -> ToolPermissionDecision {
        let summary = approval_request_input(&self.root, call).await;
        eprintln!(
            "[approval] tool `{}` requires approval for this execution",
            call.name
        );
        eprintln!("[approval] arguments: {summary}");
        eprintln!("[approval] allow once? [y/N]");

        let mut reader = tokio::io::BufReader::new(tokio::io::stdin());
        let mut answer = String::new();
        match tokio::time::timeout(self.timeout, reader.read_line(&mut answer)).await {
            Err(_) => ToolPermissionDecision::TimedOut,
            Ok(Err(_)) => ToolPermissionDecision::TransportFailed,
            Ok(Ok(0)) => ToolPermissionDecision::Reject,
            Ok(Ok(_)) => match answer.trim().to_ascii_lowercase().as_str() {
                "y" | "yes" => ToolPermissionDecision::Allow,
                _ => ToolPermissionDecision::Reject,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_console_implements_the_pump_console_contract() {
        fn accepts_console<T: PumpConsole>(_console: T) {}
        accepts_console(CliConsole);
    }

    #[test]
    fn ask_gate_helper_is_callable_without_installing_global_state() {
        let _ = ask_gate(Path::new("."));
    }
}
