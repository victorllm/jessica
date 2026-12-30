//! Host permission-gate port and the fixed native sensitive-tool set.
//!
//! Governance ordering, policy evaluation, and result management are owned by
//! `jessica-engine`. This module keeps the host-side permission-gate contract
//! and the classification the CLI catalog needs before a descriptor is built.
//! Interactive terminal prompting is supplied by the composition root.

use async_trait::async_trait;
use jessica_core::types::ToolCall;

/// Names of native tools that require explicit approval before running.
///
/// The set is deliberately fixed: `read_file`, `list_dir`, `grep`,
/// `git_status`, and `git_diff` remain governed by the allowlist policy alone.
/// Configured WASM and MCP tools are not named here because the catalog assigns
/// their approval from host-owned capability classification, where a
/// destructive or open-world descriptor becomes interactive. Delegated child
/// tools are also outside this set because the single top-level
/// `delegate_task` approval covers the child run.
pub fn permission_required(name: &str) -> bool {
    matches!(
        name,
        "bash"
            | "exec"
            | "write_file"
            | "apply_patch"
            | "edit_file"
            | jessica_runtime::DELEGATE_TASK_TOOL_NAME
    )
}

/// Decision produced by a [`ToolPermissionGate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPermissionDecision {
    /// The user approved this one execution.
    Allow,
    /// The user rejected this one execution.
    Reject,
    /// The prompt or the permission request was cancelled.
    Cancelled,
    /// No decision arrived before the gate's fixed deadline.
    TimedOut,
    /// The request could not be delivered or answered.
    TransportFailed,
}

/// Asks a client for approval before a sensitive tool runs.
///
/// Implementations run after policy authorization and before the tool timeout
/// starts. They never execute the tool themselves. On [`Allow`] the gate has
/// already arranged any protocol-visible transition from `pending` to
/// `in_progress`; every other decision must leave the tool unexecuted.
///
/// [`Allow`]: ToolPermissionDecision::Allow
#[async_trait]
pub trait ToolPermissionGate: Send + Sync {
    /// Requests permission for `call`.
    ///
    /// `call.id` is the provider-assigned id. Gates must not synthesize or
    /// send an empty id to the client.
    async fn request_permission(&self, call: &ToolCall) -> ToolPermissionDecision;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_required_is_a_fixed_native_set() {
        for name in [
            "bash",
            "exec",
            "write_file",
            "apply_patch",
            "edit_file",
            jessica_runtime::DELEGATE_TASK_TOOL_NAME,
        ] {
            assert!(
                permission_required(name),
                "`{name}` must require permission"
            );
        }
        for name in [
            "read_file",
            "read_artifact",
            "list_dir",
            "grep",
            "git_status",
            "git_diff",
            "wasm_echo",
            "mcp__stub__echo",
            "",
            "Bash",
            "bash ",
            "exec ",
        ] {
            assert!(
                !permission_required(name),
                "`{name}` must remain policy-only"
            );
        }
    }
}
