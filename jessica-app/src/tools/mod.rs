//! Tool catalog assembly and the `jessica tools` inspection commands.

mod catalog;
mod descriptor;
mod runner;

use std::path::Path;

use jessica_core::tool::Tool;
use jessica_engine::{ArtifactStore, ReadArtifactTool};
use jessica_runtime::{DELEGATE_TASK_TOOL_NAME, delegate_task_schema};
use jessica_tools::{
    ApplyPatchTool, BashTool, CommandRunner, EditFileTool, ExecTool, GitOperation, GitTool,
    GrepOptions, GrepTool, ListDirOptions, ListDirTool, ReadFileTool, WriteFileTool,
};

use crate::error::AppError;
use crate::runtime::load_wasm_tools;
use jessica_config::HarnessConfig;

pub use catalog::{CatalogCandidate, CatalogEntry, CatalogError, ToolCatalog};
pub use descriptor::{ResultFormat, ToolAnnotations, ToolMetadata, ToolSource, result_format_for};

use std::sync::Arc;

pub use runner::{HarnessCommandRunner, ObservedCommandRunner};

/// Builds executable candidates for the native tools.
///
/// The tools are bound to the turn's canonical workspace root and to the
/// supervisor settings in `config`. Constructing them has no side effects;
/// `tools list` uses the same candidates as a turn.
///
/// The bash candidate is always constructed so inspection can explain its
/// state, but the catalog hides it unless `tools.bash.enabled` is true.
pub fn native_candidates(root: &Path, config: &HarnessConfig) -> Vec<CatalogCandidate> {
    native_candidates_with_runner(root, config, None)
}

/// Builds native candidates with an optional command backend.
///
/// `command_runner` applies only to `bash` and `exec`; read-only Git tools keep
/// the supervised local runner. Inspection and non-ACP turns pass `None`. When
/// isolated mode is configured, the local isolated runner is always used; full
/// turn assembly rejects external backends before reaching this helper.
pub fn native_candidates_with_runner(
    root: &Path,
    config: &HarnessConfig,
    command_runner: Option<Arc<dyn CommandRunner>>,
) -> Vec<CatalogCandidate> {
    let supervisor = config.resolved_supervisor();
    let isolation =
        crate::config_map::command_isolation(&config.resolved_command_isolation(), root);
    let isolated = isolation.is_isolated();
    let local_runner: Arc<dyn CommandRunner> = Arc::new(HarnessCommandRunner::new(isolation));
    let command_runner = if isolated {
        Arc::clone(&local_runner)
    } else {
        command_runner.unwrap_or_else(|| Arc::clone(&local_runner))
    };
    let bash_timeout = config
        .tools
        .timeout_for("bash", config.budget.tool_timeout());
    let exec_timeout = config
        .tools
        .timeout_for("exec", config.budget.tool_timeout());
    let git_status_timeout = config
        .tools
        .timeout_for("git_status", config.budget.tool_timeout());
    let git_diff_timeout = config
        .tools
        .timeout_for("git_diff", config.budget.tool_timeout());
    let read: Arc<dyn Tool> = Arc::new(ReadFileTool::new(root.to_path_buf()));
    let write: Arc<dyn Tool> = Arc::new(WriteFileTool::new(root.to_path_buf()));
    let apply_patch: Arc<dyn Tool> = Arc::new(ApplyPatchTool::new(root.to_path_buf()));
    let edit_file: Arc<dyn Tool> = Arc::new(EditFileTool::new(root.to_path_buf()));
    let result_config =
        crate::config_map::result_config(&config.tools, config.budget.max_result_bytes);
    let read_artifact: Arc<dyn Tool> = Arc::new(ReadArtifactTool::new(
        Arc::new(ArtifactStore::from_result_config(root, &result_config)),
        result_config.max_inline_bytes,
    ));
    let list_dir: Arc<dyn Tool> = Arc::new(ListDirTool::new(
        root.to_path_buf(),
        ListDirOptions {
            ignore_dirs: config.tools.list_dir.ignore_dirs.clone(),
            max_entries: config.tools.list_dir.max_entries,
        },
    ));
    let grep: Arc<dyn Tool> = Arc::new(GrepTool::new(
        root.to_path_buf(),
        GrepOptions {
            ignore_dirs: config.tools.grep.ignore_dirs.clone(),
            max_files: config.tools.grep.max_files,
            max_file_bytes: config.tools.grep.max_file_bytes,
            max_matches: config.tools.grep.max_matches,
            max_output_bytes: config.tools.grep.max_output_bytes,
        },
    ));
    let git_status: Arc<dyn Tool> = Arc::new(
        GitTool::new(
            root.to_path_buf(),
            GitOperation::Status,
            Arc::clone(&local_runner),
            git_status_timeout,
            supervisor.max_output_bytes,
        )
        .with_env_allowlist(supervisor.env_allowlist.clone()),
    );
    let git_diff: Arc<dyn Tool> = Arc::new(
        GitTool::new(
            root.to_path_buf(),
            GitOperation::Diff,
            Arc::clone(&local_runner),
            git_diff_timeout,
            supervisor.max_output_bytes,
        )
        .with_env_allowlist(supervisor.env_allowlist.clone()),
    );
    let exec: Arc<dyn Tool> = Arc::new(
        ExecTool::new(
            root.to_path_buf(),
            Arc::clone(&command_runner),
            exec_timeout,
            supervisor.max_output_bytes,
        )
        .with_env_allowlist(supervisor.env_allowlist.clone()),
    );
    let bash: Arc<dyn Tool> = Arc::new(
        BashTool::with_limits(bash_timeout, supervisor.max_output_bytes)
            .with_content_limit(supervisor.max_output_bytes)
            .with_env_allowlist(supervisor.env_allowlist)
            .with_current_dir(root.to_path_buf())
            .with_runner(Arc::clone(&command_runner)),
    );
    vec![
        CatalogCandidate::from_tool(read, ToolSource::Native),
        CatalogCandidate::from_tool(write, ToolSource::Native),
        CatalogCandidate::from_tool(apply_patch, ToolSource::Native),
        CatalogCandidate::from_tool(edit_file, ToolSource::Native),
        CatalogCandidate::from_tool(read_artifact, ToolSource::Native),
        CatalogCandidate::from_tool(list_dir, ToolSource::Native),
        CatalogCandidate::from_tool(grep, ToolSource::Native),
        CatalogCandidate::from_tool(git_status, ToolSource::Native),
        CatalogCandidate::from_tool(git_diff, ToolSource::Native),
        CatalogCandidate::from_tool(exec, ToolSource::Native),
        CatalogCandidate::from_tool(bash, ToolSource::Native),
    ]
}

/// Builds the descriptor-only delegation candidate used by inspection.
///
/// A turn replaces this with the executable `DelegateTaskTool` after the child
/// executor exists. Inspection must not construct a provider, so it uses the
/// fixed schema directly.
pub fn delegation_candidate() -> CatalogCandidate {
    CatalogCandidate::descriptor_only(
        DELEGATE_TASK_TOOL_NAME,
        delegate_task_schema(),
        ToolSource::Delegation,
    )
}

/// Builds the catalog visible to `jessica tools`.
///
/// The command loads WASM manifests because they are part of the configured
/// catalog, but it never constructs a provider, event store, memory database,
/// skill database, or MCP connection.
pub async fn inspection_catalog(
    config: &HarnessConfig,
    root: &Path,
) -> Result<ToolCatalog, AppError> {
    let mut candidates = native_candidates(root, config);
    for loaded in load_wasm_tools(config, root).await? {
        candidates.push(
            CatalogCandidate::from_tool(loaded.tool, ToolSource::Wasm)
                .with_metadata(loaded.metadata),
        );
    }
    if config.delegation.enabled {
        candidates.push(delegation_candidate());
    }
    ToolCatalog::build(candidates, config).map_err(AppError::ToolCatalog)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_candidates_are_the_configured_native_tools_in_any_order() {
        let config = HarnessConfig::default();
        let candidates = native_candidates(Path::new("."), &config);
        let mut names: Vec<&str> = candidates
            .iter()
            .map(|candidate| candidate.name.as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "apply_patch",
                "bash",
                "edit_file",
                "exec",
                "git_diff",
                "git_status",
                "grep",
                "list_dir",
                "read_artifact",
                "read_file",
                "write_file"
            ]
        );
        assert!(
            candidates.iter().all(|candidate| candidate.tool.is_some()),
            "native candidates must be executable"
        );
        assert!(
            candidates
                .iter()
                .all(|candidate| candidate.source == ToolSource::Native)
        );
    }

    #[test]
    fn delegation_inspection_candidate_uses_the_runtime_schema_without_a_tool() {
        let candidate = delegation_candidate();
        assert_eq!(candidate.name, DELEGATE_TASK_TOOL_NAME);
        assert_eq!(candidate.schema, delegate_task_schema());
        assert_eq!(candidate.source, ToolSource::Delegation);
        assert!(candidate.tool.is_none());
    }
}
