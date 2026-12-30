//! CLI presentation for `jessica tools` commands.

use std::path::Path;

use jessica_app::tools::{CatalogEntry, CatalogError, ToolCatalog, inspection_catalog};
use jessica_config::HarnessConfig;

use crate::error::CliError;

/// Subcommand requested under `jessica tools`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolsCommand {
    /// List configured tools. `all` includes hidden tools and their reasons.
    List {
        /// Whether to include tools that are configured but not exposed.
        all: bool,
    },
    /// Show one tool's descriptor, schema digest, and limits.
    Inspect {
        /// Tool name to inspect.
        name: String,
    },
}

/// Runs `jessica tools list` or `jessica tools inspect`.
///
/// Output is printed to stdout, which is reserved for user-facing CLI output.
/// An over-budget catalog is reported as a warning by `list` and as an error by
/// a turn; inspection must remain possible so the misconfiguration can be
/// diagnosed.
pub async fn run_tools_command(
    config: &HarnessConfig,
    root: &Path,
    command: ToolsCommand,
) -> Result<(), CliError> {
    let catalog = inspection_catalog(config, root).await?;
    match command {
        ToolsCommand::List { all } => {
            if let Err(error) = catalog.enforce_budget(config) {
                eprintln!("[tools] warning: {error}");
            }
            render_list(&catalog, all);
            println!(
                "exposed {}/{} tools; schema bytes {}/{}",
                catalog.exposed_count(),
                catalog.entries().len(),
                catalog.exposed_schema_bytes(),
                config.tools.max_tool_schema_bytes
            );
            Ok(())
        }
        ToolsCommand::Inspect { name } => {
            let entry = catalog
                .find(&name)
                .ok_or(CatalogError::UnknownTool { name })
                .map_err(CliError::ToolCatalog)?;
            render_inspect(entry);
            Ok(())
        }
    }
}

fn render_list(catalog: &ToolCatalog, all: bool) {
    let name_width = catalog
        .entries()
        .iter()
        .map(|entry| entry.descriptor.name.len())
        .max()
        .unwrap_or(4)
        .max(4);
    if all {
        println!(
            "{:<name_width$}  {:<10}  {:<7}  {:<45}  DIGEST",
            "NAME", "SOURCE", "EXPOSED", "REASON"
        );
        for entry in catalog.entries() {
            println!(
                "{:<name_width$}  {:<10}  {:<7}  {:<45}  {}",
                entry.descriptor.name,
                entry.descriptor.source.as_str(),
                if entry.is_exposed() { "yes" } else { "no" },
                entry.hidden_reason_text(),
                entry.descriptor.schema_digest
            );
        }
    } else {
        println!(
            "{:<name_width$}  {:<10}  {:<10}  DIGEST",
            "NAME", "SOURCE", "TIMEOUT_MS"
        );
        for entry in catalog.exposed() {
            println!(
                "{:<name_width$}  {:<10}  {:<10}  {}",
                entry.descriptor.name,
                entry.descriptor.source.as_str(),
                entry.descriptor.limits.timeout_ms().unwrap_or(0),
                entry.descriptor.schema_digest
            );
        }
    }
}

fn render_inspect(entry: &CatalogEntry) {
    let descriptor = &entry.descriptor;
    println!("name: {}", descriptor.name);
    println!("source: {}", descriptor.source.as_str());
    println!("version: {}", descriptor.version);
    println!("exposed: {}", yes_no(entry.is_exposed()));
    if !entry.is_exposed() {
        println!("hidden: {}", entry.hidden_reason_text());
    }
    println!("approval: {}", descriptor.approval.as_str());
    println!("result_format: {}", descriptor.result_format.as_str());
    println!("capabilities:");
    println!("  read_only: {}", yes_no(descriptor.capabilities.read_only));
    println!(
        "  writes_files: {}",
        yes_no(descriptor.capabilities.writes_files)
    );
    println!("  executes: {}", yes_no(descriptor.capabilities.executes));
    println!("  network: {}", yes_no(descriptor.capabilities.network));
    println!(
        "  destructive: {}",
        yes_no(descriptor.capabilities.destructive)
    );
    println!(
        "  parallel_safe: {}",
        yes_no(descriptor.capabilities.parallel_safe)
    );
    println!("limits:");
    println!(
        "  timeout_ms: {}",
        descriptor.limits.timeout_ms().unwrap_or(0)
    );
    println!(
        "  max_args_bytes: {}",
        optional_bytes(descriptor.limits.max_args_bytes)
    );
    println!("  max_inline_bytes: {}", descriptor.limits.max_inline_bytes);
    println!(
        "  max_artifact_bytes: {}",
        descriptor
            .limits
            .max_artifact_bytes
            .map(|bytes| bytes.to_string())
            .unwrap_or_else(|| "unsupported".to_owned())
    );
    println!(
        "  max_output_lines: {}",
        optional_bytes(descriptor.limits.max_output_lines)
    );
    println!("policy_hints:");
    println!(
        "  path_field: {}",
        descriptor.policy_hints.path_field.as_deref().unwrap_or("-")
    );
    println!(
        "  command_field: {}",
        descriptor
            .policy_hints
            .command_field
            .as_deref()
            .unwrap_or("-")
    );
    println!(
        "  protected_paths: {}",
        if descriptor.policy_hints.protected_paths.is_empty() {
            "-".to_owned()
        } else {
            descriptor.policy_hints.protected_paths.join(", ")
        }
    );
    println!("schema_digest: {}", descriptor.schema_digest);
    println!("schema_bytes: {}", descriptor.schema_bytes);
    println!("schema:");
    println!("{:#}", descriptor.schema);
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn optional_bytes(value: Option<usize>) -> String {
    value
        .map(|bytes| bytes.to_string())
        .unwrap_or_else(|| "unlimited".to_owned())
}
