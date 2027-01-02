//! Loads and validates `architecture.toml`.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

use crate::XtaskError;

/// Current supported schema version of `architecture.toml`.
pub(crate) const SCHEMA_VERSION: u32 = 1;

/// The complete architecture policy file.
#[derive(Debug, Deserialize)]
pub(crate) struct ArchitectureRules {
    /// Policy schema version.
    pub(crate) schema_version: u32,
    /// Workspace-internal dependency rules.
    pub(crate) internal: InternalRules,
    /// Controlled external dependency rules.
    pub(crate) external: ExternalRules,
    /// Library source hygiene rules.
    #[serde(default)]
    pub(crate) hygiene: HygieneRules,
    /// Dead-code suppression policy.
    #[serde(default)]
    pub(crate) dead_code: DeadCodeRules,
}

/// Workspace-internal allowlist tables.
#[derive(Debug, Deserialize)]
pub(crate) struct InternalRules {
    /// Allowed runtime and build dependency edges keyed by workspace crate.
    pub(crate) allow: BTreeMap<String, Vec<String>>,
    /// Additional dev-only dependency edges keyed by workspace crate.
    #[serde(default)]
    pub(crate) dev_allow: BTreeMap<String, Vec<String>>,
}

/// Controlled external dependency ownership tables.
#[derive(Debug, Deserialize)]
pub(crate) struct ExternalRules {
    /// Crates allowed to depend on a controlled external crate at runtime.
    #[serde(default)]
    pub(crate) runtime_owners: BTreeMap<String, Vec<String>>,
    /// Additional crates allowed to depend on a controlled external crate in dev.
    #[serde(default)]
    pub(crate) dev_owners: BTreeMap<String, Vec<String>>,
}

/// Source hygiene rules for library crates.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct HygieneRules {
    /// Library files allowed to write user-visible CLI output, with a reason.
    ///
    /// Keys are workspace-relative paths. Every other library source file must
    /// route diagnostics through `tracing` or return output to the CLI.
    #[serde(default)]
    pub(crate) allow_cli_output: BTreeMap<String, String>,
}

/// Dead-code suppression policy.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct DeadCodeRules {
    /// Source files allowed to contain `allow(dead_code)`, with a reason.
    ///
    /// Keys are workspace-relative paths. Every other `src/**/*.rs` file must
    /// avoid suppressed dead-code warnings.
    #[serde(default)]
    pub(crate) allow: BTreeMap<String, String>,
}

/// Reads and validates `architecture.toml`.
pub(crate) fn load(path: &Path) -> Result<ArchitectureRules, XtaskError> {
    let text = std::fs::read_to_string(path).map_err(|source| XtaskError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let rules: ArchitectureRules = toml::from_str(&text).map_err(|source| XtaskError::Toml {
        path: path.to_path_buf(),
        source,
    })?;
    if rules.schema_version != SCHEMA_VERSION {
        return Err(XtaskError::InvalidArchitecture(format!(
            "unsupported schema_version {} (expected {SCHEMA_VERSION})",
            rules.schema_version
        )));
    }
    Ok(rules)
}
