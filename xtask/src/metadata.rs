//! Runs `cargo metadata` and exposes the workspace dependency graph.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

use crate::XtaskError;

/// The subset of `cargo metadata` output needed by the boundary checker.
#[derive(Debug, Deserialize)]
pub(crate) struct Metadata {
    /// All packages returned by `cargo metadata --no-deps`.
    pub(crate) packages: Vec<Package>,
    /// Package IDs that belong to the workspace.
    pub(crate) workspace_members: Vec<String>,
    /// Absolute path to the workspace root.
    pub(crate) workspace_root: PathBuf,
}

/// A workspace package and its declared dependencies.
#[derive(Debug, Deserialize)]
pub(crate) struct Package {
    /// Cargo package ID.
    pub(crate) id: String,
    /// Cargo package name.
    pub(crate) name: String,
    /// Absolute path to the package manifest.
    pub(crate) manifest_path: PathBuf,
    /// Direct dependencies of the package.
    pub(crate) dependencies: Vec<Dependency>,
}

/// One direct dependency reported by Cargo.
#[derive(Debug, Deserialize)]
pub(crate) struct Dependency {
    /// Dependency package name.
    pub(crate) name: String,
    /// Registry or git source; `None` for path dependencies.
    pub(crate) source: Option<String>,
    /// Dependency kind: `None`/`normal`, `dev`, or `build`.
    pub(crate) kind: Option<String>,
}

impl Metadata {
    /// Returns the packages that are members of this workspace.
    pub(crate) fn workspace_packages(&self) -> Vec<&Package> {
        let members: BTreeSet<&str> = self.workspace_members.iter().map(String::as_str).collect();
        self.packages
            .iter()
            .filter(|package| members.contains(package.id.as_str()))
            .collect()
    }
}

/// Runs `cargo metadata --format-version 1 --no-deps`.
///
/// When `locked` is true, Cargo is also given `--locked`, so a boundary check
/// cannot silently resolve a different dependency graph than the committed
/// lockfile.
pub(crate) fn load(workspace_hint: &Path, locked: bool) -> Result<Metadata, XtaskError> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut command = Command::new(cargo);
    command
        .current_dir(workspace_hint)
        .args(["metadata", "--format-version", "1", "--no-deps"]);
    if locked {
        command.arg("--locked");
    }
    let output = command
        .output()
        .map_err(|source| XtaskError::CargoMetadata { source })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        return Err(XtaskError::CargoMetadataFailed { stderr });
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|source| XtaskError::CargoMetadataParse { source })
}
