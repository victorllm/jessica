//! Manifest declaration checks for workspace inheritance and forbidden sources.

use std::collections::BTreeSet;
use std::path::Path;

use crate::XtaskError;
use crate::check::Violation;
use crate::metadata::Package;

/// Checks root `[workspace.dependencies]` declarations and returns their names.
pub(crate) fn check_workspace_dependencies(
    workspace_root: &Path,
) -> Result<(BTreeSet<String>, Vec<Violation>), XtaskError> {
    let path = workspace_root.join("Cargo.toml");
    let manifest = read_toml(&path)?;
    Ok(evaluate_workspace_dependencies(&manifest, &path))
}

/// Checks every workspace member's manifest for external dependency hygiene.
pub(crate) fn check_member_manifests(
    packages: &[&Package],
    members: &BTreeSet<String>,
    workspace_deps: &BTreeSet<String>,
) -> Result<Vec<Violation>, XtaskError> {
    let mut violations = Vec::new();
    for package in packages {
        let manifest = read_toml(&package.manifest_path)?;
        violations.extend(evaluate_member_manifest(
            &package.name,
            &package.manifest_path,
            &manifest,
            members,
            workspace_deps,
        ));
    }
    Ok(violations)
}

fn read_toml(path: &Path) -> Result<toml::Value, XtaskError> {
    let text = std::fs::read_to_string(path).map_err(|source| XtaskError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    toml::from_str(&text).map_err(|source| XtaskError::Toml {
        path: path.to_path_buf(),
        source,
    })
}

fn evaluate_workspace_dependencies(
    manifest: &toml::Value,
    path: &Path,
) -> (BTreeSet<String>, Vec<Violation>) {
    let mut names = BTreeSet::new();
    let mut violations = Vec::new();
    let Some(dependencies) = manifest
        .get("workspace")
        .and_then(toml::Value::as_table)
        .and_then(|workspace| workspace.get("dependencies"))
        .and_then(toml::Value::as_table)
    else {
        return (names, violations);
    };
    for (name, value) in dependencies {
        names.insert(name.clone());
        if let Some(table) = value.as_table() {
            if table.contains_key("git") {
                violations.push(Violation::new(
                    "external-inheritance",
                    format!(
                        "workspace dependency `{name}` in {} must not use a git source",
                        path.display()
                    ),
                ));
            }
            if table.get("version").and_then(toml::Value::as_str) == Some("*") {
                violations.push(Violation::new(
                    "external-inheritance",
                    format!(
                        "workspace dependency `{name}` in {} must not use wildcard version `*`",
                        path.display()
                    ),
                ));
            }
        } else if value.as_str() == Some("*") {
            violations.push(Violation::new(
                "external-inheritance",
                format!(
                    "workspace dependency `{name}` in {} must not use wildcard version `*`",
                    path.display()
                ),
            ));
        }
    }
    (names, violations)
}

fn evaluate_member_manifest(
    package: &str,
    path: &Path,
    manifest: &toml::Value,
    members: &BTreeSet<String>,
    workspace_deps: &BTreeSet<String>,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    for (section, table) in dependency_tables(manifest) {
        for (declared_name, value) in table {
            let entry = value.as_table();
            let actual_name = entry
                .and_then(|table| table.get("package"))
                .and_then(toml::Value::as_str)
                .unwrap_or(declared_name);
            if members.contains(actual_name) {
                continue;
            }
            let Some(entry) = entry else {
                violations.push(Violation::new(
                    "workspace-inheritance",
                    format!(
                        "{package} ({}) section `{section}`: external dependency `{declared_name}` must use `{{ workspace = true }}`",
                        path.display()
                    ),
                ));
                continue;
            };
            if entry.contains_key("git") {
                violations.push(Violation::new(
                    "git-dependency",
                    format!(
                        "{package} ({}) section `{section}`: external dependency `{declared_name}` must not use a git source",
                        path.display()
                    ),
                ));
                continue;
            }
            if entry.get("workspace").and_then(toml::Value::as_bool) != Some(true) {
                violations.push(Violation::new(
                    "workspace-inheritance",
                    format!(
                        "{package} ({}) section `{section}`: external dependency `{declared_name}` must use `{{ workspace = true }}`",
                        path.display()
                    ),
                ));
                continue;
            }
            if !workspace_deps.contains(declared_name) {
                violations.push(Violation::new(
                    "workspace-inheritance",
                    format!(
                        "{package} ({}) section `{section}`: external dependency `{declared_name}` is not declared in [workspace.dependencies]",
                        path.display()
                    ),
                ));
            }
        }
    }
    violations
}

fn dependency_tables(manifest: &toml::Value) -> Vec<(String, &toml::Table)> {
    let mut tables = Vec::new();
    for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(table) = manifest.get(key).and_then(toml::Value::as_table) {
            tables.push((key.to_owned(), table));
        }
    }
    if let Some(targets) = manifest.get("target").and_then(toml::Value::as_table) {
        for (target, value) in targets {
            let Some(target_table) = value.as_table() else {
                continue;
            };
            for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(table) = target_table.get(key).and_then(toml::Value::as_table) {
                    tables.push((format!("target.{target}.{key}"), table));
                }
            }
        }
    }
    tables
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> toml::Value {
        toml::from_str(text).expect("test manifest parses")
    }

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn workspace_dependencies_reject_git_and_wildcard_versions() {
        let manifest = parse(
            r#"
[workspace.dependencies]
serde = "*"
reqwest = { git = "https://example.com/reqwest.git" }
tokio = { version = "1", features = ["rt"] }
"#,
        );
        let (names, violations) =
            evaluate_workspace_dependencies(&manifest, Path::new("Cargo.toml"));
        assert!(names.contains("tokio"));
        assert_eq!(violations.len(), 2);
        assert!(
            violations
                .iter()
                .all(|violation| violation.rule == "external-inheritance")
        );
    }

    #[test]
    fn external_dependencies_must_use_workspace_inheritance() {
        let manifest = parse(
            r#"
[dependencies]
jessica-core = { path = "../jessica-core" }
serde = "1"
futures = { workspace = true }

[dev-dependencies]
jessica-harness = { path = "../jessica-harness" }
rusqlite = { workspace = true }

[target.'cfg(unix)'.dependencies]
libc = { version = "0.2" }
"#,
        );
        let members = set(&["jessica-core", "jessica-harness"]);
        let workspace_deps = set(&["futures", "rusqlite"]);
        let violations = evaluate_member_manifest(
            "jessica-test",
            Path::new("jessica-test/Cargo.toml"),
            &manifest,
            &members,
            &workspace_deps,
        );
        assert_eq!(violations.len(), 2);
        assert!(
            violations
                .iter()
                .all(|violation| violation.rule == "workspace-inheritance")
        );
    }

    #[test]
    fn git_dependencies_in_member_manifests_are_rejected() {
        let manifest = parse(
            r#"
[dependencies]
reqwest = { git = "https://example.com/reqwest.git", workspace = true }
"#,
        );
        let violations = evaluate_member_manifest(
            "jessica-test",
            Path::new("jessica-test/Cargo.toml"),
            &manifest,
            &BTreeSet::new(),
            &set(&["reqwest"]),
        );
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "git-dependency");
    }

    #[test]
    fn inherited_external_dependency_must_exist_in_workspace_dependencies() {
        let manifest = parse(
            r#"
[dependencies]
serde = { workspace = true }
"#,
        );
        let violations = evaluate_member_manifest(
            "jessica-test",
            Path::new("jessica-test/Cargo.toml"),
            &manifest,
            &BTreeSet::new(),
            &BTreeSet::new(),
        );
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "workspace-inheritance");
    }
}
