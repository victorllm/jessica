//! Evaluates `architecture.toml` rules against the workspace dependency graph.

use std::collections::{BTreeMap, BTreeSet};

use crate::XtaskError;
use crate::architecture::ArchitectureRules;
use crate::manifest;
use crate::metadata::{Metadata, Package};

/// One rule violation discovered by the boundary check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Violation {
    /// Stable rule identifier shown in diagnostics.
    pub(crate) rule: &'static str,
    /// Human-readable explanation of the violation.
    pub(crate) message: String,
}

impl Violation {
    /// Creates a violation with a stable rule name.
    pub(crate) fn new(rule: &'static str, message: impl Into<String>) -> Self {
        Self {
            rule,
            message: message.into(),
        }
    }
}

/// Runs all dependency boundary checks for one workspace.
pub(crate) fn run(
    metadata: &Metadata,
    rules: &ArchitectureRules,
) -> Result<Vec<Violation>, XtaskError> {
    let packages = metadata.workspace_packages();
    let members: BTreeSet<String> = packages
        .iter()
        .map(|package| package.name.clone())
        .collect();
    let mut violations = Vec::new();
    violations.extend(check_rule_coverage(&members, rules));
    violations.extend(check_internal_edges(&packages, rules, &members));
    violations.extend(check_external_owners(&packages, rules, &members));
    let (workspace_deps, workspace_violations) =
        manifest::check_workspace_dependencies(&metadata.workspace_root)?;
    violations.extend(workspace_violations);
    violations.extend(manifest::check_member_manifests(
        &packages,
        &members,
        &workspace_deps,
    )?);
    Ok(violations)
}

fn check_rule_coverage(members: &BTreeSet<String>, rules: &ArchitectureRules) -> Vec<Violation> {
    let mut violations = Vec::new();
    for member in members {
        if !rules.internal.allow.contains_key(member) {
            violations.push(Violation::new(
                "rule-coverage",
                format!(
                    "workspace crate `{member}` is missing from [internal.allow] in architecture.toml"
                ),
            ));
        }
    }
    for crate_name in rules.internal.allow.keys() {
        if !members.contains(crate_name) {
            violations.push(Violation::new(
                "rule-coverage",
                format!(
                    "architecture.toml [internal.allow] references unknown workspace crate `{crate_name}`"
                ),
            ));
        }
    }
    for crate_name in rules.internal.dev_allow.keys() {
        if !members.contains(crate_name) {
            violations.push(Violation::new(
                "rule-coverage",
                format!(
                    "architecture.toml [internal.dev_allow] references unknown workspace crate `{crate_name}`"
                ),
            ));
        }
    }
    for (crate_name, targets) in &rules.internal.allow {
        check_internal_targets(
            crate_name,
            targets,
            members,
            "internal.allow",
            &mut violations,
        );
    }
    for (crate_name, targets) in &rules.internal.dev_allow {
        check_internal_targets(
            crate_name,
            targets,
            members,
            "internal.dev_allow",
            &mut violations,
        );
    }
    check_owner_coverage(
        &rules.external.runtime_owners,
        "external.runtime_owners",
        members,
        &mut violations,
    );
    check_owner_coverage(
        &rules.external.dev_owners,
        "external.dev_owners",
        members,
        &mut violations,
    );
    violations
}

fn check_internal_targets(
    crate_name: &str,
    targets: &[String],
    members: &BTreeSet<String>,
    table: &str,
    violations: &mut Vec<Violation>,
) {
    for target in targets {
        if !members.contains(target) {
            violations.push(Violation::new(
                "rule-coverage",
                format!(
                    "architecture.toml [{table}] for `{crate_name}` allows unknown workspace crate `{target}`"
                ),
            ));
        }
    }
}

fn check_owner_coverage(
    owners: &BTreeMap<String, Vec<String>>,
    table: &str,
    members: &BTreeSet<String>,
    violations: &mut Vec<Violation>,
) {
    for (dependency, owners) in owners {
        for owner in owners {
            if !members.contains(owner) {
                violations.push(Violation::new(
                    "rule-coverage",
                    format!(
                        "architecture.toml [{table}] for external dependency `{dependency}` names unknown workspace crate `{owner}`"
                    ),
                ));
            }
        }
    }
}

fn check_internal_edges(
    packages: &[&Package],
    rules: &ArchitectureRules,
    members: &BTreeSet<String>,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    for package in packages {
        let runtime_allowed: &[String] = rules
            .internal
            .allow
            .get(&package.name)
            .map_or(&[], Vec::as_slice);
        let dev_extra: &[String] = rules
            .internal
            .dev_allow
            .get(&package.name)
            .map_or(&[], Vec::as_slice);
        for dependency in &package.dependencies {
            if !members.contains(dependency.name.as_str()) {
                continue;
            }
            let is_dev = dependency.kind.as_deref() == Some("dev");
            let allowed = if is_dev {
                runtime_allowed.contains(&dependency.name) || dev_extra.contains(&dependency.name)
            } else {
                runtime_allowed.contains(&dependency.name)
            };
            if !allowed {
                let scope = match dependency.kind.as_deref() {
                    Some("dev") => "dev",
                    Some("build") => "build",
                    _ => "runtime",
                };
                violations.push(Violation::new(
                    "internal-dependency",
                    format!(
                        "`{}` has an unapproved {scope} dependency on `{}`; review and update architecture.toml",
                        package.name, dependency.name
                    ),
                ));
            }
        }
    }
    violations
}

fn check_external_owners(
    packages: &[&Package],
    rules: &ArchitectureRules,
    members: &BTreeSet<String>,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    for package in packages {
        for dependency in &package.dependencies {
            if members.contains(dependency.name.as_str()) {
                continue;
            }
            if dependency
                .source
                .as_deref()
                .is_some_and(|source| source.starts_with("git+"))
            {
                violations.push(Violation::new(
                    "git-dependency",
                    format!(
                        "`{}` uses git dependency `{}`; git dependencies are not allowed",
                        package.name, dependency.name
                    ),
                ));
            }
            let controlled = rules.external.runtime_owners.contains_key(&dependency.name)
                || rules.external.dev_owners.contains_key(&dependency.name);
            if !controlled {
                continue;
            }
            let is_dev = dependency.kind.as_deref() == Some("dev");
            let allowed = if is_dev {
                is_owner(
                    &rules.external.runtime_owners,
                    &dependency.name,
                    &package.name,
                ) || is_owner(&rules.external.dev_owners, &dependency.name, &package.name)
            } else {
                is_owner(
                    &rules.external.runtime_owners,
                    &dependency.name,
                    &package.name,
                )
            };
            if !allowed {
                let scope = if is_dev { "dev" } else { "runtime/build" };
                violations.push(Violation::new(
                    "external-dependency",
                    format!(
                        "`{}` is not an approved {scope} owner of controlled dependency `{}`; review and update architecture.toml",
                        package.name, dependency.name
                    ),
                ));
            }
        }
    }
    violations
}

fn is_owner(owners: &BTreeMap<String, Vec<String>>, dependency: &str, package: &str) -> bool {
    owners
        .get(dependency)
        .is_some_and(|owners| owners.iter().any(|owner| owner == package))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::Dependency;

    fn rules(text: &str) -> ArchitectureRules {
        toml::from_str(text).expect("test rules parse")
    }

    fn members(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn package(name: &str, deps: &[(&str, Option<&str>, Option<&str>)]) -> Package {
        Package {
            id: format!("path+file:///{name}#{name}@0.1.0"),
            name: name.to_owned(),
            manifest_path: std::path::PathBuf::from(format!("{name}/Cargo.toml")),
            dependencies: deps
                .iter()
                .map(|(dep, kind, source)| Dependency {
                    name: (*dep).to_owned(),
                    source: source.map(str::to_owned),
                    kind: kind.map(str::to_owned),
                })
                .collect(),
        }
    }

    fn registry() -> Option<&'static str> {
        Some("registry+https://github.com/rust-lang/crates.io-index")
    }

    #[test]
    fn internal_edges_must_be_explicitly_allowlisted() {
        let rules = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-engine" = ["jessica-core"]
[external.runtime_owners]
"#,
        );
        let engine = package(
            "jessica-engine",
            &[("jessica-core", None, None), ("jessica-cli", None, None)],
        );
        let violations = check_internal_edges(
            &[&engine],
            &rules,
            &members(&["jessica-engine", "jessica-core", "jessica-cli"]),
        );
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "internal-dependency");
        assert!(violations[0].message.contains("jessica-cli"));
    }

    #[test]
    fn dev_allowlist_only_applies_to_dev_dependencies() {
        let rules = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-acp" = []
[internal.dev_allow]
"jessica-acp" = ["jessica-config"]
[external.runtime_owners]
"#,
        );
        let membership = members(&["jessica-acp", "jessica-config"]);
        let dev_package = package("jessica-acp", &[("jessica-config", Some("dev"), None)]);
        assert!(check_internal_edges(&[&dev_package], &rules, &membership).is_empty());

        let runtime_package = package("jessica-acp", &[("jessica-config", None, None)]);
        let violations = check_internal_edges(&[&runtime_package], &rules, &membership);
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "internal-dependency");
    }

    #[test]
    fn external_owners_enforce_runtime_and_dev_scopes() {
        let rules = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-providers" = []
"jessica-cli" = []
[external.runtime_owners]
"reqwest" = ["jessica-providers"]
[external.dev_owners]
"rusqlite" = ["jessica-cli"]
"#,
        );
        let membership = members(&["jessica-providers", "jessica-cli"]);
        let providers = package("jessica-providers", &[("reqwest", None, registry())]);
        let cli = package(
            "jessica-cli",
            &[
                ("reqwest", None, registry()),
                ("rusqlite", None, registry()),
                ("rusqlite", Some("dev"), registry()),
            ],
        );
        let violations = check_external_owners(&[&providers, &cli], &rules, &membership);
        assert_eq!(violations.len(), 2);
        assert!(
            violations
                .iter()
                .all(|violation| violation.rule == "external-dependency")
        );
        assert!(
            violations
                .iter()
                .any(|violation| violation.message.contains("reqwest"))
        );
    }

    #[test]
    fn git_external_dependencies_are_rejected() {
        let rules = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-config" = []
[external.runtime_owners]
"#,
        );
        let config = package(
            "jessica-config",
            &[("serde", None, Some("git+https://example.com/serde.git"))],
        );
        let violations = check_external_owners(&[&config], &rules, &members(&["jessica-config"]));
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "git-dependency");
    }
}
