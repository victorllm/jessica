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
    violations.extend(check_print_hygiene(metadata, rules)?);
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
                        "`{}` ({}) has an unapproved {scope} dependency edge `{}` -> `{}`; review and update architecture.toml",
                        package.name,
                        package.manifest_path.display(),
                        package.name,
                        dependency.name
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
                        "`{}` ({}) uses git dependency edge `{}` -> `{}`; git dependencies are not allowed",
                        package.name,
                        package.manifest_path.display(),
                        package.name,
                        dependency.name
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
                        "`{}` ({}) has an unapproved {scope} dependency edge `{}` -> `{}` (controlled dependency); review and update architecture.toml",
                        package.name,
                        package.manifest_path.display(),
                        package.name,
                        dependency.name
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

/// Rejects `allow(dead_code)` suppressions that are not explicitly registered
/// in `[dead_code.allow]` with a reason.
pub(crate) fn run_dead_code_policy(
    metadata: &Metadata,
    rules: &ArchitectureRules,
) -> Result<Vec<Violation>, XtaskError> {
    let mut violations = Vec::new();
    for (relative, reason) in &rules.dead_code.allow {
        let path = metadata.workspace_root.join(relative);
        if !path.is_file() {
            violations.push(Violation::new(
                "dead-code-allowlist",
                format!("architecture.toml [dead_code.allow] path `{relative}` does not exist"),
            ));
        }
        if reason.trim().is_empty() {
            violations.push(Violation::new(
                "dead-code-allowlist",
                format!(
                    "architecture.toml [dead_code.allow] entry `{relative}` must include a non-empty reason"
                ),
            ));
        }
    }

    for package in metadata.workspace_packages() {
        let Some(crate_root) = package.manifest_path.parent() else {
            continue;
        };
        let source_root = crate_root.join("src");
        if !source_root.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        collect_rust_files(&source_root, &mut files)?;
        files.sort();
        for file in files {
            let relative = file
                .strip_prefix(&metadata.workspace_root)
                .unwrap_or(&file)
                .to_string_lossy()
                .replace('\\', "/");
            if rules.dead_code.allow.contains_key(&relative) {
                continue;
            }
            let text = std::fs::read_to_string(&file).map_err(|source| XtaskError::Read {
                path: file.clone(),
                source,
            })?;
            for (index, line) in text.lines().enumerate() {
                let trimmed = line.trim_start();
                if trimmed.starts_with("//")
                    || trimmed.starts_with("/*")
                    || trimmed.starts_with('*')
                {
                    continue;
                }
                if (trimmed.starts_with("#[") || trimmed.starts_with("#!["))
                    && trimmed.contains("allow(")
                    && trimmed.contains("dead_code")
                {
                    violations.push(Violation::new(
                        "dead-code-policy",
                        format!(
                            "`{}` ({}) {}:{} contains an unregistered `allow(dead_code)`; remove the allow or register the file in [dead_code.allow] with a reason",
                            package.name,
                            package.manifest_path.display(),
                            relative,
                            index + 1
                        ),
                    ));
                    break;
                }
            }
        }
    }
    Ok(violations)
}

/// Rejects direct `print!` / `println!` / `eprint!` / `eprintln!` calls in
/// library crates unless the file is an explicitly approved CLI renderer.
fn check_print_hygiene(
    metadata: &Metadata,
    rules: &ArchitectureRules,
) -> Result<Vec<Violation>, XtaskError> {
    const NON_LIBRARY_CRATES: &[&str] = &["jessica-cli", "xtask"];
    let mut violations = Vec::new();
    for relative in rules.hygiene.allow_cli_output.keys() {
        let path = metadata.workspace_root.join(relative);
        if !path.is_file() {
            violations.push(Violation::new(
                "hygiene-allowlist",
                format!(
                    "architecture.toml [hygiene.allow_cli_output] path `{relative}` does not exist"
                ),
            ));
        }
    }

    for package in metadata.workspace_packages() {
        if NON_LIBRARY_CRATES.contains(&package.name.as_str()) {
            continue;
        }
        let Some(crate_root) = package.manifest_path.parent() else {
            continue;
        };
        let source_root = crate_root.join("src");
        if !source_root.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        collect_rust_files(&source_root, &mut files)?;
        files.sort();
        for file in files {
            let relative = file
                .strip_prefix(&metadata.workspace_root)
                .unwrap_or(&file)
                .to_string_lossy()
                .replace('\\', "/");
            if rules.hygiene.allow_cli_output.contains_key(&relative) {
                continue;
            }
            let text = std::fs::read_to_string(&file).map_err(|source| XtaskError::Read {
                path: file.clone(),
                source,
            })?;
            for (index, line) in text.lines().enumerate() {
                let trimmed = line.trim_start();
                if trimmed.is_empty()
                    || trimmed.starts_with("//")
                    || trimmed.starts_with("/*")
                    || trimmed.starts_with('*')
                {
                    continue;
                }
                if let Some(macro_name) = forbidden_print_macro(line) {
                    violations.push(Violation::new(
                        "library-print",
                        format!(
                            "`{}` ({}) {}:{} directly uses `{macro_name}`; library crates must use `tracing` or return output for CLI rendering (add an explicit [hygiene.allow_cli_output] exception only for user-visible CLI renderers)",
                            package.name,
                            package.manifest_path.display(),
                            relative,
                            index + 1
                        ),
                    ));
                    break;
                }
            }
        }
    }
    Ok(violations)
}

/// Recursively collects `.rs` files below `directory`.
fn collect_rust_files(
    directory: &std::path::Path,
    files: &mut Vec<std::path::PathBuf>,
) -> Result<(), XtaskError> {
    let entries = std::fs::read_dir(directory).map_err(|source| XtaskError::Read {
        path: directory.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| XtaskError::Read {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if path.is_dir() {
            collect_rust_files(&path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    Ok(())
}

/// Returns the first direct print macro used on `line`.
fn forbidden_print_macro(line: &str) -> Option<&'static str> {
    ["eprintln!", "println!", "eprint!", "print!"]
        .into_iter()
        .find(|name| line.contains(name))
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
        assert!(violations[0].message.contains("jessica-engine/Cargo.toml"));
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

    #[test]
    fn dead_code_policy_requires_registered_allow_with_reason() {
        let root =
            std::env::temp_dir().join(format!("jessica-xtask-dead-code-{}", std::process::id()));
        let source = root.join("jessica-example/src");
        std::fs::create_dir_all(&source).expect("source dir must be creatable");
        std::fs::write(
            source.join("lib.rs"),
            "#[allow(dead_code)]\nfn unused() {}\n",
        )
        .expect("source file must be writable");

        let metadata = crate::metadata::Metadata {
            packages: vec![Package {
                id: "path+file:///jessica-example#jessica-example@0.1.0".to_owned(),
                name: "jessica-example".to_owned(),
                manifest_path: root.join("jessica-example/Cargo.toml"),
                dependencies: Vec::new(),
            }],
            workspace_members: vec![
                "path+file:///jessica-example#jessica-example@0.1.0".to_owned(),
            ],
            workspace_root: root.clone(),
        };

        let unregistered = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
[external.runtime_owners]
"#,
        );
        let violations =
            run_dead_code_policy(&metadata, &unregistered).expect("policy check must run");
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "dead-code-policy");
        assert!(
            violations[0]
                .message
                .contains("jessica-example/src/lib.rs:1")
        );

        let registered = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
[external.runtime_owners]
[dead_code.allow]
"jessica-example/src/lib.rs" = "test fixture"
"#,
        );
        assert!(
            run_dead_code_policy(&metadata, &registered)
                .expect("policy check must run")
                .is_empty()
        );

        let missing_reason = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
[external.runtime_owners]
[dead_code.allow]
"jessica-example/src/lib.rs" = " "
"#,
        );
        let violations =
            run_dead_code_policy(&metadata, &missing_reason).expect("policy check must run");
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule, "dead-code-allowlist");

        let missing_path = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
[external.runtime_owners]
[dead_code.allow]
"jessica-example/src/missing.rs" = "test fixture"
"#,
        );
        let violations =
            run_dead_code_policy(&metadata, &missing_path).expect("policy check must run");
        assert_eq!(violations.len(), 2);
        assert!(
            violations
                .iter()
                .any(|violation| violation.rule == "dead-code-allowlist")
        );
        assert!(
            violations
                .iter()
                .any(|violation| violation.rule == "dead-code-policy")
        );

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn library_print_hygiene_rejects_unapproved_output_and_honors_the_cli_allowlist() {
        let root =
            std::env::temp_dir().join(format!("jessica-xtask-hygiene-{}", std::process::id()));
        let library_src = root.join("jessica-example/src");
        let cli_src = root.join("jessica-cli/src");
        std::fs::create_dir_all(&library_src).expect("library src must be creatable");
        std::fs::create_dir_all(&cli_src).expect("cli src must be creatable");
        std::fs::write(
            library_src.join("lib.rs"),
            "pub fn emit() { println!(\"diagnostic\"); }\n",
        )
        .expect("library source must be writable");
        std::fs::write(
            cli_src.join("main.rs"),
            "fn main() { println!(\"user output\"); }\n",
        )
        .expect("CLI source must be writable");

        let metadata = crate::metadata::Metadata {
            packages: vec![
                Package {
                    id: "path+file:///jessica-example#jessica-example@0.1.0".to_owned(),
                    name: "jessica-example".to_owned(),
                    manifest_path: root.join("jessica-example/Cargo.toml"),
                    dependencies: Vec::new(),
                },
                Package {
                    id: "path+file:///jessica-cli#jessica-cli@0.1.0".to_owned(),
                    name: "jessica-cli".to_owned(),
                    manifest_path: root.join("jessica-cli/Cargo.toml"),
                    dependencies: Vec::new(),
                },
            ],
            workspace_members: vec![
                "path+file:///jessica-example#jessica-example@0.1.0".to_owned(),
                "path+file:///jessica-cli#jessica-cli@0.1.0".to_owned(),
            ],
            workspace_root: root.clone(),
        };
        let base_rules = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
"jessica-cli" = []
[external.runtime_owners]
"#,
        );

        let violations =
            check_print_hygiene(&metadata, &base_rules).expect("hygiene check must run");
        assert_eq!(violations.len(), 1, "only the library print must fail");
        assert_eq!(violations[0].rule, "library-print");
        assert!(violations[0].message.contains("jessica-example"));
        assert!(violations[0].message.contains("lib.rs:1"));

        let allowed = rules(
            r#"
schema_version = 1
[internal.allow]
"jessica-example" = []
"jessica-cli" = []
[external.runtime_owners]
[hygiene.allow_cli_output]
"jessica-example/src/lib.rs" = "test CLI renderer"
"#,
        );
        assert!(
            check_print_hygiene(&metadata, &allowed)
                .expect("hygiene check must run")
                .is_empty(),
            "an explicit CLI-output exception must be honored"
        );

        let _ = std::fs::remove_dir_all(root);
    }
}
