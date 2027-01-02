//! Workspace governance commands for Jessica.
//!
//! The first command is `check-boundaries`, which reads `architecture.toml`
//! and verifies the dependency graph reported by `cargo metadata`.

mod architecture;
mod check;
mod manifest;
mod metadata;

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use thiserror::Error;

const USAGE: &str = "\
Usage:
  cargo run -p xtask -- check-boundaries [--locked]
  cargo run -p xtask -- check-dead-code-policy [--locked]

Commands:
  check-boundaries        Verify workspace dependency boundaries from architecture.toml.
  check-dead-code-policy  Verify allow(dead_code) suppressions are registered in architecture.toml.
";

/// Errors that prevent the boundary check from completing.
#[derive(Debug, Error)]
enum XtaskError {
    /// The workspace root could not be derived from the xtask manifest path.
    #[error("could not locate the workspace root from {0}")]
    WorkspaceRoot(PathBuf),
    /// A manifest or policy file could not be read.
    #[error("failed to read {path}: {source}")]
    Read {
        /// File that could not be read.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A TOML file could not be parsed.
    #[error("failed to parse {path}: {source}")]
    Toml {
        /// File that could not be parsed.
        path: PathBuf,
        /// Underlying TOML parse error.
        #[source]
        source: toml::de::Error,
    },
    /// The `cargo metadata` process could not be started.
    #[error("failed to run cargo metadata: {source}")]
    CargoMetadata {
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// The `cargo metadata` process exited unsuccessfully.
    #[error("cargo metadata failed: {stderr}")]
    CargoMetadataFailed {
        /// Diagnostic output from Cargo.
        stderr: String,
    },
    /// The `cargo metadata` JSON could not be parsed.
    #[error("failed to parse cargo metadata: {source}")]
    CargoMetadataParse {
        /// Underlying JSON parse error.
        #[source]
        source: serde_json::Error,
    },
    /// The architecture policy file is invalid.
    #[error("invalid architecture.toml: {0}")]
    InvalidArchitecture(String),
}

/// Parsed command line.
enum Command {
    /// Print usage.
    Help,
    /// Verify dependency boundaries.
    CheckBoundaries {
        /// Pass `--locked` to `cargo metadata`.
        locked: bool,
    },
    /// Verify dead-code suppression policy.
    CheckDeadCodePolicy {
        /// Pass `--locked` to `cargo metadata`.
        locked: bool,
    },
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match parse_args(&args) {
        Ok(Command::Help) => {
            print!("{USAGE}");
            ExitCode::SUCCESS
        }
        Ok(Command::CheckBoundaries { locked }) => match run_check(locked) {
            Ok(violations) if violations.is_empty() => {
                println!("architecture boundaries: OK");
                ExitCode::SUCCESS
            }
            Ok(violations) => {
                eprintln!("architecture boundary violations ({}):", violations.len());
                for violation in violations {
                    eprintln!("  - [{}] {}", violation.rule, violation.message);
                }
                ExitCode::from(1)
            }
            Err(error) => {
                eprintln!("xtask: {error}");
                ExitCode::from(2)
            }
        },
        Ok(Command::CheckDeadCodePolicy { locked }) => match run_dead_code_policy(locked) {
            Ok(violations) if violations.is_empty() => {
                println!("dead-code policy: OK");
                ExitCode::SUCCESS
            }
            Ok(violations) => {
                eprintln!("dead-code policy violations ({}):", violations.len());
                for violation in violations {
                    eprintln!("  - [{}] {}", violation.rule, violation.message);
                }
                ExitCode::from(1)
            }
            Err(error) => {
                eprintln!("xtask: {error}");
                ExitCode::from(2)
            }
        },
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

/// Parses xtask arguments without accepting unknown flags or commands.
fn parse_args(args: &[String]) -> Result<Command, String> {
    match args {
        [arg] if arg == "--help" || arg == "-h" => Ok(Command::Help),
        [] => Err("missing command".to_owned()),
        [command, rest @ ..] if command == "check-boundaries" => {
            let mut locked = false;
            for arg in rest {
                match arg.as_str() {
                    "--locked" => locked = true,
                    "--help" | "-h" => return Ok(Command::Help),
                    other => return Err(format!("unknown argument `{other}`")),
                }
            }
            Ok(Command::CheckBoundaries { locked })
        }
        [command, rest @ ..] if command == "check-dead-code-policy" => {
            let mut locked = false;
            for arg in rest {
                match arg.as_str() {
                    "--locked" => locked = true,
                    "--help" | "-h" => return Ok(Command::Help),
                    other => return Err(format!("unknown argument `{other}`")),
                }
            }
            Ok(Command::CheckDeadCodePolicy { locked })
        }
        [command, ..] => Err(format!("unknown command `{command}`")),
    }
}

/// Loads the workspace metadata and architecture rules, then evaluates them.
fn run_check(locked: bool) -> Result<Vec<check::Violation>, XtaskError> {
    let (metadata, rules) = load_rules(locked)?;
    check::run(&metadata, &rules)
}

/// Loads metadata and rules, then evaluates the dead-code policy.
fn run_dead_code_policy(locked: bool) -> Result<Vec<check::Violation>, XtaskError> {
    let (metadata, rules) = load_rules(locked)?;
    check::run_dead_code_policy(&metadata, &rules)
}

fn load_rules(
    locked: bool,
) -> Result<(metadata::Metadata, architecture::ArchitectureRules), XtaskError> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace_hint = manifest_dir
        .parent()
        .ok_or_else(|| XtaskError::WorkspaceRoot(manifest_dir.clone()))?
        .to_path_buf();
    let metadata = metadata::load(&workspace_hint, locked)?;
    let rules_path = metadata.workspace_root.join("architecture.toml");
    let rules = architecture::load(&rules_path)?;
    Ok((metadata, rules))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_commands_and_flags_are_rejected() {
        assert!(parse_args(&[]).is_err());
        assert!(parse_args(&["unknown".to_owned()]).is_err());
        assert!(parse_args(&["check-boundaries".to_owned(), "--wat".to_owned()]).is_err());
    }

    #[test]
    fn check_boundaries_accepts_an_optional_locked_flag() {
        match parse_args(&["check-boundaries".to_owned(), "--locked".to_owned()]) {
            Ok(Command::CheckBoundaries { locked }) => assert!(locked),
            _ => panic!("expected check-boundaries"),
        }
    }

    #[test]
    fn check_dead_code_policy_accepts_an_optional_locked_flag() {
        match parse_args(&["check-dead-code-policy".to_owned(), "--locked".to_owned()]) {
            Ok(Command::CheckDeadCodePolicy { locked }) => assert!(locked),
            _ => panic!("expected check-dead-code-policy"),
        }
    }
}
