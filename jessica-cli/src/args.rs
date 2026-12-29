//! Command-line parsing, usage text, and path helpers for the Jessica binary.

use std::path::PathBuf;

use crate::skills::{SkillCommand, default_list_limit};
use crate::tools::ToolsCommand;
use jessica_config::HarnessConfig;
use jessica_core::types::SessionId;
use jessica_evidence::trace_lifecycle::{ForgetSelection, PruneSelection, parse_duration_ms};
use jessica_evidence::trace_verify::{TraceCommand, TraceSelection, TrustOptions};
use jessica_memory::{SkillId, SkillStatus};

use crate::data_lifecycle::{DataCommand, DataForgetSelection, ForgetOptions, PruneOptions};
use crate::error::CliError;
use crate::policy_command::PolicyCommand;

/// Parsed command line.
#[derive(Debug)]
pub(crate) struct Options {
    /// Optional TOML configuration path.
    pub(crate) config: Option<PathBuf>,
    /// Selected execution mode.
    pub(crate) mode: Mode,
}

/// Command selected by the arguments.
#[derive(Debug)]
pub(crate) enum Mode {
    /// Runs one governed turn, resumes a session, or starts the REPL.
    Turn {
        /// Session to resume instead of starting a new turn.
        resume: Option<SessionId>,
        /// One-shot prompt; absent means REPL mode.
        prompt: Option<String>,
    },
    /// Replays a recorded session without calling the model or tools.
    Replay {
        /// Session to replay.
        session: SessionId,
        /// JSONL output path.
        out: PathBuf,
    },
    /// Lists, shows, activates, or soft-deletes distilled skills.
    Skills {
        /// Review command to execute.
        command: SkillCommand,
    },
    /// Lists or inspects the configured tool catalog.
    Tools {
        /// Catalog command to execute.
        command: ToolsCommand,
    },
    /// Simulates the effective policy for one tool call.
    Policy {
        /// Policy command to execute.
        command: PolicyCommand,
    },
    /// Verifies recorded turn traces offline.
    Trace {
        /// Parsed trace command.
        command: TraceCommand,
    },
    /// Runs one cross-store data-lifecycle command.
    Data {
        /// Parsed data command.
        command: DataCommand,
    },
    /// Prints the effective resolved configuration as JSON.
    Config,
    /// Serves stable ACP v1 over stdin/stdout.
    Acp,
}

/// Returns the configuration path watched by this execution path.
///
/// An interactive REPL (a `Turn` with neither `--resume` nor a prompt) and
/// the long-lived ACP server own a config watcher. The ACP watcher starts when
/// the lazy runtime is assembled, so every later prompt reads the newest
/// reloadable snapshot. One-shot, resume, replay, skills, tools, trace, and
/// config return `None`, so they load the startup configuration exactly once.
/// Resolves the configured event-store path into evidence-library input.
pub(crate) fn evidence_paths(
    config: &HarnessConfig,
    root: &std::path::Path,
) -> jessica_evidence::EvidencePaths {
    let database = config.events.path.as_ref().map(|configured| {
        if configured.is_absolute() {
            configured.clone()
        } else {
            root.join(configured)
        }
    });
    jessica_evidence::EvidencePaths::new(database)
}

pub(crate) fn watched_config_path(mode: &Mode, config_path: &Option<PathBuf>) -> Option<PathBuf> {
    match mode {
        Mode::Turn {
            resume: None,
            prompt: None,
        }
        | Mode::Acp => config_path.clone(),
        _ => None,
    }
}

/// Parses process arguments, returning `None` after printing help.
pub(crate) fn parse_args() -> Result<Option<Options>, CliError> {
    parse_args_from(std::env::args().skip(1))
}

/// Parses arguments from an iterator, returning `None` after printing help.
pub(crate) fn parse_args_from(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<Options>, CliError> {
    let mut config = None;
    let mut resume = None;
    let mut prompt_parts = Vec::new();

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_usage();
                return Ok(None);
            }
            "--version" | "-V" => {
                // The workspace version is the single source: the package
                // inherits it, so this reports the same value as the manifests.
                println!("jessica {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => {
                let path = args.next().ok_or(CliError::MissingConfigPath)?;
                set_config(&mut config, PathBuf::from(path))?;
            }
            _ if arg.starts_with("--config=") => {
                let path = arg
                    .strip_prefix("--config=")
                    .filter(|path| !path.is_empty())
                    .ok_or(CliError::MissingConfigPath)?;
                set_config(&mut config, PathBuf::from(path))?;
            }
            "replay" if resume.is_none() && prompt_parts.is_empty() => {
                let Some((session, out)) = parse_replay_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Replay { session, out },
                }));
            }
            "skills" if resume.is_none() && prompt_parts.is_empty() => {
                let Some(command) = parse_skill_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Skills { command },
                }));
            }
            "tools" if resume.is_none() && prompt_parts.is_empty() => {
                let Some(command) = parse_tools_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Tools { command },
                }));
            }
            "policy" if resume.is_none() && prompt_parts.is_empty() => {
                let Some(command) = parse_policy_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Policy { command },
                }));
            }
            "data" if resume.is_none() && prompt_parts.is_empty() => {
                let Some(command) = parse_data_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Data { command },
                }));
            }
            "trace" if resume.is_none() && prompt_parts.is_empty() => {
                let Some(command) = parse_trace_args(args)? else {
                    return Ok(None);
                };
                return Ok(Some(Options {
                    config,
                    mode: Mode::Trace { command },
                }));
            }
            "config" if resume.is_none() && prompt_parts.is_empty() => {
                if let Some(argument) = args.next() {
                    return Err(CliError::InvalidConfigCommand { argument });
                }
                return Ok(Some(Options {
                    config,
                    mode: Mode::Config,
                }));
            }
            "acp" if resume.is_none() && prompt_parts.is_empty() => {
                return parse_acp_args(config, args);
            }
            "--resume" => {
                let id = args.next().ok_or(CliError::MissingResumeSessionId)?;
                set_resume(&mut resume, &id)?;
            }
            _ if arg.starts_with("--resume=") => {
                let id = arg
                    .strip_prefix("--resume=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingResumeSessionId)?;
                set_resume(&mut resume, id)?;
            }
            _ => prompt_parts.push(arg),
        }
    }

    if resume.is_some() && !prompt_parts.is_empty() {
        return Err(CliError::ResumeWithPrompt);
    }

    let prompt = if prompt_parts.is_empty() {
        None
    } else {
        Some(prompt_parts.join(" "))
    };

    Ok(Some(Options {
        config,
        mode: Mode::Turn { resume, prompt },
    }))
}

/// Parses the arguments following the `acp` subcommand.
///
/// The only accepted argument is the configuration flag, in either form. Any
/// other argument is rejected instead of being treated as a prompt: a typo
/// must not silently start a long-lived protocol server with defaults.
pub(crate) fn parse_acp_args(
    mut config: Option<PathBuf>,
    mut args: impl Iterator<Item = String>,
) -> Result<Option<Options>, CliError> {
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_usage();
                return Ok(None);
            }
            "--config" => {
                let path = args.next().ok_or(CliError::MissingConfigPath)?;
                set_config(&mut config, PathBuf::from(path))?;
            }
            _ if arg.starts_with("--config=") => {
                let path = arg
                    .strip_prefix("--config=")
                    .filter(|path| !path.is_empty())
                    .ok_or(CliError::MissingConfigPath)?;
                set_config(&mut config, PathBuf::from(path))?;
            }
            _ => {
                return Err(CliError::UnknownAcpArgument { argument: arg });
            }
        }
    }

    Ok(Some(Options {
        config,
        mode: Mode::Acp,
    }))
}

/// Parses the arguments following the `replay` subcommand.
pub(crate) fn parse_replay_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<(SessionId, PathBuf)>, CliError> {
    let mut session = None;
    let mut out = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_usage();
                return Ok(None);
            }
            "--session" => {
                let id = args.next().ok_or(CliError::MissingReplaySession)?;
                set_replay_session(&mut session, &id)?;
            }
            _ if arg.starts_with("--session=") => {
                let id = arg
                    .strip_prefix("--session=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingReplaySession)?;
                set_replay_session(&mut session, id)?;
            }
            "--out" => {
                let path = args.next().ok_or(CliError::MissingReplayOut)?;
                set_replay_out(&mut out, PathBuf::from(path))?;
            }
            _ if arg.starts_with("--out=") => {
                let path = arg
                    .strip_prefix("--out=")
                    .filter(|path| !path.is_empty())
                    .ok_or(CliError::MissingReplayOut)?;
                set_replay_out(&mut out, PathBuf::from(path))?;
            }
            _ => return Err(CliError::UnknownReplayArgument { argument: arg }),
        }
    }

    let session = session.ok_or(CliError::MissingReplaySession)?;
    let out = out.ok_or(CliError::MissingReplayOut)?;
    Ok(Some((session, out)))
}

/// Parses the arguments following the `skills` subcommand.
pub(crate) fn parse_skill_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<SkillCommand>, CliError> {
    let Some(command) = args.next() else {
        print_skill_usage();
        return Err(CliError::InvalidSkillsCommand {
            message: "missing subcommand".to_owned(),
        });
    };
    if command == "--help" || command == "-h" {
        print_skill_usage();
        return Ok(None);
    }

    match command.as_str() {
        "list" => {
            let mut status = None;
            let mut limit = default_list_limit();
            while let Some(arg) = args.next() {
                if arg == "--help" || arg == "-h" {
                    print_skill_usage();
                    return Ok(None);
                }
                if let Some(value) = arg.strip_prefix("--status=") {
                    set_skill_status(&mut status, value)?;
                    continue;
                }
                if arg == "--status" {
                    let value = args.next().ok_or_else(|| CliError::InvalidSkillsCommand {
                        message: "`--status` requires `draft` or `active`".to_owned(),
                    })?;
                    set_skill_status(&mut status, &value)?;
                    continue;
                }
                if let Some(value) = arg.strip_prefix("--limit=") {
                    set_skill_limit(&mut limit, value)?;
                    continue;
                }
                if arg == "--limit" {
                    let value = args.next().ok_or_else(|| CliError::InvalidSkillsCommand {
                        message: "`--limit` requires a positive integer".to_owned(),
                    })?;
                    set_skill_limit(&mut limit, &value)?;
                    continue;
                }
                return Err(CliError::InvalidSkillsCommand {
                    message: format!("unexpected `skills list` argument `{arg}`"),
                });
            }
            Ok(Some(SkillCommand::List { status, limit }))
        }
        "show" | "activate" | "delete" => {
            let mut id = None;
            for arg in args {
                if arg == "--help" || arg == "-h" {
                    print_skill_usage();
                    return Ok(None);
                }
                if arg.starts_with('-') {
                    return Err(CliError::InvalidSkillsCommand {
                        message: format!("unexpected `skills {command}` argument `{arg}`"),
                    });
                }
                if id.is_some() {
                    return Err(CliError::InvalidSkillsCommand {
                        message: format!("`skills {command}` accepts exactly one id"),
                    });
                }
                id = Some(parse_skill_id(&arg)?);
            }
            let id = id.ok_or_else(|| CliError::InvalidSkillsCommand {
                message: format!("`skills {command}` requires a skill id"),
            })?;
            Ok(Some(match command.as_str() {
                "show" => SkillCommand::Show { id },
                "activate" => SkillCommand::Activate { id },
                _ => SkillCommand::Delete { id },
            }))
        }
        other => Err(CliError::InvalidSkillsCommand {
            message: format!(
                "unknown subcommand `{other}`; expected list, show, activate, or delete"
            ),
        }),
    }
}

/// Parses the arguments following the `tools` subcommand.
///
/// Only `list [--all]` and `inspect <name>` are accepted. Unexpected
/// arguments fail instead of being ignored, so a typo cannot produce a
/// misleading catalog report.
pub(crate) fn parse_tools_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<ToolsCommand>, CliError> {
    let Some(command) = args.next() else {
        return Err(CliError::InvalidToolsCommand {
            message: "missing subcommand; expected `list` or `inspect <name>`".to_owned(),
        });
    };
    if command == "--help" || command == "-h" {
        print_usage();
        return Ok(None);
    }

    match command.as_str() {
        "list" => {
            let mut all = false;
            for arg in args {
                match arg.as_str() {
                    "--help" | "-h" => {
                        print_usage();
                        return Ok(None);
                    }
                    "--all" => all = true,
                    other => {
                        return Err(CliError::InvalidToolsCommand {
                            message: format!("unexpected `tools list` argument `{other}`"),
                        });
                    }
                }
            }
            Ok(Some(ToolsCommand::List { all }))
        }
        "inspect" => {
            let mut name = None;
            for arg in args {
                if arg == "--help" || arg == "-h" {
                    print_usage();
                    return Ok(None);
                }
                if arg.starts_with('-') {
                    return Err(CliError::InvalidToolsCommand {
                        message: format!("unexpected `tools inspect` argument `{arg}`"),
                    });
                }
                if name.is_some() {
                    return Err(CliError::InvalidToolsCommand {
                        message: "`tools inspect` accepts exactly one tool name".to_owned(),
                    });
                }
                name = Some(arg);
            }
            let name = name.ok_or_else(|| CliError::InvalidToolsCommand {
                message: "`tools inspect` requires a tool name".to_owned(),
            })?;
            Ok(Some(ToolsCommand::Inspect { name }))
        }
        other => Err(CliError::InvalidToolsCommand {
            message: format!("unknown subcommand `{other}`; expected `list` or `inspect`"),
        }),
    }
}

/// Parses the arguments following the `policy` subcommand.
///
/// Only `simulate --tool <name> --args <json>` is accepted. Repeated or
/// missing options fail instead of falling back to a default tool or empty
/// arguments.
pub(crate) fn parse_policy_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<PolicyCommand>, CliError> {
    let Some(subcommand) = args.next() else {
        return Err(CliError::InvalidPolicyCommand {
            message: "missing subcommand; expected `simulate`".to_owned(),
        });
    };
    if subcommand == "--help" || subcommand == "-h" {
        print_usage();
        return Ok(None);
    }
    if subcommand != "simulate" {
        return Err(CliError::InvalidPolicyCommand {
            message: format!("unknown subcommand `{subcommand}`; expected `simulate`"),
        });
    }

    let mut tool = None;
    let mut arguments = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_usage();
                return Ok(None);
            }
            "--tool" => {
                let value = args.next().ok_or(CliError::InvalidPolicyCommand {
                    message: "`policy simulate --tool` requires a tool name".to_owned(),
                })?;
                if tool.is_some() {
                    return Err(CliError::InvalidPolicyCommand {
                        message: "`--tool` may be given only once".to_owned(),
                    });
                }
                tool = Some(value);
            }
            _ if arg.starts_with("--tool=") => {
                let value = arg
                    .strip_prefix("--tool=")
                    .filter(|value| !value.is_empty())
                    .ok_or(CliError::InvalidPolicyCommand {
                        message: "`--tool` requires a tool name".to_owned(),
                    })?;
                if tool.is_some() {
                    return Err(CliError::InvalidPolicyCommand {
                        message: "`--tool` may be given only once".to_owned(),
                    });
                }
                tool = Some(value.to_owned());
            }
            "--args" => {
                let value = args.next().ok_or(CliError::InvalidPolicyCommand {
                    message: "`policy simulate --args` requires a JSON object".to_owned(),
                })?;
                if arguments.is_some() {
                    return Err(CliError::InvalidPolicyCommand {
                        message: "`--args` may be given only once".to_owned(),
                    });
                }
                arguments = Some(value);
            }
            _ if arg.starts_with("--args=") => {
                let value = arg
                    .strip_prefix("--args=")
                    .filter(|value| !value.is_empty())
                    .ok_or(CliError::InvalidPolicyCommand {
                        message: "`policy simulate --args` requires a JSON object".to_owned(),
                    })?;
                if arguments.is_some() {
                    return Err(CliError::InvalidPolicyCommand {
                        message: "`--args` may be given only once".to_owned(),
                    });
                }
                arguments = Some(value.to_owned());
            }
            other => {
                return Err(CliError::InvalidPolicyCommand {
                    message: format!("unexpected `policy simulate` argument `{other}`"),
                });
            }
        }
    }

    Ok(Some(PolicyCommand::Simulate {
        tool: tool.ok_or_else(|| CliError::InvalidPolicyCommand {
            message: "`policy simulate` requires `--tool <name>`".to_owned(),
        })?,
        args: arguments.ok_or_else(|| CliError::InvalidPolicyCommand {
            message: "`policy simulate` requires `--args '<json>'`".to_owned(),
        })?,
    }))
}

/// Parses the arguments following the `trace` subcommand.
pub(crate) fn parse_trace_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let Some(subcommand) = args.next() else {
        print_trace_usage();
        return Err(CliError::InvalidTraceCommand {
            message: "missing subcommand".to_owned(),
        });
    };
    if subcommand == "--help" || subcommand == "-h" {
        print_trace_usage();
        return Ok(None);
    }

    match subcommand.as_str() {
        "verify" => parse_trace_verify_args(args),
        "audit" => parse_trace_audit_args(args),
        "digest" => parse_trace_digest_args(args),
        "sign" => parse_trace_sign_args(args),
        "export" => parse_trace_export_args(args),
        "verify-bundle" => parse_trace_verify_bundle_args(args),
        "prune" => parse_trace_prune_args(args),
        "forget" => parse_trace_forget_args(args),
        "keygen" => parse_trace_keygen_args(args),
        "key" => parse_trace_key_args(args),
        other => Err(CliError::InvalidTraceCommand {
            message: format!(
                "unknown subcommand `{other}`; expected verify, audit, digest, sign, export, verify-bundle, prune, forget, keygen, or key"
            ),
        }),
    }
}

/// Parses the arguments following `trace audit`.
pub(crate) fn parse_trace_audit_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut json = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id)?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id.to_owned())?;
            }
            "--json" => json = true,
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace audit` argument `{arg}`"),
                });
            }
        }
    }
    Ok(Some(TraceCommand::Audit { turn, json }))
}

/// Parses the arguments following `trace verify`.
///
/// `--turn` and `--all` are mutually exclusive; exactly one is required.
/// `--allow-open` is accepted only with `--all`, because a single requested turn
/// is either complete or not and must not be silently downgraded. Replay accepts
/// either selection, but not `--allow-open`: replay requires a closed trace.
pub(crate) fn parse_trace_verify_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut all = false;
    let mut json = false;
    let mut allow_open = false;
    let mut allow_pruned = false;
    let mut replay = false;
    let mut signatures = Vec::new();
    let mut public_key = None;
    let mut trust_dir = None;
    let mut require_signature = false;
    let mut expect = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id)?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id.to_owned())?;
            }
            "--expect" => {
                let digest = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--expect` requires a digest".to_owned(),
                })?;
                set_trace_expect(&mut expect, &digest)?;
            }
            _ if arg.starts_with("--expect=") => {
                let digest =
                    arg.strip_prefix("--expect=")
                        .ok_or_else(|| CliError::InvalidTraceCommand {
                            message: "`--expect` requires a digest".to_owned(),
                        })?;
                set_trace_expect(&mut expect, digest)?;
            }
            "--all" => all = true,
            "--json" => json = true,
            "--allow-open" => allow_open = true,
            "--allow-pruned" => allow_pruned = true,
            "--replay" => replay = true,
            "--require-signature" => require_signature = true,
            "--signature" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--signature` requires a path".to_owned(),
                })?;
                signatures.push(PathBuf::from(path));
            }
            _ if arg.starts_with("--signature=") => {
                let path = arg.strip_prefix("--signature=").unwrap_or_default();
                if path.is_empty() {
                    return Err(CliError::InvalidTraceCommand {
                        message: "`--signature` requires a path".to_owned(),
                    });
                }
                signatures.push(PathBuf::from(path));
            }
            "--public-key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--public-key` requires a path".to_owned(),
                })?;
                set_once(&mut public_key, PathBuf::from(path), "--public-key")?;
            }
            _ if arg.starts_with("--public-key=") => {
                let path = arg
                    .strip_prefix("--public-key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--public-key` requires a path".to_owned(),
                    })?;
                set_once(&mut public_key, PathBuf::from(path), "--public-key")?;
            }
            "--trust-dir" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--trust-dir` requires a path".to_owned(),
                })?;
                set_once(&mut trust_dir, PathBuf::from(path), "--trust-dir")?;
            }
            _ if arg.starts_with("--trust-dir=") => {
                let path = arg
                    .strip_prefix("--trust-dir=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--trust-dir` requires a path".to_owned(),
                    })?;
                set_once(&mut trust_dir, PathBuf::from(path), "--trust-dir")?;
            }
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace verify` argument `{arg}`"),
                });
            }
        }
    }

    if all && turn.is_some() {
        return Err(CliError::TraceSelectionConflict);
    }
    if allow_open && !all {
        return Err(CliError::InvalidTraceCommand {
            message: "`--allow-open` requires `--all`".to_owned(),
        });
    }

    let selection = match (turn, all) {
        (Some(turn), false) => TraceSelection::Turn(turn),
        (None, true) => TraceSelection::All,
        _ => return Err(CliError::MissingTraceSelection),
    };
    if replay && allow_open {
        return Err(CliError::InvalidTraceCommand {
            message: "`--allow-open` cannot be combined with `--replay`".to_owned(),
        });
    }
    if expect.is_some() && !matches!(selection, TraceSelection::Turn(_)) {
        return Err(CliError::InvalidTraceCommand {
            message: "`--expect` requires `--turn`".to_owned(),
        });
    }
    if public_key.is_some() && trust_dir.is_some() {
        return Err(CliError::InvalidTraceCommand {
            message: "`--public-key` cannot be combined with `--trust-dir`".to_owned(),
        });
    }
    let trust = match (public_key, trust_dir) {
        (Some(path), None) => TrustOptions::PublicKey(path),
        (None, Some(path)) => TrustOptions::Directory(path),
        (None, None) => TrustOptions::None,
        (Some(_), Some(_)) => unreachable!("the conflict was rejected above"),
    };
    Ok(Some(TraceCommand::Verify {
        selection,
        json,
        allow_open,
        allow_pruned,
        replay,
        expect,
        signatures,
        trust,
        require_signature,
    }))
}

/// Parses the arguments following `trace digest`.
///
/// `--turn` and `--all` are mutually exclusive; exactly one is required.
pub(crate) fn parse_trace_digest_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut all = false;
    let mut json = false;
    let mut include_pruned = false;
    let mut allow_pruned = false;
    let mut sign = false;
    let mut key = None;
    let mut signature_out = None;
    let mut force = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id)?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id.to_owned())?;
            }
            "--all" => all = true,
            "--json" => json = true,
            "--include-pruned" => include_pruned = true,
            "--allow-pruned" => allow_pruned = true,
            "--sign" => sign = true,
            "--key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace digest --key` requires a path".to_owned(),
                })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            _ if arg.starts_with("--key=") => {
                let path = arg
                    .strip_prefix("--key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace digest --key` requires a path".to_owned(),
                    })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            "--signature-out" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace digest --signature-out` requires a path".to_owned(),
                })?;
                set_once(&mut signature_out, PathBuf::from(path), "--signature-out")?;
            }
            _ if arg.starts_with("--signature-out=") => {
                let path = arg
                    .strip_prefix("--signature-out=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace digest --signature-out` requires a path".to_owned(),
                    })?;
                set_once(&mut signature_out, PathBuf::from(path), "--signature-out")?;
            }
            "--force" => force = true,
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace digest` argument `{arg}`"),
                });
            }
        }
    }

    if all && turn.is_some() {
        return Err(CliError::TraceSelectionConflict);
    }
    if include_pruned && !all {
        return Err(CliError::InvalidTraceCommand {
            message: "`--include-pruned` requires `--all`".to_owned(),
        });
    }
    if !sign && (key.is_some() || signature_out.is_some() || force) {
        return Err(CliError::InvalidTraceCommand {
            message: "`--key`, `--signature-out`, and `--force` require `--sign`".to_owned(),
        });
    }
    if sign && all && !include_pruned {
        return Err(CliError::InvalidTraceCommand {
            message: "`trace digest --sign --all` requires --include-pruned".to_owned(),
        });
    }
    let sign = if sign {
        let key = key.ok_or_else(|| CliError::InvalidTraceCommand {
            message: "`trace digest --sign` requires --key <path>".to_owned(),
        })?;
        let out = signature_out.ok_or_else(|| CliError::InvalidTraceCommand {
            message: "`trace digest --sign` requires --signature-out <path>".to_owned(),
        })?;
        Some(jessica_evidence::trace_digest::DigestSignOptions { key, out, force })
    } else {
        None
    };
    let selection = match (turn, all) {
        (Some(turn), false) => TraceSelection::Turn(turn),
        (None, true) => TraceSelection::All,
        _ => return Err(CliError::MissingTraceSelection),
    };
    Ok(Some(TraceCommand::Digest {
        selection,
        json,
        include_pruned,
        allow_pruned,
        sign,
    }))
}

/// Parses the arguments following `trace sign`.
pub(crate) fn parse_trace_sign_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut all = false;
    let mut include_pruned = false;
    let mut key = None;
    let mut out = None;
    let mut force = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id)?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id.to_owned())?;
            }
            "--all" => all = true,
            "--include-pruned" => include_pruned = true,
            "--key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace sign --key` requires a path".to_owned(),
                })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            _ if arg.starts_with("--key=") => {
                let path = arg
                    .strip_prefix("--key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace sign --key` requires a path".to_owned(),
                    })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            "--out" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace sign --out` requires a path".to_owned(),
                })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            _ if arg.starts_with("--out=") => {
                let path = arg
                    .strip_prefix("--out=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace sign --out` requires a path".to_owned(),
                    })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            "--force" => force = true,
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace sign` argument `{arg}`"),
                });
            }
        }
    }
    if all && turn.is_some() {
        return Err(CliError::TraceSelectionConflict);
    }
    if include_pruned && !all {
        return Err(CliError::InvalidTraceCommand {
            message: "`--include-pruned` requires `--all`".to_owned(),
        });
    }
    let selection = match (turn, all) {
        (Some(turn), false) => TraceSelection::Turn(turn),
        (None, true) => TraceSelection::All,
        _ => return Err(CliError::MissingTraceSelection),
    };
    let key = key.ok_or_else(|| CliError::InvalidTraceCommand {
        message: "`trace sign` requires --key <path>".to_owned(),
    })?;
    Ok(Some(TraceCommand::Sign {
        selection,
        include_pruned,
        key,
        out,
        force,
    }))
}

/// Parses the arguments following `trace export`.
///
/// `--turn` and `--all` are mutually exclusive; `--out` is required. As with
/// verification, `--allow-open` is accepted only with `--all`.
pub(crate) fn parse_trace_export_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut all = false;
    let mut out = None;
    let mut allow_open = false;
    let mut sign = false;
    let mut key = None;
    let mut manifest = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id)?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_trace_turn(&mut turn, id.to_owned())?;
            }
            "--out" => {
                let path = args.next().ok_or(CliError::MissingTraceExportOut)?;
                set_trace_export_out(&mut out, PathBuf::from(path))?;
            }
            _ if arg.starts_with("--out=") => {
                let path = arg
                    .strip_prefix("--out=")
                    .filter(|path| !path.is_empty())
                    .ok_or(CliError::MissingTraceExportOut)?;
                set_trace_export_out(&mut out, PathBuf::from(path))?;
            }
            "--all" => all = true,
            "--allow-open" => allow_open = true,
            "--sign" => sign = true,
            "--manifest" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace export --manifest` requires a path".to_owned(),
                })?;
                set_once(&mut manifest, PathBuf::from(path), "--manifest")?;
            }
            _ if arg.starts_with("--manifest=") => {
                let path = arg
                    .strip_prefix("--manifest=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace export --manifest` requires a path".to_owned(),
                    })?;
                set_once(&mut manifest, PathBuf::from(path), "--manifest")?;
            }
            "--key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace export --key` requires a path".to_owned(),
                })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            _ if arg.starts_with("--key=") => {
                let path = arg
                    .strip_prefix("--key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace export --key` requires a path".to_owned(),
                    })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace export` argument `{arg}`"),
                });
            }
        }
    }

    if all && turn.is_some() {
        return Err(CliError::TraceSelectionConflict);
    }
    if allow_open && !all {
        return Err(CliError::InvalidTraceCommand {
            message: "`--allow-open` requires `--all`".to_owned(),
        });
    }
    let selection = match (turn, all) {
        (Some(turn), false) => TraceSelection::Turn(turn),
        (None, true) => TraceSelection::All,
        _ => return Err(CliError::MissingTraceSelection),
    };
    let out = out.ok_or(CliError::MissingTraceExportOut)?;
    if manifest.is_some() && !all {
        return Err(CliError::InvalidTraceCommand {
            message: "`trace export --manifest` requires `--all`".to_owned(),
        });
    }
    if !sign && key.is_some() {
        return Err(CliError::InvalidTraceCommand {
            message: "`trace export --key` requires `--sign`".to_owned(),
        });
    }
    let sign = if sign {
        Some(key.ok_or_else(|| CliError::InvalidTraceCommand {
            message: "`trace export --sign` requires --key <path>".to_owned(),
        })?)
    } else {
        None
    };
    Ok(Some(TraceCommand::Export {
        selection,
        out,
        allow_open,
        sign,
        manifest,
    }))
}

/// Parses the arguments following `trace verify-bundle`.
///
/// The command is offline: `--bundle` names the portable evidence package and
/// no `[events]` path is consulted. `--replay` is deliberately rejected until
/// bundle replay is implemented.
pub(crate) fn parse_trace_verify_bundle_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut bundle = None;
    let mut json = false;
    let mut allow_open = false;
    let mut expect = None;
    let mut signatures = Vec::new();
    let mut public_key = None;
    let mut trust_dir = None;
    let mut require_signature = false;
    let mut manifest: Option<PathBuf> = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--bundle" => {
                let path = args.next().ok_or(CliError::MissingTraceBundle)?;
                set_trace_bundle(&mut bundle, PathBuf::from(path))?;
            }
            _ if arg.starts_with("--bundle=") => {
                let path = arg
                    .strip_prefix("--bundle=")
                    .filter(|path| !path.is_empty())
                    .ok_or(CliError::MissingTraceBundle)?;
                set_trace_bundle(&mut bundle, PathBuf::from(path))?;
            }
            "--json" => json = true,
            "--allow-open" => allow_open = true,
            "--expect" => {
                let digest = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--expect` requires a digest".to_owned(),
                })?;
                set_trace_expect(&mut expect, &digest)?;
            }
            _ if arg.starts_with("--expect=") => {
                let digest =
                    arg.strip_prefix("--expect=")
                        .ok_or_else(|| CliError::InvalidTraceCommand {
                            message: "`--expect` requires a digest".to_owned(),
                        })?;
                set_trace_expect(&mut expect, digest)?;
            }
            "--replay" => {
                return Err(CliError::InvalidTraceCommand {
                    message: "`--replay` is not supported with `trace verify-bundle`".to_owned(),
                });
            }
            "--require-signature" => require_signature = true,
            "--manifest" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace verify-bundle --manifest` requires a path".to_owned(),
                })?;
                set_once(&mut manifest, PathBuf::from(path), "--manifest")?;
            }
            _ if arg.starts_with("--manifest=") => {
                let path = arg
                    .strip_prefix("--manifest=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace verify-bundle --manifest` requires a path".to_owned(),
                    })?;
                set_once(&mut manifest, PathBuf::from(path), "--manifest")?;
            }
            "--signature" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--signature` requires a path".to_owned(),
                })?;
                signatures.push(PathBuf::from(path));
            }
            _ if arg.starts_with("--signature=") => {
                let path = arg
                    .strip_prefix("--signature=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--signature` requires a path".to_owned(),
                    })?;
                signatures.push(PathBuf::from(path));
            }
            "--public-key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--public-key` requires a path".to_owned(),
                })?;
                set_once(&mut public_key, PathBuf::from(path), "--public-key")?;
            }
            _ if arg.starts_with("--public-key=") => {
                let path = arg
                    .strip_prefix("--public-key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--public-key` requires a path".to_owned(),
                    })?;
                set_once(&mut public_key, PathBuf::from(path), "--public-key")?;
            }
            "--trust-dir" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--trust-dir` requires a path".to_owned(),
                })?;
                set_once(&mut trust_dir, PathBuf::from(path), "--trust-dir")?;
            }
            _ if arg.starts_with("--trust-dir=") => {
                let path = arg
                    .strip_prefix("--trust-dir=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--trust-dir` requires a path".to_owned(),
                    })?;
                set_once(&mut trust_dir, PathBuf::from(path), "--trust-dir")?;
            }
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace verify-bundle` argument `{arg}`"),
                });
            }
        }
    }

    if public_key.is_some() && trust_dir.is_some() {
        return Err(CliError::InvalidTraceCommand {
            message: "`--public-key` cannot be combined with `--trust-dir`".to_owned(),
        });
    }
    let trust = match (public_key, trust_dir) {
        (Some(path), None) => TrustOptions::PublicKey(path),
        (None, Some(path)) => TrustOptions::Directory(path),
        (None, None) => TrustOptions::None,
        (Some(_), Some(_)) => unreachable!("the conflict was rejected above"),
    };
    let bundle = bundle.ok_or(CliError::MissingTraceBundle)?;
    Ok(Some(TraceCommand::VerifyBundle {
        bundle,
        json,
        allow_open,
        expect,
        signatures,
        trust,
        require_signature,
        manifest,
    }))
}

/// Parses the arguments following `trace prune`.
///
/// Exactly one of `--older-than`, `--keep`, or `--max-bytes` is required.
/// Non-dry-run deletion also requires `--yes`.
pub(crate) fn parse_trace_prune_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut older_than = None;
    let mut keep = None;
    let mut max_bytes = None;
    let mut dry_run = false;
    let mut json = false;
    let mut yes = false;
    let mut reason = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--older-than" => {
                let value = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--older-than` requires a duration".to_owned(),
                })?;
                set_once(&mut older_than, parse_duration_ms(&value)?, "--older-than")?;
            }
            _ if arg.starts_with("--older-than=") => {
                let value = arg
                    .strip_prefix("--older-than=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--older-than` requires a duration".to_owned(),
                    })?;
                set_once(&mut older_than, parse_duration_ms(value)?, "--older-than")?;
            }
            "--keep" => {
                let value = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--keep` requires a turn count".to_owned(),
                })?;
                set_once(&mut keep, parse_usize(&value, "--keep")?, "--keep")?;
            }
            _ if arg.starts_with("--keep=") => {
                let value = arg
                    .strip_prefix("--keep=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--keep` requires a turn count".to_owned(),
                    })?;
                set_once(&mut keep, parse_usize(value, "--keep")?, "--keep")?;
            }
            "--max-bytes" => {
                let value = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--max-bytes` requires a byte budget".to_owned(),
                })?;
                set_once(
                    &mut max_bytes,
                    parse_u64(&value, "--max-bytes")?,
                    "--max-bytes",
                )?;
            }
            _ if arg.starts_with("--max-bytes=") => {
                let value = arg
                    .strip_prefix("--max-bytes=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--max-bytes` requires a byte budget".to_owned(),
                    })?;
                set_once(
                    &mut max_bytes,
                    parse_u64(value, "--max-bytes")?,
                    "--max-bytes",
                )?;
            }
            "--dry-run" => dry_run = true,
            "--json" => json = true,
            "--yes" => yes = true,
            "--reason" => {
                let value = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--reason` requires a value".to_owned(),
                })?;
                set_once(&mut reason, value, "--reason")?;
            }
            _ if arg.starts_with("--reason=") => {
                let value = arg
                    .strip_prefix("--reason=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--reason` requires a value".to_owned(),
                    })?;
                set_once(&mut reason, value.to_owned(), "--reason")?;
            }
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace prune` argument `{arg}`"),
                });
            }
        }
    }

    let selection = match (older_than, keep, max_bytes) {
        (Some(ms), None, None) => PruneSelection::OlderThan(ms),
        (None, Some(count), None) => PruneSelection::Keep(count),
        (None, None, Some(bytes)) => PruneSelection::MaxBytes(bytes),
        (None, None, None) => {
            return Err(CliError::InvalidTraceCommand {
                message: "`trace prune` requires one of --older-than, --keep, or --max-bytes"
                    .to_owned(),
            });
        }
        _ => {
            return Err(CliError::InvalidTraceCommand {
                message: "`trace prune` accepts only one of --older-than, --keep, or --max-bytes"
                    .to_owned(),
            });
        }
    };
    let reason = reason.unwrap_or_else(|| "retention".to_owned());
    validate_lifecycle_reason(&reason)?;
    Ok(Some(TraceCommand::Prune {
        selection,
        dry_run,
        json,
        yes,
        reason,
    }))
}

/// Parses the arguments following `trace forget`.
///
/// Exactly one of `--turn` or `--session` is required, `--reason` is required,
/// and non-dry-run deletion also requires `--yes`.
pub(crate) fn parse_trace_forget_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut turn = None;
    let mut session = None;
    let mut dry_run = false;
    let mut json = false;
    let mut yes = false;
    let mut reason = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--turn" => {
                let id = args.next().ok_or(CliError::MissingTraceTurn)?;
                set_once(&mut turn, id, "--turn")?;
            }
            _ if arg.starts_with("--turn=") => {
                let id = arg
                    .strip_prefix("--turn=")
                    .filter(|id| !id.is_empty())
                    .ok_or(CliError::MissingTraceTurn)?;
                set_once(&mut turn, id.to_owned(), "--turn")?;
            }
            "--session" => {
                let id = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--session` requires a session id".to_owned(),
                })?;
                set_once(&mut session, id, "--session")?;
            }
            _ if arg.starts_with("--session=") => {
                let id = arg
                    .strip_prefix("--session=")
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--session` requires a session id".to_owned(),
                    })?;
                set_once(&mut session, id.to_owned(), "--session")?;
            }
            "--dry-run" => dry_run = true,
            "--json" => json = true,
            "--yes" => yes = true,
            "--reason" => {
                let value = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`--reason` requires a value".to_owned(),
                })?;
                set_once(&mut reason, value, "--reason")?;
            }
            _ if arg.starts_with("--reason=") => {
                let value = arg
                    .strip_prefix("--reason=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`--reason` requires a value".to_owned(),
                    })?;
                set_once(&mut reason, value.to_owned(), "--reason")?;
            }
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace forget` argument `{arg}`"),
                });
            }
        }
    }

    let selection = match (turn, session) {
        (Some(turn), None) => ForgetSelection::Turn(turn),
        (None, Some(session)) => ForgetSelection::Session(session),
        (None, None) => {
            return Err(CliError::InvalidTraceCommand {
                message: "`trace forget` requires either --turn or --session".to_owned(),
            });
        }
        (Some(_), Some(_)) => {
            return Err(CliError::InvalidTraceCommand {
                message: "`trace forget` accepts either --turn or --session, not both".to_owned(),
            });
        }
    };
    let reason = reason.ok_or_else(|| CliError::InvalidTraceCommand {
        message: "`trace forget` requires --reason".to_owned(),
    })?;
    validate_lifecycle_reason(&reason)?;
    Ok(Some(TraceCommand::Forget {
        selection,
        dry_run,
        json,
        yes,
        reason,
    }))
}

/// Parses the arguments following `trace keygen`.
pub(crate) fn parse_trace_keygen_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut out = None;
    let mut force = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--out" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace keygen --out` requires a path".to_owned(),
                })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            _ if arg.starts_with("--out=") => {
                let path = arg
                    .strip_prefix("--out=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace keygen --out` requires a path".to_owned(),
                    })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            "--force" => force = true,
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace keygen` argument `{arg}`"),
                });
            }
        }
    }
    let out = out.ok_or_else(|| CliError::InvalidTraceCommand {
        message: "`trace keygen` requires --out <path>".to_owned(),
    })?;
    Ok(Some(TraceCommand::Keygen { out, force }))
}

/// Parses the arguments following `trace key`.
pub(crate) fn parse_trace_key_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let Some(subcommand) = args.next() else {
        print_trace_usage();
        return Err(CliError::InvalidTraceCommand {
            message: "`trace key` requires a subcommand; expected `export-public`".to_owned(),
        });
    };
    if subcommand == "--help" || subcommand == "-h" {
        print_trace_usage();
        return Ok(None);
    }
    match subcommand.as_str() {
        "export-public" => parse_trace_key_export_args(args),
        other => Err(CliError::InvalidTraceCommand {
            message: format!("unknown `trace key` subcommand `{other}`; expected `export-public`"),
        }),
    }
}

/// Parses the arguments following `trace key export-public`.
pub(crate) fn parse_trace_key_export_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<TraceCommand>, CliError> {
    let mut key = None;
    let mut out = None;
    let mut force = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_trace_usage();
                return Ok(None);
            }
            "--key" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace key export-public --key` requires a path".to_owned(),
                })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            _ if arg.starts_with("--key=") => {
                let path = arg
                    .strip_prefix("--key=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace key export-public --key` requires a path".to_owned(),
                    })?;
                set_once(&mut key, PathBuf::from(path), "--key")?;
            }
            "--out" => {
                let path = args.next().ok_or_else(|| CliError::InvalidTraceCommand {
                    message: "`trace key export-public --out` requires a path".to_owned(),
                })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            _ if arg.starts_with("--out=") => {
                let path = arg
                    .strip_prefix("--out=")
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "`trace key export-public --out` requires a path".to_owned(),
                    })?;
                set_once(&mut out, PathBuf::from(path), "--out")?;
            }
            "--force" => force = true,
            _ => {
                return Err(CliError::InvalidTraceCommand {
                    message: format!("unexpected `trace key export-public` argument `{arg}`"),
                });
            }
        }
    }
    let key = key.ok_or_else(|| CliError::InvalidTraceCommand {
        message: "`trace key export-public` requires --key <path>".to_owned(),
    })?;
    Ok(Some(TraceCommand::ExportPublic { key, out, force }))
}

pub(crate) fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::InvalidTraceCommand {
            message: format!("`{name}` may be given only once"),
        });
    }
    *slot = Some(value);
    Ok(())
}

pub(crate) fn parse_usize(value: &str, name: &str) -> Result<usize, CliError> {
    value.parse().map_err(|_| CliError::InvalidTraceCommand {
        message: format!("`{name}` requires a non-negative integer"),
    })
}

pub(crate) fn parse_u64(value: &str, name: &str) -> Result<u64, CliError> {
    value.parse().map_err(|_| CliError::InvalidTraceCommand {
        message: format!("`{name}` requires a non-negative integer"),
    })
}

pub(crate) fn validate_lifecycle_reason(reason: &str) -> Result<(), CliError> {
    if reason.trim().is_empty() {
        return Err(CliError::InvalidTraceCommand {
            message: "the lifecycle reason must not be empty".to_owned(),
        });
    }
    if reason.len() > 512 {
        return Err(CliError::InvalidTraceCommand {
            message: "the lifecycle reason must not exceed 512 bytes".to_owned(),
        });
    }
    Ok(())
}

pub(crate) fn set_trace_export_out(
    slot: &mut Option<PathBuf>,
    path: PathBuf,
) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateTraceExportOut);
    }
    *slot = Some(path);
    Ok(())
}

pub(crate) fn set_trace_bundle(slot: &mut Option<PathBuf>, path: PathBuf) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateTraceBundle);
    }
    *slot = Some(path);
    Ok(())
}

/// Validates and normalizes an expected digest.
pub(crate) fn set_trace_expect(slot: &mut Option<String>, digest: &str) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::InvalidTraceCommand {
            message: "`--expect` may be given only once".to_owned(),
        });
    }
    if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(CliError::InvalidTraceCommand {
            message: "`--expect` requires exactly 64 hexadecimal characters".to_owned(),
        });
    }
    *slot = Some(digest.to_ascii_lowercase());
    Ok(())
}

pub(crate) fn set_trace_turn(slot: &mut Option<String>, id: String) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateTraceTurn);
    }
    if id.is_empty() {
        return Err(CliError::MissingTraceTurn);
    }
    *slot = Some(id);
    Ok(())
}

pub(crate) fn set_skill_status(
    slot: &mut Option<SkillStatus>,
    value: &str,
) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::InvalidSkillsCommand {
            message: "`--status` may be given only once".to_owned(),
        });
    }
    *slot = Some(match value {
        "draft" => SkillStatus::Draft,
        "active" => SkillStatus::Active,
        other => {
            return Err(CliError::InvalidSkillsCommand {
                message: format!("unknown skill status `{other}`; expected `draft` or `active`"),
            });
        }
    });
    Ok(())
}

pub(crate) fn set_skill_limit(slot: &mut usize, value: &str) -> Result<(), CliError> {
    if *slot != default_list_limit() {
        return Err(CliError::InvalidSkillsCommand {
            message: "`--limit` may be given only once".to_owned(),
        });
    }
    let parsed = value
        .parse::<usize>()
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| CliError::InvalidSkillsCommand {
            message: format!("invalid `--limit` value `{value}`; expected a positive integer"),
        })?;
    *slot = parsed;
    Ok(())
}

pub(crate) fn parse_skill_id(value: &str) -> Result<SkillId, CliError> {
    let parsed = value
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| CliError::InvalidSkillsCommand {
            message: format!("invalid skill id `{value}`; expected a positive integer"),
        })?;
    Ok(SkillId::from_raw(parsed))
}

pub(crate) fn print_skill_usage() {
    println!(
        "Usage: jessica [--config <path>] skills <command>\n\
         \n\
         Commands:\n\
         \x20 list [--status draft|active] [--limit <n>]  List live skills\n\
         \x20 show <id>                                 Show one skill\n\
         \x20 activate <id>                             Activate a draft\n\
         \x20 delete <id>                               Soft-delete a skill\n\
         \n\
         Review commands require `[skills] enabled = true`. They never call the\n\
         model, load wasm tools, or use the network."
    );
}

/// Parses the arguments following the `data` subcommand.
pub(crate) fn parse_data_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<DataCommand>, CliError> {
    let Some(subcommand) = args.next() else {
        print_data_usage();
        return Err(CliError::InvalidDataCommand {
            message: "missing subcommand; expected `forget`".to_owned(),
        });
    };
    if subcommand == "--help" || subcommand == "-h" {
        print_data_usage();
        return Ok(None);
    }
    match subcommand.as_str() {
        "forget" => parse_data_forget_args(args),
        "prune" => parse_data_prune_args(args),
        other => Err(CliError::InvalidDataCommand {
            message: format!("unknown `data` subcommand `{other}`; expected `forget` or `prune`"),
        }),
    }
}

/// Parses the arguments following `data forget`.
pub(crate) fn parse_data_forget_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<DataCommand>, CliError> {
    let mut session = None;
    let mut artifact = None;
    let mut reason = None;
    let mut dry_run = false;
    let mut yes = false;
    let mut json = false;
    let mut operation = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_data_usage();
                return Ok(None);
            }
            "--session" => {
                let value = args.next().ok_or_else(|| CliError::InvalidDataCommand {
                    message: "`--session` requires an id".to_owned(),
                })?;
                set_once(&mut session, value, "--session")?;
            }
            _ if arg.starts_with("--session=") => {
                let value = arg
                    .strip_prefix("--session=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidDataCommand {
                        message: "`--session` requires an id".to_owned(),
                    })?;
                set_once(&mut session, value.to_owned(), "--session")?;
            }
            "--artifact" => {
                let value = args.next().ok_or_else(|| CliError::InvalidDataCommand {
                    message: "`--artifact` requires a digest".to_owned(),
                })?;
                set_once(&mut artifact, value, "--artifact")?;
            }
            _ if arg.starts_with("--artifact=") => {
                let value = arg
                    .strip_prefix("--artifact=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidDataCommand {
                        message: "`--artifact` requires a digest".to_owned(),
                    })?;
                set_once(&mut artifact, value.to_owned(), "--artifact")?;
            }
            "--reason" => {
                let value = args.next().ok_or_else(|| CliError::InvalidDataCommand {
                    message: "`--reason` requires a value".to_owned(),
                })?;
                set_once(&mut reason, value, "--reason")?;
            }
            _ if arg.starts_with("--reason=") => {
                let value = arg
                    .strip_prefix("--reason=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidDataCommand {
                        message: "`--reason` requires a value".to_owned(),
                    })?;
                set_once(&mut reason, value.to_owned(), "--reason")?;
            }
            "--operation" => {
                let value = args.next().ok_or_else(|| CliError::InvalidDataCommand {
                    message: "`--operation` requires an id".to_owned(),
                })?;
                set_once(&mut operation, value, "--operation")?;
            }
            _ if arg.starts_with("--operation=") => {
                let value = arg
                    .strip_prefix("--operation=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidDataCommand {
                        message: "`--operation` requires an id".to_owned(),
                    })?;
                set_once(&mut operation, value.to_owned(), "--operation")?;
            }
            "--dry-run" => dry_run = true,
            "--yes" => yes = true,
            "--json" => json = true,
            _ => {
                return Err(CliError::InvalidDataCommand {
                    message: format!("unexpected `data forget` argument `{arg}`"),
                });
            }
        }
    }
    let selection = match (session, artifact) {
        (Some(session), None) => DataForgetSelection::Session(session),
        (None, Some(artifact)) => DataForgetSelection::Artifact(artifact),
        (None, None) => {
            return Err(CliError::InvalidDataCommand {
                message: "`data forget` requires either --session or --artifact".to_owned(),
            });
        }
        (Some(_), Some(_)) => {
            return Err(CliError::InvalidDataCommand {
                message: "`data forget` accepts either --session or --artifact, not both"
                    .to_owned(),
            });
        }
    };
    let reason = reason.ok_or_else(|| CliError::InvalidDataCommand {
        message: "`data forget` requires --reason".to_owned(),
    })?;
    Ok(Some(DataCommand::Forget(ForgetOptions {
        selection,
        reason,
        dry_run,
        yes,
        json,
        operation,
    })))
}

/// Parses the arguments following `data prune`.
pub(crate) fn parse_data_prune_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<DataCommand>, CliError> {
    let mut memory = false;
    let mut skills = false;
    let mut acp = false;
    let mut artifacts = false;
    let mut older_than_ms = None;
    let mut dry_run = false;
    let mut yes = false;
    let mut json = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_data_usage();
                return Ok(None);
            }
            "--memory" => memory = true,
            "--skills" => skills = true,
            "--acp" => acp = true,
            "--artifacts" => artifacts = true,
            "--older-than" => {
                let value = args.next().ok_or_else(|| CliError::InvalidDataCommand {
                    message: "`--older-than` requires a duration".to_owned(),
                })?;
                set_once(
                    &mut older_than_ms,
                    parse_duration_ms(&value)?,
                    "--older-than",
                )?;
            }
            _ if arg.starts_with("--older-than=") => {
                let value = arg
                    .strip_prefix("--older-than=")
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| CliError::InvalidDataCommand {
                        message: "`--older-than` requires a duration".to_owned(),
                    })?;
                set_once(
                    &mut older_than_ms,
                    parse_duration_ms(value)?,
                    "--older-than",
                )?;
            }
            "--dry-run" => dry_run = true,
            "--yes" => yes = true,
            "--json" => json = true,
            _ => {
                return Err(CliError::InvalidDataCommand {
                    message: format!("unexpected `data prune` argument `{arg}`"),
                });
            }
        }
    }
    if !(memory || skills || acp || artifacts) {
        return Err(CliError::InvalidDataCommand {
            message:
                "`data prune` requires at least one of --memory, --skills, --acp, or --artifacts"
                    .to_owned(),
        });
    }
    if (memory || skills || acp) && older_than_ms.is_none() {
        return Err(CliError::InvalidDataCommand {
            message: "`data prune --memory/--skills/--acp` requires --older-than".to_owned(),
        });
    }
    Ok(Some(DataCommand::Prune(PruneOptions {
        memory,
        skills,
        acp,
        artifacts,
        older_than_ms,
        dry_run,
        yes,
        json,
    })))
}

/// Prints the `data` usage text.
pub(crate) fn print_data_usage() {
    println!(
        "Usage: jessica [--config <path>] data forget --session <id> --reason <text> [--dry-run] [--yes] [--json] [--operation <id>]\n\
         \x20      jessica [--config <path>] data forget --artifact <sha256:digest> --reason <text> [--dry-run] [--yes] [--json] [--operation <id>]\n\
         \x20      jessica [--config <path>] data prune (--memory|--skills|--acp) --older-than <duration> [--dry-run] [--yes] [--json]\n\
         \x20      jessica [--config <path>] data prune --artifacts [--dry-run] [--yes] [--json]\n\
         \n\
         Deletes one session's trace/legacy, memory, skills, terminal skill\n\
         jobs, and ACP index with append-only receipts, or deletes one\n\
         content-addressed artifact by digest. Trace evidence is deleted last.\n\
         Non-dry-run deletion requires --yes. Artifacts are not session-scoped.\n\
         \n\
         --session <id>   Delete all stores owned by one session\n\
         --artifact <d>   Delete one artifact data file and sidecar\n\
         --reason <text>  Required, non-empty deletion reason\n\
         --operation <id> Reuse a 32-lowercase-hex operation id\n\
         --dry-run        Print the plan without writing\n\
         --yes            Confirm non-dry-run deletion\n\
         --json           Emit the stable JSON report\n\
         --memory         Prune memory entries older than --older-than\n\
         --skills         Prune live skills older than --older-than\n\
         --acp            Prune ACP indexes older than --older-than\n\
         --artifacts      Run the configured artifact retention/byte cleanup\n\
         --older-than <d> Age cutoff for memory/skills/ACP"
    );
}

pub(crate) fn print_trace_usage() {
    println!(
        "Usage: jessica [--config <path>] trace verify --turn <turn_id> [--json] [--replay] [--expect <digest>]\n\
         \x20      jessica [--config <path>] trace verify --all [--json] [--allow-open] [--replay]\n\
         \x20      jessica [--config <path>] trace audit [--turn <turn_id>] [--json]\n\
         \x20      jessica [--config <path>] trace digest --turn <turn_id> [--json]\n\
         \x20      jessica [--config <path>] trace digest --all [--json]\n\
         \x20      jessica [--config <path>] trace digest --turn <turn_id> --sign --key <private-key> --signature-out <path> [--json] [--force]\n\
         \x20      jessica [--config <path>] trace digest --all --include-pruned --sign --key <private-key> --signature-out <path> [--json] [--force]\n\
         \x20      jessica [--config <path>] trace sign --turn <turn_id> --key <private-key> [--out <path>] [--force]\n\
         \x20      jessica [--config <path>] trace sign --all --key <private-key> [--out <path>] [--force]\n\
         \x20      jessica [--config <path>] trace export --turn <turn_id> --out <path> [--sign --key <private-key>] [--manifest <path>]\n\
         \x20      jessica [--config <path>] trace export --all --out <path> [--allow-open] [--sign --key <private-key>] [--manifest <path>]\n\
         \x20      jessica trace verify-bundle --bundle <path> [--json] [--allow-open] [--expect <digest>] [--signature <path>] [--public-key <path>|--trust-dir <dir>] [--require-signature] [--manifest <path>]\n\
         \x20      jessica [--config <path>] trace prune (--older-than <duration> | --keep <n> | --max-bytes <n>) [--dry-run] [--yes] [--json] [--reason <text>]\n\
         \x20      jessica [--config <path>] trace forget (--turn <turn_id> | --session <session_id>) --reason <text> [--dry-run] [--yes] [--json]\n\
         \x20      jessica [--config <path>] trace keygen --out <private-key> [--force]\n\
         \x20      jessica [--config <path>] trace key export-public --key <private-key> [--out <public-key>] [--force]\n\
         \n\
         Verifies, digests, exports, prunes, or forgets recorded turn traces.\n\
         Verification checks structural completeness, version-2 semantics,\n\
         trace-to-legacy mirror consistency, and the SHA-256 hash chain. It\n\
         never calls the model or a tool. `verify-bundle` is fully offline.\n\
         `prune` and `forget` plan against an audit snapshot and delete only\n\
         closed, verified turns, leaving immutable tombstones. Non-dry-run\n\
         deletion requires --yes; `forget` only touches trace and legacy event\n\
         evidence, not memory, skills, artifacts, or ACP indexes.\n\
         \n\
         --turn <turn_id>  Verify, digest, export, or forget one turn\n\
         --all             Select every stored turn\n\
         --session <id>    Forget every turn that references one session\n\
         --json            Emit the stable JSON report instead of text\n\
         --allow-open      Treat traces without `turn_ended` as verified (with --all;\n\
         \x20                 not with --replay)\n\
         --allow-pruned    Accept tombstoned turns as verified and skip their replay\n\
         --include-pruned  Include tombstones and the full-state lifecycle digest\n\
         \x20                 (trace digest --all only)\n\
         --replay          Re-run each fresh or resumed attempt with recorded inputs\n\
         \x20                 and require the event sequence to match (verify only)\n\
         --expect <digest> Require a turn chain digest (verify) or the bundle\n\
         \x20                 aggregate digest (verify-bundle) to match 64 hex chars\n\
         --out <path>      Write the evidence bundle; an existing file is replaced\n\
         --bundle <path>   Read a portable evidence bundle for offline verification\n\
         --manifest <path> Write/verify a detached turn-set manifest (export --all)\n\
         --signature <path>        Detached signature file; repeatable for verification\n\
         --public-key <path>       Trust exactly one public key file\n\
         --trust-dir <path>        Trust every public key in a directory\n\
         --require-signature       Require at least one valid trusted signature\n\
         --key <path>      Private Ed25519 key for signing or key export-public\n\
         --signature-out <path>    Detached signature output for trace digest --sign\n\
         --force           Overwrite an existing key file (keygen/export-public)\n\
         --older-than <d>  Prune closed turns ending at least <d> ago (30d/24h/15m/10s)\n\
         --keep <n>        Keep the newest N closed turns and prune the rest\n\
         --max-bytes <n>   Prune oldest closed turns until live trace payload fits\n\
         --dry-run         Print the plan without deleting\n\
         --yes             Confirm a non-dry-run deletion\n\
         --reason <text>   Tombstone reason (default for prune: retention)\n\
         \n\
         `trace digest --turn` prints only the lowercase hex digest; --all prints\n\
         one `turn_id<TAB>digest` line per turn in ascending turn-id order.\n\
         `trace export` accepts only traces that pass structural, semantic, and\n\
         mirror verification. Invalid traces and unallowed open traces abort the\n\
         export without writing a bundle.\n\
         \n\
         Exit code 0 means every selected trace passed or the lifecycle command\n\
         succeeded; 1 means a trace was invalid, an open trace was not allowed,\n\
         replay found a mismatch, a digest was unavailable, the lifecycle plan\n\
         was refused, or the command could not run."
    );
}

pub(crate) fn set_resume(slot: &mut Option<SessionId>, id: &str) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateResume);
    }
    *slot = Some(SessionId::new(id));
    Ok(())
}

pub(crate) fn set_replay_session(slot: &mut Option<SessionId>, id: &str) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateReplaySession);
    }
    *slot = Some(SessionId::new(id));
    Ok(())
}

pub(crate) fn set_replay_out(slot: &mut Option<PathBuf>, path: PathBuf) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateReplayOut);
    }
    *slot = Some(path);
    Ok(())
}

pub(crate) fn set_config(slot: &mut Option<PathBuf>, path: PathBuf) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::DuplicateConfig);
    }
    *slot = Some(path);
    Ok(())
}

pub(crate) fn print_usage() {
    println!(
        "Usage: jessica [--config <path>] [--resume <session_id>] [prompt...]\n\
         \n\
         Runs one governed agent turn when a prompt is given; otherwise starts a REPL.\n\
         The configuration file controls budgets, tool allowlist, command sensor, and\n\
         acceptance retries. See examples/harness.toml.\n\
         \n\
         JESSICA_PROVIDER selects `openai` (default) or `anthropic`; the matching\n\
         OPENAI_* or ANTHROPIC_* variables configure it.\n\
         \n\
         --resume <session_id> continues an interrupted session recorded in the\n\
         trace event store (default .jessica/events.db). It cannot be combined\n\
         with a prompt and requires trace persistence (profile.trace = \"strict\").\n\
         \n\
         Usage: jessica [--config <path>] config\n\
         \n\
         Prints the effective configuration, including profile preset defaults and\n\
         the resolved trace path, as pretty JSON. It has no runtime side effects.\n\
         \n\
         Usage: jessica [--config <path>] replay --session <session_id> --out <path>\n\
         \n\
         Replays a recorded session offline: the recorded model responses and tool\n\
         results drive the loop, and the resulting events are written as JSONL. It\n\
         requires trace persistence, never calls the model or a tool, and never\n\
         reads the clock or the network.\n\
         \n\
         Usage: jessica [--config <path>] trace verify --turn <turn_id> [--json] [--replay] [--expect <digest>]\n\
         \x20      jessica [--config <path>] trace verify --all [--json] [--allow-open] [--replay]\n\
         \x20      jessica [--config <path>] trace digest --turn <turn_id> [--json]\n\
         \x20      jessica [--config <path>] trace digest --all [--json]\n\
         \x20      jessica [--config <path>] trace export --turn <turn_id> --out <path>\n\
         \x20      jessica [--config <path>] trace export --all --out <path> [--allow-open]\n\
         \x20      jessica trace verify-bundle --bundle <path> [--json] [--allow-open] [--expect <digest>]\n\
         \n\
         Verifies, digests, or exports recorded turn traces against a recorded\n\
         trace store (default .jessica/events.db). The store is opened read-only:\n\
         the command never creates or migrates it. `trace verify-bundle` audits a\n\
         portable bundle\n\
         entirely offline. See `jessica trace --help` for problem kinds and exit\n\
         codes.\n\
         \n\
         Usage: jessica [--config <path>] tools list [--all]\n\
         \x20      jessica [--config <path>] tools inspect <name>\n\
         \n\
         Lists the configured tool catalog in stable name order, with each\n\
         exposed tool's source, effective timeout, and schema digest. `--all`\n\
         also shows hidden tools and why they are hidden. `tools inspect` prints\n\
         one tool's descriptor, capabilities, limits, policy hints, and schema.\n\
         Both commands are side-effect free: they do not create a provider,\n\
         event store, memory or skill database, or MCP connection.\n\
         \n\
         Usage: jessica [--config <path>] policy simulate --tool <name> --args '<json>'\n\
         \n\
         Evaluates the effective policy v2 rules and approval mode for one\n\
         synthetic tool call and prints the matched rule, decision, and reason.\n\
         The tool is never executed. The command does not create a provider,\n\
         event store, memory or skill database, or MCP connection.\n\
         \n\
         Usage: jessica [--config <path>] acp\n\
         \n\
         Runs a stable Agent Client Protocol (ACP) v1 agent over stdin/stdout.\n\
         Stdout carries only newline-delimited JSON-RPC; diagnostics go to stderr.\n\
         The process exits on stdin EOF, SIGINT, or SIGTERM. Implements\n\
         `initialize`, `session/new`, `session/prompt`, and `session/cancel`."
    );
}
