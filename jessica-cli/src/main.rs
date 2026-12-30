//! Governed one-shot / REPL front end for Jessica.

mod acp;
mod args;
mod console;
mod data_lifecycle;
mod dispatch;
mod error;
mod hot_reload;
mod logging;
mod metrics;
mod policy_command;
mod repl;
mod shutdown;
mod skills;
mod tools;

use std::io::{self, Write};

use jessica_core::types::SessionEndReason;

use crate::dispatch::RunOutcome;

#[tokio::main]
async fn main() {
    let outcome = dispatch::run().await;
    if let Err(error) = &outcome.result {
        eprintln!("jessica: {error}");
    }
    // Turns persist through the event pump and the skill worker is drained
    // before `run` returns. Exit explicitly instead of returning from
    // `#[tokio::main]`: while the REPL waits for a line, an interactive stdin
    // has a blocking read pending on the blocking pool, and dropping the
    // runtime would wait for that read until the terminal closes. Flush both
    // streams first so no user-visible output is lost.
    let _ = io::stdout().flush();
    let _ = io::stderr().flush();
    std::process::exit(i32::from(exit_code(&outcome)));
}

/// Maps a completed invocation to a process exit code.
///
/// A received signal always determines the exit code: SIGINT is 130 and
/// SIGTERM is 143. A skill drain timeout never changes the code. Without a
/// signal, completed and cancelled turns are success, while budget,
/// acceptance, and internal failures are failure.
fn exit_code(outcome: &RunOutcome) -> u8 {
    if let Some(signal) = outcome.signal {
        return signal.exit_code();
    }
    match &outcome.result {
        Err(_) => 1,
        Ok(None) => 0,
        Ok(Some(SessionEndReason::Completed | SessionEndReason::Cancelled)) => 0,
        Ok(Some(
            SessionEndReason::BudgetExceeded
            | SessionEndReason::AcceptanceFailed
            | SessionEndReason::Error,
        )) => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::*;
    use crate::error::CliError;
    use crate::skills::SkillCommand;
    use jessica_core::types::SessionId;
    use jessica_memory::SkillId;

    use std::path::PathBuf;

    use crate::shutdown::ShutdownSignal;
    use crate::skills::default_list_limit;
    use jessica_evidence::trace_verify::{TraceCommand, TraceSelection, TrustOptions};
    use jessica_memory::SkillStatus;

    #[test]
    fn a_received_signal_determines_the_exit_code() {
        for (signal, expected) in [
            (ShutdownSignal::SigInt, 130),
            (ShutdownSignal::SigTerm, 143),
        ] {
            let completed = RunOutcome {
                result: Ok(Some(SessionEndReason::Completed)),
                signal: Some(signal),
            };
            assert_eq!(exit_code(&completed), expected);

            let failed = RunOutcome {
                result: Err(CliError::InvalidConfigCommand {
                    argument: "test".to_owned(),
                }),
                signal: Some(signal),
            };
            assert_eq!(
                exit_code(&failed),
                expected,
                "an internal error must not hide the signal exit code"
            );
        }
    }

    #[test]
    fn without_a_signal_cancelled_is_success_and_failures_are_not() {
        assert_eq!(exit_code(&RunOutcome::success()), 0);
        assert_eq!(
            exit_code(&RunOutcome {
                result: Ok(Some(SessionEndReason::Cancelled)),
                signal: None,
            }),
            0
        );
        for reason in [
            SessionEndReason::BudgetExceeded,
            SessionEndReason::AcceptanceFailed,
            SessionEndReason::Error,
        ] {
            assert_eq!(
                exit_code(&RunOutcome {
                    result: Ok(Some(reason)),
                    signal: None,
                }),
                1
            );
        }
    }

    #[test]
    fn only_long_lived_modes_watch_the_config_file() {
        let config = Some(PathBuf::from("harness.toml"));
        let repl = Mode::Turn {
            resume: None,
            prompt: None,
        };
        assert_eq!(watched_config_path(&repl, &config), config);
        assert_eq!(watched_config_path(&repl, &None), None);

        let one_shot = Mode::Turn {
            resume: None,
            prompt: Some("hi".to_owned()),
        };
        assert_eq!(watched_config_path(&one_shot, &config), None);

        let resume = Mode::Turn {
            resume: Some(SessionId::new("session")),
            prompt: None,
        };
        assert_eq!(watched_config_path(&resume, &config), None);

        let replay = Mode::Replay {
            session: SessionId::new("session"),
            out: PathBuf::from("out.jsonl"),
        };
        assert_eq!(watched_config_path(&replay, &config), None);

        let skills = Mode::Skills {
            command: SkillCommand::List {
                status: None,
                limit: 10,
            },
        };
        assert_eq!(watched_config_path(&skills, &config), None);

        let trace = Mode::Trace {
            command: TraceCommand::Verify {
                selection: TraceSelection::All,
                json: false,
                allow_open: false,
                allow_pruned: false,
                replay: false,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            },
        };
        assert_eq!(watched_config_path(&trace, &config), None);
        assert_eq!(watched_config_path(&Mode::Config, &config), None);

        assert_eq!(
            watched_config_path(&Mode::Acp, &config),
            config,
            "ACP serves long-lived prompts and must observe reloadable config"
        );
        assert_eq!(watched_config_path(&Mode::Acp, &None), None);
    }

    #[test]
    fn config_mode_parses_a_config_path_and_rejects_extra_arguments() {
        let options = parse_args_from(skill_args(&["--config", "harness.toml", "config"]))
            .expect("config arguments must parse")
            .expect("not a help request");
        assert_eq!(options.config, Some(PathBuf::from("harness.toml")));
        assert!(matches!(options.mode, Mode::Config));

        let error = parse_args_from(skill_args(&["config", "--json"]))
            .expect_err("config has no extra arguments");
        assert!(error.to_string().contains("--json"), "{error}");
    }

    #[test]
    fn acp_accepts_the_config_flag_on_either_side() {
        let config = PathBuf::from("harness.toml");
        for (initial, arguments) in [
            (None, vec!["--config", "harness.toml"]),
            (None, vec!["--config=harness.toml"]),
            (Some(config.clone()), vec![]),
        ] {
            let options = parse_acp_args(initial, skill_args(&arguments))
                .expect("acp arguments must parse")
                .expect("not a help request");
            assert_eq!(options.config, Some(config.clone()));
            assert!(matches!(options.mode, Mode::Acp));
        }
    }

    #[test]
    fn trace_verify_parses_turn_and_all_selections() {
        assert_eq!(
            parse_trace_args(skill_args(&["verify", "--turn", "turn-a", "--json"]))
                .expect("turn selection must parse"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::Turn("turn-a".to_owned()),
                json: true,
                allow_open: false,
                allow_pruned: false,
                replay: false,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&["verify", "--all", "--json", "--allow-open"]))
                .expect("all selection must parse"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::All,
                json: true,
                allow_open: true,
                allow_pruned: false,
                replay: false,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&["verify", "--turn=turn-b"]))
                .expect("equals-form turn selection must parse"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::Turn("turn-b".to_owned()),
                json: false,
                allow_open: false,
                allow_pruned: false,
                replay: false,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&[
                "verify", "--turn", "turn-c", "--replay", "--json"
            ]))
            .expect("replay with one turn must parse"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::Turn("turn-c".to_owned()),
                json: true,
                allow_open: false,
                allow_pruned: false,
                replay: true,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&["verify", "--all", "--replay", "--json"]))
                .expect("batch replay must parse"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::All,
                json: true,
                allow_open: false,
                allow_pruned: false,
                replay: true,
                expect: None,

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );
    }

    #[test]
    fn trace_digest_parses_turn_and_all_selections() {
        assert_eq!(
            parse_trace_args(skill_args(&["digest", "--turn", "turn-a", "--json"]))
                .expect("turn digest must parse"),
            Some(TraceCommand::Digest {
                selection: TraceSelection::Turn("turn-a".to_owned()),
                json: true,
                include_pruned: false,
                allow_pruned: false,

                sign: None,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&["digest", "--all"]))
                .expect("all-turns digest must parse"),
            Some(TraceCommand::Digest {
                selection: TraceSelection::All,
                json: false,
                include_pruned: false,
                allow_pruned: false,

                sign: None,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&["digest", "--turn=turn-b"]))
                .expect("equals-form turn digest must parse"),
            Some(TraceCommand::Digest {
                selection: TraceSelection::Turn("turn-b".to_owned()),
                json: false,
                include_pruned: false,
                allow_pruned: false,

                sign: None,
            })
        );
    }

    #[test]
    fn trace_expect_is_validated_and_normalized() {
        let uppercase = "AB".repeat(32);
        let lowercase = "ab".repeat(32);
        assert_eq!(
            parse_trace_args(skill_args(&[
                "verify",
                "--turn",
                "turn-a",
                "--expect",
                uppercase.as_str(),
            ]))
            .expect("an uppercase digest must be accepted"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::Turn("turn-a".to_owned()),
                json: false,
                allow_open: false,
                allow_pruned: false,
                replay: false,
                expect: Some(lowercase.clone()),

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&[
                "verify",
                "--turn=turn-b",
                format!("--expect={uppercase}").as_str(),
            ]))
            .expect("the equals form must be accepted"),
            Some(TraceCommand::Verify {
                selection: TraceSelection::Turn("turn-b".to_owned()),
                json: false,
                allow_open: false,
                allow_pruned: false,
                replay: false,
                expect: Some(lowercase),

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,
            })
        );
    }

    #[test]
    fn malformed_digest_arguments_are_rejected() {
        for (arguments, expected) in [
            (vec!["digest"], "requires"),
            (vec!["digest", "--turn"], "requires a turn id"),
            (vec!["digest", "--turn="], "requires a turn id"),
            (vec!["digest", "--turn", "a", "--turn", "b"], "only once"),
            (vec!["digest", "--turn", "a", "--all"], "cannot be combined"),
            (vec!["digest", "--expect", "00"], "--expect"),
            (vec!["digest", "--unknown"], "--unknown"),
        ] {
            let error = parse_trace_args(skill_args(&arguments))
                .expect_err("malformed digest arguments must be rejected");
            assert!(
                error.to_string().contains(expected),
                "error `{error}` must mention `{expected}`"
            );
        }
    }

    #[test]
    fn malformed_expect_arguments_are_rejected() {
        let short = "a".repeat(63);
        let long = "a".repeat(65);
        let non_hex = "g".repeat(64);
        let valid = "a".repeat(64);
        for (arguments, expected) in [
            (
                vec!["verify", "--turn", "a", "--expect"],
                "requires a digest",
            ),
            (
                vec!["verify", "--turn", "a", "--expect", short.as_str()],
                "64 hexadecimal",
            ),
            (
                vec!["verify", "--turn", "a", "--expect", long.as_str()],
                "64 hexadecimal",
            ),
            (
                vec!["verify", "--turn", "a", "--expect", non_hex.as_str()],
                "64 hexadecimal",
            ),
            (
                vec![
                    "verify",
                    "--turn",
                    "a",
                    "--expect",
                    valid.as_str(),
                    "--expect",
                    valid.as_str(),
                ],
                "only once",
            ),
            (
                vec!["verify", "--all", "--expect", valid.as_str()],
                "requires `--turn`",
            ),
        ] {
            let error = parse_trace_args(skill_args(&arguments))
                .expect_err("malformed expect arguments must be rejected");
            assert!(
                error.to_string().contains(expected),
                "error `{error}` must mention `{expected}`"
            );
        }
    }

    #[test]
    fn trace_export_parses_turn_all_out_and_allow_open() {
        assert_eq!(
            parse_trace_args(skill_args(&[
                "export",
                "--turn",
                "turn-a",
                "--out",
                "evidence.json",
            ]))
            .expect("single-turn export must parse"),
            Some(TraceCommand::Export {
                selection: TraceSelection::Turn("turn-a".to_owned()),
                out: PathBuf::from("evidence.json"),
                allow_open: false,

                sign: None,

                manifest: None,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&[
                "export",
                "--all",
                "--allow-open",
                "--out=all.json",
            ]))
            .expect("all-turns export must parse"),
            Some(TraceCommand::Export {
                selection: TraceSelection::All,
                out: PathBuf::from("all.json"),
                allow_open: true,

                sign: None,

                manifest: None,
            })
        );
    }

    #[test]
    fn trace_verify_bundle_parses_offline_flags() {
        let uppercase = "AB".repeat(32);
        let lowercase = "ab".repeat(32);
        assert_eq!(
            parse_trace_args(skill_args(&[
                "verify-bundle",
                "--bundle",
                "evidence.json",
                "--json",
                "--allow-open",
                "--expect",
                uppercase.as_str(),
            ]))
            .expect("bundle verification must parse without an event store"),
            Some(TraceCommand::VerifyBundle {
                bundle: PathBuf::from("evidence.json"),
                json: true,
                allow_open: true,
                expect: Some(lowercase.clone()),

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,

                manifest: None,
            })
        );

        assert_eq!(
            parse_trace_args(skill_args(&[
                "verify-bundle",
                "--bundle=evidence.json",
                format!("--expect={uppercase}").as_str(),
            ]))
            .expect("equals forms must parse"),
            Some(TraceCommand::VerifyBundle {
                bundle: PathBuf::from("evidence.json"),
                json: false,
                allow_open: false,
                expect: Some(lowercase),

                signatures: Vec::new(),
                trust: TrustOptions::None,
                require_signature: false,

                manifest: None,
            })
        );
    }

    #[test]
    fn malformed_bundle_arguments_are_rejected() {
        for (arguments, expected) in [
            (vec!["export", "--turn", "a"], "requires a path"),
            (
                vec!["export", "--turn", "a", "--out", "a", "--out", "b"],
                "only once",
            ),
            (
                vec!["export", "--turn", "a", "--all", "--out", "a"],
                "cannot be combined",
            ),
            (
                vec!["export", "--turn", "a", "--allow-open", "--out", "a"],
                "requires `--all`",
            ),
            (vec!["export", "--all", "--out"], "requires a path"),
            (vec!["verify-bundle"], "requires a path"),
            (
                vec!["verify-bundle", "--bundle", "a", "--bundle", "b"],
                "only once",
            ),
            (vec!["verify-bundle", "--bundle="], "requires a path"),
            (
                vec!["verify-bundle", "--bundle", "a", "--replay"],
                "not supported",
            ),
            (
                vec!["verify-bundle", "--bundle", "a", "--turn", "t"],
                "--turn",
            ),
            (
                vec!["verify-bundle", "--bundle", "a", "--expect", "00"],
                "64 hexadecimal",
            ),
        ] {
            let error = parse_trace_args(skill_args(&arguments))
                .expect_err("malformed bundle arguments must be rejected");
            assert!(
                error.to_string().contains(expected),
                "error `{error}` must mention `{expected}`"
            );
        }
    }

    #[test]
    fn trace_help_is_not_an_error_and_prints_usage() {
        assert_eq!(
            parse_trace_args(skill_args(&["--help"])).expect("trace help must parse"),
            None
        );
        assert_eq!(
            parse_trace_args(skill_args(&["verify", "-h"])).expect("verify help must parse"),
            None
        );
    }

    #[test]
    fn malformed_trace_arguments_are_rejected_with_the_offending_value() {
        for (arguments, expected) in [
            (vec!["publish"], "publish"),
            (vec!["verify"], "requires"),
            (vec!["verify", "--turn"], "requires a turn id"),
            (vec!["verify", "--turn="], "requires a turn id"),
            (vec!["verify", "--turn", "a", "--turn", "b"], "only once"),
            (vec!["verify", "--turn", "a", "--all"], "cannot be combined"),
            (
                vec!["verify", "--all", "--allow-open=true"],
                "--allow-open=true",
            ),
            (
                vec!["verify", "--turn", "a", "--allow-open"],
                "requires `--all`",
            ),
            (
                vec!["verify", "--all", "--replay", "--allow-open"],
                "cannot be combined",
            ),
            (vec!["verify", "--unknown"], "--unknown"),
        ] {
            let error = parse_trace_args(skill_args(&arguments))
                .expect_err("malformed trace arguments must be rejected");
            assert!(
                error.to_string().contains(expected),
                "error `{error}` must mention `{expected}`"
            );
        }

        let error =
            parse_trace_args(skill_args(&[])).expect_err("a missing subcommand must be rejected");
        assert!(error.to_string().contains("missing subcommand"));
    }

    #[test]
    fn acp_rejects_prompts_and_malformed_flags() {
        let error = parse_acp_args(None, skill_args(&["hello"]))
            .expect_err("a prompt must not be accepted in ACP mode");
        assert!(error.to_string().contains("hello"));

        let error = parse_acp_args(None, skill_args(&["--unknown"]))
            .expect_err("unknown flags must be rejected");
        assert!(error.to_string().contains("--unknown"));

        let error = parse_acp_args(None, skill_args(&["--config"]))
            .expect_err("a missing path is rejected");
        assert!(error.to_string().contains("path"));
    }

    fn skill_args(arguments: &[&str]) -> std::vec::IntoIter<String> {
        arguments
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>()
            .into_iter()
    }

    #[test]
    fn skills_list_defaults_to_every_status_and_the_default_limit() {
        let command = parse_skill_args(skill_args(&["list"]))
            .expect("list must parse")
            .expect("list is not a help request");

        assert_eq!(
            command,
            SkillCommand::List {
                status: None,
                limit: default_list_limit(),
            }
        );
    }

    #[test]
    fn skills_list_parses_status_and_limit_in_both_forms() {
        assert_eq!(
            parse_skill_args(skill_args(&["list", "--status", "draft", "--limit", "5"]))
                .expect("list must parse"),
            Some(SkillCommand::List {
                status: Some(SkillStatus::Draft),
                limit: 5,
            })
        );
        assert_eq!(
            parse_skill_args(skill_args(&["list", "--status=active", "--limit=9"]))
                .expect("list must parse"),
            Some(SkillCommand::List {
                status: Some(SkillStatus::Active),
                limit: 9,
            })
        );
    }

    #[test]
    fn malformed_skills_list_arguments_are_rejected_with_the_offending_value() {
        for (arguments, expected) in [
            (vec!["list", "--status", "archived"], "archived"),
            (vec!["list", "--status="], "unknown skill status"),
            (vec!["list", "--limit", "0"], "0"),
            (vec!["list", "--limit", "many"], "many"),
            (
                vec!["list", "--status=draft", "--status=active"],
                "--status",
            ),
            (vec!["list", "--limit=1", "--limit=2"], "--limit"),
            (vec!["list", "--unknown"], "--unknown"),
        ] {
            let error = parse_skill_args(skill_args(&arguments))
                .expect_err("malformed list arguments must fail");
            assert!(
                error.to_string().contains(expected),
                "error for {arguments:?} should mention {expected:?}: {error}"
            );
        }
    }

    fn skill_command_variant(command: &str, id: SkillId) -> SkillCommand {
        match command {
            "show" => SkillCommand::Show { id },
            "activate" => SkillCommand::Activate { id },
            _ => SkillCommand::Delete { id },
        }
    }

    #[test]
    fn skills_show_activate_and_delete_require_exactly_one_positive_id() {
        for command in ["show", "activate", "delete"] {
            assert_eq!(
                parse_skill_args(skill_args(&[command, "7"])).expect("id must parse"),
                Some(skill_command_variant(command, SkillId::from_raw(7)))
            );
            for (arguments, expected) in [
                (vec![command], command),
                (vec![command, "0"], "skill id"),
                (vec![command, "x"], "skill id"),
                (vec![command, "1", "2"], command),
            ] {
                let error =
                    parse_skill_args(skill_args(&arguments)).expect_err("invalid ids must fail");
                assert!(
                    error.to_string().contains(expected),
                    "error for {arguments:?} should mention {expected:?}: {error}"
                );
            }
        }
    }

    #[test]
    fn unknown_skills_subcommands_fail_and_help_returns_none() {
        let error =
            parse_skill_args(skill_args(&["publish"])).expect_err("unknown subcommands must fail");
        assert!(error.to_string().contains("publish"));

        assert_eq!(
            parse_skill_args(skill_args(&["--help"])).expect("help must parse"),
            None
        );
        assert_eq!(
            parse_skill_args(skill_args(&["list", "--help"])).expect("help must parse"),
            None
        );
    }
}
