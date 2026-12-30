//! Top-level command dispatch and one-turn runtime orchestration.

use std::path::PathBuf;
use std::sync::Arc;

use crate::skills::run_skill_command;
use crate::tools::run_tools_command;
use jessica_app::shutdown::ShutdownController;
use jessica_config::HarnessConfig;
use jessica_core::types::{SessionEndReason, SessionId};
use jessica_engine::replay;
use jessica_evidence::trace_verify::run_command as run_trace_command;
use jessica_observability::logging::LogHandle;
use jessica_observability::metrics::MetricsRegistry;

use crate::acp;
use crate::args::{Mode, Options, evidence_paths, parse_args, watched_config_path};
use crate::data_lifecycle::run_command as run_data_command;
use crate::error::CliError;
use crate::policy_command::run_policy_command;
use crate::repl::repl;
use crate::shutdown::{ShutdownSignal, SignalListener};

/// Result of one CLI invocation.
pub(crate) struct RunOutcome {
    /// Result of the selected mode; `Ok(None)` means no turn was executed.
    pub(crate) result: Result<Option<SessionEndReason>, CliError>,
    /// First graceful-shutdown signal, if the turn path installed a listener.
    pub(crate) signal: Option<ShutdownSignal>,
}

impl RunOutcome {
    /// Successful invocation that did not run a turn.
    pub(crate) fn success() -> Self {
        Self {
            result: Ok(None),
            signal: None,
        }
    }

    /// Failure raised before the turn path installed a signal listener.
    pub(crate) fn error(error: CliError) -> Self {
        Self {
            result: Err(error),
            signal: None,
        }
    }
}

pub(crate) async fn run() -> RunOutcome {
    let options = match parse_args() {
        Ok(Some(options)) => options,
        Ok(None) => return RunOutcome::success(),
        Err(error) => return RunOutcome::error(error),
    };
    let Options {
        config: config_path,
        mode,
    } = options;

    let config = match &config_path {
        Some(path) => match HarnessConfig::load(path).await {
            Ok(config) => config,
            Err(error) => return RunOutcome::error(error.into()),
        },
        None => HarnessConfig::default(),
    };
    let root = match tokio::task::spawn_blocking(std::env::current_dir).await {
        Ok(Ok(root)) => root,
        Ok(Err(error)) => return RunOutcome::error(CliError::CurrentDir(error)),
        Err(error) => return RunOutcome::error(CliError::CurrentDirTask(error)),
    };
    let watch_path = watched_config_path(&mode, &config_path);
    let log_handle = match &mode {
        Mode::Acp => crate::logging::init_acp(&config.logging, &root),
        _ => crate::logging::init(&config.logging, &root),
    };
    let log_handle = match log_handle {
        Ok(handle) => handle,
        Err(error) => return RunOutcome::error(error),
    };
    let metrics = MetricsRegistry::new();
    let exporter = if matches!(&mode, Mode::Config) {
        None
    } else {
        match crate::metrics::MetricsExporter::start(&config.metrics, &root, metrics.clone()).await
        {
            Ok(exporter) => exporter,
            Err(error) => return RunOutcome::error(error),
        }
    };

    let outcome = match mode {
        Mode::Replay { session, out } => {
            let result: Result<Option<SessionEndReason>, CliError> = async {
                let recorder = jessica_app::open_event_recorder(&config, &root)
                    .await?
                    .ok_or(CliError::ReplayRequiresEventStore)?;
                let stored = recorder.load(session.clone()).await?.ok_or_else(|| {
                    CliError::UnknownSession {
                        session_id: session.to_string(),
                    }
                })?;
                let events = replay::replay_session(&session, &stored).await?;
                let count = events.len();
                let output_path = out.display().to_string();
                replay::write_jsonl(out, events).await?;
                println!("[replay] wrote {count} events for session {session} to {output_path}");
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Skills { command } => {
            // Manual review never initializes a provider, loads wasm tools, or
            // opens the event store.
            let result: Result<Option<SessionEndReason>, CliError> = async {
                run_skill_command(&config.skills, &root, command).await?;
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Tools { command } => {
            // Catalog inspection loads configuration and, if configured, wasm
            // manifests. It never creates a provider, event store, memory or
            // skill database, MCP connection, or `.jessica` directory.
            let result: Result<Option<SessionEndReason>, CliError> = async {
                run_tools_command(&config, &root, command).await?;
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Policy { command } => {
            // Policy simulation loads the catalog and evaluates one synthetic
            // call. It never assembles a provider, event store, memory, skills,
            // or MCP session, and it never executes a tool.
            let result: Result<Option<SessionEndReason>, CliError> = async {
                run_policy_command(&config, &root, command).await?;
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Trace { command } => {
            // Verification only opens the event store read-only. It never
            // initializes a provider, wasm tool, memory store, or signal
            // listener; an audit must not change the evidence.
            let result: Result<Option<SessionEndReason>, CliError> = async {
                run_trace_command(&evidence_paths(&config, &root), command).await?;
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Data { command } => {
            // Data lifecycle commands are offline and never initialize a
            // provider, wasm tool, memory recall path, or turn loop.
            let result: Result<Option<SessionEndReason>, CliError> = async {
                run_data_command(&config, &root, command).await?;
                Ok(None)
            }
            .await;
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Config => {
            // Configuration inspection has no side effects: it never opens a
            // provider, event store, memory database, skill database, or wasm
            // module.
            let result = match config.to_effective_json() {
                Ok(json) => {
                    println!("{json}");
                    Ok(None)
                }
                Err(error) => Err(CliError::ConfigSerialization(error)),
            };
            RunOutcome {
                result,
                signal: None,
            }
        }
        Mode::Turn { resume, prompt } => {
            // The listener is installed once at startup, before the event
            // store is opened. Turns never install their own listener.
            let shutdown = Arc::new(ShutdownController::new());
            let listener = SignalListener::spawn(Arc::clone(&shutdown));
            let result = run_turn_mode(
                config,
                root,
                watch_path,
                resume,
                prompt,
                &shutdown,
                log_handle,
                metrics.clone(),
            )
            .await;
            let signal = shutdown.signal();
            // A forced exit happened inside the listener and never reaches
            // this point. On the normal path the listener is now quiescent.
            drop(listener);
            RunOutcome { result, signal }
        }
        Mode::Acp => {
            // ACP owns stdout, so this branch must not touch the REPL, replay,
            // or skills output paths. The signal listener is installed before
            // the transport starts so an early SIGTERM still shuts down
            // gracefully. The watcher starts when the lazy runtime is
            // assembled, so every later prompt reads the newest reloadable
            // snapshot.
            let shutdown = Arc::new(ShutdownController::new());
            let listener = SignalListener::spawn(Arc::clone(&shutdown));
            let result = acp::run(
                config,
                root,
                watch_path,
                Arc::clone(&shutdown),
                log_handle,
                metrics.clone(),
            )
            .await;
            let signal = shutdown.signal();
            drop(listener);
            RunOutcome {
                result: result.map(|()| None),
                signal,
            }
        }
    };
    if let Some(exporter) = exporter {
        exporter.finish(&metrics).await;
    }
    outcome
}

/// Runs every turn mode: one-shot, resume, or the interactive REPL.
///
/// The skill drain happens exactly once, after the last turn, without changing
/// the exit code when it times out.
#[allow(clippy::too_many_arguments)]
async fn run_turn_mode(
    config: HarnessConfig,
    root: PathBuf,
    watch_path: Option<PathBuf>,
    resume: Option<SessionId>,
    prompt: Option<String>,
    shutdown: &Arc<ShutdownController>,
    log_handle: LogHandle,
    metrics: MetricsRegistry,
) -> Result<Option<SessionEndReason>, CliError> {
    let ask_gate = crate::console::ask_gate(&root);
    let (runtime, config_sender) = jessica_app::assemble_runtime_with_metrics(
        Arc::new(config),
        root,
        Arc::clone(shutdown),
        metrics,
    )
    .await?;
    let runtime = runtime.with_console(Arc::new(crate::console::CliConsole));
    let runtime = match ask_gate {
        Some(gate) => runtime.with_ask_gate(gate),
        None => runtime,
    };

    let result = if let Some(session_id) = resume {
        let outcome = runtime
            .resume_turn(session_id.clone())
            .await
            .map_err(CliError::from)?;
        if outcome.already_ended {
            println!(
                "[resume] session {session_id} already ended: {:?}",
                outcome.reason
            );
        }
        Ok(Some(outcome.reason))
    } else {
        match prompt {
            Some(input) => runtime
                .run_turn(input)
                .await
                .map(Some)
                .map_err(CliError::from),
            None => {
                // One-shot, resume, replay, and skills never reach this
                // branch, so they never start a configuration watcher or read
                // the file a second time.
                let watcher = match watch_path {
                    Some(path) => {
                        Some(crate::hot_reload::spawn(path, config_sender, log_handle).await)
                    }
                    None => None,
                };
                let outcome = repl(&runtime, shutdown).await;
                // Dropping the watcher aborts its polling task before the
                // skill worker drain begins.
                drop(watcher);
                outcome.map(|()| None)
            }
        }
    };
    runtime.shutdown().await;
    result
}
