//! Top-level CLI error aggregation.
//!
//! Domain crates return their own structured errors; this enum only adds
//! command-line parsing, process-path, and top-level presentation errors.

use std::io;
use std::path::PathBuf;

use jessica_engine::replay::ReplayError;
use thiserror::Error;

use crate::skills::SkillCommandError;
use jessica_app::tools::CatalogError;
use jessica_config::ConfigError;

/// Errors produced while parsing arguments or running one CLI invocation.
#[derive(Debug, Error)]
#[non_exhaustive]
pub(crate) enum CliError {
    /// The harness configuration could not be loaded or validated.
    #[error("configuration error: {0}")]
    Config(#[from] ConfigError),
    /// The process-wide logger could not be initialized or reconfigured.
    #[error("logging error: {0}")]
    Logging(#[from] jessica_observability::logging::LoggingError),
    /// Runtime metrics could not be exported.
    #[error("metrics export error: {0}")]
    Metrics(String),
    /// The tool catalog could not be built or queried.
    #[error("tool catalog error: {0}")]
    ToolCatalog(#[from] CatalogError),
    /// Policy v2 could not be initialized or evaluated.
    #[error("policy error: {0}")]
    PolicyV2(#[from] jessica_engine::PolicyError),
    /// A `tools` subcommand argument was missing, unknown, or malformed.
    #[error("invalid tools command: {message}")]
    InvalidToolsCommand {
        /// Human-readable parse failure.
        message: String,
    },
    /// A `policy` subcommand argument was missing, unknown, or malformed.
    #[error("invalid policy command: {message}")]
    InvalidPolicyCommand {
        /// Human-readable parse failure.
        message: String,
    },
    /// `policy simulate` could not evaluate the requested call.
    #[error("policy simulation failed: {message}")]
    PolicySimulation {
        /// Structured reason such as hidden tool, invalid JSON, or path error.
        message: String,
    },
    /// `--config` was given without a path.
    #[error("`--config` requires a path")]
    MissingConfigPath,
    /// `--config` was given more than once.
    #[error("`--config` may be given only once")]
    DuplicateConfig,
    /// `config` was given an unexpected argument.
    #[error("unexpected config argument `{argument}`")]
    InvalidConfigCommand {
        /// Unrecognized argument.
        argument: String,
    },
    /// The effective configuration could not be serialized.
    #[error("failed to serialize the effective configuration: {0}")]
    ConfigSerialization(#[source] serde_json::Error),
    /// `--resume` was given without a session id.
    #[error("`--resume` requires a session id")]
    MissingResumeSessionId,
    /// `--resume` was given more than once.
    #[error("`--resume` may be given only once")]
    DuplicateResume,
    /// A prompt and `--resume` cannot be used together.
    #[error("`--resume` cannot be combined with a prompt")]
    ResumeWithPrompt,
    /// `replay` was requested while trace persistence was disabled.
    #[error("`replay` requires trace persistence (`profile.trace = \"strict\"`)")]
    ReplayRequiresEventStore,
    /// A `replay` argument was not recognized.
    #[error("unexpected replay argument `{argument}`")]
    UnknownReplayArgument {
        /// Unrecognized argument.
        argument: String,
    },
    /// `replay --session` was given without a session id.
    #[error("`replay --session` requires a session id")]
    MissingReplaySession,
    /// `replay --session` was given more than once.
    #[error("`replay --session` may be given only once")]
    DuplicateReplaySession,
    /// `replay --out` was given without a path.
    #[error("`replay --out` requires a path")]
    MissingReplayOut,
    /// `replay --out` was given more than once.
    #[error("`replay --out` may be given only once")]
    DuplicateReplayOut,
    /// Offline replay failed.
    #[error("replay failed: {0}")]
    Replay(#[from] ReplayError),
    /// Trace evidence verification, replay, signing, or export failed.
    #[error("{0}")]
    Evidence(#[from] jessica_evidence::EvidenceError),
    /// `data` was requested without an event-store path.
    #[error("`data` requires trace persistence (`[events].path`)")]
    DataRequiresEventStore,
    /// The event store required for lifecycle receipts does not exist.
    #[error("event store `{path}` does not exist; data lifecycle receipts require it")]
    DataEventStoreMissing {
        /// Missing event-store path.
        path: PathBuf,
    },
    /// A `data` argument was missing, unknown, or malformed.
    #[error("invalid data command: {message}")]
    InvalidDataCommand {
        /// Human-readable parse failure.
        message: String,
    },
    /// A data-lifecycle operation was refused or ended partial.
    #[error("data lifecycle operation failed: {summary}")]
    DataLifecycleFailed {
        /// Stable failure summary.
        summary: String,
    },
    /// The data-lifecycle report could not be serialized.
    #[error("failed to serialize the data lifecycle report: {0}")]
    DataReport(#[source] serde_json::Error),
    /// A `trace` argument was missing, unknown, or malformed.
    #[error("invalid trace command: {message}")]
    InvalidTraceCommand {
        /// Human-readable parse failure.
        message: String,
    },
    /// `trace --turn` was given without a turn id.
    #[error("`trace --turn` requires a turn id")]
    MissingTraceTurn,
    /// `trace --turn` was given more than once.
    #[error("`trace --turn` may be given only once")]
    DuplicateTraceTurn,
    /// `trace verify`/`trace digest` was given neither `--turn` nor `--all`.
    #[error("`trace` requires `--turn <turn_id>` or `--all`")]
    MissingTraceSelection,
    /// `trace verify`/`trace digest` was given both `--turn` and `--all`.
    #[error("`trace --turn` cannot be combined with `--all`")]
    TraceSelectionConflict,
    /// `trace export --out` was given without a path.
    #[error("`trace export --out` requires a path")]
    MissingTraceExportOut,
    /// `trace export --out` was given more than once.
    #[error("`trace export --out` may be given only once")]
    DuplicateTraceExportOut,
    /// `trace verify-bundle --bundle` was given without a path.
    #[error("`trace verify-bundle --bundle` requires a path")]
    MissingTraceBundle,
    /// `trace verify-bundle --bundle` was given more than once.
    #[error("`trace verify-bundle --bundle` may be given only once")]
    DuplicateTraceBundle,
    /// The read-only event store could not be opened or read.
    #[error("trace command could not access the event store: {0}")]
    TraceStore(#[from] jessica_memory::EventStoreError),
    /// The blocking trace task failed.
    #[error("trace task failed: {0}")]
    TraceTask(#[source] tokio::task::JoinError),
    /// The requested session is absent from the event store.
    #[error("session `{session_id}` was not found in the event store")]
    UnknownSession {
        /// Session id that could not be loaded.
        session_id: String,
    },
    /// Recording or loading events failed.
    #[error("event store failure: {0}")]
    Events(#[from] jessica_engine::RecorderError),
    /// The current directory could not be determined.
    #[error("failed to determine the current directory: {0}")]
    CurrentDir(#[source] io::Error),
    /// The blocking current-directory task failed.
    #[error("current-directory task failed: {0}")]
    CurrentDirTask(#[source] tokio::task::JoinError),
    /// A `skills` argument was missing, unknown, or malformed.
    #[error("invalid skills command: {message}")]
    InvalidSkillsCommand {
        /// Human-readable parse failure.
        message: String,
    },
    /// A `skills` subcommand failed.
    #[error("skill command failed: {0}")]
    SkillsCommand(#[from] SkillCommandError),
    /// The ACP transport or protocol layer failed.
    #[error("ACP transport failed: {0}")]
    Acp(#[from] jessica_acp::AcpError),
    /// The ACP session index store could not be opened or updated.
    #[error("ACP session store failure: {0}")]
    AcpStore(#[from] jessica_acp::store::AcpStoreError),
    /// An `acp` argument was not recognized.
    #[error("unexpected acp argument `{argument}`")]
    UnknownAcpArgument {
        /// Unrecognized argument.
        argument: String,
    },
    /// Application runtime assembly or execution failed.
    #[error("{0}")]
    App(#[from] jessica_app::AppError),
}
