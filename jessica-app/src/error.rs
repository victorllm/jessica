//! Structured errors raised by the application assembly layer.

use std::path::PathBuf;

use thiserror::Error;

/// Errors produced while assembling or running a governed application turn.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AppError {
    /// The LLM provider could not be configured.
    #[error("provider setup failed: {0}")]
    Provider(#[from] jessica_core::llm::LlmError),
    /// `JESSICA_PROVIDER` named an unsupported provider.
    #[error("unsupported JESSICA_PROVIDER `{name}`; expected `openai` or `anthropic`")]
    InvalidProvider {
        /// Unsupported value read from the environment.
        name: String,
    },
    /// The tool catalog could not be built or queried.
    #[error("tool catalog error: {0}")]
    ToolCatalog(#[from] crate::tools::CatalogError),
    /// Policy v2 could not be initialized or evaluated.
    #[error("policy error: {0}")]
    PolicyV2(#[from] jessica_engine::PolicyError),
    /// A wasm tool manifest or module could not be loaded.
    #[error("failed to load wasm tools: {0}")]
    WasmTool(#[from] jessica_tools::WasmToolError),
    /// The blocking wasm tool loading task failed.
    #[error("wasm tool loading task failed: {0}")]
    WasmToolTask(#[source] tokio::task::JoinError),
    /// The provider reliability wrapper could not be assembled.
    #[error("provider reliability setup failed: {0}")]
    Reliability(#[from] jessica_providers::ReliabilityConfigError),
    /// The delegation executor could not be assembled.
    #[error("delegation setup failed: {0}")]
    Delegation(#[from] jessica_runtime::DelegationError),
    /// Command isolation requested by configuration cannot be enforced.
    #[error("command isolation setup failed: {0}")]
    CommandIsolationUnavailable(#[from] jessica_harness::IsolationUnavailable),
    /// Recorded session state could not be recovered.
    #[error("failed to recover session state: {0}")]
    Recovery(#[from] jessica_runtime::RecoveryError),
    /// Recording or loading events failed.
    #[error("event store failure: {0}")]
    Events(#[from] jessica_engine::RecorderError),
    /// The turn trace could not be completed or closed.
    #[error("turn `{turn_id}` trace is incomplete: {cause}")]
    TraceIncomplete {
        /// Turn whose trace is incomplete.
        turn_id: String,
        /// Failure that prevented completion.
        cause: String,
    },
    /// The requested session is absent from the event store.
    #[error("session `{session_id}` was not found in the event store")]
    UnknownSession {
        /// Session id that could not be loaded.
        session_id: String,
    },
    /// The per-turn workspace root could not be canonicalized.
    #[error("failed to canonicalize the turn workspace root `{path}`: {source}")]
    CanonicalizeRoot {
        /// Root path as requested by the caller.
        path: String,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// The blocking canonicalization task failed.
    #[error("workspace root canonicalization task failed: {0}")]
    CanonicalizeRootTask(#[source] tokio::task::JoinError),
    /// Resume was requested while trace persistence was disabled.
    #[error("`--resume` requires trace persistence (`profile.trace = \"strict\"`)")]
    ResumeRequiresEventStore,
    /// The governed engine failed with an error the app layer does not reclassify.
    #[error("governed engine failed: {0}")]
    Engine(#[source] Box<jessica_engine::EngineError>),
    /// A path could not be represented in the expected form.
    #[error("invalid application path `{path}`")]
    InvalidPath {
        /// Offending path.
        path: PathBuf,
    },
}

impl From<jessica_engine::EngineError> for AppError {
    fn from(error: jessica_engine::EngineError) -> Self {
        use jessica_engine::EngineError as Engine;
        match error {
            Engine::TraceIncomplete { turn_id, cause } => Self::TraceIncomplete { turn_id, cause },
            Engine::UnknownSession { session_id } => Self::UnknownSession { session_id },
            Engine::Recorder(error) => Self::Events(error),
            Engine::Recovery(error) => Self::Recovery(error),
            Engine::Delegation(error) => Self::Delegation(error),
            Engine::Policy(error) => Self::PolicyV2(error),
            Engine::Workspace { root, source } => Self::CanonicalizeRoot { path: root, source },
            Engine::CatalogTooLarge { exposed, limit } => {
                Self::ToolCatalog(crate::tools::CatalogError::TooManyTools { exposed, limit })
            }
            Engine::SchemaBudgetExceeded { bytes, limit } => {
                Self::ToolCatalog(crate::tools::CatalogError::SchemaBytes { bytes, limit })
            }
            Engine::DuplicateTool { name } => {
                Self::ToolCatalog(crate::tools::CatalogError::Duplicate { name })
            }
            Engine::MissingToolImplementation { name } => {
                Self::ToolCatalog(crate::tools::CatalogError::MissingImplementation { name })
            }
            other => Self::Engine(Box::new(other)),
        }
    }
}

/// Runtime assembly failed before a usable runtime was available.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("runtime assembly failed")]
pub struct RuntimeUnavailable;
