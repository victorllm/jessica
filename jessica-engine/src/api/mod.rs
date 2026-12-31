//! Public engine assembly and turn types.

#![allow(deprecated)]
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use jessica_core::acceptance::AcceptanceCheck;
use jessica_core::events::{EventSink, EventSinkError};
use jessica_core::llm::LlmProvider;
use jessica_core::policy::Policy;
use jessica_core::sensor::Sensor;
use jessica_core::tool::ToolRegistry;
use jessica_core::trace::{TraceTurnMode, TurnId};
use jessica_core::types::{AgentEvent, Message, Role, SessionEndReason, SessionId};
use jessica_harness::{
    AcceptanceOutcome, AcceptanceRunner, AllowlistPolicy, DEFAULT_EVENT_CAPACITY, Harness,
    ResultSizeGuard, SessionAttempt, StuckDetectionGuard, TokenBudgetGuard, ToolTimeoutGuard,
    TurnSignals,
};
use jessica_observability::metrics::MetricsRegistry;
use jessica_runtime::{
    AgentChildExecutor, ChildToolFactory, DELEGATE_TASK_TOOL_NAME, DelegateTaskTool,
    ParentCapabilities, PreToolCheckpoint, PreToolDecision, PreToolGate, SessionCheckpoint,
    delegate_task_schema, recover_session,
};
use tokio_util::sync::CancellationToken;

use crate::artifacts::ResultManager;
use crate::config::{EngineConfig, TracePolicy};
use crate::context::ContextBudgetProvider;
use crate::error::EngineError;
use crate::governance::{GovernanceState, GovernedTool, TokenCountingProvider};
use crate::journal::TurnJournal;
use crate::policy::{PolicyTool, PolicyV2};
use crate::ports::{
    IdSource, MemoryPort, PumpConsole, SessionStore, SkillPort, SystemPromptSource, ToolContext,
    ToolPermissionGate, ToolProvider, ToolResultManager, TraceStore, TurnObserver, TurnTrace,
};
use crate::pump::{EventPump, LagHandling, PumpIntegrity, PumpOutput};
use crate::recorder::EventJournal;
use crate::tooling::{
    ApprovalPolicy, ToolCatalog, ToolDescriptor, ToolEntry, ToolLimits, ToolMetadata, ToolSource,
};

/// Maximum time to wait for the pump to observe a session's terminal event.
const PUMP_TIMEOUT: Duration = Duration::from_secs(30);

/// Deterministic byte threshold for coalescing consecutive model text deltas.
const DELTA_COALESCE_BYTES: usize = 1024;

/// Deterministic fragment-count threshold for coalescing model text deltas.
const DELTA_COALESCE_DELTAS: usize = 8;

mod builder;
mod engine;
mod outcome;
mod request;
#[cfg(test)]
mod tests;

pub use builder::EngineBuilder;
pub use outcome::TurnOutcome;
pub use request::TurnRequest;

/// Dependencies retained by a built [`Engine`].
struct EngineDependencies {
    /// LLM provider wrapped by the engine's token accounting.
    provider: Arc<dyn LlmProvider>,
    /// Host-supplied tool catalog builder.
    tool_provider: Arc<dyn ToolProvider>,
    /// Optional approval gate for legacy-sensitive tools.
    approval_gate: Option<Arc<dyn ToolPermissionGate>>,
    /// Optional gate used by policy `ask` verdicts.
    ask_gate: Option<Arc<dyn ToolPermissionGate>>,
    /// Optional factory for delegated child tools.
    child_tool_factory: Option<Arc<dyn ChildToolFactory>>,
    /// Post-tool sensors run by the harness.
    sensors: Vec<Arc<dyn Sensor>>,
    /// Optional host console for human-readable pump output.
    console: Option<Arc<dyn PumpConsole>>,
    /// Optional host result manager overriding the built-in artifact manager.
    result_manager: Option<Arc<dyn ToolResultManager>>,
    /// Durable trace store used by the E2 [`Engine::run_turn`] path.
    trace_store: Option<Arc<dyn TraceStore>>,
    /// Event journal used by the full turn lifecycle and resume paths.
    event_journal: Option<Arc<dyn EventJournal>>,
    /// Session loader used by [`Engine::resume_turn`].
    session_store: Option<Arc<dyn SessionStore>>,
    /// Optional observer of every event the pump processes.
    observer: Option<Arc<dyn TurnObserver>>,
    /// Optional process-level metric handles.
    metrics: Option<MetricsRegistry>,
    /// Optional system-prompt source.
    system_prompt: Option<Arc<dyn SystemPromptSource>>,
    /// Optional turn/session identity source.
    id_source: Option<Arc<dyn IdSource>>,
    /// Optional memory recall and post-turn recording.
    memory: Option<Arc<dyn MemoryPort>>,
    /// Optional skill recall and post-turn enqueue.
    skills: Option<Arc<dyn SkillPort>>,
    /// Optional external acceptance check.
    acceptance_check: Option<Arc<dyn AcceptanceCheck>>,
}

/// Shared governance objects wrapped around every exposed tool in one turn.
struct TurnTooling {
    /// Allowlist policy.
    allowlist: Arc<dyn Policy>,
    /// Budget and cancellation state.
    governance: Arc<GovernanceState>,
    /// Parameter-level policy evaluator.
    policy_v2: Arc<PolicyV2>,
    /// Result manager used before the transcript observes a result.
    result_manager: Arc<dyn ToolResultManager>,
    /// Shared timeout guard.
    timeout_guard: Arc<ToolTimeoutGuard>,
    /// Shared result-size guard.
    result_guard: Arc<ResultSizeGuard>,
}

/// A configured governed engine.
///
/// The engine owns one immutable [`EngineConfig`] snapshot and runs the
/// provider-to-tool vertical slice for each [`TurnRequest`]. It owns the
/// complete turn lifecycle: the producer-side trace sink and event pump,
/// acceptance retries, memory/skill post-processing, delegation parent
/// assembly, and resume from recorded evidence. The CLI and ACP are adapters
/// that supply the host ports.
pub struct Engine {
    config: EngineConfig,
    dependencies: EngineDependencies,
    next_turn: AtomicU64,
    next_session: AtomicU64,
}
