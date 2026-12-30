//! Conversions from pure `jessica-config` sections into runtime-specific types.

use jessica_config::{
    BudgetConfig, CommandIsolationMode, ContextConfig, DelegationConfig,
    ReliabilityConfig as CliReliabilityConfig, ResolvedCommandIsolation, ToolProfile, ToolsConfig,
};
use jessica_core::types::Budget;
use jessica_engine::{
    CatalogProfile, ContextConfig as EngineContextConfig, ResultConfig as EngineResultConfig,
};
use jessica_harness::{IsolationMode, IsolationPolicy};
use jessica_providers::ReliabilityConfig as ProviderReliabilityConfig;
use jessica_runtime::DelegationLimits;

/// Converts a configuration budget into the runtime budget.
pub fn budget(config: &BudgetConfig) -> Budget {
    Budget::new(config.max_tokens, config.tool_timeout(), config.max_rounds)
}

/// Converts context settings into the engine's immutable configuration.
pub fn engine_context(config: &ContextConfig) -> EngineContextConfig {
    EngineContextConfig {
        enabled: config.enabled,
        max_context_tokens: config.max_context_tokens,
        reserve_output_tokens: config.reserve_output_tokens,
        compression_threshold: config.compression_threshold,
        keep_recent_turns: config.keep_recent_turns,
        summary_max_tokens: config.summary_max_tokens,
    }
}

/// Converts delegation settings into runtime limits.
pub fn delegation_limits(config: &DelegationConfig) -> DelegationLimits {
    DelegationLimits {
        max_rounds: config.max_rounds,
        timeout: config.timeout(),
        max_task_bytes: config.max_task_bytes,
        max_result_bytes: config.max_result_bytes,
        max_child_tool_calls: config.max_child_tool_calls,
        max_concurrent_children: config.max_concurrent_children,
    }
}

/// Converts provider reliability settings into the provider wrapper config.
pub fn provider_reliability(config: &CliReliabilityConfig) -> ProviderReliabilityConfig {
    ProviderReliabilityConfig {
        max_attempts: config.max_attempts,
        initial_backoff_ms: config.initial_backoff_ms,
        max_backoff_ms: config.max_backoff_ms,
        request_timeout_ms: config.request_timeout_ms,
        stream_idle_timeout_ms: config.stream_idle_timeout_ms,
        circuit_failure_threshold: config.circuit_failure_threshold,
        circuit_cooldown_ms: config.circuit_cooldown_ms,
        requests_per_minute: config.requests_per_minute,
        burst: config.burst,
        max_concurrent: config.max_concurrent,
    }
}

/// Maps the resolved tool settings into the engine's result configuration.
pub fn result_config(config: &ToolsConfig, max_result_bytes: usize) -> EngineResultConfig {
    EngineResultConfig {
        inline_threshold_bytes: config.effective_inline_threshold(max_result_bytes),
        max_inline_bytes: config.effective_max_inline_bytes(max_result_bytes),
        max_artifact_bytes: config.max_artifact_bytes,
        artifact_dir: config.artifact_dir.clone(),
        artifact_retention_days: config.artifact_retention_days,
        artifact_max_bytes: config.artifact_max_bytes,
    }
}

/// Maps a CLI tool profile into the engine catalog profile.
pub fn catalog_profile(profile: ToolProfile) -> CatalogProfile {
    match profile {
        ToolProfile::Readonly => CatalogProfile::Readonly,
        ToolProfile::Coding => CatalogProfile::Coding,
        ToolProfile::Ops => CatalogProfile::Ops,
        ToolProfile::Full => CatalogProfile::Full,
    }
}

/// Maps the resolved configuration policy into the harness isolation policy.
pub fn command_isolation(config: &ResolvedCommandIsolation) -> IsolationPolicy {
    IsolationPolicy {
        mode: match config.mode {
            CommandIsolationMode::Process => IsolationMode::Process,
            CommandIsolationMode::Isolated => IsolationMode::Isolated,
        },
        max_cpu_seconds: config.max_cpu_seconds,
        max_memory_bytes: config.max_memory_bytes,
        max_file_size_bytes: config.max_file_size_bytes,
        max_processes: config.max_processes,
        max_open_files: config.max_open_files,
    }
}
