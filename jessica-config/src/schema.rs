//! TOML configuration model for the governed Jessica runtime.
//!
//! Every setting that governs a session is explicit in the file: budgets,
//! the tool allowlist, the post-tool command sensor, the acceptance check, and
//! layered memory. Missing optional sections disable that component; the policy
//! default is the same allowlist the CLI has always exposed natively.

use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::defaults::{
    CHILD_TOOL_TIMEOUT, DEFAULT_BASH_TIMEOUT, DEFAULT_GREP_FILE_BYTES, DEFAULT_GREP_FILES,
    DEFAULT_GREP_IGNORES, DEFAULT_GREP_MATCHES, DEFAULT_GREP_OUTPUT_BYTES,
    DEFAULT_LIST_DIR_ENTRIES, DEFAULT_LIST_DIR_IGNORES, DEFAULT_OUTPUT_LIMIT,
    DELEGATE_TASK_TOOL_NAME, MAX_BURST, MAX_CONCURRENT, MAX_REQUESTS_PER_MINUTE, MAX_TIMEOUT_MS,
    MIN_RESULT_BYTES, effective_env_allowlist, is_sensitive_env_name, is_valid_env_name,
};
use crate::error::{ConfigError, invalid};

/// Tools registered by the CLI and allowed when no policy section is given.
const NATIVE_TOOLS: &[&str] = &["bash", "read_file", "write_file"];
/// Read-only tool set supplied by the `safe` profile preset.
const SAFE_TOOLS: &[&str] = &["read_file"];
/// Default event-store path, relative to the workspace root.
const DEFAULT_EVENTS_PATH: &str = ".jessica/events.db";
/// Default maximum number of tool schemas sent to the model in one turn.
const DEFAULT_MAX_EXPOSED_TOOLS: usize = 64;
/// Default maximum total schema bytes sent to the model in one turn.
const DEFAULT_MAX_TOOL_SCHEMA_BYTES: usize = 128 * 1024;
/// Default tool-result size below which the original content is returned.
const DEFAULT_INLINE_THRESHOLD_BYTES: usize = 32 * 1024;
/// Default hard cap on a managed tool result entering the model context.
const DEFAULT_MAX_INLINE_BYTES: usize = 64 * 1024;
/// Default maximum bytes stored in one artifact.
const DEFAULT_MAX_ARTIFACT_BYTES: usize = 16 * 1024 * 1024;
/// Default artifact directory, relative to the workspace root.
const DEFAULT_ARTIFACT_DIR: &str = ".jessica/artifacts";
/// Default number of days an artifact is retained.
const DEFAULT_ARTIFACT_RETENTION_DAYS: u64 = 7;
/// Default total byte budget for retained artifacts.
const DEFAULT_ARTIFACT_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Default CPU-time limit for one isolated command, in seconds.
const DEFAULT_ISOLATION_MAX_CPU_SECONDS: u64 = 10;
/// Default address-space limit for one isolated command, in MiB.
const DEFAULT_ISOLATION_MAX_MEMORY_MB: u64 = 512;
/// Default created-file size limit for one isolated command, in MiB.
const DEFAULT_ISOLATION_MAX_FILE_SIZE_MB: u64 = 64;
/// Default process-count limit for one isolated command.
///
/// Linux applies `RLIMIT_NPROC` per real UID across all of the user's
/// processes and threads, so the default is intentionally well above a typical
/// desktop session's thread count. A tighter per-command-tree cap requires
/// cgroup v2 and is deferred to a later hardening task.
const DEFAULT_ISOLATION_MAX_PROCESSES: u64 = 1024;
/// Default open-file limit for one isolated command.
const DEFAULT_ISOLATION_MAX_OPEN_FILES: u64 = 256;

/// Default token budget for a session (prompt plus completion tokens).
const DEFAULT_MAX_TOKENS: u64 = 1_000_000;
/// Default context-window budget once context management is enabled.
const DEFAULT_MAX_CONTEXT_TOKENS: u64 = 128_000;
/// Default number of context tokens reserved for the model's response.
const DEFAULT_RESERVE_OUTPUT_TOKENS: u64 = 8_000;
/// Default fraction of the usable context window that triggers compression.
const DEFAULT_COMPRESSION_THRESHOLD: f64 = 0.8;
/// Default number of most recent completed turns compression preserves.
const DEFAULT_KEEP_RECENT_TURNS: u32 = 4;
/// Default token cap for a compression summary.
const DEFAULT_SUMMARY_MAX_TOKENS: u64 = 2_000;
/// Default per-tool wall-clock timeout.
const DEFAULT_TOOL_TIMEOUT_MS: u64 = 10_000;
/// Default number of model rounds in one attempt.
const DEFAULT_MAX_ROUNDS: u32 = 16;
/// Default number of consecutive no-progress rounds before stopping.
const DEFAULT_MAX_STUCK_ROUNDS: u32 = 3;
/// Default maximum size of one tool result.
const DEFAULT_MAX_RESULT_BYTES: usize = 64 * 1024;
/// Default additional acceptance attempts after the first failure.
const DEFAULT_MAX_RETRIES: u32 = 2;
/// Default memory database path, resolved against the CLI workspace root.
const DEFAULT_MEMORY_PATH: &str = ".jessica/memory.db";
/// Default number of memory entries requested by one recall.
const DEFAULT_RECALL_LIMIT: usize = 5;
/// Default byte budget for the injected memory system message.
const DEFAULT_MAX_INJECT_BYTES: usize = 4096;
/// Default skill database path, resolved against the CLI workspace root.
const DEFAULT_SKILLS_PATH: &str = ".jessica/skills.db";
/// Default minimum tool calls required to distill a turn.
const DEFAULT_SKILL_MIN_TOOL_CALLS: usize = 5;
/// Default minimum assistant rounds required to distill a turn.
const DEFAULT_SKILL_MIN_ROUNDS: usize = 2;
/// Default byte budget for the escaped distillation source content.
const DEFAULT_SKILL_MAX_SOURCE_BYTES: usize = 16 * 1024;
/// Default number of skills requested by one recall.
const DEFAULT_SKILL_RECALL_LIMIT: usize = 3;
/// Default byte budget for the injected skill system message.
const DEFAULT_SKILL_MAX_INJECT_BYTES: usize = 2048;
/// Default skill relevance floor; zero disables score filtering.
const DEFAULT_SKILL_MIN_SCORE: f64 = 0.0;
/// Default wall-clock timeout for one controlled distillation call.
const DEFAULT_SKILL_DISTILL_TIMEOUT_MS: u64 = 30_000;
/// Default grace period for draining the skill worker before exit.
const DEFAULT_SKILL_DRAIN_TIMEOUT_MS: u64 = 30_000;
/// Default attempts per distillation job, including the first.
const DEFAULT_SKILL_MAX_ATTEMPTS: usize = 2;
/// Default number of model rounds for one delegated child agent.
const DEFAULT_DELEGATION_MAX_ROUNDS: u32 = 4;
/// Default wall-clock limit for one delegated child agent.
const DEFAULT_DELEGATION_TIMEOUT_MS: u64 = 8_000;
/// Default maximum UTF-8 byte length of a delegated task.
const DEFAULT_DELEGATION_MAX_TASK_BYTES: usize = 8_192;
/// Default maximum byte length of a delegated result.
const DEFAULT_DELEGATION_MAX_RESULT_BYTES: usize = 32_768;
/// Default maximum number of tool calls a delegated child may request.
const DEFAULT_DELEGATION_MAX_CHILD_TOOL_CALLS: u32 = 20;
/// Default maximum number of sibling children running at the same time.
const DEFAULT_DELEGATION_MAX_CONCURRENT_CHILDREN: u32 = 1;
/// Default total provider attempts, including the first.
const DEFAULT_RELIABILITY_MAX_ATTEMPTS: u32 = 3;
/// Default delay after the first failed provider attempt, in milliseconds.
const DEFAULT_RELIABILITY_INITIAL_BACKOFF_MS: u64 = 250;
/// Default cap for provider retry backoff, in milliseconds.
const DEFAULT_RELIABILITY_MAX_BACKOFF_MS: u64 = 4_000;
/// Default provider request setup timeout, in milliseconds.
const DEFAULT_RELIABILITY_REQUEST_TIMEOUT_MS: u64 = 30_000;
/// Default provider stream idle timeout, in milliseconds.
const DEFAULT_RELIABILITY_STREAM_IDLE_TIMEOUT_MS: u64 = 120_000;
/// Default failed logical calls before the circuit opens.
const DEFAULT_RELIABILITY_CIRCUIT_FAILURE_THRESHOLD: u32 = 5;
/// Default circuit-breaker cooldown, in milliseconds.
const DEFAULT_RELIABILITY_CIRCUIT_COOLDOWN_MS: u64 = 30_000;
/// Default provider request starts per minute. Zero disables rate limiting.
const DEFAULT_RELIABILITY_REQUESTS_PER_MINUTE: u32 = 0;
/// Default token-bucket capacity.
const DEFAULT_RELIABILITY_BURST: u32 = 1;
/// Default concurrent provider attempts. Zero disables the limit.
const DEFAULT_RELIABILITY_MAX_CONCURRENT: u32 = 0;
/// Default maximum number of live ACP sessions.
const DEFAULT_ACP_MAX_SESSIONS: usize = 8;
/// Default maximum UTF-8 byte length of one assembled ACP prompt.
const DEFAULT_ACP_MAX_PROMPT_BYTES: usize = 1024 * 1024;
/// Default maximum number of messages retained in ACP session history.
const DEFAULT_ACP_MAX_HISTORY_MESSAGES: usize = 200;
/// Default maximum serialized byte length of ACP session history.
const DEFAULT_ACP_MAX_HISTORY_BYTES: usize = 2 * 1024 * 1024;
/// Default number of retained lines for the in-memory logging ring sink.
const DEFAULT_LOG_RING_CAPACITY: usize = 1024;
/// Default maximum size of one log file before rotation.
const DEFAULT_LOG_FILE_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// Default interval between metrics snapshot exports, in seconds.
const DEFAULT_METRICS_INTERVAL_SECS: u64 = 60;

/// Built-in configuration preset.
///
/// A preset supplies defaults for fields the document does not set explicitly.
/// It never overrides an explicit value. Presets deliberately do not enable
/// memory, skills, or reliability: those subsystems write data or spend tokens,
/// so opting in stays an explicit decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfilePreset {
    /// Read-only tools with trace persistence.
    Safe,
    /// Native tools with trace persistence.
    #[default]
    Dev,
    /// Non-interactive work with native tools and trace persistence.
    Ci,
    /// Native tools with trace persistence for experimentation.
    Lab,
}

impl ProfilePreset {
    /// Returns the tool allowlist supplied when the document does not set
    /// `policy.allowed_tools`.
    fn allowed_tools(self) -> &'static [&'static str] {
        match self {
            Self::Safe => SAFE_TOOLS,
            Self::Dev | Self::Ci | Self::Lab => NATIVE_TOOLS,
        }
    }
}

/// Controls whether turns are recorded to the event store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceMode {
    /// Every turn is written to the event store. This is the default.
    #[default]
    Strict,
    /// No trace is written. An explicit `events.path` is rejected because it
    /// would silently contradict this mode.
    Off,
}

impl TraceMode {
    /// Returns whether traces are persisted in this mode.
    pub fn is_enabled(self) -> bool {
        matches!(self, Self::Strict)
    }
}

/// Profile preset and trace policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProfileConfig {
    /// Preset supplying defaults for unset fields.
    pub preset: ProfilePreset,
    /// Whether trace persistence is enabled.
    pub trace: TraceMode,
}

impl ProfileConfig {
    /// Returns whether trace persistence is enabled.
    pub fn trace_enabled(&self) -> bool {
        self.trace.is_enabled()
    }
}

/// Which tools a turn is allowed to expose to the model.
///
/// A profile narrows the configured policy; it never expands it. The `full`
/// profile preserves the behavior of configurations written before tool
/// profiles existed and is therefore the default. Third-party tools (WASM and
/// MCP) are exposed only by `full`; native tools follow the table below.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolProfile {
    /// Only read-only native tools.
    Readonly,
    /// Read-only tools plus `write_file`.
    Coding,
    /// Read-only tools plus `bash`.
    Ops,
    /// Every native tool and every allowlisted third-party tool. This is the
    /// default so existing configurations keep their tool surface.
    #[default]
    Full,
}

/// Optional per-tool limits.
///
/// Both fields are optional. An absent timeout falls back to
/// `budget.tool_timeout_ms`; an absent argument limit disables the precheck.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolLimitConfig {
    /// Wall-clock timeout for this tool, in milliseconds.
    ///
    /// Must be at least 1 and must not exceed `budget.tool_timeout_ms`. The
    /// `bash` tool additionally cannot exceed its internal 10-second timeout.
    pub timeout_ms: Option<u64>,
    /// Maximum serialized JSON argument size for this tool, in bytes.
    ///
    /// Must be at least 1 when present. The check runs before policy,
    /// permission, and execution.
    pub max_args_bytes: Option<usize>,
}

/// Command isolation mode shared by every supervised command path.
///
/// `process` is the compatibility mode and is not a security sandbox.
/// `isolated` enables OS-enforced isolation and fails closed when the host
/// cannot provide it. `container` is intentionally absent and rejected by
/// configuration loading.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandIsolationMode {
    /// Compatibility mode: deadline, cleared environment, and output caps only.
    ///
    /// Process-group cleanup, rlimits, and `no_new_privs` are not applied.
    #[default]
    Process,
    /// OS-enforced isolation for commands, sensors, acceptance checks, and
    /// delegated children. Unsupported platforms fail closed instead of
    /// falling back to [`CommandIsolationMode::Process`].
    Isolated,
}

/// Shared command isolation policy.
///
/// The policy is optional in TOML and defaults to `mode = "process"` so
/// existing configurations keep their behavior. Setting
/// `[tools.bash].sandbox = "isolated"` is an explicit opt-in that raises the
/// effective shared mode to `isolated`; a `process` bash setting can never
/// relax a globally isolated policy.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommandIsolationConfig {
    /// Shared isolation mode. Defaults to `process`.
    pub mode: CommandIsolationMode,
    /// Whether `isolated` commands may access IP networking. Defaults to false.
    ///
    /// On Linux the default deny blocks TCP bind/connect and IP socket creation;
    /// setting this to true explicitly disables those network restrictions while
    /// keeping filesystem and resource isolation active.
    pub network: bool,
    /// Maximum CPU time for one isolated command, in seconds. Must be positive.
    pub max_cpu_seconds: u64,
    /// Maximum address space for one isolated command, in MiB. Must be positive.
    pub max_memory_mb: u64,
    /// Maximum file size an isolated command may create, in MiB. Must be positive.
    pub max_file_size_mb: u64,
    /// Maximum process count available to an isolated command. Must be positive.
    ///
    /// Linux maps this to `RLIMIT_NPROC`, which is enforced per real UID across
    /// the user's processes and threads rather than per command tree.
    pub max_processes: u64,
    /// Maximum open files available to an isolated command. Must be positive.
    pub max_open_files: u64,
    /// Additional directories that `isolated` commands may write to.
    ///
    /// Relative paths resolve against the workspace root. The command's working
    /// directory and a dedicated per-command temporary directory are always
    /// writable. Entries must be non-empty directories without `.` or `..`
    /// components; `$HOME` and credential directories are rejected at runtime.
    pub writable_roots: Vec<PathBuf>,
}

impl Default for CommandIsolationConfig {
    fn default() -> Self {
        Self {
            mode: CommandIsolationMode::Process,
            network: false,
            max_cpu_seconds: DEFAULT_ISOLATION_MAX_CPU_SECONDS,
            max_memory_mb: DEFAULT_ISOLATION_MAX_MEMORY_MB,
            max_file_size_mb: DEFAULT_ISOLATION_MAX_FILE_SIZE_MB,
            max_processes: DEFAULT_ISOLATION_MAX_PROCESSES,
            max_open_files: DEFAULT_ISOLATION_MAX_OPEN_FILES,
            writable_roots: Vec::new(),
        }
    }
}

impl CommandIsolationConfig {
    /// Rejects zero limits and values that cannot be converted to byte limits.
    pub fn validate(&self) -> Result<(), ConfigError> {
        for (field, value) in [
            ("command_isolation.max_cpu_seconds", self.max_cpu_seconds),
            ("command_isolation.max_memory_mb", self.max_memory_mb),
            ("command_isolation.max_file_size_mb", self.max_file_size_mb),
            ("command_isolation.max_processes", self.max_processes),
            ("command_isolation.max_open_files", self.max_open_files),
        ] {
            if value == 0 {
                return Err(invalid(format!("{field} must be at least 1")));
            }
        }
        if self.max_memory_mb.checked_mul(1024 * 1024).is_none() {
            return Err(invalid(
                "command_isolation.max_memory_mb is too large to convert to bytes",
            ));
        }
        if self.max_file_size_mb.checked_mul(1024 * 1024).is_none() {
            return Err(invalid(
                "command_isolation.max_file_size_mb is too large to convert to bytes",
            ));
        }
        validate_writable_roots(&self.writable_roots)?;
        Ok(())
    }

    /// Resolves the effective shared policy, allowing bash to tighten but not
    /// relax the global mode.
    pub fn resolve(&self, bash: BashSandbox) -> ResolvedCommandIsolation {
        let mode = match (self.mode, bash) {
            (CommandIsolationMode::Isolated, _) | (_, BashSandbox::Isolated) => {
                CommandIsolationMode::Isolated
            }
            (CommandIsolationMode::Process, BashSandbox::Process) => CommandIsolationMode::Process,
        };
        ResolvedCommandIsolation {
            mode,
            network: self.network,
            max_cpu_seconds: self.max_cpu_seconds,
            max_memory_bytes: self.max_memory_mb.saturating_mul(1024 * 1024),
            max_file_size_bytes: self.max_file_size_mb.saturating_mul(1024 * 1024),
            max_processes: self.max_processes,
            max_open_files: self.max_open_files,
            writable_roots: self.writable_roots.clone(),
        }
    }
}

/// Command isolation settings after the bash compatibility field is merged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCommandIsolation {
    /// Effective shared isolation mode.
    pub mode: CommandIsolationMode,
    /// Whether isolated commands may access IP networking.
    pub network: bool,
    /// Effective CPU-time limit in seconds.
    pub max_cpu_seconds: u64,
    /// Effective address-space limit in bytes.
    pub max_memory_bytes: u64,
    /// Effective created-file size limit in bytes.
    pub max_file_size_bytes: u64,
    /// Effective process-count limit.
    pub max_processes: u64,
    /// Effective open-file limit.
    pub max_open_files: u64,
    /// Additional writable roots, still relative to the workspace when configured
    /// as relative paths.
    pub writable_roots: Vec<PathBuf>,
}

/// Rejects writable-root entries that are empty, ambiguous, or filesystem roots.
fn validate_writable_roots(roots: &[PathBuf]) -> Result<(), ConfigError> {
    for root in roots {
        if root.as_os_str().is_empty() {
            return Err(invalid(
                "command_isolation.writable_roots entries must not be empty",
            ));
        }
        let mut has_normal = false;
        for component in root.components() {
            match component {
                Component::Normal(_) => has_normal = true,
                Component::RootDir => {}
                Component::CurDir | Component::ParentDir | Component::Prefix(_) => {
                    return Err(invalid(
                        "command_isolation.writable_roots entries must not contain `.`, `..`, or platform prefixes",
                    ));
                }
            }
        }
        if !has_normal {
            return Err(invalid(
                "command_isolation.writable_roots entries must name a non-root directory",
            ));
        }
    }
    Ok(())
}

/// Sandbox used to run the native `bash` tool.
///
/// `process` preserves the compatibility supervisor. `isolated` is an explicit
/// opt-in that raises the shared `[command_isolation]` mode to `isolated`.
/// Unsupported values such as `container` are rejected while loading.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BashSandbox {
    /// Run bash under the compatibility process supervisor.
    ///
    /// The supervisor enforces a deadline, cleared environment, and output
    /// caps. This mode is not a security sandbox.
    #[default]
    Process,
    /// Run bash and every other supervised command with OS isolation.
    ///
    /// Capability preflight and runtime enforcement are fail-closed.
    Isolated,
}

/// Configuration for the native `bash` tool.
///
/// Bash is disabled by default. It enters the catalog only when `enabled` is
/// explicitly true, even if `policy.allowed_tools` and `tools.profile` include
/// it. `sandbox = "isolated"` tightens the shared command isolation mode.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BashToolConfig {
    /// Whether bash may enter this turn's catalog.
    ///
    /// Defaults to false.
    pub enabled: bool,
    /// Sandbox mode (`process` or `isolated`). This can tighten but never relax
    /// `[command_isolation].mode`.
    pub sandbox: BashSandbox,
    /// Wall-clock timeout for this tool, in milliseconds.
    ///
    /// Must be at least 1 and must not exceed `budget.tool_timeout_ms` or the
    /// bash tool's internal 10-second deadline.
    pub timeout_ms: Option<u64>,
    /// Maximum serialized JSON argument size for this tool, in bytes.
    ///
    /// Must be at least 1 when present. The check runs before policy,
    /// permission, and execution.
    pub max_args_bytes: Option<usize>,
}

impl Default for BashToolConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sandbox: BashSandbox::Process,
            timeout_ms: None,
            max_args_bytes: None,
        }
    }
}

impl BashToolConfig {
    /// Returns the generic limits view used by shared validation.
    fn limits(&self) -> ToolLimitConfig {
        ToolLimitConfig {
            timeout_ms: self.timeout_ms,
            max_args_bytes: self.max_args_bytes,
        }
    }
}

/// Backend used for native `bash` and `exec` commands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandBackend {
    /// Use the ACP client terminal when it advertises `terminal`; otherwise
    /// use the local supervisor.
    #[default]
    Auto,
    /// Always execute in the Jessica process under the local supervisor.
    Local,
    /// Require the ACP client terminal. A client without the capability
    /// receives a structured tool error instead of a silent fallback.
    Acp,
}

/// Command backend and terminal limits.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommandToolConfig {
    /// Backend used for `bash` and `exec`.
    pub backend: CommandBackend,
    /// Maximum concurrent client terminals per ACP session.
    pub max_terminals_per_session: usize,
}

impl Default for CommandToolConfig {
    fn default() -> Self {
        Self {
            backend: CommandBackend::Local,
            max_terminals_per_session: 4,
        }
    }
}

/// Configuration for the native `list_dir` tool.
///
/// The ignored names are matched against entries at the listed directory level.
/// An empty list disables skipping. Every entry must be a single normal path
/// component such as `.git` or `target`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ListDirToolConfig {
    /// Wall-clock timeout for this tool, in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Maximum serialized JSON argument size for this tool, in bytes.
    pub max_args_bytes: Option<usize>,
    /// Entry names skipped by `list_dir`.
    #[serde(default = "default_list_dir_ignores")]
    pub ignore_dirs: Vec<String>,
    /// Maximum number of entries rendered.
    #[serde(default = "default_list_dir_entries")]
    pub max_entries: usize,
}

impl Default for ListDirToolConfig {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            max_args_bytes: None,
            ignore_dirs: default_list_dir_ignores(),
            max_entries: default_list_dir_entries(),
        }
    }
}

impl ListDirToolConfig {
    /// Returns the generic limits view used by shared validation.
    fn limits(&self) -> ToolLimitConfig {
        ToolLimitConfig {
            timeout_ms: self.timeout_ms,
            max_args_bytes: self.max_args_bytes,
        }
    }
}

/// Returns the default `list_dir` ignored entry names.
fn default_list_dir_ignores() -> Vec<String> {
    DEFAULT_LIST_DIR_IGNORES
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

/// Returns the default `list_dir` entry cap.
fn default_list_dir_entries() -> usize {
    DEFAULT_LIST_DIR_ENTRIES
}

/// Configuration for the native literal `grep` tool.
///
/// The ignored names apply to traversed directories. All numeric limits must be
/// at least 1.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GrepToolConfig {
    /// Wall-clock timeout for this tool, in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Maximum serialized JSON argument size for this tool, in bytes.
    pub max_args_bytes: Option<usize>,
    /// Directory names skipped during the walk.
    #[serde(default = "default_grep_ignores")]
    pub ignore_dirs: Vec<String>,
    /// Maximum number of regular files read.
    #[serde(default = "default_grep_files")]
    pub max_files: usize,
    /// Maximum file size in bytes; larger files are skipped.
    #[serde(default = "default_grep_file_bytes")]
    pub max_file_bytes: usize,
    /// Maximum number of matching lines returned.
    #[serde(default = "default_grep_matches")]
    pub max_matches: usize,
    /// Maximum bytes of rendered match output.
    #[serde(default = "default_grep_output_bytes")]
    pub max_output_bytes: usize,
}

impl Default for GrepToolConfig {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            max_args_bytes: None,
            ignore_dirs: default_grep_ignores(),
            max_files: default_grep_files(),
            max_file_bytes: default_grep_file_bytes(),
            max_matches: default_grep_matches(),
            max_output_bytes: default_grep_output_bytes(),
        }
    }
}

impl GrepToolConfig {
    /// Returns the generic limits view used by shared validation.
    fn limits(&self) -> ToolLimitConfig {
        ToolLimitConfig {
            timeout_ms: self.timeout_ms,
            max_args_bytes: self.max_args_bytes,
        }
    }
}

/// Returns the default `grep` ignored directory names.
fn default_grep_ignores() -> Vec<String> {
    DEFAULT_GREP_IGNORES
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

/// Returns the default `grep` file cap.
fn default_grep_files() -> usize {
    DEFAULT_GREP_FILES
}

/// Returns the default `grep` per-file byte cap.
fn default_grep_file_bytes() -> usize {
    DEFAULT_GREP_FILE_BYTES
}

/// Returns the default `grep` match cap.
fn default_grep_matches() -> usize {
    DEFAULT_GREP_MATCHES
}

/// Returns the default `grep` rendered-output cap.
fn default_grep_output_bytes() -> usize {
    DEFAULT_GREP_OUTPUT_BYTES
}

/// Execution supervisor settings shared by command-backed components.
///
/// The supervisor starts every command with an empty environment, passes only
/// allowlisted variables, bounds the complete spawn/read/wait lifecycle, and
/// caps captured output. Numeric fields are optional so an omitted value can
/// inherit the session budget; every present value must be at least 1.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SupervisorConfig {
    /// Additional environment variable names on top of the built-in defaults.
    ///
    /// The defaults (`PATH`, `HOME`, `LANG`, `TERM`, `TMPDIR`) cannot be
    /// removed. Entries must be concrete names: empty names, wildcards, and
    /// credential-bearing names are rejected.
    pub env_allowlist: Vec<String>,
    /// Wall-clock deadline for command-backed tools, in milliseconds.
    ///
    /// Defaults to the smaller of `budget.tool_timeout_ms` and the bash tool's
    /// 10-second internal deadline. The bash tool never exceeds that internal
    /// deadline even when this value is larger.
    pub command_timeout_ms: Option<u64>,
    /// Maximum captured bytes per output stream for bash, sensors, and
    /// acceptance checks.
    ///
    /// Defaults to the smaller of 64 KiB and `budget.max_result_bytes`. The
    /// rendered bash result is capped at this value after truncation notices
    /// are added, so a capped result never exceeds `budget.max_result_bytes`.
    pub max_output_bytes: Option<usize>,
    /// Wall-clock deadline for one command sensor run, in milliseconds.
    ///
    /// Defaults to the resolved command deadline.
    pub sensor_timeout_ms: Option<u64>,
    /// Wall-clock deadline for one acceptance check attempt, in milliseconds.
    ///
    /// Defaults to the resolved command deadline.
    pub acceptance_timeout_ms: Option<u64>,
}

impl SupervisorConfig {
    /// Rejects unusable names, non-positive values, and limits that could
    /// exceed the session budgets.
    fn validate(&self, global_timeout_ms: u64, max_result_bytes: usize) -> Result<(), ConfigError> {
        for name in &self.env_allowlist {
            if !is_valid_env_name(name) {
                return Err(invalid(format!(
                    "tools.supervisor.env_allowlist contains invalid name `{name}`: empty names, whitespace, `=`, NUL, `*`, and `?` are not allowed"
                )));
            }
            if is_sensitive_env_name(name) {
                return Err(invalid(format!(
                    "tools.supervisor.env_allowlist must not include credential-bearing variable `{name}`"
                )));
            }
        }
        validate_supervisor_timeout(
            "tools.supervisor.command_timeout_ms",
            self.command_timeout_ms,
            global_timeout_ms,
        )?;
        validate_supervisor_timeout(
            "tools.supervisor.sensor_timeout_ms",
            self.sensor_timeout_ms,
            global_timeout_ms,
        )?;
        validate_supervisor_timeout(
            "tools.supervisor.acceptance_timeout_ms",
            self.acceptance_timeout_ms,
            global_timeout_ms,
        )?;
        if let Some(bytes) = self.max_output_bytes {
            if bytes == 0 {
                return Err(invalid(
                    "tools.supervisor.max_output_bytes must be at least 1",
                ));
            }
            if bytes > max_result_bytes {
                return Err(invalid(
                    "tools.supervisor.max_output_bytes must not exceed budget.max_result_bytes",
                ));
            }
        }
        Ok(())
    }
}

fn validate_supervisor_timeout(
    field: &str,
    value: Option<u64>,
    global_timeout_ms: u64,
) -> Result<(), ConfigError> {
    if let Some(timeout_ms) = value {
        if timeout_ms == 0 {
            return Err(invalid(format!("{field} must be at least 1")));
        }
        if timeout_ms > global_timeout_ms {
            return Err(invalid(format!(
                "{field} must not exceed budget.tool_timeout_ms"
            )));
        }
    }
    Ok(())
}

/// Supervisor settings after defaults and session budgets are applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSupervisor {
    /// Effective allowlist, including the built-in defaults.
    pub env_allowlist: Vec<String>,
    /// Effective deadline for command-backed tools.
    pub command_timeout: Duration,
    /// Effective per-stream captured-byte limit.
    pub max_output_bytes: usize,
    /// Effective deadline for one command sensor run.
    pub sensor_timeout: Duration,
    /// Effective deadline for one acceptance check attempt.
    pub acceptance_timeout: Duration,
}

/// Tool catalog and exposure settings.
///
/// The catalog is rebuilt for every turn from the configured policy, this
/// profile, native tools, WASM manifests, session MCP tools, and delegation.
/// Tools outside the resulting set are not registered, so they are neither
/// sent to the model nor executable.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToolsConfig {
    /// Tool profile applied on top of `policy.allowed_tools`.
    pub profile: ToolProfile,
    /// Maximum number of exposed tools. Exceeding it fails turn startup.
    pub max_exposed_tools: usize,
    /// Maximum total serialized schema bytes exposed in one turn.
    pub max_tool_schema_bytes: usize,
    /// Results at or below this byte length are returned unchanged.
    pub inline_threshold_bytes: usize,
    /// Hard cap on a managed result entering the model context.
    pub max_inline_bytes: usize,
    /// Maximum bytes stored in one artifact.
    pub max_artifact_bytes: usize,
    /// Directory for content-addressed artifacts, relative to the workspace.
    pub artifact_dir: PathBuf,
    /// Number of days an artifact is retained.
    pub artifact_retention_days: u64,
    /// Total byte budget for retained artifacts.
    pub artifact_max_bytes: u64,
    /// Optional limits for the native `read_file` tool.
    pub read_file: ToolLimitConfig,
    /// Optional limits for the native `write_file` tool.
    pub write_file: ToolLimitConfig,
    /// Optional limits for the native `apply_patch` tool.
    pub apply_patch: ToolLimitConfig,
    /// Optional limits for the native `edit_file` tool.
    pub edit_file: ToolLimitConfig,
    /// Enable gate and optional limits for the native `bash` tool.
    pub bash: BashToolConfig,
    /// Backend and terminal limits for `bash` and `exec`.
    pub command: CommandToolConfig,
    /// Ignore list and limits for the native `list_dir` tool.
    pub list_dir: ListDirToolConfig,
    /// Ignore list, search bounds, and limits for the native `grep` tool.
    pub grep: GrepToolConfig,
    /// Optional limits for the native `git_status` tool.
    pub git_status: ToolLimitConfig,
    /// Optional limits for the native `git_diff` tool.
    pub git_diff: ToolLimitConfig,
    /// Optional limits for the native `exec` tool.
    pub exec: ToolLimitConfig,
    /// Execution supervisor settings.
    pub supervisor: SupervisorConfig,
}

impl Default for ToolsConfig {
    fn default() -> Self {
        Self {
            profile: ToolProfile::Full,
            max_exposed_tools: DEFAULT_MAX_EXPOSED_TOOLS,
            max_tool_schema_bytes: DEFAULT_MAX_TOOL_SCHEMA_BYTES,
            inline_threshold_bytes: DEFAULT_INLINE_THRESHOLD_BYTES,
            max_inline_bytes: DEFAULT_MAX_INLINE_BYTES,
            max_artifact_bytes: DEFAULT_MAX_ARTIFACT_BYTES,
            artifact_dir: PathBuf::from(DEFAULT_ARTIFACT_DIR),
            artifact_retention_days: DEFAULT_ARTIFACT_RETENTION_DAYS,
            artifact_max_bytes: DEFAULT_ARTIFACT_MAX_BYTES,
            read_file: ToolLimitConfig::default(),
            write_file: ToolLimitConfig::default(),
            apply_patch: ToolLimitConfig::default(),
            edit_file: ToolLimitConfig::default(),
            bash: BashToolConfig::default(),
            command: CommandToolConfig::default(),
            list_dir: ListDirToolConfig::default(),
            grep: GrepToolConfig::default(),
            git_status: ToolLimitConfig::default(),
            git_diff: ToolLimitConfig::default(),
            exec: ToolLimitConfig::default(),
            supervisor: SupervisorConfig::default(),
        }
    }
}

impl ToolsConfig {
    /// Returns the effective command deadline before the bash-specific cap.
    ///
    /// The default is the smaller of `fallback` and the bash tool's original
    /// 10-second deadline, so adding the supervisor cannot silently widen
    /// existing configurations.
    pub fn command_timeout(&self, fallback: Duration) -> Duration {
        self.supervisor
            .command_timeout_ms
            .map(Duration::from_millis)
            .unwrap_or_else(|| fallback.min(DEFAULT_BASH_TIMEOUT))
    }

    /// Returns the effective timeout for one tool.
    ///
    /// A per-tool override replaces `fallback`. Validation has already ensured
    /// it is positive and no larger than the global timeout. The `bash` tool is
    /// additionally capped by its internal deadline and the supervisor command
    /// deadline so the descriptor never advertises a longer run than the tool
    /// can honor.
    pub fn timeout_for(&self, name: &str, fallback: Duration) -> Duration {
        let configured = match name {
            "read_file" => self.read_file.timeout_ms,
            "write_file" => self.write_file.timeout_ms,
            "apply_patch" => self.apply_patch.timeout_ms,
            "edit_file" => self.edit_file.timeout_ms,
            "bash" => self.bash.timeout_ms,
            "list_dir" => self.list_dir.timeout_ms,
            "grep" => self.grep.timeout_ms,
            "git_status" => self.git_status.timeout_ms,
            "git_diff" => self.git_diff.timeout_ms,
            "exec" => self.exec.timeout_ms,
            _ => None,
        }
        .map(Duration::from_millis)
        .unwrap_or(fallback);
        if name == "bash" {
            configured
                .min(DEFAULT_BASH_TIMEOUT)
                .min(self.command_timeout(fallback))
        } else {
            configured
        }
    }

    /// Resolves supervisor defaults against the session budgets.
    pub fn resolved_supervisor(&self, budget: &BudgetConfig) -> ResolvedSupervisor {
        let command_timeout = self.command_timeout(budget.tool_timeout());
        ResolvedSupervisor {
            env_allowlist: effective_env_allowlist(&self.supervisor.env_allowlist),
            command_timeout,
            max_output_bytes: self
                .supervisor
                .max_output_bytes
                .unwrap_or_else(|| DEFAULT_OUTPUT_LIMIT.min(budget.max_result_bytes)),
            sensor_timeout: self
                .supervisor
                .sensor_timeout_ms
                .map(Duration::from_millis)
                .unwrap_or(command_timeout),
            acceptance_timeout: self
                .supervisor
                .acceptance_timeout_ms
                .map(Duration::from_millis)
                .unwrap_or(command_timeout),
        }
    }

    /// Returns the argument-size limit for one tool, if configured.
    pub fn max_args_bytes(&self, name: &str) -> Option<usize> {
        match name {
            "read_file" => self.read_file.max_args_bytes,
            "write_file" => self.write_file.max_args_bytes,
            "apply_patch" => self.apply_patch.max_args_bytes,
            "edit_file" => self.edit_file.max_args_bytes,
            "bash" => self.bash.max_args_bytes,
            "list_dir" => self.list_dir.max_args_bytes,
            "grep" => self.grep.max_args_bytes,
            "git_status" => self.git_status.max_args_bytes,
            "git_diff" => self.git_diff.max_args_bytes,
            "exec" => self.exec.max_args_bytes,
            _ => None,
        }
    }

    /// Returns the effective hard cap for one managed tool result.
    ///
    /// The configured `max_inline_bytes` is additionally bounded by
    /// `budget.max_result_bytes`. Existing configurations with a small result
    /// guard therefore keep working: a managed preview can never trip the
    /// guard, which remains the final internal invariant.
    pub fn effective_max_inline_bytes(&self, max_result_bytes: usize) -> usize {
        self.max_inline_bytes.min(max_result_bytes)
    }

    /// Returns the effective threshold below which results stay inline.
    ///
    /// The configured threshold is clamped to the effective inline cap so an
    /// unusual budget cannot make the manager return an oversized result.
    pub fn effective_inline_threshold(&self, max_result_bytes: usize) -> usize {
        self.inline_threshold_bytes
            .min(self.effective_max_inline_bytes(max_result_bytes))
    }

    /// Rejects unusable exposure budgets, supervisor settings, and per-tool
    /// limits.
    ///
    /// `global_timeout_ms` is `budget.tool_timeout_ms`; per-tool overrides must
    /// not exceed it. The bash override is additionally capped by the smaller
    /// of the tool's internal deadline and the supervisor command deadline so
    /// the descriptor cannot advertise a deadline the tool ignores.
    /// `max_result_bytes` bounds the supervisor output cap so truncated bash
    /// results cannot trip the result-size guard.
    pub fn validate(
        &self,
        global_timeout_ms: u64,
        max_result_bytes: usize,
    ) -> Result<(), ConfigError> {
        if self.max_exposed_tools == 0 {
            return Err(invalid("tools.max_exposed_tools must be at least 1"));
        }
        if self.max_tool_schema_bytes == 0 {
            return Err(invalid("tools.max_tool_schema_bytes must be at least 1"));
        }
        if self.inline_threshold_bytes == 0 {
            return Err(invalid("tools.inline_threshold_bytes must be at least 1"));
        }
        if self.max_inline_bytes == 0 {
            return Err(invalid("tools.max_inline_bytes must be at least 1"));
        }
        if self.max_artifact_bytes == 0 {
            return Err(invalid("tools.max_artifact_bytes must be at least 1"));
        }
        if self.inline_threshold_bytes > self.max_inline_bytes {
            return Err(invalid(
                "tools.inline_threshold_bytes must not exceed tools.max_inline_bytes",
            ));
        }
        if self.max_inline_bytes > self.max_artifact_bytes {
            return Err(invalid(
                "tools.max_inline_bytes must not exceed tools.max_artifact_bytes",
            ));
        }
        if self.artifact_retention_days == 0 {
            return Err(invalid("tools.artifact_retention_days must be at least 1"));
        }
        if self.artifact_max_bytes == 0 {
            return Err(invalid("tools.artifact_max_bytes must be at least 1"));
        }
        validate_artifact_dir(&self.artifact_dir)?;
        self.supervisor
            .validate(global_timeout_ms, max_result_bytes)?;
        validate_tool_limits("tools.read_file", &self.read_file, global_timeout_ms, None)?;
        validate_tool_limits(
            "tools.write_file",
            &self.write_file,
            global_timeout_ms,
            None,
        )?;
        validate_tool_limits(
            "tools.apply_patch",
            &self.apply_patch,
            global_timeout_ms,
            None,
        )?;
        validate_tool_limits("tools.edit_file", &self.edit_file, global_timeout_ms, None)?;
        let bash_internal_ms = DEFAULT_BASH_TIMEOUT.as_millis() as u64;
        let bash_cap_ms = self
            .supervisor
            .command_timeout_ms
            .unwrap_or(bash_internal_ms)
            .min(bash_internal_ms);
        validate_tool_limits(
            "tools.bash",
            &self.bash.limits(),
            global_timeout_ms,
            Some(bash_cap_ms),
        )?;
        if self.command.max_terminals_per_session == 0 {
            return Err(invalid(
                "tools.command.max_terminals_per_session must be at least 1",
            ));
        }
        validate_tool_limits(
            "tools.list_dir",
            &self.list_dir.limits(),
            global_timeout_ms,
            None,
        )?;
        validate_ignore_dirs("tools.list_dir.ignore_dirs", &self.list_dir.ignore_dirs)?;
        if self.list_dir.max_entries == 0 {
            return Err(invalid("tools.list_dir.max_entries must be at least 1"));
        }
        validate_tool_limits("tools.grep", &self.grep.limits(), global_timeout_ms, None)?;
        validate_ignore_dirs("tools.grep.ignore_dirs", &self.grep.ignore_dirs)?;
        for (field, value) in [
            ("tools.grep.max_files", self.grep.max_files),
            ("tools.grep.max_file_bytes", self.grep.max_file_bytes),
            ("tools.grep.max_matches", self.grep.max_matches),
            ("tools.grep.max_output_bytes", self.grep.max_output_bytes),
        ] {
            if value == 0 {
                return Err(invalid(format!("{field} must be at least 1")));
            }
        }
        validate_tool_limits(
            "tools.git_status",
            &self.git_status,
            global_timeout_ms,
            None,
        )?;
        validate_tool_limits("tools.git_diff", &self.git_diff, global_timeout_ms, None)?;
        validate_tool_limits("tools.exec", &self.exec, global_timeout_ms, None)?;
        Ok(())
    }
}

/// Rejects ignore-list entries that are not single normal path components.
fn validate_ignore_dirs(field: &str, names: &[String]) -> Result<(), ConfigError> {
    for name in names {
        let mut components = Path::new(name).components();
        let valid =
            matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none();
        if !valid {
            return Err(invalid(format!(
                "{field} entry `{name}` must be a single normal path component"
            )));
        }
    }
    Ok(())
}

fn validate_tool_limits(
    prefix: &str,
    limits: &ToolLimitConfig,
    global_timeout_ms: u64,
    timeout_cap_ms: Option<u64>,
) -> Result<(), ConfigError> {
    if let Some(timeout_ms) = limits.timeout_ms {
        if timeout_ms == 0 {
            return Err(invalid(format!("{prefix}.timeout_ms must be at least 1")));
        }
        if timeout_ms > global_timeout_ms {
            return Err(invalid(format!(
                "{prefix}.timeout_ms must not exceed budget.tool_timeout_ms"
            )));
        }
        if let Some(cap_ms) = timeout_cap_ms
            && timeout_ms > cap_ms
        {
            return Err(invalid(format!(
                "{prefix}.timeout_ms must not exceed the bash tool's internal {cap_ms} ms timeout"
            )));
        }
    }
    if limits.max_args_bytes == Some(0) {
        return Err(invalid(format!(
            "{prefix}.max_args_bytes must be at least 1"
        )));
    }
    Ok(())
}

/// Minimum severity emitted by the process-wide logger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    /// Only errors are emitted.
    Error,
    /// Warnings and errors are emitted. This is the default.
    #[default]
    Warn,
    /// Informational messages and above are emitted.
    Info,
    /// Debug diagnostics and above are emitted.
    Debug,
    /// All trace events are emitted.
    Trace,
}

/// Output format used by the process-wide logger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// Pretty text when stderr is a terminal; JSONL otherwise.
    #[default]
    Auto,
    /// Human-readable text lines.
    Pretty,
    /// One JSON object per line.
    Json,
}

/// Destination for process-wide logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LogSinkKind {
    /// Standard error. This is the default.
    #[default]
    Stderr,
    /// Append to a file, rotating to a single `.1` backup.
    File,
    /// Retain recent lines in an in-memory ring buffer.
    Ring,
}

/// Process-wide logging settings.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingConfig {
    /// Minimum severity to emit.
    pub level: LogLevel,
    /// Output format.
    pub format: LogFormat,
    /// Output destination.
    pub sink: LogSinkKind,
    /// Log file path when `sink = "file"`; relative paths resolve against the workspace root.
    pub file: Option<PathBuf>,
    /// Maximum retained lines for `sink = "ring"`.
    pub ring_capacity: usize,
    /// Whether sensitive fields and credential-shaped text are redacted.
    pub redact: bool,
    /// Maximum size of one log file before rotation, in bytes.
    pub file_max_bytes: u64,
    /// Optional comma-separated tracing target directives, such as
    /// `jessica_acp=debug,jessica_engine=info`.
    pub filter: Option<String>,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: LogLevel::Warn,
            format: LogFormat::Auto,
            sink: LogSinkKind::Stderr,
            file: None,
            ring_capacity: DEFAULT_LOG_RING_CAPACITY,
            redact: true,
            file_max_bytes: DEFAULT_LOG_FILE_MAX_BYTES,
            filter: None,
        }
    }
}

impl LoggingConfig {
    /// Rejects sink-specific settings that cannot be used to initialize logging.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.ring_capacity == 0 {
            return Err(invalid("logging.ring_capacity must be at least 1"));
        }
        if self.file_max_bytes == 0 {
            return Err(invalid("logging.file_max_bytes must be at least 1"));
        }
        if self
            .file
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(invalid("logging.file must not be empty when present"));
        }
        if self.sink == LogSinkKind::File && self.file.is_none() {
            return Err(invalid(
                "logging.file is required when logging.sink = \"file\"",
            ));
        }
        if self
            .filter
            .as_ref()
            .is_some_and(|filter| filter.trim().is_empty())
        {
            return Err(invalid("logging.filter must not be empty when present"));
        }
        Ok(())
    }

    /// Returns whether format, sink, or redaction settings require a restart.
    ///
    /// Only `logging.level` is hot-reloadable; changing any other field
    /// rejects the whole configuration reload.
    pub(crate) fn has_immutable_change_from(&self, next: &Self) -> bool {
        self.format != next.format
            || self.sink != next.sink
            || self.file != next.file
            || self.ring_capacity != next.ring_capacity
            || self.redact != next.redact
            || self.file_max_bytes != next.file_max_bytes
    }
}

/// Metrics export destination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricsExport {
    /// Keep metrics in memory only. This is the default.
    #[default]
    None,
    /// Periodically write an atomic JSON snapshot to `metrics.file`.
    File,
}

/// Process-wide runtime metrics settings.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricsConfig {
    /// Export destination.
    pub export: MetricsExport,
    /// Snapshot file path when `export = "file"`.
    ///
    /// Relative paths resolve against the workspace root.
    pub file: Option<PathBuf>,
    /// Seconds between periodic file exports.
    pub interval_secs: u64,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            export: MetricsExport::None,
            file: None,
            interval_secs: DEFAULT_METRICS_INTERVAL_SECS,
        }
    }
}

impl MetricsConfig {
    /// Rejects invalid export settings.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.interval_secs == 0 {
            return Err(invalid("metrics.interval_secs must be at least 1"));
        }
        if self
            .file
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(invalid("metrics.file must not be empty when present"));
        }
        if self.export == MetricsExport::File && self.file.is_none() {
            return Err(invalid(
                "metrics.file is required when metrics.export = \"file\"",
            ));
        }
        Ok(())
    }
}

/// Complete harness configuration loaded from a TOML file.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HarnessConfig {
    /// Profile preset and trace policy applied before validation.
    pub profile: ProfileConfig,
    /// Session budgets enforced by the runtime and harness guards.
    pub budget: BudgetConfig,
    /// Context-window budget and compression settings.
    pub context: ContextConfig,
    /// Tool allowlist and parameter-level policy rules.
    pub policy: PolicyConfig,
    /// Approval mode for sensitive tools.
    pub approval: ApprovalConfig,
    /// Tool catalog profile, exposure budgets, and per-tool limits.
    pub tools: ToolsConfig,
    /// Shared OS command isolation policy.
    pub command_isolation: CommandIsolationConfig,
    /// Optional child-agent delegation.
    pub delegation: DelegationConfig,
    /// Provider retry and timeout settings. Disabled by default.
    pub reliability: ReliabilityConfig,
    /// Optional WebAssembly tool plugins registered next to native tools.
    pub wasm: WasmConfig,
    /// Optional command run after every tool result.
    pub sensor: Option<SensorConfig>,
    /// Optional external acceptance check with retry orchestration.
    pub acceptance: Option<AcceptanceConfig>,
    /// Optional persistent event log used by `--resume`.
    pub events: EventsConfig,
    /// Optional layered memory used for context injection and turn writes.
    pub memory: MemoryConfig,
    /// Optional skill distillation, retrieval, and manual review.
    pub skills: SkillsConfig,
    /// Session and prompt limits for the ACP server.
    pub acp: AcpConfig,
    /// Process-wide logging settings.
    pub logging: LoggingConfig,
    /// Process-wide runtime metrics settings.
    pub metrics: MetricsConfig,
}

impl HarnessConfig {
    /// Loads and validates a configuration file.
    pub async fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = tokio::fs::read_to_string(path)
            .await
            .map_err(|source| ConfigError::Read {
                path: path.to_path_buf(),
                source,
            })?;
        Self::from_toml_str(&text).map_err(|source| ConfigError::Parse {
            path: path.to_path_buf(),
            source: Box::new(source),
        })
    }

    /// Parses and validates configuration from an in-memory TOML document.
    ///
    /// Resolution is explicit-value-first: built-in defaults, then the
    /// selected profile preset for keys the document omits, then the document
    /// itself. A [`TraceMode::Off`] profile clears the implicit event-store
    /// path; an explicit `events.path` with `trace = "off"` is rejected by
    /// [`Self::validate`].
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let mut table: toml::Table =
            toml::from_str(text).map_err(|source| ConfigError::Toml { source })?;
        let profile = profile_from_table(&table)?;
        apply_profile_defaults(&mut table, profile)?;
        let explicit_events_path = table
            .get("events")
            .and_then(toml::Value::as_table)
            .is_some_and(|events| events.contains_key("path"));
        let explicit_approval = table.contains_key("approval");

        let mut config: Self = toml::Value::Table(table)
            .try_into()
            .map_err(|source| ConfigError::Toml { source })?;
        config.approval.explicit = explicit_approval;
        if !config.profile.trace_enabled() {
            if !explicit_events_path {
                config.events.path = None;
            }
        } else if config.events.path.is_none() {
            config.events.path = Some(PathBuf::from(DEFAULT_EVENTS_PATH));
        }
        config.validate()?;
        Ok(config)
    }

    /// Serializes the effective configuration as pretty JSON.
    ///
    /// Presets and defaults have already been resolved, so this output is the
    /// configuration used to assemble the runtime. It is intended for audit and
    /// debugging, not for round-tripping back into TOML.
    pub fn to_effective_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    /// Resolves the supervisor settings that apply to the next turn.
    ///
    /// The result combines `[tools.supervisor]`, `budget.tool_timeout_ms`, and
    /// `budget.max_result_bytes`. Because it is derived per turn, a hot-reloaded
    /// `[tools]` section affects only turns started afterwards.
    pub fn resolved_supervisor(&self) -> ResolvedSupervisor {
        self.tools.resolved_supervisor(&self.budget)
    }

    /// Resolves the shared command isolation policy for the next turn.
    ///
    /// `[tools.bash].sandbox = "isolated"` is an explicit opt-in and raises the
    /// effective mode to `isolated`. A `process` bash setting never relaxes
    /// `[command_isolation].mode = "isolated"`. Because the policy is consumed
    /// when each turn is assembled, `[command_isolation]` and
    /// `[tools.bash].sandbox` are hot-reloadable.
    pub fn resolved_command_isolation(&self) -> ResolvedCommandIsolation {
        self.command_isolation.resolve(self.tools.bash.sandbox)
    }

    /// Rejects values that would make the assembly ambiguous or unusable.
    ///
    /// A zero token budget and a zero result-size limit are accepted: they are
    /// strict but well-defined boundaries. Round, stuck, and timeout limits
    /// must be positive.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.budget.max_rounds == 0 {
            return Err(invalid("budget.max_rounds must be at least 1"));
        }
        if self.budget.tool_timeout_ms == 0 {
            return Err(invalid("budget.tool_timeout_ms must be at least 1"));
        }
        if self.budget.max_stuck_rounds == 0 {
            return Err(invalid("budget.max_stuck_rounds must be at least 1"));
        }
        self.context.validate()?;
        self.tools
            .validate(self.budget.tool_timeout_ms, self.budget.max_result_bytes)?;
        self.command_isolation.validate()?;
        self.policy.validate()?;
        self.delegation.validate()?;
        self.reliability.validate()?;
        if self.delegation.enabled {
            if !self
                .policy
                .allowed_tools
                .iter()
                .any(|name| name == DELEGATE_TASK_TOOL_NAME)
            {
                return Err(invalid(format!(
                    "policy.allowed_tools must include `{DELEGATE_TASK_TOOL_NAME}` when delegation.enabled is true"
                )));
            }
            if self.delegation.timeout() <= CHILD_TOOL_TIMEOUT {
                return Err(invalid(format!(
                    "delegation.timeout_ms must be greater than {} (the fixed child tool timeout)",
                    CHILD_TOOL_TIMEOUT.as_millis()
                )));
            }
            if self.delegation.timeout() >= self.budget.tool_timeout() {
                return Err(invalid(
                    "delegation.timeout_ms must be less than budget.tool_timeout_ms",
                ));
            }
            if self.delegation.max_result_bytes > self.budget.max_result_bytes {
                return Err(invalid(
                    "delegation.max_result_bytes must not exceed budget.max_result_bytes",
                ));
            }
        }
        if let Some(sensor) = &self.sensor {
            validate_command("sensor", &sensor.name, &sensor.command)?;
            validate_working_dir("sensor.working_dir", sensor.working_dir.as_deref())?;
        }
        for manifest in &self.wasm.manifests {
            if manifest.as_os_str().is_empty() {
                return Err(invalid("wasm.manifests entries must not be empty"));
            }
        }
        if let Some(acceptance) = &self.acceptance {
            validate_command("acceptance", &acceptance.name, &acceptance.command)?;
            validate_working_dir("acceptance.working_dir", acceptance.working_dir.as_deref())?;
        }
        if self
            .events
            .path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(invalid("events.path must not be empty when present"));
        }
        if self.profile.trace_enabled() && self.events.path.is_none() {
            return Err(invalid(
                "profile.trace = \"strict\" requires an events path",
            ));
        }
        if !self.profile.trace_enabled() && self.events.path.is_some() {
            return Err(invalid(
                "profile.trace = \"off\" cannot be combined with events.path",
            ));
        }
        if self.memory.path.as_os_str().is_empty() {
            return Err(invalid("memory.path must not be empty"));
        }
        self.skills.validate()?;
        self.acp.validate()?;
        self.logging.validate()?;
        self.metrics.validate()?;
        if self.acp.state_dir.is_some() && self.events.path.is_none() {
            return Err(invalid(
                "acp.state_dir requires trace persistence and an events.path",
            ));
        }
        Ok(())
    }
}

/// Returns the first non-reloadable section that differs between two configs.
///
/// The REPL may hot-reload `budget`, `context`, `policy`, `tools`,
/// `command_isolation`, `delegation`, `sensor`, and `acceptance` because each
/// turn rebuilds those components from its snapshot. `logging.level` and
/// `logging.filter` are also reloadable through the logging filter; changing
/// the logging format, sink, or file path rejects the whole reload. The
/// remaining sections own long-lived resources, limits, or startup resolution
/// created once at startup (the profile, event recorder, memory and skill
/// databases, wasm modules, the provider reliability wrapper, ACP session
/// limits, and metrics export), so any change to them rejects the whole reload.
/// The returned name is used verbatim in the rejection log.
pub fn changed_immutable_section(
    current: &HarnessConfig,
    next: &HarnessConfig,
) -> Option<&'static str> {
    if current.profile != next.profile {
        Some("profile")
    } else if current.events != next.events {
        Some("events")
    } else if current.memory != next.memory {
        Some("memory")
    } else if current.skills != next.skills {
        Some("skills")
    } else if current.wasm != next.wasm {
        Some("wasm")
    } else if current.reliability != next.reliability {
        Some("reliability")
    } else if current.acp != next.acp {
        Some("acp")
    } else if current.logging.has_immutable_change_from(&next.logging) {
        Some("logging")
    } else if current.metrics != next.metrics {
        Some("metrics")
    } else {
        None
    }
}

/// Limits enforced by the ACP server.
///
/// Every field must be positive. The ACP server applies the session limit when
/// creating sessions and the remaining limits to each prompt and to the
/// history retained for later prompts.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AcpConfig {
    /// Maximum number of sessions created in one ACP process.
    pub max_sessions: usize,
    /// Maximum UTF-8 byte length of one assembled prompt.
    pub max_prompt_bytes: usize,
    /// Maximum number of messages kept in one session's history.
    pub max_history_messages: usize,
    /// Maximum serialized byte length of one session's history.
    pub max_history_bytes: usize,
    /// Optional directory holding the ACP session index.
    ///
    /// Relative paths resolve against the workspace root. When omitted, ACP
    /// sessions are not recoverable across process restarts and
    /// `session/load` is not advertised. When present, `events.path` must also
    /// be configured because the index points at recorded turn streams.
    pub state_dir: Option<PathBuf>,
}

impl Default for AcpConfig {
    fn default() -> Self {
        Self {
            max_sessions: DEFAULT_ACP_MAX_SESSIONS,
            max_prompt_bytes: DEFAULT_ACP_MAX_PROMPT_BYTES,
            max_history_messages: DEFAULT_ACP_MAX_HISTORY_MESSAGES,
            max_history_bytes: DEFAULT_ACP_MAX_HISTORY_BYTES,
            state_dir: None,
        }
    }
}

impl AcpConfig {
    /// Rejects zero-valued limits and an empty state directory.
    ///
    /// A zero session limit would make `session/new` unusable, and zero prompt
    /// or history limits would reject every prompt or every future turn. These
    /// are configuration errors rather than silent fallbacks.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_sessions == 0 {
            return Err(invalid("acp.max_sessions must be at least 1"));
        }
        if self.max_prompt_bytes == 0 {
            return Err(invalid("acp.max_prompt_bytes must be at least 1"));
        }
        if self.max_history_messages == 0 {
            return Err(invalid("acp.max_history_messages must be at least 1"));
        }
        if self.max_history_bytes == 0 {
            return Err(invalid("acp.max_history_bytes must be at least 1"));
        }
        if self
            .state_dir
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(invalid("acp.state_dir must not be empty when present"));
        }
        Ok(())
    }
}

/// Session budget settings.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BudgetConfig {
    /// Maximum prompt plus completion tokens across the session.
    pub max_tokens: u64,
    /// Maximum wall-clock time for one tool execution, in milliseconds.
    pub tool_timeout_ms: u64,
    /// Maximum number of model rounds in one agent attempt.
    pub max_rounds: u32,
    /// Maximum consecutive rounds without observable progress.
    pub max_stuck_rounds: u32,
    /// Maximum byte size of one tool result.
    pub max_result_bytes: usize,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            max_tokens: DEFAULT_MAX_TOKENS,
            tool_timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            max_rounds: DEFAULT_MAX_ROUNDS,
            max_stuck_rounds: DEFAULT_MAX_STUCK_ROUNDS,
            max_result_bytes: DEFAULT_MAX_RESULT_BYTES,
        }
    }
}

impl BudgetConfig {
    /// Returns the per-tool timeout as a duration.
    pub fn tool_timeout(&self) -> Duration {
        Duration::from_millis(self.tool_timeout_ms)
    }
}

/// Context-window budget and compression settings.
///
/// The context window is separate from `[budget].max_tokens`, which caps the
/// total tokens charged across a turn. Disabled by default. Enabling it makes
/// the engine estimate the prompt before each provider call and, when the
/// configured trigger is reached, replace the oldest completed turns with one
/// system-provided summary for that request. Each compressed request records
/// trace evidence containing the exact summary and the range it replaced, so
/// `trace verify --replay` can rebuild the provider view without calling a
/// model; compression is not applied when the turn has no trace sink. The
/// summary is persisted with the same privacy as ordinary messages.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ContextConfig {
    /// Whether per-turn context-budget observation and compression are enabled.
    pub enabled: bool,
    /// Maximum tokens the model's context window can hold.
    pub max_context_tokens: u64,
    /// Tokens reserved for the model's response.
    pub reserve_output_tokens: u64,
    /// Fraction of the usable window at which compression is triggered.
    ///
    /// Must be finite and between `0.0` and `1.0` inclusive.
    pub compression_threshold: f64,
    /// Number of most recent completed turns compression preserves before the
    /// current turn.
    pub keep_recent_turns: u32,
    /// Maximum tokens a compression summary may produce.
    pub summary_max_tokens: u64,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_context_tokens: DEFAULT_MAX_CONTEXT_TOKENS,
            reserve_output_tokens: DEFAULT_RESERVE_OUTPUT_TOKENS,
            compression_threshold: DEFAULT_COMPRESSION_THRESHOLD,
            keep_recent_turns: DEFAULT_KEEP_RECENT_TURNS,
            summary_max_tokens: DEFAULT_SUMMARY_MAX_TOKENS,
        }
    }
}

impl ContextConfig {
    /// Validates the context budget through the engine's shared rules.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_context_tokens == 0 {
            return Err(invalid("context.max_context_tokens must be at least 1"));
        }
        if self.reserve_output_tokens >= self.max_context_tokens {
            return Err(invalid(format!(
                "context.reserve_output_tokens ({}) must be less than context.max_context_tokens ({})",
                self.reserve_output_tokens, self.max_context_tokens
            )));
        }
        if !self.compression_threshold.is_finite()
            || !(0.0..=1.0).contains(&self.compression_threshold)
        {
            return Err(invalid(format!(
                "context.compression_threshold must be a finite number between 0.0 and 1.0, got {}",
                self.compression_threshold
            )));
        }
        if self.keep_recent_turns == 0 {
            return Err(invalid("context.keep_recent_turns must be at least 1"));
        }
        if self.summary_max_tokens == 0 {
            return Err(invalid("context.summary_max_tokens must be at least 1"));
        }
        Ok(())
    }
}

/// Tool policy settings.
///
/// `allowed_tools` remains the top-level exposure allowlist. Rules only make
/// parameter-level decisions for tools that are already exposed, so a hidden
/// tool is still reported as unknown to the model.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PolicyConfig {
    /// Tool names the model may execute. An empty list denies every call.
    pub allowed_tools: Vec<String>,
    /// Ordered parameter-level rules evaluated as deny, ask, then allow.
    ///
    /// Rules are additive. An empty list preserves the pre-v2 behavior.
    pub rules: Vec<PolicyRuleConfig>,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            allowed_tools: NATIVE_TOOLS.iter().map(|name| (*name).to_owned()).collect(),
            rules: Vec::new(),
        }
    }
}

impl PolicyConfig {
    /// Validates rule identifiers, conditions, and action/tool combinations.
    fn validate(&self) -> Result<(), ConfigError> {
        let mut ids = std::collections::BTreeSet::new();
        for (index, rule) in self.rules.iter().enumerate() {
            let prefix = format!("policy.rules[{index}]");
            if rule.id.trim().is_empty() {
                return Err(invalid(format!("{prefix}.id must not be empty")));
            }
            if !ids.insert(rule.id.clone()) {
                return Err(invalid(format!(
                    "{prefix}.id `{}` is declared more than once",
                    rule.id
                )));
            }
            let tools: Vec<&str> = match &rule.tool {
                None => Vec::new(),
                Some(ToolSelector::One(tool)) => vec![tool.as_str()],
                Some(ToolSelector::Many(tools)) => tools.iter().map(String::as_str).collect(),
            };
            if let Some(ToolSelector::Many(tools)) = &rule.tool
                && tools.is_empty()
            {
                return Err(invalid(format!("{prefix}.tool must not be an empty array")));
            }
            for tool in &tools {
                if tool.trim().is_empty() {
                    return Err(invalid(format!("{prefix}.tool entries must not be empty")));
                }
            }
            let has_condition = rule.tool.is_some()
                || rule.path_glob.is_some()
                || rule.program.is_some()
                || rule.args_prefix.is_some();
            if !has_condition {
                return Err(invalid(format!(
                    "{prefix} must declare at least one of tool, path_glob, program, or args_prefix"
                )));
            }
            if let Some(glob) = &rule.path_glob
                && glob.trim().is_empty()
            {
                return Err(invalid(format!("{prefix}.path_glob must not be empty")));
            }
            if let Some(program) = &rule.program
                && program.trim().is_empty()
            {
                return Err(invalid(format!("{prefix}.program must not be empty")));
            }
            if let Some(args) = &rule.args_prefix
                && args.is_empty()
            {
                return Err(invalid(format!(
                    "{prefix}.args_prefix must not be empty when present"
                )));
            }
            if rule.program.is_some() || rule.args_prefix.is_some() {
                for tool in &tools {
                    if !matches!(*tool, "exec" | "bash") {
                        return Err(invalid(format!(
                            "{prefix}.program and args_prefix are only meaningful for `exec` and `bash`; `{tool}` is invalid"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Action selected by a parameter-level policy rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleAction {
    /// Deny the call. Deny rules are evaluated first.
    Deny,
    /// Require one-time approval. Ask rules are evaluated after all denies.
    Ask,
    /// Allow the call. Allow rules are evaluated after all asks.
    Allow,
}

/// Tool selector accepted by a policy rule.
///
/// A rule may name one tool or an array of tools. The selector is a matching
/// condition; omitting it lets the other conditions match across tools.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ToolSelector {
    /// One tool name.
    One(String),
    /// Multiple tool names.
    Many(Vec<String>),
}

/// One ordered parameter-level policy rule.
///
/// All present conditions must match (logical AND). `path_glob` matches the
/// canonical workspace-relative path for file tools and the canonical `cwd`
/// for `exec`; `bash` command strings are never parsed. `program` and
/// `args_prefix` match `exec` arguments only because `bash` accepts one opaque
/// command string.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyRuleConfig {
    /// Stable non-empty identifier reported by `policy simulate` and traces.
    pub id: String,
    /// Tool name or names this rule applies to.
    #[serde(default)]
    pub tool: Option<ToolSelector>,
    /// Minimal glob matched against the canonical workspace-relative path.
    ///
    /// Supported subset: `*` within one path segment, `**` as a complete
    /// segment matching zero or more segments, and `?` for one character
    /// within a segment. Character classes, brace expansion, and backslash
    /// escapes are not implemented and are treated literally.
    #[serde(default)]
    pub path_glob: Option<String>,
    /// Exact `exec` program name or path.
    #[serde(default)]
    pub program: Option<String>,
    /// Required prefix of the `exec` argument array.
    #[serde(default)]
    pub args_prefix: Option<Vec<String>>,
    /// Decision when every condition matches.
    pub action: RuleAction,
    /// Optional human-readable explanation surfaced in errors and simulate.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Approval mode for sensitive tools.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    /// Ask the host for one-time approval when a gate is available.
    ///
    /// This is the default. Without an explicit `[approval]` section it keeps
    /// the pre-v2 behavior: ACP asks, while a CLI turn without a terminal gate
    /// runs policy-allowed sensitive tools.
    #[default]
    Ask,
    /// Deny sensitive tools that no explicit `allow` rule permits.
    Deny,
    /// Auto-approve sensitive tools permitted by policy and record the
    /// approval event before execution.
    Allow,
}

/// Approval settings for sensitive tools.
///
/// The `explicit` flag is set when the document contains an `[approval]`
/// section. It is deliberately not serialized: it distinguishes the legacy
/// default from an operator who explicitly chose `mode = "ask"`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApprovalConfig {
    /// Mode applied to sensitive tools and `ask` rules.
    pub mode: ApprovalMode,
    /// Whether the document contained an `[approval]` section.
    #[serde(skip)]
    pub explicit: bool,
}

impl Default for ApprovalConfig {
    fn default() -> Self {
        Self {
            mode: ApprovalMode::Ask,
            explicit: false,
        }
    }
}

/// Child-agent delegation settings.
///
/// Delegation is disabled by default. When disabled, the CLI neither registers
/// `delegate_task` nor constructs a child factory or executor, and the parent
/// allowlist does not need to mention the tool. When enabled, the parent
/// allowlist must contain `delegate_task` and the child timeout is fixed at
/// [`CHILD_TOOL_TIMEOUT`]; there is no per-child timeout setting.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DelegationConfig {
    /// Whether `delegate_task` is registered and child agents may run.
    pub enabled: bool,
    /// Maximum number of model rounds for one child agent.
    pub max_rounds: u32,
    /// Wall-clock limit for one child agent, in milliseconds.
    ///
    /// When enabled this must be greater than [`CHILD_TOOL_TIMEOUT`] and
    /// strictly less than `budget.tool_timeout_ms`.
    pub timeout_ms: u64,
    /// Maximum UTF-8 byte length of the delegated task.
    pub max_task_bytes: usize,
    /// Maximum byte length of the serialized delegation result.
    ///
    /// When enabled this must not exceed `budget.max_result_bytes`.
    pub max_result_bytes: usize,
    /// Maximum number of tool calls one child agent may request.
    pub max_child_tool_calls: u32,
    /// Maximum number of sibling children that may run at the same time.
    ///
    /// Only a round whose calls are all `delegate_task` and that requests at
    /// least two of them forms a batch. The default of 1 runs every sibling
    /// sequentially in call order.
    pub max_concurrent_children: u32,
}

impl Default for DelegationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_rounds: DEFAULT_DELEGATION_MAX_ROUNDS,
            timeout_ms: DEFAULT_DELEGATION_TIMEOUT_MS,
            max_task_bytes: DEFAULT_DELEGATION_MAX_TASK_BYTES,
            max_result_bytes: DEFAULT_DELEGATION_MAX_RESULT_BYTES,
            max_child_tool_calls: DEFAULT_DELEGATION_MAX_CHILD_TOOL_CALLS,
            max_concurrent_children: DEFAULT_DELEGATION_MAX_CONCURRENT_CHILDREN,
        }
    }
}

impl DelegationConfig {
    /// Rejects values that are invalid even when delegation is disabled.
    ///
    /// The allowlist, parent timeout, and parent result-size checks are
    /// cross-field constraints applied only when delegation is enabled.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_rounds == 0 {
            return Err(invalid("delegation.max_rounds must be at least 1"));
        }
        if self.max_child_tool_calls == 0 {
            return Err(invalid(
                "delegation.max_child_tool_calls must be at least 1",
            ));
        }
        if self.max_concurrent_children == 0 {
            return Err(invalid(
                "delegation.max_concurrent_children must be at least 1",
            ));
        }
        if self.max_task_bytes == 0 {
            return Err(invalid("delegation.max_task_bytes must be at least 1"));
        }
        if self.max_result_bytes < MIN_RESULT_BYTES {
            return Err(invalid(format!(
                "delegation.max_result_bytes must be at least {MIN_RESULT_BYTES}"
            )));
        }
        Ok(())
    }

    /// Returns the child wall-clock limit as a duration.
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }
}

/// Provider retry and timeout settings.
///
/// Reliability is disabled by default. When disabled, the CLI constructs the
/// selected base provider without a retry wrapper. The section is still
/// validated so a malformed configuration cannot be enabled accidentally by
/// flipping only `enabled`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReliabilityConfig {
    /// Whether the CLI wraps the base provider with retries and timeouts.
    pub enabled: bool,
    /// Total provider attempts per request, including the first.
    pub max_attempts: u32,
    /// Delay after the first failed attempt, in milliseconds.
    pub initial_backoff_ms: u64,
    /// Upper bound for exponential retry backoff, in milliseconds.
    pub max_backoff_ms: u64,
    /// Provider request setup timeout, in milliseconds. Zero disables it.
    pub request_timeout_ms: u64,
    /// Provider stream idle timeout, in milliseconds. Zero disables it.
    pub stream_idle_timeout_ms: u64,
    /// Failed logical calls that open the circuit.
    ///
    /// Only retryable failures after retries are exhausted count; one logical
    /// call counts once regardless of how many attempts it used.
    pub circuit_failure_threshold: u32,
    /// Time the circuit stays open before a probe is allowed, in milliseconds.
    pub circuit_cooldown_ms: u64,
    /// Provider request starts allowed per minute. Zero disables rate limiting.
    pub requests_per_minute: u32,
    /// Token-bucket capacity. Must be positive when `requests_per_minute` is
    /// greater than zero.
    pub burst: u32,
    /// Maximum concurrent provider attempts. Zero disables the limit.
    pub max_concurrent: u32,
}

impl Default for ReliabilityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_attempts: DEFAULT_RELIABILITY_MAX_ATTEMPTS,
            initial_backoff_ms: DEFAULT_RELIABILITY_INITIAL_BACKOFF_MS,
            max_backoff_ms: DEFAULT_RELIABILITY_MAX_BACKOFF_MS,
            request_timeout_ms: DEFAULT_RELIABILITY_REQUEST_TIMEOUT_MS,
            stream_idle_timeout_ms: DEFAULT_RELIABILITY_STREAM_IDLE_TIMEOUT_MS,
            circuit_failure_threshold: DEFAULT_RELIABILITY_CIRCUIT_FAILURE_THRESHOLD,
            circuit_cooldown_ms: DEFAULT_RELIABILITY_CIRCUIT_COOLDOWN_MS,
            requests_per_minute: DEFAULT_RELIABILITY_REQUESTS_PER_MINUTE,
            burst: DEFAULT_RELIABILITY_BURST,
            max_concurrent: DEFAULT_RELIABILITY_MAX_CONCURRENT,
        }
    }
}

impl ReliabilityConfig {
    /// Rejects retry and timeout values that cannot produce a usable wrapper.
    ///
    /// The recommended upper bound for `max_attempts` is ten, but larger
    /// values are accepted.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_attempts == 0 {
            return Err(invalid("reliability.max_attempts must be at least 1"));
        }
        if self.initial_backoff_ms == 0 {
            return Err(invalid("reliability.initial_backoff_ms must be at least 1"));
        }
        if self.max_backoff_ms < self.initial_backoff_ms {
            return Err(invalid(
                "reliability.max_backoff_ms must be at least reliability.initial_backoff_ms",
            ));
        }
        if self.request_timeout_ms > MAX_TIMEOUT_MS {
            return Err(invalid(format!(
                "reliability.request_timeout_ms = {}ms exceeds the maximum of {MAX_TIMEOUT_MS}ms",
                self.request_timeout_ms
            )));
        }
        if self.stream_idle_timeout_ms > MAX_TIMEOUT_MS {
            return Err(invalid(format!(
                "reliability.stream_idle_timeout_ms = {}ms exceeds the maximum of {MAX_TIMEOUT_MS}ms",
                self.stream_idle_timeout_ms
            )));
        }
        if self.circuit_failure_threshold == 0 {
            return Err(invalid(
                "reliability.circuit_failure_threshold must be at least 1",
            ));
        }
        if self.circuit_cooldown_ms == 0 {
            return Err(invalid(
                "reliability.circuit_cooldown_ms must be at least 1",
            ));
        }
        if self.requests_per_minute > MAX_REQUESTS_PER_MINUTE {
            return Err(invalid(format!(
                "reliability.requests_per_minute = {} exceeds the maximum of {MAX_REQUESTS_PER_MINUTE}",
                self.requests_per_minute
            )));
        }
        if self.burst > MAX_BURST {
            return Err(invalid(format!(
                "reliability.burst = {} exceeds the maximum of {MAX_BURST}",
                self.burst
            )));
        }
        if self.max_concurrent > MAX_CONCURRENT {
            return Err(invalid(format!(
                "reliability.max_concurrent = {} exceeds the maximum of {MAX_CONCURRENT}",
                self.max_concurrent
            )));
        }
        if self.requests_per_minute > 0 && self.burst == 0 {
            return Err(invalid(
                "reliability.burst must be at least 1 when reliability.requests_per_minute is greater than 0",
            ));
        }
        Ok(())
    }
}

/// Persistent event log settings.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct EventsConfig {
    /// SQLite database path. Relative paths resolve against the workspace root.
    ///
    /// Defaults to `.jessica/events.db` when trace persistence is enabled.
    /// `profile.trace = "off"` removes the path and disables `--resume`.
    pub path: Option<PathBuf>,
}

impl Default for EventsConfig {
    fn default() -> Self {
        Self {
            path: Some(PathBuf::from(DEFAULT_EVENTS_PATH)),
        }
    }
}

/// Layered memory settings.
///
/// Memory is disabled by default. When disabled, the CLI neither creates nor
/// opens the configured database file, and no memory is injected or written.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryConfig {
    /// Whether layered memory is enabled for this run.
    pub enabled: bool,
    /// SQLite database path. Relative paths resolve against the workspace root.
    pub path: PathBuf,
    /// Maximum number of entries requested by one recall.
    pub recall_limit: usize,
    /// Maximum bytes in the injected memory system message.
    pub max_inject_bytes: usize,
    /// Embedder used for the long-term vector path.
    pub embedder: MemoryEmbedderKind,
    /// Policy governing automatic writes after a completed turn.
    pub write_policy: MemoryWritePolicy,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: PathBuf::from(DEFAULT_MEMORY_PATH),
            recall_limit: DEFAULT_RECALL_LIMIT,
            max_inject_bytes: DEFAULT_MAX_INJECT_BYTES,
            embedder: MemoryEmbedderKind::default(),
            write_policy: MemoryWritePolicy::default(),
        }
    }
}

/// Embedder selected for long-term memory recall.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryEmbedderKind {
    /// Reproducible, non-semantic byte n-gram embeddings.
    #[default]
    Deterministic,
    /// Disable the vector path and rely on short-term and keyword recall.
    None,
}

/// Policy for automatic memory writes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryWritePolicy {
    /// Write one `kind=turn` entry after a turn finishes with `Completed`.
    #[default]
    Completed,
    /// Never write automatically; an explicit entry point is not implemented.
    Explicit,
}

/// Skill distillation, retrieval, and manual review settings.
///
/// Skills are disabled by default. When disabled, the CLI neither creates nor
/// opens the configured database, and no skill job is enqueued or injected.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SkillsConfig {
    /// Whether skill triggering, distillation, retrieval, and review are enabled.
    pub enabled: bool,
    /// SQLite database path. Relative paths resolve against the workspace root.
    pub path: PathBuf,
    /// Minimum tool calls in the final attempt required to trigger distillation.
    pub min_tool_calls: usize,
    /// Minimum assistant rounds in the final attempt required to trigger.
    pub min_rounds: usize,
    /// Maximum byte budget for escaped source content.
    pub max_source_bytes: usize,
    /// Maximum number of active skills requested by one recall.
    pub recall_limit: usize,
    /// Maximum bytes in the injected skill system message.
    pub max_inject_bytes: usize,
    /// Minimum relevance score; `0.0` disables score filtering.
    pub min_score: f64,
    /// Timeout for one controlled distillation call, in milliseconds.
    pub distill_timeout_ms: u64,
    /// Maximum wait for the worker to drain before exit, in milliseconds.
    pub drain_timeout_ms: u64,
    /// Attempts per distillation job, including the first.
    pub max_attempts: usize,
    /// Whether bounded tool-output excerpts are included in the source.
    ///
    /// Full tool outputs are never included. The default is `false`.
    pub include_tool_outputs: bool,
    /// Whether a newly written skill starts active instead of as a draft.
    pub auto_activate: bool,
}

impl Default for SkillsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: PathBuf::from(DEFAULT_SKILLS_PATH),
            min_tool_calls: DEFAULT_SKILL_MIN_TOOL_CALLS,
            min_rounds: DEFAULT_SKILL_MIN_ROUNDS,
            max_source_bytes: DEFAULT_SKILL_MAX_SOURCE_BYTES,
            recall_limit: DEFAULT_SKILL_RECALL_LIMIT,
            max_inject_bytes: DEFAULT_SKILL_MAX_INJECT_BYTES,
            min_score: DEFAULT_SKILL_MIN_SCORE,
            distill_timeout_ms: DEFAULT_SKILL_DISTILL_TIMEOUT_MS,
            drain_timeout_ms: DEFAULT_SKILL_DRAIN_TIMEOUT_MS,
            max_attempts: DEFAULT_SKILL_MAX_ATTEMPTS,
            include_tool_outputs: false,
            auto_activate: false,
        }
    }
}

impl SkillsConfig {
    /// Rejects values that would make skill processing ambiguous or unusable.
    ///
    /// Zero trigger thresholds and a zero recall or injection budget are
    /// accepted as explicit boundaries. Source budgets, timeouts, and attempts
    /// must be positive, and the relevance floor must be finite and
    /// non-negative.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.path.as_os_str().is_empty() {
            return Err(invalid("skills.path must not be empty"));
        }
        if self.max_source_bytes == 0 {
            return Err(invalid("skills.max_source_bytes must be at least 1"));
        }
        if !self.min_score.is_finite() || self.min_score < 0.0 {
            return Err(invalid(
                "skills.min_score must be a finite non-negative value",
            ));
        }
        if self.distill_timeout_ms == 0 {
            return Err(invalid("skills.distill_timeout_ms must be at least 1"));
        }
        if self.drain_timeout_ms == 0 {
            return Err(invalid("skills.drain_timeout_ms must be at least 1"));
        }
        if self.max_attempts == 0 {
            return Err(invalid("skills.max_attempts must be at least 1"));
        }
        Ok(())
    }
}

/// WebAssembly tool plugin settings.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WasmConfig {
    /// Manifest paths. Relative paths resolve against the workspace root.
    ///
    /// Names declared by these manifests are still subject to
    /// [`PolicyConfig::allowed_tools`]; registering a plugin does not grant it
    /// execution permission.
    pub manifests: Vec<PathBuf>,
}

/// One command sensor run after a tool result.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SensorConfig {
    /// Name shown in sensor diagnostics.
    pub name: String,
    /// Program to execute directly, without a shell.
    pub command: String,
    /// Program arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory; relative paths resolve against the workspace root.
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
}

/// External acceptance check with retry orchestration.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceConfig {
    /// Name shown in acceptance diagnostics.
    pub name: String,
    /// Program to execute directly, without a shell.
    pub command: String,
    /// Program arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory; relative paths resolve against the workspace root.
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
    /// Additional attempts allowed after the first failed check.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

fn default_max_retries() -> u32 {
    DEFAULT_MAX_RETRIES
}

fn profile_from_table(table: &toml::Table) -> Result<ProfileConfig, ConfigError> {
    let Some(value) = table.get("profile") else {
        return Ok(ProfileConfig::default());
    };
    value
        .clone()
        .try_into()
        .map_err(|source| ConfigError::Toml { source })
}

fn apply_profile_defaults(
    table: &mut toml::Table,
    profile: ProfileConfig,
) -> Result<(), ConfigError> {
    let allowed_tools = toml::Value::Array(
        profile
            .preset
            .allowed_tools()
            .iter()
            .map(|name| toml::Value::String((*name).to_owned()))
            .collect(),
    );
    insert_nested_if_absent(table, "policy", "allowed_tools", allowed_tools)
}

fn insert_nested_if_absent(
    table: &mut toml::Table,
    section: &str,
    key: &str,
    value: toml::Value,
) -> Result<(), ConfigError> {
    let section_value = table
        .entry(section.to_owned())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    let section_table = section_value
        .as_table_mut()
        .ok_or_else(|| invalid(format!("`{section}` must be a table")))?;
    section_table.entry(key.to_owned()).or_insert(value);
    Ok(())
}

fn validate_command(section: &str, name: &str, command: &str) -> Result<(), ConfigError> {
    if name.trim().is_empty() {
        return Err(invalid(format!("{section}.name must not be empty")));
    }
    if command.trim().is_empty() {
        return Err(invalid(format!("{section}.command must not be empty")));
    }
    Ok(())
}

fn validate_working_dir(field: &str, working_dir: Option<&Path>) -> Result<(), ConfigError> {
    if working_dir.is_some_and(|path| path.as_os_str().is_empty()) {
        return Err(invalid(format!("{field} must not be empty when present")));
    }
    Ok(())
}

/// Validates the artifact directory lexically.
///
/// The path must be relative and consist only of normal components. Absolute
/// paths, `..`, `.`, and platform prefixes are rejected before any filesystem
/// access; the artifact store additionally rejects symlinked directories and
/// checks the canonical location against the workspace root.
fn validate_artifact_dir(artifact_dir: &Path) -> Result<(), ConfigError> {
    if artifact_dir.as_os_str().is_empty() {
        return Err(invalid("tools.artifact_dir must not be empty"));
    }
    if artifact_dir.is_absolute() {
        return Err(invalid(
            "tools.artifact_dir must be relative to the workspace",
        ));
    }
    if artifact_dir
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(invalid(
            "tools.artifact_dir must contain only normal path components (no `.`, `..`, or prefixes)",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../examples/harness.toml");

    #[test]
    fn example_config_parses_with_expected_governance() {
        let config = HarnessConfig::from_toml_str(EXAMPLE).expect("example config must parse");

        assert_eq!(config.budget.max_rounds, 12);
        assert_eq!(config.budget.max_tokens, 20_000);
        assert_eq!(config.budget.tool_timeout(), Duration::from_secs(10));
        assert_eq!(
            config.policy.allowed_tools,
            vec![
                "read_file".to_owned(),
                "read_artifact".to_owned(),
                "write_file".to_owned()
            ]
        );
        assert_eq!(config.tools.inline_threshold_bytes, 32_768);
        assert_eq!(config.tools.max_inline_bytes, 65_536);
        assert_eq!(config.tools.max_artifact_bytes, 16_777_216);
        assert_eq!(
            config.tools.artifact_dir,
            PathBuf::from(".jessica/artifacts")
        );
        assert_eq!(config.tools.artifact_retention_days, 7);
        assert_eq!(config.tools.artifact_max_bytes, 268_435_456);

        let sensor = config.sensor.expect("example must configure a sensor");
        assert_eq!(sensor.name, "diff-check");
        assert_eq!(sensor.command, "git");
        assert_eq!(sensor.args, vec!["diff", "--check"]);

        let acceptance = config
            .acceptance
            .expect("example must configure acceptance");
        assert_eq!(acceptance.name, "fixture-spelling");
        assert_eq!(acceptance.command, "sh");
        assert_eq!(acceptance.max_retries, 2);
        assert!(
            acceptance
                .args
                .iter()
                .any(|arg| arg.contains("examples/typo.md")),
            "example acceptance must target the dedicated fixture"
        );
    }

    #[test]
    fn omitted_policy_defaults_to_the_native_tool_allowlist() {
        let config = HarnessConfig::from_toml_str("[budget]\nmax_rounds = 3\n")
            .expect("minimal config must parse");
        assert_eq!(
            config.policy.allowed_tools,
            vec!["bash", "read_file", "write_file"]
        );
        assert!(config.sensor.is_none());
        assert!(config.acceptance.is_none());
    }

    #[test]
    fn explicit_empty_allowlist_denies_everything() {
        let config = HarnessConfig::from_toml_str("[policy]\nallowed_tools = []\n")
            .expect("empty allowlist is valid");
        assert!(config.policy.allowed_tools.is_empty());
    }

    #[test]
    fn omitted_tools_use_the_full_profile_and_safe_budgets() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(config.tools.profile, ToolProfile::Full);
        assert_eq!(config.tools.max_exposed_tools, 64);
        assert_eq!(config.tools.max_tool_schema_bytes, 128 * 1024);
        assert_eq!(config.tools.inline_threshold_bytes, 32 * 1024);
        assert_eq!(config.tools.max_inline_bytes, 64 * 1024);
        assert_eq!(config.tools.max_artifact_bytes, 16 * 1024 * 1024);
        assert_eq!(
            config.tools.artifact_dir,
            PathBuf::from(".jessica/artifacts")
        );
        assert_eq!(config.tools.artifact_retention_days, 7);
        assert_eq!(config.tools.artifact_max_bytes, 256 * 1024 * 1024);
        assert_eq!(config.tools.read_file, ToolLimitConfig::default());
        assert_eq!(config.tools.write_file, ToolLimitConfig::default());
        assert_eq!(config.tools.apply_patch, ToolLimitConfig::default());
        assert_eq!(config.tools.edit_file, ToolLimitConfig::default());
        assert_eq!(config.tools.bash, BashToolConfig::default());
        assert!(
            !config.tools.bash.enabled,
            "bash must be opt-in even when the default allowlist names it"
        );
        assert_eq!(config.tools.bash.sandbox, BashSandbox::Process);
        assert_eq!(config.tools.supervisor, SupervisorConfig::default());
        assert_eq!(config.command_isolation, CommandIsolationConfig::default());
        assert_eq!(
            config.resolved_command_isolation().mode,
            CommandIsolationMode::Process
        );

        let supervisor = config.resolved_supervisor();
        assert_eq!(
            supervisor.env_allowlist,
            vec!["PATH", "HOME", "LANG", "TERM", "TMPDIR"]
        );
        assert_eq!(supervisor.command_timeout, Duration::from_secs(10));
        assert_eq!(supervisor.max_output_bytes, 64 * 1024);
        assert_eq!(supervisor.sensor_timeout, Duration::from_secs(10));
        assert_eq!(supervisor.acceptance_timeout, Duration::from_secs(10));
    }

    #[test]
    fn supervisor_defaults_never_widen_existing_command_boundaries() {
        let config = HarnessConfig::from_toml_str("[budget]\ntool_timeout_ms = 20000\n")
            .expect("a longer global timeout is valid");
        let supervisor = config.resolved_supervisor();

        assert_eq!(
            supervisor.command_timeout,
            Duration::from_secs(10),
            "an omitted supervisor deadline must not raise the bash 10 s boundary"
        );
        assert_eq!(
            config.tools.timeout_for("bash", Duration::from_secs(20)),
            Duration::from_secs(10),
            "the bash descriptor must not advertise a deadline the tool ignores"
        );
        assert_eq!(
            config
                .tools
                .timeout_for("read_file", Duration::from_secs(20)),
            Duration::from_secs(20),
            "other tools keep the global deadline"
        );
    }

    #[test]
    fn supervisor_config_is_validated_and_resolved() {
        let rejected = [
            (
                "[tools.supervisor]\ncommand_timeout_ms = 0\n",
                "tools.supervisor.command_timeout_ms",
            ),
            (
                "[tools.supervisor]\nsensor_timeout_ms = 0\n",
                "tools.supervisor.sensor_timeout_ms",
            ),
            (
                "[tools.supervisor]\nacceptance_timeout_ms = 0\n",
                "tools.supervisor.acceptance_timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n\
                 [tools.supervisor]\ncommand_timeout_ms = 5001\n",
                "tools.supervisor.command_timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n\
                 [tools.supervisor]\nsensor_timeout_ms = 5001\n",
                "tools.supervisor.sensor_timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n\
                 [tools.supervisor]\nacceptance_timeout_ms = 5001\n",
                "tools.supervisor.acceptance_timeout_ms",
            ),
            (
                "[tools.supervisor]\nmax_output_bytes = 0\n",
                "tools.supervisor.max_output_bytes",
            ),
            (
                "[budget]\nmax_result_bytes = 1024\n\
                 [tools.supervisor]\nmax_output_bytes = 1025\n",
                "tools.supervisor.max_output_bytes",
            ),
            (
                "[tools.supervisor]\nenv_allowlist = [\"\"]\n",
                "tools.supervisor.env_allowlist",
            ),
            (
                "[tools.supervisor]\nenv_allowlist = [\"OPENAI_*\"]\n",
                "tools.supervisor.env_allowlist",
            ),
            (
                "[tools.supervisor]\nenv_allowlist = [\"OPENAI_API_KEY\"]\n",
                "credential-bearing",
            ),
            (
                "[tools.supervisor]\nenv_allowlist = [\"JESSICA_PROVIDER\"]\n",
                "credential-bearing",
            ),
            (
                "[tools.supervisor]\nenv_allowlist = [\"A=B\"]\n",
                "tools.supervisor.env_allowlist",
            ),
            (
                "[tools.supervisor]\ncommand_timeout_ms = 3000\n\
                 [tools.bash]\ntimeout_ms = 4000\n",
                "tools.bash.timeout_ms",
            ),
        ];
        for (toml, expected) in rejected {
            let error = HarnessConfig::from_toml_str(toml)
                .expect_err("invalid supervisor settings must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected `{expected}` in: {error}"
            );
        }

        let accepted = HarnessConfig::from_toml_str(
            "[budget]\ntool_timeout_ms = 20000\nmax_result_bytes = 4096\n\
             [tools.supervisor]\n\
             env_allowlist = [\"CARGO_HOME\", \"PATH\"]\n\
             command_timeout_ms = 15000\n\
             max_output_bytes = 2048\n\
             sensor_timeout_ms = 3000\n\
             acceptance_timeout_ms = 4000\n",
        )
        .expect("valid supervisor settings must be accepted");
        let supervisor = accepted.resolved_supervisor();
        assert_eq!(
            supervisor.env_allowlist,
            vec!["PATH", "HOME", "LANG", "TERM", "TMPDIR", "CARGO_HOME"],
            "configuration extends defaults without duplicates"
        );
        assert_eq!(supervisor.command_timeout, Duration::from_millis(15000));
        assert_eq!(supervisor.max_output_bytes, 2048);
        assert_eq!(supervisor.sensor_timeout, Duration::from_millis(3000));
        assert_eq!(supervisor.acceptance_timeout, Duration::from_millis(4000));
        assert_eq!(
            accepted.tools.timeout_for("bash", Duration::from_secs(20)),
            Duration::from_secs(10),
            "bash remains capped by its internal deadline"
        );
    }

    #[test]
    fn artifact_limits_are_ordered_and_cannot_escape_lexically() {
        let cases = [
            (
                "[tools]\ninline_threshold_bytes = 0\n",
                "tools.inline_threshold_bytes",
            ),
            ("[tools]\nmax_inline_bytes = 0\n", "tools.max_inline_bytes"),
            (
                "[tools]\nmax_artifact_bytes = 0\n",
                "tools.max_artifact_bytes",
            ),
            (
                "[tools]\ninline_threshold_bytes = 1025\nmax_inline_bytes = 1024\nmax_artifact_bytes = 2048\n",
                "tools.inline_threshold_bytes must not exceed tools.max_inline_bytes",
            ),
            (
                "[tools]\ninline_threshold_bytes = 1024\nmax_inline_bytes = 2049\nmax_artifact_bytes = 2048\n",
                "tools.max_inline_bytes must not exceed tools.max_artifact_bytes",
            ),
            (
                "[tools]\nartifact_retention_days = 0\n",
                "tools.artifact_retention_days",
            ),
            (
                "[tools]\nartifact_max_bytes = 0\n",
                "tools.artifact_max_bytes",
            ),
            (
                "[tools]\nartifact_dir = \"\"\n",
                "tools.artifact_dir must not be empty",
            ),
            (
                "[tools]\nartifact_dir = \"/tmp/artifacts\"\n",
                "tools.artifact_dir must be relative",
            ),
            (
                "[tools]\nartifact_dir = \"../artifacts\"\n",
                "tools.artifact_dir must contain only normal path components",
            ),
            (
                "[tools]\nartifact_dir = \"./artifacts\"\n",
                "tools.artifact_dir must contain only normal path components",
            ),
        ];
        for (toml, expected) in cases {
            let error = HarnessConfig::from_toml_str(toml)
                .expect_err("unsafe artifact limits must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected `{expected}` in: {error}"
            );
        }

        let accepted = HarnessConfig::from_toml_str(
            "[budget]\nmax_result_bytes = 1024\n\
             [tools]\n\
             inline_threshold_bytes = 512\n\
             max_inline_bytes = 2048\n\
             max_artifact_bytes = 4096\n\
             artifact_dir = \"state/results\"\n\
             artifact_retention_days = 1\n\
             artifact_max_bytes = 1\n",
        )
        .expect("ordered artifact limits must be accepted");
        assert_eq!(accepted.tools.artifact_dir, PathBuf::from("state/results"));
        assert_eq!(
            accepted.tools.effective_max_inline_bytes(1024),
            1024,
            "the result guard remains the final hard cap"
        );
        assert_eq!(
            accepted.tools.effective_inline_threshold(1024),
            512,
            "a threshold below the effective cap is preserved"
        );
        assert_eq!(
            accepted.tools.effective_max_inline_bytes(8192),
            2048,
            "without a tighter guard the configured cap applies"
        );
    }

    #[test]
    fn command_backend_defaults_to_local_and_parses_explicit_values() {
        let default = HarnessConfig::default();
        assert_eq!(default.tools.command.backend, CommandBackend::Local);
        assert_eq!(default.tools.command.max_terminals_per_session, 4);

        let config = HarnessConfig::from_toml_str(
            "[tools.command]\nbackend = \"auto\"\nmax_terminals_per_session = 2\n",
        )
        .expect("the command backend table must parse");
        assert_eq!(config.tools.command.backend, CommandBackend::Auto);
        assert_eq!(config.tools.command.max_terminals_per_session, 2);

        let acp = HarnessConfig::from_toml_str("[tools.command]\nbackend = \"acp\"\n")
            .expect("the acp backend must parse");
        assert_eq!(acp.tools.command.backend, CommandBackend::Acp);
    }

    #[test]
    fn command_backend_rejects_zero_terminals_and_unknown_values() {
        let zero = HarnessConfig::from_toml_str("[tools.command]\nmax_terminals_per_session = 0\n")
            .expect_err("zero terminals must be rejected");
        assert!(zero.to_string().contains("max_terminals_per_session"));

        let unknown = HarnessConfig::from_toml_str("[tools.command]\nbackend = \"remote\"\n")
            .expect_err("unknown backends must be rejected");
        assert!(unknown.to_string().contains("backend"));

        let unknown_field = HarnessConfig::from_toml_str("[tools.command]\ntrust = true\n")
            .expect_err("unknown fields must be rejected");
        assert!(unknown_field.to_string().contains("trust"));
    }

    #[test]
    fn tool_profiles_parse_and_reject_unknown_names() {
        for (name, expected) in [
            ("readonly", ToolProfile::Readonly),
            ("coding", ToolProfile::Coding),
            ("ops", ToolProfile::Ops),
            ("full", ToolProfile::Full),
        ] {
            let config = HarnessConfig::from_toml_str(&format!("[tools]\nprofile = \"{name}\"\n"))
                .expect("every documented profile must parse");
            assert_eq!(config.tools.profile, expected, "profile {name}");
        }
        let error = HarnessConfig::from_toml_str("[tools]\nprofile = \"superuser\"\n")
            .expect_err("unknown profiles must fail instead of widening access");
        assert!(error.to_string().contains("superuser"));
    }

    #[test]
    fn per_tool_limits_are_validated_against_global_and_internal_deadlines() {
        let cases = [
            (
                "[tools]\nmax_exposed_tools = 0\n",
                "tools.max_exposed_tools",
            ),
            (
                "[tools]\nmax_tool_schema_bytes = 0\n",
                "tools.max_tool_schema_bytes",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.read_file]\ntimeout_ms = 0\n",
                "tools.read_file.timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.write_file]\ntimeout_ms = 5001\n",
                "tools.write_file.timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.apply_patch]\ntimeout_ms = 5001\n",
                "tools.apply_patch.timeout_ms",
            ),
            (
                "[tools.edit_file]\nmax_args_bytes = 0\n",
                "tools.edit_file.max_args_bytes",
            ),
            (
                "[tools.bash]\ntimeout_ms = 10001\n",
                "tools.bash.timeout_ms",
            ),
            (
                "[tools.read_file]\nmax_args_bytes = 0\n",
                "tools.read_file.max_args_bytes",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.exec]\ntimeout_ms = 5001\n",
                "tools.exec.timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.git_status]\ntimeout_ms = 5001\n",
                "tools.git_status.timeout_ms",
            ),
            (
                "[budget]\ntool_timeout_ms = 5000\n[tools.git_diff]\ntimeout_ms = 0\n",
                "tools.git_diff.timeout_ms",
            ),
            (
                "[tools.exec]\nmax_args_bytes = 0\n",
                "tools.exec.max_args_bytes",
            ),
            (
                "[tools.git_status]\nmax_args_bytes = 0\n",
                "tools.git_status.max_args_bytes",
            ),
            (
                "[tools.git_diff]\nmax_args_bytes = 0\n",
                "tools.git_diff.max_args_bytes",
            ),
            (
                "[tools.list_dir]\nmax_entries = 0\n",
                "tools.list_dir.max_entries",
            ),
            (
                "[tools.list_dir]\nignore_dirs = [\"../escape\"]\n",
                "tools.list_dir.ignore_dirs",
            ),
            (
                "[tools.list_dir]\nignore_dirs = [\"nested/name\"]\n",
                "tools.list_dir.ignore_dirs",
            ),
            ("[tools.grep]\nmax_files = 0\n", "tools.grep.max_files"),
            (
                "[tools.grep]\nmax_file_bytes = 0\n",
                "tools.grep.max_file_bytes",
            ),
            ("[tools.grep]\nmax_matches = 0\n", "tools.grep.max_matches"),
            (
                "[tools.grep]\nmax_output_bytes = 0\n",
                "tools.grep.max_output_bytes",
            ),
            (
                "[tools.grep]\nignore_dirs = [\"..\"]\n",
                "tools.grep.ignore_dirs",
            ),
        ];
        for (toml, expected) in cases {
            let error = HarnessConfig::from_toml_str(toml)
                .expect_err("unusable tool limits must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected `{expected}` in: {error}"
            );
        }

        let accepted = HarnessConfig::from_toml_str(
            "[budget]\ntool_timeout_ms = 20000\n\
             [tools.read_file]\ntimeout_ms = 3000\nmax_args_bytes = 128\n\
             [tools.apply_patch]\ntimeout_ms = 2500\nmax_args_bytes = 4096\n\
             [tools.edit_file]\ntimeout_ms = 1500\nmax_args_bytes = 2048\n\
             [tools.bash]\ntimeout_ms = 10000\n",
        )
        .expect("limits at the boundaries must be accepted");
        assert_eq!(
            accepted
                .tools
                .timeout_for("apply_patch", Duration::from_secs(20)),
            Duration::from_millis(2500)
        );
        assert_eq!(accepted.tools.max_args_bytes("edit_file"), Some(2048));
        assert_eq!(
            accepted
                .tools
                .timeout_for("read_file", Duration::from_secs(20)),
            Duration::from_millis(3000)
        );
        assert_eq!(
            accepted.tools.timeout_for("bash", Duration::from_secs(20)),
            Duration::from_secs(10)
        );
        assert_eq!(accepted.tools.max_args_bytes("read_file"), Some(128));
        assert_eq!(accepted.tools.max_args_bytes("bash"), None);
    }

    #[test]
    fn native_tool_sections_default_to_bounded_search_and_directory_limits() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(config.tools.list_dir.ignore_dirs, [".git", "target"]);
        assert_eq!(config.tools.list_dir.max_entries, 500);
        assert_eq!(config.tools.grep.ignore_dirs, [".git", "target"]);
        assert_eq!(config.tools.grep.max_files, 2_000);
        assert_eq!(config.tools.grep.max_file_bytes, 1024 * 1024);
        assert_eq!(config.tools.grep.max_matches, 200);
        assert_eq!(config.tools.grep.max_output_bytes, 64 * 1024);
        for key in [
            "read_file",
            "write_file",
            "list_dir",
            "grep",
            "git_status",
            "git_diff",
            "exec",
        ] {
            assert_eq!(
                config.tools.timeout_for(key, Duration::from_secs(30)),
                Duration::from_secs(30),
                "`{key}` must inherit the global timeout"
            );
            assert_eq!(
                config.tools.max_args_bytes(key),
                None,
                "`{key}` must not invent an argument limit"
            );
        }
        assert_eq!(
            config.tools.timeout_for("bash", Duration::from_secs(30)),
            Duration::from_secs(10),
            "bash keeps its internal deadline"
        );
    }

    #[test]
    fn bash_requires_an_explicit_enable_and_a_supported_sandbox() {
        let disabled = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert!(!disabled.tools.bash.enabled);
        assert_eq!(disabled.tools.bash.sandbox, BashSandbox::Process);

        let enabled =
            HarnessConfig::from_toml_str("[tools.bash]\nenabled = true\nsandbox = \"process\"\n")
                .expect("an explicit process sandbox must be accepted");
        assert!(enabled.tools.bash.enabled);
        assert_eq!(enabled.tools.bash.sandbox, BashSandbox::Process);

        let isolated =
            HarnessConfig::from_toml_str("[tools.bash]\nenabled = true\nsandbox = \"isolated\"\n")
                .expect("an isolated bash sandbox must be accepted");
        assert!(isolated.tools.bash.enabled);
        assert_eq!(isolated.tools.bash.sandbox, BashSandbox::Isolated);
        assert_eq!(
            isolated.resolved_command_isolation().mode,
            CommandIsolationMode::Isolated,
            "bash opt-in must raise the shared command isolation mode"
        );

        for (toml, expected) in [
            (
                "[tools.bash]\nenabled = true\nsandbox = \"container\"\n",
                "container",
            ),
            ("[tools.bash]\nrlimits = { cpu_seconds = 1 }\n", "rlimits"),
            ("[tools.bash]\nenabled = \"yes\"\n", "boolean"),
        ] {
            let error = HarnessConfig::from_toml_str(toml)
                .expect_err("unsupported bash gates must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected `{expected}` in: {error}"
            );
        }
    }

    #[test]
    fn command_isolation_config_parses_validates_and_merges_bash_sandbox() {
        let config = HarnessConfig::from_toml_str(
            "[command_isolation]\n\
             mode = \"isolated\"\n\
             max_cpu_seconds = 7\n\
             max_memory_mb = 128\n\
             max_file_size_mb = 32\n\
             max_processes = 12\n\
             max_open_files = 48\n\
             network = true\n\
             writable_roots = [\"cache\", \"/var/tmp/jessica\"]\n",
        )
        .expect("a complete command isolation policy must parse");
        let resolved = config.resolved_command_isolation();
        assert_eq!(resolved.mode, CommandIsolationMode::Isolated);
        assert_eq!(resolved.max_cpu_seconds, 7);
        assert_eq!(resolved.max_memory_bytes, 128 * 1024 * 1024);
        assert_eq!(resolved.max_file_size_bytes, 32 * 1024 * 1024);
        assert_eq!(resolved.max_processes, 12);
        assert_eq!(resolved.max_open_files, 48);
        assert!(resolved.network);
        assert_eq!(
            resolved.writable_roots,
            [PathBuf::from("cache"), PathBuf::from("/var/tmp/jessica")]
        );

        let bash_cannot_relax = HarnessConfig::from_toml_str(
            "[command_isolation]\nmode = \"isolated\"\n\
             [tools.bash]\nsandbox = \"process\"\n",
        )
        .expect("explicit bash process mode must still parse");
        assert_eq!(
            bash_cannot_relax.resolved_command_isolation().mode,
            CommandIsolationMode::Isolated,
            "tool-level sandbox may tighten but never relax the global policy"
        );

        for (field, value) in [
            ("max_cpu_seconds", "0"),
            ("max_memory_mb", "0"),
            ("max_file_size_mb", "0"),
            ("max_processes", "0"),
            ("max_open_files", "0"),
            ("max_memory_mb", "9223372036854775807"),
            ("max_file_size_mb", "9223372036854775807"),
        ] {
            let document = format!("[command_isolation]\n{field} = {value}\n");
            let error = HarnessConfig::from_toml_str(&document)
                .expect_err("unusable command isolation limits must be rejected");
            assert!(
                error.to_string().contains(field),
                "the error must name {field}: {error}"
            );
        }

        for root in ["\"\"", "\"/\"", "\"../escape\"", "\"foo/../bar\"", "\".\""] {
            let document = format!("[command_isolation]\nwritable_roots = [{root}]\n");
            let error = HarnessConfig::from_toml_str(&document)
                .expect_err("unsafe writable roots must be rejected");
            assert!(
                error.to_string().contains("writable_roots"),
                "the error must name writable_roots: {error}"
            );
        }

        let unknown = HarnessConfig::from_toml_str("[command_isolation]\nunsupported = true\n")
            .expect_err("unsupported isolation fields must fail closed");
        assert!(unknown.to_string().contains("unsupported"), "{unknown}");
    }

    #[test]
    fn command_isolation_changes_are_hot_reloadable() {
        let current = HarnessConfig::from_toml_str("").expect("current config must parse");
        let next = HarnessConfig::from_toml_str(
            "[command_isolation]\nmode = \"isolated\"\nmax_open_files = 64\n\
             [tools.bash]\nsandbox = \"isolated\"\n",
        )
        .expect("next config must parse");
        assert_eq!(
            changed_immutable_section(&current, &next),
            None,
            "command isolation is rebuilt for every turn"
        );
    }

    #[test]
    fn tools_changes_are_hot_reloadable() {
        let current = HarnessConfig::from_toml_str("[tools]\nprofile = \"full\"\n")
            .expect("current config must parse");
        let next = HarnessConfig::from_toml_str(
            "[tools]\nprofile = \"readonly\"\n\
             [tools.bash]\nenabled = true\n\
             [tools.read_file]\ntimeout_ms = 2000\n\
             [tools.supervisor]\nsensor_timeout_ms = 500\nmax_output_bytes = 1024\n",
        )
        .expect("next config must parse");
        assert_eq!(
            changed_immutable_section(&current, &next),
            None,
            "the bash enable gate is nested in [tools], so it must reload"
        );
    }

    #[test]
    fn acceptance_retries_default_to_two() {
        let config =
            HarnessConfig::from_toml_str("[acceptance]\nname = \"check\"\ncommand = \"true\"\n")
                .expect("acceptance without retries must parse");
        assert_eq!(
            config
                .acceptance
                .expect("acceptance is present")
                .max_retries,
            2
        );
    }

    #[test]
    fn unknown_fields_are_rejected_instead_of_silently_ignored() {
        let error = HarnessConfig::from_toml_str("[budget]\nmax_roundz = 4\n")
            .expect_err("misspelled fields must fail");
        assert!(error.to_string().contains("max_roundz"));
    }

    #[test]
    fn zero_rounds_or_zero_timeout_is_rejected() {
        let rounds = HarnessConfig::from_toml_str("[budget]\nmax_rounds = 0\n")
            .expect_err("zero rounds must fail");
        assert!(rounds.to_string().contains("max_rounds"));

        let timeout = HarnessConfig::from_toml_str("[budget]\ntool_timeout_ms = 0\n")
            .expect_err("zero timeout must fail");
        assert!(timeout.to_string().contains("tool_timeout_ms"));
    }

    #[test]
    fn acp_limits_use_the_phase_six_defaults() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(config.acp.max_sessions, 8);
        assert_eq!(config.acp.max_prompt_bytes, 1024 * 1024);
        assert_eq!(config.acp.max_history_messages, 200);
        assert_eq!(config.acp.max_history_bytes, 2 * 1024 * 1024);
        assert_eq!(config.acp.state_dir, None);
    }

    #[test]
    fn acp_state_dir_requires_trace_persistence_and_rejects_blank_paths() {
        let implicit = HarnessConfig::from_toml_str("[acp]\nstate_dir = \"acp-state\"\n")
            .expect("the default trace supplies an event store");
        assert_eq!(
            implicit.events.path,
            Some(PathBuf::from(".jessica/events.db"))
        );

        let without_trace = HarnessConfig::from_toml_str(
            "[profile]\ntrace = \"off\"\n[acp]\nstate_dir = \"acp-state\"\n",
        )
        .expect_err("ACP recovery needs a recorded turn stream");
        assert!(
            without_trace.to_string().contains("events"),
            "the error must explain the dependency: {without_trace}"
        );

        let blank = HarnessConfig::from_toml_str(
            "[events]\npath = \"events.db\"\n[acp]\nstate_dir = \"\"\n",
        )
        .expect_err("blank state directory must fail");
        assert!(blank.to_string().contains("state_dir"));

        let configured = HarnessConfig::from_toml_str(
            "[events]\npath = \"events.db\"\n[acp]\nstate_dir = \"acp-state\"\n",
        )
        .expect("ACP recovery configuration must parse");
        assert_eq!(configured.acp.state_dir, Some(PathBuf::from("acp-state")));
    }

    #[test]
    fn zero_acp_limits_fail_loading_instead_of_falling_back() {
        for field in [
            "max_sessions",
            "max_prompt_bytes",
            "max_history_messages",
            "max_history_bytes",
        ] {
            let document = format!("[acp]\n{field} = 0\n");
            let error = HarnessConfig::from_toml_str(&document)
                .expect_err("zero ACP limits must fail configuration loading");
            assert!(
                error.to_string().contains(field),
                "the error must name {field}: {error}"
            );
        }
    }

    #[test]
    fn unknown_acp_fields_are_rejected() {
        let error = HarnessConfig::from_toml_str("[acp]\nmax_session = 2\n")
            .expect_err("misspelled ACP fields must fail");
        assert!(error.to_string().contains("max_session"));
    }

    #[test]
    fn wasm_manifests_are_parsed_and_remain_subject_to_the_allowlist() {
        let config = HarnessConfig::from_toml_str(
            "[policy]\nallowed_tools = [\"echo_json\"]\n\
             [wasm]\nmanifests = [\"examples/plugins/echo/manifest.json\"]\n",
        )
        .expect("wasm section must parse");

        assert_eq!(
            config.wasm.manifests,
            vec![PathBuf::from("examples/plugins/echo/manifest.json")]
        );
        assert_eq!(config.policy.allowed_tools, vec!["echo_json"]);
    }

    #[test]
    fn blank_wasm_manifest_paths_are_rejected() {
        let error = HarnessConfig::from_toml_str("[wasm]\nmanifests = [\"\"]\n")
            .expect_err("blank manifest path must fail");
        assert!(error.to_string().contains("wasm.manifests"));
    }

    #[test]
    fn unknown_wasm_fields_are_rejected() {
        let error = HarnessConfig::from_toml_str("[wasm]\nplugins = [\"plugin.json\"]\n")
            .expect_err("unknown wasm fields must fail");
        assert!(error.to_string().contains("plugins"));
    }

    #[test]
    fn default_profile_enables_strict_trace_with_a_workspace_scoped_store() {
        let parsed = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(parsed.profile.preset, ProfilePreset::Dev);
        assert_eq!(parsed.profile.trace, TraceMode::Strict);
        assert!(parsed.profile.trace_enabled());
        assert_eq!(
            parsed.events.path,
            Some(PathBuf::from(".jessica/events.db"))
        );

        let default = HarnessConfig::default();
        assert_eq!(default.profile, parsed.profile);
        assert_eq!(default.events, parsed.events);
        assert_eq!(
            default.policy.allowed_tools,
            vec!["bash", "read_file", "write_file"]
        );
    }

    #[test]
    fn profile_presets_supply_tool_defaults_without_enabling_side_effects() {
        let safe = HarnessConfig::from_toml_str("[profile]\npreset = \"safe\"\n")
            .expect("safe preset must parse");
        assert_eq!(safe.profile.preset, ProfilePreset::Safe);
        assert_eq!(safe.policy.allowed_tools, vec!["read_file"]);
        assert_eq!(safe.profile.trace, TraceMode::Strict);
        assert_eq!(safe.events.path, Some(PathBuf::from(".jessica/events.db")));
        assert!(!safe.memory.enabled);
        assert!(!safe.skills.enabled);
        assert!(!safe.skills.auto_activate);
        assert!(!safe.reliability.enabled);

        for (document, preset) in [
            ("[profile]\npreset = \"dev\"\n", ProfilePreset::Dev),
            ("[profile]\npreset = \"ci\"\n", ProfilePreset::Ci),
            ("[profile]\npreset = \"lab\"\n", ProfilePreset::Lab),
        ] {
            let config = HarnessConfig::from_toml_str(document).expect("preset must parse");
            assert_eq!(config.profile.preset, preset);
            assert_eq!(
                config.policy.allowed_tools,
                vec!["bash", "read_file", "write_file"]
            );
            assert!(!config.memory.enabled);
            assert!(!config.skills.enabled);
            assert!(!config.skills.auto_activate);
            assert!(!config.reliability.enabled);
        }
    }

    #[test]
    fn explicit_policy_and_events_values_override_preset_defaults() {
        let config = HarnessConfig::from_toml_str(
            "[profile]\npreset = \"safe\"\n\
             [policy]\nallowed_tools = [\"bash\"]\n\
             [events]\npath = \"state/events.sqlite\"\n",
        )
        .expect("explicit values must parse");

        assert_eq!(config.policy.allowed_tools, vec!["bash"]);
        assert_eq!(
            config.events.path,
            Some(PathBuf::from("state/events.sqlite"))
        );

        let empty = HarnessConfig::from_toml_str(
            "[profile]\npreset = \"dev\"\n[policy]\nallowed_tools = []\n",
        )
        .expect("an explicit empty allowlist must survive preset resolution");
        assert!(empty.policy.allowed_tools.is_empty());
    }

    #[test]
    fn trace_off_disables_persistence_and_rejects_an_explicit_path() {
        let off = HarnessConfig::from_toml_str("[profile]\ntrace = \"off\"\n")
            .expect("trace off must parse");
        assert_eq!(off.profile.preset, ProfilePreset::Dev);
        assert!(!off.profile.trace_enabled());
        assert_eq!(off.events.path, None);

        let conflict = HarnessConfig::from_toml_str(
            "[profile]\ntrace = \"off\"\n[events]\npath = \"events.db\"\n",
        )
        .expect_err("trace off with an event store must fail");
        assert!(
            conflict.to_string().contains("profile.trace"),
            "the error must identify the trace mode: {conflict}"
        );
        assert!(
            conflict.to_string().contains("events.path"),
            "the error must identify the conflicting path: {conflict}"
        );
    }

    #[test]
    fn invalid_profile_values_are_rejected() {
        for (document, needle) in [
            ("[profile]\npreset = \"staging\"\n", "staging"),
            ("[profile]\ntrace = \"best_effort\"\n", "best_effort"),
            ("[profile]\nmode = \"dev\"\n", "mode"),
        ] {
            let error = HarnessConfig::from_toml_str(document)
                .expect_err("invalid profile values must fail");
            assert!(
                error.to_string().contains(needle),
                "the error must mention {needle}: {error}"
            );
        }
    }

    #[test]
    fn context_defaults_are_disabled_and_use_documented_values() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");

        assert!(!config.context.enabled);
        assert_eq!(config.context.max_context_tokens, 128_000);
        assert_eq!(config.context.reserve_output_tokens, 8_000);
        assert_eq!(config.context.compression_threshold, 0.8);
        assert_eq!(config.context.keep_recent_turns, 4);
        assert_eq!(config.context.summary_max_tokens, 2_000);
    }

    #[test]
    fn context_fields_parse_every_documented_setting() {
        let config = HarnessConfig::from_toml_str(
            "[context]\n\
             enabled = true\n\
             max_context_tokens = 64_000\n\
             reserve_output_tokens = 4_000\n\
             compression_threshold = 0.9\n\
             keep_recent_turns = 3\n\
             summary_max_tokens = 1_500\n",
        )
        .expect("an enabled context budget must parse");

        assert!(config.context.enabled);
        assert_eq!(config.context.max_context_tokens, 64_000);
        assert_eq!(config.context.reserve_output_tokens, 4_000);
        assert_eq!(config.context.compression_threshold, 0.9);
        assert_eq!(config.context.keep_recent_turns, 3);
        assert_eq!(config.context.summary_max_tokens, 1_500);
    }

    #[test]
    fn context_threshold_accepts_both_boundaries() {
        for threshold in ["0.0", "1.0"] {
            HarnessConfig::from_toml_str(&format!(
                "[context]\ncompression_threshold = {threshold}\n"
            ))
            .expect("the inclusive threshold boundaries must parse");
        }
    }

    #[test]
    fn invalid_context_values_are_rejected_at_load_time() {
        let cases = [
            ("[context]\nmax_context_tokens = 0\n", "max_context_tokens"),
            (
                "[context]\nmax_context_tokens = 1_000\nreserve_output_tokens = 1_000\n",
                "reserve_output_tokens",
            ),
            (
                "[context]\ncompression_threshold = -0.1\n",
                "compression_threshold",
            ),
            (
                "[context]\ncompression_threshold = 1.1\n",
                "compression_threshold",
            ),
            (
                "[context]\ncompression_threshold = nan\n",
                "compression_threshold",
            ),
            ("[context]\nkeep_recent_turns = 0\n", "keep_recent_turns"),
            ("[context]\nsummary_max_tokens = 0\n", "summary_max_tokens"),
        ];

        for (toml, field) in cases {
            let error = HarnessConfig::from_toml_str(toml)
                .expect_err("invalid context configuration must fail");
            assert!(
                error.to_string().contains(field),
                "expected `{field}` in: {error}"
            );
        }
    }

    #[test]
    fn unknown_context_fields_are_rejected() {
        let error = HarnessConfig::from_toml_str("[context]\nmax_context_token = 1_000\n")
            .expect_err("a misspelled context field must fail");
        assert!(error.to_string().contains("max_context_token"), "{error}");
    }

    #[test]
    fn context_changes_are_hot_reloadable() {
        let current = HarnessConfig::from_toml_str("[context]\nenabled = false\n")
            .expect("current context config must parse");
        let next = HarnessConfig::from_toml_str(
            "[context]\nenabled = true\nmax_context_tokens = 64_000\n",
        )
        .expect("next context config must parse");

        assert_eq!(
            changed_immutable_section(&current, &next),
            None,
            "the context budget is rebuilt for every turn"
        );
    }

    #[test]
    fn effective_config_serializes_the_resolved_profile_and_trace_path() {
        let config = HarnessConfig::from_toml_str("[profile]\npreset = \"safe\"\n")
            .expect("safe preset must parse");
        let json: serde_json::Value = serde_json::from_str(
            &config
                .to_effective_json()
                .expect("effective config must serialize"),
        )
        .expect("effective config must be valid JSON");

        assert_eq!(json["profile"]["preset"], "safe");
        assert_eq!(json["profile"]["trace"], "strict");
        assert_eq!(json["events"]["path"], ".jessica/events.db");
        assert_eq!(
            json["policy"]["allowed_tools"],
            serde_json::json!(["read_file"])
        );
        assert_eq!(json["memory"]["enabled"], false);
        assert_eq!(json["skills"]["enabled"], false);
        assert_eq!(json["context"]["enabled"], false);
        assert_eq!(json["context"]["max_context_tokens"], 128_000);
        assert_eq!(json["context"]["reserve_output_tokens"], 8_000);
        assert_eq!(json["context"]["compression_threshold"], 0.8);
        assert_eq!(json["context"]["keep_recent_turns"], 4);
        assert_eq!(json["context"]["summary_max_tokens"], 2_000);
        assert_eq!(json["tools"]["bash"]["enabled"], false);
        assert_eq!(json["tools"]["bash"]["sandbox"], "process");
        assert_eq!(json["command_isolation"]["mode"], "process");
        assert_eq!(json["command_isolation"]["max_cpu_seconds"], 10);
        assert_eq!(json["command_isolation"]["max_memory_mb"], 512);
        assert_eq!(json["command_isolation"]["max_open_files"], 256);
        assert_eq!(json["command_isolation"]["network"], false);
        assert_eq!(
            json["command_isolation"]["writable_roots"],
            serde_json::json!([])
        );
    }

    #[test]
    fn memory_defaults_are_disabled_with_the_documented_values() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert!(!config.memory.enabled);
        assert_eq!(config.memory.path, PathBuf::from(".jessica/memory.db"));
        assert_eq!(config.memory.recall_limit, 5);
        assert_eq!(config.memory.max_inject_bytes, 4096);
        assert_eq!(config.memory.embedder, MemoryEmbedderKind::Deterministic);
        assert_eq!(config.memory.write_policy, MemoryWritePolicy::Completed);
    }

    #[test]
    fn memory_section_parses_every_documented_setting() {
        let config = HarnessConfig::from_toml_str(
            "[memory]\n\
             enabled = true\n\
             path = \"state/memory.db\"\n\
             recall_limit = 9\n\
             max_inject_bytes = 128\n\
             embedder = \"none\"\n\
             write_policy = \"explicit\"\n",
        )
        .expect("memory section must parse");

        assert!(config.memory.enabled);
        assert_eq!(config.memory.path, PathBuf::from("state/memory.db"));
        assert_eq!(config.memory.recall_limit, 9);
        assert_eq!(config.memory.max_inject_bytes, 128);
        assert_eq!(config.memory.embedder, MemoryEmbedderKind::None);
        assert_eq!(config.memory.write_policy, MemoryWritePolicy::Explicit);
    }

    #[test]
    fn invalid_memory_enum_values_report_the_offending_field() {
        let embedder = HarnessConfig::from_toml_str("[memory]\nembedder = \"http\"\n")
            .expect_err("unknown embedders must fail");
        assert!(embedder.to_string().contains("embedder"));

        let policy = HarnessConfig::from_toml_str("[memory]\nwrite_policy = \"always\"\n")
            .expect_err("unknown write policies must fail");
        assert!(policy.to_string().contains("write_policy"));
    }

    #[test]
    fn blank_memory_paths_and_unknown_fields_are_rejected() {
        let blank = HarnessConfig::from_toml_str("[memory]\npath = \"\"\n")
            .expect_err("blank memory path must fail");
        assert!(blank.to_string().contains("memory.path"));

        let unknown = HarnessConfig::from_toml_str("[memory]\ndatabase = \"memory.db\"\n")
            .expect_err("unknown memory fields must fail");
        assert!(unknown.to_string().contains("database"));
    }

    #[test]
    fn blank_event_store_paths_and_unknown_fields_are_rejected() {
        let blank = HarnessConfig::from_toml_str("[events]\npath = \"\"\n")
            .expect_err("blank event path must fail");
        assert!(blank.to_string().contains("events.path"));

        let unknown = HarnessConfig::from_toml_str("[events]\ndatabase = \"events.sqlite\"\n")
            .expect_err("unknown events fields must fail");
        assert!(unknown.to_string().contains("database"));
    }

    #[test]
    fn skills_defaults_are_disabled_with_the_documented_values() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        let skills = &config.skills;

        assert!(!skills.enabled);
        assert_eq!(skills.path, PathBuf::from(".jessica/skills.db"));
        assert_eq!(skills.min_tool_calls, 5);
        assert_eq!(skills.min_rounds, 2);
        assert_eq!(skills.max_source_bytes, 16 * 1024);
        assert_eq!(skills.recall_limit, 3);
        assert_eq!(skills.max_inject_bytes, 2048);
        assert_eq!(skills.min_score, 0.0);
        assert_eq!(skills.distill_timeout_ms, 30_000);
        assert_eq!(skills.drain_timeout_ms, 30_000);
        assert_eq!(skills.max_attempts, 2);
        assert!(!skills.include_tool_outputs);
        assert!(!skills.auto_activate);
    }

    #[test]
    fn skills_section_parses_every_documented_setting() {
        let config = HarnessConfig::from_toml_str(
            "[skills]\n\
             enabled = true\n\
             path = \"state/skills.db\"\n\
             min_tool_calls = 1\n\
             min_rounds = 0\n\
             max_source_bytes = 2048\n\
             recall_limit = 7\n\
             max_inject_bytes = 512\n\
             min_score = 0.25\n\
             distill_timeout_ms = 1500\n\
             drain_timeout_ms = 2500\n\
             max_attempts = 3\n\
             include_tool_outputs = true\n\
             auto_activate = true\n",
        )
        .expect("skills section must parse");

        assert!(config.skills.enabled);
        assert_eq!(config.skills.path, PathBuf::from("state/skills.db"));
        assert_eq!(config.skills.min_tool_calls, 1);
        assert_eq!(config.skills.min_rounds, 0);
        assert_eq!(config.skills.max_source_bytes, 2048);
        assert_eq!(config.skills.recall_limit, 7);
        assert_eq!(config.skills.max_inject_bytes, 512);
        assert_eq!(config.skills.min_score, 0.25);
        assert_eq!(config.skills.distill_timeout_ms, 1500);
        assert_eq!(config.skills.drain_timeout_ms, 2500);
        assert_eq!(config.skills.max_attempts, 3);
        assert!(config.skills.include_tool_outputs);
        assert!(config.skills.auto_activate);
    }

    #[test]
    fn invalid_skill_values_are_rejected_at_load_time() {
        for (document, field) in [
            ("[skills]\npath = \"\"\n", "skills.path"),
            (
                "[skills]\nmax_source_bytes = 0\n",
                "skills.max_source_bytes",
            ),
            ("[skills]\nmin_score = -0.5\n", "skills.min_score"),
            ("[skills]\nmin_score = inf\n", "skills.min_score"),
            (
                "[skills]\ndistill_timeout_ms = 0\n",
                "skills.distill_timeout_ms",
            ),
            (
                "[skills]\ndrain_timeout_ms = 0\n",
                "skills.drain_timeout_ms",
            ),
            ("[skills]\nmax_attempts = 0\n", "skills.max_attempts"),
        ] {
            let error = HarnessConfig::from_toml_str(document)
                .expect_err("invalid skills values must fail at load time");
            assert!(
                error.to_string().contains(field),
                "error for {document:?} should name {field}: {error}"
            );
        }
    }

    #[test]
    fn zero_skill_boundaries_and_unknown_fields_are_handled_explicitly() {
        let config = HarnessConfig::from_toml_str(
            "[skills]\nmin_tool_calls = 0\nmin_rounds = 0\nrecall_limit = 0\nmax_inject_bytes = 0\n",
        )
        .expect("zero thresholds and budgets are explicit boundaries");
        assert_eq!(config.skills.min_tool_calls, 0);
        assert_eq!(config.skills.min_rounds, 0);
        assert_eq!(config.skills.recall_limit, 0);
        assert_eq!(config.skills.max_inject_bytes, 0);

        let unknown = HarnessConfig::from_toml_str("[skills]\ndatabase = \"skills.db\"\n")
            .expect_err("unknown skills fields must fail");
        assert!(unknown.to_string().contains("database"));
    }

    #[test]
    fn delegation_defaults_are_disabled_with_the_documented_values() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        let delegation = &config.delegation;

        assert!(!delegation.enabled);
        assert_eq!(delegation.max_rounds, 4);
        assert_eq!(delegation.timeout_ms, 8_000);
        assert_eq!(delegation.max_task_bytes, 8_192);
        assert_eq!(delegation.max_result_bytes, 32_768);
        assert_eq!(delegation.max_child_tool_calls, 20);
        assert_eq!(delegation.max_concurrent_children, 1);
    }

    #[test]
    fn delegation_section_parses_every_documented_setting() {
        let config = HarnessConfig::from_toml_str(
            "[delegation]\n\
             enabled = true\n\
             max_rounds = 2\n\
             timeout_ms = 6000\n\
             max_task_bytes = 1024\n\
             max_result_bytes = 128\n\
             max_child_tool_calls = 3\n\
             max_concurrent_children = 2\n\
             [policy]\n\
             allowed_tools = [\"delegate_task\"]\n",
        )
        .expect("delegation section must parse");

        assert!(config.delegation.enabled);
        assert_eq!(config.delegation.max_rounds, 2);
        assert_eq!(config.delegation.timeout_ms, 6_000);
        assert_eq!(config.delegation.max_task_bytes, 1_024);
        assert_eq!(config.delegation.max_result_bytes, 128);
        assert_eq!(config.delegation.max_child_tool_calls, 3);
        assert_eq!(config.delegation.max_concurrent_children, 2);
    }

    #[test]
    fn delegation_basic_boundaries_are_rejected_even_when_disabled() {
        for (field, document) in [
            ("delegation.max_rounds", "[delegation]\nmax_rounds = 0\n"),
            (
                "delegation.max_child_tool_calls",
                "[delegation]\nmax_child_tool_calls = 0\n",
            ),
            (
                "delegation.max_concurrent_children",
                "[delegation]\nmax_concurrent_children = 0\n",
            ),
            (
                "delegation.max_task_bytes",
                "[delegation]\nmax_task_bytes = 0\n",
            ),
            (
                "delegation.max_result_bytes",
                "[delegation]\nmax_result_bytes = 127\n",
            ),
        ] {
            let error = HarnessConfig::from_toml_str(document)
                .expect_err("invalid delegation boundary must fail at load time");
            assert!(
                error.to_string().contains(field),
                "error for {document:?} should name {field}: {error}"
            );
        }
    }

    #[test]
    fn enabling_delegation_requires_the_tool_in_the_allowlist() {
        let error = HarnessConfig::from_toml_str(
            "[delegation]\nenabled = true\n\
             [policy]\nallowed_tools = [\"bash\"]\n",
        )
        .expect_err("enabled delegation without the tool must fail");

        assert!(
            error.to_string().contains("policy.allowed_tools"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("delegate_task"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn delegation_timeout_must_exceed_the_fixed_child_tool_timeout() {
        let error = HarnessConfig::from_toml_str(
            "[delegation]\nenabled = true\ntimeout_ms = 5000\n\
             [policy]\nallowed_tools = [\"delegate_task\"]\n",
        )
        .expect_err("timeout equal to the child tool timeout must fail");

        assert!(
            error.to_string().contains("delegation.timeout_ms"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("5000"),
            "unexpected error: {error}"
        );

        HarnessConfig::from_toml_str(
            "[delegation]\nenabled = true\ntimeout_ms = 5001\n\
             [policy]\nallowed_tools = [\"delegate_task\"]\n",
        )
        .expect("one millisecond above the child tool timeout must be valid");
    }

    #[test]
    fn delegation_timeout_must_stay_below_the_parent_tool_timeout() {
        let error = HarnessConfig::from_toml_str(
            "[budget]\ntool_timeout_ms = 8000\n\
             [delegation]\nenabled = true\ntimeout_ms = 8000\n\
             [policy]\nallowed_tools = [\"delegate_task\"]\n",
        )
        .expect_err("timeout equal to the parent tool timeout must fail");

        assert!(
            error.to_string().contains("delegation.timeout_ms"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("budget.tool_timeout_ms"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn delegation_result_budget_must_not_exceed_the_parent_budget() {
        let error = HarnessConfig::from_toml_str(
            "[budget]\nmax_result_bytes = 1000\n\
             [delegation]\nenabled = true\nmax_result_bytes = 1001\n\
             [policy]\nallowed_tools = [\"delegate_task\"]\n",
        )
        .expect_err("delegation result budget above the parent budget must fail");

        assert!(
            error.to_string().contains("delegation.max_result_bytes"),
            "unexpected error: {error}"
        );
        assert!(
            error.to_string().contains("budget.max_result_bytes"),
            "unexpected error: {error}"
        );

        HarnessConfig::from_toml_str(
            "[budget]\nmax_result_bytes = 1000\n\
             [delegation]\nenabled = true\nmax_result_bytes = 1000\n\
             [policy]\nallowed_tools = [\"delegate_task\"]\n",
        )
        .expect("equal result budgets must be valid");
    }

    #[test]
    fn disabled_delegation_skips_cross_field_checks_but_keeps_basic_ones() {
        let config = HarnessConfig::from_toml_str(
            "[budget]\ntool_timeout_ms = 1\nmax_result_bytes = 128\n\
             [policy]\nallowed_tools = []\n\
             [delegation]\nenabled = false\ntimeout_ms = 8000\nmax_result_bytes = 32768\n",
        )
        .expect("disabled delegation must not enforce cross-field constraints");

        assert!(!config.delegation.enabled);
        assert_eq!(config.budget.tool_timeout_ms, 1);
        assert_eq!(config.delegation.timeout_ms, 8_000);
        assert_eq!(config.delegation.max_result_bytes, 32_768);
    }

    #[test]
    fn delegation_rejects_the_unprovided_child_tool_timeout_field() {
        let error = HarnessConfig::from_toml_str("[delegation]\nchild_tool_timeout_ms = 5000\n")
            .expect_err("child tool timeout is fixed and has no config field");

        assert!(
            error.to_string().contains("child_tool_timeout_ms"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn reliability_defaults_are_disabled_with_the_documented_values() {
        let config = HarnessConfig::from_toml_str("").expect("empty config must parse");
        let reliability = &config.reliability;

        assert!(!reliability.enabled);
        assert_eq!(reliability.max_attempts, 3);
        assert_eq!(reliability.initial_backoff_ms, 250);
        assert_eq!(reliability.max_backoff_ms, 4_000);
        assert_eq!(reliability.request_timeout_ms, 30_000);
        assert_eq!(reliability.stream_idle_timeout_ms, 120_000);
        assert_eq!(reliability.circuit_failure_threshold, 5);
        assert_eq!(reliability.circuit_cooldown_ms, 30_000);
        assert_eq!(reliability.requests_per_minute, 0);
        assert_eq!(reliability.burst, 1);
        assert_eq!(reliability.max_concurrent, 0);
    }

    #[test]
    fn reliability_section_parses_every_documented_setting() {
        let config = HarnessConfig::from_toml_str(
            "[reliability]\n\
             enabled = true\n\
             max_attempts = 4\n\
             initial_backoff_ms = 100\n\
             max_backoff_ms = 800\n\
             request_timeout_ms = 1_500\n\
             stream_idle_timeout_ms = 2_500\n\
             circuit_failure_threshold = 2\n\
             circuit_cooldown_ms = 60_000\n\
             requests_per_minute = 120\n\
             burst = 5\n\
             max_concurrent = 4\n",
        )
        .expect("reliability section must parse");

        let reliability = &config.reliability;
        assert!(reliability.enabled);
        assert_eq!(reliability.max_attempts, 4);
        assert_eq!(reliability.initial_backoff_ms, 100);
        assert_eq!(reliability.max_backoff_ms, 800);
        assert_eq!(reliability.request_timeout_ms, 1_500);
        assert_eq!(reliability.stream_idle_timeout_ms, 2_500);
        assert_eq!(reliability.circuit_failure_threshold, 2);
        assert_eq!(reliability.circuit_cooldown_ms, 60_000);
        assert_eq!(reliability.requests_per_minute, 120);
        assert_eq!(reliability.burst, 5);
        assert_eq!(reliability.max_concurrent, 4);
    }

    #[test]
    fn reliability_rejects_each_invalid_boundary_with_the_field_name() {
        for (document, field) in [
            (
                "[reliability]\nmax_attempts = 0\n",
                "reliability.max_attempts",
            ),
            (
                "[reliability]\ninitial_backoff_ms = 0\n",
                "reliability.initial_backoff_ms",
            ),
            (
                "[reliability]\ninitial_backoff_ms = 501\nmax_backoff_ms = 500\n",
                "reliability.max_backoff_ms",
            ),
            (
                "[reliability]\nrequest_timeout_ms = 86400001\n",
                "reliability.request_timeout_ms",
            ),
            (
                "[reliability]\nstream_idle_timeout_ms = 86400001\n",
                "reliability.stream_idle_timeout_ms",
            ),
            (
                "[reliability]\ncircuit_failure_threshold = 0\n",
                "reliability.circuit_failure_threshold",
            ),
            (
                "[reliability]\ncircuit_cooldown_ms = 0\n",
                "reliability.circuit_cooldown_ms",
            ),
            (
                "[reliability]\nrequests_per_minute = 1000001\n",
                "reliability.requests_per_minute",
            ),
            ("[reliability]\nburst = 1000001\n", "reliability.burst"),
            (
                "[reliability]\nmax_concurrent = 1025\n",
                "reliability.max_concurrent",
            ),
            (
                "[reliability]\nrequests_per_minute = 60\nburst = 0\n",
                "reliability.burst",
            ),
        ] {
            let error = HarnessConfig::from_toml_str(document)
                .expect_err("invalid reliability values must fail at load time");
            assert!(
                error.to_string().contains(field),
                "error for {document:?} should name {field}: {error}"
            );
        }
    }

    #[test]
    fn reliability_accepts_zero_timeouts_and_more_than_ten_attempts() {
        let config = HarnessConfig::from_toml_str(
            "[reliability]\n\
             max_attempts = 11\n\
             initial_backoff_ms = 1\n\
             max_backoff_ms = 1\n\
             request_timeout_ms = 0\n\
             stream_idle_timeout_ms = 0\n\
             requests_per_minute = 0\n\
             burst = 0\n",
        )
        .expect(
            "zero timeouts, zero burst with the bucket disabled, and eleven attempts are valid",
        );

        assert_eq!(config.reliability.max_attempts, 11);
        assert_eq!(config.reliability.request_timeout_ms, 0);
        assert_eq!(config.reliability.stream_idle_timeout_ms, 0);
        assert_eq!(config.reliability.burst, 0);

        let maximums = HarnessConfig::from_toml_str(
            "[reliability]\n\
             requests_per_minute = 1000000\n\
             burst = 1000000\n\
             max_concurrent = 1024\n",
        )
        .expect("documented maximums are accepted");
        assert_eq!(maximums.reliability.requests_per_minute, 1_000_000);
        assert_eq!(maximums.reliability.burst, 1_000_000);
        assert_eq!(maximums.reliability.max_concurrent, 1_024);
    }

    #[test]
    fn unknown_reliability_fields_are_rejected() {
        let error = HarnessConfig::from_toml_str("[reliability]\nretries = 3\n")
            .expect_err("unknown reliability fields must fail");
        assert!(error.to_string().contains("retries"));
    }

    #[test]
    fn blank_commands_and_working_dirs_are_rejected() {
        let blank_name =
            HarnessConfig::from_toml_str("[acceptance]\nname = \"  \"\ncommand = \"true\"\n")
                .expect_err("blank acceptance name must fail");
        assert!(blank_name.to_string().contains("acceptance.name"));

        let blank_dir = HarnessConfig::from_toml_str(
            "[sensor]\nname = \"check\"\ncommand = \"true\"\nworking_dir = \"\"\n",
        )
        .expect_err("blank working directory must fail");
        assert!(blank_dir.to_string().contains("working_dir"));
    }

    #[test]
    fn policy_rules_accept_single_and_multiple_tool_selectors() {
        let config = HarnessConfig::from_toml_str(
            "[policy]\nallowed_tools = [\"exec\", \"read_file\"]\n\
             [[policy.rules]]\nid = \"no-secret-reads\"\ntool = \"read_file\"\n\
             path_glob = \"secrets/**\"\naction = \"deny\"\nreason = \"protected\"\n\
             [[policy.rules]]\nid = \"safe-exec\"\ntool = [\"exec\"]\n\
             program = \"git\"\nargs_prefix = [\"status\"]\naction = \"allow\"\n",
        )
        .expect("valid policy rules must parse");

        assert_eq!(config.policy.rules.len(), 2);
        assert_eq!(config.policy.rules[0].id, "no-secret-reads");
        assert_eq!(
            config.policy.rules[0].tool,
            Some(ToolSelector::One("read_file".to_owned()))
        );
        assert_eq!(config.policy.rules[0].action, RuleAction::Deny);
        assert_eq!(
            config.policy.rules[1].tool,
            Some(ToolSelector::Many(vec!["exec".to_owned()]))
        );
        assert_eq!(
            config.policy.rules[1].args_prefix,
            Some(vec!["status".to_owned()])
        );
        assert_eq!(config.policy.rules[1].action, RuleAction::Allow);
    }

    #[test]
    fn policy_rule_validation_rejects_ambiguous_or_unreachable_rules() {
        for (rule, expected) in [
            (
                "id = \"\"\ntool = \"read_file\"\naction = \"allow\"\n",
                "id",
            ),
            (
                "id = \"a\"\ntool = \"read_file\"\naction = \"allow\"\n\
                 [[policy.rules]]\nid = \"a\"\ntool = \"write_file\"\naction = \"deny\"\n",
                "more than once",
            ),
            ("id = \"a\"\naction = \"deny\"\n", "at least one"),
            (
                "id = \"a\"\ntool = \"read_file\"\npath_glob = \"  \"\naction = \"deny\"\n",
                "path_glob",
            ),
            (
                "id = \"a\"\ntool = [\"read_file\"]\nprogram = \"cat\"\naction = \"deny\"\n",
                "only meaningful",
            ),
            (
                "id = \"a\"\ntool = \"exec\"\nargs_prefix = []\naction = \"deny\"\n",
                "args_prefix",
            ),
        ] {
            let document =
                format!("[policy]\nallowed_tools = [\"read_file\"]\n[[policy.rules]]\n{rule}");
            let error = HarnessConfig::from_toml_str(&document)
                .expect_err("invalid policy rule must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected `{expected}` in: {error}"
            );
        }
    }

    #[test]
    fn policy_rule_unknown_actions_and_fields_are_rejected() {
        let bad_action = HarnessConfig::from_toml_str(
            "[[policy.rules]]\nid = \"a\"\ntool = \"read_file\"\naction = \"permit\"\n",
        )
        .expect_err("unknown action must fail");
        assert!(bad_action.to_string().contains("permit"));

        let bad_field = HarnessConfig::from_toml_str(
            "[[policy.rules]]\nid = \"a\"\ntool = \"read_file\"\naction = \"deny\"\n\
             command_glob = \"rm *\"\n",
        )
        .expect_err("unknown rule fields must fail");
        assert!(bad_field.to_string().contains("command_glob"));
    }

    #[test]
    fn approval_defaults_are_legacy_and_an_explicit_section_is_recorded() {
        let default = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(default.approval.mode, ApprovalMode::Ask);
        assert!(!default.approval.explicit);

        let ask =
            HarnessConfig::from_toml_str("[approval]\nmode = \"ask\"\n").expect("ask must parse");
        assert_eq!(ask.approval.mode, ApprovalMode::Ask);
        assert!(ask.approval.explicit);

        let deny =
            HarnessConfig::from_toml_str("[approval]\nmode = \"deny\"\n").expect("deny must parse");
        assert_eq!(deny.approval.mode, ApprovalMode::Deny);
        assert!(deny.approval.explicit);

        let allow = HarnessConfig::from_toml_str("[approval]\nmode = \"allow\"\n")
            .expect("allow must parse");
        assert_eq!(allow.approval.mode, ApprovalMode::Allow);
        assert!(allow.approval.explicit);

        let unknown = HarnessConfig::from_toml_str("[approval]\nmode = \"sometimes\"\n")
            .expect_err("unknown approval mode must fail");
        assert!(unknown.to_string().contains("sometimes"));
    }

    #[test]
    fn logging_defaults_to_warn_stderr_with_redaction() {
        let default = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(default.logging.level, LogLevel::Warn);
        assert_eq!(default.logging.format, LogFormat::Auto);
        assert_eq!(default.logging.sink, LogSinkKind::Stderr);
        assert_eq!(default.logging.file, None);
        assert_eq!(default.logging.ring_capacity, DEFAULT_LOG_RING_CAPACITY);
        assert!(default.logging.redact);
        assert_eq!(default.logging.file_max_bytes, DEFAULT_LOG_FILE_MAX_BYTES);
        assert_eq!(default.logging.filter, None);
    }

    #[test]
    fn logging_config_parses_and_rejects_invalid_sink_settings() {
        let config = HarnessConfig::from_toml_str(
            "[logging]\nlevel = \"debug\"\nformat = \"json\"\nsink = \"file\"\n\
             file = \"jessica.log\"\nring_capacity = 64\nredact = false\n\
             file_max_bytes = 2048\nfilter = \"jessica_acp=debug\"\n",
        )
        .expect("valid logging config must parse");
        assert_eq!(config.logging.level, LogLevel::Debug);
        assert_eq!(config.logging.format, LogFormat::Json);
        assert_eq!(config.logging.sink, LogSinkKind::File);
        assert_eq!(config.logging.file, Some(PathBuf::from("jessica.log")));
        assert_eq!(config.logging.ring_capacity, 64);
        assert!(!config.logging.redact);
        assert_eq!(config.logging.file_max_bytes, 2048);
        assert_eq!(config.logging.filter.as_deref(), Some("jessica_acp=debug"));

        let missing_file = HarnessConfig::from_toml_str("[logging]\nsink = \"file\"\n")
            .expect_err("file sink without a path must fail");
        assert!(missing_file.to_string().contains("logging.file"));

        let empty_file = HarnessConfig::from_toml_str("[logging]\nsink = \"file\"\nfile = \"\"\n")
            .expect_err("empty log path must fail");
        assert!(empty_file.to_string().contains("logging.file"));

        let zero_ring = HarnessConfig::from_toml_str("[logging]\nring_capacity = 0\n")
            .expect_err("zero ring capacity must fail");
        assert!(zero_ring.to_string().contains("logging.ring_capacity"));

        let zero_file_bytes = HarnessConfig::from_toml_str("[logging]\nfile_max_bytes = 0\n")
            .expect_err("zero file rotation size must fail");
        assert!(
            zero_file_bytes
                .to_string()
                .contains("logging.file_max_bytes")
        );

        let unknown_level = HarnessConfig::from_toml_str("[logging]\nlevel = \"loud\"\n")
            .expect_err("unknown level must fail");
        assert!(unknown_level.to_string().contains("loud"));

        let blank_filter = HarnessConfig::from_toml_str("[logging]\nfilter = \"  \"\n")
            .expect_err("blank filter must fail");
        assert!(blank_filter.to_string().contains("logging.filter"));
    }

    #[test]
    fn logging_level_is_reloadable_but_format_is_immutable() {
        let current = HarnessConfig::default();
        let level_only = HarnessConfig::from_toml_str("[logging]\nlevel = \"debug\"\n")
            .expect("level config must parse");
        assert_eq!(changed_immutable_section(&current, &level_only), None);

        let format_changed = HarnessConfig::from_toml_str("[logging]\nformat = \"json\"\n")
            .expect("format config must parse");
        assert_eq!(
            changed_immutable_section(&current, &format_changed),
            Some("logging")
        );
    }

    #[test]
    fn metrics_defaults_to_no_export() {
        let default = HarnessConfig::from_toml_str("").expect("empty config must parse");
        assert_eq!(default.metrics.export, MetricsExport::None);
        assert_eq!(default.metrics.file, None);
        assert_eq!(default.metrics.interval_secs, DEFAULT_METRICS_INTERVAL_SECS);
    }

    #[test]
    fn metrics_config_parses_and_validates_file_export() {
        let config = HarnessConfig::from_toml_str(
            "[metrics]\nexport = \"file\"\nfile = \"metrics.json\"\ninterval_secs = 5\n",
        )
        .expect("valid metrics config must parse");
        assert_eq!(config.metrics.export, MetricsExport::File);
        assert_eq!(config.metrics.file, Some(PathBuf::from("metrics.json")));
        assert_eq!(config.metrics.interval_secs, 5);

        let missing_file = HarnessConfig::from_toml_str("[metrics]\nexport = \"file\"\n")
            .expect_err("file export without a path must fail");
        assert!(missing_file.to_string().contains("metrics.file"));

        let empty_file =
            HarnessConfig::from_toml_str("[metrics]\nexport = \"file\"\nfile = \"\"\n")
                .expect_err("empty metrics path must fail");
        assert!(empty_file.to_string().contains("metrics.file"));

        let zero_interval = HarnessConfig::from_toml_str("[metrics]\ninterval_secs = 0\n")
            .expect_err("zero export interval must fail");
        assert!(zero_interval.to_string().contains("metrics.interval_secs"));

        let unknown_export = HarnessConfig::from_toml_str("[metrics]\nexport = \"stdout\"\n")
            .expect_err("unknown export destination must fail");
        assert!(unknown_export.to_string().contains("stdout"));
    }

    #[test]
    fn metrics_settings_are_startup_only() {
        let current = HarnessConfig::default();
        let changed =
            HarnessConfig::from_toml_str("[metrics]\nexport = \"file\"\nfile = \"metrics.json\"\n")
                .expect("metrics config must parse");
        assert_eq!(
            changed_immutable_section(&current, &changed),
            Some("metrics")
        );
    }
}
