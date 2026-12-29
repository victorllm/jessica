//! Default values and pure helpers that keep config parsing independent of
//! runtime/tool implementation crates.

use std::time::Duration;

/// Default environment variable names passed to supervised commands.
pub(crate) const DEFAULT_ENV_ALLOWLIST: &[&str] = &["PATH", "HOME", "LANG", "TERM", "TMPDIR"];
/// Default capture limit for each supervised output stream, in bytes.
pub(crate) const DEFAULT_OUTPUT_LIMIT: usize = 64 * 1024;
/// Default wall-clock timeout for the native bash tool.
pub(crate) const DEFAULT_BASH_TIMEOUT: Duration = Duration::from_secs(10);
/// Default ignore directories for `list_dir`.
pub(crate) const DEFAULT_LIST_DIR_IGNORES: &[&str] = &[".git", "target"];
/// Default entry cap for `list_dir`.
pub(crate) const DEFAULT_LIST_DIR_ENTRIES: usize = 500;
/// Default ignore directories for `grep`.
pub(crate) const DEFAULT_GREP_IGNORES: &[&str] = &[".git", "target"];
/// Default file-count cap for `grep`.
pub(crate) const DEFAULT_GREP_FILES: usize = 2_000;
/// Default per-file byte cap for `grep`.
pub(crate) const DEFAULT_GREP_FILE_BYTES: usize = 1024 * 1024;
/// Default match cap for `grep`.
pub(crate) const DEFAULT_GREP_MATCHES: usize = 200;
/// Default rendered output cap for `grep`.
pub(crate) const DEFAULT_GREP_OUTPUT_BYTES: usize = 64 * 1024;
/// Stable delegation tool name.
pub(crate) const DELEGATE_TASK_TOOL_NAME: &str = "delegate_task";
/// Fixed child tool timeout enforced by the runtime.
pub(crate) const CHILD_TOOL_TIMEOUT: Duration = Duration::from_millis(5_000);
/// Minimum result size that delegation accepts.
pub(crate) const MIN_RESULT_BYTES: usize = 128;
/// Maximum provider timeout in milliseconds.
pub(crate) const MAX_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum provider request rate per minute.
pub(crate) const MAX_REQUESTS_PER_MINUTE: u32 = 1_000_000;
/// Maximum provider token-bucket burst.
pub(crate) const MAX_BURST: u32 = 1_000_000;
/// Maximum concurrent provider attempts.
pub(crate) const MAX_CONCURRENT: u32 = 1_024;

/// Environment-variable prefixes whose values are never inherited.
const SENSITIVE_ENV_PREFIXES: &[&str] = &[
    "OPENAI_",
    "ANTHROPIC_",
    "JESSICA_",
    "AWS_",
    "AZURE_",
    "GOOGLE_",
    "GCP_",
    "GITHUB_",
    "GH_",
    "GITLAB_",
    "SLACK_",
    "SSH_",
    "LD_",
    "DYLD_",
];

/// Environment-variable name fragments that mark a value as credential-bearing.
const SENSITIVE_ENV_MARKERS: &[&str] = &[
    "KEY",
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
];

/// Exact environment-variable names that can change command execution.
const SENSITIVE_ENV_NAMES: &[&str] = &["BASH_ENV", "ENV", "PROMPT_COMMAND"];

/// Returns whether `name` is a syntactically usable environment variable name.
pub(crate) fn is_valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && !name.chars().any(|character| {
            character.is_whitespace() || matches!(character, '=' | '\0' | '*' | '?')
        })
}

/// Returns whether `name` must never be inherited by a supervised command.
pub(crate) fn is_sensitive_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    SENSITIVE_ENV_NAMES.contains(&upper.as_str())
        || SENSITIVE_ENV_PREFIXES
            .iter()
            .any(|prefix| upper.starts_with(prefix))
        || SENSITIVE_ENV_MARKERS
            .iter()
            .any(|marker| upper.contains(marker))
}

/// Returns the effective allowlist: defaults followed by configured extensions.
pub(crate) fn effective_env_allowlist(extensions: &[String]) -> Vec<String> {
    let mut names: Vec<String> = DEFAULT_ENV_ALLOWLIST
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    for name in extensions {
        if !names.iter().any(|existing| existing == name) {
            names.push(name.clone());
        }
    }
    names
}
