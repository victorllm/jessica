//! Configuration snapshot consumed by the ACP server.

use std::path::PathBuf;

/// ACP session, prompt, history, and persistence limits.
///
/// The host builds this value from its configuration layer; the ACP crate does
/// not parse TOML or depend on the configuration crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpOptions {
    /// Maximum number of live ACP sessions in one process.
    pub max_sessions: usize,
    /// Maximum UTF-8 byte length of one assembled prompt.
    pub max_prompt_bytes: usize,
    /// Maximum number of messages retained in one session's history.
    pub max_history_messages: usize,
    /// Maximum serialized byte length of one session's history.
    pub max_history_bytes: usize,
    /// Maximum concurrent client terminals per session.
    pub max_terminals_per_session: usize,
    /// Optional directory holding the durable ACP session index.
    pub state_dir: Option<PathBuf>,
    /// Optional event-store path used to reconstruct persisted turns.
    pub events_path: Option<PathBuf>,
}

impl Default for AcpOptions {
    fn default() -> Self {
        Self {
            max_sessions: 8,
            max_prompt_bytes: 1024 * 1024,
            max_history_messages: 200,
            max_history_bytes: 2 * 1024 * 1024,
            max_terminals_per_session: 4,
            state_dir: None,
            events_path: None,
        }
    }
}
