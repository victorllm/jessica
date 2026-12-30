//! CLI adapter for the extracted `jessica-acp` server.

use std::path::PathBuf;
use std::sync::Arc;

use jessica_acp::{AcpOptions, run as run_acp};
use jessica_app::RuntimeManager;
use jessica_app::shutdown::ShutdownController;
use jessica_observability::logging::LogHandle;
use jessica_observability::metrics::MetricsRegistry;

use crate::error::CliError;
use jessica_config::HarnessConfig;

/// Runs stable ACP v1 over stdin/stdout using the configured runtime options.
pub(crate) async fn run(
    config: HarnessConfig,
    root: PathBuf,
    watch_path: Option<PathBuf>,
    shutdown: Arc<ShutdownController>,
    log_handle: LogHandle,
    metrics: MetricsRegistry,
) -> Result<(), CliError> {
    let options = AcpOptions {
        max_sessions: config.acp.max_sessions,
        max_prompt_bytes: config.acp.max_prompt_bytes,
        max_history_messages: config.acp.max_history_messages,
        max_history_bytes: config.acp.max_history_bytes,
        max_terminals_per_session: config.tools.command.max_terminals_per_session,
        state_dir: config.acp.state_dir.clone(),
        events_path: config.events.path.clone(),
    };
    let manager = Arc::new(RuntimeManager::new_with_metrics(
        Arc::new(config),
        root.clone(),
        watch_path,
        Arc::clone(&shutdown),
        Some(crate::hot_reload::config_observer(log_handle)),
        metrics,
    ));
    run_acp(options, manager, root, shutdown)
        .await
        .map_err(CliError::from)
}
