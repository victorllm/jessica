//! CLI-side configuration watcher wrapper with terminal rendering.

pub(crate) use jessica_config::ConfigWatcher;
use jessica_config::{ConfigObserver, ConfigWatchEvent, HarnessConfig};
use jessica_observability::logging::LogHandle;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;

/// Returns the CLI reporter for configuration watcher events.
///
/// Reloadable logging levels are applied to the process-wide subscriber before
/// the user-visible reload message is emitted.
pub(crate) fn config_observer(log_handle: LogHandle) -> ConfigObserver {
    Arc::new(move |event| match event {
        ConfigWatchEvent::Reloaded { logging } => {
            if let Err(error) =
                log_handle.set_level(crate::logging::observability_level(logging.level))
            {
                eprintln!("[config] failed to reload log level: {error}");
            }
            eprintln!("[config] reloaded");
        }
        ConfigWatchEvent::Rejected { section } => {
            eprintln!("[config] reload rejected: `{section}` is not hot-reloadable");
        }
        ConfigWatchEvent::Error(message) => eprintln!("{message}"),
    })
}

/// Starts the configuration watcher and renders reload outcomes to stderr.
pub(crate) async fn spawn(
    path: PathBuf,
    sender: watch::Sender<Arc<HarnessConfig>>,
    log_handle: LogHandle,
) -> ConfigWatcher {
    ConfigWatcher::spawn_with_observer(path, sender, Some(config_observer(log_handle))).await
}
