//! CLI-side configuration watcher wrapper with terminal rendering.

pub(crate) use jessica_config::ConfigWatcher;
use jessica_config::{ConfigObserver, ConfigWatchEvent, HarnessConfig};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;

/// Returns the CLI reporter for configuration watcher events.
pub(crate) fn config_observer() -> ConfigObserver {
    Arc::new(|event| match event {
        ConfigWatchEvent::Reloaded => eprintln!("[config] reloaded"),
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
) -> ConfigWatcher {
    ConfigWatcher::spawn_with_observer(path, sender, Some(config_observer())).await
}
