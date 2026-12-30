//! Assembly and lazy lifecycle management for the governed application runtime.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use jessica_config::{ConfigObserver, ConfigWatcher, HarnessConfig};
use jessica_engine::EventRecorder;
use jessica_observability::metrics::{MetricsRegistry, MetricsSnapshot};
use tokio::sync::{OnceCell, watch};

use crate::error::{AppError, RuntimeUnavailable};
use crate::memory::MemoryAssembly;
use crate::provider::build_provider_with_metrics;
use crate::runtime::{AppCommandBackend, RuntimeAssembly, load_wasm_tools};
use crate::shutdown::ShutdownController;
use crate::skills::SkillsAssembly;

/// Assembles the provider, recorder, wasm tools, memory, and skills once.
///
/// Turn modes and the ACP server share this assembly so they observe the same
/// startup configuration. The returned sender keeps the configuration channel
/// open for a host watcher; callers that never reload may drop it.
pub async fn assemble_runtime(
    config: Arc<HarnessConfig>,
    root: PathBuf,
    shutdown: Arc<ShutdownController>,
) -> Result<(RuntimeAssembly, watch::Sender<Arc<HarnessConfig>>), AppError> {
    assemble_runtime_with_metrics(config, root, shutdown, MetricsRegistry::new()).await
}

/// Assembles the runtime and shares one process-level metrics registry.
pub async fn assemble_runtime_with_metrics(
    config: Arc<HarnessConfig>,
    root: PathBuf,
    shutdown: Arc<ShutdownController>,
    metrics: MetricsRegistry,
) -> Result<(RuntimeAssembly, watch::Sender<Arc<HarnessConfig>>), AppError> {
    let isolation =
        crate::config_map::command_isolation(&config.resolved_command_isolation(), &root);
    isolation.preflight()?;
    let recorder = open_event_recorder(&config, &root).await?;
    let provider = build_provider_with_metrics(&config.reliability, Some(&metrics))?;
    let wasm_tools = load_wasm_tools(&config, &root).await?;
    let memory = MemoryAssembly::open(&config.memory, &root).await;
    let skills = SkillsAssembly::open_with_metrics(
        &config.skills,
        &root,
        Arc::clone(&provider),
        Some(&metrics),
    )
    .await;
    let (config_sender, config_receiver) = watch::channel(config);
    let runtime = RuntimeAssembly::new(
        provider,
        config_receiver,
        root,
        wasm_tools,
        recorder,
        memory,
        skills,
        shutdown,
    )
    .with_metrics(metrics);
    Ok((runtime, config_sender))
}

/// Opens the configured event store, resolving relative paths against `root`.
pub async fn open_event_recorder(
    config: &HarnessConfig,
    root: &Path,
) -> Result<Option<Arc<EventRecorder>>, AppError> {
    let Some(path) = config.events.path.clone() else {
        return Ok(None);
    };
    let path = if path.is_absolute() {
        path
    } else {
        root.join(path)
    };
    Ok(Some(Arc::new(EventRecorder::open(path).await?)))
}

/// Lazily assembles one runtime and keeps its optional config watcher alive.
pub struct RuntimeManager {
    config: Arc<HarnessConfig>,
    root: PathBuf,
    watch_path: Option<PathBuf>,
    shutdown: Arc<ShutdownController>,
    observer: Option<ConfigObserver>,
    metrics: MetricsRegistry,
    runtime: OnceCell<Result<Arc<RuntimeAssembly>, RuntimeUnavailable>>,
    watcher: StdMutex<Option<ConfigWatcher>>,
}

impl RuntimeManager {
    /// Creates a manager over one validated startup configuration.
    pub fn new(
        config: Arc<HarnessConfig>,
        root: PathBuf,
        watch_path: Option<PathBuf>,
        shutdown: Arc<ShutdownController>,
        observer: Option<ConfigObserver>,
    ) -> Self {
        Self::new_with_metrics(
            config,
            root,
            watch_path,
            shutdown,
            observer,
            MetricsRegistry::new(),
        )
    }

    /// Creates a manager with an explicit process-level metrics registry.
    pub fn new_with_metrics(
        config: Arc<HarnessConfig>,
        root: PathBuf,
        watch_path: Option<PathBuf>,
        shutdown: Arc<ShutdownController>,
        observer: Option<ConfigObserver>,
        metrics: MetricsRegistry,
    ) -> Self {
        Self {
            config,
            root,
            watch_path,
            shutdown,
            observer,
            metrics,
            runtime: OnceCell::new(),
            watcher: StdMutex::new(None),
        }
    }

    /// Creates a manager around an already assembled runtime.
    ///
    /// This is used by tests and embedders that inject a deterministic runtime
    /// instead of letting the manager assemble one from environment variables.
    pub fn with_runtime(
        config: Arc<HarnessConfig>,
        root: PathBuf,
        runtime: Arc<RuntimeAssembly>,
        shutdown: Arc<ShutdownController>,
    ) -> Self {
        let metrics = runtime.metrics_registry();
        let cell = OnceCell::new();
        let _ = cell.set(Ok(runtime));
        Self {
            config,
            root,
            watch_path: None,
            shutdown,
            observer: None,
            metrics,
            runtime: cell,
            watcher: StdMutex::new(None),
        }
    }

    /// Returns the lazily assembled runtime, assembling it at most once.
    pub async fn runtime(&self) -> Result<Arc<RuntimeAssembly>, RuntimeUnavailable> {
        let result = self
            .runtime
            .get_or_init(|| async {
                let config = Arc::clone(&self.config);
                let root = self.root.clone();
                let shutdown = Arc::clone(&self.shutdown);
                let metrics = self.metrics.clone();
                match assemble_runtime_with_metrics(config, root, shutdown, metrics).await {
                    Ok((runtime, config_sender)) => {
                        if let Some(path) = &self.watch_path {
                            let watcher = ConfigWatcher::spawn_with_observer(
                                path.clone(),
                                config_sender,
                                self.observer.clone(),
                            )
                            .await;
                            *self
                                .watcher
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(watcher);
                        } else {
                            drop(config_sender);
                        }
                        Ok(Arc::new(runtime))
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "runtime assembly failed");
                        Err(RuntimeUnavailable)
                    }
                }
            })
            .await;
        match result {
            Ok(runtime) => Ok(Arc::clone(runtime)),
            Err(error) => Err(*error),
        }
    }

    /// Drains an already assembled runtime's background workers.
    pub async fn shutdown(&self) {
        if let Some(Ok(runtime)) = self.runtime.get() {
            runtime.shutdown().await;
        }
    }

    /// Returns the command backend selected by the startup configuration.
    pub fn command_backend(&self) -> AppCommandBackend {
        self.config.tools.command.backend.into()
    }

    /// Returns the canonical startup workspace root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Returns the process-level metrics registry.
    pub fn metrics_registry(&self) -> MetricsRegistry {
        self.metrics.clone()
    }

    /// Takes a deterministic snapshot of runtime metrics.
    pub fn metrics_snapshot(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manager_exposes_metrics_registry_snapshot() {
        let config = Arc::new(HarnessConfig::default());
        let shutdown = Arc::new(ShutdownController::new());
        let manager = RuntimeManager::new(config, std::env::temp_dir(), None, shutdown, None);
        let counter = manager
            .metrics_registry()
            .counter("jessica_manager_test_total", &[]);
        counter.increment();
        let snapshot = manager.metrics_snapshot();
        assert!(snapshot.metrics.iter().any(|metric| {
            metric.name == "jessica_manager_test_total" && metric.counter == Some(1)
        }));
    }
}
