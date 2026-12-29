//! Assembly and lazy lifecycle management for the governed application runtime.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use jessica_config::{ConfigObserver, ConfigWatcher, HarnessConfig};
use jessica_engine::EventRecorder;
use tokio::sync::{OnceCell, watch};

use crate::error::{AppError, RuntimeUnavailable};
use crate::memory::MemoryAssembly;
use crate::provider::build_provider;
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
    let recorder = open_event_recorder(&config, &root).await?;
    let provider = build_provider(&config.reliability)?;
    let wasm_tools = load_wasm_tools(&config, &root).await?;
    let memory = MemoryAssembly::open(&config.memory, &root).await;
    let skills = SkillsAssembly::open(&config.skills, &root, Arc::clone(&provider)).await;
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
    );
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
        Self {
            config,
            root,
            watch_path,
            shutdown,
            observer,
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
        let cell = OnceCell::new();
        let _ = cell.set(Ok(runtime));
        Self {
            config,
            root,
            watch_path: None,
            shutdown,
            observer: None,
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
                match assemble_runtime(config, root, shutdown).await {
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
                    Err(_) => {
                        tracing::warn!("runtime assembly failed");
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
}
