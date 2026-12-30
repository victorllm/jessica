//! CLI-side periodic and shutdown metrics snapshot export.

use std::path::{Path, PathBuf};
use std::time::Duration;

use jessica_config::{MetricsConfig, MetricsExport};
use jessica_observability::metrics::{MetricsFileExport, MetricsRegistry, MetricsSettings};

use crate::error::CliError;

/// Owns the periodic metrics export task for one CLI invocation.
pub(crate) struct MetricsExporter {
    /// Background periodic writer.
    task: tokio::task::JoinHandle<()>,
    /// Destination snapshot path.
    path: PathBuf,
}

impl MetricsExporter {
    /// Starts file export when configured; returns `None` for `export = "none"`.
    pub(crate) async fn start(
        config: &MetricsConfig,
        root: &Path,
        registry: MetricsRegistry,
    ) -> Result<Option<Self>, CliError> {
        let settings = settings_from_config(config, root)?;
        Self::start_with_settings(&settings, registry).await
    }

    /// Starts file export from already-mapped neutral settings.
    pub(crate) async fn start_with_settings(
        settings: &MetricsSettings,
        registry: MetricsRegistry,
    ) -> Result<Option<Self>, CliError> {
        let Some(export) = &settings.export else {
            return Ok(None);
        };
        let path = export.path.clone();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent).await.map_err(|source| {
                CliError::Metrics(format!(
                    "failed to create metrics directory `{}`: {source}",
                    parent.display()
                ))
            })?;
        }
        write_snapshot(&path, &registry)
            .await
            .map_err(CliError::Metrics)?;

        let task_path = path.clone();
        let task_registry = registry.clone();
        let interval = export.interval;
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if let Err(error) = write_snapshot(&task_path, &task_registry).await {
                    tracing::warn!(error = %error, "metrics snapshot export failed");
                }
            }
        });
        Ok(Some(Self { task, path }))
    }

    /// Stops periodic writes and writes one final snapshot.
    pub(crate) async fn finish(self, registry: &MetricsRegistry) {
        self.task.abort();
        let _ = self.task.await;
        if let Err(error) = write_snapshot(&self.path, registry).await {
            tracing::warn!(error = %error, "final metrics snapshot export failed");
        }
    }
}

/// Maps `[metrics]` configuration into neutral observability settings.
pub(crate) fn settings_from_config(
    config: &MetricsConfig,
    root: &Path,
) -> Result<MetricsSettings, CliError> {
    if config.export != MetricsExport::File {
        return Ok(MetricsSettings::default());
    }
    let path = config.file.clone().ok_or_else(|| {
        CliError::Metrics("metrics.file is required when metrics.export = \"file\"".to_owned())
    })?;
    let path = if path.is_absolute() {
        path
    } else {
        root.join(path)
    };
    Ok(MetricsSettings {
        export: Some(MetricsFileExport {
            path,
            interval: Duration::from_secs(config.interval_secs.max(1)),
        }),
    })
}

async fn write_snapshot(path: &Path, registry: &MetricsRegistry) -> Result<(), String> {
    let json = registry
        .snapshot()
        .to_json_pretty()
        .map_err(|error| format!("failed to serialize metrics: {error}"))?;
    let temporary = temporary_path(path);
    tokio::fs::write(&temporary, json)
        .await
        .map_err(|error| format!("failed to write `{}`: {error}", temporary.display()))?;
    if let Err(error) = tokio::fs::rename(&temporary, path).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(format!("failed to replace `{}`: {error}", path.display()));
    }
    Ok(())
}

fn temporary_path(path: &Path) -> PathBuf {
    let mut temporary = path.as_os_str().to_os_string();
    temporary.push(format!(".tmp.{}", std::process::id()));
    PathBuf::from(temporary)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use jessica_observability::metrics::METRICS_SCHEMA_VERSION;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "jessica-cli-metrics-{label}-{}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temporary directory must be created");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn metrics_settings_resolve_relative_paths_and_interval() {
        let config = MetricsConfig {
            export: MetricsExport::File,
            file: Some(PathBuf::from("metrics.json")),
            interval_secs: 7,
        };

        let settings = settings_from_config(&config, Path::new("/workspace"))
            .expect("metrics settings must map");
        let export = settings.export.expect("file export must be configured");

        assert_eq!(export.path, PathBuf::from("/workspace/metrics.json"));
        assert_eq!(export.interval, Duration::from_secs(7));
    }

    #[tokio::test]
    async fn disabled_export_starts_no_exporter_or_file() {
        let directory = TempDir::new("disabled");
        let config = MetricsConfig::default();
        let exporter = MetricsExporter::start(&config, &directory.path, MetricsRegistry::new())
            .await
            .expect("disabled export must not fail");
        assert!(exporter.is_none());
        assert_eq!(
            std::fs::read_dir(&directory.path)
                .expect("directory readable")
                .count(),
            0
        );
    }

    #[tokio::test]
    async fn file_export_writes_initial_and_final_snapshots_atomically() {
        let directory = TempDir::new("file");
        let config = MetricsConfig {
            export: MetricsExport::File,
            file: Some(PathBuf::from("metrics.json")),
            interval_secs: 60,
        };
        let registry = MetricsRegistry::new();
        let counter = registry.counter("jessica_cli_metrics_test_total", &[]);
        let exporter = MetricsExporter::start(&config, &directory.path, registry.clone())
            .await
            .expect("exporter must start")
            .expect("file export must return an exporter");
        let path = directory.path.join("metrics.json");
        assert!(path.is_file(), "initial snapshot must be written");

        counter.increment();
        exporter.finish(&registry).await;

        let contents = std::fs::read_to_string(&path).expect("snapshot must be readable");
        let snapshot: serde_json::Value =
            serde_json::from_str(&contents).expect("snapshot must be JSON");
        assert_eq!(snapshot["schema_version"], METRICS_SCHEMA_VERSION);
        let metric = snapshot["metrics"]
            .as_array()
            .expect("metrics array")
            .iter()
            .find(|metric| metric["name"] == "jessica_cli_metrics_test_total")
            .expect("test counter must be present");
        assert_eq!(metric["counter"], 1);
        assert!(
            !temporary_path(&path).exists(),
            "atomic write must not leave a temp file"
        );
    }
}
