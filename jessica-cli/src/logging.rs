//! CLI adapter that maps `[logging]` configuration to the observability crate.

use std::path::Path;

use jessica_config::{
    LogFormat as ConfigFormat, LogLevel as ConfigLevel, LogSinkKind, LoggingConfig,
};
use jessica_observability::logging::{
    LogFormat, LogHandle, LogLevel, LogSettings, LogSink, LoggingError,
};

use crate::error::CliError;

/// Initializes the process-wide logger from validated harness configuration.
pub(crate) fn init(config: &LoggingConfig, root: &Path) -> Result<LogHandle, CliError> {
    let settings = settings_from_config(config, root)?;
    Ok(jessica_observability::logging::init_logging(settings)?)
}

/// Initializes logging for the ACP entry point.
///
/// ACP owns stdout and requires durable diagnostics, so the memory-only `ring`
/// sink is rejected instead of silently discarding protocol-host diagnostics.
pub(crate) fn init_acp(config: &LoggingConfig, root: &Path) -> Result<LogHandle, CliError> {
    if matches!(config.sink, LogSinkKind::Ring) {
        return Err(LoggingError::InvalidSettings(
            "ACP requires [logging].sink to be \"stderr\" or \"file\"; `ring` is not allowed"
                .to_owned(),
        )
        .into());
    }
    init(config, root)
}

/// Maps a configuration log level to the observability crate's level type.
pub(crate) fn observability_level(level: ConfigLevel) -> LogLevel {
    match level {
        ConfigLevel::Error => LogLevel::Error,
        ConfigLevel::Warn => LogLevel::Warn,
        ConfigLevel::Info => LogLevel::Info,
        ConfigLevel::Debug => LogLevel::Debug,
        ConfigLevel::Trace => LogLevel::Trace,
    }
}

fn settings_from_config(config: &LoggingConfig, root: &Path) -> Result<LogSettings, LoggingError> {
    let format = match config.format {
        ConfigFormat::Auto => LogFormat::Auto,
        ConfigFormat::Pretty => LogFormat::Pretty,
        ConfigFormat::Json => LogFormat::Json,
    };
    let sink = match config.sink {
        LogSinkKind::Stderr => LogSink::Stderr,
        LogSinkKind::Ring => LogSink::Ring {
            capacity: config.ring_capacity,
        },
        LogSinkKind::File => {
            let path = config.file.clone().ok_or_else(|| {
                LoggingError::InvalidSettings(
                    "logging.file is required when logging.sink = \"file\"".to_owned(),
                )
            })?;
            let path = if path.is_absolute() {
                path
            } else {
                root.join(path)
            };
            LogSink::File {
                path,
                max_bytes: config.file_max_bytes,
            }
        }
    };
    Ok(LogSettings {
        level: observability_level(config.level),
        format,
        sink,
        redact: config.redact,
        filter: config.filter.clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn config() -> LoggingConfig {
        LoggingConfig::default()
    }

    #[test]
    fn file_sink_resolves_relative_paths_against_the_workspace_root() {
        let mut config = config();
        config.sink = LogSinkKind::File;
        config.file = Some(PathBuf::from("logs/jessica.log"));
        config.file_max_bytes = 2048;
        let settings = settings_from_config(&config, Path::new("/tmp/workspace"))
            .expect("file settings must map");
        assert_eq!(
            settings.sink,
            LogSink::File {
                path: PathBuf::from("/tmp/workspace/logs/jessica.log"),
                max_bytes: 2048,
            }
        );
    }

    #[test]
    fn absolute_file_paths_are_preserved() {
        let mut config = config();
        config.sink = LogSinkKind::File;
        config.file = Some(PathBuf::from("/var/log/jessica.log"));
        let settings = settings_from_config(&config, Path::new("/tmp/workspace"))
            .expect("file settings must map");
        assert_eq!(
            settings.sink,
            LogSink::File {
                path: PathBuf::from("/var/log/jessica.log"),
                max_bytes: config.file_max_bytes,
            }
        );
    }

    #[test]
    fn file_sink_without_a_path_is_rejected_instead_of_panicking() {
        let mut config = config();
        config.sink = LogSinkKind::File;
        config.file = None;
        let error = settings_from_config(&config, Path::new("/tmp/workspace"))
            .expect_err("missing path must be rejected");
        assert!(error.to_string().contains("logging.file"));
    }

    #[test]
    fn stderr_and_ring_sinks_map_with_level_format_and_redaction() {
        let mut config = config();
        config.level = ConfigLevel::Debug;
        config.format = ConfigFormat::Json;
        config.redact = false;
        let settings = settings_from_config(&config, Path::new("/tmp/workspace"))
            .expect("stderr settings must map");
        assert_eq!(settings.level, LogLevel::Debug);
        assert_eq!(settings.format, LogFormat::Json);
        assert_eq!(settings.sink, LogSink::Stderr);
        assert!(!settings.redact);

        config.sink = LogSinkKind::Ring;
        config.ring_capacity = 32;
        let settings = settings_from_config(&config, Path::new("/tmp/workspace"))
            .expect("ring settings must map");
        assert_eq!(settings.sink, LogSink::Ring { capacity: 32 });
    }

    #[test]
    fn acp_rejects_the_memory_only_ring_sink() {
        let mut config = config();
        config.sink = LogSinkKind::Ring;

        let error = init_acp(&config, Path::new("/tmp/workspace"))
            .expect_err("ACP must not use the ring sink");

        assert!(
            error.to_string().contains("stderr") && error.to_string().contains("file"),
            "the error must list the allowed ACP sinks: {error}"
        );
    }
}
