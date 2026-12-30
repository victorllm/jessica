//! Process-wide logging subscriber, sinks, formatting, and redaction.
//!
//! The subscriber is installed once by a composition root. Libraries must not
//! call [`init_logging`] or write diagnostics to stdout; protocol adapters such
//! as ACP use stderr or file sinks only.

mod format;
mod redact;
mod writer;

use std::fmt;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use thiserror::Error;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;

pub use writer::RingBuffer;

/// Severity threshold for emitted logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogLevel {
    /// Only errors are emitted.
    Error,
    /// Warnings and errors are emitted.
    #[default]
    Warn,
    /// Informational messages and above are emitted.
    Info,
    /// Debug diagnostics and above are emitted.
    Debug,
    /// All trace events are emitted.
    Trace,
}

impl LogLevel {
    /// Parses a case-insensitive level name.
    pub fn parse(value: &str) -> Result<Self, LoggingError> {
        value.parse()
    }

    /// Returns the uppercase textual level used in log output.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }

    fn as_filter(self) -> LevelFilter {
        match self {
            Self::Error => LevelFilter::ERROR,
            Self::Warn => LevelFilter::WARN,
            Self::Info => LevelFilter::INFO,
            Self::Debug => LevelFilter::DEBUG,
            Self::Trace => LevelFilter::TRACE,
        }
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for LogLevel {
    type Err = LoggingError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "error" => Ok(Self::Error),
            "warn" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "debug" => Ok(Self::Debug),
            "trace" => Ok(Self::Trace),
            other => Err(LoggingError::InvalidLevel(other.to_owned())),
        }
    }
}

/// Output format for log events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogFormat {
    /// Pretty output on an interactive stderr terminal, JSONL otherwise.
    #[default]
    Auto,
    /// Human-readable text lines.
    Pretty,
    /// One JSON object per line.
    Json,
}

/// Destination for formatted log events.
///
/// `stdout` is intentionally absent so protocol streams such as ACP cannot be
/// polluted by logging.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LogSink {
    /// Write to standard error.
    #[default]
    Stderr,
    /// Append to a file, rotating to a single `.1` backup at `max_bytes`.
    File {
        /// File path, resolved by the composition root.
        path: PathBuf,
        /// Maximum size before rotation; must be greater than zero.
        max_bytes: u64,
    },
    /// Keep the most recent `capacity` lines in memory.
    Ring {
        /// Maximum number of retained lines; must be greater than zero.
        capacity: usize,
    },
}

/// Neutral logging settings mapped by a composition root from its config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogSettings {
    /// Minimum severity to emit.
    pub level: LogLevel,
    /// Output format.
    pub format: LogFormat,
    /// Output destination.
    pub sink: LogSink,
    /// Whether field values and message text are redacted.
    pub redact: bool,
    /// Optional comma-separated tracing target directives such as
    /// `jessica_acp=debug,jessica_engine=info`. The configured `level`
    /// remains the default for targets not listed here.
    pub filter: Option<String>,
}

impl Default for LogSettings {
    fn default() -> Self {
        Self {
            level: LogLevel::Warn,
            format: LogFormat::Auto,
            sink: LogSink::Stderr,
            redact: true,
            filter: None,
        }
    }
}

/// Errors produced while initializing or reconfiguring logging.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LoggingError {
    /// A global tracing subscriber is already installed in this process.
    #[error("a global tracing subscriber is already installed")]
    AlreadyInitialized,
    /// The level string was not recognized.
    #[error("invalid log level `{0}`; expected error, warn, info, debug, or trace")]
    InvalidLevel(String),
    /// A log directory could not be created.
    #[error("failed to create log directory `{path}`: {source}")]
    CreateDirectory {
        /// Directory that could not be created.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A log file could not be opened.
    #[error("failed to open log file `{path}`: {source}")]
    OpenFile {
        /// File that could not be opened.
        path: PathBuf,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// The settings were internally inconsistent or empty.
    #[error("invalid logging settings: {0}")]
    InvalidSettings(String),
    /// The runtime filter could not be reloaded.
    #[error("failed to reload log level: {0}")]
    Reload(String),
}

/// Handle returned by [`init_logging`] for runtime control and diagnostics.
#[derive(Clone)]
pub struct LogHandle {
    inner: Arc<LogHandleInner>,
}

struct LogHandleInner {
    reload: Arc<dyn Fn(LogLevel) -> Result<(), LoggingError> + Send + Sync>,
    ring: Option<RingBuffer>,
}

impl LogHandle {
    /// Replaces the active level filter without restarting the process.
    pub fn set_level(&self, level: LogLevel) -> Result<(), LoggingError> {
        (self.inner.reload)(level)
    }

    /// Returns the in-memory ring buffer when the configured sink is `ring`.
    pub fn ring_buffer(&self) -> Option<RingBuffer> {
        self.inner.ring.clone()
    }
}

impl fmt::Debug for LogHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogHandle")
            .field("has_ring_buffer", &self.inner.ring.is_some())
            .finish()
    }
}

/// Installs the process-wide tracing subscriber.
///
/// This must be called once by a composition root before spawning runtime
/// work. Libraries and protocol adapters must not call it.
pub fn init_logging(settings: LogSettings) -> Result<LogHandle, LoggingError> {
    let (subscriber, handle) = build_subscriber(settings)?;
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|_| LoggingError::AlreadyInitialized)?;
    Ok(handle)
}

fn build_subscriber(
    settings: LogSettings,
) -> Result<(impl tracing::Subscriber + Send + Sync + 'static, LogHandle), LoggingError> {
    validate_settings(&settings)?;
    let resolved_format = resolve_format(settings.format, &settings.sink);
    let ring = match &settings.sink {
        LogSink::Ring { capacity } => Some(RingBuffer::new(*capacity)),
        _ => None,
    };
    let writer = match &settings.sink {
        LogSink::Stderr => writer::LogWriter::Stderr,
        LogSink::File { path, max_bytes } => {
            if let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
            {
                std::fs::create_dir_all(parent).map_err(|source| {
                    LoggingError::CreateDirectory {
                        path: parent.to_path_buf(),
                        source,
                    }
                })?;
            }
            let file = writer::RotatingFileWriter::open(path, *max_bytes).map_err(|source| {
                LoggingError::OpenFile {
                    path: path.clone(),
                    source,
                }
            })?;
            writer::LogWriter::File(file)
        }
        LogSink::Ring { .. } => writer::LogWriter::Ring(ring.clone().ok_or_else(|| {
            LoggingError::InvalidSettings("ring sink is missing its buffer".to_owned())
        })?),
    };
    let formatter = format::RedactingFormatter {
        format: resolved_format,
        redact: settings.redact,
    };
    let fmt_layer = tracing_subscriber::fmt::layer()
        .event_format(formatter)
        .with_writer(writer);
    let targets = build_targets(settings.level, settings.filter.as_deref())?;
    let (filter, reload_handle) = reload::Layer::new(targets);
    let subscriber = tracing_subscriber::registry().with(filter).with(fmt_layer);
    let reload_filter = settings.filter.clone();
    let reload: Arc<dyn Fn(LogLevel) -> Result<(), LoggingError> + Send + Sync> =
        Arc::new(move |level| {
            let targets = build_targets(level, reload_filter.as_deref())?;
            reload_handle
                .modify(|filter| *filter = targets)
                .map_err(|_| {
                    LoggingError::Reload("log level reload handle is no longer active".to_owned())
                })
        });
    let handle = LogHandle {
        inner: Arc::new(LogHandleInner { reload, ring }),
    };
    Ok((subscriber, handle))
}

fn validate_settings(settings: &LogSettings) -> Result<(), LoggingError> {
    match &settings.sink {
        LogSink::Stderr => Ok(()),
        LogSink::File { path, max_bytes } => {
            if path.as_os_str().is_empty() {
                return Err(LoggingError::InvalidSettings(
                    "file log path must not be empty".to_owned(),
                ));
            }
            if *max_bytes == 0 {
                return Err(LoggingError::InvalidSettings(
                    "file log rotation size must be greater than zero".to_owned(),
                ));
            }
            Ok(())
        }
        LogSink::Ring { capacity } => {
            if *capacity == 0 {
                return Err(LoggingError::InvalidSettings(
                    "ring buffer capacity must be greater than zero".to_owned(),
                ));
            }
            Ok(())
        }
    }
}

fn build_targets(level: LogLevel, filter: Option<&str>) -> Result<Targets, LoggingError> {
    let targets = match filter {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(LoggingError::InvalidSettings(
                    "logging.filter must not be empty when present".to_owned(),
                ));
            }
            trimmed.parse::<Targets>().map_err(|error| {
                LoggingError::InvalidSettings(format!("invalid logging.filter: {error}"))
            })?
        }
        None => Targets::new(),
    };
    Ok(targets.with_default(level.as_filter()))
}

fn resolve_format(format: LogFormat, sink: &LogSink) -> LogFormat {
    match format {
        LogFormat::Auto => {
            if matches!(sink, LogSink::Stderr) && std::io::stderr().is_terminal() {
                LogFormat::Pretty
            } else {
                LogFormat::Json
            }
        }
        explicit => explicit,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use serde_json::Value;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "jessica-observability-{label}-{}-{unique}",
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
    fn levels_parse_case_insensitively_and_reject_unknown_values() {
        assert_eq!(
            "DEBUG".parse::<LogLevel>().expect("debug parses"),
            LogLevel::Debug
        );
        assert_eq!(
            LogLevel::parse(" warn ").expect("warn parses"),
            LogLevel::Warn
        );
        assert!(LogLevel::parse("verbose").is_err());
        assert_eq!(LogSettings::default().level, LogLevel::Warn);
    }

    #[test]
    fn auto_format_uses_json_for_files_and_rings() {
        assert_eq!(
            resolve_format(
                LogFormat::Auto,
                &LogSink::File {
                    path: PathBuf::from("jessica.log"),
                    max_bytes: 1024,
                }
            ),
            LogFormat::Json
        );
        assert_eq!(
            resolve_format(LogFormat::Auto, &LogSink::Ring { capacity: 8 }),
            LogFormat::Json
        );
        assert_eq!(
            resolve_format(LogFormat::Pretty, &LogSink::Stderr),
            LogFormat::Pretty
        );
    }

    #[test]
    fn json_ring_output_redacts_sensitive_fields_and_preserves_numbers() {
        let settings = LogSettings {
            level: LogLevel::Info,
            format: LogFormat::Json,
            sink: LogSink::Ring { capacity: 8 },
            redact: true,
            filter: None,
        };
        let (subscriber, handle) = build_subscriber(settings).expect("subscriber builds");
        let ring = handle.ring_buffer().expect("ring sink has a buffer");
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                session_id = "session-1",
                api_key = "sk-fake-secret",
                duration_ms = 42,
                "turn started"
            );
        });
        let entries = ring.snapshot();
        assert_eq!(entries.len(), 1);
        let value: Value = serde_json::from_str(&entries[0]).expect("line is JSON");
        assert_eq!(value["level"], "INFO");
        assert_eq!(value["target"], module_path!());
        assert_eq!(value["message"], "turn started");
        assert_eq!(value["session_id"], "session-1");
        assert_eq!(value["api_key"], "[REDACTED]");
        assert_eq!(value["duration_ms"], 42);
        assert!(!entries[0].contains("sk-fake-secret"));
    }

    #[test]
    fn pretty_ring_output_is_human_readable_and_redacts_messages() {
        let settings = LogSettings {
            level: LogLevel::Warn,
            format: LogFormat::Pretty,
            sink: LogSink::Ring { capacity: 8 },
            redact: true,
            filter: None,
        };
        let (subscriber, handle) = build_subscriber(settings).expect("subscriber builds");
        let ring = handle.ring_buffer().expect("ring sink has a buffer");
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(tool = "bash", "authorization: Bearer sk-fake-secret");
        });
        let entries = ring.snapshot();
        assert_eq!(entries.len(), 1);
        let line = &entries[0];
        assert!(line.contains("WARN"));
        assert!(line.contains("turn") || line.contains("authorization"));
        assert!(line.contains("tool=bash"));
        assert!(line.contains("[REDACTED]"));
        assert!(!line.contains("sk-fake-secret"));
    }

    #[test]
    fn level_filter_is_enforced_and_hot_reloadable() {
        let settings = LogSettings {
            level: LogLevel::Warn,
            format: LogFormat::Json,
            sink: LogSink::Ring { capacity: 8 },
            redact: true,
            filter: None,
        };
        let (subscriber, handle) = build_subscriber(settings).expect("subscriber builds");
        let ring = handle.ring_buffer().expect("ring sink has a buffer");
        let reload_handle = handle.clone();
        tracing::subscriber::with_default(subscriber, move || {
            tracing::info!("filtered at warn");
            assert_eq!(ring.snapshot().len(), 0);

            reload_handle
                .set_level(LogLevel::Info)
                .expect("level reloads");
            tracing::info!("visible at info");
            assert_eq!(ring.snapshot().len(), 1);

            reload_handle
                .set_level(LogLevel::Error)
                .expect("level reloads");
            tracing::warn!("filtered at error");
            assert_eq!(ring.snapshot().len(), 1);
        });
    }

    #[test]
    fn target_filter_overrides_default_level_and_hot_reloads_with_level() {
        let settings = LogSettings {
            level: LogLevel::Warn,
            format: LogFormat::Json,
            sink: LogSink::Ring { capacity: 8 },
            redact: true,
            filter: Some("jessica_observability=debug".to_owned()),
        };
        let (subscriber, handle) = build_subscriber(settings).expect("subscriber builds");
        let ring = handle.ring_buffer().expect("ring sink has a buffer");
        let reload_handle = handle.clone();
        tracing::subscriber::with_default(subscriber, move || {
            tracing::debug!(target: "jessica_observability", "targeted debug");
            assert_eq!(ring.snapshot().len(), 1);

            tracing::debug!(target: "other_target", "filtered by default warn");
            assert_eq!(ring.snapshot().len(), 1);

            reload_handle
                .set_level(LogLevel::Debug)
                .expect("level reloads");
            tracing::debug!(target: "other_target", "visible after reload");
            assert_eq!(ring.snapshot().len(), 2);
        });
    }

    #[test]
    fn file_sink_writes_json_and_never_persists_fake_secrets() {
        let directory = TempDir::new("redaction-file");
        let path = directory.path.join("jessica.log");
        let settings = LogSettings {
            level: LogLevel::Debug,
            format: LogFormat::Json,
            sink: LogSink::File {
                path: path.clone(),
                max_bytes: 1024 * 1024,
            },
            redact: true,
            filter: None,
        };
        let (subscriber, _handle) = build_subscriber(settings).expect("subscriber builds");
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(
                token = "file-fake-secret",
                "request failed with authorization: Bearer file-fake-secret"
            );
        });
        let contents = std::fs::read_to_string(&path).expect("log file must be readable");
        assert!(!contents.contains("file-fake-secret"));
        assert!(contents.contains("[REDACTED]"));
        let line = contents.lines().next().expect("one log line");
        let value: Value = serde_json::from_str(line).expect("log line is JSON");
        assert_eq!(value["level"], "ERROR");
        assert_eq!(value["token"], "[REDACTED]");
    }

    #[test]
    fn file_sink_rotates_to_a_single_backup() {
        let directory = TempDir::new("rotation");
        let path = directory.path.join("jessica.log");
        let settings = LogSettings {
            level: LogLevel::Info,
            format: LogFormat::Json,
            sink: LogSink::File {
                path: path.clone(),
                max_bytes: 180,
            },
            redact: true,
            filter: None,
        };
        let (subscriber, _handle) = build_subscriber(settings).expect("subscriber builds");
        tracing::subscriber::with_default(subscriber, || {
            for index in 0..8 {
                tracing::info!(index, "rotation event");
            }
        });
        let mut backup = path.as_os_str().to_os_string();
        backup.push(".1");
        let backup = PathBuf::from(backup);
        assert!(backup.is_file(), "rotation must create a .1 backup");
        let current = std::fs::read_to_string(&path).expect("current log readable");
        let rotated = std::fs::read_to_string(&backup).expect("backup readable");
        let total_lines = current.lines().count() + rotated.lines().count();
        assert!(total_lines > 1);
        assert!(
            current
                .lines()
                .all(|line| serde_json::from_str::<Value>(line).is_ok())
        );
        assert!(
            rotated
                .lines()
                .all(|line| serde_json::from_str::<Value>(line).is_ok())
        );
    }

    #[test]
    fn utc_timestamp_formats_epoch_and_known_dates() {
        assert_eq!(
            format::format_utc_time(Duration::from_secs(0)),
            "1970-01-01T00:00:00.000Z"
        );
        assert_eq!(
            format::format_utc_time(Duration::new(1_704_067_200, 123_000_000)),
            "2024-01-01T00:00:00.123Z"
        );
    }
}
