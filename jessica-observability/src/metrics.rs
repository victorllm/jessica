//! Lock-free metric handles and deterministic snapshot export.
//!
//! A [`MetricsRegistry`] is a cheap, cloneable handle owned by a composition
//! root. Components register typed [`Counter`], [`Gauge`], and [`Histogram`]
//! handles once and update them through atomics on the hot path. Snapshots are
//! sorted by metric name and labels so repeated exports are byte-stable.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use thiserror::Error;

/// Current snapshot schema version.
pub const METRICS_SCHEMA_VERSION: u32 = 1;

/// Default millisecond buckets for duration histograms.
pub const DEFAULT_HISTOGRAM_BUCKETS_MS: &[u64] = &[
    1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000, 60_000,
];

/// Maximum byte length of a metric name.
pub const MAX_METRIC_NAME_BYTES: usize = 128;

/// Maximum number of labels attached to one metric series.
pub const MAX_LABELS: usize = 8;

/// Maximum byte length of a label key.
pub const MAX_LABEL_KEY_BYTES: usize = 64;

/// Maximum byte length of a label value.
pub const MAX_LABEL_VALUE_BYTES: usize = 64;

/// Neutral metrics export settings mapped by a composition root.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricsSettings {
    /// Optional periodic file export configuration.
    pub export: Option<MetricsFileExport>,
}

/// Neutral configuration for periodic JSON snapshot export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsFileExport {
    /// Destination path, already resolved by the composition root.
    pub path: PathBuf,
    /// Delay between periodic snapshots.
    pub interval: Duration,
}

/// Kind of a registered metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricKind {
    /// Monotonic counter.
    Counter,
    /// Point-in-time integer value.
    Gauge,
    /// Fixed-bucket millisecond histogram.
    Histogram,
}

/// Errors returned by fallible metric registration.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum MetricsError {
    /// The metric name violates the naming rules.
    #[error(
        "invalid metric name `{0}`: use lowercase ASCII letters, digits, and underscores (max 128 bytes)"
    )]
    InvalidName(String),
    /// The metric has more labels than the registry accepts.
    #[error("metric `{name}` has {count} labels; at most {max} are allowed")]
    TooManyLabels {
        /// Metric name.
        name: String,
        /// Supplied label count.
        count: usize,
        /// Maximum accepted label count.
        max: usize,
    },
    /// A label key is empty or contains forbidden characters.
    #[error("invalid label key `{key}` for metric `{name}`")]
    InvalidLabelKey {
        /// Metric name.
        name: String,
        /// Invalid label key.
        key: String,
    },
    /// A label key or value exceeds the byte limit.
    #[error("label `{key}` for metric `{name}` exceeds {max} bytes")]
    LabelTooLong {
        /// Metric name.
        name: String,
        /// Label key.
        key: String,
        /// Maximum byte length.
        max: usize,
    },
    /// The same label key was supplied more than once.
    #[error("metric `{name}` declares duplicate label `{key}`")]
    DuplicateLabel {
        /// Metric name.
        name: String,
        /// Duplicated label key.
        key: String,
    },
    /// The same name and labels were already registered with another kind.
    #[error("metric `{name}` is already registered as {existing:?}")]
    KindConflict {
        /// Metric name.
        name: String,
        /// Existing metric kind.
        existing: MetricKind,
    },
}

/// One sorted metric series in a snapshot.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MetricSnapshot {
    /// Metric name.
    pub name: String,
    /// Metric kind.
    pub kind: MetricKind,
    /// Sorted labels for this series.
    pub labels: BTreeMap<String, String>,
    /// Counter value when `kind` is `counter`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub counter: Option<u64>,
    /// Gauge value when `kind` is `gauge`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gauge: Option<i64>,
    /// Histogram value when `kind` is `histogram`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<HistogramSnapshot>,
}

/// One cumulative histogram bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HistogramBucket {
    /// Inclusive upper bound in milliseconds.
    pub le_ms: u64,
    /// Number of observations at or below this bound.
    pub count: u64,
}

/// Histogram snapshot with total count, sum, and finite buckets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HistogramSnapshot {
    /// Total number of observations, including values above the last bucket.
    pub count: u64,
    /// Sum of all observed millisecond values.
    pub sum_ms: u64,
    /// Cumulative buckets for the finite upper bounds.
    pub buckets: Vec<HistogramBucket>,
}

/// Deterministic point-in-time snapshot of a registry.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MetricsSnapshot {
    /// Snapshot schema version.
    pub schema_version: u32,
    /// Metric series sorted by name and labels.
    pub metrics: Vec<MetricSnapshot>,
}

impl MetricsSnapshot {
    /// Serializes the snapshot as compact JSON.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serializes the snapshot as pretty-printed JSON.
    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Cloneable registry of typed metric handles.
#[derive(Debug, Clone, Default)]
pub struct MetricsRegistry {
    inner: Arc<RegistryInner>,
}

#[derive(Debug, Default)]
struct RegistryInner {
    metrics: Mutex<BTreeMap<MetricKey, RegisteredMetric>>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricKey {
    name: String,
    labels: BTreeMap<String, String>,
}

impl MetricKey {
    fn new(name: &str, labels: &[(&str, &str)]) -> Result<Self, MetricsError> {
        validate_metric_name(name)?;
        if labels.len() > MAX_LABELS {
            return Err(MetricsError::TooManyLabels {
                name: name.to_owned(),
                count: labels.len(),
                max: MAX_LABELS,
            });
        }
        let mut normalized = BTreeMap::new();
        for (key, value) in labels {
            validate_label_key(name, key)?;
            if key.len() > MAX_LABEL_KEY_BYTES {
                return Err(MetricsError::LabelTooLong {
                    name: name.to_owned(),
                    key: (*key).to_owned(),
                    max: MAX_LABEL_KEY_BYTES,
                });
            }
            if value.len() > MAX_LABEL_VALUE_BYTES {
                return Err(MetricsError::LabelTooLong {
                    name: name.to_owned(),
                    key: (*key).to_owned(),
                    max: MAX_LABEL_VALUE_BYTES,
                });
            }
            if value.chars().any(char::is_control) {
                return Err(MetricsError::LabelTooLong {
                    name: name.to_owned(),
                    key: (*key).to_owned(),
                    max: MAX_LABEL_VALUE_BYTES,
                });
            }
            if normalized
                .insert((*key).to_owned(), (*value).to_owned())
                .is_some()
            {
                return Err(MetricsError::DuplicateLabel {
                    name: name.to_owned(),
                    key: (*key).to_owned(),
                });
            }
        }
        Ok(Self {
            name: name.to_owned(),
            labels: normalized,
        })
    }
}

#[derive(Debug, Clone)]
enum RegisteredMetric {
    Counter(Arc<AtomicU64>),
    Gauge(Arc<AtomicI64>),
    Histogram(Arc<HistogramInner>),
}

impl RegisteredMetric {
    fn kind(&self) -> MetricKind {
        match self {
            Self::Counter(_) => MetricKind::Counter,
            Self::Gauge(_) => MetricKind::Gauge,
            Self::Histogram(_) => MetricKind::Histogram,
        }
    }
}

#[derive(Debug)]
struct HistogramInner {
    buckets: Box<[AtomicU64]>,
    count: AtomicU64,
    sum_ms: AtomicU64,
}

impl HistogramInner {
    fn new() -> Self {
        let buckets = (0..=DEFAULT_HISTOGRAM_BUCKETS_MS.len())
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            buckets,
            count: AtomicU64::new(0),
            sum_ms: AtomicU64::new(0),
        }
    }

    fn observe(&self, millis: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_ms.fetch_add(millis, Ordering::Relaxed);
        let index = DEFAULT_HISTOGRAM_BUCKETS_MS.partition_point(|bound| *bound < millis);
        self.buckets[index].fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> HistogramSnapshot {
        let mut cumulative = 0_u64;
        let mut buckets = Vec::with_capacity(DEFAULT_HISTOGRAM_BUCKETS_MS.len());
        for (index, bound) in DEFAULT_HISTOGRAM_BUCKETS_MS.iter().enumerate() {
            cumulative = cumulative.saturating_add(self.buckets[index].load(Ordering::Relaxed));
            buckets.push(HistogramBucket {
                le_ms: *bound,
                count: cumulative,
            });
        }
        HistogramSnapshot {
            count: self.count.load(Ordering::Relaxed),
            sum_ms: self.sum_ms.load(Ordering::Relaxed),
            buckets,
        }
    }
}

impl MetricsRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a counter, returning a no-op handle if the definition is invalid.
    ///
    /// Use [`Self::try_counter`] when the caller needs the validation error.
    pub fn counter(&self, name: &str, labels: &[(&str, &str)]) -> Counter {
        self.try_counter(name, labels)
            .unwrap_or_else(|_| Counter::noop())
    }

    /// Registers a counter or returns a validation error.
    pub fn try_counter(
        &self,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Counter, MetricsError> {
        let key = MetricKey::new(name, labels)?;
        let mut metrics = self.lock_metrics();
        if let Some(existing) = metrics.get(&key) {
            return match existing {
                RegisteredMetric::Counter(cell) => Ok(Counter {
                    cell: Some(Arc::clone(cell)),
                }),
                other => Err(MetricsError::KindConflict {
                    name: name.to_owned(),
                    existing: other.kind(),
                }),
            };
        }
        let cell = Arc::new(AtomicU64::new(0));
        metrics.insert(key, RegisteredMetric::Counter(Arc::clone(&cell)));
        Ok(Counter { cell: Some(cell) })
    }

    /// Registers a gauge, returning a no-op handle if the definition is invalid.
    pub fn gauge(&self, name: &str, labels: &[(&str, &str)]) -> Gauge {
        self.try_gauge(name, labels)
            .unwrap_or_else(|_| Gauge::noop())
    }

    /// Registers a gauge or returns a validation error.
    pub fn try_gauge(&self, name: &str, labels: &[(&str, &str)]) -> Result<Gauge, MetricsError> {
        let key = MetricKey::new(name, labels)?;
        let mut metrics = self.lock_metrics();
        if let Some(existing) = metrics.get(&key) {
            return match existing {
                RegisteredMetric::Gauge(cell) => Ok(Gauge {
                    cell: Some(Arc::clone(cell)),
                }),
                other => Err(MetricsError::KindConflict {
                    name: name.to_owned(),
                    existing: other.kind(),
                }),
            };
        }
        let cell = Arc::new(AtomicI64::new(0));
        metrics.insert(key, RegisteredMetric::Gauge(Arc::clone(&cell)));
        Ok(Gauge { cell: Some(cell) })
    }

    /// Registers a duration histogram, returning a no-op handle if invalid.
    pub fn histogram(&self, name: &str, labels: &[(&str, &str)]) -> Histogram {
        self.try_histogram(name, labels)
            .unwrap_or_else(|_| Histogram::noop())
    }

    /// Registers a duration histogram or returns a validation error.
    pub fn try_histogram(
        &self,
        name: &str,
        labels: &[(&str, &str)],
    ) -> Result<Histogram, MetricsError> {
        let key = MetricKey::new(name, labels)?;
        let mut metrics = self.lock_metrics();
        if let Some(existing) = metrics.get(&key) {
            return match existing {
                RegisteredMetric::Histogram(inner) => Ok(Histogram {
                    inner: Some(Arc::clone(inner)),
                }),
                other => Err(MetricsError::KindConflict {
                    name: name.to_owned(),
                    existing: other.kind(),
                }),
            };
        }
        let inner = Arc::new(HistogramInner::new());
        metrics.insert(key, RegisteredMetric::Histogram(Arc::clone(&inner)));
        Ok(Histogram { inner: Some(inner) })
    }

    /// Returns the number of registered metric series.
    pub fn series_count(&self) -> usize {
        self.lock_metrics().len()
    }

    /// Takes a deterministic snapshot of every registered series.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let metrics = self.lock_metrics();
        let mut series = Vec::with_capacity(metrics.len());
        for (key, metric) in metrics.iter() {
            let base = MetricSnapshot {
                name: key.name.clone(),
                kind: metric.kind(),
                labels: key.labels.clone(),
                counter: None,
                gauge: None,
                histogram: None,
            };
            series.push(match metric {
                RegisteredMetric::Counter(cell) => MetricSnapshot {
                    counter: Some(cell.load(Ordering::Relaxed)),
                    ..base
                },
                RegisteredMetric::Gauge(cell) => MetricSnapshot {
                    gauge: Some(cell.load(Ordering::Relaxed)),
                    ..base
                },
                RegisteredMetric::Histogram(inner) => MetricSnapshot {
                    histogram: Some(inner.snapshot()),
                    ..base
                },
            });
        }
        MetricsSnapshot {
            schema_version: METRICS_SCHEMA_VERSION,
            metrics: series,
        }
    }

    fn lock_metrics(&self) -> std::sync::MutexGuard<'_, BTreeMap<MetricKey, RegisteredMetric>> {
        self.inner
            .metrics
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Monotonic counter handle.
#[derive(Debug, Clone, Default)]
pub struct Counter {
    cell: Option<Arc<AtomicU64>>,
}

impl Counter {
    /// Creates a no-op counter that is not attached to a registry.
    pub fn noop() -> Self {
        Self::default()
    }

    /// Increments the counter by one.
    pub fn increment(&self) {
        if let Some(cell) = &self.cell {
            cell.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Adds `value` to the counter.
    pub fn add(&self, value: u64) {
        if let Some(cell) = &self.cell {
            cell.fetch_add(value, Ordering::Relaxed);
        }
    }

    /// Returns the current value.
    pub fn value(&self) -> u64 {
        self.cell
            .as_ref()
            .map_or(0, |cell| cell.load(Ordering::Relaxed))
    }
}

/// Integer gauge handle.
#[derive(Debug, Clone, Default)]
pub struct Gauge {
    cell: Option<Arc<AtomicI64>>,
}

impl Gauge {
    /// Creates a no-op gauge that is not attached to a registry.
    pub fn noop() -> Self {
        Self::default()
    }

    /// Sets the gauge to `value`.
    pub fn set(&self, value: i64) {
        if let Some(cell) = &self.cell {
            cell.store(value, Ordering::Relaxed);
        }
    }

    /// Increments the gauge by one.
    pub fn increment(&self) {
        if let Some(cell) = &self.cell {
            cell.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Decrements the gauge by one.
    pub fn decrement(&self) {
        if let Some(cell) = &self.cell {
            cell.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Sets the gauge to the maximum of its current value and `value`.
    pub fn set_max(&self, value: i64) {
        if let Some(cell) = &self.cell {
            cell.fetch_max(value, Ordering::Relaxed);
        }
    }

    /// Returns the current value.
    pub fn value(&self) -> i64 {
        self.cell
            .as_ref()
            .map_or(0, |cell| cell.load(Ordering::Relaxed))
    }
}

/// Fixed-bucket millisecond duration histogram handle.
#[derive(Debug, Clone, Default)]
pub struct Histogram {
    inner: Option<Arc<HistogramInner>>,
}

impl Histogram {
    /// Creates a no-op histogram that is not attached to a registry.
    pub fn noop() -> Self {
        Self::default()
    }

    /// Records one observation in milliseconds.
    pub fn observe_ms(&self, millis: u64) {
        if let Some(inner) = &self.inner {
            inner.observe(millis);
        }
    }

    /// Records one duration, saturating at `u64::MAX` milliseconds.
    pub fn observe_duration(&self, duration: Duration) {
        let millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        self.observe_ms(millis);
    }

    /// Returns the total number of observations.
    pub fn count(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |inner| inner.count.load(Ordering::Relaxed))
    }

    /// Returns the sum of observed milliseconds.
    pub fn sum_ms(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |inner| inner.sum_ms.load(Ordering::Relaxed))
    }
}

fn validate_metric_name(name: &str) -> Result<(), MetricsError> {
    let valid = !name.is_empty()
        && name.len() <= MAX_METRIC_NAME_BYTES
        && name
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
    if valid {
        Ok(())
    } else {
        Err(MetricsError::InvalidName(name.to_owned()))
    }
}

fn validate_label_key(metric: &str, key: &str) -> Result<(), MetricsError> {
    let valid = !key.is_empty()
        && key
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte == b'_')
        && key
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
    if valid {
        Ok(())
    } else {
        Err(MetricsError::InvalidLabelKey {
            name: metric.to_owned(),
            key: key.to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn snapshot_is_deterministic_and_sorted() {
        let registry = MetricsRegistry::new();
        let counter = registry.counter(
            "jessica_test_requests_total",
            &[("outcome", "ok"), ("tool", "bash")],
        );
        let gauge = registry.gauge("jessica_test_queue_depth", &[]);
        let histogram = registry.histogram("jessica_test_duration_ms", &[]);
        let other = registry.counter("jessica_test_errors_total", &[("kind", "none")]);
        counter.add(2);
        gauge.set(7);
        other.increment();
        histogram.observe_ms(50);
        histogram.observe_ms(80_000);

        let first = registry.snapshot();
        let second = registry.snapshot();
        assert_eq!(first, second);
        assert_eq!(first.schema_version, METRICS_SCHEMA_VERSION);
        assert_eq!(first.metrics.len(), 4);
        let names: Vec<&str> = first.metrics.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "jessica_test_duration_ms",
                "jessica_test_errors_total",
                "jessica_test_queue_depth",
                "jessica_test_requests_total",
            ]
        );
        assert_eq!(
            first.to_json().expect("json"),
            second.to_json().expect("json")
        );
        assert_eq!(
            first.metrics[3].labels.get("outcome").map(String::as_str),
            Some("ok")
        );
        assert_eq!(first.metrics[3].counter, Some(2));
        assert_eq!(first.metrics[2].gauge, Some(7));
        let histogram = first.metrics[0].histogram.as_ref().expect("histogram");
        assert_eq!(histogram.count, 2);
        assert_eq!(histogram.sum_ms, 80_050);
        let bucket_50 = histogram
            .buckets
            .iter()
            .find(|bucket| bucket.le_ms == 50)
            .expect("50ms bucket");
        assert_eq!(bucket_50.count, 1);
    }

    #[test]
    fn invalid_names_labels_and_cardinality_are_rejected() {
        let registry = MetricsRegistry::new();
        assert!(matches!(
            registry.try_counter("BadName", &[]),
            Err(MetricsError::InvalidName(_))
        ));
        let too_many = vec![("k", "v"); MAX_LABELS + 1];
        assert!(matches!(
            registry.try_counter("jessica_many_total", &too_many),
            Err(MetricsError::TooManyLabels { .. })
        ));
        let long_value = "x".repeat(MAX_LABEL_VALUE_BYTES + 1);
        assert!(matches!(
            registry.try_counter("jessica_long_total", &[("tool", &long_value)]),
            Err(MetricsError::LabelTooLong { .. })
        ));
        assert!(matches!(
            registry.try_counter("jessica_duplicate_total", &[("tool", "a"), ("tool", "b")]),
            Err(MetricsError::DuplicateLabel { .. })
        ));
        let _noop = registry.counter("InvalidName", &[]);
        assert_eq!(registry.series_count(), 0);
    }

    #[test]
    fn conflicting_metric_kinds_are_rejected() {
        let registry = MetricsRegistry::new();
        let _counter = registry
            .try_counter("jessica_conflict", &[])
            .expect("counter");
        assert!(matches!(
            registry.try_gauge("jessica_conflict", &[]),
            Err(MetricsError::KindConflict {
                existing: MetricKind::Counter,
                ..
            })
        ));
    }

    #[test]
    fn concurrent_updates_are_lossless() {
        let registry = MetricsRegistry::new();
        let counter = registry.counter("jessica_concurrent_total", &[]);
        let histogram = registry.histogram("jessica_concurrent_duration_ms", &[]);
        let gauge = registry.gauge("jessica_concurrent_max", &[]);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let counter = counter.clone();
            let histogram = histogram.clone();
            let gauge = gauge.clone();
            handles.push(thread::spawn(move || {
                for _ in 0..10_000 {
                    counter.increment();
                    histogram.observe_ms(10);
                    gauge.set_max(5);
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker must finish");
        }
        let snapshot = registry.snapshot();
        let counter_snapshot = snapshot
            .metrics
            .iter()
            .find(|metric| metric.name == "jessica_concurrent_total")
            .expect("counter snapshot");
        assert_eq!(counter_snapshot.counter, Some(80_000));
        let histogram_snapshot = snapshot
            .metrics
            .iter()
            .find(|metric| metric.name == "jessica_concurrent_duration_ms")
            .expect("histogram snapshot")
            .histogram
            .as_ref()
            .expect("histogram");
        assert_eq!(histogram_snapshot.count, 80_000);
        assert_eq!(histogram_snapshot.sum_ms, 800_000);
        let gauge_snapshot = snapshot
            .metrics
            .iter()
            .find(|metric| metric.name == "jessica_concurrent_max")
            .expect("gauge snapshot");
        assert_eq!(gauge_snapshot.gauge, Some(5));
    }

    #[test]
    fn hot_path_updates_do_not_register_new_series() {
        let registry = MetricsRegistry::new();
        let counter = registry.counter("jessica_hot_path_total", &[]);
        let gauge = registry.gauge("jessica_hot_path_depth", &[]);
        let histogram = registry.histogram("jessica_hot_path_duration_ms", &[]);
        let series = registry.series_count();
        for _ in 0..100_000 {
            counter.increment();
            gauge.set(1);
            histogram.observe_ms(1);
        }
        assert_eq!(registry.series_count(), series);
        assert_eq!(counter.value(), 100_000);
        assert_eq!(histogram.count(), 100_000);
    }

    #[test]
    fn histogram_buckets_are_cumulative_and_overflow_is_counted() {
        let registry = MetricsRegistry::new();
        let histogram = registry.histogram("jessica_bucket_test_ms", &[]);
        histogram.observe_ms(3);
        histogram.observe_ms(50);
        histogram.observe_ms(70_000);
        let snapshot = registry.snapshot();
        let histogram = snapshot.metrics[0]
            .histogram
            .as_ref()
            .expect("histogram snapshot");
        assert_eq!(histogram.count, 3);
        assert_eq!(histogram.sum_ms, 70_053);
        assert_eq!(histogram.buckets[0].le_ms, 1);
        assert_eq!(histogram.buckets[0].count, 0);
        let bucket_5 = histogram
            .buckets
            .iter()
            .find(|bucket| bucket.le_ms == 5)
            .expect("5ms bucket");
        assert_eq!(bucket_5.count, 1);
        let bucket_50 = histogram
            .buckets
            .iter()
            .find(|bucket| bucket.le_ms == 50)
            .expect("50ms bucket");
        assert_eq!(bucket_50.count, 2);
        let last = histogram.buckets.last().expect("last finite bucket");
        assert_eq!(last.le_ms, 60_000);
        assert_eq!(
            last.count, 2,
            "the 70s observation belongs in the overflow bucket"
        );
    }
}
