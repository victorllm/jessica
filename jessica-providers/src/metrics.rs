//! Provider metric handles shared by the reliability wrapper and app adapter.

use std::time::Duration;

use jessica_observability::metrics::{Counter, Histogram, MetricsRegistry};

/// Metric handles for provider requests and retries.
///
/// A default value is a no-op. The handles are atomics and are safe to clone
/// across concurrent provider calls.
#[derive(Debug, Clone, Default)]
pub struct ProviderMetrics {
    /// Logical provider requests.
    requests: Counter,
    /// Retry attempts scheduled for a logical request.
    retries: Counter,
    /// Logical requests that ended in failure.
    failures: Counter,
    /// End-to-end request duration.
    duration: Histogram,
}

impl ProviderMetrics {
    /// Creates metric handles registered in `registry`.
    pub fn from_registry(registry: &MetricsRegistry) -> Self {
        Self {
            requests: registry.counter("jessica_provider_requests_total", &[]),
            retries: registry.counter("jessica_provider_retries_total", &[]),
            failures: registry.counter("jessica_provider_failures_total", &[]),
            duration: registry.histogram("jessica_provider_request_duration_ms", &[]),
        }
    }

    /// Records the start of one logical request.
    pub fn request_started(&self) {
        self.requests.increment();
    }

    /// Records one scheduled retry attempt.
    pub fn retry(&self) {
        self.retries.increment();
    }

    /// Records one logical request failure.
    pub fn failure(&self) {
        self.failures.increment();
    }

    /// Records the end-to-end duration of one logical request.
    pub fn finished(&self, elapsed: Duration) {
        self.duration.observe_duration(elapsed);
    }
}
