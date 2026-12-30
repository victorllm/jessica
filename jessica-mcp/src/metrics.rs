//! MCP session and tool-call metric handles.

use std::time::Instant;

use jessica_observability::metrics::{Counter, Histogram, MetricsRegistry};

/// Metric handles for MCP server startup and tool invocation.
#[derive(Debug, Clone, Default)]
pub struct McpMetrics {
    /// Server startup attempts.
    starts: Counter,
    /// Startup attempts that returned an error.
    start_failures: Counter,
    /// MCP `tools/call` invocations.
    tool_calls: Counter,
    /// MCP `tools/call` invocations that returned an error.
    tool_errors: Counter,
    /// End-to-end MCP tool-call duration.
    tool_duration: Histogram,
}

impl McpMetrics {
    /// Creates metric handles registered in `registry`.
    pub fn from_registry(registry: &MetricsRegistry) -> Self {
        Self {
            starts: registry.counter("jessica_mcp_starts_total", &[]),
            start_failures: registry.counter("jessica_mcp_start_failures_total", &[]),
            tool_calls: registry.counter("jessica_mcp_tool_calls_total", &[]),
            tool_errors: registry.counter("jessica_mcp_tool_call_errors_total", &[]),
            tool_duration: registry.histogram("jessica_mcp_tool_call_duration_ms", &[]),
        }
    }

    pub(crate) fn start(&self) {
        self.starts.increment();
    }

    pub(crate) fn start_failure(&self) {
        self.start_failures.increment();
    }

    pub(crate) fn tool_call(&self, started: Instant, is_error: bool) {
        self.tool_calls.increment();
        if is_error {
            self.tool_errors.increment();
        }
        self.tool_duration.observe_duration(started.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jessica_observability::metrics::MetricsRegistry;

    #[test]
    fn tool_call_metrics_record_count_errors_and_duration() {
        let registry = MetricsRegistry::new();
        let metrics = McpMetrics::from_registry(&registry);
        metrics.tool_call(Instant::now(), true);
        let snapshot = registry.snapshot();
        let find = |name: &str| {
            snapshot
                .metrics
                .iter()
                .find(|metric| metric.name == name)
                .unwrap_or_else(|| panic!("missing `{name}` in {snapshot:?}"))
        };
        assert_eq!(find("jessica_mcp_tool_calls_total").counter, Some(1));
        assert_eq!(find("jessica_mcp_tool_call_errors_total").counter, Some(1));
        assert_eq!(
            find("jessica_mcp_tool_call_duration_ms")
                .histogram
                .as_ref()
                .expect("duration histogram")
                .count,
            1
        );
    }
}
