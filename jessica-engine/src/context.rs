//! Per-turn context-window observation.
//!
//! The engine does not ship a tokenizer. Before every provider call it computes
//! a deliberately conservative estimate from the UTF-8 byte length of the
//! messages and tool schemas, compares that estimate with the configured
//! compression trigger, and records the result with `tracing`. After the
//! provider reports usage, the prompt-token count calibrates the estimate used
//! by later calls in the same turn.
//!
//! Task 12.1 is observation only: the wrapper never changes messages, never
//! calls the provider itself, and never emits trace events. When
//! [`ContextConfig::enabled`] is false the wrapper is not installed at all.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
use jessica_core::tool::ToolSchema;
use jessica_core::types::{Message, TokenUsage};

use crate::config::ContextConfig;

/// Conservative per-message overhead for role and delimiter tokens.
const MESSAGE_OVERHEAD_TOKENS: u64 = 4;
/// Conservative per-tool or per-tool-call overhead for framing tokens.
const TOOL_OVERHEAD_TOKENS: u64 = 4;
/// UTF-8 bytes per estimated token.
///
/// Dividing by three overestimates ASCII text relative to the common
/// four-bytes-per-token rule and approximates one token per CJK character.
const BYTES_PER_TOKEN: u64 = 3;
/// Lower bound for the provider-derived calibration factor.
const MIN_CALIBRATION: f64 = 0.25;
/// Upper bound for the provider-derived calibration factor.
const MAX_CALIBRATION: f64 = 4.0;

/// Result of estimating one prospective provider request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ContextObservation {
    /// Uncalibrated estimate.
    pub(crate) raw_estimate: u64,
    /// Estimate after applying the current calibration factor.
    pub(crate) calibrated_estimate: u64,
    /// Calibrated estimate at which compression would trigger.
    pub(crate) trigger_tokens: u64,
    /// Whether the calibrated estimate reached the trigger.
    pub(crate) should_compress: bool,
}

/// Mutable calibration state for one turn.
#[derive(Debug)]
struct BudgetState {
    /// Multiplier applied to the raw estimate.
    calibration: f64,
}

/// Shared context budget for one turn.
#[derive(Debug)]
pub(crate) struct ContextBudget {
    /// Immutable snapshot taken when the turn was assembled.
    config: ContextConfig,
    /// Calibration updated from provider usage.
    state: Mutex<BudgetState>,
}

impl ContextBudget {
    /// Creates a budget from one turn's immutable configuration snapshot.
    pub(crate) fn new(config: ContextConfig) -> Self {
        Self {
            config,
            state: Mutex::new(BudgetState { calibration: 1.0 }),
        }
    }

    /// Returns the configuration snapshot backing this budget.
    pub(crate) fn config(&self) -> &ContextConfig {
        &self.config
    }

    /// Estimates one request and decides whether the configured trigger is
    /// reached.
    pub(crate) fn observe(&self, messages: &[Message], tools: &[ToolSchema]) -> ContextObservation {
        let raw_estimate = estimate_tokens(messages, tools);
        evaluate(&self.config, raw_estimate, self.lock_state().calibration)
    }

    /// Calibrates later estimates from one request's provider usage.
    ///
    /// `raw_estimate` belongs to the request that produced `usage`, so an
    /// overlapping stream cannot pair a report with another request. A zero
    /// prompt count or an empty estimate is ignored: some providers omit usage,
    /// and dividing by an empty request would be meaningless. The observed
    /// ratio is clamped so one anomalous report cannot disable the observation
    /// for the rest of the turn.
    pub(crate) fn calibrate(&self, raw_estimate: u64, usage: &TokenUsage) {
        if usage.prompt_tokens == 0 || raw_estimate == 0 {
            return;
        }
        let observed = usage.prompt_tokens as f64 / raw_estimate as f64;
        let calibration = observed.clamp(MIN_CALIBRATION, MAX_CALIBRATION);
        self.lock_state().calibration = calibration;
        tracing::debug!(
            prompt_tokens = usage.prompt_tokens,
            raw_estimate,
            calibration,
            "calibrated the context estimate from provider usage"
        );
    }

    /// Returns the current calibration factor.
    #[cfg(test)]
    pub(crate) fn calibration(&self) -> f64 {
        self.lock_state().calibration
    }

    /// Locks the calibration state, recovering from a poisoned mutex.
    fn lock_state(&self) -> std::sync::MutexGuard<'_, BudgetState> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// Applies a calibration factor and the compression trigger to a raw estimate.
///
/// The trigger is `ceil((max_context_tokens - reserve_output_tokens) *
/// compression_threshold)`, and the calibrated estimate triggers when it
/// reaches that value. Configuration validation guarantees a non-zero usable
/// window.
fn evaluate(config: &ContextConfig, raw_estimate: u64, calibration: f64) -> ContextObservation {
    let calibrated_estimate = (raw_estimate as f64 * calibration).ceil() as u64;
    let usable_tokens = config
        .max_context_tokens
        .saturating_sub(config.reserve_output_tokens);
    let trigger_tokens = (usable_tokens as f64 * config.compression_threshold).ceil() as u64;
    ContextObservation {
        raw_estimate,
        calibrated_estimate,
        trigger_tokens,
        should_compress: calibrated_estimate >= trigger_tokens,
    }
}

/// Estimates the prompt tokens for one provider request.
///
/// The estimate sums a fixed per-message overhead, the UTF-8 length of message
/// content and tool-call arguments, and the serialized tool schemas. It is
/// intentionally an upper-biased approximation, not a tokenizer.
pub(crate) fn estimate_tokens(messages: &[Message], tools: &[ToolSchema]) -> u64 {
    let message_tokens = messages.iter().fold(0u64, |total, message| {
        let tool_calls = message.tool_calls.iter().fold(0u64, |total, call| {
            total
                .saturating_add(TOOL_OVERHEAD_TOKENS)
                .saturating_add(text_tokens(&call.name))
                .saturating_add(text_tokens(&call.arguments.to_string()))
        });
        let call_id = message.tool_call_id.as_deref().map_or(0, text_tokens);
        total
            .saturating_add(MESSAGE_OVERHEAD_TOKENS)
            .saturating_add(text_tokens(&message.content))
            .saturating_add(tool_calls)
            .saturating_add(call_id)
    });
    let tool_tokens = tools.iter().fold(0u64, |total, tool| {
        total
            .saturating_add(TOOL_OVERHEAD_TOKENS)
            .saturating_add(text_tokens(&tool.to_string()))
    });
    message_tokens.saturating_add(tool_tokens)
}

/// Estimates the tokens in one text fragment from its UTF-8 byte length.
fn text_tokens(text: &str) -> u64 {
    (text.len() as u64).div_ceil(BYTES_PER_TOKEN)
}

/// Provider decorator that observes the context budget and forwards events.
pub(crate) struct ContextBudgetProvider {
    /// Wrapped provider.
    inner: Arc<dyn LlmProvider>,
    /// Shared budget for this turn.
    budget: Arc<ContextBudget>,
}

impl ContextBudgetProvider {
    /// Installs the observer when `config` enables it, otherwise returns the
    /// provider unchanged so the disabled path has no wrapper and no side
    /// effects.
    pub(crate) fn wrap(
        inner: Arc<dyn LlmProvider>,
        config: &ContextConfig,
    ) -> Arc<dyn LlmProvider> {
        if !config.enabled {
            return inner;
        }
        Arc::new(Self {
            inner,
            budget: Arc::new(ContextBudget::new(config.clone())),
        })
    }
}

#[async_trait]
impl LlmProvider for ContextBudgetProvider {
    async fn stream_chat(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let observation = self.budget.observe(messages, tools);
        let config = self.budget.config();
        tracing::debug!(
            messages = messages.len(),
            tools = tools.len(),
            raw_estimate = observation.raw_estimate,
            calibrated_estimate = observation.calibrated_estimate,
            trigger_tokens = observation.trigger_tokens,
            max_context_tokens = config.max_context_tokens,
            reserve_output_tokens = config.reserve_output_tokens,
            compression_threshold = config.compression_threshold,
            should_compress = observation.should_compress,
            "observed the context budget before a provider call"
        );
        if observation.should_compress {
            tracing::warn!(
                calibrated_estimate = observation.calibrated_estimate,
                trigger_tokens = observation.trigger_tokens,
                "context estimate reached the compression threshold; this build only observes"
            );
        }

        let stream = self.inner.stream_chat(messages, tools).await?;
        let budget = Arc::clone(&self.budget);
        let raw_estimate = observation.raw_estimate;
        Ok(stream
            .then(move |event| {
                let budget = Arc::clone(&budget);
                async move {
                    if let LlmEvent::Done { usage: Some(usage) } = &event {
                        budget.calibrate(raw_estimate, usage);
                    }
                    event
                }
            })
            .boxed())
    }
}

#[cfg(test)]
mod tests {
    use jessica_core::types::Role;
    use serde_json::json;

    use super::*;

    fn config() -> ContextConfig {
        ContextConfig {
            enabled: true,
            max_context_tokens: 100,
            reserve_output_tokens: 20,
            compression_threshold: 0.5,
            keep_recent_turns: 1,
            summary_max_tokens: 10,
        }
    }

    fn user_message(content: &str) -> Message {
        Message {
            role: Role::User,
            content: content.to_owned(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    #[test]
    fn the_estimate_counts_message_overhead_and_utf8_bytes() {
        let ascii = estimate_tokens(&[user_message("abc")], &[]);
        assert_eq!(ascii, MESSAGE_OVERHEAD_TOKENS + 1);

        let six_bytes = estimate_tokens(&[user_message("abcdef")], &[]);
        assert_eq!(six_bytes, MESSAGE_OVERHEAD_TOKENS + 2);

        let cjk = estimate_tokens(&[user_message("你好")], &[]);
        assert_eq!(
            cjk, six_bytes,
            "six UTF-8 bytes produce the same conservative estimate in either script"
        );
    }

    #[test]
    fn tool_schemas_and_tool_calls_add_to_the_estimate() {
        let plain = estimate_tokens(&[user_message("read it")], &[]);
        let with_schema = estimate_tokens(
            &[user_message("read it")],
            &[json!({"type": "function", "function": {"name": "read_file"}})],
        );
        assert!(
            with_schema > plain,
            "the tool schema must occupy prompt space"
        );

        let call = Message::assistant_with_tool_calls(
            "",
            vec![jessica_core::types::ToolCall::new(
                "call-1",
                "read_file",
                json!({"path": "src/main.rs"}),
            )],
        );
        let without_call = estimate_tokens(&[Message::assistant("")], &[]);
        let with_call = estimate_tokens(&[call], &[]);
        assert!(
            with_call > without_call,
            "tool-call arguments must occupy prompt space"
        );

        let without_id = estimate_tokens(&[user_message("")], &[]);
        let with_id = estimate_tokens(&[Message::tool("call-1", "")], &[]);
        assert!(
            with_id > without_id,
            "the tool-call correlation id must occupy prompt space"
        );
    }

    #[test]
    fn the_threshold_triggers_at_the_calibrated_boundary() {
        let config = config();
        let below = evaluate(&config, 39, 1.0);
        let at = evaluate(&config, 40, 1.0);

        assert_eq!(below.trigger_tokens, 40);
        assert!(!below.should_compress);
        assert_eq!(at.calibrated_estimate, 40);
        assert!(at.should_compress);
    }

    #[test]
    fn calibration_changes_whether_the_same_raw_estimate_triggers() {
        let config = config();

        assert!(!evaluate(&config, 20, 1.0).should_compress);
        assert!(evaluate(&config, 20, 2.0).should_compress);
    }

    #[test]
    fn provider_usage_calibrates_the_next_estimate() {
        let budget = ContextBudget::new(config());
        let messages = [user_message("abcdef")];
        let first = budget.observe(&messages, &[]);
        assert_eq!(first.raw_estimate, 6);
        assert_eq!(first.calibrated_estimate, 6);
        assert!(!first.should_compress);

        budget.calibrate(first.raw_estimate, &TokenUsage::new(first.raw_estimate, 0));
        assert_eq!(budget.calibration(), 1.0);
        budget.calibrate(
            first.raw_estimate,
            &TokenUsage::new(first.raw_estimate * 2, 0),
        );

        let second = budget.observe(&messages, &[]);
        assert_eq!(second.raw_estimate, first.raw_estimate);
        assert_eq!(second.calibrated_estimate, 12);
        assert!(!second.should_compress);
    }

    #[test]
    fn calibration_is_clamped_and_ignores_empty_observations() {
        let budget = ContextBudget::new(config());
        budget.observe(&[user_message("abcdef")], &[]);

        budget.calibrate(6, &TokenUsage::new(1_000_000, 0));
        assert_eq!(budget.calibration(), MAX_CALIBRATION);

        budget.calibrate(6, &TokenUsage::new(1, 0));
        assert_eq!(budget.calibration(), MIN_CALIBRATION);

        budget.calibrate(6, &TokenUsage::new(6, 0));
        assert_eq!(budget.calibration(), 1.0);
        budget.calibrate(6, &TokenUsage::new(0, 0));
        assert_eq!(
            budget.calibration(),
            1.0,
            "a zero prompt count must not change the calibration"
        );
        budget.calibrate(0, &TokenUsage::new(100, 0));
        assert_eq!(
            budget.calibration(),
            1.0,
            "an empty estimate must not change the calibration"
        );
    }

    struct ForwardingProvider {
        events: Vec<LlmEvent>,
    }

    #[async_trait]
    impl LlmProvider for ForwardingProvider {
        async fn stream_chat(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
        ) -> Result<LlmStream, LlmError> {
            Ok(Box::pin(futures::stream::iter(self.events.clone())))
        }
    }

    #[tokio::test]
    async fn the_wrapper_forwards_every_event_and_calibrates_on_done() {
        let events = vec![
            LlmEvent::TextDelta {
                text: "hello".to_owned(),
            },
            LlmEvent::Done {
                usage: Some(TokenUsage::new(30, 5)),
            },
        ];
        let budget = Arc::new(ContextBudget::new(config()));
        let provider = ContextBudgetProvider {
            inner: Arc::new(ForwardingProvider {
                events: events.clone(),
            }),
            budget: Arc::clone(&budget),
        };
        let mut stream = provider
            .stream_chat(&[user_message("abcdef")], &[])
            .await
            .expect("the wrapped provider must start");
        let mut observed = Vec::new();
        while let Some(event) = stream.next().await {
            observed.push(event);
        }

        assert_eq!(
            observed, events,
            "the wrapper must not alter the event stream"
        );
        assert_eq!(
            budget.calibration(),
            MAX_CALIBRATION,
            "prompt usage larger than the raw estimate is clamped"
        );
    }

    #[tokio::test]
    async fn a_disabled_config_installs_no_wrapper() {
        struct UnusedProvider;

        #[async_trait]
        impl LlmProvider for UnusedProvider {
            async fn stream_chat(
                &self,
                _messages: &[Message],
                _tools: &[ToolSchema],
            ) -> Result<LlmStream, LlmError> {
                Ok(Box::pin(futures::stream::empty()))
            }
        }

        let inner: Arc<dyn LlmProvider> = Arc::new(UnusedProvider);
        let disabled = ContextConfig::default();
        let wrapped = ContextBudgetProvider::wrap(Arc::clone(&inner), &disabled);
        assert!(
            Arc::ptr_eq(&inner, &wrapped),
            "disabled observation must return the original provider"
        );

        let wrapped = ContextBudgetProvider::wrap(Arc::clone(&inner), &config());
        assert!(
            !Arc::ptr_eq(&inner, &wrapped),
            "enabled observation must install a wrapper"
        );
    }
}
