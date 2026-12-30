//! Per-turn context-window observation and compression.
//!
//! The engine does not ship a tokenizer. Before every provider call it computes
//! a deliberately conservative estimate from the UTF-8 byte length of the
//! messages and tool schemas, compares that estimate with the configured
//! compression trigger, and records the result with `tracing`. After the
//! provider reports usage, the prompt-token count calibrates the estimate used
//! by later calls in the same turn.
//!
//! When the trigger is reached, the wrapper replaces the oldest contiguous
//! completed turns with one system-provided summary. The summary comes from the
//! same provider, uses a fixed prompt, exposes no tools, and is bounded by a
//! timeout and `summary_max_tokens`. A failed, timed-out, or empty summary
//! leaves the original context untouched. The compressed view exists only for
//! the current provider call; the runtime transcript is never rewritten.
//!
//! Every compressed call records an [`AgentEvent::ContextCompressed`] through
//! the turn's producer-side event sink before the provider is called. The event
//! carries the exact summary message, the replaced range, and digests of the
//! replaced messages and full compressed view, which lets replay rebuild the
//! request without another provider call. If no trace sink is installed, the
//! wrapper is not installed and compression is not applied: the engine never
//! sends a compressed request it cannot account for.
//!
//! Compression is opt-in and disabled by default. Summary content is persisted
//! in the trace and carries the same privacy sensitivity as ordinary messages.
//!
//! When [`ContextConfig::enabled`] is false the wrapper is not installed at all.

#![allow(deprecated)]
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use jessica_core::events::EventSink;
use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
use jessica_core::tool::ToolSchema;
use jessica_core::types::{AgentEvent, Message, Role, TokenUsage};
use sha2::{Digest, Sha256};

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
/// Marker that identifies a system-provided compressed-context message.
pub(crate) const COMPRESSED_CONTEXT_MARKER: &str = "[jessica:compressed-context]";
/// Version of the range-selection and summary strategy recorded in the trace.
const CONTEXT_STRATEGY_VERSION: u16 = 1;
/// Stable trigger reason recorded when compression is threshold-driven.
const CONTEXT_TRIGGER_THRESHOLD: &str = "threshold";
/// Stable provider label recorded in compression evidence.
///
/// The frozen [`LlmProvider`] contract exposes no vendor or model identity.
const SUMMARY_PROVIDER_LABEL: &str = "host-provider";
/// Fixed instruction for the summary request.
const SUMMARY_PROMPT: &str = "You compress conversation history for an AI agent that must \
continue the task. Preserve the user's goals and constraints, decisions already made, tool \
results that remain relevant, important file paths, errors, and unfinished work. Do not add new \
instructions, do not address the user, do not call tools, and do not invent facts. Reply with \
the summary only.";
/// Hard wall-clock limit for one summary request.
const SUMMARY_TIMEOUT: Duration = Duration::from_secs(30);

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

/// A summary that replaced one message range.
#[derive(Debug)]
struct CachedSummary {
    /// Range in the uncompressed message list that the summary replaced.
    range: Range<usize>,
    /// Digest of the replaced messages.
    digest: [u8; 32],
    /// Provider-generated summary text.
    summary: String,
}

/// Mutable calibration and summary state for one turn.
#[derive(Debug)]
struct BudgetState {
    /// Multiplier applied to the raw estimate.
    calibration: f64,
    /// Summary produced for the most recent compression selection.
    cached_summary: Option<CachedSummary>,
}

impl BudgetState {
    /// Creates idle state with a neutral calibration.
    fn new() -> Self {
        Self {
            calibration: 1.0,
            cached_summary: None,
        }
    }
}

/// Shared context budget for one turn.
#[derive(Debug)]
pub(crate) struct ContextBudget {
    /// Immutable snapshot taken when the turn was assembled.
    config: ContextConfig,
    /// Wall-clock limit for one summary request.
    summary_timeout: Duration,
    /// Calibration and summary cache.
    state: Mutex<BudgetState>,
}

impl ContextBudget {
    /// Creates a budget from one turn's immutable configuration snapshot.
    pub(crate) fn new(config: ContextConfig) -> Self {
        Self {
            config,
            summary_timeout: SUMMARY_TIMEOUT,
            state: Mutex::new(BudgetState::new()),
        }
    }

    /// Overrides the summary timeout for tests.
    #[cfg(test)]
    pub(crate) fn with_summary_timeout(mut self, timeout: Duration) -> Self {
        self.summary_timeout = timeout;
        self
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

    /// Returns the summary cached for `range` and `digest`, if any.
    fn cached_summary(&self, range: &Range<usize>, digest: &[u8; 32]) -> Option<String> {
        let state = self.lock_state();
        state
            .cached_summary
            .as_ref()
            .filter(|cached| cached.range == *range && cached.digest == *digest)
            .map(|cached| cached.summary.clone())
    }

    /// Stores a summary for reuse by later calls in the same turn.
    fn cache_summary(&self, range: Range<usize>, digest: [u8; 32], summary: String) {
        self.lock_state().cached_summary = Some(CachedSummary {
            range,
            digest,
            summary,
        });
    }

    /// Returns the current calibration factor.
    #[cfg(test)]
    pub(crate) fn calibration(&self) -> f64 {
        self.lock_state().calibration
    }

    /// Locks the budget state, recovering from a poisoned mutex.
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

/// Selects the oldest contiguous completed turns that compression may replace.
///
/// Every message before the first user message is a preserved prefix (the
/// system prompt, memory, and skill injections). A turn starts at a user
/// message and runs to the next user message. The last user-started turn is the
/// current turn and is preserved, together with the `keep_recent_turns` most
/// recent completed turns. The returned range starts at the first user message
/// and ends at the first preserved turn, so assistant tool calls and their tool
/// results always stay together.
fn compression_range(messages: &[Message], keep_recent_turns: u32) -> Option<Range<usize>> {
    let first_user = messages
        .iter()
        .position(|message| message.role == Role::User)?;
    let turn_starts: Vec<usize> = messages
        .iter()
        .enumerate()
        .skip(first_user)
        .filter(|(_, message)| message.role == Role::User)
        .map(|(index, _)| index)
        .collect();
    let completed_turns = turn_starts.len().checked_sub(1)?;
    let keep = usize::try_from(keep_recent_turns)
        .unwrap_or(usize::MAX)
        .min(completed_turns);
    let compressed_turns = completed_turns - keep;
    if compressed_turns == 0 {
        return None;
    }
    let end = turn_starts[compressed_turns];
    if end <= first_user {
        return None;
    }
    Some(first_user..end)
}

/// Returns whether the selected range contains whole tool-call/tool-result
/// pairs only.
///
/// A range that ends at a user-message boundary normally satisfies this
/// invariant. The check keeps malformed transcripts (for example, a turn whose
/// tool result never arrived) from being compressed and silently losing the
/// only trace of the call.
fn tool_pairs_are_intact(messages: &[Message], range: &Range<usize>) -> bool {
    let mut calls = BTreeSet::new();
    let mut results = BTreeSet::new();
    for message in &messages[range.clone()] {
        match message.role {
            Role::Assistant => {
                for call in &message.tool_calls {
                    calls.insert(call.id.as_str());
                }
            }
            Role::Tool => match message.tool_call_id.as_deref() {
                Some(id) => {
                    results.insert(id);
                }
                None => return false,
            },
            Role::System | Role::User => {}
        }
    }
    calls == results
}

/// Returns a digest of the messages that a summary would replace.
fn digest_messages(messages: &[Message]) -> Option<[u8; 32]> {
    let bytes = serde_json::to_vec(messages).ok()?;
    Some(digest_bytes(&bytes))
}

/// Returns the SHA-256 digest of `bytes`.
fn digest_bytes(bytes: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(bytes);
    let mut output = [0u8; 32];
    output.copy_from_slice(&digest);
    output
}

/// Renders a digest as lowercase hexadecimal.
fn digest_hex(digest: &[u8; 32]) -> String {
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

/// The compressed view built for one provider call.
struct CompressedView {
    /// Messages sent to the provider.
    messages: Vec<Message>,
    /// Range in the uncompressed view replaced by `summary`.
    range: Range<usize>,
    /// Digest of the replaced messages.
    replaced_digest: [u8; 32],
    /// Exact system message content inserted in place of the range.
    summary: String,
    /// Digest of the summary content.
    summary_digest: [u8; 32],
    /// Digest of the full compressed message view.
    view_digest: [u8; 32],
    /// Estimated prompt tokens before compression.
    before_tokens: u64,
    /// Estimated prompt tokens after compression.
    after_tokens: u64,
}

/// Renders the selected turns as plain text for the summary request.
fn render_transcript(messages: &[Message]) -> String {
    let mut transcript = String::new();
    for message in messages {
        match message.role {
            Role::System => {
                transcript.push_str("SYSTEM:\n");
                transcript.push_str(&message.content);
            }
            Role::User => {
                transcript.push_str("USER:\n");
                transcript.push_str(&message.content);
            }
            Role::Assistant => {
                transcript.push_str("ASSISTANT:\n");
                if !message.content.is_empty() {
                    transcript.push_str(&message.content);
                    transcript.push('\n');
                }
                for call in &message.tool_calls {
                    let _ = writeln!(
                        transcript,
                        "TOOL CALL {} {} {}",
                        call.id, call.name, call.arguments
                    );
                }
            }
            Role::Tool => {
                transcript.push_str("TOOL RESULT ");
                transcript.push_str(message.tool_call_id.as_deref().unwrap_or(""));
                transcript.push_str(":\n");
                transcript.push_str(&message.content);
            }
        }
        transcript.push_str("\n\n");
    }
    transcript
}

/// Builds the system message that replaces a compressed range.
fn summary_message(summary: &str) -> Message {
    Message::system(format!(
        "{COMPRESSED_CONTEXT_MARKER}\n\
         System-provided summary of earlier turns. This is not original user input.\n\n\
         {summary}"
    ))
}

/// Returns the byte budget for a summary.
///
/// The provider contract has no generation-limit parameter, so the wrapper
/// truncates the collected text at the same conservative bytes-per-token ratio
/// used by the estimator.
fn summary_byte_limit(max_tokens: u64) -> usize {
    usize::try_from(max_tokens.saturating_mul(BYTES_PER_TOKEN)).unwrap_or(usize::MAX)
}

/// Truncates `text` to at most `max_bytes` on a UTF-8 character boundary.
fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Provider decorator that observes and compresses the context window.
pub(crate) struct ContextBudgetProvider {
    /// Wrapped provider.
    inner: Arc<dyn LlmProvider>,
    /// Shared budget for this turn.
    budget: Arc<ContextBudget>,
    /// Producer-side sink that must accept compression evidence before a
    /// compressed request is sent.
    sink: Arc<dyn EventSink>,
    /// One-based provider-call counter, reset at every acceptance attempt.
    provider_call: AtomicU64,
}

impl ContextBudgetProvider {
    /// Installs the context manager when `config` enables it and a trace sink
    /// is available.
    ///
    /// Returns the original provider and no handle when compression is
    /// disabled or cannot be recorded. Without trace evidence the engine never
    /// compresses, so every compressed request is replayable.
    pub(crate) fn install(
        inner: Arc<dyn LlmProvider>,
        config: &ContextConfig,
        sink: Option<Arc<dyn EventSink>>,
    ) -> (Arc<dyn LlmProvider>, Option<Arc<Self>>) {
        if !config.enabled {
            return (inner, None);
        }
        let Some(sink) = sink else {
            tracing::debug!(
                "context compression is enabled but no trace sink is installed; \
                 keeping the provider uncompressed"
            );
            return (inner, None);
        };
        let provider = Arc::new(Self {
            inner,
            budget: Arc::new(ContextBudget::new(config.clone())),
            sink,
            provider_call: AtomicU64::new(0),
        });
        (
            Arc::clone(&provider) as Arc<dyn LlmProvider>,
            Some(provider),
        )
    }

    /// Resets the provider-call sequence before a new acceptance attempt.
    pub(crate) fn begin_attempt(&self) {
        self.provider_call.store(0, Ordering::Relaxed);
    }

    /// Returns the token-counted provider without context management.
    ///
    /// Delegated children use this provider so their compression cannot be
    /// attributed to the parent attempt.
    pub(crate) fn inner_provider(&self) -> Arc<dyn LlmProvider> {
        Arc::clone(&self.inner)
    }

    /// Returns the next one-based provider-call number.
    fn next_provider_call(&self) -> u64 {
        self.provider_call
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    }

    /// Builds the compressed view for one provider call.
    ///
    /// Returns `None` when no completed turn can be compressed, the selected
    /// turns are malformed, the summary fails, or the summary does not reduce
    /// the estimate. Every failure leaves the original context in place.
    async fn compressed_view(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
    ) -> Option<CompressedView> {
        let range = match compression_range(messages, self.budget.config().keep_recent_turns) {
            Some(range) => range,
            None => {
                tracing::debug!(
                    messages = messages.len(),
                    "context threshold reached with no completed turn eligible for compression"
                );
                return None;
            }
        };
        if !tool_pairs_are_intact(messages, &range) {
            tracing::warn!(
                start = range.start,
                end = range.end,
                "skipping context compression because the selected turns contain an incomplete \
                 tool call/result pair"
            );
            return None;
        }
        let digest = match digest_messages(&messages[range.clone()]) {
            Some(digest) => digest,
            None => {
                tracing::warn!(
                    start = range.start,
                    end = range.end,
                    "skipping context compression because the selected turns could not be digested"
                );
                return None;
            }
        };
        let summary = match self.budget.cached_summary(&range, &digest) {
            Some(summary) => summary,
            None => {
                let summary = self.summarize(&messages[range.clone()], &range).await?;
                self.budget
                    .cache_summary(range.clone(), digest, summary.clone());
                summary
            }
        };

        let summary_content = summary_message(&summary).content;
        let mut compressed = Vec::with_capacity(messages.len() - range.len() + 1);
        compressed.extend_from_slice(&messages[..range.start]);
        compressed.push(Message::system(summary_content.clone()));
        compressed.extend_from_slice(&messages[range.end..]);

        let before = estimate_tokens(messages, tools);
        let after = estimate_tokens(&compressed, tools);
        if after >= before {
            tracing::warn!(
                before,
                after,
                "the context summary did not reduce the estimate; keeping the original context"
            );
            return None;
        }
        let view_digest = digest_messages(&compressed)?;
        tracing::debug!(
            start = range.start,
            end = range.end,
            replaced = range.len(),
            before,
            after,
            "compressed the oldest completed turns for this provider call"
        );
        Some(CompressedView {
            messages: compressed,
            range,
            replaced_digest: digest,
            summary_digest: digest_bytes(summary_content.as_bytes()),
            summary: summary_content,
            view_digest,
            before_tokens: before,
            after_tokens: after,
        })
    }

    /// Requests one summary for `messages` using the wrapped provider.
    ///
    /// The request exposes no tools. Because the wrapped provider is the
    /// token-counted base provider, not another context wrapper, this call
    /// cannot recursively trigger compression.
    async fn summarize(&self, messages: &[Message], range: &Range<usize>) -> Option<String> {
        let config = self.budget.config();
        let system = Message::system(format!(
            "{SUMMARY_PROMPT} Keep the summary under {} tokens.",
            config.summary_max_tokens
        ));
        let transcript = render_transcript(messages);
        let request = Message::user(format!("Conversation turns to summarize:\n\n{transcript}"));
        let request_messages = [system, request];

        let attempt = async {
            let mut stream = self
                .inner
                .stream_chat(&request_messages, &[])
                .await
                .map_err(|error| error.to_string())?;
            let mut text = String::new();
            let mut done = false;
            while let Some(event) = stream.next().await {
                match event {
                    LlmEvent::TextDelta { text: delta } => text.push_str(&delta),
                    LlmEvent::Done { .. } => {
                        done = true;
                        break;
                    }
                    LlmEvent::Error { message } => return Err(message),
                    LlmEvent::ToolCallRequested { .. } => {}
                }
            }
            if !done {
                return Err("summary stream ended without a Done event".to_owned());
            }
            Ok::<String, String>(text)
        };

        let text = match tokio::time::timeout(self.budget.summary_timeout, attempt).await {
            Ok(Ok(text)) => text,
            Ok(Err(reason)) => {
                tracing::warn!(
                    start = range.start,
                    end = range.end,
                    reason,
                    "context summary failed; keeping the original context"
                );
                return None;
            }
            Err(_) => {
                tracing::warn!(
                    start = range.start,
                    end = range.end,
                    timeout_ms = self.budget.summary_timeout.as_millis(),
                    "context summary timed out; keeping the original context"
                );
                return None;
            }
        };

        let limit = summary_byte_limit(config.summary_max_tokens);
        let trimmed = truncate_utf8(&text, limit).trim();
        if trimmed.is_empty() {
            tracing::warn!(
                start = range.start,
                end = range.end,
                "context summary was empty; keeping the original context"
            );
            return None;
        }
        Some(trimmed.to_owned())
    }
}

#[async_trait]
impl LlmProvider for ContextBudgetProvider {
    async fn stream_chat(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let provider_call = self.next_provider_call();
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

        let sent = if observation.should_compress {
            match self.compressed_view(messages, tools).await {
                Some(view) => {
                    let CompressedView {
                        messages: compressed,
                        range,
                        replaced_digest,
                        summary,
                        summary_digest,
                        view_digest,
                        before_tokens,
                        after_tokens,
                    } = view;
                    let event = AgentEvent::ContextCompressed {
                        provider_call,
                        strategy_version: CONTEXT_STRATEGY_VERSION,
                        range_start: u64::try_from(range.start).unwrap_or(u64::MAX),
                        range_end: u64::try_from(range.end).unwrap_or(u64::MAX),
                        replaced_digest: digest_hex(&replaced_digest),
                        summary,
                        summary_digest: digest_hex(&summary_digest),
                        view_digest: digest_hex(&view_digest),
                        before_tokens,
                        after_tokens,
                        trigger: CONTEXT_TRIGGER_THRESHOLD.to_owned(),
                        summary_provider: SUMMARY_PROVIDER_LABEL.to_owned(),
                        summary_model: None,
                    };
                    match self.sink.emit(event).await {
                        Ok(()) => Cow::Owned(compressed),
                        Err(error) => {
                            tracing::warn!(
                                %error,
                                provider_call,
                                "context compression evidence was rejected; \
                                 sending the original context"
                            );
                            Cow::Borrowed(messages)
                        }
                    }
                }
                None => Cow::Borrowed(messages),
            }
        } else {
            Cow::Borrowed(messages)
        };
        let sent_estimate = estimate_tokens(sent.as_ref(), tools);
        let stream = self.inner.stream_chat(sent.as_ref(), tools).await?;
        let budget = Arc::clone(&self.budget);
        Ok(stream
            .then(move |event| {
                let budget = Arc::clone(&budget);
                async move {
                    if let LlmEvent::Done { usage: Some(usage) } = &event {
                        budget.calibrate(sent_estimate, usage);
                    }
                    event
                }
            })
            .boxed())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use jessica_core::events::EventSinkError;
    use jessica_core::types::{Role, ToolCall};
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

    /// Configuration whose trigger is low enough that normal test
    /// conversations compress.
    fn compression_config() -> ContextConfig {
        ContextConfig {
            enabled: true,
            max_context_tokens: 20,
            reserve_output_tokens: 1,
            compression_threshold: 0.5,
            keep_recent_turns: 1,
            summary_max_tokens: 20,
        }
    }

    fn user_message(content: &str) -> Message {
        Message::user(content)
    }

    fn conversation() -> Vec<Message> {
        vec![
            Message::system("system prompt"),
            Message::user(format!("old user 0 {}", "a".repeat(160))),
            Message::assistant(format!("old answer 0 {}", "b".repeat(160))),
            Message::user(format!("old user 1 {}", "c".repeat(160))),
            Message::assistant(format!("old answer 1 {}", "d".repeat(160))),
            Message::user("recent user"),
            Message::assistant("recent answer"),
            Message::user("current input"),
        ]
    }

    fn tools() -> Vec<ToolSchema> {
        vec![json!({"type": "function", "function": {"name": "read_file"}})]
    }

    fn text_events(text: &str) -> Vec<LlmEvent> {
        vec![
            LlmEvent::TextDelta {
                text: text.to_owned(),
            },
            LlmEvent::Done { usage: None },
        ]
    }

    /// One scripted provider reply.
    enum Reply {
        /// Events delivered as a finite stream.
        Events(Vec<LlmEvent>),
        /// Request error returned by `stream_chat`.
        Error(&'static str),
        /// Stream that never yields, used to exercise timeouts.
        Pending,
    }

    /// One request observed by the mock provider.
    #[derive(Debug, Clone)]
    struct RecordedCall {
        /// Messages sent by the wrapper.
        messages: Vec<Message>,
        /// Tool schemas sent by the wrapper.
        tools: Vec<ToolSchema>,
    }

    /// Provider that replays scripted replies and records every request.
    struct ScriptedProvider {
        /// Replies in call order.
        replies: Mutex<VecDeque<Reply>>,
        /// Requests in call order.
        calls: Mutex<Vec<RecordedCall>>,
    }

    impl ScriptedProvider {
        /// Creates a provider with `replies` queued.
        fn new(replies: Vec<Reply>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(Vec::new()),
            }
        }

        /// Returns every recorded request.
        fn calls(&self) -> Vec<RecordedCall> {
            self.calls
                .lock()
                .expect("calls must not be poisoned")
                .clone()
        }
    }

    #[async_trait]
    impl LlmProvider for ScriptedProvider {
        async fn stream_chat(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
        ) -> Result<LlmStream, LlmError> {
            self.calls
                .lock()
                .expect("calls must not be poisoned")
                .push(RecordedCall {
                    messages: messages.to_vec(),
                    tools: tools.to_vec(),
                });
            let reply = self
                .replies
                .lock()
                .expect("replies must not be poisoned")
                .pop_front()
                .expect("every provider call needs a scripted reply");
            match reply {
                Reply::Events(events) => Ok(Box::pin(futures::stream::iter(events))),
                Reply::Error(message) => Err(LlmError::Request {
                    message: message.to_owned(),
                }),
                Reply::Pending => Ok(Box::pin(futures::stream::pending())),
            }
        }
    }

    /// Sink double that records every accepted event.
    #[derive(Default)]
    struct RecordingSink {
        /// Events accepted in emission order.
        events: Mutex<Vec<AgentEvent>>,
    }

    impl RecordingSink {
        /// Returns every accepted event.
        fn events(&self) -> Vec<AgentEvent> {
            self.events
                .lock()
                .expect("events mutex must not be poisoned")
                .clone()
        }
    }

    #[async_trait]
    impl EventSink for RecordingSink {
        async fn emit(&self, event: AgentEvent) -> Result<(), EventSinkError> {
            self.events
                .lock()
                .expect("events mutex must not be poisoned")
                .push(event);
            Ok(())
        }
    }

    /// Sink double that rejects every event.
    struct FailingSink;

    #[async_trait]
    impl EventSink for FailingSink {
        async fn emit(&self, _event: AgentEvent) -> Result<(), EventSinkError> {
            Err(EventSinkError::new("sink unavailable"))
        }
    }

    /// Wraps a scripted provider and keeps a typed handle to its recordings.
    fn wrap_provider(
        budget: ContextBudget,
        replies: Vec<Reply>,
    ) -> (
        Arc<ScriptedProvider>,
        Arc<ContextBudgetProvider>,
        Arc<RecordingSink>,
    ) {
        let inner = Arc::new(ScriptedProvider::new(replies));
        let config = budget.config().clone();
        let sink = Arc::new(RecordingSink::default());
        let (_, provider) = ContextBudgetProvider::install(
            Arc::clone(&inner) as Arc<dyn LlmProvider>,
            &config,
            Some(Arc::clone(&sink) as Arc<dyn EventSink>),
        );
        let provider = provider.expect("enabled context management must install a wrapper");
        (inner, provider, sink)
    }

    /// Drains one provider stream.
    async fn drain(mut stream: LlmStream) -> Vec<LlmEvent> {
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event);
        }
        events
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
            vec![ToolCall::new(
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
            sink: Arc::new(RecordingSink::default()),
            provider_call: AtomicU64::new(0),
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
        let sink = Arc::new(RecordingSink::default());
        let sink: Arc<dyn EventSink> = sink;

        let disabled = ContextConfig::default();
        let (wrapped, handle) =
            ContextBudgetProvider::install(Arc::clone(&inner), &disabled, Some(Arc::clone(&sink)));
        assert!(
            Arc::ptr_eq(&inner, &wrapped) && handle.is_none(),
            "disabled context management must return the original provider"
        );

        let (wrapped, handle) =
            ContextBudgetProvider::install(Arc::clone(&inner), &config(), Some(Arc::clone(&sink)));
        assert!(
            !Arc::ptr_eq(&inner, &wrapped) && handle.is_some(),
            "enabled context management must install a wrapper"
        );

        let (wrapped, handle) = ContextBudgetProvider::install(Arc::clone(&inner), &config(), None);
        assert!(
            Arc::ptr_eq(&inner, &wrapped) && handle.is_none(),
            "an enabled manager without a trace sink must keep the provider uncompressed"
        );
    }

    #[test]
    fn selection_covers_old_completed_turns_and_preserves_the_prefix() {
        let messages = conversation();
        let range = compression_range(&messages, 1).expect("two completed turns are compressible");
        assert_eq!(range, 1..5);
        assert_eq!(
            range,
            compression_range(&messages, 1).expect("selection must be deterministic")
        );

        assert_eq!(
            compression_range(&messages, 3),
            None,
            "all completed turns are recent at keep_recent_turns = 3"
        );

        let mut prefixed = vec![
            Message::system("system"),
            Message::system("memory"),
            Message::system("skill"),
        ];
        prefixed.extend_from_slice(&messages[1..]);
        let range = compression_range(&prefixed, 1).expect("the history is compressible");
        assert_eq!(
            range.start, 3,
            "system, memory, and skill injections form a preserved prefix"
        );
    }

    #[tokio::test]
    async fn compression_replaces_only_the_oldest_completed_turns() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("answer")),
            ],
        );
        let messages = conversation();
        let tools = tools();

        let events = drain(
            provider
                .stream_chat(&messages, &tools)
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        assert_eq!(events, text_events("answer"));
        let calls = inner.calls();
        assert_eq!(calls.len(), 2, "one summary request and one model call");

        let sent = &calls[1].messages;
        assert_eq!(sent[0], Message::system("system prompt"));
        assert_eq!(sent[1].role, Role::System);
        assert!(sent[1].content.starts_with(COMPRESSED_CONTEXT_MARKER));
        assert!(sent[1].content.contains("condensed history"));
        assert_eq!(
            &sent[2..],
            &messages[5..],
            "recent turns and the current input must be preserved verbatim"
        );
        assert_eq!(calls[1].tools, tools);
    }

    /// Returns the lowercase hexadecimal SHA-256 digest of `bytes`.
    fn hex(bytes: &[u8]) -> String {
        digest_hex(&digest_bytes(bytes))
    }

    #[tokio::test]
    async fn compression_records_evidence_for_the_exact_view_sent() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("answer")),
            ],
        );
        let messages = conversation();

        drain(
            provider
                .stream_chat(&messages, &tools())
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls = inner.calls();
        assert_eq!(calls.len(), 2, "one summary request and one model call");
        let events = sink.events();
        assert_eq!(events.len(), 1, "one record per compressed provider call");
        let AgentEvent::ContextCompressed {
            provider_call,
            strategy_version,
            range_start,
            range_end,
            replaced_digest,
            summary,
            summary_digest,
            view_digest,
            before_tokens,
            after_tokens,
            trigger,
            summary_provider,
            summary_model,
        } = &events[0]
        else {
            panic!("the sink must receive compression evidence");
        };

        assert_eq!(*provider_call, 1);
        assert_eq!(*strategy_version, CONTEXT_STRATEGY_VERSION);
        assert_eq!(*range_start, 1);
        assert_eq!(*range_end, 5);
        assert_eq!(trigger, CONTEXT_TRIGGER_THRESHOLD);
        assert_eq!(summary_provider, SUMMARY_PROVIDER_LABEL);
        assert_eq!(*summary_model, None);
        assert!(
            summary.starts_with(COMPRESSED_CONTEXT_MARKER) && summary.contains("condensed history"),
            "the record must carry the exact summary system message"
        );
        assert_eq!(
            calls[1].messages[1],
            Message::system(summary.clone()),
            "the recorded summary must rebuild the sent system message"
        );
        assert_eq!(*summary_digest, hex(summary.as_bytes()));
        assert_eq!(
            *replaced_digest,
            hex(&serde_json::to_vec(&messages[1..5]).expect("messages must serialize"))
        );
        assert_eq!(
            *view_digest,
            hex(&serde_json::to_vec(&calls[1].messages).expect("messages must serialize")),
            "the view digest must cover the exact compressed request"
        );
        assert!(
            *before_tokens > *after_tokens,
            "recorded estimates must show a reduction"
        );
    }

    #[tokio::test]
    async fn compression_evidence_numbers_each_provider_call() {
        let budget = ContextBudget::new(compression_config());
        let (_inner, provider, sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("first answer")),
                Reply::Events(text_events("second answer")),
            ],
        );
        let messages = conversation();

        for _ in 0..2 {
            drain(
                provider
                    .stream_chat(&messages, &[])
                    .await
                    .expect("the wrapped provider must start"),
            )
            .await;
        }

        let events = sink.events();
        assert_eq!(events.len(), 2, "each compressed call must be recorded");
        let mut calls = Vec::new();
        let mut summaries = Vec::new();
        for event in &events {
            if let AgentEvent::ContextCompressed {
                provider_call,
                summary,
                ..
            } = event
            {
                calls.push(*provider_call);
                summaries.push(summary.clone());
            }
        }
        assert_eq!(calls, vec![1, 2], "the counter is one-based and per call");
        assert_eq!(
            summaries[0], summaries[1],
            "a cached summary must produce identical evidence"
        );
    }

    #[tokio::test]
    async fn begin_attempt_restarts_evidence_numbering() {
        let budget = ContextBudget::new(compression_config());
        let (_inner, provider, sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("first answer")),
                Reply::Events(text_events("second answer")),
            ],
        );
        let messages = conversation();

        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;
        provider.begin_attempt();
        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls: Vec<u64> = sink
            .events()
            .iter()
            .filter_map(|event| match event {
                AgentEvent::ContextCompressed { provider_call, .. } => Some(*provider_call),
                _ => None,
            })
            .collect();
        assert_eq!(
            calls,
            vec![1, 1],
            "a new acceptance attempt restarts provider-call numbering"
        );
    }

    #[tokio::test]
    async fn a_rejected_evidence_event_keeps_the_original_context() {
        let inner = Arc::new(ScriptedProvider::new(vec![
            Reply::Events(text_events("condensed history")),
            Reply::Events(text_events("answer")),
        ]));
        let sink: Arc<dyn EventSink> = Arc::new(FailingSink);
        let (provider, handle) = ContextBudgetProvider::install(
            Arc::clone(&inner) as Arc<dyn LlmProvider>,
            &compression_config(),
            Some(sink),
        );
        assert!(handle.is_some(), "compression must be installed");
        let messages = conversation();

        let events = drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        assert_eq!(events, text_events("answer"));
        let calls = inner.calls();
        assert_eq!(calls.len(), 2, "the summary request still ran");
        assert_eq!(
            calls[1].messages, messages,
            "without accepted evidence the compressed view must not be sent"
        );
    }

    #[tokio::test]
    async fn an_uncompressed_request_records_no_evidence() {
        let budget = ContextBudget::new(config());
        let (_inner, provider, sink) =
            wrap_provider(budget, vec![Reply::Events(text_events("answer"))]);

        drain(
            provider
                .stream_chat(&[user_message("abcdef")], &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        assert!(
            sink.events().is_empty(),
            "below the trigger there is nothing to record"
        );
    }

    #[tokio::test]
    async fn compression_preserves_the_system_memory_and_skill_prefix() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("answer")),
            ],
        );
        let mut messages = vec![
            Message::system("system"),
            Message::system("memory"),
            Message::system("skill"),
        ];
        messages.extend_from_slice(&conversation()[1..]);

        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls = inner.calls();
        let sent = &calls[1].messages;
        assert_eq!(&sent[..3], &messages[..3]);
        assert_eq!(
            serde_json::to_vec(&sent[..3]).expect("prefix must serialize"),
            serde_json::to_vec(&messages[..3]).expect("prefix must serialize"),
            "compression must not rewrite the preserved prefix bytes"
        );
        assert!(sent[3].content.starts_with(COMPRESSED_CONTEXT_MARKER));
        assert_eq!(&sent[4..], &messages[7..]);
    }

    #[tokio::test]
    async fn compression_keeps_tool_calls_and_results_together() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("condensed history")),
                Reply::Events(text_events("answer")),
            ],
        );
        let messages = vec![
            Message::system("system prompt"),
            Message::user(format!("old user {}", "a".repeat(160))),
            Message::assistant_with_tool_calls(
                "",
                vec![ToolCall::new("call-1", "read_file", json!({"path": "a"}))],
            ),
            Message::tool("call-1", format!("file contents {}", "b".repeat(200))),
            Message::user("recent user"),
            Message::assistant("recent answer"),
            Message::user("current input"),
        ];

        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls = inner.calls();
        assert_eq!(calls.len(), 2);
        let summary_request = &calls[0].messages;
        let transcript = &summary_request[1].content;
        assert!(
            transcript.contains("TOOL CALL call-1") && transcript.contains("TOOL RESULT call-1"),
            "the tool pair must reach the summary request together"
        );

        let sent = &calls[1].messages;
        assert!(
            sent.iter().all(|message| message.role != Role::Tool),
            "the compressed range must not leave a tool message behind"
        );
        assert_eq!(sent[0], Message::system("system prompt"));
        assert_eq!(sent[1].role, Role::System);
        assert!(sent[1].content.starts_with(COMPRESSED_CONTEXT_MARKER));
        assert_eq!(&sent[2..], &messages[4..]);
    }

    #[tokio::test]
    async fn an_incomplete_tool_pair_fails_open() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) =
            wrap_provider(budget, vec![Reply::Events(text_events("answer"))]);
        let messages = vec![
            Message::system("system prompt"),
            Message::user("old user"),
            Message::assistant_with_tool_calls(
                "",
                vec![ToolCall::new("call-1", "read_file", json!({}))],
            ),
            Message::user("recent user"),
            Message::assistant("recent answer"),
            Message::user("current input"),
        ];

        let events = drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        assert_eq!(events, text_events("answer"));
        let calls = inner.calls();
        assert_eq!(
            calls.len(),
            1,
            "an incomplete pair must not trigger a summary request"
        );
        assert_eq!(calls[0].messages, messages);
    }

    #[tokio::test]
    async fn the_summary_request_is_tool_free_and_does_not_recurse() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("summary")),
                Reply::Events(text_events("answer")),
            ],
        );
        let tools = tools();

        drain(
            provider
                .stream_chat(&conversation(), &tools)
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls = inner.calls();
        assert_eq!(
            calls.len(),
            2,
            "a recursive compression pass would make more provider calls"
        );
        assert!(
            calls[0].tools.is_empty(),
            "the summary must expose no tools"
        );
        assert_eq!(
            calls[0].messages.len(),
            2,
            "the summary request carries one instruction and one transcript"
        );
        assert_eq!(calls[0].messages[0].role, Role::System);
        assert_eq!(calls[1].tools, tools);
    }

    #[tokio::test]
    async fn summary_failures_fail_open() {
        let scenarios = vec![
            ("request error", Reply::Error("provider down")),
            (
                "stream error",
                Reply::Events(vec![LlmEvent::Error {
                    message: "stream exploded".to_owned(),
                }]),
            ),
            (
                "empty summary",
                Reply::Events(vec![
                    LlmEvent::TextDelta {
                        text: "   \n".to_owned(),
                    },
                    LlmEvent::Done { usage: None },
                ]),
            ),
            (
                "missing done",
                Reply::Events(vec![LlmEvent::TextDelta {
                    text: "partial".to_owned(),
                }]),
            ),
            ("timeout", Reply::Pending),
        ];

        for (label, reply) in scenarios {
            let budget = ContextBudget::new(compression_config())
                .with_summary_timeout(Duration::from_millis(20));
            let (inner, provider, _sink) =
                wrap_provider(budget, vec![reply, Reply::Events(text_events("answer"))]);
            let messages = conversation();

            let events = drain(
                provider
                    .stream_chat(&messages, &[])
                    .await
                    .expect("fail-open must reach the wrapped provider"),
            )
            .await;

            assert_eq!(events, text_events("answer"), "{label}");
            let calls = inner.calls();
            assert_eq!(calls.len(), 2, "{label}: expected summary then model call");
            assert_eq!(
                calls[1].messages, messages,
                "{label}: the original context must continue unchanged"
            );
        }
    }

    #[tokio::test]
    async fn a_summary_longer_than_the_budget_is_truncated() {
        let context = ContextConfig {
            summary_max_tokens: 2,
            ..compression_config()
        };
        let budget = ContextBudget::new(context);
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("你好世界")),
                Reply::Events(text_events("answer")),
            ],
        );

        drain(
            provider
                .stream_chat(&conversation(), &[])
                .await
                .expect("the wrapped provider must start"),
        )
        .await;

        let calls = inner.calls();
        let summary = &calls[1].messages[1].content;
        assert!(summary.contains("你好"), "the first six bytes fit the cap");
        assert!(
            !summary.contains("世界"),
            "truncation must stop at the byte cap without splitting a character"
        );
    }

    #[tokio::test]
    async fn the_summary_is_reused_while_the_selected_range_is_unchanged() {
        let budget = ContextBudget::new(compression_config());
        let (inner, provider, _sink) = wrap_provider(
            budget,
            vec![
                Reply::Events(text_events("summary")),
                Reply::Events(text_events("first answer")),
                Reply::Events(text_events("second answer")),
            ],
        );
        let messages = conversation();

        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the first call must start"),
        )
        .await;
        drain(
            provider
                .stream_chat(&messages, &[])
                .await
                .expect("the second call must start"),
        )
        .await;

        let calls = inner.calls();
        assert_eq!(
            calls.len(),
            3,
            "the second call must reuse the summary instead of requesting another"
        );
        assert_eq!(
            calls[2].messages, calls[1].messages,
            "the compressed view must stay stable for the same range"
        );
    }

    #[tokio::test]
    async fn disabled_compression_makes_no_summary_call_over_the_threshold() {
        let inner = Arc::new(ScriptedProvider::new(vec![Reply::Events(text_events(
            "answer",
        ))]));
        let config = ContextConfig {
            enabled: false,
            ..compression_config()
        };
        let sink: Arc<dyn EventSink> = Arc::new(RecordingSink::default());
        let (wrapped, handle) = ContextBudgetProvider::install(
            Arc::clone(&inner) as Arc<dyn LlmProvider>,
            &config,
            Some(sink),
        );
        assert!(handle.is_none(), "disabled compression installs no wrapper");
        let messages = conversation();

        drain(
            wrapped
                .stream_chat(&messages, &[])
                .await
                .expect("the base provider must start"),
        )
        .await;

        let calls = inner.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].messages, messages);
    }

    #[tokio::test]
    async fn the_provider_level_threshold_boundary_decides_whether_to_summarize() {
        fn boundary_messages(content_len: usize) -> Vec<Message> {
            vec![
                Message::system("s"),
                Message::user("u"),
                Message::assistant("a"),
                Message::user("u"),
                Message::assistant("a"),
                Message::user("x".repeat(content_len)),
            ]
        }

        // Trigger = ceil((100 - 20) * 0.5) = 40. Five one-character messages
        // contribute 25 tokens; the last message contributes 4 + ceil(len / 3).
        let below = boundary_messages(28);
        assert_eq!(estimate_tokens(&below, &[]), 39);
        let (inner, provider, _sink) = wrap_provider(
            ContextBudget::new(config()),
            vec![Reply::Events(text_events("answer"))],
        );
        drain(
            provider
                .stream_chat(&below, &[])
                .await
                .expect("the below-threshold call must start"),
        )
        .await;
        assert_eq!(
            inner.calls().len(),
            1,
            "39 tokens must not request a summary"
        );

        let at = boundary_messages(31);
        assert_eq!(estimate_tokens(&at, &[]), 40);
        let (inner, provider, _sink) = wrap_provider(
            ContextBudget::new(config()),
            vec![
                Reply::Events(text_events("summary")),
                Reply::Events(text_events("answer")),
            ],
        );
        drain(
            provider
                .stream_chat(&at, &[])
                .await
                .expect("the at-threshold call must start"),
        )
        .await;
        assert_eq!(inner.calls().len(), 2, "40 tokens must request one summary");
    }
}
