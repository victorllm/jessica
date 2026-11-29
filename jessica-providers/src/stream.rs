//! Streaming chunk parsing and tool-call assembly.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

use futures::StreamExt;
use futures::stream::Stream;
use jessica_core::llm::{LlmError, LlmEvent, LlmStream};
use jessica_core::types::{TokenUsage, ToolCall};
use serde::Deserialize;
use serde_json::Value;

use crate::reliability::{ClassifiedStream, ProviderFailure};
use crate::sse::SseDecoder;

/// Turns raw byte chunks into a legacy stream of [`LlmEvent`]s.
///
/// This preserves the pre-5.4 behavior: a stream that ends without `[DONE]` is
/// treated as a successful end. [`classified_event_stream`] is the strict
/// variant used by the reliability layer.
pub(crate) fn event_stream<S, B, E>(chunks: S) -> LlmStream
where
    S: Stream<Item = Result<B, E>> + Send + 'static,
    B: AsRef<[u8]> + Send + 'static,
    E: fmt::Display + Send + 'static,
{
    Box::pin(
        classified_event_stream(chunks, true).map(|item| match item {
            Ok(event) => event,
            Err(failure) => LlmEvent::Error {
                message: failure.message().to_owned(),
            },
        }),
    )
}

/// Turns raw byte chunks into a classified stream of [`LlmEvent`]s.
///
/// When `eof_is_done` is false, EOF without a `[DONE]` sentinel is reported as
/// an interrupted-stream failure so the retry layer can decide whether the
/// turn is still retryable.
pub(crate) fn classified_event_stream<S, B, E>(chunks: S, eof_is_done: bool) -> ClassifiedStream
where
    S: Stream<Item = Result<B, E>> + Send + 'static,
    B: AsRef<[u8]> + Send + 'static,
    E: fmt::Display + Send + 'static,
{
    let chunks = Box::pin(chunks);
    let state = StreamState {
        eof_is_done,
        ..StreamState::default()
    };
    Box::pin(futures::stream::unfold(
        (chunks, state),
        |(mut chunks, mut state)| async move {
            loop {
                if let Some(item) = state.pending.pop_front() {
                    return Some((item, (chunks, state)));
                }
                if state.done {
                    return None;
                }
                match chunks.next().await {
                    Some(Ok(chunk)) => state.push_bytes(chunk.as_ref()),
                    Some(Err(error)) => {
                        state.fail(ProviderFailure::transport(error.to_string()));
                    }
                    None => state.finish_stream(),
                }
            }
        },
    ))
}

#[derive(Debug, Default)]
struct StreamState {
    decoder: SseDecoder,
    assembler: ToolCallAssembler,
    usage: Option<TokenUsage>,
    pending: VecDeque<Result<LlmEvent, ProviderFailure>>,
    eof_is_done: bool,
    done: bool,
}

impl StreamState {
    fn push_bytes(&mut self, bytes: &[u8]) {
        match self.decoder.push(bytes) {
            Ok(payloads) => {
                for payload in payloads {
                    self.process_payload(&payload);
                    if self.done {
                        return;
                    }
                }
            }
            Err(error) => self.fail(ProviderFailure::invalid_response(error.to_string())),
        }
    }

    fn process_payload(&mut self, payload: &str) {
        if self.done {
            return;
        }

        if payload.trim() == "[DONE]" {
            self.finish_successfully();
            return;
        }

        let chunk: ChatChunk = match serde_json::from_str(payload) {
            Ok(chunk) => chunk,
            Err(error) => {
                self.fail(ProviderFailure::invalid_response(format!(
                    "invalid SSE payload: {error}"
                )));
                return;
            }
        };

        if let Some(usage) = chunk.usage {
            if let Some(cached) = usage
                .prompt_tokens_details
                .as_ref()
                .and_then(|details| details.cached_tokens)
                && cached > 0
            {
                tracing::debug!(
                    prompt_tokens = usage.prompt_tokens,
                    cached_prompt_tokens = cached,
                    "provider reported automatic prompt cache usage"
                );
            }
            self.usage = Some(TokenUsage::new(
                usage.prompt_tokens,
                usage.completion_tokens,
            ));
        }

        for choice in chunk.choices {
            if let Some(content) = choice.delta.content
                && !content.is_empty()
            {
                self.pending
                    .push_back(Ok(LlmEvent::TextDelta { text: content }));
            }

            if !choice.delta.tool_calls.is_empty() {
                self.assembler.apply(&choice.delta.tool_calls);
            }

            if choice.finish_reason.as_deref() == Some("tool_calls") {
                self.emit_tool_calls();
                if self.done {
                    return;
                }
            }
        }
    }

    fn emit_tool_calls(&mut self) {
        match self.assembler.finish() {
            Ok(calls) => {
                for call in calls {
                    self.pending
                        .push_back(Ok(LlmEvent::ToolCallRequested { call }));
                }
            }
            Err(error) => self.fail(ProviderFailure::invalid_response(error.to_string())),
        }
    }

    fn finish_successfully(&mut self) {
        if self.done {
            return;
        }
        self.emit_tool_calls();
        if self.done {
            return;
        }
        self.pending.push_back(Ok(LlmEvent::Done {
            usage: self.usage.take(),
        }));
        self.done = true;
    }

    fn finish_stream(&mut self) {
        if self.done {
            return;
        }
        match self.decoder.finish() {
            Ok(payloads) => {
                for payload in payloads {
                    self.process_payload(&payload);
                    if self.done {
                        return;
                    }
                }
            }
            Err(error) => {
                self.fail(ProviderFailure::invalid_response(error.to_string()));
                return;
            }
        }
        if self.eof_is_done {
            self.finish_successfully();
        } else {
            self.fail(ProviderFailure::stream_interrupted(
                "provider stream ended before [DONE]",
            ));
        }
    }

    fn fail(&mut self, failure: ProviderFailure) {
        if self.done {
            return;
        }
        self.pending.push_back(Err(failure));
        self.done = true;
    }
}

#[derive(Debug, Default)]
struct ToolCallAssembler {
    calls: BTreeMap<usize, PartialToolCall>,
}

#[derive(Debug, Default)]
struct PartialToolCall {
    id: Option<String>,
    name: Option<String>,
    arguments: String,
}

impl ToolCallAssembler {
    fn apply(&mut self, deltas: &[ToolCallDelta]) {
        for delta in deltas {
            let partial = self.calls.entry(delta.index).or_default();
            if let Some(id) = &delta.id {
                partial.id = Some(id.clone());
            }
            if let Some(function) = &delta.function {
                if let Some(name) = &function.name {
                    partial.name = Some(name.clone());
                }
                if let Some(arguments) = &function.arguments {
                    partial.arguments.push_str(arguments);
                }
            }
        }
    }

    fn finish(&mut self) -> Result<Vec<ToolCall>, LlmError> {
        let calls = std::mem::take(&mut self.calls);
        calls
            .into_values()
            .map(|partial| {
                let id = partial.id.ok_or_else(|| LlmError::InvalidResponse {
                    message: "tool call is missing an id".to_owned(),
                })?;
                let name = partial.name.ok_or_else(|| LlmError::InvalidResponse {
                    message: format!("tool call `{id}` is missing a function name"),
                })?;
                let arguments = if partial.arguments.trim().is_empty() {
                    Value::Object(serde_json::Map::new())
                } else {
                    serde_json::from_str(&partial.arguments).map_err(|error| {
                        LlmError::InvalidResponse {
                            message: format!(
                                "tool call `{id}` returned invalid JSON arguments: {error}"
                            ),
                        }
                    })?
                };
                Ok(ToolCall::new(id, name, arguments))
            })
            .collect()
    }
}

#[derive(Debug, Deserialize)]
struct ChatChunk {
    #[serde(default)]
    choices: Vec<ChunkChoice>,
    #[serde(default)]
    usage: Option<ApiUsage>,
}

#[derive(Debug, Deserialize)]
struct ChunkChoice {
    #[serde(default)]
    delta: ChunkDelta,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct ChunkDelta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ToolCallDelta>,
}

#[derive(Debug, Deserialize)]
struct ToolCallDelta {
    #[serde(default)]
    index: usize,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<FunctionDelta>,
}

#[derive(Debug, Deserialize)]
struct FunctionDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiUsage {
    #[serde(default)]
    prompt_tokens: u64,
    #[serde(default)]
    completion_tokens: u64,
    #[serde(default)]
    prompt_tokens_details: Option<PromptTokensDetails>,
}

/// Breakdown of prompt tokens reported by OpenAI-compatible servers.
#[derive(Debug, Default, Deserialize)]
struct PromptTokensDetails {
    /// Prompt tokens served from the server-side automatic cache.
    #[serde(default)]
    cached_tokens: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunk(delta: Value, finish_reason: Option<&str>) -> String {
        let body = json!({
            "choices": [{
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }]
        });
        format!("data: {body}\n\n")
    }

    fn usage_chunk(prompt_tokens: u64, completion_tokens: u64) -> String {
        let body = json!({
            "choices": [],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
            }
        });
        format!("data: {body}\n\n")
    }

    /// Drives the production event pipeline with an in-memory SSE stream,
    /// splitting the payload every `chunk_size` bytes to exercise buffering.
    fn collect(sse: &str, chunk_size: usize) -> Vec<LlmEvent> {
        let chunks: Vec<Vec<u8>> = sse
            .as_bytes()
            .chunks(chunk_size)
            .map(|bytes| bytes.to_vec())
            .collect();
        let stream = event_stream(futures::stream::iter(
            chunks.into_iter().map(Ok::<_, String>),
        ));
        futures::executor::block_on(stream.collect())
    }

    fn collect_classified(sse: &str, chunk_size: usize) -> Vec<Result<LlmEvent, ProviderFailure>> {
        let chunks: Vec<Vec<u8>> = sse
            .as_bytes()
            .chunks(chunk_size)
            .map(|bytes| bytes.to_vec())
            .collect();
        let stream = classified_event_stream(
            futures::stream::iter(chunks.into_iter().map(Ok::<_, String>)),
            false,
        );
        futures::executor::block_on(stream.collect())
    }

    #[test]
    fn text_deltas_are_mapped_and_done_is_emitted() {
        let sse = format!(
            "{}{}{}",
            chunk(json!({"content": "Hel"}), None),
            chunk(json!({"content": "lo"}), None),
            "data: [DONE]\n\n",
        );

        let events = collect(&sse, 5);

        assert_eq!(
            events,
            vec![
                LlmEvent::TextDelta {
                    text: "Hel".to_owned()
                },
                LlmEvent::TextDelta {
                    text: "lo".to_owned()
                },
                LlmEvent::Done { usage: None },
            ]
        );
    }

    #[test]
    fn tool_call_arguments_are_assembled_across_deltas() {
        let sse = [
            chunk(
                json!({"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": "read_file", "arguments": ""}}]}),
                None,
            ),
            chunk(
                json!({"tool_calls": [{"index": 0, "function": {"arguments": "{\"pa"}}]}),
                None,
            ),
            chunk(
                json!({"tool_calls": [{"index": 0, "function": {"arguments": "th\":\"Cargo.toml\"}"}}]}),
                None,
            ),
            chunk(json!({}), Some("tool_calls")),
            "data: [DONE]\n\n".to_owned(),
        ]
        .concat();

        let events = collect(&sse, 7);

        assert_eq!(
            events,
            vec![
                LlmEvent::ToolCallRequested {
                    call: ToolCall::new("call_1", "read_file", json!({"path": "Cargo.toml"})),
                },
                LlmEvent::Done { usage: None },
            ]
        );
    }

    #[test]
    fn multiple_tool_calls_are_emitted_in_index_order() {
        let sse = [
            chunk(
                json!({"tool_calls": [{"index": 1, "id": "call_b", "function": {"name": "b", "arguments": "{}"}}]}),
                None,
            ),
            chunk(
                json!({"tool_calls": [{"index": 0, "id": "call_a", "function": {"name": "a", "arguments": "{}"}}]}),
                None,
            ),
            chunk(json!({}), Some("tool_calls")),
            "data: [DONE]\n\n".to_owned(),
        ]
        .concat();

        let events = collect(&sse, 4096);

        assert_eq!(
            events,
            vec![
                LlmEvent::ToolCallRequested {
                    call: ToolCall::new("call_a", "a", json!({})),
                },
                LlmEvent::ToolCallRequested {
                    call: ToolCall::new("call_b", "b", json!({})),
                },
                LlmEvent::Done { usage: None },
            ]
        );
    }

    #[test]
    fn usage_is_reported_in_done() {
        let sse = format!("{}{}", usage_chunk(12, 3), "data: [DONE]\n\n");

        let events = collect(&sse, 4096);

        assert_eq!(
            events,
            vec![LlmEvent::Done {
                usage: Some(TokenUsage::new(12, 3)),
            }]
        );
    }

    #[test]
    fn cached_prompt_tokens_are_logged_but_not_folded_into_token_usage() {
        let body = json!({
            "choices": [],
            "usage": {
                "prompt_tokens": 12,
                "completion_tokens": 3,
                "prompt_tokens_details": {"cached_tokens": 8},
            }
        });
        let sse = format!("data: {body}\n\ndata: [DONE]\n\n");

        assert_eq!(
            collect(&sse, 4096),
            vec![LlmEvent::Done {
                usage: Some(TokenUsage::new(12, 3)),
            }],
            "automatic cache hits must stay out of the provider-neutral usage"
        );
    }

    #[test]
    fn invalid_payload_produces_an_error_event() {
        let events = collect("data: {not-json}\n\n", 4096);

        assert_eq!(events.len(), 1);
        match &events[0] {
            LlmEvent::Error { message } => assert!(message.contains("invalid SSE payload")),
            other => panic!("expected an error event, got {other:?}"),
        }
    }

    #[test]
    fn tool_call_without_id_produces_an_error_event() {
        let sse = [
            chunk(
                json!({"tool_calls": [{"index": 0, "function": {"name": "x", "arguments": "{}"}}]}),
                Some("tool_calls"),
            ),
            "data: [DONE]\n\n".to_owned(),
        ]
        .concat();

        let events = collect(&sse, 4096);

        assert_eq!(events.len(), 1);
        match &events[0] {
            LlmEvent::Error { message } => assert!(message.contains("missing an id")),
            other => panic!("expected an error event, got {other:?}"),
        }
    }

    #[test]
    fn tool_call_is_emitted_when_the_stream_ends_without_done() {
        let sse = chunk(
            json!({"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": "bash", "arguments": "{}"}}]}),
            None,
        );

        let events = collect(&sse, 4096);

        assert_eq!(
            events,
            vec![
                LlmEvent::ToolCallRequested {
                    call: ToolCall::new("call_1", "bash", json!({})),
                },
                LlmEvent::Done { usage: None },
            ]
        );
    }

    #[test]
    fn stream_without_done_sentinel_still_finishes() {
        let sse = chunk(json!({"content": "hi"}), None);

        let events = collect(&sse, 4096);

        assert_eq!(
            events,
            vec![
                LlmEvent::TextDelta {
                    text: "hi".to_owned()
                },
                LlmEvent::Done { usage: None },
            ]
        );
    }

    #[test]
    fn transport_errors_become_error_events() {
        let chunks = vec![Err::<Vec<u8>, String>("connection reset".to_owned())];
        let stream = event_stream(futures::stream::iter(chunks));
        let events = futures::executor::block_on(stream.collect::<Vec<_>>());

        assert_eq!(events.len(), 1);
        match &events[0] {
            LlmEvent::Error { message } => assert!(message.contains("connection reset")),
            other => panic!("expected an error event, got {other:?}"),
        }
    }

    #[test]
    fn classified_stream_without_done_sentinel_is_interrupted() {
        let sse = chunk(json!({"content": "hi"}), None);
        let items = collect_classified(&sse, 4096);

        assert_eq!(
            items.first(),
            Some(&Ok(LlmEvent::TextDelta {
                text: "hi".to_owned()
            }))
        );
        match items.last() {
            Some(Err(failure)) => {
                assert_eq!(
                    failure.kind(),
                    crate::reliability::ProviderFailureKind::StreamInterrupted
                );
                assert!(failure.message().contains("[DONE]"));
                assert!(failure.is_retryable());
            }
            other => panic!("expected an interrupted-stream failure, got {other:?}"),
        }
    }

    #[test]
    fn classified_stream_with_done_sentinel_completes() {
        let sse = format!(
            "{}{}",
            chunk(json!({"content": "hi"}), None),
            "data: [DONE]\n\n"
        );
        let items = collect_classified(&sse, 4096);

        assert_eq!(
            items,
            vec![
                Ok(LlmEvent::TextDelta {
                    text: "hi".to_owned()
                }),
                Ok(LlmEvent::Done { usage: None }),
            ]
        );
    }

    #[test]
    fn classified_invalid_payload_is_non_retryable() {
        let items = collect_classified("data: {not-json}\n\n", 4096);

        assert_eq!(items.len(), 1);
        match &items[0] {
            Err(failure) => {
                assert_eq!(
                    failure.kind(),
                    crate::reliability::ProviderFailureKind::InvalidResponse
                );
                assert!(!failure.is_retryable());
                assert!(failure.message().contains("invalid SSE payload"));
            }
            other => panic!("expected an invalid-response failure, got {other:?}"),
        }
    }

    #[test]
    fn classified_transport_error_is_retryable() {
        let chunks = vec![Err::<Vec<u8>, String>("connection reset".to_owned())];
        let stream = classified_event_stream(futures::stream::iter(chunks), false);
        let items = futures::executor::block_on(stream.collect::<Vec<_>>());

        assert_eq!(items.len(), 1);
        match &items[0] {
            Err(failure) => {
                assert_eq!(
                    failure.kind(),
                    crate::reliability::ProviderFailureKind::Transport
                );
                assert!(failure.is_retryable());
                assert!(failure.message().contains("connection reset"));
            }
            other => panic!("expected a transport failure, got {other:?}"),
        }
    }

    #[test]
    fn classified_malformed_tool_call_is_invalid_response() {
        let sse = [
            chunk(
                json!({"tool_calls": [{"index": 0, "function": {"name": "x", "arguments": "{}"}}]}),
                Some("tool_calls"),
            ),
            "data: [DONE]\n\n".to_owned(),
        ]
        .concat();
        let items = collect_classified(&sse, 4096);

        assert_eq!(items.len(), 1);
        match &items[0] {
            Err(failure) => {
                assert_eq!(
                    failure.kind(),
                    crate::reliability::ProviderFailureKind::InvalidResponse
                );
                assert!(failure.message().contains("missing an id"));
            }
            other => panic!("expected an invalid-response failure, got {other:?}"),
        }
    }
}
