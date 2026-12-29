//! Core data types shared by every Jessica crate.

#![allow(deprecated)]
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Identifier of an agent session.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(String);

impl SessionId {
    /// Creates a session identifier from any string-like value.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the identifier as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for SessionId {
    fn from(id: String) -> Self {
        Self(id)
    }
}

impl From<&str> for SessionId {
    fn from(id: &str) -> Self {
        Self(id.to_owned())
    }
}

/// Role of a message in a conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// System instructions that define the agent's behaviour.
    System,
    /// Input supplied by the user.
    User,
    /// Output produced by the model.
    Assistant,
    /// Output of a tool execution, addressed to a previous tool call.
    Tool,
}

/// A single message in a conversation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// Who produced the message.
    pub role: Role,
    /// Textual content of the message.
    pub content: String,
    /// Tool calls requested by an assistant message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCall>,
    /// Identifier of the tool call this message responds to.
    ///
    /// Only meaningful for [`Role::Tool`] messages, which must reference the
    /// assistant tool call whose result they carry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

impl Message {
    /// Creates a system message.
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: Role::System,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    /// Creates a user message.
    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    /// Creates an assistant message without tool calls.
    pub fn assistant(content: impl Into<String>) -> Self {
        Self {
            role: Role::Assistant,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    /// Creates an assistant message carrying tool calls.
    pub fn assistant_with_tool_calls(
        content: impl Into<String>,
        tool_calls: Vec<ToolCall>,
    ) -> Self {
        Self {
            role: Role::Assistant,
            content: content.into(),
            tool_calls,
            tool_call_id: None,
        }
    }

    /// Creates a tool message carrying the result of `tool_call_id`.
    pub fn tool(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: Role::Tool,
            content: content.into(),
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id.into()),
        }
    }
}

/// A tool invocation requested by the model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    /// Provider-assigned identifier used to correlate the call with its result.
    pub id: String,
    /// Name of the tool to invoke.
    pub name: String,
    /// JSON arguments for the tool.
    pub arguments: serde_json::Value,
}

impl ToolCall {
    /// Creates a tool call.
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        arguments: serde_json::Value,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            arguments,
        }
    }
}

/// Result of executing a [`ToolCall`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolResult {
    /// Identifier of the tool call this result answers.
    pub tool_call_id: String,
    /// Textual result returned to the model.
    pub content: String,
    /// Whether the tool failed.
    pub is_error: bool,
}

impl ToolResult {
    /// Creates a successful tool result.
    pub fn success(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            tool_call_id: tool_call_id.into(),
            content: content.into(),
            is_error: false,
        }
    }

    /// Creates a failed tool result.
    pub fn error(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            tool_call_id: tool_call_id.into(),
            content: content.into(),
            is_error: true,
        }
    }
}

/// Kind of budget boundary that was crossed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetKind {
    /// The token budget was exhausted.
    TokenLimit,
    /// A tool exceeded its wall-clock timeout.
    ToolTimeout,
    /// The maximum number of agent rounds was reached.
    MaxRounds,
    /// The agent stopped making progress.
    Stuck,
    /// A tool result exceeded the allowed size.
    ResultSize,
}

/// Execution budget for a session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Budget {
    /// Maximum number of tokens (prompt plus completion) allowed for the session.
    pub max_tokens: u64,
    /// Maximum wall-clock time allowed for a single tool execution.
    pub tool_timeout: Duration,
    /// Maximum number of model rounds allowed for the session.
    pub max_rounds: u32,
}

impl Budget {
    /// Creates a budget.
    pub fn new(max_tokens: u64, tool_timeout: Duration, max_rounds: u32) -> Self {
        Self {
            max_tokens,
            tool_timeout,
            max_rounds,
        }
    }
}

/// Reason a session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEndReason {
    /// The loop finished normally.
    Completed,
    /// Execution was cancelled by the caller.
    Cancelled,
    /// A budget boundary was crossed.
    BudgetExceeded,
    /// Acceptance checks kept failing until retries were exhausted.
    AcceptanceFailed,
    /// The loop terminated because of an error.
    Error,
}

/// Token usage reported by a model provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TokenUsage {
    /// Tokens consumed by the prompt.
    pub prompt_tokens: u64,
    /// Tokens produced by the model.
    pub completion_tokens: u64,
}

impl TokenUsage {
    /// Creates a token usage record.
    pub fn new(prompt_tokens: u64, completion_tokens: u64) -> Self {
        Self {
            prompt_tokens,
            completion_tokens,
        }
    }

    /// Returns the total number of tokens.
    pub fn total(&self) -> u64 {
        self.prompt_tokens + self.completion_tokens
    }
}

/// A permission decision attached to one tool call.
///
/// The CLI permission gate returns this decision before a gated tool executes.
/// It is persisted in the event stream so a trace can distinguish an approved
/// call from a rejected, cancelled, timed-out, or failed permission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionDecision {
    /// The call may execute.
    Allow,
    /// The user rejected the call.
    Deny,
    /// The permission request was cancelled.
    Cancelled,
    /// The permission request timed out.
    TimedOut,
    /// The permission transport failed before a decision was obtained.
    Failed,
}

/// Legacy compatibility union for v1–v4 traces and the runtime broadcast bus.
///
/// Runtime kernel variants remain the stable wire vocabulary. Governance,
/// acceptance, permission, context, and delegation variants are deprecated and
/// exist only so old traces and existing broadcast subscribers keep working;
/// new domain semantics use [`crate::event::DomainEvent`] and
/// [`crate::event::EventEnvelope`] instead. Do not add new domain variants.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    /// A session started.
    SessionStarted {
        /// Identifier of the session.
        session_id: SessionId,
        /// Conversation supplied to the first model call.
        ///
        /// A fresh session records its system, user, and recovered history
        /// messages here so the event stream alone can reconstruct the input.
        /// Resumed sessions do not emit a second `SessionStarted`; an outer
        /// turn-level session may leave this empty. Old v1 JSON omits the field
        /// and decodes as an empty vector.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        messages: Vec<Message>,
    },
    /// The model produced a text delta.
    ModelDelta {
        /// Text fragment produced by the model.
        text: String,
    },
    /// A tool call started executing.
    ToolCallStarted {
        /// The tool call being executed.
        call: ToolCall,
    },
    /// A tool call finished executing.
    ToolCallFinished {
        /// The result of the execution.
        result: ToolResult,
    },
    /// A policy rejected a tool call.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    PolicyDenied {
        /// The rejected tool call.
        call: ToolCall,
        /// Reason supplied by the policy.
        reason: String,
    },
    /// A budget boundary was crossed.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    BudgetExceeded {
        /// Kind of budget that was exceeded.
        kind: BudgetKind,
        /// Human-readable explanation.
        message: String,
    },
    /// An acceptance check failed.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    AcceptanceFailed {
        /// One-based retry attempt number.
        attempt: u32,
        /// Feedback to inject into the conversation.
        feedback: String,
    },
    /// The loop encountered an error.
    Error {
        /// Human-readable error description.
        message: String,
    },
    /// The session ended.
    SessionEnded {
        /// Identifier of the session.
        session_id: SessionId,
        /// Why the session ended.
        reason: SessionEndReason,
    },
    /// One model round started.
    ///
    /// A round is one model call. The runtime emits this event immediately
    /// before asking the provider for a response. Tool calls requested by the
    /// response execute after [`AgentEvent::RoundFinished`] and before the next
    /// `RoundStarted`.
    RoundStarted {
        /// One-based model-round number within the session.
        round: u32,
    },
    /// One model round finished.
    ///
    /// This event is emitted as soon as the provider stream completes and
    /// before any requested tool executes, so usage is not lost when tool
    /// execution is interrupted. A model call that fails or is cancelled emits
    /// no `RoundFinished`; the terminal `Error` or `SessionEnded` event closes
    /// the stream instead.
    RoundFinished {
        /// One-based model-round number within the session.
        round: u32,
        /// Token usage reported by the provider, when available.
        usage: Option<TokenUsage>,
    },
    /// A permission gate returned a decision for a tool call.
    ///
    /// Emitted before the tool executes (for [`PermissionDecision::Allow`]) or
    /// before the rejection result is returned. A run without a permission
    /// gate emits no such event.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    PermissionDecided {
        /// Tool call whose permission was requested.
        call: ToolCall,
        /// Decision returned by the gate.
        decision: PermissionDecision,
    },
    /// A parent session observed a delegated child session start.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    ChildSessionStarted {
        /// Deterministic child session identifier.
        child_session_id: SessionId,
        /// Provider tool-call id that triggered the delegation.
        call_id: String,
    },
    /// A parent session observed a delegated child session end.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    ChildSessionEnded {
        /// Deterministic child session identifier.
        child_session_id: SessionId,
        /// Provider tool-call id that triggered the delegation.
        call_id: String,
        /// Why the child stopped.
        reason: SessionEndReason,
        /// Model rounds the child completed.
        rounds: u32,
        /// Tool calls the child requested, including unknown tools.
        tool_calls: u32,
        /// Child tool calls whose result was an error.
        tool_errors: u32,
    },
    /// The engine replaced an older message range with a summary for one
    /// provider call.
    ///
    /// This event is trace-only: it is never written to the legacy event log,
    /// never broadcast to observers, and never rewrites the runtime transcript.
    /// It carries the exact summary message and enough digests for replay to
    /// reconstruct the compressed request without calling the provider again.
    #[deprecated(
        note = "use jessica_core::event::DomainEvent/EventPayload; AgentEvent domain variants remain only for v1-v4 trace compatibility"
    )]
    ContextCompressed {
        /// One-based provider-call sequence within the attempt.
        provider_call: u64,
        /// Version of the context selection and summary strategy.
        strategy_version: u16,
        /// Start index, inclusive, in the uncompressed message view.
        range_start: u64,
        /// End index, exclusive, in the uncompressed message view.
        range_end: u64,
        /// Lowercase hex SHA-256 of the JSON-serialized replaced messages.
        replaced_digest: String,
        /// Exact content of the system message inserted in place of the range.
        summary: String,
        /// Lowercase hex SHA-256 of the summary content bytes.
        summary_digest: String,
        /// Lowercase hex SHA-256 of the JSON-serialized compressed message view.
        view_digest: String,
        /// Estimated prompt tokens before compression.
        before_tokens: u64,
        /// Estimated prompt tokens after compression.
        after_tokens: u64,
        /// Stable trigger reason; version 1 uses `threshold`.
        trigger: String,
        /// Stable identifier for the summary provider.
        ///
        /// The frozen provider contract exposes no vendor or model identity, so
        /// this build records `host-provider` and leaves `summary_model` unset.
        summary_provider: String,
        /// Model that produced the summary, when the provider exposes it.
        summary_model: Option<String>,
    },
}

impl AgentEvent {
    /// Returns the minimum trace schema version needed to persist this event.
    ///
    /// A version-2 event cannot appear in a version-1 trace. An empty
    /// [`AgentEvent::SessionStarted`] remains version-1 compatible because old
    /// JSON simply omitted its `messages` field. Context-compression evidence
    /// requires version 4.
    pub fn required_trace_schema_version(&self) -> u16 {
        match self {
            Self::ContextCompressed { .. } => 4,
            Self::SessionStarted { messages, .. } if messages.is_empty() => 1,
            Self::SessionStarted { .. }
            | Self::RoundStarted { .. }
            | Self::RoundFinished { .. }
            | Self::PermissionDecided { .. }
            | Self::ChildSessionStarted { .. }
            | Self::ChildSessionEnded { .. } => 2,
            Self::ModelDelta { .. }
            | Self::ToolCallStarted { .. }
            | Self::ToolCallFinished { .. }
            | Self::PolicyDenied { .. }
            | Self::BudgetExceeded { .. }
            | Self::AcceptanceFailed { .. }
            | Self::Error { .. }
            | Self::SessionEnded { .. } => 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::json;
    use std::fmt::Debug;

    fn assert_round_trip<T>(value: &T)
    where
        T: Serialize + DeserializeOwned + PartialEq + Debug,
    {
        let encoded = serde_json::to_string(value).expect("value should serialize");
        let decoded: T = serde_json::from_str(&encoded).expect("value should deserialize");
        assert_eq!(&decoded, value);
    }

    #[test]
    fn session_id_round_trips_and_displays() {
        let id = SessionId::new("session-42");
        assert_eq!(id.as_str(), "session-42");
        assert_eq!(id.to_string(), "session-42");
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"session-42\"");
        assert_round_trip(&id);
        assert_eq!(SessionId::from("from-str"), SessionId::new("from-str"));
        assert_eq!(
            SessionId::from(String::from("from-string")),
            SessionId::new("from-string")
        );
    }

    #[test]
    fn role_uses_openai_compatible_names() {
        assert_eq!(serde_json::to_string(&Role::System).unwrap(), "\"system\"");
        assert_eq!(serde_json::to_string(&Role::User).unwrap(), "\"user\"");
        assert_eq!(
            serde_json::to_string(&Role::Assistant).unwrap(),
            "\"assistant\""
        );
        assert_eq!(serde_json::to_string(&Role::Tool).unwrap(), "\"tool\"");
        for role in [Role::System, Role::User, Role::Assistant, Role::Tool] {
            assert_round_trip(&role);
        }
    }

    #[test]
    fn user_message_omits_empty_tool_fields() {
        let message = Message::user("hello");
        assert_eq!(message.role, Role::User);
        assert_eq!(message.content, "hello");
        assert!(message.tool_calls.is_empty());
        assert!(message.tool_call_id.is_none());

        let encoded = serde_json::to_value(&message).unwrap();
        assert_eq!(encoded, json!({"role": "user", "content": "hello"}));
        assert_round_trip(&message);
    }

    #[test]
    fn assistant_message_carries_tool_calls() {
        let call = ToolCall::new("call-1", "read_file", json!({"path": "README.md"}));
        let message = Message::assistant_with_tool_calls("", vec![call.clone()]);
        assert_eq!(message.role, Role::Assistant);
        assert_eq!(message.tool_calls, vec![call]);
        assert_round_trip(&message);
    }

    #[test]
    fn tool_message_carries_call_id() {
        let message = Message::tool("call-1", "file contents");
        assert_eq!(message.role, Role::Tool);
        assert_eq!(message.tool_call_id.as_deref(), Some("call-1"));
        assert_round_trip(&message);
    }

    #[test]
    fn tool_call_and_result_round_trip() {
        let call = ToolCall::new("call-1", "bash", json!({"command": "true"}));
        assert_round_trip(&call);

        let success = ToolResult::success("call-1", "ok");
        assert!(!success.is_error);
        assert_round_trip(&success);

        let failure = ToolResult::error("call-1", "boom");
        assert!(failure.is_error);
        assert_round_trip(&failure);
    }

    #[test]
    fn budget_round_trips_with_duration() {
        let budget = Budget::new(1_000, Duration::from_millis(1500), 8);
        assert_eq!(budget.max_tokens, 1_000);
        assert_eq!(budget.tool_timeout, Duration::from_millis(1500));
        assert_eq!(budget.max_rounds, 8);
        assert_round_trip(&budget);
    }

    #[test]
    fn budget_kinds_and_end_reasons_round_trip() {
        for kind in [
            BudgetKind::TokenLimit,
            BudgetKind::ToolTimeout,
            BudgetKind::MaxRounds,
            BudgetKind::Stuck,
            BudgetKind::ResultSize,
        ] {
            assert_round_trip(&kind);
        }

        for reason in [
            SessionEndReason::Completed,
            SessionEndReason::Cancelled,
            SessionEndReason::BudgetExceeded,
            SessionEndReason::AcceptanceFailed,
            SessionEndReason::Error,
        ] {
            assert_round_trip(&reason);
        }
    }

    #[test]
    fn token_usage_totals_prompt_and_completion() {
        let usage = TokenUsage::new(120, 30);
        assert_eq!(usage.total(), 150);
        assert_eq!(usage.prompt_tokens, 120);
        assert_eq!(usage.completion_tokens, 30);
        assert_round_trip(&usage);
        assert_eq!(TokenUsage::default().total(), 0);
    }

    #[test]
    fn every_agent_event_round_trips_with_type_tag() {
        let session_id = SessionId::new("session-1");
        let call = ToolCall::new("call-1", "read_file", json!({"path": "Cargo.toml"}));
        let result = ToolResult::success("call-1", "contents");

        let events = vec![
            (
                AgentEvent::SessionStarted {
                    session_id: session_id.clone(),
                    messages: Vec::new(),
                },
                "session_started",
            ),
            (AgentEvent::ModelDelta { text: "hi".into() }, "model_delta"),
            (
                AgentEvent::ToolCallStarted { call: call.clone() },
                "tool_call_started",
            ),
            (
                AgentEvent::ToolCallFinished {
                    result: result.clone(),
                },
                "tool_call_finished",
            ),
            (
                AgentEvent::PolicyDenied {
                    call: call.clone(),
                    reason: "not allowed".into(),
                },
                "policy_denied",
            ),
            (
                AgentEvent::BudgetExceeded {
                    kind: BudgetKind::MaxRounds,
                    message: "rounds exhausted".into(),
                },
                "budget_exceeded",
            ),
            (
                AgentEvent::AcceptanceFailed {
                    attempt: 1,
                    feedback: "tests failed".into(),
                },
                "acceptance_failed",
            ),
            (
                AgentEvent::Error {
                    message: "provider failed".into(),
                },
                "error",
            ),
            (
                AgentEvent::SessionEnded {
                    session_id: session_id.clone(),
                    reason: SessionEndReason::Completed,
                },
                "session_ended",
            ),
            (AgentEvent::RoundStarted { round: 1 }, "round_started"),
            (
                AgentEvent::RoundFinished {
                    round: 1,
                    usage: Some(TokenUsage::new(12, 3)),
                },
                "round_finished",
            ),
            (
                AgentEvent::PermissionDecided {
                    call: call.clone(),
                    decision: PermissionDecision::Allow,
                },
                "permission_decided",
            ),
            (
                AgentEvent::ChildSessionStarted {
                    child_session_id: SessionId::new("child-1"),
                    call_id: "call-1".into(),
                },
                "child_session_started",
            ),
            (
                AgentEvent::ChildSessionEnded {
                    child_session_id: SessionId::new("child-1"),
                    call_id: "call-1".into(),
                    reason: SessionEndReason::Completed,
                    rounds: 1,
                    tool_calls: 2,
                    tool_errors: 0,
                },
                "child_session_ended",
            ),
            (
                AgentEvent::ContextCompressed {
                    provider_call: 2,
                    strategy_version: 1,
                    range_start: 1,
                    range_end: 3,
                    replaced_digest: "a".repeat(64),
                    summary: "[jessica:compressed-context]\nsummary".into(),
                    summary_digest: "b".repeat(64),
                    view_digest: "c".repeat(64),
                    before_tokens: 100,
                    after_tokens: 40,
                    trigger: "threshold".into(),
                    summary_provider: "host-provider".into(),
                    summary_model: None,
                },
                "context_compressed",
            ),
        ];

        for (event, tag) in events {
            let encoded = serde_json::to_value(&event).unwrap();
            assert_eq!(encoded.get("type").and_then(|v| v.as_str()), Some(tag));
            assert_round_trip(&event);
        }
    }

    #[test]
    fn session_started_without_messages_decodes_as_an_old_v1_event() {
        let decoded: AgentEvent = serde_json::from_value(json!({
            "type": "session_started",
            "session_id": "session-v1"
        }))
        .expect("old session_started JSON must decode");

        assert_eq!(
            decoded,
            AgentEvent::SessionStarted {
                session_id: SessionId::new("session-v1"),
                messages: Vec::new(),
            }
        );
        assert_eq!(decoded.required_trace_schema_version(), 1);

        let encoded = serde_json::to_value(AgentEvent::SessionStarted {
            session_id: SessionId::new("session-v1"),
            messages: Vec::new(),
        })
        .expect("empty input must serialize");
        assert!(
            encoded.get("messages").is_none(),
            "empty bootstrap messages must stay omitted from v1-compatible JSON"
        );
    }

    #[test]
    fn session_started_with_messages_requires_trace_v2() {
        let event = AgentEvent::SessionStarted {
            session_id: SessionId::new("session-v2"),
            messages: vec![Message::system("system"), Message::user("fix it")],
        };
        let encoded = serde_json::to_value(&event).expect("event must serialize");

        assert_eq!(encoded["messages"].as_array().map(Vec::len), Some(2));
        assert_eq!(event.required_trace_schema_version(), 2);
        assert_round_trip(&event);
    }

    #[test]
    fn event_vocabulary_drives_the_required_trace_version() {
        let v1 = [
            AgentEvent::ModelDelta {
                text: "delta".into(),
            },
            AgentEvent::PolicyDenied {
                call: ToolCall::new("call-1", "bash", json!({})),
                reason: "denied".into(),
            },
            AgentEvent::BudgetExceeded {
                kind: BudgetKind::MaxRounds,
                message: "limit".into(),
            },
            AgentEvent::AcceptanceFailed {
                attempt: 1,
                feedback: "retry".into(),
            },
            AgentEvent::Error {
                message: "failed".into(),
            },
            AgentEvent::SessionEnded {
                session_id: SessionId::new("session-1"),
                reason: SessionEndReason::Completed,
            },
        ];
        for event in v1 {
            assert_eq!(
                event.required_trace_schema_version(),
                1,
                "{event:?} must stay readable in a v1 trace"
            );
        }

        let v2 = [
            AgentEvent::RoundStarted { round: 1 },
            AgentEvent::RoundFinished {
                round: 1,
                usage: None,
            },
            AgentEvent::PermissionDecided {
                call: ToolCall::new("call-1", "read_file", json!({})),
                decision: PermissionDecision::Deny,
            },
            AgentEvent::ChildSessionStarted {
                child_session_id: SessionId::new("child"),
                call_id: "call-1".into(),
            },
            AgentEvent::ChildSessionEnded {
                child_session_id: SessionId::new("child"),
                call_id: "call-1".into(),
                reason: SessionEndReason::Error,
                rounds: 1,
                tool_calls: 0,
                tool_errors: 0,
            },
        ];
        for event in v2 {
            assert_eq!(
                event.required_trace_schema_version(),
                2,
                "{event:?} must be rejected by a v1 trace"
            );
        }

        let v4 = AgentEvent::ContextCompressed {
            provider_call: 1,
            strategy_version: 1,
            range_start: 1,
            range_end: 2,
            replaced_digest: "a".repeat(64),
            summary: "summary".into(),
            summary_digest: "b".repeat(64),
            view_digest: "c".repeat(64),
            before_tokens: 10,
            after_tokens: 5,
            trigger: "threshold".into(),
            summary_provider: "host-provider".into(),
            summary_model: None,
        };
        assert_eq!(
            v4.required_trace_schema_version(),
            4,
            "compression evidence must be rejected by every older trace schema"
        );
    }

    #[test]
    fn permission_decisions_use_stable_names() {
        for (decision, name) in [
            (PermissionDecision::Allow, "allow"),
            (PermissionDecision::Deny, "deny"),
            (PermissionDecision::Cancelled, "cancelled"),
            (PermissionDecision::TimedOut, "timed_out"),
            (PermissionDecision::Failed, "failed"),
        ] {
            assert_eq!(serde_json::to_value(decision).unwrap(), json!(name));
            assert_round_trip(&decision);
        }
    }
}
