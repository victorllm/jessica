//! Layered event contracts for runtime and domain events.
//!
//! The runtime kernel emits a small, closed [`RuntimeEvent`] vocabulary that
//! drives the agent loop, recovery, and deterministic replay. Governance,
//! context management, delegation, skills, and future domains use
//! [`EventEnvelope`] with an open [`EventKind`] and an independent per-kind
//! [`DomainEvent`] version.
//!
//! [`AgentEvent`](crate::types::AgentEvent) is retained as the legacy
//! compatibility union for old traces and runtime broadcasts. New domain
//! features must not add variants to it; they register a typed [`EventData`]
//! contract and emit a [`DomainEvent`] instead.

#![allow(deprecated)]
use std::collections::BTreeMap;
use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::trace::TurnId;
use crate::types::{
    AgentEvent, BudgetKind, Message, PermissionDecision, SessionEndReason, SessionId, TokenUsage,
    ToolCall, ToolResult,
};

/// Schema version of the closed runtime event vocabulary.
pub const RUNTIME_EVENT_VERSION: u16 = 1;

/// Schema version of the built-in domain event payloads.
pub const BUILTIN_DOMAIN_EVENT_VERSION: u16 = 1;

/// Stable event kind name, for example `governance.policy.denied`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventKind(String);

impl EventKind {
    /// Creates an event kind from a stable string.
    pub fn new(kind: impl Into<String>) -> Self {
        Self(kind.into())
    }

    /// Returns the kind as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns whether this kind belongs to the reserved runtime namespace.
    pub fn is_runtime(&self) -> bool {
        self.0.starts_with("runtime.")
    }

    /// Validates the stable event-kind naming convention.
    ///
    /// A kind is non-empty, at most 128 ASCII bytes, and consists of
    /// lowercase letters, digits, `.`, `_`, and `-`. It must not begin or end
    /// with `.`, contain an empty segment, or use the reserved `runtime.`
    /// prefix unless it is emitted by [`RuntimeEvent`].
    pub fn validate(&self) -> Result<(), String> {
        let kind = self.0.as_str();
        if kind.is_empty() {
            return Err("event kind must not be empty".to_owned());
        }
        if kind.len() > 128 {
            return Err("event kind must not exceed 128 bytes".to_owned());
        }
        if !kind.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        }) {
            return Err(format!(
                "event kind `{kind}` must use lowercase ASCII letters, digits, `.`, `_`, or `-`"
            ));
        }
        if kind.starts_with('.') || kind.ends_with('.') || kind.contains("..") {
            return Err(format!(
                "event kind `{kind}` must have non-empty dot-separated segments"
            ));
        }
        Ok(())
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl From<&str> for EventKind {
    fn from(kind: &str) -> Self {
        Self::new(kind)
    }
}

impl From<String> for EventKind {
    fn from(kind: String) -> Self {
        Self(kind)
    }
}

/// Stable kind names for kernel and built-in domain events.
pub mod kinds {
    /// A session started.
    pub const RUNTIME_SESSION_STARTED: &str = "runtime.session.started";
    /// A model round started.
    pub const RUNTIME_ROUND_STARTED: &str = "runtime.round.started";
    /// A model text delta was emitted.
    pub const RUNTIME_MODEL_DELTA: &str = "runtime.model.delta";
    /// A model round completed.
    pub const RUNTIME_ROUND_FINISHED: &str = "runtime.round.finished";
    /// A tool call started.
    pub const RUNTIME_TOOL_STARTED: &str = "runtime.tool.started";
    /// A tool call finished.
    pub const RUNTIME_TOOL_FINISHED: &str = "runtime.tool.finished";
    /// A runtime error occurred.
    pub const RUNTIME_ERROR: &str = "runtime.error";
    /// A session ended.
    pub const RUNTIME_SESSION_ENDED: &str = "runtime.session.ended";

    /// Policy denied a tool call.
    pub const GOVERNANCE_POLICY_DENIED: &str = "governance.policy.denied";
    /// A permission gate returned a decision.
    pub const GOVERNANCE_PERMISSION_DECIDED: &str = "governance.permission.decided";
    /// A budget boundary was crossed.
    pub const GOVERNANCE_BUDGET_EXCEEDED: &str = "governance.budget.exceeded";
    /// An acceptance attempt failed.
    pub const WORKFLOW_ACCEPTANCE_FAILED: &str = "workflow.acceptance.failed";
    /// Context compression replaced a message range for one provider call.
    pub const CONTEXT_COMPRESSED: &str = "context.compressed";
    /// A delegated child session started.
    pub const DELEGATION_CHILD_STARTED: &str = "delegation.child.started";
    /// A delegated child session ended.
    pub const DELEGATION_CHILD_ENDED: &str = "delegation.child.ended";
}

/// Kernel state-machine events emitted by the agent loop.
///
/// This enum is intentionally small and closed. Governance, approval,
/// acceptance, context, delegation, and skill semantics belong in a
/// [`DomainEvent`] registered through [`EventSchema`]/[`EventRegistry`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeEvent {
    /// A session started with its immutable bootstrap messages.
    SessionStarted {
        /// Session identifier.
        session_id: SessionId,
        /// Conversation supplied to the first model call.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        messages: Vec<Message>,
    },
    /// One model round started.
    RoundStarted {
        /// One-based round number.
        round: u32,
    },
    /// The model produced a text fragment.
    ModelDelta {
        /// Text fragment.
        text: String,
    },
    /// One model round finished.
    RoundFinished {
        /// One-based round number.
        round: u32,
        /// Provider-reported token usage.
        usage: Option<TokenUsage>,
    },
    /// A tool call started executing.
    ToolCallStarted {
        /// Tool call being executed.
        call: ToolCall,
    },
    /// A tool call finished executing.
    ToolCallFinished {
        /// Result returned by the tool.
        result: ToolResult,
    },
    /// The loop encountered a runtime error.
    Error {
        /// Human-readable error description.
        message: String,
    },
    /// The session ended.
    SessionEnded {
        /// Session identifier.
        session_id: SessionId,
        /// Terminal reason.
        reason: SessionEndReason,
    },
}

impl RuntimeEvent {
    /// Returns the stable event kind for this runtime event.
    pub fn kind(&self) -> EventKind {
        EventKind::new(match self {
            Self::SessionStarted { .. } => kinds::RUNTIME_SESSION_STARTED,
            Self::RoundStarted { .. } => kinds::RUNTIME_ROUND_STARTED,
            Self::ModelDelta { .. } => kinds::RUNTIME_MODEL_DELTA,
            Self::RoundFinished { .. } => kinds::RUNTIME_ROUND_FINISHED,
            Self::ToolCallStarted { .. } => kinds::RUNTIME_TOOL_STARTED,
            Self::ToolCallFinished { .. } => kinds::RUNTIME_TOOL_FINISHED,
            Self::Error { .. } => kinds::RUNTIME_ERROR,
            Self::SessionEnded { .. } => kinds::RUNTIME_SESSION_ENDED,
        })
    }

    /// Returns the replay role of this runtime event.
    pub fn replay_role(&self) -> ReplayRole {
        match self {
            Self::SessionStarted { .. } | Self::RoundStarted { .. } => ReplayRole::RuntimeInput,
            Self::ModelDelta { .. }
            | Self::RoundFinished { .. }
            | Self::ToolCallStarted { .. }
            | Self::ToolCallFinished { .. }
            | Self::Error { .. }
            | Self::SessionEnded { .. } => ReplayRole::RuntimeOutput,
        }
    }

    /// Decodes one runtime event when `kind` matches its schema.
    ///
    /// Returns `None` when the payload is malformed or the kind does not match
    /// the decoded variant. Callers must treat `None` as an unsupported event,
    /// not as corruption when the envelope version is otherwise valid.
    pub fn decode(kind: &EventKind, payload: &Value) -> Option<Self> {
        if !kind.is_runtime() {
            return None;
        }
        let event: Self = serde_json::from_value(payload.clone()).ok()?;
        (event.kind() == *kind).then_some(event)
    }
}

/// One versioned domain event with an open kind and JSON payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DomainEvent {
    /// Stable domain event kind.
    pub kind: EventKind,
    /// Schema version of this event kind.
    pub version: u16,
    /// Serialized domain payload.
    pub payload: Value,
}

impl DomainEvent {
    /// Creates a domain event.
    pub fn new(kind: impl Into<EventKind>, version: u16, payload: Value) -> Self {
        Self {
            kind: kind.into(),
            version,
            payload,
        }
    }

    /// Encodes a typed [`EventData`] payload.
    pub fn from_typed<T: EventData>(event: &T) -> Result<Self, EventDataError> {
        let payload = serde_json::to_value(event).map_err(EventDataError::Serialize)?;
        Ok(Self {
            kind: EventKind::new(T::KIND),
            version: T::VERSION,
            payload,
        })
    }

    /// Decodes this event into a typed [`EventData`] payload.
    pub fn decode<T: EventData>(&self) -> Result<T, EventDataError> {
        if self.kind.as_str() != T::KIND {
            return Err(EventDataError::KindMismatch {
                expected: T::KIND,
                found: self.kind.to_string(),
            });
        }
        if self.version != T::VERSION {
            return Err(EventDataError::VersionMismatch {
                kind: self.kind.to_string(),
                expected: T::VERSION,
                found: self.version,
            });
        }
        serde_json::from_value(self.payload.clone()).map_err(EventDataError::Deserialize)
    }

    /// Returns the legacy mirror policy for this event's kind and version.
    ///
    /// Unknown kinds and higher versions are treated as optional so readers
    /// preserve them instead of rejecting the trace.
    pub fn legacy_mirror_policy(&self) -> LegacyMirrorPolicy {
        if self.version != BUILTIN_DOMAIN_EVENT_VERSION {
            return LegacyMirrorPolicy::Optional;
        }
        match self.kind.as_str() {
            kinds::GOVERNANCE_POLICY_DENIED | kinds::GOVERNANCE_BUDGET_EXCEEDED => {
                LegacyMirrorPolicy::Required
            }
            kinds::GOVERNANCE_PERMISSION_DECIDED
            | kinds::WORKFLOW_ACCEPTANCE_FAILED
            | kinds::CONTEXT_COMPRESSED
            | kinds::DELEGATION_CHILD_STARTED
            | kinds::DELEGATION_CHILD_ENDED => LegacyMirrorPolicy::Forbidden,
            _ => LegacyMirrorPolicy::Optional,
        }
    }

    /// Returns the replay role for this event's kind and version.
    pub fn replay_role(&self) -> ReplayRole {
        if self.version != BUILTIN_DOMAIN_EVENT_VERSION {
            return ReplayRole::NonReplayable;
        }
        match self.kind.as_str() {
            kinds::GOVERNANCE_POLICY_DENIED | kinds::GOVERNANCE_PERMISSION_DECIDED => {
                ReplayRole::ObserveOnly
            }
            kinds::GOVERNANCE_BUDGET_EXCEEDED => {
                serde_json::from_value::<BudgetExceededEvent>(self.payload.clone())
                    .ok()
                    .map(|event| event.replay_role())
                    .unwrap_or(ReplayRole::ObserveOnly)
            }
            kinds::WORKFLOW_ACCEPTANCE_FAILED
            | kinds::DELEGATION_CHILD_STARTED
            | kinds::DELEGATION_CHILD_ENDED => ReplayRole::ObserveOnly,
            kinds::CONTEXT_COMPRESSED => ReplayRole::ReplayInput,
            _ => ReplayRole::NonReplayable,
        }
    }
}

/// Representation of one event accepted by the runtime/event pipeline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EventPayload {
    /// Closed runtime kernel event.
    Runtime(RuntimeEvent),
    /// Open, versioned domain event.
    Domain(DomainEvent),
}

impl EventPayload {
    /// Returns the event's stable kind.
    pub fn kind(&self) -> EventKind {
        match self {
            Self::Runtime(event) => event.kind(),
            Self::Domain(event) => event.kind.clone(),
        }
    }

    /// Returns the event schema version.
    pub fn version(&self) -> u16 {
        match self {
            Self::Runtime(_) => RUNTIME_EVENT_VERSION,
            Self::Domain(event) => event.version,
        }
    }

    /// Returns the event's legacy mirror policy.
    pub fn legacy_mirror_policy(&self) -> LegacyMirrorPolicy {
        match self {
            Self::Runtime(_) => LegacyMirrorPolicy::Required,
            Self::Domain(event) => event.legacy_mirror_policy(),
        }
    }

    /// Returns the event's replay role.
    pub fn replay_role(&self) -> ReplayRole {
        match self {
            Self::Runtime(event) => event.replay_role(),
            Self::Domain(event) => event.replay_role(),
        }
    }

    /// Projects a known event back to the legacy [`AgentEvent`] union.
    ///
    /// Unknown domain event kinds or higher schema versions intentionally
    /// return `None`. Legacy-shaped JSON written under a matching v5 kind is
    /// still accepted for forward migration of early v5 writers.
    pub fn to_legacy_agent_event(&self) -> Option<AgentEvent> {
        match self {
            Self::Runtime(event) => Some(event.clone().into()),
            Self::Domain(event) => {
                let typed = self.typed_legacy_agent_event(event);
                if typed.is_some() {
                    return typed;
                }
                if event.version != BUILTIN_DOMAIN_EVENT_VERSION {
                    return None;
                }
                let legacy: AgentEvent = serde_json::from_value(event.payload.clone()).ok()?;
                (legacy.event_kind() == event.kind).then_some(legacy)
            }
        }
    }

    /// Decodes one known built-in domain event into its legacy projection.
    fn typed_legacy_agent_event(&self, event: &DomainEvent) -> Option<AgentEvent> {
        if event.version != BUILTIN_DOMAIN_EVENT_VERSION {
            return None;
        }
        match event.kind.as_str() {
            kinds::GOVERNANCE_POLICY_DENIED => {
                event.decode::<PolicyDeniedEvent>().ok().map(Into::into)
            }
            kinds::GOVERNANCE_PERMISSION_DECIDED => event
                .decode::<PermissionDecidedEvent>()
                .ok()
                .map(Into::into),
            kinds::GOVERNANCE_BUDGET_EXCEEDED => {
                event.decode::<BudgetExceededEvent>().ok().map(Into::into)
            }
            kinds::WORKFLOW_ACCEPTANCE_FAILED => {
                event.decode::<AcceptanceFailedEvent>().ok().map(Into::into)
            }
            kinds::CONTEXT_COMPRESSED => event
                .decode::<ContextCompressedEvent>()
                .ok()
                .map(Into::into),
            kinds::DELEGATION_CHILD_STARTED => event
                .decode::<ChildSessionStartedEvent>()
                .ok()
                .map(Into::into),
            kinds::DELEGATION_CHILD_ENDED => event
                .decode::<ChildSessionEndedEvent>()
                .ok()
                .map(Into::into),
            _ => None,
        }
    }
}

/// Attribution of one event to a turn, attempt, child session, or work stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum EventAttribution {
    /// Event belongs to a turn as a whole.
    Turn {
        /// Turn identifier.
        turn_id: TurnId,
    },
    /// Event belongs to one acceptance attempt/session.
    Attempt {
        /// Turn identifier.
        turn_id: TurnId,
        /// One-based attempt number.
        attempt: u32,
        /// Session identifier.
        session_id: SessionId,
    },
    /// Event belongs to a delegated child session.
    Child {
        /// Turn identifier.
        turn_id: TurnId,
        /// Parent attempt number.
        attempt: u32,
        /// Parent tool-call id triggering the child.
        parent_call_id: String,
        /// Child session identifier.
        session_id: SessionId,
    },
    /// Event belongs to an independent work stream, such as skill jobs.
    Work {
        /// Work stream key.
        stream: WorkKey,
    },
}

impl EventAttribution {
    /// Returns the turn identifier, when the event belongs to a turn.
    pub fn turn_id(&self) -> Option<&TurnId> {
        match self {
            Self::Turn { turn_id }
            | Self::Attempt { turn_id, .. }
            | Self::Child { turn_id, .. } => Some(turn_id),
            Self::Work { .. } => None,
        }
    }

    /// Returns the session identifier, when one is attributed.
    pub fn session_id(&self) -> Option<&SessionId> {
        match self {
            Self::Attempt { session_id, .. } | Self::Child { session_id, .. } => Some(session_id),
            Self::Turn { .. } | Self::Work { .. } => None,
        }
    }
}

/// Stable key for an independent workflow stream.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkKey(String);

impl WorkKey {
    /// Creates a work-stream key.
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    /// Returns the key as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One event with explicit attribution and a layered payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    /// Turn, attempt, child, or work attribution.
    pub attribution: EventAttribution,
    /// Runtime or domain payload.
    pub payload: EventPayload,
}

impl EventEnvelope {
    /// Creates an event envelope.
    pub fn new(attribution: EventAttribution, payload: EventPayload) -> Self {
        Self {
            attribution,
            payload,
        }
    }

    /// Converts a legacy agent event into a layered payload.
    pub fn from_legacy_agent_event(attribution: EventAttribution, event: AgentEvent) -> Self {
        Self::new(attribution, event.into_event_payload())
    }

    /// Returns the event kind.
    pub fn kind(&self) -> EventKind {
        self.payload.kind()
    }

    /// Returns the event schema version.
    pub fn version(&self) -> u16 {
        self.payload.version()
    }
}

/// Mirroring policy for the legacy event log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyMirrorPolicy {
    /// The event must be mirrored into the legacy event log.
    Required,
    /// The event may be mirrored when a legacy representation exists.
    Optional,
    /// The event is trace/domain-only and must not be mirrored.
    Forbidden,
}

/// How an event participates in deterministic replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayRole {
    /// Runtime input observed before a model call.
    RuntimeInput,
    /// Runtime output produced by a model or tool.
    RuntimeOutput,
    /// Recorded evidence consumed as input by replay.
    ReplayInput,
    /// Audit-only event ignored by replay.
    ObserveOnly,
    /// Background/domain event that is never part of replay.
    NonReplayable,
}

impl ReplayRole {
    /// Returns whether replay consumes this role as an input or output.
    pub fn is_replayable(self) -> bool {
        matches!(
            self,
            Self::RuntimeInput | Self::RuntimeOutput | Self::ReplayInput
        )
    }
}

/// How a legacy event is routed into the current turn journal.
///
/// This compatibility descriptor keeps lifecycle state transitions out of the
/// journal's event-kind dispatch. Adding a new domain event does not require
/// adding a variant here; new domain events use [`EventEnvelope`] directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LegacyEventRouting {
    /// A session started and must be attributed to its attempt.
    SessionStarted {
        /// Session identifier.
        session_id: SessionId,
    },
    /// A session ended; open child brackets may need synthesis.
    SessionEnded {
        /// Session identifier.
        session_id: SessionId,
    },
    /// An acceptance failure attributed to an explicit attempt.
    AcceptanceFailure {
        /// One-based attempt number.
        attempt: u32,
    },
    /// A delegated child bracket opens under the active parent session.
    ChildStarted {
        /// Deterministic child session identifier.
        child_session_id: SessionId,
        /// Parent tool-call id.
        call_id: String,
    },
    /// A delegated child bracket closes under the active parent session.
    ChildEnded {
        /// Deterministic child session identifier.
        child_session_id: SessionId,
        /// Parent tool-call id.
        call_id: String,
        /// Child terminal reason.
        reason: SessionEndReason,
    },
    /// Trace-only event attributed to the active session.
    TraceOnlyCurrent,
    /// Mirrored event attributed to the active session.
    Current,
}

/// Error raised while encoding or decoding a typed domain event.
#[derive(Debug, thiserror::Error)]
pub enum EventDataError {
    /// Payload serialization failed.
    #[error("event payload serialization failed: {0}")]
    Serialize(serde_json::Error),
    /// Payload deserialization failed.
    #[error("event payload deserialization failed: {0}")]
    Deserialize(serde_json::Error),
    /// The concrete event kind did not match the requested type.
    #[error("event kind mismatch: expected `{expected}`, found `{found}`")]
    KindMismatch {
        /// Expected stable kind.
        expected: &'static str,
        /// Observed kind.
        found: String,
    },
    /// The concrete event version did not match the requested type.
    #[error("event `{kind}` version mismatch: expected {expected}, found {found}")]
    VersionMismatch {
        /// Event kind.
        kind: String,
        /// Expected version.
        expected: u16,
        /// Observed version.
        found: u16,
    },
}

/// Typed contract implemented by domain event payloads.
pub trait EventData: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Stable event kind name.
    const KIND: &'static str;
    /// Current schema version for this event kind.
    const VERSION: u16;

    /// Legacy mirroring policy for this event kind.
    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    /// Replay role for this event kind.
    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }

    /// Validates domain invariants after decoding.
    fn validate(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Type-erased schema metadata for one registered event kind/version.
#[derive(Clone)]
pub struct EventSchema {
    /// Event kind.
    pub kind: EventKind,
    /// Event version.
    pub version: u16,
    /// Legacy mirror policy.
    pub legacy_mirror_policy: LegacyMirrorPolicy,
    /// Replay role.
    pub replay_role: ReplayRole,
    /// Validation function over raw JSON payload.
    pub validate: fn(&Value) -> Result<(), String>,
}

/// Optional registry of known domain event schemas.
///
/// Runtime encoding and decoding use the static [`EventData::KIND`] and
/// [`EventData::VERSION`] contracts directly; the engine does not automatically
/// consult this registry. Hosts and contract tests that need dynamic schema
/// lookup or raw-JSON payload validation can construct a registry, register the
/// schemas they recognize, and call [`EventRegistry::validate`].
#[derive(Default)]
pub struct EventRegistry {
    schemas: BTreeMap<(String, u16), EventSchema>,
}

impl EventRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry populated with every built-in domain event schema.
    ///
    /// This is an optional host/contract-test helper; runtime event codecs do
    /// not automatically consult it.
    pub fn builtin() -> Self {
        let mut registry = Self::new();
        registry.register_builtin::<PolicyDeniedEvent>();
        registry.register_builtin::<PermissionDecidedEvent>();
        registry.register_builtin::<BudgetExceededEvent>();
        registry.register_builtin::<AcceptanceFailedEvent>();
        registry.register_builtin::<ContextCompressedEvent>();
        registry.register_builtin::<ChildSessionStartedEvent>();
        registry.register_builtin::<ChildSessionEndedEvent>();
        registry
    }

    /// Registers a typed domain event schema.
    ///
    /// Registration rejects duplicate `(kind, version)` pairs, invalid kind
    /// names, and domain events that try to claim the reserved `runtime.`
    /// namespace.
    pub fn register<T: EventData>(&mut self) -> Result<(), String> {
        EventKind::new(T::KIND).validate()?;
        if T::KIND.starts_with("runtime.") {
            return Err(format!(
                "event kind `{}` uses the reserved runtime namespace",
                T::KIND
            ));
        }
        if T::VERSION == 0 {
            return Err(format!(
                "event kind `{}` must use a non-zero version",
                T::KIND
            ));
        }
        self.insert_schema::<T>()
    }

    /// Inserts one built-in schema known to be unique and valid.
    fn register_builtin<T: EventData>(&mut self) {
        let _ = self.insert_schema::<T>();
    }

    /// Inserts one schema into the registry.
    fn insert_schema<T: EventData>(&mut self) -> Result<(), String> {
        let key = (T::KIND.to_owned(), T::VERSION);
        if self.schemas.contains_key(&key) {
            return Err(format!(
                "event schema `{}` version {} is already registered",
                T::KIND,
                T::VERSION
            ));
        }
        self.schemas.insert(
            key,
            EventSchema {
                kind: EventKind::new(T::KIND),
                version: T::VERSION,
                legacy_mirror_policy: T::legacy_mirror_policy(),
                replay_role: T::replay_role(),
                validate: validate_typed::<T>,
            },
        );
        Ok(())
    }

    /// Looks up a schema by kind and version.
    pub fn get(&self, kind: &EventKind, version: u16) -> Option<&EventSchema> {
        self.schemas.get(&(kind.as_str().to_owned(), version))
    }

    /// Validates one known domain event payload, or reports whether it is unknown.
    pub fn validate(&self, event: &DomainEvent) -> Result<(), String> {
        let Some(schema) = self.get(&event.kind, event.version) else {
            return Err(format!(
                "unknown event kind `{}` version {}",
                event.kind, event.version
            ));
        };
        (schema.validate)(&event.payload)
    }
}

/// Decodes and validates one typed event payload.
fn validate_typed<T: EventData>(value: &Value) -> Result<(), String> {
    let decoded: T = serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    decoded.validate()
}

/// Built-in payload for `governance.policy.denied`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PolicyDeniedEvent {
    /// The rejected tool call.
    pub call: ToolCall,
    /// Reason supplied by the policy.
    pub reason: String,
}

impl EventData for PolicyDeniedEvent {
    const KIND: &'static str = kinds::GOVERNANCE_POLICY_DENIED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Required
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }
}

impl From<PolicyDeniedEvent> for AgentEvent {
    fn from(event: PolicyDeniedEvent) -> Self {
        Self::PolicyDenied {
            call: event.call,
            reason: event.reason,
        }
    }
}

/// Built-in payload for `governance.permission.decided`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermissionDecidedEvent {
    /// Tool call whose permission was requested.
    pub call: ToolCall,
    /// Decision returned by the gate.
    pub decision: PermissionDecision,
}

impl EventData for PermissionDecidedEvent {
    const KIND: &'static str = kinds::GOVERNANCE_PERMISSION_DECIDED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }
}

impl From<PermissionDecidedEvent> for AgentEvent {
    fn from(event: PermissionDecidedEvent) -> Self {
        Self::PermissionDecided {
            call: event.call,
            decision: event.decision,
        }
    }
}

/// Built-in payload for `governance.budget.exceeded`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BudgetExceededEvent {
    /// Kind of budget boundary.
    pub kind: BudgetKind,
    /// Human-readable explanation.
    pub message: String,
}

impl EventData for BudgetExceededEvent {
    const KIND: &'static str = kinds::GOVERNANCE_BUDGET_EXCEEDED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Required
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }
}

impl BudgetExceededEvent {
    /// Returns the replay role of this budget boundary.
    pub fn replay_role(&self) -> ReplayRole {
        if self.kind == BudgetKind::MaxRounds {
            ReplayRole::RuntimeOutput
        } else {
            ReplayRole::ObserveOnly
        }
    }
}

impl From<BudgetExceededEvent> for AgentEvent {
    fn from(event: BudgetExceededEvent) -> Self {
        Self::BudgetExceeded {
            kind: event.kind,
            message: event.message,
        }
    }
}

/// Built-in payload for `workflow.acceptance.failed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AcceptanceFailedEvent {
    /// One-based retry attempt number.
    pub attempt: u32,
    /// Feedback to inject into the conversation.
    pub feedback: String,
}

impl EventData for AcceptanceFailedEvent {
    const KIND: &'static str = kinds::WORKFLOW_ACCEPTANCE_FAILED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }

    fn validate(&self) -> Result<(), String> {
        if self.attempt == 0 {
            return Err("acceptance failure reported attempt zero".to_owned());
        }
        Ok(())
    }
}

impl From<AcceptanceFailedEvent> for AgentEvent {
    fn from(event: AcceptanceFailedEvent) -> Self {
        Self::AcceptanceFailed {
            attempt: event.attempt,
            feedback: event.feedback,
        }
    }
}

/// Built-in payload for `context.compressed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextCompressedEvent {
    /// One-based provider-call sequence within the attempt.
    pub provider_call: u64,
    /// Version of the context selection and summary strategy.
    pub strategy_version: u16,
    /// Start index, inclusive, in the uncompressed message view.
    pub range_start: u64,
    /// End index, exclusive, in the uncompressed message view.
    pub range_end: u64,
    /// Lowercase hex SHA-256 of the JSON-serialized replaced messages.
    pub replaced_digest: String,
    /// Exact content of the system message inserted in place of the range.
    pub summary: String,
    /// Lowercase hex SHA-256 of the summary content bytes.
    pub summary_digest: String,
    /// Lowercase hex SHA-256 of the JSON-serialized compressed message view.
    pub view_digest: String,
    /// Estimated prompt tokens before compression.
    pub before_tokens: u64,
    /// Estimated prompt tokens after compression.
    pub after_tokens: u64,
    /// Stable trigger reason; version 1 uses `threshold`.
    pub trigger: String,
    /// Stable identifier for the summary provider.
    pub summary_provider: String,
    /// Model that produced the summary, when the provider exposes it.
    pub summary_model: Option<String>,
}

impl EventData for ContextCompressedEvent {
    const KIND: &'static str = kinds::CONTEXT_COMPRESSED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ReplayInput
    }

    fn validate(&self) -> Result<(), String> {
        if self.provider_call == 0 {
            return Err("context-compression evidence reported provider call zero".to_owned());
        }
        if self.range_start >= self.range_end {
            return Err("context-compression evidence reported an empty replaced range".to_owned());
        }
        Ok(())
    }
}

impl From<ContextCompressedEvent> for AgentEvent {
    fn from(event: ContextCompressedEvent) -> Self {
        Self::ContextCompressed {
            provider_call: event.provider_call,
            strategy_version: event.strategy_version,
            range_start: event.range_start,
            range_end: event.range_end,
            replaced_digest: event.replaced_digest,
            summary: event.summary,
            summary_digest: event.summary_digest,
            view_digest: event.view_digest,
            before_tokens: event.before_tokens,
            after_tokens: event.after_tokens,
            trigger: event.trigger,
            summary_provider: event.summary_provider,
            summary_model: event.summary_model,
        }
    }
}

/// Built-in payload for `delegation.child.started`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChildSessionStartedEvent {
    /// Deterministic child session identifier.
    pub child_session_id: SessionId,
    /// Parent tool-call id that triggered the delegation.
    pub call_id: String,
}

impl EventData for ChildSessionStartedEvent {
    const KIND: &'static str = kinds::DELEGATION_CHILD_STARTED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }
}

impl From<ChildSessionStartedEvent> for AgentEvent {
    fn from(event: ChildSessionStartedEvent) -> Self {
        Self::ChildSessionStarted {
            child_session_id: event.child_session_id,
            call_id: event.call_id,
        }
    }
}

/// Built-in payload for `delegation.child.ended`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChildSessionEndedEvent {
    /// Deterministic child session identifier.
    pub child_session_id: SessionId,
    /// Parent tool-call id that triggered the delegation.
    pub call_id: String,
    /// Why the child stopped.
    pub reason: SessionEndReason,
    /// Model rounds the child completed.
    pub rounds: u32,
    /// Tool calls the child requested, including unknown tools.
    pub tool_calls: u32,
    /// Child tool calls whose result was an error.
    pub tool_errors: u32,
}

impl EventData for ChildSessionEndedEvent {
    const KIND: &'static str = kinds::DELEGATION_CHILD_ENDED;
    const VERSION: u16 = BUILTIN_DOMAIN_EVENT_VERSION;

    fn legacy_mirror_policy() -> LegacyMirrorPolicy {
        LegacyMirrorPolicy::Forbidden
    }

    fn replay_role() -> ReplayRole {
        ReplayRole::ObserveOnly
    }
}

impl From<ChildSessionEndedEvent> for AgentEvent {
    fn from(event: ChildSessionEndedEvent) -> Self {
        Self::ChildSessionEnded {
            child_session_id: event.child_session_id,
            call_id: event.call_id,
            reason: event.reason,
            rounds: event.rounds,
            tool_calls: event.tool_calls,
            tool_errors: event.tool_errors,
        }
    }
}

impl From<RuntimeEvent> for AgentEvent {
    fn from(event: RuntimeEvent) -> Self {
        match event {
            RuntimeEvent::SessionStarted {
                session_id,
                messages,
            } => Self::SessionStarted {
                session_id,
                messages,
            },
            RuntimeEvent::RoundStarted { round } => Self::RoundStarted { round },
            RuntimeEvent::ModelDelta { text } => Self::ModelDelta { text },
            RuntimeEvent::RoundFinished { round, usage } => Self::RoundFinished { round, usage },
            RuntimeEvent::ToolCallStarted { call } => Self::ToolCallStarted { call },
            RuntimeEvent::ToolCallFinished { result } => Self::ToolCallFinished { result },
            RuntimeEvent::Error { message } => Self::Error { message },
            RuntimeEvent::SessionEnded { session_id, reason } => {
                Self::SessionEnded { session_id, reason }
            }
        }
    }
}

impl TryFrom<AgentEvent> for RuntimeEvent {
    type Error = AgentEvent;

    fn try_from(event: AgentEvent) -> Result<Self, AgentEvent> {
        Ok(match event {
            AgentEvent::SessionStarted {
                session_id,
                messages,
            } => Self::SessionStarted {
                session_id,
                messages,
            },
            AgentEvent::RoundStarted { round } => Self::RoundStarted { round },
            AgentEvent::ModelDelta { text } => Self::ModelDelta { text },
            AgentEvent::RoundFinished { round, usage } => Self::RoundFinished { round, usage },
            AgentEvent::ToolCallStarted { call } => Self::ToolCallStarted { call },
            AgentEvent::ToolCallFinished { result } => Self::ToolCallFinished { result },
            AgentEvent::Error { message } => Self::Error { message },
            AgentEvent::SessionEnded { session_id, reason } => {
                Self::SessionEnded { session_id, reason }
            }
            other => return Err(other),
        })
    }
}

impl AgentEvent {
    /// Returns the stable kind assigned to this legacy event.
    pub fn event_kind(&self) -> EventKind {
        EventKind::new(match self {
            Self::SessionStarted { .. } => kinds::RUNTIME_SESSION_STARTED,
            Self::RoundStarted { .. } => kinds::RUNTIME_ROUND_STARTED,
            Self::ModelDelta { .. } => kinds::RUNTIME_MODEL_DELTA,
            Self::RoundFinished { .. } => kinds::RUNTIME_ROUND_FINISHED,
            Self::ToolCallStarted { .. } => kinds::RUNTIME_TOOL_STARTED,
            Self::ToolCallFinished { .. } => kinds::RUNTIME_TOOL_FINISHED,
            Self::Error { .. } => kinds::RUNTIME_ERROR,
            Self::SessionEnded { .. } => kinds::RUNTIME_SESSION_ENDED,
            Self::PolicyDenied { .. } => kinds::GOVERNANCE_POLICY_DENIED,
            Self::PermissionDecided { .. } => kinds::GOVERNANCE_PERMISSION_DECIDED,
            Self::BudgetExceeded { .. } => kinds::GOVERNANCE_BUDGET_EXCEEDED,
            Self::AcceptanceFailed { .. } => kinds::WORKFLOW_ACCEPTANCE_FAILED,
            Self::ContextCompressed { .. } => kinds::CONTEXT_COMPRESSED,
            Self::ChildSessionStarted { .. } => kinds::DELEGATION_CHILD_STARTED,
            Self::ChildSessionEnded { .. } => kinds::DELEGATION_CHILD_ENDED,
        })
    }

    /// Returns the compatibility routing descriptor used by turn journals.
    pub fn legacy_routing(&self) -> LegacyEventRouting {
        match self {
            Self::SessionStarted { session_id, .. } => LegacyEventRouting::SessionStarted {
                session_id: session_id.clone(),
            },
            Self::SessionEnded { session_id, .. } => LegacyEventRouting::SessionEnded {
                session_id: session_id.clone(),
            },
            Self::AcceptanceFailed { attempt, .. } => {
                LegacyEventRouting::AcceptanceFailure { attempt: *attempt }
            }
            Self::ChildSessionStarted {
                child_session_id,
                call_id,
            } => LegacyEventRouting::ChildStarted {
                child_session_id: child_session_id.clone(),
                call_id: call_id.clone(),
            },
            Self::ChildSessionEnded {
                child_session_id,
                call_id,
                reason,
                ..
            } => LegacyEventRouting::ChildEnded {
                child_session_id: child_session_id.clone(),
                call_id: call_id.clone(),
                reason: *reason,
            },
            Self::PermissionDecided { .. } | Self::ContextCompressed { .. } => {
                LegacyEventRouting::TraceOnlyCurrent
            }
            Self::PolicyDenied { .. }
            | Self::BudgetExceeded { .. }
            | Self::ModelDelta { .. }
            | Self::ToolCallStarted { .. }
            | Self::ToolCallFinished { .. }
            | Self::RoundStarted { .. }
            | Self::RoundFinished { .. }
            | Self::Error { .. } => LegacyEventRouting::Current,
        }
    }

    /// Validates legacy payload invariants before a journal records the event.
    pub fn validate_legacy_payload(&self) -> Result<(), String> {
        match self {
            Self::AcceptanceFailed { attempt, .. } if *attempt == 0 => {
                Err("an acceptance failure reported attempt zero".to_owned())
            }
            Self::ContextCompressed {
                provider_call,
                range_start,
                range_end,
                ..
            } => {
                if *provider_call == 0 {
                    return Err(
                        "context-compression evidence reported provider call zero".to_owned()
                    );
                }
                if range_start >= range_end {
                    return Err(
                        "context-compression evidence reported an empty replaced range".to_owned(),
                    );
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Converts this legacy event into the layered payload representation.
    ///
    /// Runtime kernel variants become [`RuntimeEvent`]; domain variants are
    /// encoded as version-1 [`DomainEvent`] payloads for compatibility.
    pub fn into_event_payload(self) -> EventPayload {
        self.try_into_event_payload().unwrap_or_else(|_| {
            EventPayload::Domain(DomainEvent::new(
                EventKind::new("legacy.event.invalid"),
                BUILTIN_DOMAIN_EVENT_VERSION,
                Value::Null,
            ))
        })
    }

    /// Converts this legacy event into a layered payload, surfacing encoding
    /// errors instead of silently producing an opaque value.
    pub fn try_into_event_payload(self) -> Result<EventPayload, EventDataError> {
        match RuntimeEvent::try_from(self.clone()) {
            Ok(runtime) => Ok(EventPayload::Runtime(runtime)),
            Err(legacy) => {
                let domain = match legacy {
                    Self::PolicyDenied { call, reason } => {
                        DomainEvent::from_typed(&PolicyDeniedEvent { call, reason })?
                    }
                    Self::PermissionDecided { call, decision } => {
                        DomainEvent::from_typed(&PermissionDecidedEvent { call, decision })?
                    }
                    Self::BudgetExceeded { kind, message } => {
                        DomainEvent::from_typed(&BudgetExceededEvent { kind, message })?
                    }
                    Self::AcceptanceFailed { attempt, feedback } => {
                        DomainEvent::from_typed(&AcceptanceFailedEvent { attempt, feedback })?
                    }
                    Self::ContextCompressed {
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
                    } => DomainEvent::from_typed(&ContextCompressedEvent {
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
                    })?,
                    Self::ChildSessionStarted {
                        child_session_id,
                        call_id,
                    } => DomainEvent::from_typed(&ChildSessionStartedEvent {
                        child_session_id,
                        call_id,
                    })?,
                    Self::ChildSessionEnded {
                        child_session_id,
                        call_id,
                        reason,
                        rounds,
                        tool_calls,
                        tool_errors,
                    } => DomainEvent::from_typed(&ChildSessionEndedEvent {
                        child_session_id,
                        call_id,
                        reason,
                        rounds,
                        tool_calls,
                        tool_errors,
                    })?,
                    Self::SessionStarted { .. }
                    | Self::RoundStarted { .. }
                    | Self::ModelDelta { .. }
                    | Self::RoundFinished { .. }
                    | Self::ToolCallStarted { .. }
                    | Self::ToolCallFinished { .. }
                    | Self::Error { .. }
                    | Self::SessionEnded { .. } => {
                        return Err(EventDataError::KindMismatch {
                            expected: "runtime event",
                            found: "runtime event could not be partitioned".to_owned(),
                        });
                    }
                };
                Ok(EventPayload::Domain(domain))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Message, PermissionDecision};
    use serde_json::json;

    #[test]
    fn runtime_and_domain_events_keep_distinct_layers() {
        let runtime = RuntimeEvent::ModelDelta {
            text: "hello".to_owned(),
        };
        let payload = EventPayload::Runtime(runtime.clone());
        assert_eq!(payload.kind(), EventKind::new(kinds::RUNTIME_MODEL_DELTA));
        assert_eq!(payload.version(), RUNTIME_EVENT_VERSION);
        assert_eq!(payload.to_legacy_agent_event(), Some(runtime.into()));

        let domain = AgentEvent::PolicyDenied {
            call: ToolCall::new("call-1", "bash", json!({"command": "true"})),
            reason: "denied".to_owned(),
        }
        .into_event_payload();
        assert!(matches!(domain, EventPayload::Domain(_)));
        assert_eq!(
            domain.kind(),
            EventKind::new(kinds::GOVERNANCE_POLICY_DENIED)
        );
        assert_eq!(domain.legacy_mirror_policy(), LegacyMirrorPolicy::Required);
        assert!(matches!(
            domain.to_legacy_agent_event(),
            Some(AgentEvent::PolicyDenied { .. })
        ));
    }

    #[test]
    fn legacy_agent_events_round_trip_through_event_envelopes() {
        let events = vec![
            AgentEvent::SessionStarted {
                session_id: SessionId::new("session-1"),
                messages: vec![Message::user("hi")],
            },
            AgentEvent::ModelDelta {
                text: "answer".to_owned(),
            },
            AgentEvent::PolicyDenied {
                call: ToolCall::new("call-1", "bash", json!({})),
                reason: "denied".to_owned(),
            },
            AgentEvent::BudgetExceeded {
                kind: BudgetKind::MaxRounds,
                message: "round cap".to_owned(),
            },
            AgentEvent::PermissionDecided {
                call: ToolCall::new("call-1", "bash", json!({})),
                decision: PermissionDecision::Allow,
            },
            AgentEvent::AcceptanceFailed {
                attempt: 1,
                feedback: "fix it".to_owned(),
            },
            AgentEvent::ChildSessionStarted {
                child_session_id: SessionId::new("child"),
                call_id: "call-1".to_owned(),
            },
            AgentEvent::SessionEnded {
                session_id: SessionId::new("session-1"),
                reason: SessionEndReason::Completed,
            },
        ];
        for event in events {
            let payload = event.clone().into_event_payload();
            let recovered = payload
                .to_legacy_agent_event()
                .expect("legacy event must decode back");
            assert_eq!(recovered, event);
        }
    }

    #[test]
    fn typed_event_schema_registry_round_trips_and_rejects_unknown_versions() {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        struct TestEvent {
            value: u32,
        }
        impl EventData for TestEvent {
            const KIND: &'static str = "test.event.sample";
            const VERSION: u16 = 2;
        }

        let typed = TestEvent { value: 7 };
        let event = DomainEvent::from_typed(&typed).expect("typed event must encode");
        let mut registry = EventRegistry::new();
        registry
            .register::<TestEvent>()
            .expect("registration must succeed");
        registry
            .get(&event.kind, event.version)
            .expect("schema must exist");
        registry.validate(&event).expect("payload must validate");
        assert_eq!(
            event.decode::<TestEvent>().expect("decode must work"),
            typed
        );

        let unknown = DomainEvent::new("test.event.unknown", 1, json!({}));
        assert!(registry.validate(&unknown).is_err());
    }

    #[test]
    fn builtin_registry_is_populated_and_rejects_kind_conflicts() {
        let registry = EventRegistry::builtin();
        for (kind, version) in [
            (kinds::GOVERNANCE_POLICY_DENIED, 1),
            (kinds::GOVERNANCE_PERMISSION_DECIDED, 1),
            (kinds::GOVERNANCE_BUDGET_EXCEEDED, 1),
            (kinds::WORKFLOW_ACCEPTANCE_FAILED, 1),
            (kinds::CONTEXT_COMPRESSED, 1),
            (kinds::DELEGATION_CHILD_STARTED, 1),
            (kinds::DELEGATION_CHILD_ENDED, 1),
        ] {
            assert!(registry.get(&EventKind::new(kind), version).is_some());
        }

        let mut duplicate = EventRegistry::builtin();
        assert!(duplicate.register::<PolicyDeniedEvent>().is_err());

        #[derive(Serialize, Deserialize)]
        struct RuntimeConflict;
        impl EventData for RuntimeConflict {
            const KIND: &'static str = "runtime.fake.event";
            const VERSION: u16 = 1;
        }
        let mut empty = EventRegistry::new();
        assert!(empty.register::<RuntimeConflict>().is_err());
        assert!(EventKind::new("Bad Kind").validate().is_err());
        assert!(EventKind::new("good.kind.v1").validate().is_ok());
    }

    #[test]
    fn builtin_registry_validates_known_and_rejects_malformed_payloads() {
        let registry = EventRegistry::builtin();
        let typed = BudgetExceededEvent {
            kind: BudgetKind::MaxRounds,
            message: "maximum rounds exceeded".to_owned(),
        };
        let event = DomainEvent::from_typed(&typed).expect("built-in event must encode");
        registry
            .validate(&event)
            .expect("built-in event must validate against the registry");

        let malformed = DomainEvent::new(
            kinds::GOVERNANCE_BUDGET_EXCEEDED,
            BUILTIN_DOMAIN_EVENT_VERSION,
            json!({"kind": "not-a-budget-kind", "message": 7}),
        );
        assert!(
            registry.validate(&malformed).is_err(),
            "malformed payload must be rejected by the registered schema"
        );
    }

    #[test]
    fn unknown_event_attribution_and_work_streams_are_serializable() {
        let envelope = EventEnvelope::new(
            EventAttribution::Work {
                stream: WorkKey::new("skill:job-1"),
            },
            EventPayload::Domain(DomainEvent::new(
                "skill.job.enqueued",
                1,
                json!({"job_key": "job-1"}),
            )),
        );
        let encoded = serde_json::to_string(&envelope).expect("envelope must serialize");
        let decoded: EventEnvelope = serde_json::from_str(&encoded).expect("envelope must decode");
        assert_eq!(decoded, envelope);
        assert_eq!(decoded.kind(), EventKind::new("skill.job.enqueued"));
        assert_eq!(decoded.payload.replay_role(), ReplayRole::NonReplayable);
    }
}
