//! Producer-side turn journal.
//!
//! [`TurnJournal`] sits on the event producer path rather than behind the
//! bounded broadcast channel. Producers await [`jessica_core::events::EventSink::emit`]
//! before broadcasting, and a single writer task coalesces consecutive trace
//! writes into barrier-aware SQLite batch transactions.
//!
//! Admission is bounded by both event slots and estimated bytes. Data events
//! use the normal budget while terminal/control events can use reserved
//! headroom, so backpressure never silently drops an accepted event and a
//! healthy writer can always receive a terminal event. A successful turn is
//! only reported after the writer commits every queued event and `turn_ended`.
//!
//! When persistence is disabled the journal is inert. The runtime still uses
//! its ordinary broadcast channel, and a pump lag keeps the pre-existing
//! warn-and-continue or silent-failure behaviour.

#![allow(deprecated)]
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jessica_core::event::{
    EventAttribution, EventEnvelope, EventPayload, LegacyEventRouting, LegacyMirrorPolicy,
};
use jessica_core::events::{EventSink, EventSinkError};
use jessica_core::trace::{TraceEvent, TracePayload, TraceTurnMode, TurnId};
use jessica_core::types::{AgentEvent, Message, SessionEndReason, SessionId};
use jessica_observability::metrics::{Counter, Gauge, Histogram, MetricsRegistry};
use jessica_runtime::ChildEventSink;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::pump::{LagHandling, PumpIntegrity, PumpOutput};
use crate::recorder::{EventJournal, RecorderError, TracedRecord};

/// Maximum number of data commands waiting for the writer.
const JOURNAL_QUEUE_CAPACITY: usize = 1024;

/// Extra command slots reserved for terminal/control events.
const JOURNAL_CONTROL_RESERVE_EVENTS: usize = 4;

/// Maximum estimated bytes queued (including the reserved control headroom).
const JOURNAL_QUEUE_BYTES: usize = 8 * 1024 * 1024;

/// Reserved byte headroom for terminal/control events.
const JOURNAL_CONTROL_RESERVE_BYTES: usize = 256 * 1024;

/// Maximum number of trace records coalesced into one commit.
const BATCH_MAX_EVENTS: usize = 128;

/// Estimated byte ceiling for one coalesced commit.
const BATCH_MAX_BYTES: usize = 512 * 1024;

/// Maximum time the writer waits to gather additional queued records.
const BATCH_LINGER: Duration = Duration::from_millis(2);

/// Maximum time to wait for a writer acknowledgement.
const JOURNAL_TIMEOUT: Duration = Duration::from_secs(30);

/// Result channel used by commands that must be durable before continuing.
type Ack = oneshot::Sender<Result<(), RecorderError>>;

/// Per-turn attribution and persistence state.
pub struct TurnJournal {
    /// Whether a real backing journal was configured.
    enabled: bool,
    /// Bounded command queue to the single writer, absent when disabled.
    sender: Option<mpsc::Sender<JournalEnvelope>>,
    /// State shared with the writer task.
    shared: Arc<JournalShared>,
    /// Byte budget shared with the writer.
    budget: Arc<JournalBudget>,
    /// Data-command slots; control/terminal commands use the channel reserve.
    data_slots: Arc<Semaphore>,
    /// Cancels the agent when recording cannot continue.
    cancel: CancellationToken,
    /// Writer task, aborted when the turn is torn down.
    writer: StdMutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Metric handles owned by one turn journal.
#[derive(Debug, Clone)]
struct JournalMetricHandles {
    /// Successfully committed batches.
    commits: Counter,
    /// Trace records committed.
    trace_events: Counter,
    /// Estimated bytes committed.
    estimated_bytes: Counter,
    /// Admissions that waited for byte capacity.
    backpressure: Counter,
    /// Number of admitted commands not yet committed.
    queue_depth: Gauge,
    /// Estimated bytes admitted but not yet committed.
    queued_bytes: Gauge,
    /// Largest committed batch event count.
    max_batch_events: Gauge,
    /// Largest committed batch byte estimate.
    max_batch_bytes: Gauge,
    /// Event count of the most recently committed batch.
    commit_batch_size: Gauge,
    /// End-to-end commit duration.
    commit_duration: Histogram,
}

impl JournalMetricHandles {
    /// Registers the journal metric handles in `registry`.
    fn from_registry(registry: &MetricsRegistry) -> Self {
        Self {
            commits: registry.counter("jessica_journal_commits_total", &[]),
            trace_events: registry.counter("jessica_journal_trace_events_total", &[]),
            estimated_bytes: registry.counter("jessica_journal_estimated_bytes_total", &[]),
            backpressure: registry.counter("jessica_journal_backpressure_total", &[]),
            queue_depth: registry.gauge("jessica_journal_queue_depth", &[]),
            queued_bytes: registry.gauge("jessica_journal_queued_bytes", &[]),
            max_batch_events: registry.gauge("jessica_journal_max_batch_events", &[]),
            max_batch_bytes: registry.gauge("jessica_journal_max_batch_bytes", &[]),
            commit_batch_size: registry.gauge("jessica_journal_commit_batch_size", &[]),
            commit_duration: registry.histogram("jessica_journal_commit_duration_ms", &[]),
        }
    }
}

/// State shared by the journal facade and its writer.
struct JournalShared {
    /// Turn lifecycle, attribution, and first-failure state.
    state: StdMutex<JournalState>,
    /// Publishes the first failure to tasks waiting on the journal.
    failure: watch::Sender<Option<String>>,
    /// Aggregated commit/batch/backpressure counters.
    metrics: JournalMetrics,
    /// Optional process-level metric handles.
    observability: Option<JournalMetricHandles>,
}

impl JournalShared {
    /// Creates empty shared state with no failure signal.
    fn new(observability: Option<JournalMetricHandles>) -> Self {
        let (failure, _) = watch::channel(None);
        Self {
            state: StdMutex::new(JournalState::default()),
            failure,
            metrics: JournalMetrics::default(),
            observability,
        }
    }
}

/// Internal counters exposed through the crate-internal stats snapshot.
#[derive(Default)]
struct JournalMetrics {
    /// Number of batches committed successfully.
    commits: AtomicU64,
    /// Number of trace records committed.
    trace_events: AtomicU64,
    /// Estimated bytes committed.
    estimated_bytes: AtomicU64,
    /// Largest observed batch event count.
    max_batch_events: AtomicU64,
    /// Largest observed batch byte estimate.
    max_batch_bytes: AtomicU64,
}

/// Snapshot of one journal's batching and backpressure counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct JournalStats {
    /// Successfully committed batches.
    pub(crate) commits: u64,
    /// Trace records committed.
    pub(crate) trace_events: u64,
    /// Estimated bytes committed.
    pub(crate) estimated_bytes: u64,
    /// Largest committed batch event count.
    pub(crate) max_batch_events: u64,
    /// Largest committed batch byte estimate.
    pub(crate) max_batch_bytes: u64,
    /// Number of admissions that had to wait for byte budget.
    pub(crate) backpressure_waits: u64,
    /// Estimated bytes currently admitted but not yet committed.
    pub(crate) queued_bytes: u64,
}

/// Mutable state protected by the journal mutex.
#[derive(Default)]
struct JournalState {
    /// Active turn identifier, absent before `begin_turn`.
    turn_id: Option<TurnId>,
    /// Attempt that owns events without an explicit session.
    current: Option<CurrentAttempt>,
    /// One-based attempt to session attribution.
    attempts: BTreeMap<u32, SessionId>,
    /// First integrity failure.
    failure: Option<String>,
    /// Whether writes must stop because the trace is already broken.
    writes_stopped: bool,
    /// Whether `turn_ended` has been committed.
    closed: bool,
    /// Child lifecycle and trajectory state keyed by
    /// `(parent_attempt, child_session, call_id)`.
    ///
    /// The attempt is part of the key so an acceptance retry may reuse the
    /// same `child_session_hash` and parent call id without colliding with the
    /// previous attempt's bracket.
    children: BTreeMap<(u32, SessionId, String), ChildBracket>,
    /// Monotonic start order for child brackets.
    next_child_ordinal: u64,
}

/// One delegated child's journal bracket.
struct ChildBracket {
    /// Parent attempt and session that owns the child.
    parent: CurrentAttempt,
    /// Whether the child's own `session_started` was recorded.
    trajectory_started: bool,
    /// Whether the child's own `session_ended` was recorded.
    trajectory_ended: bool,
    /// Whether the parent's `child_session_ended` was recorded.
    parent_ended: bool,
    /// Start order used to synthesize closures deterministically.
    started_ordinal: u64,
    /// Whether the journal closed the bracket because the parent ended
    /// abnormally, rather than the child executor reporting its own end.
    synthesized: bool,
    /// Terminal reason recorded by the child's own `session_ended`.
    trajectory_reason: Option<SessionEndReason>,
    /// Completed model rounds observed in child evidence.
    rounds: u32,
    /// Started tool calls observed in child evidence.
    tool_calls: u32,
    /// Finished tool calls whose result was an error.
    tool_errors: u32,
    /// Whether the child stopped on `maximum tool calls` before announcing the
    /// offending call.
    tool_call_limit_hit: bool,
}

impl ChildBracket {
    /// Builds the parent-side terminal event for this child.
    ///
    /// The reason is the child's own recorded terminal when it had one.
    /// Otherwise the child was dropped mid-run and `Cancelled` is the only
    /// honest report. The counts mirror the verifier's rules: completed
    /// rounds, started tool calls, error results, and the unannounced call
    /// that tripped the child's tool-call limit.
    fn synthesized_end(&self, child_session_id: &SessionId, call_id: &str) -> AgentEvent {
        let reason = self
            .trajectory_reason
            .unwrap_or(SessionEndReason::Cancelled);
        let limit_extra = u32::from(self.tool_call_limit_hit && reason == SessionEndReason::Error);
        AgentEvent::ChildSessionEnded {
            child_session_id: child_session_id.clone(),
            call_id: call_id.to_owned(),
            reason,
            rounds: self.rounds,
            tool_calls: self.tool_calls.saturating_add(limit_extra),
            tool_errors: self.tool_errors,
        }
    }
}

/// One attributed agent event ready for the writer.
struct PreparedEvent {
    /// Trace envelopes written immediately before `trace`.
    ///
    /// These are journal-synthesized closures; they are trace-only and never
    /// broadcast, but they must be durably ordered before the parent event
    /// that made them necessary.
    before: Vec<TraceEvent>,
    /// Trace envelope carrying the event and its attribution.
    trace: TraceEvent,
    /// Legacy mirror for session-scoped events.
    legacy: Option<(SessionId, AgentEvent)>,
}

/// Attempt currently receiving session-scoped events.
#[derive(Clone)]
struct CurrentAttempt {
    /// One-based attempt number.
    attempt: u32,
    /// Session created for this attempt.
    session_id: SessionId,
}

/// One operation handled by the journal writer.
enum JournalCommand {
    /// Records immutable session bootstrap messages.
    SessionStart {
        /// Session whose metadata is being recorded.
        session_id: SessionId,
        /// Bootstrap messages for the session.
        messages: Vec<Message>,
        /// Acknowledges the write.
        ack: Ack,
    },
    /// Records one trace entry and its optional legacy mirror.
    Trace {
        /// Trace entry to append.
        ///
        /// Boxed because trace payloads carry full conversations and the
        /// bounded queue stores many of these commands.
        trace: Box<TraceEvent>,
        /// Session-scoped legacy event, when the entry has one.
        ///
        /// Boxed so the bounded queue does not hold a full event payload inline
        /// for every command.
        legacy: Option<Box<(SessionId, AgentEvent)>>,
        /// Acknowledges the write when the caller must wait for it.
        ack: Option<Ack>,
    },
    /// Records synthesized trace-only entries before one traced event.
    ///
    /// A single command keeps the synthesized child closures and the parent
    /// terminal event in one queue position: the writer cannot interleave
    /// another event between them, and acquiring the queue permit before
    /// mutating journal state makes a dropped emitter leave no half-closed
    /// bracket behind.
    TraceBatch {
        /// Synthesized trace-only entries, in write order.
        before: Vec<TraceEvent>,
        /// Final trace entry to append.
        trace: Box<TraceEvent>,
        /// Session-scoped legacy event for the final entry.
        legacy: Option<Box<(SessionId, AgentEvent)>>,
    },
    /// Closes the turn trace.
    Finish {
        /// Turn being closed.
        turn_id: TurnId,
        /// Final governed reason.
        reason: SessionEndReason,
        /// Acknowledges the terminal write.
        ack: Ack,
    },
    /// Waits until every earlier command has been processed.
    Flush {
        /// Acknowledges the barrier.
        ack: Ack,
    },
    /// Stops the writer.
    Shutdown,
}

/// One accepted trace write waiting for the next batch commit.
struct PendingWrite {
    /// Trace envelope to persist.
    trace: TraceEvent,
    /// Optional legacy mirror written in the same transaction.
    legacy: Option<(SessionId, AgentEvent)>,
    /// Optional acknowledgement sent after the batch commits.
    ack: Option<Ack>,
}

/// Coalesced trace writes waiting for the writer to commit them.
struct PendingBatch {
    /// Maximum number of writes admitted to this batch.
    max_events: usize,
    /// Writes in exact producer order.
    writes: Vec<PendingWrite>,
    /// Admission resources retained until this batch commits.
    resources: Vec<JournalResources>,
    /// Conservative byte estimate for this batch.
    estimated_bytes: usize,
}

impl PendingBatch {
    /// Creates an empty batch with the given event ceiling.
    fn new(max_events: usize) -> Self {
        Self {
            max_events: max_events.max(1),
            writes: Vec::new(),
            resources: Vec::new(),
            estimated_bytes: 0,
        }
    }

    /// Returns whether no writes are queued.
    fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    /// Returns whether the batch has reached an event or byte limit.
    fn is_full(&self) -> bool {
        self.writes.len() >= self.max_events || self.estimated_bytes >= BATCH_MAX_BYTES
    }

    /// Adds one write and returns whether the batch should commit now.
    fn push(
        &mut self,
        trace: TraceEvent,
        legacy: Option<(SessionId, AgentEvent)>,
        ack: Option<Ack>,
        resources: JournalResources,
    ) -> bool {
        let estimated = estimate_trace_bytes(&trace, legacy.as_ref());
        self.estimated_bytes = self.estimated_bytes.saturating_add(estimated);
        self.writes.push(PendingWrite { trace, legacy, ack });
        self.resources.push(resources);
        self.is_full()
    }

    /// Drains queued writes into storage records, acks, and admission resources.
    fn drain(&mut self) -> (Vec<TracedRecord>, Vec<Ack>, Vec<JournalResources>) {
        let writes = std::mem::take(&mut self.writes);
        let resources = std::mem::take(&mut self.resources);
        self.estimated_bytes = 0;
        let mut records = Vec::with_capacity(writes.len());
        let mut acks = Vec::new();
        for write in writes {
            if let Some(ack) = write.ack {
                acks.push(ack);
            }
            records.push(TracedRecord {
                trace: write.trace,
                legacy: write.legacy,
            });
        }
        (records, acks, resources)
    }
}

/// Returns a conservative byte estimate for one agent event.
fn estimate_agent_event_bytes(event: &AgentEvent) -> usize {
    const BASE: usize = 256;
    match event {
        AgentEvent::SessionStarted { messages, .. } => BASE.saturating_add(
            messages
                .iter()
                .map(estimate_message_bytes)
                .fold(0usize, usize::saturating_add),
        ),
        AgentEvent::ModelDelta { text } => BASE.saturating_add(text.len()),
        AgentEvent::ToolCallStarted { call } => BASE.saturating_add(estimate_tool_call_bytes(call)),
        AgentEvent::ToolCallFinished { result } => BASE
            .saturating_add(result.tool_call_id.len())
            .saturating_add(result.content.len()),
        AgentEvent::PolicyDenied { call, reason } => BASE
            .saturating_add(estimate_tool_call_bytes(call))
            .saturating_add(reason.len()),
        AgentEvent::BudgetExceeded { message, .. } => BASE.saturating_add(message.len()),
        AgentEvent::AcceptanceFailed { feedback, .. } => BASE.saturating_add(feedback.len()),
        AgentEvent::Error { message } => BASE.saturating_add(message.len()),
        AgentEvent::SessionEnded { .. }
        | AgentEvent::RoundStarted { .. }
        | AgentEvent::RoundFinished { .. } => BASE,
        AgentEvent::PermissionDecided { call, .. } => {
            BASE.saturating_add(estimate_tool_call_bytes(call))
        }
        AgentEvent::ChildSessionStarted {
            child_session_id,
            call_id,
        } => BASE
            .saturating_add(child_session_id.as_str().len())
            .saturating_add(call_id.len()),
        AgentEvent::ChildSessionEnded {
            child_session_id,
            call_id,
            ..
        } => BASE
            .saturating_add(child_session_id.as_str().len())
            .saturating_add(call_id.len()),
        AgentEvent::ContextCompressed {
            replaced_digest,
            summary,
            summary_digest,
            view_digest,
            trigger,
            summary_provider,
            summary_model,
            ..
        } => BASE
            .saturating_add(replaced_digest.len())
            .saturating_add(summary.len())
            .saturating_add(summary_digest.len())
            .saturating_add(view_digest.len())
            .saturating_add(trigger.len())
            .saturating_add(summary_provider.len())
            .saturating_add(summary_model.as_ref().map_or(0, String::len)),
    }
}

/// Returns a conservative byte estimate for one message.
fn estimate_message_bytes(message: &Message) -> usize {
    const BASE: usize = 128;
    let calls = message
        .tool_calls
        .iter()
        .map(estimate_tool_call_bytes)
        .fold(0usize, usize::saturating_add);
    BASE.saturating_add(message.content.len())
        .saturating_add(message.tool_call_id.as_ref().map_or(0, String::len))
        .saturating_add(calls)
}

/// Returns a conservative byte estimate for one tool call.
fn estimate_tool_call_bytes(call: &jessica_core::types::ToolCall) -> usize {
    const BASE: usize = 96;
    BASE.saturating_add(call.id.len())
        .saturating_add(call.name.len())
        .saturating_add(call.arguments.to_string().len())
}

/// Returns a conservative byte estimate for one trace envelope and legacy mirror.
fn estimate_trace_bytes(trace: &TraceEvent, legacy: Option<&(SessionId, AgentEvent)>) -> usize {
    const ENVELOPE: usize = 256;
    let payload = match &trace.payload {
        TracePayload::Agent { event } | TracePayload::ChildAgent { event, .. } => {
            estimate_agent_event_bytes(event)
        }
        TracePayload::TurnStarted { messages, .. } => messages
            .iter()
            .map(estimate_message_bytes)
            .fold(0usize, usize::saturating_add),
        TracePayload::Event {
            event_kind,
            payload,
            ..
        } => event_kind
            .as_str()
            .len()
            .saturating_add(payload.to_string().len()),
        TracePayload::TurnEnded { .. } | TracePayload::Gap { .. } => 0,
    };
    let legacy_bytes = legacy.map_or(0, |(session_id, event)| {
        session_id
            .as_str()
            .len()
            .saturating_add(estimate_agent_event_bytes(event))
    });
    ENVELOPE
        .saturating_add(payload)
        .saturating_add(legacy_bytes)
}

/// Encodes one legacy agent event into the unified v5 trace payload.
fn trace_event_for_agent(
    turn_id: TurnId,
    attempt: Option<u32>,
    session_id: Option<SessionId>,
    event: &AgentEvent,
) -> Result<TraceEvent, String> {
    let payload =
        TracePayload::from_agent_event(event.clone()).map_err(|error| error.to_string())?;
    Ok(TraceEvent::new(turn_id, attempt, session_id, payload))
}

/// Byte and lifecycle state for the bounded journal admission budget.
struct JournalBudget {
    /// Hard byte ceiling including control reserve.
    max_bytes: usize,
    /// Byte headroom reserved for control/terminal events.
    reserve_bytes: usize,
    /// Current admission state.
    state: StdMutex<BudgetState>,
    /// Wakes producers when bytes are released or the budget closes.
    notify: Notify,
    /// Number of admissions that had to wait for capacity.
    backpressure_waits: AtomicU64,
    /// Number of admitted commands not yet committed.
    queued_events: AtomicU64,
    /// Optional process-level metric handles.
    observability: Option<JournalMetricHandles>,
}

/// Mutable byte-budget state.
#[derive(Default)]
struct BudgetState {
    /// Estimated bytes admitted but not yet committed.
    used_bytes: usize,
    /// Whether the writer has stopped accepting events.
    closed: bool,
}

/// RAII reservation for admitted bytes.
struct JournalBudgetGuard {
    /// Budget to release on drop.
    budget: Arc<JournalBudget>,
    /// Estimated bytes reserved by this guard.
    bytes: usize,
}

impl Drop for JournalBudgetGuard {
    fn drop(&mut self) {
        let used_bytes = {
            let mut state = self
                .budget
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.used_bytes = state.used_bytes.saturating_sub(self.bytes);
            state.used_bytes
        };
        let queued = self
            .budget
            .queued_events
            .fetch_sub(1, Ordering::Relaxed)
            .saturating_sub(1);
        if let Some(metrics) = &self.budget.observability {
            metrics
                .queued_bytes
                .set(i64::try_from(used_bytes).unwrap_or(i64::MAX));
            metrics
                .queue_depth
                .set(i64::try_from(queued).unwrap_or(i64::MAX));
        }
        self.budget.notify.notify_waiters();
    }
}

impl JournalBudget {
    /// Creates a byte budget with optional control-event headroom.
    fn new(
        max_bytes: usize,
        reserve_bytes: usize,
        observability: Option<JournalMetricHandles>,
    ) -> Arc<Self> {
        Arc::new(Self {
            max_bytes,
            reserve_bytes: reserve_bytes.min(max_bytes),
            state: StdMutex::new(BudgetState::default()),
            notify: Notify::new(),
            backpressure_waits: AtomicU64::new(0),
            queued_events: AtomicU64::new(0),
            observability,
        })
    }

    /// Waits for enough capacity and returns an RAII reservation.
    async fn acquire(
        self: &Arc<Self>,
        bytes: usize,
        control: bool,
    ) -> Result<JournalBudgetGuard, RecorderError> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.closed {
                    return Err(integrity("the journal writer is not accepting events"));
                }
                let limit = if control {
                    self.max_bytes
                } else {
                    self.max_bytes.saturating_sub(self.reserve_bytes)
                };
                let fits = state.used_bytes.saturating_add(bytes) <= limit
                    || (state.used_bytes == 0 && bytes > limit);
                if fits {
                    state.used_bytes = state.used_bytes.saturating_add(bytes);
                    let used_bytes = state.used_bytes;
                    drop(state);
                    let queued = self.queued_events.fetch_add(1, Ordering::Relaxed) + 1;
                    if let Some(metrics) = &self.observability {
                        metrics
                            .queued_bytes
                            .set(i64::try_from(used_bytes).unwrap_or(i64::MAX));
                        metrics
                            .queue_depth
                            .set(i64::try_from(queued).unwrap_or(i64::MAX));
                    }
                    return Ok(JournalBudgetGuard {
                        budget: Arc::clone(self),
                        bytes,
                    });
                }
            }
            self.backpressure_waits.fetch_add(1, Ordering::SeqCst);
            if let Some(metrics) = &self.observability {
                metrics.backpressure.increment();
            }
            notified.await;
        }
    }

    /// Returns the estimated bytes currently admitted but not committed.
    fn used_bytes(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .used_bytes as u64
    }

    /// Stops accepting events and wakes all blocked producers.
    fn close(&self) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .closed = true;
        self.notify.notify_waiters();
    }
}

/// Resources owned by one admitted command until the writer finishes it.
#[derive(Default)]
struct JournalResources {
    /// Byte reservation released after commit/failure.
    _budget: Option<JournalBudgetGuard>,
    /// Data queue slot released after commit/failure.
    _slot: Option<OwnedSemaphorePermit>,
}

/// Command plus its admission resources.
struct JournalEnvelope {
    /// Journal command to process.
    command: JournalCommand,
    /// Admission resources retained until the command is committed or fails.
    resources: JournalResources,
}

/// A reserved channel slot and admission resources ready to receive a command.
struct CommandReservation<'a> {
    /// Reserved queue slot.
    permit: mpsc::Permit<'a, JournalEnvelope>,
    /// Admission resources transferred with the command.
    resources: JournalResources,
}

impl CommandReservation<'_> {
    /// Enqueues `command` with its reserved resources.
    fn send(self, command: JournalCommand) {
        self.permit.send(JournalEnvelope {
            command,
            resources: self.resources,
        });
    }
}

/// Returns whether an event may use the reserved control/terminal capacity.
fn is_control_event(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::SessionEnded { .. }
            | AgentEvent::BudgetExceeded { .. }
            | AgentEvent::Error { .. }
            | AgentEvent::AcceptanceFailed { .. }
            | AgentEvent::ChildSessionEnded { .. }
    )
}

impl TurnJournal {
    /// Creates a journal for one turn.
    ///
    /// When `journal` is `None` the returned journal is inert and
    /// [`TurnJournal::sink`] returns `None`, preserving the no-persistence
    /// behaviour of the CLI.
    pub fn new(journal: Option<Arc<dyn EventJournal>>, cancel: CancellationToken) -> Arc<Self> {
        Self::with_capacity(journal, cancel, JOURNAL_QUEUE_CAPACITY)
    }

    /// Creates a journal with optional process-level metric handles.
    pub(crate) fn with_metrics(
        journal: Option<Arc<dyn EventJournal>>,
        cancel: CancellationToken,
        metrics: Option<MetricsRegistry>,
    ) -> Arc<Self> {
        Self::with_limits_and_metrics(
            journal,
            cancel,
            JOURNAL_QUEUE_CAPACITY,
            JOURNAL_QUEUE_BYTES,
            metrics,
        )
    }

    /// Creates a journal with an explicit queue capacity.
    ///
    /// Small capacities are used by behavior tests to force backpressure.
    pub(crate) fn with_capacity(
        journal: Option<Arc<dyn EventJournal>>,
        cancel: CancellationToken,
        capacity: usize,
    ) -> Arc<Self> {
        Self::with_limits(journal, cancel, capacity, JOURNAL_QUEUE_BYTES)
    }

    /// Creates a journal with explicit command-slot and byte ceilings.
    ///
    /// Small limits are used by behavior tests to force byte or slot
    /// backpressure without allocating large payloads.
    pub(crate) fn with_limits(
        journal: Option<Arc<dyn EventJournal>>,
        cancel: CancellationToken,
        capacity: usize,
        max_bytes: usize,
    ) -> Arc<Self> {
        Self::with_limits_and_metrics(journal, cancel, capacity, max_bytes, None)
    }

    /// Creates a journal with explicit limits and optional metric handles.
    fn with_limits_and_metrics(
        journal: Option<Arc<dyn EventJournal>>,
        cancel: CancellationToken,
        capacity: usize,
        max_bytes: usize,
        metrics: Option<MetricsRegistry>,
    ) -> Arc<Self> {
        let enabled = journal.is_some();
        let observability = if enabled {
            metrics.as_ref().map(JournalMetricHandles::from_registry)
        } else {
            None
        };
        let shared = Arc::new(JournalShared::new(observability.clone()));
        let data_capacity = capacity.max(1);
        let budget = JournalBudget::new(max_bytes, JOURNAL_CONTROL_RESERVE_BYTES, observability);
        let data_slots = Arc::new(Semaphore::new(data_capacity));
        let (sender, writer) = match journal {
            Some(journal) => {
                let (sender, receiver) =
                    mpsc::channel(data_capacity.saturating_add(JOURNAL_CONTROL_RESERVE_EVENTS));
                let handle = tokio::spawn(writer_loop(
                    journal,
                    receiver,
                    Arc::clone(&shared),
                    cancel.clone(),
                    BATCH_MAX_EVENTS.min(data_capacity),
                    Arc::clone(&budget),
                    Arc::clone(&data_slots),
                ));
                (Some(sender), Some(handle))
            }
            None => (None, None),
        };
        Arc::new(Self {
            enabled,
            sender,
            shared,
            budget,
            data_slots,
            cancel,
            writer: StdMutex::new(writer),
        })
    }

    /// Returns whether persistence is enabled for this turn.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Returns the producer-side sink, when persistence is enabled.
    pub fn sink(self: &Arc<Self>) -> Option<Arc<dyn EventSink>> {
        self.enabled.then(|| Arc::clone(self) as Arc<dyn EventSink>)
    }

    /// Returns the child-event sink, when persistence is enabled.
    ///
    /// The runtime attaches this to delegated child loops so their internal
    /// events become evidence under the parent turn's trace.
    pub fn child_sink(self: &Arc<Self>) -> Option<Arc<dyn ChildEventSink>> {
        self.enabled
            .then(|| Arc::clone(self) as Arc<dyn ChildEventSink>)
    }

    /// Returns the first integrity failure, if any.
    pub fn integrity_failure(&self) -> Option<String> {
        self.lock_state().failure.clone()
    }

    /// Returns a crate-internal snapshot of batching and backpressure metrics.
    pub(crate) fn stats(&self) -> JournalStats {
        let metrics = &self.shared.metrics;
        JournalStats {
            commits: metrics.commits.load(Ordering::SeqCst),
            trace_events: metrics.trace_events.load(Ordering::SeqCst),
            estimated_bytes: metrics.estimated_bytes.load(Ordering::SeqCst),
            max_batch_events: metrics.max_batch_events.load(Ordering::SeqCst),
            max_batch_bytes: metrics.max_batch_bytes.load(Ordering::SeqCst),
            backpressure_waits: self.budget.backpressure_waits.load(Ordering::SeqCst),
            queued_bytes: self.budget.used_bytes(),
        }
    }

    /// Completes when the journal has recorded its first failure.
    ///
    /// Returns immediately when a failure already exists. The future is used by
    /// attempt orchestration to stop waiting for a broadcast terminal event
    /// that the sink deliberately suppressed.
    pub async fn failure_signal(&self) {
        let mut receiver = self.shared.failure.subscribe();
        if receiver.borrow().is_some() {
            return;
        }
        while receiver.changed().await.is_ok() {
            if receiver.borrow().is_some() {
                return;
            }
        }
    }

    /// Marks the turn trace as failed and cancels the agent.
    ///
    /// `stop_writes` is true for storage and attribution failures, and false
    /// for an observer gap: after a gap the produced events are still recorded,
    /// but the turn can never close successfully.
    pub fn fail_integrity(&self, cause: String, stop_writes: bool) {
        if !self.enabled {
            return;
        }
        record_failure(&self.shared, &self.cancel, cause, stop_writes);
    }

    /// Starts the turn trace with its `turn_started` entry.
    ///
    /// The acknowledgement is the ordering barrier: no attempt may start until
    /// `turn_started` is durable.
    pub async fn begin_turn(
        &self,
        turn_id: TurnId,
        mode: TraceTurnMode,
        messages: Vec<Message>,
        first_session: SessionId,
    ) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        self.ensure_writable()?;
        {
            let state = self.lock_state();
            if state.turn_id.is_some() {
                return Err(integrity("the turn trace has already started"));
            }
        }

        let trace = TraceEvent::new(
            turn_id.clone(),
            None,
            Some(first_session),
            TracePayload::TurnStarted { mode, messages },
        );
        self.send_trace_ack(trace, None).await?;

        self.lock_state().turn_id = Some(turn_id);
        Ok(())
    }

    /// Records immutable bootstrap messages for one attempt or outer session.
    pub async fn record_session_start(
        &self,
        session_id: &SessionId,
        messages: &[Message],
    ) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        self.ensure_writable()?;

        let (ack, receiver) = oneshot::channel();
        self.send(JournalCommand::SessionStart {
            session_id: session_id.clone(),
            messages: messages.to_vec(),
            ack,
        })
        .await?;
        self.await_ack(receiver).await
    }

    /// Attributes an attempt number to its session before the attempt starts.
    ///
    /// The mapping survives the attempt's terminal event so a later acceptance
    /// failure can be attributed to the attempt it judged.
    pub fn begin_attempt(&self, attempt: u32, session_id: &SessionId) -> Result<(), RecorderError> {
        if attempt == 0 {
            return Err(integrity("attempt numbers start at one"));
        }

        let mut state = self.lock_state();
        if let Some(cause) = &state.failure {
            return Err(integrity(cause));
        }
        if state.writes_stopped {
            return Err(integrity("trace writes have stopped"));
        }
        if state.closed {
            return Err(integrity("the turn trace is already closed"));
        }
        if self.enabled && state.turn_id.is_none() {
            return Err(integrity("an attempt started before the turn trace"));
        }
        if let Some(existing) = state.attempts.get(&attempt)
            && existing != session_id
        {
            return Err(integrity(format!(
                "attempt {attempt} was already attributed to session `{existing}`"
            )));
        }
        state.attempts.insert(attempt, session_id.clone());
        state.current = Some(CurrentAttempt {
            attempt,
            session_id: session_id.clone(),
        });
        Ok(())
    }

    /// Records the outer session's metadata and terminal pair.
    ///
    /// Both entries are committed before the caller broadcasts them. The outer
    /// session has no attempt: it carries the governed turn's final reason,
    /// while each attempt keeps its own terminal event.
    pub async fn record_outer_session(
        &self,
        session_id: &SessionId,
        reason: SessionEndReason,
    ) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        self.ensure_writable()?;
        self.record_session_start(session_id, &[]).await?;

        let turn_id = self
            .lock_state()
            .turn_id
            .clone()
            .ok_or_else(|| integrity("the turn trace was never started"))?;
        let started = AgentEvent::SessionStarted {
            session_id: session_id.clone(),
            messages: Vec::new(),
        };
        let ended = AgentEvent::SessionEnded {
            session_id: session_id.clone(),
            reason,
        };
        let started_trace =
            trace_event_for_agent(turn_id.clone(), None, Some(session_id.clone()), &started)
                .map_err(integrity)?;
        let ended_trace = trace_event_for_agent(turn_id, None, Some(session_id.clone()), &ended)
            .map_err(integrity)?;

        self.send_trace_ack(started_trace, Some((session_id.clone(), started)))
            .await?;
        self.send_trace_ack(ended_trace, Some((session_id.clone(), ended)))
            .await
    }

    /// Commits every queued event and the terminal `turn_ended` marker.
    ///
    /// Only after the writer acknowledges this command is the turn considered
    /// successful. Any earlier write failure or a pre-existing integrity
    /// failure refuses the close.
    pub async fn finish_turn(&self, reason: SessionEndReason) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        self.ensure_writable()?;
        let turn_id = self
            .lock_state()
            .turn_id
            .clone()
            .ok_or_else(|| integrity("the turn trace was never started"))?;
        {
            let state = self.lock_state();
            if let Some(((attempt, child, call), _)) = state
                .children
                .iter()
                .find(|(_, bracket)| !bracket.parent_ended)
            {
                return Err(integrity(format!(
                    "child session `{child}` for call `{call}` in attempt {attempt} was never ended"
                )));
            }
        }

        let (ack, receiver) = oneshot::channel();
        self.send(JournalCommand::Finish {
            turn_id,
            reason,
            ack,
        })
        .await?;
        self.await_ack(receiver).await?;

        let mut state = self.lock_state();
        state.closed = true;
        state.writes_stopped = true;
        Ok(())
    }

    /// Waits until the writer has processed every earlier command.
    ///
    /// Unlike [`TurnJournal::finish_turn`], this is allowed after an integrity
    /// failure: it persists the events already captured for a turn that will
    /// remain unclosed.
    pub async fn flush(&self) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        let (ack, receiver) = oneshot::channel();
        self.send(JournalCommand::Flush { ack }).await?;
        self.await_ack(receiver).await
    }

    /// Stops the writer task.
    ///
    /// Successful turns have already received their terminal acknowledgement.
    /// Failure paths flush first when they want to preserve captured events.
    pub fn shutdown(&self) {
        self.budget.close();
        self.data_slots.close();
        if let Some(sender) = &self.sender {
            let _ = sender.try_send(JournalEnvelope {
                command: JournalCommand::Shutdown,
                resources: JournalResources::default(),
            });
        }
        let mut writer = self
            .writer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(handle) = writer.take() {
            handle.abort();
        }
    }

    /// Stops the writer task and waits for it to release the journal handle.
    ///
    /// The writer owns an `Arc<dyn EventJournal>`. Aborting its task without
    /// waiting can leave that handle alive until the Tokio runtime is dropped,
    /// which in turn keeps the SQLite `EventStore` from checkpointing its WAL
    /// before a CLI process exits. This method sends the shutdown command,
    /// waits a bounded time for the writer to finish, and aborts it on timeout
    /// so the future is dropped before the caller returns.
    pub async fn shutdown_and_wait(&self) {
        if let Some(sender) = &self.sender {
            let _ = sender.try_send(JournalEnvelope {
                command: JournalCommand::Shutdown,
                resources: JournalResources::default(),
            });
        }
        let handle = {
            let mut writer = self
                .writer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            writer.take()
        };
        if let Some(mut handle) = handle
            && tokio::time::timeout(std::time::Duration::from_secs(5), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let stats = self.stats();
        tracing::debug!(
            commits = stats.commits,
            trace_events = stats.trace_events,
            estimated_bytes = stats.estimated_bytes,
            max_batch_events = stats.max_batch_events,
            max_batch_bytes = stats.max_batch_bytes,
            backpressure_waits = stats.backpressure_waits,
            queued_bytes = stats.queued_bytes,
            "turn journal shutdown"
        );
    }

    /// Attributes and enqueues one agent event.
    ///
    /// A queue permit is acquired before the journal state is prepared. The
    /// preparation and the enqueue then run without an await point in between,
    /// so dropping the emitter can never leave state that claims an event the
    /// writer never received. This matters most for child brackets: a bracket
    /// that looked closed while its terminal event was lost would be
    /// unverifiable.
    async fn record_agent_event(&self, event: AgentEvent) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        let Some(reservation) = self.reserve_command(&event).await? else {
            return Ok(());
        };

        let prepared = match self.prepare_event(&event) {
            Ok(Some(prepared)) => prepared,
            // A late duplicate lifecycle event for a bracket the journal
            // already synthesized is dropped without touching the trace.
            Ok(None) => return Ok(()),
            Err(cause) => {
                // A completed turn rejects late events without retroactively
                // marking the committed trace as failed.
                if !self.lock_state().closed {
                    self.fail_integrity(cause.clone(), true);
                }
                return Err(integrity(cause));
            }
        };
        let PreparedEvent {
            before,
            trace,
            legacy,
        } = prepared;

        let command = if before.is_empty() {
            JournalCommand::Trace {
                trace: Box::new(trace),
                legacy: legacy.map(Box::new),
                ack: None,
            }
        } else {
            JournalCommand::TraceBatch {
                before,
                trace: Box::new(trace),
                legacy: legacy.map(Box::new),
            }
        };
        reservation.send(command);
        Ok(())
    }

    /// Attributes and enqueues one event emitted inside a delegated child.
    ///
    /// Child events are trace-only: they never enter the legacy event log, and
    /// the child's own session has no attempt attribution. The entry is nested
    /// under the parent attempt and the child session. Events that arrive after
    /// the journal synthesized this bracket's closure are dropped: the runtime
    /// may lose the race, but the trace must not gain a second terminal.
    async fn record_child_event(
        &self,
        child_session_id: SessionId,
        call_id: String,
        event: AgentEvent,
    ) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        let Some(reservation) = self.reserve_command(&event).await? else {
            return Ok(());
        };

        let trace = match self.prepare_child_event(&child_session_id, &call_id, &event) {
            Ok(Some(trace)) => trace,
            Ok(None) => return Ok(()),
            Err(cause) => {
                if !self.lock_state().closed {
                    self.fail_integrity(cause.clone(), true);
                }
                return Err(integrity(cause));
            }
        };

        reservation.send(JournalCommand::Trace {
            trace: Box::new(trace),
            legacy: None,
            ack: None,
        });
        Ok(())
    }

    /// Builds the trace envelope for one child event.
    ///
    /// Returns `Ok(None)` when the event belongs to a bracket the journal
    /// already closed after an abnormal parent end. Such events lose a race
    /// with cancellation; they must not reopen or duplicate the bracket.
    fn prepare_child_event(
        &self,
        child_session_id: &SessionId,
        call_id: &str,
        event: &AgentEvent,
    ) -> Result<Option<TraceEvent>, String> {
        let mut state = self.lock_state();
        if state.children.iter().any(|((_, child, call), bracket)| {
            child == child_session_id && call == call_id && bracket.synthesized
        }) {
            return Ok(None);
        }
        if state.closed {
            return Err("the turn trace is already closed".to_owned());
        }
        if state.writes_stopped {
            return Err(state
                .failure
                .clone()
                .unwrap_or_else(|| "trace writes have stopped".to_owned()));
        }
        let turn_id = state
            .turn_id
            .clone()
            .ok_or_else(|| "a child event arrived before the turn trace started".to_owned())?;

        let active_parent = state.current.clone().ok_or_else(|| {
            format!(
                "child session `{child_session_id}` emitted an event with no active parent session"
            )
        })?;
        let key = (
            active_parent.attempt,
            child_session_id.clone(),
            call_id.to_owned(),
        );
        let other_attempt = state
            .children
            .iter()
            .find(|((_, child, call), _)| child == child_session_id && call == call_id)
            .map(|((attempt, _, _), _)| *attempt);
        let bracket = match state.children.get_mut(&key) {
            Some(bracket) => bracket,
            None => {
                if let Some(other) = other_attempt {
                    return Err(format!(
                        "child session `{child_session_id}` emitted an event while attempt {} \
                         was active instead of its parent attempt {other}",
                        active_parent.attempt
                    ));
                }
                return Err(format!(
                    "child session `{child_session_id}` for call `{call_id}` emitted an event \
                     without a matching start"
                ));
            }
        };
        if bracket.parent_ended {
            return Err(format!(
                "child session `{child_session_id}` for call `{call_id}` emitted an event \
                 after it was ended"
            ));
        }
        if active_parent.attempt != bracket.parent.attempt
            || active_parent.session_id != bracket.parent.session_id
        {
            return Err(format!(
                "child session `{child_session_id}` emitted an event while attempt {} \
                 session `{}` was active instead of its parent attempt {} session `{}`",
                active_parent.attempt,
                active_parent.session_id,
                bracket.parent.attempt,
                bracket.parent.session_id
            ));
        }

        match event {
            AgentEvent::SessionStarted { session_id, .. } => {
                if session_id != child_session_id {
                    return Err(format!(
                        "child session `{child_session_id}` started as `{session_id}`"
                    ));
                }
                if bracket.trajectory_started {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` started twice"
                    ));
                }
                bracket.trajectory_started = true;
            }
            AgentEvent::SessionEnded { session_id, reason } => {
                if session_id != child_session_id {
                    return Err(format!(
                        "child session `{child_session_id}` ended as `{session_id}`"
                    ));
                }
                if !bracket.trajectory_started {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` ended before \
                         it started"
                    ));
                }
                if bracket.trajectory_ended {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` ended twice"
                    ));
                }
                bracket.trajectory_ended = true;
                bracket.trajectory_reason = Some(*reason);
            }
            AgentEvent::ChildSessionStarted { .. }
            | AgentEvent::ChildSessionEnded { .. }
            | AgentEvent::PermissionDecided { .. }
            | AgentEvent::ContextCompressed { .. }
            | AgentEvent::AcceptanceFailed { .. }
            | AgentEvent::PolicyDenied { .. } => {
                return Err(format!(
                    "child session `{child_session_id}` emitted a parent-only event: {event:?}"
                ));
            }
            _ => {
                if !bracket.trajectory_started || bracket.trajectory_ended {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` emitted an \
                         event outside its session bracket: {event:?}"
                    ));
                }
                match event {
                    AgentEvent::RoundFinished { .. } => {
                        bracket.rounds = bracket.rounds.saturating_add(1);
                    }
                    AgentEvent::ToolCallStarted { .. } => {
                        bracket.tool_calls = bracket.tool_calls.saturating_add(1);
                    }
                    AgentEvent::ToolCallFinished { result } if result.is_error => {
                        bracket.tool_errors = bracket.tool_errors.saturating_add(1);
                    }
                    AgentEvent::Error { message }
                        if message.starts_with("maximum tool calls (")
                            && message.ends_with(") exceeded") =>
                    {
                        bracket.tool_call_limit_hit = true;
                    }
                    _ => {}
                }
            }
        }

        let trace = trace_event_for_agent(
            turn_id,
            Some(bracket.parent.attempt),
            Some(child_session_id.clone()),
            event,
        )?;
        Ok(Some(trace.with_parent_call_id(call_id.to_owned())))
    }

    /// Builds the trace envelope and legacy mirror for one event.
    ///
    /// Lifecycle routing comes from the legacy compatibility descriptor rather
    /// than a second match over every [`AgentEvent`] variant. New domain
    /// events bypass this method through [`TurnJournal::record_event_envelope`]
    /// and therefore never grow the center of the journal.
    fn prepare_event(&self, event: &AgentEvent) -> Result<Option<PreparedEvent>, String> {
        event.validate_legacy_payload()?;
        let routing = event.legacy_routing();
        let mut state = self.lock_state();
        // A duplicate parent-side end for a bracket the journal already
        // synthesized is dropped, even after the turn closed: the runtime may
        // lose the cancellation race, but the trace must not gain a second
        // terminal.
        if let LegacyEventRouting::ChildEnded {
            child_session_id,
            call_id,
            ..
        } = &routing
            && state.children.iter().any(|((_, child, call), bracket)| {
                child == child_session_id && call == call_id && bracket.synthesized
            })
        {
            return Ok(None);
        }
        if state.closed {
            return Err("the turn trace is already closed".to_owned());
        }
        if state.writes_stopped {
            // A storage failure takes precedence over the generic marker so
            // the producer sees the original cause.
            return Err(state
                .failure
                .clone()
                .unwrap_or_else(|| "trace writes have stopped".to_owned()));
        }
        // A non-stopping failure (an observer gap) still permits recording:
        // the producer stream is the authoritative trace, and the turn will
        // fail later because it can never close.
        let turn_id = state
            .turn_id
            .clone()
            .ok_or_else(|| "an event arrived before the turn trace started".to_owned())?;

        match routing {
            LegacyEventRouting::AcceptanceFailure { attempt } => {
                let session_id = state.attempts.get(&attempt).cloned().ok_or_else(|| {
                    format!("acceptance failure for attempt {attempt} has no attributed session")
                })?;
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(turn_id, Some(attempt), Some(session_id), event)?,
                    legacy: None,
                }))
            }
            LegacyEventRouting::SessionStarted { session_id } => {
                let attempt = attempt_for_session(&state, &session_id).ok_or_else(|| {
                    format!("session `{session_id}` started without an attributed attempt")
                })?;
                if let Some(current) = &state.current
                    && current.session_id != session_id
                {
                    return Err(format!(
                        "session `{session_id}` started while `{}` was active",
                        current.session_id
                    ));
                }
                state.current = Some(CurrentAttempt {
                    attempt,
                    session_id: session_id.clone(),
                });
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(attempt),
                        Some(session_id.clone()),
                        event,
                    )?,
                    legacy: Some((session_id, event.clone())),
                }))
            }
            LegacyEventRouting::SessionEnded { session_id } => {
                let attempt = attempt_for_session(&state, &session_id).ok_or_else(|| {
                    format!("session `{session_id}` ended without an attributed attempt")
                })?;
                if let Some(current) = &state.current
                    && current.session_id != session_id
                {
                    return Err(format!(
                        "session `{session_id}` ended while `{}` was active",
                        current.session_id
                    ));
                }
                let mut open: Vec<(u64, (u32, SessionId, String))> = state
                    .children
                    .iter()
                    .filter(|(_, bracket)| {
                        bracket.parent.attempt == attempt
                            && bracket.parent.session_id == session_id
                            && !bracket.parent_ended
                    })
                    .map(|(key, bracket)| (bracket.started_ordinal, key.clone()))
                    .collect();
                open.sort_by_key(|(ordinal, _)| *ordinal);
                let mut before = Vec::new();
                // A parent tool timeout can drop an in-flight child while the
                // parent continues and completes; a cancelled or failed parent
                // drops its children before they can emit a terminal. In every
                // case close each open bracket exactly once, in start order,
                // with the reason the child already recorded or with
                // cancellation. Never invent normal completion.
                for (_, key) in open {
                    if let Some(bracket) = state.children.get_mut(&key) {
                        let synthesized = bracket.synthesized_end(&key.1, &key.2);
                        bracket.parent_ended = true;
                        bracket.synthesized = true;
                        before.push(trace_event_for_agent(
                            turn_id.clone(),
                            Some(attempt),
                            Some(session_id.clone()),
                            &synthesized,
                        )?);
                    }
                }
                state.current = None;
                Ok(Some(PreparedEvent {
                    before,
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(attempt),
                        Some(session_id.clone()),
                        event,
                    )?,
                    legacy: Some((session_id, event.clone())),
                }))
            }
            LegacyEventRouting::ChildStarted {
                child_session_id,
                call_id,
            } => {
                let current = state
                    .current
                    .clone()
                    .ok_or_else(|| "an event arrived with no active session".to_owned())?;
                let key = (current.attempt, child_session_id.clone(), call_id.clone());
                if state.children.contains_key(&key) {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` started twice"
                    ));
                }
                let started_ordinal = state.next_child_ordinal;
                state.next_child_ordinal = state.next_child_ordinal.saturating_add(1);
                state.children.insert(
                    key,
                    ChildBracket {
                        parent: current.clone(),
                        trajectory_started: false,
                        trajectory_ended: false,
                        parent_ended: false,
                        started_ordinal,
                        synthesized: false,
                        trajectory_reason: None,
                        rounds: 0,
                        tool_calls: 0,
                        tool_errors: 0,
                        tool_call_limit_hit: false,
                    },
                );
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(current.attempt),
                        Some(current.session_id),
                        event,
                    )?,
                    legacy: None,
                }))
            }
            LegacyEventRouting::ChildEnded {
                child_session_id,
                call_id,
                reason,
            } => {
                let current = state
                    .current
                    .clone()
                    .ok_or_else(|| "an event arrived with no active session".to_owned())?;
                let key = (current.attempt, child_session_id.clone(), call_id.clone());
                let bracket = state.children.get_mut(&key).ok_or_else(|| {
                    format!(
                        "child session `{child_session_id}` for call `{call_id}` ended \
                             without a matching start"
                    )
                })?;
                if bracket.parent_ended {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` ended twice"
                    ));
                }
                if bracket.parent.attempt != current.attempt
                    || bracket.parent.session_id != current.session_id
                {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` ended under \
                         attempt {} session `{}` instead of its parent attempt {} session `{}`",
                        current.attempt,
                        current.session_id,
                        bracket.parent.attempt,
                        bracket.parent.session_id
                    ));
                }
                // A timed-out child is dropped before its own terminal event,
                // so only cancellation may close a started trajectory without
                // a child `session_ended`.
                if bracket.trajectory_started
                    && !bracket.trajectory_ended
                    && reason != SessionEndReason::Cancelled
                {
                    return Err(format!(
                        "child session `{child_session_id}` for call `{call_id}` ended without \
                         its own terminal event"
                    ));
                }
                bracket.parent_ended = true;
                let parent_attempt = bracket.parent.attempt;
                let parent_session = bracket.parent.session_id.clone();
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(parent_attempt),
                        Some(parent_session),
                        event,
                    )?,
                    legacy: None,
                }))
            }
            LegacyEventRouting::TraceOnlyCurrent => {
                let current = state
                    .current
                    .clone()
                    .ok_or_else(|| "an event arrived with no active session".to_owned())?;
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(current.attempt),
                        Some(current.session_id),
                        event,
                    )?,
                    legacy: None,
                }))
            }
            LegacyEventRouting::Current => {
                let current = state
                    .current
                    .clone()
                    .ok_or_else(|| "an event arrived with no active session".to_owned())?;
                Ok(Some(PreparedEvent {
                    before: Vec::new(),
                    trace: trace_event_for_agent(
                        turn_id,
                        Some(current.attempt),
                        Some(current.session_id.clone()),
                        event,
                    )?,
                    legacy: Some((current.session_id, event.clone())),
                }))
            }
        }
    }

    /// Sends a trace command and waits for its acknowledgement.
    async fn send_trace_ack(
        &self,
        trace: TraceEvent,
        legacy: Option<(SessionId, AgentEvent)>,
    ) -> Result<(), RecorderError> {
        let (ack, receiver) = oneshot::channel();
        self.send(JournalCommand::Trace {
            trace: Box::new(trace),
            legacy: legacy.map(Box::new),
            ack: Some(ack),
        })
        .await?;
        self.await_ack(receiver).await
    }

    /// Sends a command to the writer.
    async fn send(&self, command: JournalCommand) -> Result<(), RecorderError> {
        let Some(sender) = &self.sender else {
            return Ok(());
        };
        sender
            .send(JournalEnvelope {
                command,
                resources: JournalResources::default(),
            })
            .await
            .map_err(|_| {
                let cause = "the journal writer is not running".to_owned();
                self.fail_integrity(cause.clone(), true);
                integrity(cause)
            })
    }

    /// Reserves data capacity and byte budget before an event is prepared.
    ///
    /// Reserving first makes preparation and enqueueing atomic with respect to
    /// the producer: once bracket state is updated, the matching trace command
    /// is guaranteed to have both a queue slot and byte budget. Control and
    /// terminal events bypass the data-slot semaphore and use the channel's
    /// reserved slots and byte headroom.
    async fn reserve_command(
        &self,
        event: &AgentEvent,
    ) -> Result<Option<CommandReservation<'_>>, RecorderError> {
        let control = is_control_event(event);
        let estimated_bytes = estimate_agent_event_bytes(event).saturating_add(256);
        self.reserve_bytes(estimated_bytes, control).await
    }

    /// Reserves queue, byte-budget, and channel capacity for one trace record.
    async fn reserve_bytes(
        &self,
        estimated_bytes: usize,
        control: bool,
    ) -> Result<Option<CommandReservation<'_>>, RecorderError> {
        let Some(sender) = &self.sender else {
            return Ok(None);
        };
        let slot = if control {
            None
        } else {
            match Arc::clone(&self.data_slots).acquire_owned().await {
                Ok(permit) => Some(permit),
                Err(_) => {
                    let cause = "the journal data queue is closed".to_owned();
                    self.fail_integrity(cause.clone(), true);
                    return Err(integrity(cause));
                }
            }
        };

        let budget = match self.budget.acquire(estimated_bytes, control).await {
            Ok(guard) => guard,
            Err(error) => {
                self.fail_integrity(error.to_string(), true);
                return Err(error);
            }
        };

        match sender.reserve().await {
            Ok(permit) => Ok(Some(CommandReservation {
                permit,
                resources: JournalResources {
                    _budget: Some(budget),
                    _slot: slot,
                },
            })),
            Err(_) => {
                let cause = "the journal writer is not running".to_owned();
                self.fail_integrity(cause.clone(), true);
                Err(integrity(cause))
            }
        }
    }

    /// Records one explicitly attributed domain event in the active turn trace.
    ///
    /// This is the generic path for events outside the closed runtime
    /// vocabulary. It validates the attribution against the active turn,
    /// attempt map, and open child brackets, then writes a v5
    /// [`TracePayload::Event`] without consulting the legacy event-variant
    /// router. The call awaits durability so callers can treat receipt as an
    /// ordering barrier.
    pub async fn record_event_envelope(
        &self,
        envelope: EventEnvelope,
    ) -> Result<(), RecorderError> {
        if !self.enabled {
            return Ok(());
        }
        let EventEnvelope {
            attribution,
            payload,
        } = envelope;
        let EventPayload::Domain(domain) = payload else {
            return Err(integrity(
                "runtime events must use the agent event sink, not the domain envelope path",
            ));
        };
        if domain.kind.is_runtime() {
            return Err(integrity(
                "the reserved `runtime.` namespace cannot be emitted as a domain event",
            ));
        }
        domain.kind.validate().map_err(integrity)?;
        if domain.version == 0 {
            return Err(integrity("a domain event version must be non-zero"));
        }

        let (turn_id, attempt, session_id, parent_call_id) = {
            let state = self.lock_state();
            if let Some(cause) = &state.failure {
                return Err(integrity(cause));
            }
            if state.writes_stopped {
                return Err(integrity("trace writes have stopped"));
            }
            if state.closed {
                return Err(integrity("the turn trace is already closed"));
            }
            let active_turn = state
                .turn_id
                .clone()
                .ok_or_else(|| integrity("a domain event arrived before the turn trace started"))?;
            let attributed_turn = attribution.turn_id().cloned().ok_or_else(|| {
                integrity("a work-stream event cannot be recorded in a turn trace")
            })?;
            if attributed_turn != active_turn {
                return Err(integrity(format!(
                    "domain event attributed to turn `{attributed_turn}` while `{active_turn}` is active"
                )));
            }
            match &attribution {
                EventAttribution::Turn { .. } => (active_turn, None, None, None),
                EventAttribution::Attempt {
                    attempt,
                    session_id,
                    ..
                } => {
                    if *attempt == 0 {
                        return Err(integrity("domain event attempts start at one"));
                    }
                    match state.attempts.get(attempt) {
                        Some(expected) if expected == session_id => {}
                        Some(expected) => {
                            return Err(integrity(format!(
                                "domain event attempt {attempt} names session `{session_id}` but was attributed to `{expected}`"
                            )));
                        }
                        None => {
                            return Err(integrity(format!(
                                "domain event attempt {attempt} has no attributed session"
                            )));
                        }
                    }
                    (active_turn, Some(*attempt), Some(session_id.clone()), None)
                }
                EventAttribution::Child {
                    attempt,
                    parent_call_id,
                    session_id,
                    ..
                } => {
                    if *attempt == 0 {
                        return Err(integrity("domain event attempts start at one"));
                    }
                    if parent_call_id.is_empty() {
                        return Err(integrity(
                            "a child domain event must name its parent tool call",
                        ));
                    }
                    let key = (*attempt, session_id.clone(), parent_call_id.clone());
                    let Some(bracket) = state.children.get(&key) else {
                        return Err(integrity(format!(
                            "child domain event for session `{session_id}` has no open bracket"
                        )));
                    };
                    if bracket.parent_ended {
                        return Err(integrity(format!(
                            "child domain event for session `{session_id}` arrived after its bracket ended"
                        )));
                    }
                    (
                        active_turn,
                        Some(*attempt),
                        Some(session_id.clone()),
                        Some(parent_call_id.clone()),
                    )
                }
                EventAttribution::Work { .. } => {
                    return Err(integrity(
                        "work-stream events are not part of the turn trace",
                    ));
                }
            }
        };

        let event_kind = domain.kind.clone();
        let event_version = domain.version;
        let event_body = domain.payload.clone();
        let payload = EventPayload::Domain(domain);
        let policy = payload.legacy_mirror_policy();
        let legacy = match (&attribution, &session_id) {
            (EventAttribution::Child { .. }, _) => {
                if policy == LegacyMirrorPolicy::Required {
                    return Err(integrity(
                        "a child domain event cannot require a legacy mirror",
                    ));
                }
                None
            }
            (_, Some(session)) => match policy {
                LegacyMirrorPolicy::Required => {
                    let event = payload.to_legacy_agent_event().ok_or_else(|| {
                        integrity(
                            "domain event requires a legacy mirror but has no legacy projection",
                        )
                    })?;
                    Some((session.clone(), event))
                }
                LegacyMirrorPolicy::Optional => payload
                    .to_legacy_agent_event()
                    .map(|event| (session.clone(), event)),
                LegacyMirrorPolicy::Forbidden => None,
            },
            (_, None) => {
                if policy == LegacyMirrorPolicy::Required {
                    return Err(integrity(
                        "a session-scoped legacy mirror requires session attribution",
                    ));
                }
                None
            }
        };

        let mut trace = TraceEvent::new(
            turn_id,
            attempt,
            session_id,
            TracePayload::Event {
                event_kind,
                version: event_version,
                payload: event_body,
            },
        );
        if let Some(parent_call_id) = parent_call_id {
            trace = trace.with_parent_call_id(parent_call_id);
        }

        let estimated_bytes = estimate_trace_bytes(&trace, legacy.as_ref());
        let Some(reservation) = self.reserve_bytes(estimated_bytes, false).await? else {
            return Ok(());
        };
        let (ack, receiver) = oneshot::channel();
        reservation.send(JournalCommand::Trace {
            trace: Box::new(trace),
            legacy: legacy.map(Box::new),
            ack: Some(ack),
        });
        self.await_ack(receiver).await
    }

    /// Waits for a writer acknowledgement with a bounded timeout.
    async fn await_ack(
        &self,
        receiver: oneshot::Receiver<Result<(), RecorderError>>,
    ) -> Result<(), RecorderError> {
        match tokio::time::timeout(JOURNAL_TIMEOUT, receiver).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => {
                let cause = "the journal writer stopped before acknowledging a command".to_owned();
                self.fail_integrity(cause.clone(), true);
                Err(integrity(cause))
            }
            Err(_) => {
                let cause = "the journal writer did not acknowledge a command in time".to_owned();
                self.fail_integrity(cause.clone(), true);
                Err(integrity(cause))
            }
        }
    }

    /// Rejects commands after the trace has failed or closed.
    fn ensure_writable(&self) -> Result<(), RecorderError> {
        let state = self.lock_state();
        if let Some(cause) = &state.failure {
            return Err(integrity(cause));
        }
        if state.writes_stopped {
            return Err(integrity("trace writes have stopped"));
        }
        if state.closed {
            return Err(integrity("the turn trace is already closed"));
        }
        Ok(())
    }

    /// Locks the shared state, recovering from a poisoned mutex.
    fn lock_state(&self) -> MutexGuard<'_, JournalState> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[async_trait]
impl EventSink for TurnJournal {
    async fn emit(&self, event: AgentEvent) -> Result<(), EventSinkError> {
        self.record_agent_event(event)
            .await
            .map_err(|error| EventSinkError::new(error.to_string()))
    }
}

#[async_trait]
impl ChildEventSink for TurnJournal {
    async fn emit(
        &self,
        child_session_id: SessionId,
        call_id: String,
        event: AgentEvent,
    ) -> Result<(), EventSinkError> {
        self.record_child_event(child_session_id, call_id, event)
            .await
            .map_err(|error| EventSinkError::new(error.to_string()))
    }
}

impl PumpIntegrity for TurnJournal {
    fn broadcast_lagged(&self, _skipped: u64, _output: PumpOutput) -> LagHandling {
        // The producer-side journal records every event before broadcasting,
        // so a broadcast gap means only the observation projection is
        // incomplete. It is exposed through `TurnOutcome::lagged` and must not
        // invalidate an otherwise complete trace or create a gap entry.
        LagHandling::Continue
    }
}

/// Single writer that turns commands into trace/legacy transactions.
///
/// Consecutive trace commands are coalesced into one storage batch. Ordering
/// barriers (`SessionStart`, `Finish`, `Flush`, `Shutdown`) and ack-bearing
/// trace commands are never reordered; `Finish` appends `turn_ended` to the
/// final batch and only acknowledges after that batch commits.
async fn writer_loop(
    journal: Arc<dyn EventJournal>,
    mut receiver: mpsc::Receiver<JournalEnvelope>,
    shared: Arc<JournalShared>,
    cancel: CancellationToken,
    batch_max_events: usize,
    budget: Arc<JournalBudget>,
    data_slots: Arc<Semaphore>,
) {
    let mut pending = PendingBatch::new(batch_max_events);

    'writer: loop {
        let envelope = if pending.is_empty() {
            match receiver.recv().await {
                Some(envelope) => envelope,
                None => break,
            }
        } else if pending.is_full() {
            if commit_pending(&journal, &shared, &cancel, &mut pending)
                .await
                .is_err()
            {
                break;
            }
            continue;
        } else {
            match tokio::time::timeout(BATCH_LINGER, receiver.recv()).await {
                Ok(Some(envelope)) => envelope,
                Ok(None) => {
                    let _ = commit_pending(&journal, &shared, &cancel, &mut pending).await;
                    break;
                }
                Err(_) => {
                    if commit_pending(&journal, &shared, &cancel, &mut pending)
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
            }
        };
        let JournalEnvelope { command, resources } = envelope;

        match command {
            JournalCommand::SessionStart {
                session_id,
                messages,
                ack,
            } => {
                drop(resources);
                if !pending.is_empty()
                    && commit_pending(&journal, &shared, &cancel, &mut pending)
                        .await
                        .is_err()
                {
                    let _ = ack.send(Err(integrity(
                        "the pending trace batch failed before session metadata",
                    )));
                    break;
                }
                let result = journal.record_session_start(&session_id, &messages).await;
                if let Err(error) = &result {
                    record_failure(
                        &shared,
                        &cancel,
                        format!("failed to record session metadata: {error}"),
                        true,
                    );
                    let _ = ack.send(result);
                    break 'writer;
                }
                let _ = ack.send(Ok(()));
            }
            JournalCommand::Trace { trace, legacy, ack } => {
                let is_barrier = ack.is_some();
                let full = pending.push(*trace, legacy.map(|legacy| *legacy), ack, resources);
                if (is_barrier || full)
                    && commit_pending(&journal, &shared, &cancel, &mut pending)
                        .await
                        .is_err()
                {
                    break 'writer;
                }
            }
            JournalCommand::TraceBatch {
                before,
                trace,
                legacy,
            } => {
                // A TraceBatch is an atomic ordering unit: synthesized child
                // closures must stay immediately before the parent event.
                if !pending.is_empty()
                    && commit_pending(&journal, &shared, &cancel, &mut pending)
                        .await
                        .is_err()
                {
                    break 'writer;
                }
                let mut unit = PendingBatch::new(usize::MAX);
                for entry in before {
                    unit.push(entry, None, None, JournalResources::default());
                }
                unit.push(*trace, legacy.map(|legacy| *legacy), None, resources);
                if commit_pending(&journal, &shared, &cancel, &mut unit)
                    .await
                    .is_err()
                {
                    break 'writer;
                }
            }
            JournalCommand::Finish {
                turn_id,
                reason,
                ack,
            } => {
                drop(resources);
                let trace =
                    TraceEvent::new(turn_id, None, None, TracePayload::TurnEnded { reason });
                pending.push(trace, None, Some(ack), JournalResources::default());
                if commit_pending(&journal, &shared, &cancel, &mut pending)
                    .await
                    .is_err()
                {
                    break 'writer;
                }
            }
            JournalCommand::Flush { ack } => {
                drop(resources);
                match commit_pending(&journal, &shared, &cancel, &mut pending).await {
                    Ok(()) => {
                        let _ = ack.send(Ok(()));
                    }
                    Err(error) => {
                        let _ = ack.send(Err(error));
                        break 'writer;
                    }
                }
            }
            JournalCommand::Shutdown => {
                drop(resources);
                let _ = commit_pending(&journal, &shared, &cancel, &mut pending).await;
                break 'writer;
            }
        }
    }

    if !pending.is_empty() {
        let _ = commit_pending(&journal, &shared, &cancel, &mut pending).await;
    }
    budget.close();
    data_slots.close();
}

/// Commits one coalesced batch and resolves all acknowledgements it carried.
async fn commit_pending(
    journal: &Arc<dyn EventJournal>,
    shared: &Arc<JournalShared>,
    cancel: &CancellationToken,
    pending: &mut PendingBatch,
) -> Result<(), RecorderError> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch_events = pending.writes.len() as u64;
    let batch_bytes = pending.estimated_bytes as u64;
    let (records, acks, resources) = pending.drain();
    let started = Instant::now();
    let result = journal.record_traced_batch(records).await;
    let commit_elapsed = started.elapsed();
    drop(resources);
    match result {
        Ok(()) => {
            shared.metrics.commits.fetch_add(1, Ordering::SeqCst);
            shared
                .metrics
                .trace_events
                .fetch_add(batch_events, Ordering::SeqCst);
            shared
                .metrics
                .estimated_bytes
                .fetch_add(batch_bytes, Ordering::SeqCst);
            shared
                .metrics
                .max_batch_events
                .fetch_max(batch_events, Ordering::SeqCst);
            shared
                .metrics
                .max_batch_bytes
                .fetch_max(batch_bytes, Ordering::SeqCst);
            if let Some(metrics) = &shared.observability {
                metrics.commits.increment();
                metrics.trace_events.add(batch_events);
                metrics.estimated_bytes.add(batch_bytes);
                metrics
                    .max_batch_events
                    .set_max(i64::try_from(batch_events).unwrap_or(i64::MAX));
                metrics
                    .max_batch_bytes
                    .set_max(i64::try_from(batch_bytes).unwrap_or(i64::MAX));
                metrics
                    .commit_batch_size
                    .set(i64::try_from(batch_events).unwrap_or(i64::MAX));
                metrics.commit_duration.observe_duration(commit_elapsed);
            }
            for ack in acks {
                let _ = ack.send(Ok(()));
            }
            Ok(())
        }
        Err(error) => {
            let cause = error.to_string();
            record_failure(
                shared,
                cancel,
                format!("failed to record a trace batch: {cause}"),
                true,
            );
            let mut first = Some(error);
            for ack in acks {
                let failure = first.take().unwrap_or_else(|| RecorderError::Integrity {
                    message: cause.clone(),
                });
                let _ = ack.send(Err(failure));
            }
            Err(RecorderError::Integrity { message: cause })
        }
    }
}

/// Publishes the first journal failure and cancels the agent.
fn record_failure(
    shared: &JournalShared,
    cancel: &CancellationToken,
    cause: String,
    stop_writes: bool,
) {
    let (message, first) = {
        let mut state = shared
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if stop_writes {
            state.writes_stopped = true;
        }
        if state.failure.is_none() {
            state.failure = Some(cause);
            (state.failure.clone().unwrap_or_default(), true)
        } else {
            (state.failure.clone().unwrap_or_default(), false)
        }
    };
    if first {
        tracing::error!(cause = %message, "trace integrity failure");
    }
    cancel.cancel();
    let _ = shared.failure.send_replace(Some(message));
}

/// Finds the attempt attributed to `session_id`.
fn attempt_for_session(state: &JournalState, session_id: &SessionId) -> Option<u32> {
    state
        .attempts
        .iter()
        .find_map(|(attempt, candidate)| (candidate == session_id).then_some(*attempt))
}

/// Builds a trace integrity error.
fn integrity(message: impl Into<String>) -> RecorderError {
    RecorderError::Integrity {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use jessica_core::types::{PermissionDecision, ToolCall, ToolResult};
    use jessica_harness::Harness;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    use super::*;
    use crate::pump::{EventPump, PumpOutput};

    /// One recorded trace entry and its optional legacy mirror.
    type RecordedEntry = (TraceEvent, Option<(SessionId, AgentEvent)>);

    /// Journal double that records writes, can fail one trace write, and can
    /// block agent entries to force producer backpressure.
    #[derive(Default)]
    struct RecordingJournal {
        sessions: StdMutex<Vec<(SessionId, Vec<Message>)>>,
        records: StdMutex<Vec<RecordedEntry>>,
        attempts: AtomicUsize,
        fail_at: StdMutex<Option<usize>>,
        block_agents: AtomicBool,
        entered: Notify,
        gate: Notify,
    }

    impl RecordingJournal {
        fn records(&self) -> Vec<RecordedEntry> {
            self.records.lock().expect("records mutex poisoned").clone()
        }

        fn sessions(&self) -> Vec<(SessionId, Vec<Message>)> {
            self.sessions
                .lock()
                .expect("sessions mutex poisoned")
                .clone()
        }

        fn attempts(&self) -> usize {
            self.attempts.load(Ordering::SeqCst)
        }

        fn fail_at(&self, attempt: usize) {
            *self.fail_at.lock().expect("fail_at mutex poisoned") = Some(attempt);
        }

        fn block_agents(&self) {
            self.block_agents.store(true, Ordering::SeqCst);
        }

        fn release_agents(&self) {
            self.block_agents.store(false, Ordering::SeqCst);
            self.gate.notify_waiters();
        }
    }

    #[async_trait]
    impl EventJournal for RecordingJournal {
        async fn record_session_start(
            &self,
            session_id: &SessionId,
            messages: &[Message],
        ) -> Result<(), RecorderError> {
            self.sessions
                .lock()
                .expect("sessions mutex poisoned")
                .push((session_id.clone(), messages.to_vec()));
            Ok(())
        }

        async fn record_traced(
            &self,
            trace: TraceEvent,
            legacy: Option<(SessionId, AgentEvent)>,
        ) -> Result<(), RecorderError> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if *self.fail_at.lock().expect("fail_at mutex poisoned") == Some(attempt) {
                return Err(RecorderError::Integrity {
                    message: "injected storage failure".to_owned(),
                });
            }
            if self.block_agents.load(Ordering::SeqCst)
                && trace.child_call_id().is_none()
                && trace.legacy_agent_event().is_some()
            {
                self.entered.notify_one();
                self.gate.notified().await;
            }
            self.records
                .lock()
                .expect("records mutex poisoned")
                .push((trace, legacy));
            Ok(())
        }
    }

    /// EventJournal double that records whole batch calls.
    #[derive(Default)]
    struct BatchRecordingJournal {
        batches: StdMutex<Vec<Vec<TraceEvent>>>,
        sessions: StdMutex<Vec<(SessionId, Vec<Message>)>>,
    }

    impl BatchRecordingJournal {
        fn batches(&self) -> Vec<Vec<TraceEvent>> {
            self.batches.lock().expect("batches mutex poisoned").clone()
        }
    }

    #[async_trait]
    impl EventJournal for BatchRecordingJournal {
        async fn record_session_start(
            &self,
            session_id: &SessionId,
            messages: &[Message],
        ) -> Result<(), RecorderError> {
            self.sessions
                .lock()
                .expect("sessions mutex poisoned")
                .push((session_id.clone(), messages.to_vec()));
            Ok(())
        }

        async fn record_traced(
            &self,
            trace: TraceEvent,
            _legacy: Option<(SessionId, AgentEvent)>,
        ) -> Result<(), RecorderError> {
            self.batches
                .lock()
                .expect("batches mutex poisoned")
                .push(vec![trace]);
            Ok(())
        }

        async fn record_traced_batch(
            &self,
            records: Vec<TracedRecord>,
        ) -> Result<(), RecorderError> {
            self.batches
                .lock()
                .expect("batches mutex poisoned")
                .push(records.into_iter().map(|record| record.trace).collect());
            Ok(())
        }
    }

    /// Builds a real turn journal over the recording double.
    fn active_journal(
        journal: &Arc<RecordingJournal>,
        capacity: usize,
    ) -> (Arc<TurnJournal>, CancellationToken) {
        let cancel = CancellationToken::new();
        let journal = TurnJournal::with_capacity(
            Some(Arc::clone(journal) as Arc<dyn EventJournal>),
            cancel.clone(),
            capacity,
        );
        (journal, cancel)
    }

    fn delta(text: &str) -> AgentEvent {
        AgentEvent::ModelDelta {
            text: text.to_owned(),
        }
    }

    #[tokio::test]
    async fn a_successful_turn_records_attributed_events_and_closes_last() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 8);
        let turn = TurnId::new("turn-lifecycle");
        let first = SessionId::new("attempt-1");
        let second = SessionId::new("attempt-2");
        let outer = SessionId::new("outer");
        let messages = vec![Message::system("system"), Message::user("go")];

        journal
            .begin_turn(
                turn.clone(),
                TraceTurnMode::Fresh,
                messages.clone(),
                first.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &first).expect("attempt one");
        journal
            .record_session_start(&first, &messages)
            .await
            .expect("first metadata");
        let sink = journal.sink().expect("persistence must expose a sink");

        sink.emit(AgentEvent::SessionStarted {
            session_id: first.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("first start");
        sink.emit(delta("first answer")).await.expect("first delta");
        sink.emit(AgentEvent::SessionEnded {
            session_id: first.clone(),
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("first end");
        sink.emit(AgentEvent::AcceptanceFailed {
            attempt: 1,
            feedback: "retry".to_owned(),
        })
        .await
        .expect("first verdict");

        journal.begin_attempt(2, &second).expect("attempt two");
        journal
            .record_session_start(&second, &messages)
            .await
            .expect("second metadata");
        sink.emit(AgentEvent::SessionStarted {
            session_id: second.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("second start");
        sink.emit(AgentEvent::SessionEnded {
            session_id: second.clone(),
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("second end");
        sink.emit(AgentEvent::AcceptanceFailed {
            attempt: 2,
            feedback: "still failing".to_owned(),
        })
        .await
        .expect("second verdict");

        journal
            .record_outer_session(&outer, SessionEndReason::AcceptanceFailed)
            .await
            .expect("outer session");
        journal
            .finish_turn(SessionEndReason::AcceptanceFailed)
            .await
            .expect("turn must close");
        assert!(
            sink.emit(delta("after close")).await.is_err(),
            "no event may be recorded after turn_ended"
        );
        journal.shutdown();

        assert_eq!(
            recorder.sessions(),
            vec![
                (first.clone(), messages.clone()),
                (second.clone(), messages),
                (outer.clone(), Vec::new()),
            ],
            "metadata must be durable before each session's first event"
        );
        let records = recorder.records();
        let payloads: Vec<&TracePayload> =
            records.iter().map(|(trace, _)| &trace.payload).collect();
        assert!(matches!(payloads[0], TracePayload::TurnStarted { .. }));
        assert!(records[1].0.legacy_agent_event().is_some());
        assert!(records[5].0.legacy_agent_event().is_some());
        assert_eq!(
            records.len(),
            11,
            "turn start, two attempts, outer pair, turn end: {records:?}"
        );
        assert!(matches!(
            payloads.last(),
            Some(TracePayload::TurnEnded {
                reason: SessionEndReason::AcceptanceFailed
            })
        ));

        assert_eq!(records[1].0.attempt, Some(1));
        assert_eq!(records[1].0.session_id.as_ref(), Some(&first));
        assert!(records[1].1.is_some(), "attempt events need legacy rows");
        assert_eq!(records[3].0.attempt, Some(1));
        assert!(records[3].1.is_some(), "session end needs its legacy row");
        assert_eq!(records[4].0.attempt, Some(1));
        assert!(records[4].1.is_none(), "verdicts are trace-only");
        assert_eq!(records[5].0.attempt, Some(2));
        assert_eq!(records[5].0.session_id.as_ref(), Some(&second));
        assert_eq!(records[7].0.attempt, Some(2));
        assert!(records[7].1.is_none());
        assert_eq!(records[8].0.attempt, None);
        assert_eq!(records[8].0.session_id.as_ref(), Some(&outer));
        assert!(records[8].1.is_some(), "outer events need legacy rows");
        assert_eq!(records[9].0.attempt, None);
        assert!(records[9].1.is_some());
        assert_eq!(records[10].0.attempt, None);
        assert_eq!(records[10].0.session_id, None);
        assert!(records[10].1.is_none());

        assert_eq!(recorder.attempts(), records.len());
        assert_eq!(journal.integrity_failure(), None);
        assert!(journal.lock_state().closed);
    }

    #[tokio::test]
    async fn a_writer_failure_is_observable_and_permanently_prevents_closure() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, cancel) = active_journal(&recorder, 8);
        let session = SessionId::new("writer-failure");
        recorder.fail_at(2);
        let sink = journal.sink().expect("persistence must expose a sink");

        journal
            .begin_turn(
                TurnId::new("turn-writer-failure"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn_started must be recorded");
        journal.begin_attempt(1, &session).expect("attempt");
        journal
            .record_session_start(&session, &[Message::user("go")])
            .await
            .expect("metadata");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("the failing write is enqueued asynchronously");

        timeout(Duration::from_secs(2), journal.failure_signal())
            .await
            .expect("the writer must publish its failure");
        assert!(
            cancel.is_cancelled(),
            "a write failure must cancel the agent"
        );
        assert!(
            journal
                .integrity_failure()
                .expect("failure must be observable")
                .contains("injected storage failure")
        );
        assert!(
            sink.emit(delta("must not be accepted")).await.is_err(),
            "no event may be accepted after the writer stopped"
        );
        assert!(
            journal
                .finish_turn(SessionEndReason::Completed)
                .await
                .is_err(),
            "a failed trace can never close"
        );
        assert!(journal.flush().await.is_err());
        journal.shutdown();

        assert_eq!(recorder.attempts(), 2);
        assert_eq!(
            recorder.records().len(),
            1,
            "only turn_started was committed: {:?}",
            recorder.records()
        );
        assert!(!journal.lock_state().closed);
    }

    #[tokio::test]
    async fn a_full_queue_waits_for_capacity_and_loses_no_event() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 1);
        let session = SessionId::new("backpressure");
        journal
            .begin_turn(
                TurnId::new("turn-backpressure"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        let sink = journal.sink().expect("sink");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("start must be recorded");

        recorder.block_agents();
        let producer = tokio::spawn({
            let sink = Arc::clone(&sink);
            async move {
                let mut results = Vec::new();
                for index in 0..6 {
                    results.push(sink.emit(delta(&format!("delta {index}"))).await);
                }
                results
            }
        });
        timeout(Duration::from_secs(2), recorder.entered.notified())
            .await
            .expect("the writer must enter the blocked write");
        assert!(
            timeout(Duration::from_millis(50), async {
                while !producer.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "a full queue must block the producer instead of dropping events"
        );

        recorder.release_agents();
        let results = timeout(Duration::from_secs(2), producer)
            .await
            .expect("the producer must finish after capacity returns")
            .expect("the producer task must not panic");
        assert!(
            results.iter().all(Result::is_ok),
            "no event may be rejected by backpressure: {results:?}"
        );
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("turn must close");
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(
            records.len(),
            9,
            "turn start, session start, six deltas, turn end"
        );
        let deltas = records
            .iter()
            .filter(|(trace, _)| {
                trace
                    .legacy_agent_event()
                    .is_some_and(|event| matches!(event, AgentEvent::ModelDelta { .. }))
            })
            .count();
        assert_eq!(deltas, 6, "every queued delta must reach the writer");
        assert!(matches!(
            records.last().map(|(trace, _)| &trace.payload),
            Some(TracePayload::TurnEnded {
                reason: SessionEndReason::Completed
            })
        ));
    }

    #[tokio::test]
    async fn an_observer_gap_keeps_recording_the_producer_tail_but_never_closes() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, cancel) = active_journal(&recorder, 8);
        let session = SessionId::new("lag-tail");
        journal
            .begin_turn(
                TurnId::new("turn-lag-tail"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        let sink = journal.sink().expect("sink");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("start");

        journal.fail_integrity("the pump lagged".to_owned(), false);
        assert!(cancel.is_cancelled());
        sink.emit(delta("recorded after the gap"))
            .await
            .expect("a non-stopping failure must keep recording the producer tail");
        sink.emit(AgentEvent::SessionEnded {
            session_id: session,
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("the cancelled tail must still be recorded");
        journal
            .flush()
            .await
            .expect("the live writer must flush the tail");
        assert!(
            journal
                .finish_turn(SessionEndReason::Cancelled)
                .await
                .is_err()
        );
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(records.len(), 4, "start, session start, delta, end");
        assert!(
            !records
                .iter()
                .any(|(trace, _)| matches!(trace.payload, TracePayload::Gap { .. })),
            "the journal never invents a gap entry"
        );
        assert!(
            !records
                .iter()
                .any(|(trace, _)| matches!(trace.payload, TracePayload::TurnEnded { .. })),
            "an incomplete turn must not be closed"
        );
    }

    #[tokio::test]
    async fn a_pump_gap_does_not_invalidate_a_complete_journal_trace() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, cancel) = active_journal(&recorder, 8);
        let (sender, receiver) = tokio::sync::broadcast::channel(1);
        let harness = Arc::new(Harness::with_event_capacity(Vec::new(), 8));
        let governance = Arc::new(crate::governance::GovernanceState::new(
            harness.events(),
            cancel.clone(),
        ));
        let session = SessionId::new("pump-gap");
        journal
            .begin_turn(
                TurnId::new("turn-pump-gap"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        let integrity: Arc<dyn PumpIntegrity> = journal.clone();
        let pump = Arc::new(EventPump::new(
            harness,
            governance,
            integrity,
            PumpOutput::Silent,
            None,
        ));
        pump.register(session, Vec::new());
        let pump_task = tokio::spawn(Arc::clone(&pump).run(receiver));

        for _ in 0..3 {
            sender
                .send(delta("lost"))
                .expect("the pump receiver must stay open");
        }
        timeout(Duration::from_secs(2), async {
            while !pump.has_lagged() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pump must expose the observer gap");
        assert!(
            journal.integrity_failure().is_none(),
            "a broadcast gap is an observation loss, not a trace failure"
        );
        assert!(
            !cancel.is_cancelled(),
            "the producer-side journal must not be cancelled by observer loss"
        );
        assert!(
            !recorder
                .records()
                .iter()
                .any(|(trace, _)| matches!(trace.payload, TracePayload::Gap { .. })),
            "the producer never invents a gap entry"
        );
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("the producer-complete trace must still close");
        pump_task.abort();
        journal.shutdown();
    }

    #[tokio::test]
    async fn a_non_stopping_failure_waits_for_capacity_without_dropping_the_tail() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, cancel) = active_journal(&recorder, 1);
        let session = SessionId::new("lag-backpressure");
        journal
            .begin_turn(
                TurnId::new("turn-lag-backpressure"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        let sink = journal.sink().expect("sink");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("start");

        recorder.block_agents();
        let producer = tokio::spawn({
            let sink = Arc::clone(&sink);
            async move {
                let mut results = Vec::new();
                for index in 0..3 {
                    results.push(sink.emit(delta(&format!("tail {index}"))).await);
                }
                results
            }
        });
        timeout(Duration::from_secs(2), recorder.entered.notified())
            .await
            .expect("the writer must enter the blocked write");
        journal.fail_integrity("the pump lagged".to_owned(), false);
        assert!(cancel.is_cancelled());
        assert!(!journal.lock_state().writes_stopped);
        assert!(
            timeout(Duration::from_millis(50), async {
                while !producer.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "a non-stopping failure must keep waiting for capacity, not reject the tail"
        );

        recorder.release_agents();
        let results = timeout(Duration::from_secs(2), producer)
            .await
            .expect("the producer must finish after capacity returns")
            .expect("the producer task must not panic");
        assert!(
            results.iter().all(Result::is_ok),
            "the post-gap tail must be accepted: {results:?}"
        );
        journal.flush().await.expect("the tail must flush");
        assert!(
            journal
                .finish_turn(SessionEndReason::Cancelled)
                .await
                .is_err()
        );
        journal.shutdown();

        let records = recorder.records();
        let tails = records
            .iter()
            .filter(|(trace, _)| {
                trace
                    .legacy_agent_event()
                    .is_some_and(|event| matches!(event, AgentEvent::ModelDelta { .. }))
            })
            .count();
        assert_eq!(tails, 3, "all three post-gap deltas must be recorded");
        assert!(
            !records
                .iter()
                .any(|(trace, _)| matches!(trace.payload, TracePayload::TurnEnded { .. }))
        );
    }

    #[tokio::test]
    async fn attempts_require_an_open_turn_and_stable_attribution() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 8);
        let first = SessionId::new("first");
        let other = SessionId::new("other");

        assert!(
            journal.begin_attempt(1, &first).is_err(),
            "an attempt cannot precede the turn"
        );
        journal
            .begin_turn(
                TurnId::new("turn-attempts"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                first.clone(),
            )
            .await
            .expect("turn must start");
        assert!(
            journal.begin_attempt(0, &first).is_err(),
            "attempt numbers are one-based"
        );
        journal.begin_attempt(1, &first).expect("first attribution");
        assert!(
            journal.begin_attempt(1, &other).is_err(),
            "an attempt number cannot be rebound to another session"
        );
        journal.begin_attempt(1, &first).expect("idempotent");
        journal.shutdown();
        assert_eq!(recorder.records().len(), 1, "only turn_started was written");
    }

    #[tokio::test]
    async fn audit_only_events_are_trace_only_and_attributed_to_the_active_session() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 16);
        let session = SessionId::new("attempt-audit");
        let turn = TurnId::new("turn-audit");
        let messages = vec![Message::system("system"), Message::user("go")];

        journal
            .begin_turn(
                turn,
                TraceTurnMode::Fresh,
                messages.clone(),
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt one");
        journal
            .record_session_start(&session, &messages)
            .await
            .expect("metadata");
        let sink = journal.sink().expect("persistence must expose a sink");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages,
        })
        .await
        .expect("session start");

        let call = ToolCall::new("call-1", "bash", serde_json::json!({"command": "true"}));
        let child = SessionId::new("child-audit");
        sink.emit(AgentEvent::PermissionDecided {
            call: call.clone(),
            decision: PermissionDecision::Deny,
        })
        .await
        .expect("permission decision");
        sink.emit(AgentEvent::ChildSessionStarted {
            child_session_id: child.clone(),
            call_id: "call-parent".to_owned(),
        })
        .await
        .expect("child start");
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child,
            call_id: "call-parent".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 1,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("child end");
        sink.emit(AgentEvent::SessionEnded {
            session_id: session.clone(),
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("session end");
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("turn must close");
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(records.len(), 7, "start, five events, end: {records:?}");
        for record in &records[1..6] {
            assert_eq!(record.0.attempt, Some(1));
            assert_eq!(record.0.session_id.as_ref(), Some(&session));
        }
        assert!(
            records[1].1.is_some(),
            "session_started keeps its legacy mirror"
        );
        let audit_events: Vec<AgentEvent> = records[2..5]
            .iter()
            .map(|(trace, _)| {
                trace
                    .legacy_agent_event()
                    .expect("trace-only audit events keep a legacy projection")
            })
            .collect();
        assert!(matches!(
            audit_events[0],
            AgentEvent::PermissionDecided { .. }
        ));
        assert!(matches!(
            audit_events[1],
            AgentEvent::ChildSessionStarted { .. }
        ));
        assert!(matches!(
            audit_events[2],
            AgentEvent::ChildSessionEnded { .. }
        ));
        for record in &records[2..5] {
            assert!(
                record.1.is_none(),
                "permission and child lifecycle facts must be trace-only"
            );
        }
        assert!(
            records[5].1.is_some(),
            "session_ended keeps its legacy mirror"
        );
    }

    /// Opens a journal whose parent session is already started.
    async fn journal_with_parent_session() -> (
        Arc<RecordingJournal>,
        Arc<TurnJournal>,
        SessionId,
        SessionId,
    ) {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 16);
        let parent = SessionId::new("parent");
        let child = SessionId::new("child");
        let messages = vec![Message::system("system"), Message::user("go")];

        journal
            .begin_turn(
                TurnId::new("turn-child"),
                TraceTurnMode::Fresh,
                messages.clone(),
                parent.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &parent).expect("attempt");
        journal
            .record_session_start(&parent, &messages)
            .await
            .expect("parent metadata");
        journal
            .sink()
            .expect("sink")
            .emit(AgentEvent::SessionStarted {
                session_id: parent.clone(),
                messages: Vec::new(),
            })
            .await
            .expect("parent start");
        (recorder, journal, parent, child)
    }

    /// Opens the parent-side child lifecycle bracket.
    async fn open_child_bracket(sink: &Arc<dyn EventSink>, child: &SessionId) {
        sink.emit(AgentEvent::ChildSessionStarted {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
        })
        .await
        .expect("child start");
    }

    #[tokio::test]
    async fn child_trajectory_events_are_trace_only_and_nested_under_the_parent_attempt() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;

        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: vec![Message::system("child prompt"), Message::user("do it")],
                },
            )
            .await
            .expect("child start evidence");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("round start");
        child_sink
            .emit(child.clone(), "parent-call".to_owned(), delta("thinking"))
            .await
            .expect("model delta");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundFinished {
                    round: 1,
                    usage: None,
                },
            )
            .await
            .expect("round finish");
        let call = ToolCall::new("child-call", "echo", serde_json::json!({}));
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ToolCallStarted { call: call.clone() },
            )
            .await
            .expect("tool start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ToolCallFinished {
                    result: ToolResult::success(&call.id, "tool output"),
                },
            )
            .await
            .expect("tool finish");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Completed,
                },
            )
            .await
            .expect("child end evidence");

        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 1,
            tool_calls: 1,
            tool_errors: 0,
        })
        .await
        .expect("parent child end");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("parent end");
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("turn must close");
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(
            records.len(),
            13,
            "turn, parent lifecycle pairs, seven child facts, turn end: {records:?}"
        );
        assert!(matches!(
            records[1].0.legacy_agent_event(),
            Some(AgentEvent::SessionStarted { .. })
        ));
        assert!(matches!(
            records[2].0.legacy_agent_event(),
            Some(AgentEvent::ChildSessionStarted { .. })
        ));
        assert!(matches!(
            records[10].0.legacy_agent_event(),
            Some(AgentEvent::ChildSessionEnded { .. })
        ));
        assert!(
            records[2].1.is_none() && records[10].1.is_none(),
            "parent-side child lifecycle stays trace-only"
        );
        assert_eq!(records[2].0.session_id.as_ref(), Some(&parent));
        assert_eq!(records[10].0.session_id.as_ref(), Some(&parent));

        let expected = [
            "session_started",
            "round_started",
            "model_delta",
            "round_finished",
            "tool_call_started",
            "tool_call_finished",
            "session_ended",
        ];
        for (index, expected) in expected.iter().enumerate() {
            let trace = &records[index + 3].0;
            assert_eq!(trace.child_call_id(), Some("parent-call"));
            let event = trace
                .legacy_agent_event()
                .unwrap_or_else(|| panic!("record {} must be child evidence", index + 3));
            let encoded = serde_json::to_value(event).expect("child evidence serializes");
            assert_eq!(encoded["type"], serde_json::json!(expected));
            assert_eq!(trace.attempt, Some(1));
            assert_eq!(trace.session_id.as_ref(), Some(&child));
            assert!(
                records[index + 3].1.is_none(),
                "child evidence never enters the legacy log"
            );
        }
        assert_eq!(recorder.attempts(), records.len());
        assert_eq!(journal.integrity_failure(), None);
        assert!(journal.lock_state().closed);
    }

    #[tokio::test]
    async fn a_child_event_without_an_open_bracket_is_rejected() {
        let (recorder, journal, _parent, child) = journal_with_parent_session().await;
        let child_sink = journal.child_sink().expect("child sink");

        let error = child_sink
            .emit(
                child,
                "missing-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect_err("a child event without a start must be rejected");

        assert!(
            error.to_string().contains("without a matching start"),
            "unexpected error: {error}"
        );
        assert!(
            journal
                .integrity_failure()
                .expect("the rejection must be observable")
                .contains("without a matching start")
        );
        assert!(
            !recorder
                .records()
                .iter()
                .any(|(trace, _)| trace.child_call_id().is_some()),
            "no evidence may be written for an unknown child"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn a_duplicate_child_lifecycle_start_is_rejected() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        open_child_bracket(&sink, &child).await;

        let error = sink
            .emit(AgentEvent::ChildSessionStarted {
                child_session_id: child,
                call_id: "parent-call".to_owned(),
            })
            .await
            .expect_err("a duplicate bracket must be rejected");

        assert!(
            error.to_string().contains("started twice"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn child_events_after_the_parent_lifecycle_end_are_rejected() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Cancelled,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("parent child end");

        let error = child_sink
            .emit(
                child,
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect_err("evidence after the bracket must be rejected");

        assert!(
            error.to_string().contains("after it was ended"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn child_evidence_must_stay_inside_its_session_bracket() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Completed,
                },
            )
            .await
            .expect("child end");

        let error = child_sink
            .emit(
                child,
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect_err("evidence after the child terminal must be rejected");

        assert!(
            error.to_string().contains("outside its session bracket"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn child_evidence_rejects_parent_only_events() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;

        let error = child_sink
            .emit(
                child,
                "parent-call".to_owned(),
                AgentEvent::PermissionDecided {
                    call: ToolCall::new("child-call", "echo", serde_json::json!({})),
                    decision: PermissionDecision::Deny,
                },
            )
            .await
            .expect_err("a parent-only event inside a child must be rejected");

        assert!(
            error.to_string().contains("parent-only event"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn a_child_cannot_claim_compression_evidence() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;

        let error = child_sink
            .emit(
                child,
                "parent-call".to_owned(),
                AgentEvent::ContextCompressed {
                    provider_call: 1,
                    strategy_version: 1,
                    range_start: 1,
                    range_end: 3,
                    replaced_digest: "a".repeat(64),
                    summary: "[jessica:compressed-context]\nsummary".to_owned(),
                    summary_digest: "b".repeat(64),
                    view_digest: "c".repeat(64),
                    before_tokens: 80,
                    after_tokens: 20,
                    trigger: "threshold".to_owned(),
                    summary_provider: "host-provider".to_owned(),
                    summary_model: None,
                },
            )
            .await
            .expect_err("child compression must stay outside this task's evidence model");

        assert!(
            error.to_string().contains("parent-only event"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn compression_evidence_is_trace_only_and_attributed_to_the_open_session() {
        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 16);
        let session = SessionId::new("attempt-context");
        let turn = TurnId::new("turn-context");
        let messages = vec![Message::system("system"), Message::user("go")];

        journal
            .begin_turn(
                turn,
                TraceTurnMode::Fresh,
                messages.clone(),
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt one");
        journal
            .record_session_start(&session, &messages)
            .await
            .expect("metadata");
        let sink = journal.sink().expect("persistence must expose a sink");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages,
        })
        .await
        .expect("session start");
        sink.emit(AgentEvent::ContextCompressed {
            provider_call: 1,
            strategy_version: 1,
            range_start: 1,
            range_end: 3,
            replaced_digest: "a".repeat(64),
            summary: "[jessica:compressed-context]\nsummary".to_owned(),
            summary_digest: "b".repeat(64),
            view_digest: "c".repeat(64),
            before_tokens: 80,
            after_tokens: 20,
            trigger: "threshold".to_owned(),
            summary_provider: "host-provider".to_owned(),
            summary_model: None,
        })
        .await
        .expect("compression evidence");
        sink.emit(AgentEvent::SessionEnded {
            session_id: session.clone(),
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("session end");
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("turn must close");
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(
            records.len(),
            5,
            "turn start, session start, evidence, session end, turn end: {records:?}"
        );
        let trace = &records[2].0;
        assert_eq!(trace.attempt, Some(1));
        assert_eq!(trace.session_id.as_ref(), Some(&session));
        assert!(matches!(
            trace.legacy_agent_event(),
            Some(AgentEvent::ContextCompressed {
                provider_call: 1,
                ..
            })
        ));
        assert!(
            records[2].1.is_none(),
            "compression evidence must not be mirrored to the legacy log"
        );
    }

    #[tokio::test]
    async fn a_completed_child_must_supply_its_own_terminal_event() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");

        let error = sink
            .emit(AgentEvent::ChildSessionEnded {
                child_session_id: child,
                call_id: "parent-call".to_owned(),
                reason: SessionEndReason::Completed,
                rounds: 0,
                tool_calls: 0,
                tool_errors: 0,
            })
            .await
            .expect_err("a completed child needs its terminal evidence");

        assert!(
            error.to_string().contains("without its own terminal event"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn a_cancelled_child_may_end_without_its_own_terminal_event() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("observed prefix");

        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Cancelled,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("a timed-out child has no terminal evidence");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent,
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("parent end");
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("turn must close");
        journal.shutdown();

        let records = recorder.records();
        assert!(matches!(
            records.last().map(|(trace, _)| &trace.payload),
            Some(TracePayload::TurnEnded {
                reason: SessionEndReason::Cancelled
            })
        ));
        assert_eq!(
            records
                .iter()
                .filter(|(trace, _)| trace.child_call_id().is_some())
                .count(),
            2,
            "only the observed child prefix is evidence"
        );
    }

    #[tokio::test]
    async fn acceptance_retries_may_reuse_the_same_child_session_and_call_id() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");

        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("first child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Completed,
                },
            )
            .await
            .expect("first child terminal");
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("first child end");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent,
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("first parent end");

        let retry_parent = SessionId::new("parent-retry");
        journal
            .begin_attempt(2, &retry_parent)
            .expect("second attempt");
        journal
            .record_session_start(&retry_parent, &[Message::user("retry")])
            .await
            .expect("retry metadata");
        sink.emit(AgentEvent::SessionStarted {
            session_id: retry_parent.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("retry parent start");

        // The retry reuses the same child_session_hash and parent call id.
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("retry child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Completed,
                },
            )
            .await
            .expect("retry child terminal");
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child,
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("retry child end");
        sink.emit(AgentEvent::SessionEnded {
            session_id: retry_parent,
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("retry parent end");

        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("the retry must close the same turn");
        journal.shutdown();

        let records = recorder.records();
        let child_starts = records
            .iter()
            .filter(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::ChildSessionStarted { .. })
                )
            })
            .count();
        let child_ends = records
            .iter()
            .filter(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::ChildSessionEnded { .. })
                )
            })
            .count();
        assert_eq!(
            child_starts, 2,
            "each attempt must record its own child start"
        );
        assert_eq!(child_ends, 2, "each attempt must record its own child end");
    }

    #[tokio::test]
    async fn a_completed_parent_synthesizes_a_cancelled_child_terminal() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");

        sink.emit(AgentEvent::SessionEnded {
            session_id: parent,
            reason: SessionEndReason::Completed,
        })
        .await
        .expect("a completed parent must close its dropped child");
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("the synthesized child terminal must allow the turn to close");
        journal.shutdown();

        let records = recorder.records();
        let (child_index, _, child_event) = parent_child_end(&records, "parent-call");
        assert!(
            matches!(
                child_event,
                AgentEvent::ChildSessionEnded {
                    reason: SessionEndReason::Cancelled,
                    ..
                }
            ),
            "a dropped child must be recorded as cancelled, got {child_event:?}"
        );
        let parent_index = records
            .iter()
            .position(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::SessionEnded { .. })
                )
            })
            .expect("the parent session end must be recorded");
        assert!(
            child_index < parent_index,
            "the synthesized child terminal must precede the parent session end"
        );
    }

    /// Finds the parent-side child terminal recorded for `call_id`.
    fn parent_child_end(
        records: &[RecordedEntry],
        call_id: &str,
    ) -> (usize, TraceEvent, AgentEvent) {
        records
            .iter()
            .enumerate()
            .find_map(|(index, (trace, _))| {
                if trace.child_call_id().is_some() {
                    return None;
                }
                match trace.legacy_agent_event() {
                    Some(event) => match &event {
                        AgentEvent::ChildSessionEnded {
                            call_id: recorded, ..
                        } if recorded == call_id => Some((index, trace.clone(), event)),
                        _ => None,
                    },
                    None => None,
                }
            })
            .expect("a parent-side child terminal must be recorded")
    }

    #[tokio::test]
    async fn a_cancelled_parent_synthesizes_the_child_terminal_before_its_own_end() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("round start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ModelDelta {
                    text: "partial".to_owned(),
                },
            )
            .await
            .expect("partial model output");

        // The parent is cancelled while the child model round is in flight;
        // the child runtime is dropped before it can emit its own terminal.
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("a cancelled parent must close its open child");
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("the synthesized closure satisfies the open-child check");
        journal.shutdown();

        let records = recorder.records();
        let (index, trace, event) = parent_child_end(&records, "parent-call");
        assert_eq!(trace.attempt, Some(1));
        assert_eq!(trace.session_id.as_ref(), Some(&parent));
        match event {
            AgentEvent::ChildSessionEnded {
                child_session_id,
                reason,
                rounds,
                tool_calls,
                tool_errors,
                ..
            } => {
                assert_eq!(child_session_id, child);
                assert_eq!(reason, SessionEndReason::Cancelled);
                assert_eq!(
                    (rounds, tool_calls, tool_errors),
                    (0, 0, 0),
                    "an interrupted model round has no finished evidence"
                );
            }
            other => panic!("unexpected child terminal: {other:?}"),
        }
        let parent_end = records
            .iter()
            .position(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::SessionEnded {
                        session_id,
                        reason: SessionEndReason::Cancelled,
                    }) if session_id == parent
                )
            })
            .expect("the parent terminal event");
        assert!(
            index < parent_end,
            "the synthesized child end must precede the parent end"
        );
        assert!(
            journal.integrity_failure().is_none(),
            "a cancelled close is not an integrity failure"
        );
    }

    #[tokio::test]
    async fn a_cancelled_batch_parent_closes_every_child_in_start_order() {
        let (recorder, journal, parent, _) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let first = SessionId::new("child-first");
        let second = SessionId::new("child-second");
        for (child, call_id) in [(&first, "call-a"), (&second, "call-b")] {
            sink.emit(AgentEvent::ChildSessionStarted {
                child_session_id: child.clone(),
                call_id: (*call_id).to_owned(),
            })
            .await
            .expect("child start");
        }

        // The parent is cancelled while both children are in flight: their
        // runtime terminals never arrive, so the journal must synthesize one
        // closure per open bracket in start order.
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("a cancelled parent must close both open children");
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("the synthesized closures satisfy the open-child check");
        journal.shutdown();

        let records = recorder.records();
        let ends: Vec<(String, SessionId)> = records
            .iter()
            .filter_map(|(trace, _)| {
                if trace.child_call_id().is_some() {
                    return None;
                }
                match trace.legacy_agent_event() {
                    Some(AgentEvent::ChildSessionEnded {
                        child_session_id,
                        call_id,
                        reason,
                        ..
                    }) => {
                        assert_eq!(reason, SessionEndReason::Cancelled);
                        Some((call_id, child_session_id))
                    }
                    _ => None,
                }
            })
            .collect();
        assert_eq!(
            ends,
            vec![("call-a".to_owned(), first), ("call-b".to_owned(), second),],
            "both synthesized terminals must follow child start order"
        );

        let parent_end = records
            .iter()
            .position(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::SessionEnded {
                        session_id,
                        reason: SessionEndReason::Cancelled,
                    }) if session_id == parent
                )
            })
            .expect("the parent terminal event");
        let last_child_end = records
            .iter()
            .rposition(|(trace, _)| {
                matches!(
                    trace.legacy_agent_event(),
                    Some(AgentEvent::ChildSessionEnded { .. })
                )
            })
            .expect("both synthesized child terminals must be recorded");
        assert!(
            last_child_end < parent_end,
            "every synthesized child end must precede the parent end"
        );
        assert!(journal.integrity_failure().is_none());
    }

    #[tokio::test]
    async fn a_cancelled_parent_counts_the_child_tool_call_that_was_in_flight() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("round start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundFinished {
                    round: 1,
                    usage: None,
                },
            )
            .await
            .expect("round finish");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ToolCallStarted {
                    call: ToolCall::new("child-call", "echo", serde_json::json!({})),
                },
            )
            .await
            .expect("tool call start");

        // The tool future is dropped with the cancellation: no result and no
        // child terminal event reach the journal.
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("a cancelled parent must close its open child");
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("the synthesized closure satisfies the open-child check");
        journal.shutdown();

        let records = recorder.records();
        let (_, trace, event) = parent_child_end(&records, "parent-call");
        assert_eq!(trace.session_id.as_ref(), Some(&parent));
        match event {
            AgentEvent::ChildSessionEnded {
                reason,
                rounds,
                tool_calls,
                tool_errors,
                ..
            } => {
                assert_eq!(reason, SessionEndReason::Cancelled);
                assert_eq!(
                    (rounds, tool_calls, tool_errors),
                    (1, 1, 0),
                    "the finished round and the in-flight tool call are evidence"
                );
            }
            other => panic!("unexpected child terminal: {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_errored_parent_keeps_the_child_reason_and_limit_evidence() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("round start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundFinished {
                    round: 1,
                    usage: None,
                },
            )
            .await
            .expect("round finish");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ToolCallStarted {
                    call: ToolCall::new("child-call", "echo", serde_json::json!({})),
                },
            )
            .await
            .expect("tool call start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::ToolCallFinished {
                    result: ToolResult::error("child-call", "denied"),
                },
            )
            .await
            .expect("tool call failure");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::Error {
                    message: "maximum tool calls (1) exceeded".to_owned(),
                },
            )
            .await
            .expect("child budget error");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Error,
                },
            )
            .await
            .expect("child terminal");

        // The parent fails after the child recorded its own terminal reason.
        sink.emit(AgentEvent::Error {
            message: "provider failed".to_owned(),
        })
        .await
        .expect("parent error");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Error,
        })
        .await
        .expect("a failed parent must close its open child");
        journal
            .finish_turn(SessionEndReason::Error)
            .await
            .expect("the synthesized closure satisfies the open-child check");
        journal.shutdown();

        let records = recorder.records();
        let (_, trace, event) = parent_child_end(&records, "parent-call");
        assert_eq!(trace.session_id.as_ref(), Some(&parent));
        match event {
            AgentEvent::ChildSessionEnded {
                reason,
                rounds,
                tool_calls,
                tool_errors,
                ..
            } => {
                assert_eq!(reason, SessionEndReason::Error);
                assert_eq!(
                    (rounds, tool_calls, tool_errors),
                    (1, 2, 1),
                    "the tool-limit evidence adds the rejected call"
                );
            }
            other => panic!("unexpected child terminal: {other:?}"),
        }
    }

    #[tokio::test]
    async fn late_child_evidence_after_a_synthesized_closure_is_discarded() {
        let (recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 1 },
            )
            .await
            .expect("round start");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent.clone(),
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("a cancelled parent must close its open child");
        let before_late = recorder.records().len();

        // The dropped child may still win a race and emit after the journal
        // synthesized its closure; those entries must not reopen nor duplicate
        // the bracket.
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::RoundStarted { round: 2 },
            )
            .await
            .expect("late child evidence is dropped, not rejected");
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionEnded {
                    session_id: child.clone(),
                    reason: SessionEndReason::Completed,
                },
            )
            .await
            .expect("a late child terminal is dropped, not rejected");
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 1,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("a duplicate parent-side end is dropped, not rejected");

        assert_eq!(
            recorder.records().len(),
            before_late,
            "dropped entries must not reach the writer"
        );
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("the synthesized closure still satisfies the open-child check");
        // A duplicate parent-side end stays harmless even after the turn
        // closed: it is dropped instead of being reported as a closed-trace
        // violation.
        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Completed,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("a duplicate end after closure is dropped");
        journal.shutdown();

        let records = recorder.records();
        assert_eq!(
            records
                .iter()
                .filter(|(trace, _)| match trace.legacy_agent_event() {
                    Some(AgentEvent::ChildSessionEnded { call_id, .. }) => {
                        call_id == "parent-call"
                    }
                    _ => false,
                })
                .count(),
            1,
            "the bracket must close exactly once"
        );
        assert!(journal.integrity_failure().is_none());
    }

    #[tokio::test]
    async fn finish_turn_refuses_an_open_child_until_the_bracket_closes() {
        let (_recorder, journal, parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child.clone(),
                    messages: Vec::new(),
                },
            )
            .await
            .expect("child start");

        let error = journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect_err("an open child must block the close");
        assert!(
            error.to_string().contains("was never ended"),
            "unexpected error: {error}"
        );
        assert!(
            journal.integrity_failure().is_none(),
            "refusing to close must not poison the journal"
        );

        sink.emit(AgentEvent::ChildSessionEnded {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
            reason: SessionEndReason::Cancelled,
            rounds: 0,
            tool_calls: 0,
            tool_errors: 0,
        })
        .await
        .expect("close the child bracket");
        sink.emit(AgentEvent::SessionEnded {
            session_id: parent,
            reason: SessionEndReason::Cancelled,
        })
        .await
        .expect("parent end");
        journal
            .finish_turn(SessionEndReason::Cancelled)
            .await
            .expect("the bracket is closed now");
        journal.shutdown();
    }

    #[tokio::test]
    async fn child_events_must_belong_to_the_active_parent_attempt() {
        let (_recorder, journal, _parent, child) = journal_with_parent_session().await;
        let sink = journal.sink().expect("sink");
        let child_sink = journal.child_sink().expect("child sink");
        open_child_bracket(&sink, &child).await;
        let next_parent = SessionId::new("retry");
        journal
            .begin_attempt(2, &next_parent)
            .expect("a retry becomes the active attempt");

        let error = child_sink
            .emit(
                child.clone(),
                "parent-call".to_owned(),
                AgentEvent::SessionStarted {
                    session_id: child,
                    messages: Vec::new(),
                },
            )
            .await
            .expect_err("evidence from a stale attempt must be rejected");

        assert!(
            error
                .to_string()
                .contains("instead of its parent attempt 1"),
            "unexpected error: {error}"
        );
        journal.shutdown();
    }

    #[tokio::test]
    async fn trace_events_are_grouped_into_bounded_commits_and_turn_end_shares_the_last_batch() {
        let recorder = Arc::new(BatchRecordingJournal::default());
        let cancel = CancellationToken::new();
        let journal = TurnJournal::with_capacity(
            Some(Arc::clone(&recorder) as Arc<dyn EventJournal>),
            cancel,
            JOURNAL_QUEUE_CAPACITY,
        );
        let session = SessionId::new("group-commit");
        journal
            .begin_turn(
                TurnId::new("turn-group-commit"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        journal
            .record_session_start(&session, &[])
            .await
            .expect("session metadata");
        let sink = journal.sink().expect("sink must exist");
        sink.emit(AgentEvent::SessionStarted {
            session_id: session.clone(),
            messages: Vec::new(),
        })
        .await
        .expect("session_started");
        for index in 0..300 {
            sink.emit(delta(&format!("delta-{index}")))
                .await
                .expect("delta must be admitted");
        }
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("finish must commit the final batch");
        journal.shutdown_and_wait().await;

        let stats = journal.stats();
        assert_eq!(stats.trace_events, 303);
        assert!(stats.commits >= 4);
        assert!(stats.max_batch_events > 1);
        assert!(stats.max_batch_bytes > 0);
        assert_eq!(stats.queued_bytes, 0);

        let batches = recorder.batches();
        let total: usize = batches.iter().map(Vec::len).sum();
        assert_eq!(
            total, 303,
            "turn_started + session_started + 300 deltas + turn_ended"
        );
        assert!(
            batches.len() <= 5,
            "the 300 streamed deltas must be coalesced, got {} batches",
            batches.len()
        );
        assert!(
            batches.iter().all(|batch| batch.len() <= BATCH_MAX_EVENTS),
            "each committed batch must stay within the event limit"
        );
        assert!(
            batches.iter().any(|batch| batch.len() > 1),
            "the writer must coalesce consecutive trace events"
        );
        assert!(matches!(
            batches
                .last()
                .and_then(|batch| batch.last())
                .map(|event| &event.payload),
            Some(TracePayload::TurnEnded {
                reason: SessionEndReason::Completed
            })
        ));
    }

    #[tokio::test]
    async fn journal_metrics_report_last_committed_batch_size() {
        let registry = MetricsRegistry::new();
        let recorder = Arc::new(BatchRecordingJournal::default());
        let cancel = CancellationToken::new();
        let journal = TurnJournal::with_metrics(
            Some(Arc::clone(&recorder) as Arc<dyn EventJournal>),
            cancel,
            Some(registry.clone()),
        );
        let session = SessionId::new("batch-metric");
        journal
            .begin_turn(
                TurnId::new("turn-batch-metric"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        let sink = journal.sink().expect("sink must exist");
        for index in 0..5 {
            sink.emit(delta(&format!("delta-{index}")))
                .await
                .expect("delta must be admitted");
        }
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("finish must commit the final batch");
        journal.shutdown_and_wait().await;

        let snapshot = registry.snapshot();
        let metric = snapshot
            .metrics
            .iter()
            .find(|metric| metric.name == "jessica_journal_commit_batch_size")
            .expect("commit batch size metric must be registered");
        assert!(
            metric.gauge.unwrap_or(0) > 0,
            "the last committed batch size must be recorded"
        );
    }

    #[tokio::test]
    async fn byte_budget_backpressures_data_until_the_writer_releases_capacity() {
        let recorder = Arc::new(RecordingJournal::default());
        let cancel = CancellationToken::new();
        let journal = TurnJournal::with_limits(
            Some(Arc::clone(&recorder) as Arc<dyn EventJournal>),
            cancel,
            16,
            JOURNAL_CONTROL_RESERVE_BYTES + 4096,
        );
        let session = SessionId::new("byte-budget");
        journal
            .begin_turn(
                TurnId::new("turn-byte-budget"),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal.begin_attempt(1, &session).expect("attempt");
        journal
            .record_session_start(&session, &[])
            .await
            .expect("metadata");

        recorder.block_agents();
        let sink = journal.sink().expect("sink must exist");
        let producer = tokio::spawn({
            let sink = Arc::clone(&sink);
            async move {
                let mut results = Vec::new();
                for index in 0..4 {
                    let text = format!("{index}{}", "a".repeat(3000));
                    results.push(sink.emit(delta(&text)).await);
                }
                results
            }
        });
        timeout(Duration::from_secs(2), recorder.entered.notified())
            .await
            .expect("the writer must enter the blocked commit");
        assert!(
            timeout(Duration::from_millis(50), async {
                while !producer.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "the byte budget must block the producer instead of growing without bound"
        );

        recorder.release_agents();
        let results = timeout(Duration::from_secs(2), producer)
            .await
            .expect("producer must finish after capacity returns")
            .expect("producer task must not panic");
        assert!(results.iter().all(Result::is_ok));
        journal
            .finish_turn(SessionEndReason::Completed)
            .await
            .expect("turn must close");
        journal.shutdown_and_wait().await;
        assert!(
            journal.stats().backpressure_waits >= 1,
            "the byte budget must record producer backpressure"
        );
        assert_eq!(
            recorder
                .records()
                .iter()
                .filter(|(trace, _)| {
                    trace
                        .legacy_agent_event()
                        .is_some_and(|event| matches!(event, AgentEvent::ModelDelta { .. }))
                })
                .count(),
            4
        );
    }

    #[tokio::test]
    async fn byte_budget_reserves_headroom_for_control_events() {
        let budget = JournalBudget::new(1024, 256, None);
        let data = budget
            .acquire(700, false)
            .await
            .expect("data budget must be available");
        let mut blocked = Box::pin(budget.acquire(100, false));
        assert!(
            timeout(Duration::from_millis(50), &mut blocked)
                .await
                .is_err(),
            "data admission must wait once the non-reserved budget is exhausted"
        );
        let control = timeout(Duration::from_millis(50), budget.acquire(200, true))
            .await
            .expect("control headroom must remain available")
            .expect("control admission must succeed");
        drop(control);
        drop(data);
    }

    #[test]
    fn terminal_and_control_events_are_classified_for_reserved_admission() {
        let session = SessionId::new("control-classification");
        assert!(is_control_event(&AgentEvent::SessionEnded {
            session_id: session.clone(),
            reason: SessionEndReason::Completed,
        }));
        assert!(is_control_event(&AgentEvent::BudgetExceeded {
            kind: jessica_core::types::BudgetKind::Stuck,
            message: "stopped".to_owned(),
        }));
        assert!(is_control_event(&AgentEvent::Error {
            message: "failed".to_owned(),
        }));
        assert!(!is_control_event(&delta("ordinary")));
    }
    #[tokio::test]
    async fn generic_domain_events_bypass_the_legacy_router_and_honor_child_brackets() {
        use jessica_core::event::{
            DomainEvent, EventData, EventEnvelope, EventPayload, EventRegistry,
        };

        #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        struct SkillJobRequested {
            job_key: String,
            session_id: SessionId,
        }

        impl EventData for SkillJobRequested {
            const KIND: &'static str = "skill.job.requested";
            const VERSION: u16 = 1;
        }

        let recorder = Arc::new(RecordingJournal::default());
        let (journal, _cancel) = active_journal(&recorder, 8);
        let turn_id = TurnId::new("turn-domain-envelope");
        let session = SessionId::new("domain-session");
        let child = SessionId::new("domain-child");
        journal
            .begin_turn(
                turn_id.clone(),
                TraceTurnMode::Fresh,
                vec![Message::user("go")],
                session.clone(),
            )
            .await
            .expect("turn must start");
        journal
            .begin_attempt(1, &session)
            .expect("attempt must open");

        let typed = SkillJobRequested {
            job_key: "job-1".to_owned(),
            session_id: session.clone(),
        };
        let mut registry = EventRegistry::builtin();
        registry
            .register::<SkillJobRequested>()
            .expect("new domain schema must register without touching RuntimeEvent");
        let domain = DomainEvent::from_typed(&typed).expect("typed event must encode");
        registry
            .validate(&domain)
            .expect("registered schema must validate");

        journal
            .record_event_envelope(EventEnvelope::new(
                EventAttribution::Attempt {
                    turn_id: turn_id.clone(),
                    attempt: 1,
                    session_id: session.clone(),
                },
                EventPayload::Domain(domain.clone()),
            ))
            .await
            .expect("generic domain event must persist without a legacy router branch");

        let orphan_child = EventEnvelope::new(
            EventAttribution::Child {
                turn_id: turn_id.clone(),
                attempt: 1,
                parent_call_id: "parent-call".to_owned(),
                session_id: child.clone(),
            },
            EventPayload::Domain(domain.clone()),
        );
        assert!(
            journal.record_event_envelope(orphan_child).await.is_err(),
            "a child domain event without an open bracket must be rejected"
        );

        let sink = journal.sink().expect("sink");
        sink.emit(AgentEvent::ChildSessionStarted {
            child_session_id: child.clone(),
            call_id: "parent-call".to_owned(),
        })
        .await
        .expect("child bracket must open");
        journal
            .record_event_envelope(EventEnvelope::new(
                EventAttribution::Child {
                    turn_id,
                    attempt: 1,
                    parent_call_id: "parent-call".to_owned(),
                    session_id: child.clone(),
                },
                EventPayload::Domain(domain),
            ))
            .await
            .expect("child domain event inside an open bracket must persist");

        journal.flush().await.expect("records must flush");
        journal.shutdown();
        let records = recorder.records();
        let parent_event = records
            .iter()
            .find(|(trace, _)| {
                matches!(
                    &trace.payload,
                    TracePayload::Event { event_kind, version, .. }
                        if event_kind.as_str() == "skill.job.requested" && *version == 1
                ) && trace.child_call_id().is_none()
            })
            .expect("generic domain event must be recorded");
        assert_eq!(parent_event.0.attempt, Some(1));
        assert_eq!(parent_event.0.session_id.as_ref(), Some(&session));
        assert!(
            parent_event.1.is_none(),
            "default domain events must be trace-only"
        );
        let child_event = records
            .iter()
            .find(|(trace, _)| trace.child_call_id() == Some("parent-call"))
            .expect("child domain event must preserve its parent call id");
        assert_eq!(child_event.0.session_id.as_ref(), Some(&child));
        assert!(child_event.1.is_none());
    }
}
