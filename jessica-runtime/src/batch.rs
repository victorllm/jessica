//! Coordination state for one sibling-child batch.
//!
//! The agent loop owns the batch: it records every parent `ToolCallStarted`
//! before dispatching, then drives the governed tool futures one at a time so
//! children start in call order and at most the configured number run at once.
//! The delegation executor participates through a task-local scope:
//!
//! * after the journal accepts `ChildSessionStarted`, the executor marks its
//!   ticket started, which lets the loop dispatch the next sibling;
//! * the executor defers its `ChildSessionEnded` instead of recording it, and
//!   the loop flushes all deferred ends in ticket order after every child
//!   settled.
//!
//! Only futures polled by the loop task see the scope; child agents run inside
//! those futures and never have a `delegate_task` tool, so they cannot join a
//! parent batch.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use jessica_core::events::EventSink;
use jessica_core::types::{AgentEvent, ToolCall, ToolResult};
use tokio::sync::broadcast;
use tokio::sync::mpsc;

tokio::task_local! {
    /// Batch whose governed tool futures are currently being polled.
    static ACTIVE_BATCH: Arc<BatchScope>;
}

/// Returns the batch the current task is polling, if any.
pub(crate) fn current() -> Option<Arc<BatchScope>> {
    ACTIVE_BATCH.try_with(Arc::clone).ok()
}

/// Runs `future` with `scope` visible to delegated tools.
pub(crate) async fn with_scope<F>(scope: Arc<BatchScope>, future: F) -> F::Output
where
    F: Future,
{
    ACTIVE_BATCH.scope(scope, future).await
}

/// One deferred parent-side child terminal and its sink-failure fallback.
struct DeferredEnd {
    /// Event to record once the whole batch has settled.
    event: AgentEvent,
    /// Result the executor would have returned had recording failed.
    fallback: ToolResult,
}

/// Sink and broadcast channel registered by the first child that starts.
struct Lifecycle {
    /// Parent-side sink that records child lifecycle events.
    sink: Option<Arc<dyn EventSink>>,
    /// Parent event channel the executor broadcasts on.
    events: Option<broadcast::Sender<AgentEvent>>,
}

/// Shared state for one sibling batch.
pub(crate) struct BatchScope {
    /// Ticket assigned to each parent call id, in call order.
    ticket_by_call: BTreeMap<String, usize>,
    /// Signals that a ticket reached `ChildSessionStarted`.
    started: mpsc::UnboundedSender<usize>,
    /// Lifecycle plumbing captured from the executor on first start.
    lifecycle: Mutex<Option<Lifecycle>>,
    /// Deferred child terminals indexed by ticket.
    ends: Mutex<Vec<Option<DeferredEnd>>>,
}

impl BatchScope {
    /// Creates a scope for `calls` and returns its start-signal receiver.
    pub(crate) fn new(calls: &[ToolCall]) -> (Arc<Self>, mpsc::UnboundedReceiver<usize>) {
        let (started, receiver) = mpsc::unbounded_channel();
        let ticket_by_call = calls
            .iter()
            .enumerate()
            .map(|(ticket, call)| (call.id.clone(), ticket))
            .collect();
        let ends = calls.iter().map(|_| None).collect();
        (
            Arc::new(Self {
                ticket_by_call,
                started,
                lifecycle: Mutex::new(None),
                ends: Mutex::new(ends),
            }),
            receiver,
        )
    }

    /// Returns the ticket of `call_id` when it belongs to this batch.
    pub(crate) fn ticket(&self, call_id: &str) -> Option<usize> {
        self.ticket_by_call.get(call_id).copied()
    }

    /// Captures the executor's lifecycle sink and broadcast channel once.
    pub(crate) fn register_lifecycle(
        &self,
        sink: Option<Arc<dyn EventSink>>,
        events: Option<broadcast::Sender<AgentEvent>>,
    ) {
        let mut slot = self
            .lifecycle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_none() {
            *slot = Some(Lifecycle { sink, events });
        }
    }

    /// Reports that the child for `ticket` has been recorded as started.
    pub(crate) fn mark_started(&self, ticket: usize) {
        let _ = self.started.send(ticket);
    }

    /// Defers a child terminal so the loop can record ends in call order.
    pub(crate) fn defer_end(&self, ticket: usize, event: AgentEvent, fallback: ToolResult) {
        let mut ends = self
            .ends
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(slot) = ends.get_mut(ticket) {
            *slot = Some(DeferredEnd { event, fallback });
        }
    }

    /// Records every deferred terminal in ticket order through the executor's
    /// lifecycle plumbing.
    ///
    /// Returns the tickets whose sink rejected the event together with the
    /// error result the executor would have returned in the sequential path.
    pub(crate) async fn flush_ends(&self) -> Vec<(usize, ToolResult)> {
        let deferred = std::mem::take(
            &mut *self
                .ends
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        let lifecycle = self
            .lifecycle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|lifecycle| (lifecycle.sink.clone(), lifecycle.events.clone()));
        let Some((sink, events)) = lifecycle else {
            return Vec::new();
        };

        let mut failed = Vec::new();
        for (ticket, deferred) in deferred.into_iter().enumerate() {
            let Some(deferred) = deferred else {
                continue;
            };
            let accepted = match &sink {
                Some(sink) => sink.emit(deferred.event.clone()).await.is_ok(),
                None => true,
            };
            if !accepted {
                failed.push((ticket, deferred.fallback));
                continue;
            }
            if let Some(events) = &events {
                let _ = events.send(deferred.event);
            }
        }
        failed
    }
}
