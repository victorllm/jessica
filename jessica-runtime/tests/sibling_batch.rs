//! Behaviour tests for bounded sibling delegation batches.

#![allow(deprecated)]
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
use jessica_core::tool::{Tool, ToolRegistry, ToolSchema};
use jessica_core::types::{
    AgentEvent, Budget, Message, Role, SessionEndReason, SessionId, ToolCall,
};
use jessica_runtime::{
    AgentChildExecutor, AgentLoop, CHILD_AGENT_SYSTEM_PROMPT, ChildToolFactory,
    DELEGATE_TASK_TOOL_NAME, DelegateTaskTool, DelegationBatchPolicy, DelegationError,
    DelegationLimits, ParentCapabilities,
};
use serde_json::json;
use tokio::sync::Barrier;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Routes parent requests to a script and child requests by task.
struct BatchProvider {
    /// Scripted parent model turns, served in order.
    parent: Mutex<VecDeque<Vec<LlmEvent>>>,
    /// Optional rendezvous both children must reach before answering.
    barrier: Option<Arc<Barrier>>,
    /// Tasks whose child model call must hang forever.
    hanging: Vec<String>,
    /// Sends each task that enters the model call.
    entered: Option<mpsc::UnboundedSender<String>>,
    /// Child model calls currently inside `stream_chat`.
    active_children: AtomicUsize,
    /// Highest observed number of concurrent child model calls.
    max_active_children: AtomicUsize,
    /// Tasks of child model calls in arrival order.
    child_tasks: Mutex<Vec<String>>,
}

impl BatchProvider {
    /// Creates a provider with the given parent script.
    fn new(parent: Vec<Vec<LlmEvent>>) -> Self {
        Self {
            parent: Mutex::new(parent.into()),
            barrier: None,
            hanging: Vec::new(),
            entered: None,
            active_children: AtomicUsize::new(0),
            max_active_children: AtomicUsize::new(0),
            child_tasks: Mutex::new(Vec::new()),
        }
    }

    /// Makes every child wait for all siblings at `barrier` before answering.
    fn with_barrier(mut self, barrier: Arc<Barrier>) -> Self {
        self.barrier = Some(barrier);
        self
    }

    /// Makes the named tasks' children hang after entering the model call.
    fn with_hanging(mut self, tasks: &[&str]) -> Self {
        self.hanging = tasks.iter().map(|task| (*task).to_owned()).collect();
        self
    }

    /// Reports each child that enters the model call on `entered`.
    fn with_entered(mut self, entered: mpsc::UnboundedSender<String>) -> Self {
        self.entered = Some(entered);
        self
    }

    /// Returns the highest observed concurrency across child model calls.
    fn max_active(&self) -> usize {
        self.max_active_children.load(Ordering::SeqCst)
    }

    /// Returns the tasks of child model calls in arrival order.
    fn child_tasks(&self) -> Vec<String> {
        self.child_tasks
            .lock()
            .expect("child tasks mutex poisoned")
            .clone()
    }
}

#[async_trait]
impl LlmProvider for BatchProvider {
    async fn stream_chat(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let is_child = messages.first().is_some_and(|message| {
            message.role == Role::System && message.content == CHILD_AGENT_SYSTEM_PROMPT
        });
        if !is_child {
            let events = self
                .parent
                .lock()
                .expect("parent script mutex poisoned")
                .pop_front()
                .expect("parent script exhausted");
            return Ok(Box::pin(futures::stream::iter(events)));
        }

        let task = messages
            .get(1)
            .map(|message| message.content.clone())
            .expect("a child request must carry the task message");
        self.child_tasks
            .lock()
            .expect("child tasks mutex poisoned")
            .push(task.clone());
        if let Some(entered) = &self.entered {
            let _ = entered.send(task.clone());
        }
        let active = self.active_children.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active_children.fetch_max(active, Ordering::SeqCst);
        if let Some(barrier) = &self.barrier {
            barrier.wait().await;
        }
        if self.hanging.iter().any(|hanging| hanging == &task) {
            std::future::pending::<()>().await;
        }
        self.active_children.fetch_sub(1, Ordering::SeqCst);

        let text = format!("answer for {task}");
        Ok(Box::pin(futures::stream::iter(vec![
            LlmEvent::TextDelta { text },
            LlmEvent::Done { usage: None },
        ])))
    }
}

/// Factory for children that request no tools.
struct NoToolFactory;

impl ChildToolFactory for NoToolFactory {
    fn build(&self, names: &[String]) -> Result<Vec<Arc<dyn Tool>>, DelegationError> {
        assert!(
            names.is_empty(),
            "the tests only delegate children without tools"
        );
        Ok(Vec::new())
    }
}

/// Builds a parent agent whose only tool is `delegate_task`.
///
/// Returns the agent and the parent event receiver; the executor broadcasts
/// child lifecycle events on the same channel.
fn parent_agent(
    provider: Arc<BatchProvider>,
    policy: Option<u32>,
    limits: DelegationLimits,
) -> (Arc<AgentLoop>, broadcast::Receiver<AgentEvent>) {
    let (sender, receiver) = broadcast::channel(256);
    let executor = AgentChildExecutor::new(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::new(NoToolFactory),
        ParentCapabilities::new(Vec::new(), Vec::new()),
        limits,
    )
    .expect("test limits must be valid")
    .with_event_sender(sender.clone());

    let mut registry = ToolRegistry::new();
    registry
        .register(Arc::new(DelegateTaskTool::new(Arc::new(executor))))
        .expect("delegate_task must register");

    let mut agent = AgentLoop::new(
        provider,
        Arc::new(registry),
        Budget::new(u64::MAX, Duration::from_secs(30), 8),
        sender,
    );
    if let Some(limit) = policy {
        agent = agent.with_batch_policy(Arc::new(DelegationBatchPolicy::new(limit)));
    }
    (Arc::new(agent), receiver)
}

/// Builds a parent tool round with the given calls.
fn parent_tool_round(calls: Vec<ToolCall>) -> Vec<LlmEvent> {
    let mut events: Vec<LlmEvent> = calls
        .into_iter()
        .map(|call| LlmEvent::ToolCallRequested { call })
        .collect();
    events.push(LlmEvent::Done { usage: None });
    events
}

/// Builds a parent text round.
fn parent_text_round(text: &str) -> Vec<LlmEvent> {
    vec![
        LlmEvent::TextDelta {
            text: text.to_owned(),
        },
        LlmEvent::Done { usage: None },
    ]
}

/// Builds a `delegate_task` call with no child tools.
fn delegate_call(id: &str, task: &str) -> ToolCall {
    ToolCall::new(
        id,
        DELEGATE_TASK_TOOL_NAME,
        json!({"task": task, "tools": []}),
    )
}

/// Drains every buffered parent event.
fn drain(receiver: &mut broadcast::Receiver<AgentEvent>) -> Vec<AgentEvent> {
    let mut events = Vec::new();
    loop {
        match receiver.try_recv() {
            Ok(event) => events.push(event),
            Err(broadcast::error::TryRecvError::Empty)
            | Err(broadcast::error::TryRecvError::Closed) => break,
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                panic!("parent events lagged by {skipped}")
            }
        }
    }
    events
}

/// Positions of parent tool starts.
fn tool_start_positions(events: &[AgentEvent]) -> Vec<usize> {
    events
        .iter()
        .enumerate()
        .filter(|(_, event)| matches!(event, AgentEvent::ToolCallStarted { .. }))
        .map(|(index, _)| index)
        .collect()
}

/// Positions of parent tool finishes.
fn tool_finish_positions(events: &[AgentEvent]) -> Vec<usize> {
    events
        .iter()
        .enumerate()
        .filter(|(_, event)| matches!(event, AgentEvent::ToolCallFinished { .. }))
        .map(|(index, _)| index)
        .collect()
}

/// Parent call ids of every `ToolCallStarted`, in order.
fn started_call_ids(events: &[AgentEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ToolCallStarted { call } => Some(call.id.clone()),
            _ => None,
        })
        .collect()
}

/// Parent call ids of every child terminal, in order.
fn ended_call_ids(events: &[AgentEvent]) -> Vec<(String, SessionEndReason)> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ChildSessionEnded {
                call_id, reason, ..
            } => Some((call_id.clone(), *reason)),
            _ => None,
        })
        .collect()
}

/// Parent call ids of every child start, in order.
fn child_started_call_ids(events: &[AgentEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ChildSessionStarted { call_id, .. } => Some(call_id.clone()),
            _ => None,
        })
        .collect()
}

/// Positions of child terminals.
fn child_end_positions(events: &[AgentEvent]) -> Vec<usize> {
    events
        .iter()
        .enumerate()
        .filter(|(_, event)| matches!(event, AgentEvent::ChildSessionEnded { .. }))
        .map(|(index, _)| index)
        .collect()
}

/// Returns a successful delegation answer from the recorded tool message.
fn tool_answer(message: &Message) -> String {
    let value: serde_json::Value =
        serde_json::from_str(&message.content).expect("delegation result must be JSON");
    assert_eq!(value["status"], json!("ok"));
    value["answer"]
        .as_str()
        .expect("answer must be a string")
        .to_owned()
}

fn parent_session() -> SessionId {
    SessionId::new("parent")
}

fn starting_messages() -> Vec<Message> {
    vec![Message::user("start")]
}

#[tokio::test]
async fn two_sibling_children_overlap_and_follow_call_order() {
    let barrier = Arc::new(Barrier::new(2));
    let provider = Arc::new(
        BatchProvider::new(vec![
            parent_tool_round(vec![
                delegate_call("call-a", "alpha"),
                delegate_call("call-b", "beta"),
            ]),
            parent_text_round("parent done"),
        ])
        .with_barrier(barrier),
    );
    let (agent, mut events) = parent_agent(
        Arc::clone(&provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );

    let run = agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            None,
            CancellationToken::new(),
        )
        .await;
    let events = drain(&mut events);

    assert_eq!(run.reason, SessionEndReason::Completed);
    assert_eq!((run.rounds, run.tool_calls, run.tool_errors), (2, 2, 0));
    assert_eq!(
        provider.max_active(),
        2,
        "the barrier can only release when both children are inside the model call"
    );
    assert_eq!(provider.child_tasks(), vec!["alpha", "beta"]);

    let starts = tool_start_positions(&events);
    let finishes = tool_finish_positions(&events);
    assert_eq!(started_call_ids(&events), vec!["call-a", "call-b"]);
    assert_eq!(starts.len(), 2);
    assert_eq!(finishes.len(), 2);
    assert!(
        *starts.last().unwrap() < finishes[0],
        "every parent start must precede every finish: {events:?}"
    );
    assert_eq!(
        child_started_call_ids(&events),
        vec!["call-a", "call-b"],
        "child starts must follow call order"
    );
    assert_eq!(
        ended_call_ids(&events),
        vec![
            ("call-a".to_owned(), SessionEndReason::Completed),
            ("call-b".to_owned(), SessionEndReason::Completed),
        ],
        "child terminals must follow call order"
    );
    assert!(
        *child_end_positions(&events).last().unwrap() < finishes[0],
        "all child terminals must precede the parent finishes: {events:?}"
    );

    // The transcript feeds the model one result per call in call order.
    let tool_messages: Vec<&Message> = run
        .messages
        .iter()
        .filter(|message| message.role == Role::Tool)
        .collect();
    assert_eq!(tool_messages.len(), 2);
    assert_eq!(tool_messages[0].tool_call_id.as_deref(), Some("call-a"));
    assert_eq!(tool_messages[1].tool_call_id.as_deref(), Some("call-b"));
    assert_eq!(tool_answer(tool_messages[0]), "answer for alpha");
    assert_eq!(tool_answer(tool_messages[1]), "answer for beta");
}

#[tokio::test]
async fn limit_one_degrades_to_sequential_with_identical_results() {
    let script = || {
        vec![
            parent_tool_round(vec![
                delegate_call("call-a", "alpha"),
                delegate_call("call-b", "beta"),
            ]),
            parent_text_round("parent done"),
        ]
    };

    let sequential_provider = Arc::new(BatchProvider::new(script()));
    let (sequential_agent, mut sequential_events) = parent_agent(
        Arc::clone(&sequential_provider),
        Some(1),
        DelegationLimits::default(),
    );
    let sequential = sequential_agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            None,
            CancellationToken::new(),
        )
        .await;
    let sequential_events = drain(&mut sequential_events);

    let batch_provider = Arc::new(BatchProvider::new(script()));
    let (batch_agent, mut batch_events) = parent_agent(
        Arc::clone(&batch_provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );
    let batch = batch_agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            None,
            CancellationToken::new(),
        )
        .await;
    let batch_events = drain(&mut batch_events);

    assert_eq!(sequential_provider.max_active(), 1);
    assert_eq!(sequential.reason, SessionEndReason::Completed);
    assert_eq!(
        sequential.messages, batch.messages,
        "limit 1 must not change results"
    );

    let starts = tool_start_positions(&sequential_events);
    let finishes = tool_finish_positions(&sequential_events);
    assert_eq!(starts.len(), 2);
    assert_eq!(finishes.len(), 2);
    for (start, finish) in starts.iter().zip(&finishes) {
        assert!(start < finish, "each call must start and finish in place");
    }
    assert!(
        finishes[0] < starts[1],
        "the sequential path must not overlap calls: {sequential_events:?}"
    );
    assert_eq!(
        child_started_call_ids(&sequential_events),
        vec!["call-a", "call-b"]
    );
    assert_eq!(
        ended_call_ids(&sequential_events),
        vec![
            ("call-a".to_owned(), SessionEndReason::Completed),
            ("call-b".to_owned(), SessionEndReason::Completed),
        ]
    );

    let batch_starts = tool_start_positions(&batch_events);
    let batch_finishes = tool_finish_positions(&batch_events);
    assert!(
        *batch_starts.last().unwrap() < batch_finishes[0],
        "the batch path must record every start before any finish"
    );
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_child_does_not_cancel_its_sibling() {
    let provider = Arc::new(
        BatchProvider::new(vec![
            parent_tool_round(vec![
                delegate_call("call-slow", "slow"),
                delegate_call("call-fast", "fast"),
            ]),
            parent_text_round("parent done"),
        ])
        .with_hanging(&["slow"]),
    );
    let (agent, mut events) = parent_agent(
        Arc::clone(&provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );

    let run = agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            None,
            CancellationToken::new(),
        )
        .await;
    let events = drain(&mut events);

    assert_eq!(run.reason, SessionEndReason::Completed);
    assert_eq!((run.tool_calls, run.tool_errors), (2, 1));

    let tool_messages: Vec<&Message> = run
        .messages
        .iter()
        .filter(|message| message.role == Role::Tool)
        .collect();
    assert_eq!(tool_messages.len(), 2);
    assert_eq!(tool_messages[0].tool_call_id.as_deref(), Some("call-slow"));
    assert_eq!(tool_messages[1].tool_call_id.as_deref(), Some("call-fast"));
    assert!(
        tool_messages[0].content.contains("timed out after 8000ms"),
        "the slow child must report its own timeout: {}",
        tool_messages[0].content
    );
    assert_eq!(tool_answer(tool_messages[1]), "answer for fast");

    assert_eq!(
        ended_call_ids(&events),
        vec![
            ("call-slow".to_owned(), SessionEndReason::Cancelled),
            ("call-fast".to_owned(), SessionEndReason::Completed),
        ],
        "the timeout closes only the slow child"
    );
}

#[tokio::test]
async fn parent_cancellation_drops_every_in_flight_child() {
    let barrier = Arc::new(Barrier::new(2));
    let (entered_sender, mut entered_receiver) = mpsc::unbounded_channel();
    let provider = Arc::new(
        BatchProvider::new(vec![parent_tool_round(vec![
            delegate_call("call-a", "alpha"),
            delegate_call("call-b", "beta"),
        ])])
        .with_barrier(barrier)
        .with_hanging(&["alpha", "beta"])
        .with_entered(entered_sender),
    );
    let (agent, mut events) = parent_agent(
        Arc::clone(&provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );
    let cancel = CancellationToken::new();

    let handle = tokio::spawn({
        let agent = Arc::clone(&agent);
        let cancel = cancel.clone();
        async move {
            agent
                .run_with_transcript(parent_session(), starting_messages(), None, cancel)
                .await
        }
    });

    assert_eq!(entered_receiver.recv().await.as_deref(), Some("alpha"));
    assert_eq!(entered_receiver.recv().await.as_deref(), Some("beta"));
    cancel.cancel();
    let run = handle.await.expect("the loop task must not panic");
    let events = drain(&mut events);

    assert_eq!(run.reason, SessionEndReason::Cancelled);
    assert_eq!(child_started_call_ids(&events), vec!["call-a", "call-b"]);
    assert!(
        child_end_positions(&events).is_empty(),
        "the cancelled batch must not record child terminals: {events:?}"
    );
    assert!(
        tool_finish_positions(&events).is_empty(),
        "a cancelled batch must not finish any call: {events:?}"
    );
    assert!(matches!(
        events.last(),
        Some(AgentEvent::SessionEnded {
            reason: SessionEndReason::Cancelled,
            ..
        })
    ));
}

#[tokio::test]
async fn a_round_that_exceeds_the_parent_quota_keeps_the_sequential_error_point() {
    let provider = Arc::new(BatchProvider::new(vec![parent_tool_round(vec![
        delegate_call("call-a", "alpha"),
        delegate_call("call-b", "beta"),
    ])]));
    let (agent, mut events) = parent_agent(
        Arc::clone(&provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );

    let run = agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            Some(1),
            CancellationToken::new(),
        )
        .await;
    let events = drain(&mut events);

    assert_eq!(run.reason, SessionEndReason::Error);
    assert!(run.tool_call_limit_hit);
    assert_eq!(
        run.error.as_deref(),
        Some("maximum tool calls (1) exceeded")
    );
    assert_eq!(
        started_call_ids(&events),
        vec!["call-a"],
        "the over-limit call must not be recorded as started"
    );
    assert_eq!(provider.child_tasks(), vec!["alpha"]);
    assert_eq!(child_started_call_ids(&events), vec!["call-a"]);
}

#[tokio::test]
async fn a_round_that_fits_the_parent_quota_runs_as_one_batch() {
    let provider = Arc::new(BatchProvider::new(vec![
        parent_tool_round(vec![
            delegate_call("call-a", "alpha"),
            delegate_call("call-b", "beta"),
        ]),
        parent_text_round("parent done"),
    ]));
    let (agent, mut events) = parent_agent(
        Arc::clone(&provider),
        Some(2),
        DelegationLimits {
            max_concurrent_children: 2,
            ..DelegationLimits::default()
        },
    );

    let run = agent
        .run_with_transcript(
            parent_session(),
            starting_messages(),
            Some(2),
            CancellationToken::new(),
        )
        .await;
    let events = drain(&mut events);

    assert_eq!(run.reason, SessionEndReason::Completed);
    assert_eq!((run.tool_calls, run.tool_errors), (2, 0));
    let starts = tool_start_positions(&events);
    let finishes = tool_finish_positions(&events);
    assert_eq!(starts.len(), 2);
    assert!(
        *starts.last().unwrap() < finishes[0],
        "the whole quota-fitting round must be one batch"
    );
}
