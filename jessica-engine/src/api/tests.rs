use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::time::Duration;

use async_trait::async_trait;
use jessica_core::acceptance::{AcceptanceCheck, AcceptanceContext, AcceptanceResult};
use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
use jessica_core::tool::{Tool, ToolSchema};
use jessica_core::trace::{TraceEvent, TracePayload, TraceTurnMode, TurnId};
use jessica_core::types::{Budget, Message, TokenUsage, ToolCall, ToolResult};
use jessica_memory::EventStore;
use jessica_runtime::{DelegationLimits, RecordedEvent};
use serde_json::{Value, json};

use super::*;
use crate::config::{
    AcceptanceConfig, ApprovalConfig, ApprovalMode, CatalogLimits, ContextConfig,
    ContextConfigError, PolicyConfig, PolicyRule, ResultConfig, RuleAction, ToolExecutionConfig,
    ToolSelector, TracePolicy,
};
use crate::context::COMPRESSED_CONTEXT_MARKER;
use crate::ports::{
    IdSource, MemoryPort, SessionStore, SkillPort, SystemPromptSource, ToolContext,
    ToolPermissionDecision, TraceStore, TurnObserver, TurnTrace,
};
use crate::recorder::{EventJournal, RecorderError, SqliteTraceStore, StoredSession};
use crate::tooling::{
    ApprovalPolicy, CatalogProfile, ToolCatalog, ToolDescriptor, ToolLimits, ToolMetadata,
    ToolSource,
};

struct UnusedProvider;

#[async_trait]
impl LlmProvider for UnusedProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        Err(LlmError::Request {
            message: "test provider must not be called during assembly".to_owned(),
        })
    }
}

struct EmptyTools;

#[async_trait]
impl ToolProvider for EmptyTools {
    async fn provide(&self, _context: &ToolContext<'_>) -> Result<ToolCatalog, EngineError> {
        Ok(ToolCatalog::new())
    }
}

struct AllowGate;

#[async_trait]
impl ToolPermissionGate for AllowGate {
    async fn request_permission(&self, _call: &ToolCall) -> ToolPermissionDecision {
        ToolPermissionDecision::Allow
    }
}

fn provider() -> Arc<dyn LlmProvider> {
    Arc::new(UnusedProvider)
}

fn tools() -> Arc<dyn ToolProvider> {
    Arc::new(EmptyTools)
}

fn config() -> EngineConfig {
    EngineConfig::new(TracePolicy::Disabled)
}

fn base_builder() -> EngineBuilder {
    EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .config(config())
}

#[test]
fn every_required_host_dependency_is_reported_by_its_own_variant() {
    let missing_provider = EngineBuilder::new()
        .tool_provider(tools())
        .config(config())
        .build()
        .expect_err("a provider is mandatory");
    assert!(matches!(missing_provider, EngineError::MissingProvider));

    let missing_tools = EngineBuilder::new()
        .provider(provider())
        .config(config())
        .build()
        .expect_err("a tool provider is mandatory");
    assert!(matches!(missing_tools, EngineError::MissingToolProvider));

    let missing_config = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .build()
        .expect_err("an engine config is mandatory");
    assert!(matches!(missing_config, EngineError::MissingConfig));

    let missing_child_factory = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .config(config().with_delegation(Some(DelegationLimits::default())))
        .build()
        .expect_err("delegation needs a child tool factory");
    assert!(matches!(
        missing_child_factory,
        EngineError::MissingChildToolFactory
    ));
}

#[test]
fn delegation_timeout_must_be_strictly_below_the_parent_tool_timeout() {
    let limits = DelegationLimits {
        timeout: Duration::from_millis(10_000),
        ..DelegationLimits::default()
    };
    let tools_config = ToolExecutionConfig {
        timeout: Duration::from_millis(10_000),
        ..ToolExecutionConfig::default()
    };
    let configured = config()
        .with_delegation(Some(limits))
        .with_tools(tools_config);

    let error = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .config(configured)
        .build()
        .expect_err("a child timeout equal to the parent tool timeout must be rejected");

    assert!(
        matches!(
            error,
            EngineError::Delegation(jessica_runtime::DelegationError::TimeoutNotBelowParent { .. })
        ),
        "unexpected error: {error:?}"
    );
}

#[test]
fn an_ask_rule_without_a_gate_fails_assembly() {
    let policy = PolicyConfig {
        allowed_tools: vec!["read_file".to_owned()],
        rules: vec![PolicyRule {
            id: "ask-read".to_owned(),
            tool: Some(ToolSelector::One("read_file".to_owned())),
            path_glob: None,
            program: None,
            args_prefix: None,
            action: RuleAction::Ask,
            reason: None,
        }],
    };
    let configured = EngineConfig::new(TracePolicy::Disabled).with_policy(policy);

    let error = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .config(configured)
        .build()
        .expect_err("an ask rule cannot run without a gate");

    assert!(matches!(error, EngineError::MissingApprovalGate));
}

#[test]
fn a_gate_lets_an_explicit_ask_configuration_assemble() {
    let configured = EngineConfig::new(TracePolicy::Disabled).with_approval(ApprovalConfig {
        mode: ApprovalMode::Ask,
        explicit: true,
    });

    let engine = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .approval_gate(Arc::new(AllowGate))
        .config(configured)
        .build()
        .expect("explicit ask with a gate must assemble");

    assert_eq!(engine.config().approval().mode, ApprovalMode::Ask);
    assert!(engine.config().approval().explicit);
}

#[test]
fn engine_exposes_the_result_and_turn_configuration_it_was_built_with() {
    let result_config = ResultConfig {
        max_inline_bytes: 4096,
        ..ResultConfig::default()
    };
    let configured = config().with_result(result_config.clone());
    let engine = base_builder()
        .config(configured)
        .build()
        .expect("the complete builder must assemble");

    assert_eq!(engine.config().result(), &result_config);
    assert_eq!(engine.config().trace_policy(), TracePolicy::Disabled);
}

#[test]
fn an_invalid_context_budget_fails_assembly_before_any_turn_starts() {
    let configured = config().with_context(ContextConfig {
        max_context_tokens: 1_000,
        reserve_output_tokens: 1_000,
        ..ContextConfig::default()
    });

    let error = base_builder()
        .config(configured)
        .build()
        .expect_err("a context reservation covering the whole window is invalid");

    assert!(matches!(
        error,
        EngineError::InvalidContextConfig(ContextConfigError::ReserveOutputNotBelowMax { .. })
    ));
}

#[test]
fn a_valid_context_budget_is_exposed_on_the_built_engine() {
    let context = ContextConfig {
        enabled: true,
        max_context_tokens: 64_000,
        reserve_output_tokens: 4_000,
        compression_threshold: 0.9,
        keep_recent_turns: 3,
        summary_max_tokens: 1_500,
    };
    let engine = base_builder()
        .config(config().with_context(context.clone()))
        .build()
        .expect("a valid context budget must assemble");

    assert_eq!(engine.config().context(), &context);
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Creates a unique directory and removes it on drop.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "jessica-engine-api-{label}-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temp dir must be created");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct MockTool {
    name: &'static str,
    content: String,
    calls: Arc<AtomicU32>,
}

impl MockTool {
    fn new(name: &'static str, content: impl Into<String>) -> Self {
        Self {
            name,
            content: content.into(),
            calls: Arc::new(AtomicU32::new(0)),
        }
    }
}

#[async_trait]
impl Tool for MockTool {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> ToolSchema {
        json!({"type": "function", "function": {"name": self.name}})
    }

    async fn execute(&self, _args: Value) -> ToolResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        ToolResult::success(String::new(), self.content.clone())
    }
}

struct StaticTools {
    catalog: ToolCatalog,
}

#[async_trait]
impl ToolProvider for StaticTools {
    async fn provide(&self, _context: &ToolContext<'_>) -> Result<ToolCatalog, EngineError> {
        Ok(self.catalog.clone())
    }
}

struct ScriptedProvider {
    calls: AtomicU32,
    tool_name: &'static str,
    final_text: &'static str,
    usage: TokenUsage,
}

impl ScriptedProvider {
    fn new(tool_name: &'static str, final_text: &'static str, usage: TokenUsage) -> Self {
        Self {
            calls: AtomicU32::new(0),
            tool_name,
            final_text,
            usage,
        }
    }
}

#[async_trait]
impl LlmProvider for ScriptedProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let events = if call == 0 {
            vec![
                LlmEvent::ToolCallRequested {
                    call: ToolCall::new("call-1", self.tool_name, json!({})),
                },
                LlmEvent::Done {
                    usage: Some(self.usage),
                },
            ]
        } else {
            vec![
                LlmEvent::TextDelta {
                    text: self.final_text.to_owned(),
                },
                LlmEvent::Done {
                    usage: Some(self.usage),
                },
            ]
        };
        Ok(Box::pin(futures::stream::iter(events)))
    }
}

struct TextProvider {
    text: &'static str,
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for TextProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        Ok(Box::pin(futures::stream::iter(vec![
            LlmEvent::TextDelta {
                text: self.text.to_owned(),
            },
            LlmEvent::Done {
                usage: Some(self.usage),
            },
        ])))
    }
}

/// Emits one text delta per entry, then a single `Done`.
struct DeltaProvider {
    texts: Vec<String>,
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for DeltaProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let mut events: Vec<LlmEvent> = self
            .texts
            .iter()
            .map(|text| LlmEvent::TextDelta { text: text.clone() })
            .collect();
        events.push(LlmEvent::Done {
            usage: Some(self.usage),
        });
        Ok(Box::pin(futures::stream::iter(events)))
    }
}

/// Counts provider calls so a test can prove the model was never reached.
struct CountingProvider {
    calls: Arc<AtomicU32>,
    usage: TokenUsage,
}

#[async_trait]
impl LlmProvider for CountingProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures::stream::iter(vec![LlmEvent::Done {
            usage: Some(self.usage),
        }])))
    }
}

/// Returns scripted outputs in order and records every prompt it sees.
struct RecordingProvider {
    outputs: Mutex<Vec<Vec<LlmEvent>>>,
    prompts: Mutex<Vec<Vec<Message>>>,
    schemas: Mutex<Vec<Vec<ToolSchema>>>,
    calls: AtomicU32,
}

impl RecordingProvider {
    fn new(outputs: Vec<Vec<LlmEvent>>) -> Self {
        Self {
            outputs: Mutex::new(outputs),
            prompts: Mutex::new(Vec::new()),
            schemas: Mutex::new(Vec::new()),
            calls: AtomicU32::new(0),
        }
    }

    fn prompts(&self) -> Vec<Vec<Message>> {
        self.prompts
            .lock()
            .expect("prompts must not be poisoned")
            .clone()
    }

    fn schemas(&self) -> Vec<Vec<ToolSchema>> {
        self.schemas
            .lock()
            .expect("schemas must not be poisoned")
            .clone()
    }

    fn call_count(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

fn text_events(text: &str) -> Vec<LlmEvent> {
    vec![
        LlmEvent::TextDelta {
            text: text.to_owned(),
        },
        LlmEvent::Done {
            usage: Some(TokenUsage::new(1, 1)),
        },
    ]
}

#[async_trait]
impl LlmProvider for RecordingProvider {
    async fn stream_chat(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        self.prompts
            .lock()
            .expect("prompts must not be poisoned")
            .push(messages.to_vec());
        self.schemas
            .lock()
            .expect("schemas must not be poisoned")
            .push(tools.to_vec());
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut outputs = self.outputs.lock().expect("outputs must not be poisoned");
        let events = if outputs.is_empty() {
            text_events("done")
        } else {
            outputs.remove(0)
        };
        drop(outputs);
        Ok(Box::pin(futures::stream::iter(events)))
    }
}

/// Records the model-visible tool names on every provider call.
struct ToolCapturingProvider {
    seen: Mutex<Vec<Vec<String>>>,
    calls: AtomicU32,
}

impl ToolCapturingProvider {
    fn new() -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            calls: AtomicU32::new(0),
        }
    }

    fn offered_tools(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("tool names must not be poisoned")
            .first()
            .cloned()
            .unwrap_or_default()
    }

    fn call_count(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LlmProvider for ToolCapturingProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen
            .lock()
            .expect("tool names must not be poisoned")
            .push(
                tools
                    .iter()
                    .map(|schema| {
                        schema["function"]["name"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned()
                    })
                    .collect(),
            );
        Ok(Box::pin(futures::stream::iter(text_events("done"))))
    }
}

/// A tool whose name is chosen at runtime for child factories.
struct NamedMockTool {
    name: String,
}

#[async_trait]
impl Tool for NamedMockTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> ToolSchema {
        json!({
            "type": "function",
            "function": {"name": self.name, "parameters": {"type": "object"}}
        })
    }

    async fn execute(&self, _args: Value) -> ToolResult {
        ToolResult::success(String::new(), "ok")
    }
}

/// Records the narrowed tool set offered to every child agent.
#[derive(Default)]
struct RecordingChildFactory {
    calls: Mutex<Vec<Vec<String>>>,
}

impl RecordingChildFactory {
    fn calls(&self) -> Vec<Vec<String>> {
        self.calls
            .lock()
            .expect("child factory calls must not be poisoned")
            .clone()
    }
}

impl ChildToolFactory for RecordingChildFactory {
    fn build(
        &self,
        names: &[String],
    ) -> Result<Vec<Arc<dyn jessica_core::tool::Tool>>, jessica_runtime::DelegationError> {
        self.calls
            .lock()
            .expect("child factory calls must not be poisoned")
            .push(names.to_vec());
        Ok(names
            .iter()
            .map(|name| Arc::new(NamedMockTool { name: name.clone() }) as Arc<dyn Tool>)
            .collect())
    }
}

fn delegate_events(task: &str, tools: &[&str]) -> Vec<LlmEvent> {
    vec![
        LlmEvent::ToolCallRequested {
            call: ToolCall::new(
                "call-1",
                DELEGATE_TASK_TOOL_NAME,
                json!({"task": task, "tools": tools}),
            ),
        },
        LlmEvent::Done {
            usage: Some(TokenUsage::new(1, 1)),
        },
    ]
}

/// Journal mock that retains the trace envelopes and session metadata.
///
/// A trace write can be made to fail at a fixed one-based position so a
/// test can prove the engine's incomplete-trace handling on the journal
/// seam itself.
#[derive(Default)]
struct RecordingJournal {
    trace: Mutex<Vec<TraceEvent>>,
    sessions: Mutex<Vec<(SessionId, Vec<Message>)>>,
    writes: AtomicU32,
    fail_at: AtomicU32,
}

impl RecordingJournal {
    fn trace(&self) -> Vec<TraceEvent> {
        self.trace
            .lock()
            .expect("trace must not be poisoned")
            .clone()
    }

    fn sessions(&self) -> Vec<(SessionId, Vec<Message>)> {
        self.sessions
            .lock()
            .expect("sessions must not be poisoned")
            .clone()
    }

    fn fail_at(&self, write: u32) {
        self.fail_at.store(write, Ordering::SeqCst);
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
            .expect("sessions must not be poisoned")
            .push((session_id.clone(), messages.to_vec()));
        Ok(())
    }

    async fn record_traced(
        &self,
        trace: TraceEvent,
        _legacy: Option<(SessionId, AgentEvent)>,
    ) -> Result<(), RecorderError> {
        let write = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_at.load(Ordering::SeqCst) == write {
            return Err(RecorderError::Integrity {
                message: "injected journal failure".to_owned(),
            });
        }
        self.trace
            .lock()
            .expect("trace must not be poisoned")
            .push(trace);
        Ok(())
    }
}

/// Acceptance check that fails a fixed number of initial calls.
struct FailingCheck {
    fail_calls: u32,
    calls: AtomicU32,
}

impl FailingCheck {
    fn new(fail_calls: u32) -> Self {
        Self {
            fail_calls,
            calls: AtomicU32::new(0),
        }
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl AcceptanceCheck for FailingCheck {
    fn name(&self) -> &str {
        "failing-test-check"
    }

    async fn check(&self, _context: &AcceptanceContext<'_>) -> AcceptanceResult {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_calls {
            AcceptanceResult::fail("not accepted yet")
        } else {
            AcceptanceResult::pass("accepted")
        }
    }
}

/// Memory mock with configurable recall and recording.
#[derive(Default)]
struct MemoryMock {
    recall_calls: AtomicU32,
    record_calls: AtomicU32,
    recall_message: Mutex<Option<Message>>,
    records: Mutex<Vec<(SessionId, u64, String, usize)>>,
    fail: AtomicBool,
}

impl MemoryMock {
    fn with_recall(message: Message) -> Self {
        Self {
            recall_message: Mutex::new(Some(message)),
            ..Self::default()
        }
    }

    fn fail(&self) {
        self.fail.store(true, Ordering::SeqCst);
    }

    fn recall_calls(&self) -> u32 {
        self.recall_calls.load(Ordering::SeqCst)
    }

    fn record_calls(&self) -> u32 {
        self.record_calls.load(Ordering::SeqCst)
    }

    fn records(&self) -> Vec<(SessionId, u64, String, usize)> {
        self.records
            .lock()
            .expect("memory records must not be poisoned")
            .clone()
    }
}

#[async_trait]
impl MemoryPort for MemoryMock {
    async fn recall(
        &self,
        _session_id: &SessionId,
        _user_input: &str,
    ) -> Result<Option<Message>, EngineError> {
        self.recall_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(EngineError::UnknownSession {
                session_id: "memory-recall-failure".to_owned(),
            });
        }
        Ok(self
            .recall_message
            .lock()
            .expect("recall message must not be poisoned")
            .clone())
    }

    async fn record_completed_turn(
        &self,
        session_id: &SessionId,
        turn_index: u64,
        user_input: &str,
        _assistant_answer: &str,
        tool_call_count: usize,
    ) -> Result<(), EngineError> {
        self.record_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(EngineError::UnknownSession {
                session_id: "memory-write-failure".to_owned(),
            });
        }
        self.records
            .lock()
            .expect("records must not be poisoned")
            .push((
                session_id.clone(),
                turn_index,
                user_input.to_owned(),
                tool_call_count,
            ));
        Ok(())
    }
}

/// Skill mock with configurable recall and post-turn recording.
#[derive(Default)]
struct SkillMock {
    recall_calls: AtomicU32,
    after_calls: AtomicU32,
    recall_message: Mutex<Option<Message>>,
    signals: Mutex<Vec<TurnSignals>>,
    fail: AtomicBool,
}

impl SkillMock {
    fn with_recall(message: Message) -> Self {
        Self {
            recall_message: Mutex::new(Some(message)),
            ..Self::default()
        }
    }

    fn fail(&self) {
        self.fail.store(true, Ordering::SeqCst);
    }

    fn recall_calls(&self) -> u32 {
        self.recall_calls.load(Ordering::SeqCst)
    }

    fn after_calls(&self) -> u32 {
        self.after_calls.load(Ordering::SeqCst)
    }

    fn signals(&self) -> Vec<TurnSignals> {
        self.signals
            .lock()
            .expect("signals must not be poisoned")
            .clone()
    }
}

#[async_trait]
impl SkillPort for SkillMock {
    async fn recall(
        &self,
        _session_id: &SessionId,
        _user_input: &str,
    ) -> Result<Option<Message>, EngineError> {
        self.recall_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(EngineError::UnknownSession {
                session_id: "skill-recall-failure".to_owned(),
            });
        }
        Ok(self
            .recall_message
            .lock()
            .expect("recall message must not be poisoned")
            .clone())
    }

    async fn after_completed_turn(
        &self,
        _session_id: &SessionId,
        _turn_index: u64,
        _user_input: &str,
        _assistant_answer: &str,
        signals: &TurnSignals,
        _messages: &[Message],
    ) -> Result<(), EngineError> {
        self.after_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(EngineError::UnknownSession {
                session_id: "skill-enqueue-failure".to_owned(),
            });
        }
        self.signals
            .lock()
            .expect("signals must not be poisoned")
            .push(*signals);
        Ok(())
    }
}

/// Static system prompt source.
struct StaticPrompt(&'static str);

impl SystemPromptSource for StaticPrompt {
    fn system_prompt(&self) -> String {
        self.0.to_owned()
    }
}

/// Deterministic turn/session identities.
#[derive(Default)]
struct SequentialIds {
    turn: AtomicU64,
    session: AtomicU64,
}

impl IdSource for SequentialIds {
    fn next_turn_id(&self) -> String {
        let sequence = self.turn.fetch_add(1, Ordering::SeqCst) + 1;
        format!("turn-test-{sequence}")
    }

    fn next_session_id(&self) -> SessionId {
        let sequence = self.session.fetch_add(1, Ordering::SeqCst) + 1;
        SessionId::new(format!("session-test-{sequence}"))
    }
}

/// Loads exactly one recorded session, once.
struct SingleSessionStore {
    session_id: SessionId,
    session: Mutex<Option<StoredSession>>,
}

impl SingleSessionStore {
    fn new(session_id: SessionId, session: StoredSession) -> Self {
        Self {
            session_id,
            session: Mutex::new(Some(session)),
        }
    }
}

#[async_trait]
impl SessionStore for SingleSessionStore {
    async fn load_session(
        &self,
        session_id: SessionId,
    ) -> Result<Option<StoredSession>, EngineError> {
        if session_id != self.session_id {
            return Ok(None);
        }
        Ok(self
            .session
            .lock()
            .expect("stored session must not be poisoned")
            .take())
    }
}

fn descriptor(name: &str) -> ToolDescriptor {
    ToolDescriptor::new(
        name.to_owned(),
        ToolSource::Native,
        json!({
            "type": "function",
            "function": {"name": name, "parameters": {"type": "object"}}
        }),
        "test-version",
        ToolLimits::default(),
        ApprovalPolicy::NotRequired,
        &ToolMetadata::default(),
    )
    .expect("test schema must serialize")
}

fn catalog_with(name: &'static str, tool: Arc<MockTool>) -> ToolCatalog {
    let mut catalog = ToolCatalog::new();
    catalog
        .insert(ToolEntry {
            tool,
            descriptor: descriptor(name),
        })
        .expect("catalog insert must succeed");
    catalog
}

fn catalog_from(entries: &[(&'static str, ToolSource)]) -> ToolCatalog {
    let mut catalog = ToolCatalog::new();
    for (name, source) in entries {
        catalog
            .insert(ToolEntry {
                tool: Arc::new(MockTool::new(name, "ok")),
                descriptor: ToolDescriptor::new(
                    (*name).to_owned(),
                    *source,
                    json!({
                        "type": "function",
                        "function": {"name": name, "parameters": {"type": "object"}}
                    }),
                    "test-version",
                    ToolLimits::default(),
                    ApprovalPolicy::NotRequired,
                    &ToolMetadata::default(),
                )
                .expect("test schema must serialize"),
            })
            .expect("catalog insert must succeed");
    }
    catalog
}

fn run_config(allowed: &[&str], rules: Vec<PolicyRule>, max_tokens: u64) -> EngineConfig {
    EngineConfig::new(TracePolicy::Disabled)
        .with_delta_coalescing(false)
        .with_budget(Budget::new(max_tokens, Duration::from_secs(1), 4))
        .with_policy(PolicyConfig {
            allowed_tools: allowed.iter().map(|name| (*name).to_owned()).collect(),
            rules,
        })
        .with_tools(ToolExecutionConfig {
            timeout: Duration::from_secs(1),
            max_args_bytes: None,
            max_result_bytes: 1024,
        })
}

fn build_engine(
    provider: Arc<dyn LlmProvider>,
    tools: Arc<dyn ToolProvider>,
    config: EngineConfig,
) -> Engine {
    EngineBuilder::new()
        .provider(provider)
        .tool_provider(tools)
        .config(config)
        .build()
        .expect("engine must assemble")
}

/// A trace store that logs accepted events and can inject failures.
#[derive(Default)]
struct MockTraceStore {
    begin_calls: AtomicU32,
    record_calls: AtomicU32,
    finish_calls: AtomicU32,
    fail_begin: AtomicBool,
    fail_record_at: AtomicU32,
    fail_finish: AtomicBool,
    recorded: Mutex<Vec<AgentEvent>>,
    observed_prefix: Mutex<Option<(Arc<RecordingObserver>, usize)>>,
}

impl MockTraceStore {
    fn fail_begin(&self) {
        self.fail_begin.store(true, Ordering::SeqCst);
    }

    fn fail_record_at(&self, call: u32) {
        self.fail_record_at.store(call, Ordering::SeqCst);
    }

    fn fail_finish(&self) {
        self.fail_finish.store(true, Ordering::SeqCst);
    }

    fn begin_count(&self) -> u32 {
        self.begin_calls.load(Ordering::SeqCst)
    }

    fn record_count(&self) -> u32 {
        self.record_calls.load(Ordering::SeqCst)
    }

    fn finish_count(&self) -> u32 {
        self.finish_calls.load(Ordering::SeqCst)
    }

    fn recorded(&self) -> Vec<AgentEvent> {
        self.recorded
            .lock()
            .expect("recorded events must not be poisoned")
            .clone()
    }

    /// Makes the injected record failure wait until `observer` has seen
    /// `count` broadcast events, so the test can prove the sink ran first.
    fn observe_prefix(&self, observer: Arc<RecordingObserver>, count: usize) {
        *self
            .observed_prefix
            .lock()
            .expect("observed-prefix slot must not be poisoned") = Some((observer, count));
    }
}

#[async_trait]
impl TraceStore for MockTraceStore {
    async fn begin_turn(
        &self,
        trace: &TurnTrace,
        _mode: TraceTurnMode,
        _messages: &[Message],
    ) -> Result<(), EngineError> {
        self.begin_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_begin.load(Ordering::SeqCst) {
            return Err(mock_trace_failure(trace, "injected begin failure"));
        }
        Ok(())
    }

    async fn record(&self, trace: &TurnTrace, event: AgentEvent) -> Result<(), EngineError> {
        let call = self.record_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_record_at.load(Ordering::SeqCst) == call {
            let watched = self
                .observed_prefix
                .lock()
                .expect("observed-prefix slot must not be poisoned")
                .clone();
            if let Some((observer, count)) = watched {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while observer.event_count() < count {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the pump must observe every durable event before the injected failure");
            }
            return Err(mock_trace_failure(trace, "injected record failure"));
        }
        self.recorded
            .lock()
            .expect("recorded events must not be poisoned")
            .push(event);
        Ok(())
    }

    async fn finish_turn(
        &self,
        trace: &TurnTrace,
        _outcome: &TurnOutcome,
    ) -> Result<(), EngineError> {
        self.finish_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_finish.load(Ordering::SeqCst) {
            return Err(mock_trace_failure(trace, "injected finish failure"));
        }
        Ok(())
    }
}

fn mock_trace_failure(trace: &TurnTrace, cause: &str) -> EngineError {
    EngineError::TraceIncomplete {
        turn_id: trace.turn_id.clone(),
        cause: cause.to_owned(),
    }
}

/// Records every event the pump publishes after durable recording.
#[derive(Default)]
struct RecordingObserver {
    events: Mutex<Vec<AgentEvent>>,
}

impl RecordingObserver {
    fn events(&self) -> Vec<AgentEvent> {
        self.events
            .lock()
            .expect("observed events must not be poisoned")
            .clone()
    }

    fn event_count(&self) -> usize {
        self.events
            .lock()
            .expect("observed events must not be poisoned")
            .len()
    }
}

impl TurnObserver for RecordingObserver {
    fn publish(&self, event: &AgentEvent) {
        self.events
            .lock()
            .expect("observed events must not be poisoned")
            .push(event.clone());
    }
}

fn required_config() -> EngineConfig {
    EngineConfig::default()
        .with_delta_coalescing(false)
        .with_budget(Budget::new(100, Duration::from_secs(1), 4))
        .with_policy(PolicyConfig {
            allowed_tools: Vec::new(),
            rules: Vec::new(),
        })
        .with_tools(ToolExecutionConfig {
            timeout: Duration::from_secs(1),
            max_args_bytes: None,
            max_result_bytes: 1024,
        })
}

fn required_engine(provider: Arc<dyn LlmProvider>, store: Arc<dyn TraceStore>) -> Engine {
    EngineBuilder::new()
        .provider(provider)
        .tool_provider(tools())
        .trace_store(store)
        .config(required_config())
        .build()
        .expect("required-trace engine must assemble")
}

fn e3_config() -> EngineConfig {
    EngineConfig::new(TracePolicy::Required)
        .with_delta_coalescing(false)
        .with_budget(Budget::new(10_000, Duration::from_secs(2), 8))
        .with_tools(ToolExecutionConfig {
            timeout: Duration::from_secs(1),
            max_args_bytes: None,
            max_result_bytes: 1024,
        })
}

fn e3_engine(
    provider: Arc<dyn LlmProvider>,
    journal: Arc<dyn EventJournal>,
    config: EngineConfig,
) -> EngineBuilder {
    EngineBuilder::new()
        .provider(provider)
        .tool_provider(tools())
        .event_journal(journal)
        .config(config)
}

fn agent_event(entry: &TraceEvent) -> Option<AgentEvent> {
    entry.legacy_agent_event()
}

#[test]
fn a_required_trace_without_a_store_fails_assembly() {
    assert_eq!(
        EngineConfig::default().trace_policy(),
        TracePolicy::Required
    );

    let error = EngineBuilder::new()
        .provider(provider())
        .tool_provider(tools())
        .config(EngineConfig::default())
        .build()
        .expect_err("a required trace must reject a missing store");

    assert!(matches!(error, EngineError::MissingTraceStore));
}

#[tokio::test]
async fn a_trace_that_cannot_open_never_reaches_the_provider() {
    let temp = TempDir::new("trace-begin-failure");
    let store = Arc::new(MockTraceStore::default());
    store.fail_begin();
    let calls = Arc::new(AtomicU32::new(0));
    let provider: Arc<dyn LlmProvider> = Arc::new(CountingProvider {
        calls: Arc::clone(&calls),
        usage: TokenUsage::new(1, 1),
    });
    let store_port: Arc<dyn TraceStore> = store.clone();
    let engine = required_engine(provider, store_port);

    let error = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect_err("an unopened trace must fail the turn");

    match &error {
        EngineError::TraceIncomplete { turn_id, cause } => {
            assert_eq!(turn_id, "turn-1");
            assert!(
                cause.contains("injected begin failure"),
                "unexpected cause: {cause}"
            );
        }
        other => panic!("expected TraceIncomplete, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the model must not run");
    assert_eq!(store.begin_count(), 1);
    assert_eq!(store.record_count(), 0);
    assert_eq!(store.finish_count(), 0);
}

#[tokio::test]
async fn a_trace_write_failure_returns_trace_incomplete_without_turn_ended() {
    let temp = TempDir::new("trace-write-failure");
    let store = Arc::new(MockTraceStore::default());
    store.fail_record_at(3);
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["first".to_owned(), "second".to_owned()],
        usage: TokenUsage::new(1, 1),
    });
    let store_port: Arc<dyn TraceStore> = store.clone();
    let engine = required_engine(provider, store_port);

    let error = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect_err("an unrecorded event must fail the turn");

    match &error {
        EngineError::TraceIncomplete { turn_id, cause } => {
            assert_eq!(turn_id, "turn-1");
            assert!(
                cause.contains("injected record failure"),
                "unexpected cause: {cause}"
            );
        }
        other => panic!("expected TraceIncomplete, got {other:?}"),
    }
    let recorded = store.recorded();
    assert_eq!(recorded.len(), 2);
    assert!(matches!(
        recorded.first(),
        Some(AgentEvent::SessionStarted { .. })
    ));
    assert!(matches!(
        recorded.get(1),
        Some(AgentEvent::RoundStarted { .. })
    ));
    assert!(
        !recorded
            .iter()
            .any(|event| matches!(event, AgentEvent::SessionEnded { .. })),
        "a rejected trace must not observe the terminal event"
    );
    assert_eq!(
        store.finish_count(),
        0,
        "a rejected trace must never receive turn_ended"
    );
}

#[tokio::test]
async fn a_rejected_event_is_never_broadcast_and_no_later_event_follows() {
    let temp = TempDir::new("sink-before-broadcast");
    let observer = Arc::new(RecordingObserver::default());
    let store = Arc::new(MockTraceStore::default());
    store.fail_record_at(4);
    store.observe_prefix(Arc::clone(&observer), 3);
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["first".to_owned(), "second".to_owned()],
        usage: TokenUsage::new(1, 1),
    });
    let store_port: Arc<dyn TraceStore> = store.clone();
    let observer_port: Arc<dyn TurnObserver> = observer.clone();
    let engine = EngineBuilder::new()
        .provider(provider)
        .tool_provider(tools())
        .trace_store(store_port)
        .observer(observer_port)
        .config(required_config())
        .build()
        .expect("the observer engine must assemble");

    let error = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect_err("the rejected event must fail the turn");

    assert!(matches!(error, EngineError::TraceIncomplete { .. }));
    let observed = observer.events();
    assert_eq!(
        observed.len(),
        3,
        "the rejected event and everything after it must stay off the broadcast"
    );
    assert!(matches!(
        observed.first(),
        Some(AgentEvent::SessionStarted { .. })
    ));
    assert!(matches!(
        observed.get(1),
        Some(AgentEvent::RoundStarted { .. })
    ));
    assert!(matches!(
        observed.get(2),
        Some(AgentEvent::ModelDelta { text }) if text == "first"
    ));
    assert_eq!(store.recorded().len(), 3);
    assert_eq!(store.finish_count(), 0);
}

#[tokio::test]
async fn an_unacknowledged_turn_end_is_not_a_successful_turn() {
    let temp = TempDir::new("trace-finish-failure");
    let store = Arc::new(MockTraceStore::default());
    store.fail_finish();
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "answer",
        usage: TokenUsage::new(1, 1),
    });
    let store_port: Arc<dyn TraceStore> = store.clone();
    let engine = required_engine(provider, store_port);

    let error = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect_err("a missing close acknowledgement must not be success");

    match &error {
        EngineError::TraceIncomplete { turn_id, cause } => {
            assert_eq!(turn_id, "turn-1");
            assert!(
                cause.contains("injected finish failure"),
                "unexpected cause: {cause}"
            );
        }
        other => panic!("expected TraceIncomplete, got {other:?}"),
    }
    let recorded = store.recorded();
    assert!(
        matches!(recorded.last(), Some(AgentEvent::SessionEnded { .. })),
        "the producer stream must be complete before the close is attempted"
    );
    assert_eq!(store.finish_count(), 1);
}

#[tokio::test]
async fn a_pump_gap_is_exposed_in_an_otherwise_complete_turn() {
    let temp = TempDir::new("pump-lag");
    let store = Arc::new(MockTraceStore::default());
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["x".to_owned(); 2000],
        usage: TokenUsage::new(1, 1),
    });
    let store_port: Arc<dyn TraceStore> = store.clone();
    let engine = required_engine(provider, store_port);

    let outcome = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect("the producer trace has no gap and must succeed");

    assert!(
        outcome.lagged,
        "the 1024-event broadcast buffer must have overflowed"
    );
    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(
        outcome.messages,
        vec![Message::user("go"), Message::assistant("x".repeat(2000))]
    );
    assert_eq!(outcome.last_output, "x".repeat(2000));
    let recorded = store.recorded();
    assert_eq!(
        recorded
            .iter()
            .filter(|event| matches!(event, AgentEvent::ModelDelta { .. }))
            .count(),
        2000,
        "the producer trace must retain every delta despite the observer gap"
    );
    assert!(matches!(
        recorded.first(),
        Some(AgentEvent::SessionStarted { .. })
    ));
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::SessionEnded { .. })
    ));
    assert_eq!(store.finish_count(), 1);
}

#[tokio::test]
async fn the_sqlite_store_closes_a_trace_and_keeps_the_legacy_mirror() {
    let temp = TempDir::new("sqlite-trace");
    let database = temp.path.join("trace.sqlite3");
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "answer",
        usage: TokenUsage::new(1, 1),
    });
    {
        let store: Arc<dyn TraceStore> = Arc::new(
            SqliteTraceStore::open(database.clone())
                .await
                .expect("the trace store must open"),
        );
        let engine = required_engine(provider, Arc::clone(&store));

        let outcome = engine
            .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
            .await
            .expect("a durable required trace must close");
        assert_eq!(outcome.reason, SessionEndReason::Completed);
        assert!(!outcome.lagged);
    }

    let store = EventStore::open(&database).expect("the database must reopen");
    let turn_id = TurnId::new("turn-1");
    let trace = store
        .trace_turn(&turn_id)
        .expect("the trace must load")
        .expect("the turn must exist");
    assert!(trace.closed(), "the trace must end with turn_ended");
    assert_eq!(trace.events().len(), 7);
    match &trace.events()[0].event().payload {
        TracePayload::TurnStarted { mode, messages } => {
            assert_eq!(*mode, TraceTurnMode::Fresh);
            assert_eq!(messages, &vec![Message::user("go")]);
        }
        other => panic!("expected turn_started, got {other:?}"),
    }
    match &trace
        .events()
        .last()
        .expect("the trace must not be empty")
        .event()
        .payload
    {
        TracePayload::TurnEnded { reason } => {
            assert_eq!(*reason, SessionEndReason::Completed);
        }
        other => panic!("expected turn_ended, got {other:?}"),
    }

    let session_id = SessionId::new("turn-1");
    let legacy = store
        .events(&session_id)
        .expect("the legacy mirror must load");
    assert_eq!(legacy.len(), 5);
    assert!(matches!(
        legacy.first().map(|event| event.event()),
        Some(AgentEvent::SessionStarted { .. })
    ));
    assert!(matches!(
        legacy.last().map(|event| event.event()),
        Some(AgentEvent::SessionEnded { .. })
    ));
    assert_eq!(
        store
            .session_messages(&session_id)
            .expect("session metadata must load"),
        Some(vec![Message::user("go")])
    );
}

#[tokio::test]
async fn run_turn_executes_an_allowlisted_tool_and_returns_the_transcript() {
    let temp = TempDir::new("happy-path");
    let inner = Arc::new(MockTool::new("echo", "tool-output"));
    let tools: Arc<dyn ToolProvider> = Arc::new(StaticTools {
        catalog: catalog_with("echo", Arc::clone(&inner)),
    });
    let provider: Arc<dyn LlmProvider> = Arc::new(ScriptedProvider::new(
        "echo",
        "final answer",
        TokenUsage::new(2, 3),
    ));
    let engine = build_engine(provider, tools, run_config(&["echo"], Vec::new(), 100));

    let outcome = engine
        .run_turn(TurnRequest::new("say hi").with_workspace_root(&temp.path))
        .await
        .expect("turn must complete");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.turn_id, "turn-1");
    assert_eq!(outcome.turn_start, 1);
    assert!(!outcome.lagged);
    assert_eq!(outcome.last_output, "final answer");
    assert_eq!(outcome.messages.len(), 4);
    assert_eq!(outcome.messages[2].role, Role::Tool);
    assert_eq!(outcome.messages[2].content, "tool-output");
    assert_eq!(inner.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn enabled_context_below_the_threshold_is_transparent() {
    let temp = TempDir::new("context-transparent");
    let disabled_provider = Arc::new(RecordingProvider::new(vec![text_events("same answer")]));
    let enabled_provider = Arc::new(RecordingProvider::new(vec![text_events("same answer")]));
    let disabled = build_engine(
        Arc::clone(&disabled_provider) as Arc<dyn LlmProvider>,
        Arc::new(EmptyTools),
        run_config(&[], Vec::new(), 100),
    );
    let enabled = build_engine(
        Arc::clone(&enabled_provider) as Arc<dyn LlmProvider>,
        Arc::new(EmptyTools),
        run_config(&[], Vec::new(), 100).with_context(ContextConfig {
            enabled: true,
            max_context_tokens: 1_000,
            reserve_output_tokens: 100,
            compression_threshold: 0.5,
            ..ContextConfig::default()
        }),
    );

    let request = || TurnRequest::new("same input").with_workspace_root(&temp.path);
    let disabled_outcome = disabled
        .run_turn(request())
        .await
        .expect("disabled context management must complete");
    let enabled_outcome = enabled
        .run_turn(request())
        .await
        .expect("enabled context management must complete");

    assert_eq!(disabled_provider.call_count(), 1);
    assert_eq!(
        enabled_provider.call_count(),
        1,
        "a request below the threshold must not add a provider call"
    );
    assert_eq!(
        disabled_provider.prompts(),
        enabled_provider.prompts(),
        "a request below the threshold must not change the messages sent to the model"
    );
    assert_eq!(disabled_outcome.messages, enabled_outcome.messages);
    assert_eq!(disabled_outcome.last_output, enabled_outcome.last_output);
}

#[tokio::test]
async fn enabled_context_compresses_old_history_for_the_provider_only() {
    let temp = TempDir::new("context-compression");
    let provider = Arc::new(RecordingProvider::new(vec![
        text_events("condensed older turns"),
        text_events("final answer"),
    ]));
    let journal = Arc::new(RecordingJournal::default());
    let engine = EngineBuilder::new()
        .provider(Arc::clone(&provider) as Arc<dyn LlmProvider>)
        .tool_provider(Arc::new(EmptyTools))
        .event_journal(Arc::clone(&journal) as Arc<dyn EventJournal>)
        .config(
            EngineConfig::new(TracePolicy::Required)
                .with_budget(Budget::new(1_000, Duration::from_secs(1), 4))
                .with_policy(PolicyConfig {
                    allowed_tools: Vec::new(),
                    rules: Vec::new(),
                })
                .with_tools(ToolExecutionConfig {
                    timeout: Duration::from_secs(1),
                    max_args_bytes: None,
                    max_result_bytes: 1024,
                })
                .with_context(ContextConfig {
                    enabled: true,
                    max_context_tokens: 80,
                    reserve_output_tokens: 8,
                    compression_threshold: 0.5,
                    keep_recent_turns: 1,
                    summary_max_tokens: 50,
                }),
        )
        .build()
        .expect("the compression engine must assemble");

    let old_user = format!("old user 0 {}", "a".repeat(160));
    let old_answer = format!("old answer 0 {}", "b".repeat(160));
    let recent_user = format!("old user 1 {}", "c".repeat(160));
    let recent_answer = format!("old answer 1 {}", "d".repeat(160));
    let request = TurnRequest::new("current input")
        .with_workspace_root(&temp.path)
        .with_history(vec![
            Message::user(old_user.clone()),
            Message::assistant(old_answer),
            Message::user(recent_user.clone()),
            Message::assistant(recent_answer.clone()),
        ]);

    let outcome = engine
        .run_turn_request(request)
        .await
        .expect("compressed turn must complete");

    let prompts = provider.prompts();
    assert_eq!(
        prompts.len(),
        2,
        "one summary request and one model request"
    );
    assert_eq!(
        prompts[0].len(),
        2,
        "the summary request carries an instruction and a transcript"
    );
    assert_eq!(prompts[0][0].role, Role::System);

    let sent = &prompts[1];
    assert_eq!(sent[0].role, Role::System);
    assert!(
        sent.iter()
            .any(|message| message.content.starts_with(COMPRESSED_CONTEXT_MARKER)),
        "the model-visible view must contain the marked summary"
    );
    assert!(
        !sent.iter().any(|message| message.content == old_user),
        "the oldest completed turn must not reach the model"
    );
    assert!(
        sent.iter().any(|message| message.content == recent_user),
        "the most recent completed turn must be preserved"
    );
    assert!(
        sent.iter().any(|message| message.content == recent_answer),
        "the most recent completed turn must be preserved"
    );
    assert_eq!(
        sent.last().map(|message| message.content.as_str()),
        Some("current input")
    );

    assert!(
        outcome
            .messages
            .iter()
            .any(|message| message.content == old_user),
        "compression must not rewrite the runtime transcript"
    );
    assert_eq!(outcome.last_output, "final answer");

    let evidence: Vec<(u64, String)> = journal
        .trace()
        .iter()
        .filter_map(agent_event)
        .filter_map(|event| match event {
            AgentEvent::ContextCompressed {
                provider_call,
                summary,
                ..
            } => Some((provider_call, summary)),
            _ => None,
        })
        .collect();
    assert_eq!(
        evidence.len(),
        1,
        "the compressed call must have exactly one trace record"
    );
    assert_eq!(evidence[0].0, 1, "the record names the provider call");
    assert!(
        sent.iter()
            .any(|message| *message == Message::system(evidence[0].1.clone())),
        "the recorded summary must be the system message the model received"
    );
}

#[tokio::test]
async fn policy_denial_reaches_the_model_without_running_the_tool() {
    let temp = TempDir::new("policy-denial");
    let inner = Arc::new(MockTool::new("blocked", "must not run"));
    let tools: Arc<dyn ToolProvider> = Arc::new(StaticTools {
        catalog: catalog_with("blocked", Arc::clone(&inner)),
    });
    let provider: Arc<dyn LlmProvider> = Arc::new(ScriptedProvider::new(
        "blocked",
        "adapted",
        TokenUsage::new(1, 1),
    ));
    let rules = vec![PolicyRule {
        id: "deny-blocked".to_owned(),
        tool: Some(ToolSelector::One("blocked".to_owned())),
        path_glob: None,
        program: None,
        args_prefix: None,
        action: RuleAction::Deny,
        reason: Some("blocked by test policy".to_owned()),
    }];
    let engine = build_engine(provider, tools, run_config(&["blocked"], rules, 100));

    let outcome = engine
        .run_turn(TurnRequest::new("try it").with_workspace_root(&temp.path))
        .await
        .expect("a policy denial must not fail the turn");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(inner.calls.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.messages.len(), 4);
    assert!(outcome.messages[2].content.contains("denied by policy"));
    assert_eq!(outcome.last_output, "adapted");
}

#[tokio::test]
async fn a_token_trip_overrides_a_completed_runtime_reason() {
    let temp = TempDir::new("token-budget");
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "too expensive",
        usage: TokenUsage::new(60, 60),
    });
    let tools: Arc<dyn ToolProvider> = Arc::new(EmptyTools);
    let engine = build_engine(provider, tools, run_config(&[], Vec::new(), 10));

    let outcome = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect("budget exhaustion is a turn outcome, not an engine error");

    assert_eq!(outcome.reason, SessionEndReason::BudgetExceeded);
    assert_eq!(outcome.last_output, "too expensive");
}

#[tokio::test]
async fn acceptance_retries_reuse_the_turn_prefix_and_isolate_attempt_sessions() {
    let temp = TempDir::new("e3-acceptance-retry");
    let provider = Arc::new(RecordingProvider::new(vec![
        text_events("first answer"),
        text_events("second answer"),
    ]));
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::with_recall(Message::system("memory guidance")));
    let skills = Arc::new(SkillMock::with_recall(Message::system("skill guidance")));
    let check = Arc::new(FailingCheck::new(1));
    let engine = e3_engine(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config().with_acceptance(Some(AcceptanceConfig::new(1))),
    )
    .system_prompt(Arc::new(StaticPrompt("test system prompt")))
    .id_source(Arc::new(SequentialIds::default()))
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
    .acceptance_check(Arc::clone(&check) as Arc<dyn AcceptanceCheck>)
    .build()
    .expect("the acceptance engine must assemble");
    let expected_prefix = vec![
        Message::system("test system prompt"),
        Message::system("memory guidance"),
        Message::system("skill guidance"),
        Message::user("earlier question"),
        Message::assistant("earlier answer"),
        Message::user("fix it"),
    ];

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("fix it")
                .with_workspace_root(&temp.path)
                .with_history(vec![
                    Message::user("earlier question"),
                    Message::assistant("earlier answer"),
                ])
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("the second attempt must be accepted");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.turn_id, "turn-test-1");
    assert_eq!(outcome.turn_start, expected_prefix.len());
    assert_eq!(outcome.last_output, "second answer");
    let mut expected_second = expected_prefix.clone();
    expected_second.push(Message::assistant("first answer"));
    expected_second.push(Message::user("not accepted yet"));
    let mut expected_final = expected_second.clone();
    expected_final.push(Message::assistant("second answer"));
    assert_eq!(outcome.messages, expected_final);

    let prompts = provider.prompts();
    assert_eq!(prompts.len(), 2, "each attempt calls the model once");
    assert_eq!(
        prompts[0], expected_prefix,
        "recall and history must precede the first attempt unchanged"
    );
    assert_eq!(
        prompts[1], expected_second,
        "a retry must reuse the prefix and append only its feedback"
    );
    assert_eq!(
        memory.recall_calls(),
        1,
        "memory must be recalled once per turn, not once per attempt"
    );
    assert_eq!(skills.recall_calls(), 1);
    assert_eq!(check.calls(), 2);

    let records = memory.records();
    assert_eq!(records.len(), 1, "only the governed completion is recorded");
    assert_eq!(records[0].0, SessionId::new("session-test-2"));
    assert_eq!(records[0].1, 2);
    assert_eq!(records[0].2, "fix it");
    assert_eq!(records[0].3, 0);
    let signals = skills.signals();
    assert_eq!(signals.len(), 1);
    assert_eq!(signals[0].acceptance_failures(), 1);
    assert_eq!(signals[0].assistant_rounds(), 1);

    let sessions = journal.sessions();
    assert_eq!(sessions.len(), 3, "two attempts plus the outer session");
    assert_eq!(
        sessions[0],
        (SessionId::new("session-test-1"), expected_prefix.clone())
    );
    assert_eq!(
        sessions[1],
        (SessionId::new("session-test-2"), expected_second.clone())
    );
    assert_eq!(sessions[2], (SessionId::new("session-test-3"), Vec::new()));

    let trace = journal.trace();
    let first = trace.first().expect("the trace must start the turn");
    assert_eq!(
        first.session_id.as_ref(),
        Some(&SessionId::new("session-test-1"))
    );
    match &first.payload {
        TracePayload::TurnStarted { mode, messages } => {
            assert_eq!(*mode, TraceTurnMode::Fresh);
            assert_eq!(messages, &expected_prefix);
        }
        other => panic!("expected turn_started, got {other:?}"),
    }
    let failed = trace
        .iter()
        .find(|entry| {
            matches!(
                agent_event(entry),
                Some(AgentEvent::AcceptanceFailed { attempt, .. }) if attempt == 1
            )
        })
        .expect("the rejected first attempt must be traced");
    assert_eq!(failed.attempt, Some(1));
    assert_eq!(
        failed.session_id.as_ref(),
        Some(&SessionId::new("session-test-1")),
        "an acceptance verdict belongs to the attempt it judged"
    );
    assert!(matches!(
        trace.last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::Completed
        })
    ));
}

#[tokio::test]
async fn consecutive_turns_send_a_byte_stable_request_prefix() {
    let temp = TempDir::new("prefix-stability");
    let provider = Arc::new(RecordingProvider::new(vec![
        text_events("first answer"),
        text_events("second answer"),
    ]));
    let memory = Arc::new(MemoryMock::with_recall(Message::system("memory guidance")));
    let skills = Arc::new(SkillMock::with_recall(Message::system("skill guidance")));
    let engine = EngineBuilder::new()
        .provider(Arc::clone(&provider) as Arc<dyn LlmProvider>)
        .tool_provider(Arc::new(StaticTools {
            catalog: catalog_from(&[
                ("read_file", ToolSource::Native),
                ("write_file", ToolSource::Native),
            ]),
        }))
        .config(run_config(&["read_file", "write_file"], Vec::new(), 10_000))
        .system_prompt(Arc::new(StaticPrompt("test system prompt")))
        .id_source(Arc::new(SequentialIds::default()))
        .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
        .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
        .build()
        .expect("the prefix engine must assemble");

    engine
        .run_turn_request(TurnRequest::new("first question").with_workspace_root(&temp.path))
        .await
        .expect("the first turn must complete");
    engine
        .run_turn_request(
            TurnRequest::new("second question")
                .with_workspace_root(&temp.path)
                .with_history(vec![
                    Message::user("first question"),
                    Message::assistant("first answer"),
                ]),
        )
        .await
        .expect("the second turn must complete");

    let prompts = provider.prompts();
    assert_eq!(prompts.len(), 2, "each turn calls the model once");
    assert_eq!(prompts[0].len(), 4);
    assert_eq!(prompts[1].len(), 6);
    assert_eq!(
        serde_json::to_vec(&prompts[1][..prompts[0].len()]).expect("prefix must serialize"),
        serde_json::to_vec(&prompts[0]).expect("prefix must serialize"),
        "system, memory, skill, and history must keep their order and bytes"
    );
    assert_eq!(prompts[1][4], Message::assistant("first answer"));
    assert_eq!(prompts[1][5], Message::user("second question"));

    let schemas = provider.schemas();
    assert_eq!(schemas.len(), 2);
    assert_eq!(
        serde_json::to_vec(&schemas[1]).expect("schemas must serialize"),
        serde_json::to_vec(&schemas[0]).expect("schemas must serialize"),
        "the sorted tool prefix must stay byte-identical between turns"
    );
}

#[tokio::test]
async fn exhausted_acceptance_labels_the_outer_session_and_skips_post_processing() {
    let temp = TempDir::new("e3-acceptance-failed");
    let provider = Arc::new(RecordingProvider::new(vec![
        text_events("first answer"),
        text_events("second answer"),
    ]));
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::default());
    let skills = Arc::new(SkillMock::default());
    let check = Arc::new(FailingCheck::new(2));
    let engine = e3_engine(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config().with_acceptance(Some(AcceptanceConfig::new(1))),
    )
    .id_source(Arc::new(SequentialIds::default()))
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
    .acceptance_check(Arc::clone(&check) as Arc<dyn AcceptanceCheck>)
    .build()
    .expect("the acceptance engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("fix it")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("exhausted acceptance is an outcome, not an engine error");

    assert_eq!(outcome.reason, SessionEndReason::AcceptanceFailed);
    assert_eq!(outcome.last_output, "second answer");
    assert_eq!(check.calls(), 2);
    assert_eq!(
        memory.record_calls(),
        0,
        "a failed turn must not update memory"
    );
    assert_eq!(
        skills.after_calls(),
        0,
        "a failed turn must not enqueue skill work"
    );

    let outer = SessionId::new("session-test-3");
    let sessions = journal.sessions();
    assert_eq!(
        sessions.last(),
        Some(&(outer.clone(), Vec::new())),
        "the outer session must be recorded before its terminal pair"
    );
    let trace = journal.trace();
    let outer_started = trace
        .iter()
        .find(|entry| {
            entry.session_id.as_ref() == Some(&outer)
                && matches!(agent_event(entry), Some(AgentEvent::SessionStarted { .. }))
        })
        .expect("the outer session must start");
    assert_eq!(outer_started.attempt, None);
    let outer_ended = trace
        .iter()
        .find(|entry| {
            entry.session_id.as_ref() == Some(&outer)
                && matches!(
                    agent_event(entry),
                    Some(AgentEvent::SessionEnded {
                        reason: SessionEndReason::AcceptanceFailed,
                        ..
                    })
                )
        })
        .expect("the outer session must carry the governed reason");
    assert_eq!(outer_ended.attempt, None);
    assert!(matches!(
        trace.last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::AcceptanceFailed
        })
    ));
}

#[tokio::test]
async fn a_budget_trip_skips_acceptance_and_post_processing() {
    let temp = TempDir::new("e3-budget-trip");
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "spent",
        usage: TokenUsage::new(50, 50),
    });
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::default());
    let skills = Arc::new(SkillMock::default());
    let check = Arc::new(FailingCheck::new(0));
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config()
            .with_budget(Budget::new(10, Duration::from_secs(2), 8))
            .with_acceptance(Some(AcceptanceConfig::new(2))),
    )
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
    .acceptance_check(Arc::clone(&check) as Arc<dyn AcceptanceCheck>)
    .build()
    .expect("the acceptance engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("budget exhaustion is an outcome, not an engine error");

    assert_eq!(outcome.reason, SessionEndReason::BudgetExceeded);
    assert_eq!(
        check.calls(),
        0,
        "a non-completed attempt must not be judged by the acceptance check"
    );
    assert_eq!(memory.record_calls(), 0);
    assert_eq!(skills.after_calls(), 0);

    let trace = journal.trace();
    assert!(
        !trace.iter().any(|entry| matches!(
            agent_event(entry),
            Some(AgentEvent::AcceptanceFailed { .. })
        )),
        "the check never ran, so no verdict may be traced"
    );
    assert!(
        trace.iter().any(|entry| {
            entry.attempt.is_none()
                && matches!(
                    agent_event(entry),
                    Some(AgentEvent::SessionEnded {
                        reason: SessionEndReason::BudgetExceeded,
                        ..
                    })
                )
        }),
        "the outer session must report the governed budget reason"
    );
    assert!(matches!(
        trace.last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::BudgetExceeded
        })
    ));
}

#[tokio::test]
async fn memory_and_skill_failures_are_fail_open() {
    let temp = TempDir::new("e3-fail-open");
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "answer",
        usage: TokenUsage::new(1, 1),
    });
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::with_recall(Message::system("memory")));
    memory.fail();
    let skills = Arc::new(SkillMock::with_recall(Message::system("skill")));
    skills.fail();
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .system_prompt(Arc::new(StaticPrompt("system")))
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
    .build()
    .expect("the fail-open engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("port failures must not fail the turn");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(
        outcome.messages,
        vec![
            Message::system("system"),
            Message::user("go"),
            Message::assistant("answer"),
        ]
    );
    assert_eq!(outcome.last_output, "answer");
    assert_eq!(memory.recall_calls(), 1);
    assert_eq!(memory.record_calls(), 1);
    assert_eq!(skills.recall_calls(), 1);
    assert_eq!(skills.after_calls(), 1);
    assert!(
        memory.records().is_empty(),
        "a failed write must not be reported as a recorded turn"
    );
    assert!(matches!(
        journal.trace().last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::Completed
        })
    ));
}

#[tokio::test]
async fn the_initial_conversation_follows_the_fixed_order() {
    let temp = TempDir::new("e3-initial-order");
    let provider = Arc::new(RecordingProvider::new(vec![text_events("answer")]));
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::with_recall(Message::system("memory")));
    let skills = Arc::new(SkillMock::with_recall(Message::system("skill")));
    let engine = e3_engine(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .system_prompt(Arc::new(StaticPrompt("system")))
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .skills(Arc::clone(&skills) as Arc<dyn SkillPort>)
    .build()
    .expect("the order engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_history(vec![
                    Message::user("earlier"),
                    Message::assistant("earlier answer"),
                ])
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("the turn must complete");

    assert_eq!(
        provider.prompts(),
        vec![vec![
            Message::system("system"),
            Message::system("memory"),
            Message::system("skill"),
            Message::user("earlier"),
            Message::assistant("earlier answer"),
            Message::user("go"),
        ]],
        "the initial conversation order is fixed"
    );
    assert_eq!(outcome.turn_start, 6);
}

#[tokio::test]
async fn resume_continues_the_unfinished_round_without_replaying_recorded_work() {
    let temp = TempDir::new("e3-resume");
    let session_id = SessionId::new("resume-session");
    let initial = vec![
        Message::system("resume system"),
        Message::user("finish the job"),
    ];
    let call = ToolCall::new("call-1", "read_file", json!({}));
    let checkpoint_messages = vec![
        initial[0].clone(),
        initial[1].clone(),
        Message::assistant_with_tool_calls("", vec![call.clone()]),
        Message::tool("call-1", "tool output"),
    ];
    let stored = StoredSession {
        initial_messages: initial.clone(),
        events: vec![
            RecordedEvent::new(
                1,
                AgentEvent::SessionStarted {
                    session_id: session_id.clone(),
                    messages: initial.clone(),
                },
            ),
            RecordedEvent::new(2, AgentEvent::RoundStarted { round: 1 }),
            RecordedEvent::new(
                3,
                AgentEvent::RoundFinished {
                    round: 1,
                    usage: None,
                },
            ),
            RecordedEvent::new(4, AgentEvent::ToolCallStarted { call: call.clone() }),
            RecordedEvent::new(
                5,
                AgentEvent::ToolCallFinished {
                    result: ToolResult::success("call-1", "tool output"),
                },
            ),
        ],
    };
    let provider = Arc::new(RecordingProvider::new(vec![text_events("resumed answer")]));
    let journal = Arc::new(RecordingJournal::default());
    let memory = Arc::new(MemoryMock::default());
    let engine = e3_engine(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .session_store(
        Arc::new(SingleSessionStore::new(session_id.clone(), stored)) as Arc<dyn SessionStore>,
    )
    .id_source(Arc::new(SequentialIds::default()))
    .memory(Arc::clone(&memory) as Arc<dyn MemoryPort>)
    .build()
    .expect("the resume engine must assemble");

    let outcome = engine
        .resume_turn(
            session_id.clone(),
            TurnRequest::new("ignored")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("the checkpoint must resume");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.turn_id, "turn-test-1");
    assert_eq!(outcome.turn_start, 0);
    assert_eq!(outcome.last_output, "resumed answer");
    let mut expected_messages = checkpoint_messages.clone();
    expected_messages.push(Message::assistant("resumed answer"));
    assert_eq!(outcome.messages, expected_messages);
    assert_eq!(
        provider.call_count(),
        1,
        "resume must call the model only for the remaining round"
    );
    assert_eq!(
        provider.prompts(),
        vec![checkpoint_messages.clone()],
        "recorded work must not be requested again"
    );
    assert_eq!(memory.recall_calls(), 0, "resume must not recall memory");
    assert_eq!(memory.record_calls(), 1);

    let trace = journal.trace();
    let first = trace.first().expect("the trace must start the turn");
    assert_eq!(first.session_id.as_ref(), Some(&session_id));
    match &first.payload {
        TracePayload::TurnStarted { mode, messages } => {
            assert_eq!(*mode, TraceTurnMode::Resumed);
            assert_eq!(messages, &checkpoint_messages);
        }
        other => panic!("expected turn_started, got {other:?}"),
    }
    assert!(
        !trace
            .iter()
            .any(|entry| matches!(agent_event(entry), Some(AgentEvent::SessionStarted { .. }))),
        "a resumed loop must not replay its session_started event"
    );
    assert!(
        trace.iter().any(|entry| {
            matches!(agent_event(entry), Some(AgentEvent::RoundStarted { round }) if round == 2)
        }),
        "the resumed loop must start at the first missing round"
    );
    assert!(matches!(
        trace.last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::Completed
        })
    ));
    assert!(
        journal.sessions().is_empty(),
        "a resumed session already has its recorded metadata"
    );
}

#[tokio::test]
async fn resuming_an_ended_session_returns_the_recorded_reason_without_calling_the_model() {
    let temp = TempDir::new("e3-resume-ended");
    let session_id = SessionId::new("ended-session");
    let initial = vec![Message::system("system"), Message::user("go")];
    let stored = StoredSession {
        initial_messages: initial.clone(),
        events: vec![
            RecordedEvent::new(
                1,
                AgentEvent::SessionStarted {
                    session_id: session_id.clone(),
                    messages: initial.clone(),
                },
            ),
            RecordedEvent::new(2, AgentEvent::RoundStarted { round: 1 }),
            RecordedEvent::new(
                3,
                AgentEvent::SessionEnded {
                    session_id: session_id.clone(),
                    reason: SessionEndReason::Cancelled,
                },
            ),
        ],
    };
    let calls = Arc::new(AtomicU32::new(0));
    let provider: Arc<dyn LlmProvider> = Arc::new(CountingProvider {
        calls: Arc::clone(&calls),
        usage: TokenUsage::new(1, 1),
    });
    let journal = Arc::new(RecordingJournal::default());
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .session_store(
        Arc::new(SingleSessionStore::new(session_id.clone(), stored)) as Arc<dyn SessionStore>,
    )
    .id_source(Arc::new(SequentialIds::default()))
    .build()
    .expect("the resume engine must assemble");

    let outcome = engine
        .resume_turn(
            session_id,
            TurnRequest::new("ignored")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("an ended session still has a recorded outcome");

    assert_eq!(outcome.reason, SessionEndReason::Cancelled);
    assert_eq!(outcome.messages, initial);
    assert_eq!(outcome.last_output, "");
    assert_eq!(outcome.turn_start, 0);
    assert_eq!(outcome.turn_id, "turn-test-1");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "an ended session has no work left"
    );
    assert!(
        journal.trace().is_empty(),
        "an ended session must not open a new trace"
    );
    assert!(journal.sessions().is_empty());
}

#[tokio::test]
async fn a_journal_write_failure_makes_the_turn_trace_incomplete() {
    let temp = TempDir::new("e3-journal-failure");
    let journal = Arc::new(RecordingJournal::default());
    // The first write is `turn_started`; failing the second one breaks the
    // trace after the turn is open but before any session terminal event.
    journal.fail_at(2);
    let provider: Arc<dyn LlmProvider> = Arc::new(TextProvider {
        text: "answer",
        usage: TokenUsage::new(1, 1),
    });
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .build()
    .expect("the failure engine must assemble");

    let error = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect_err("a rejected journal write must invalidate the turn");

    match &error {
        EngineError::TraceIncomplete { turn_id, cause } => {
            assert_eq!(turn_id, "turn-1");
            assert!(
                cause.contains("injected journal failure"),
                "unexpected cause: {cause}"
            );
        }
        other => panic!("expected TraceIncomplete, got {other:?}"),
    }
    let trace = journal.trace();
    assert!(
        matches!(
            trace.first().map(|entry| &entry.payload),
            Some(TracePayload::TurnStarted { .. })
        ),
        "the turn was open when the failure was injected"
    );
    assert!(
        !trace
            .iter()
            .any(|entry| matches!(&entry.payload, TracePayload::TurnEnded { .. })),
        "an incomplete turn must never receive turn_ended"
    );
}

#[tokio::test]
async fn catalog_profile_filters_the_model_visible_tools_and_intersects_the_allowlist() {
    let temp = TempDir::new("catalog-profile-visible");
    let catalog = catalog_from(&[
        ("read_file", ToolSource::Native),
        ("write_file", ToolSource::Native),
        ("bash", ToolSource::Native),
        ("wasm_tool", ToolSource::Wasm),
        ("mcp_tool", ToolSource::Mcp),
        ("delegate_task", ToolSource::Delegation),
        ("unlisted_tool", ToolSource::Native),
    ]);
    let allowed = [
        "read_file",
        "write_file",
        "bash",
        "wasm_tool",
        "mcp_tool",
        "delegate_task",
    ];

    for (profile, expected) in [
        (CatalogProfile::Readonly, vec!["read_file"]),
        (CatalogProfile::Coding, vec!["read_file", "write_file"]),
        (CatalogProfile::Ops, vec!["bash", "read_file"]),
        (
            CatalogProfile::Full,
            vec![
                "bash",
                "delegate_task",
                "mcp_tool",
                "read_file",
                "wasm_tool",
                "write_file",
            ],
        ),
    ] {
        let provider = Arc::new(ToolCapturingProvider::new());
        let llm: Arc<dyn LlmProvider> = provider.clone();
        let engine = build_engine(
            llm,
            Arc::new(StaticTools {
                catalog: catalog.clone(),
            }),
            run_config(&allowed, Vec::new(), 100_000).with_catalog_profile(profile),
        );

        engine
            .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
            .await
            .expect("the turn must complete");

        assert_eq!(provider.offered_tools(), expected, "profile {profile:?}");
    }
}

#[tokio::test]
async fn catalog_profile_is_applied_before_exposure_budgets() {
    let temp = TempDir::new("catalog-profile-budget");
    let catalog = catalog_from(&[
        ("read_file", ToolSource::Native),
        ("write_file", ToolSource::Native),
    ]);
    let limits = CatalogLimits {
        max_exposed_tools: 1,
        max_tool_schema_bytes: CatalogLimits::default().max_tool_schema_bytes,
    };
    let allowed = ["read_file", "write_file"];

    let provider = Arc::new(ToolCapturingProvider::new());
    let llm: Arc<dyn LlmProvider> = provider.clone();
    let engine = build_engine(
        llm,
        Arc::new(StaticTools {
            catalog: catalog.clone(),
        }),
        run_config(&allowed, Vec::new(), 100_000)
            .with_catalog_profile(CatalogProfile::Readonly)
            .with_catalog_limits(limits),
    );
    engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect("the profile-filtered catalog must fit the budget");
    assert_eq!(provider.offered_tools(), ["read_file"]);

    let provider = Arc::new(ToolCapturingProvider::new());
    let llm: Arc<dyn LlmProvider> = provider.clone();
    let engine = build_engine(
        llm,
        Arc::new(StaticTools { catalog }),
        run_config(&allowed, Vec::new(), 100_000)
            .with_catalog_profile(CatalogProfile::Full)
            .with_catalog_limits(limits),
    );
    let error = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect_err("the unfiltered catalog must exceed the budget");
    assert!(matches!(
        error,
        EngineError::CatalogTooLarge {
            exposed: 2,
            limit: 1
        }
    ));
    assert_eq!(
        provider.call_count(),
        0,
        "the budget must fail before the model call"
    );
}

fn delegation_config(allowed: &[&str], profile: CatalogProfile) -> EngineConfig {
    run_config(allowed, Vec::new(), 1_000_000)
        .with_tools(ToolExecutionConfig {
            timeout: Duration::from_secs(10),
            max_args_bytes: None,
            max_result_bytes: 1024,
        })
        .with_catalog_profile(profile)
        .with_delegation(Some(DelegationLimits::default()))
}

#[tokio::test]
async fn readonly_profile_narrows_delegation_parent_capabilities_before_the_child_runs() {
    let temp = TempDir::new("catalog-profile-delegation");
    let catalog = catalog_from(&[
        ("read_file", ToolSource::Native),
        ("write_file", ToolSource::Native),
    ]);
    let allowed = ["read_file", "write_file", "delegate_task"];

    // `write_file` passes the allowlist but is removed by the profile, so
    // the parent capabilities offered to the child cannot contain it.
    let provider = Arc::new(RecordingProvider::new(vec![
        delegate_events("child task", &["read_file", "write_file"]),
        text_events("parent done"),
    ]));
    let factory = Arc::new(RecordingChildFactory::default());
    let llm: Arc<dyn LlmProvider> = provider.clone();
    let engine = EngineBuilder::new()
        .provider(llm)
        .tool_provider(Arc::new(StaticTools {
            catalog: catalog.clone(),
        }))
        .config(delegation_config(&allowed, CatalogProfile::Readonly))
        .child_tool_factory(factory.clone())
        .build()
        .expect("the delegation engine must assemble");

    engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("a rejected child tool must not fail the parent turn");

    assert!(
        factory.calls().is_empty(),
        "the child factory must not run for a tool absent from the filtered parent catalog"
    );
    let prompts = provider.prompts();
    assert!(
        prompts[1].iter().any(|message| {
            message.content.contains("write_file")
                && message
                    .content
                    .contains("not permitted by the parent allowlist")
        }),
        "the parent must observe the structured delegation rejection: {:?}",
        prompts[1]
    );

    // A read-only native tool survives the profile and is the only name
    // the child factory receives.
    let provider = Arc::new(RecordingProvider::new(vec![
        delegate_events("child task", &["read_file"]),
        text_events("child answer"),
        text_events("parent done"),
    ]));
    let factory = Arc::new(RecordingChildFactory::default());
    let llm: Arc<dyn LlmProvider> = provider.clone();
    let engine = EngineBuilder::new()
        .provider(llm)
        .tool_provider(Arc::new(StaticTools { catalog }))
        .config(delegation_config(&allowed, CatalogProfile::Readonly))
        .child_tool_factory(factory.clone())
        .build()
        .expect("the delegation engine must assemble");

    engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("the delegated turn must complete");

    assert_eq!(factory.calls(), vec![vec!["read_file".to_owned()]]);
    assert_eq!(
        provider.call_count(),
        3,
        "the scripted parent, child, and parent calls must all run"
    );
}

/// Provider that repeats the same text and a tool call on every round.
struct RepeatingToolProvider {
    calls: AtomicU32,
}

#[async_trait]
impl LlmProvider for RepeatingToolProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        let call_number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(Box::pin(futures::stream::iter(vec![
            LlmEvent::TextDelta {
                text: "no progress".to_owned(),
            },
            LlmEvent::ToolCallRequested {
                call: ToolCall::new(format!("call-{call_number}"), "echo", json!({"x": 1})),
            },
            LlmEvent::Done {
                usage: Some(TokenUsage::new(1, 1)),
            },
        ])))
    }
}

#[tokio::test]
async fn pre_tool_guard_stops_a_stuck_loop_before_the_tripping_round_tools() {
    let temp = TempDir::new("pre-tool-stuck");
    let tool = Arc::new(MockTool::new("echo", "ok"));
    let executions = Arc::clone(&tool.calls);
    let provider = Arc::new(RepeatingToolProvider {
        calls: AtomicU32::new(0),
    });
    let engine = build_engine(
        Arc::clone(&provider) as Arc<dyn LlmProvider>,
        Arc::new(StaticTools {
            catalog: catalog_with("echo", tool),
        }),
        run_config(&["echo"], Vec::new(), 100_000).with_max_stuck_rounds(2),
    );

    let outcome = engine
        .run_turn(TurnRequest::new("go").with_workspace_root(&temp.path))
        .await
        .expect("a stuck guard must end the turn deterministically");

    assert_eq!(outcome.reason, SessionEndReason::BudgetExceeded);
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        3,
        "the guard must trip at the start of the third repeated round"
    );
    assert_eq!(
        executions.load(Ordering::SeqCst),
        2,
        "tools from the tripping round must not execute"
    );
}

/// Console that blocks once so the broadcast receiver is forced to lag.
struct SlowOnceConsole {
    slept: AtomicBool,
}

impl PumpConsole for SlowOnceConsole {
    fn line(&self, _text: &str) {}

    fn inline(&self, _text: &str) {
        if !self.slept.swap(true, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn diagnostic(&self, _text: &str) {}
}

/// Acceptance check that requires the complete streamed answer.
struct CompleteOutputCheck {
    expected_len: usize,
    calls: AtomicU32,
}

#[async_trait]
impl AcceptanceCheck for CompleteOutputCheck {
    fn name(&self) -> &str {
        "complete-output"
    }

    async fn check(&self, context: &AcceptanceContext<'_>) -> AcceptanceResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let expected = "x".repeat(self.expected_len);
        let assistant_complete = context
            .messages
            .iter()
            .any(|message| message.role == Role::Assistant && message.content == expected);
        if context.last_output == expected && assistant_complete {
            AcceptanceResult::pass("complete")
        } else {
            AcceptanceResult::fail(format!(
                "incomplete output: got {} bytes, expected {}",
                context.last_output.len(),
                self.expected_len
            ))
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acceptance_uses_the_runtime_transcript_when_the_observer_lags() {
    let temp = TempDir::new("runtime-transcript-authoritative");
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["x".to_owned(); 2000],
        usage: TokenUsage::new(1, 1),
    });
    let check = Arc::new(CompleteOutputCheck {
        expected_len: 2000,
        calls: AtomicU32::new(0),
    });
    let config =
        run_config(&[], Vec::new(), 100_000).with_acceptance(Some(AcceptanceConfig::new(0)));
    let engine = EngineBuilder::new()
        .provider(provider)
        .tool_provider(tools())
        .config(config)
        .acceptance_check(Arc::clone(&check) as Arc<dyn AcceptanceCheck>)
        .console(Arc::new(SlowOnceConsole {
            slept: AtomicBool::new(false),
        }))
        .build()
        .expect("the observer-lag engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::HumanConsole),
        )
        .await
        .expect("observer lag must not change the runtime transcript");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.last_output, "x".repeat(2000));
    assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    assert!(
        outcome
            .messages
            .iter()
            .any(|message| message.role == Role::Assistant && message.content == "x".repeat(2000))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pump_gap_does_not_invalidate_a_complete_journal_trace() {
    let temp = TempDir::new("journal-observation-gap");
    let journal = Arc::new(RecordingJournal::default());
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["x".to_owned(); 2000],
        usage: TokenUsage::new(1, 1),
    });
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config(),
    )
    .console(Arc::new(SlowOnceConsole {
        slept: AtomicBool::new(false),
    }))
    .build()
    .expect("the observer-gap engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::HumanConsole),
        )
        .await
        .expect("a pump gap must not invalidate a complete producer trace");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert!(
        outcome.lagged,
        "the slow console must expose an observer gap"
    );
    assert_eq!(outcome.last_output, "x".repeat(2000));
    assert!(matches!(
        journal.trace().last().map(|entry| &entry.payload),
        Some(TracePayload::TurnEnded {
            reason: SessionEndReason::Completed
        })
    ));
}

#[tokio::test]
async fn engine_coalesces_model_deltas_deterministically_before_persistence() {
    let temp = TempDir::new("delta-coalescing");
    let journal = Arc::new(RecordingJournal::default());
    let provider: Arc<dyn LlmProvider> = Arc::new(DeltaProvider {
        texts: vec!["a".to_owned(); 20],
        usage: TokenUsage::new(1, 1),
    });
    let engine = e3_engine(
        provider,
        Arc::clone(&journal) as Arc<dyn EventJournal>,
        e3_config().with_delta_coalescing(true),
    )
    .build()
    .expect("the coalescing engine must assemble");

    let outcome = engine
        .run_turn_request(
            TurnRequest::new("go")
                .with_workspace_root(&temp.path)
                .with_output(PumpOutput::Silent),
        )
        .await
        .expect("the coalesced turn must complete");

    assert_eq!(outcome.reason, SessionEndReason::Completed);
    assert_eq!(outcome.last_output, "a".repeat(20));
    let trace = journal.trace();
    let deltas: Vec<String> = trace
        .iter()
        .filter_map(|entry| match entry.legacy_agent_event() {
            Some(AgentEvent::ModelDelta { text }) => Some(text),
            _ => None,
        })
        .collect();
    assert_eq!(
        deltas.iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["aaaaaaaa", "aaaaaaaa", "aaaa"],
        "20 one-byte fragments must coalesce by the deterministic count threshold"
    );
    assert_eq!(deltas.concat(), "a".repeat(20));
}
