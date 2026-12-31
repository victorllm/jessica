use super::*;

/// Builds an [`Engine`] from explicit host ports and engine decisions.
///
/// The builder deliberately accepts no pre-assembled `Harness` or
/// `ToolRegistry`: every governed dependency crosses a named port, and the
/// trace policy must be explicit. A required trace needs a [`TraceStore`]; a
/// policy that can ask for approval also requires a permission gate at build
/// time.
///
/// ```compile_fail
/// use jessica_engine::EngineBuilder;
///
/// // There is no setter for a pre-assembled harness or tool registry.
/// let builder = EngineBuilder::new().harness(());
/// ```
#[derive(Default)]
pub struct EngineBuilder {
    provider: Option<Arc<dyn LlmProvider>>,
    tool_provider: Option<Arc<dyn ToolProvider>>,
    approval_gate: Option<Arc<dyn ToolPermissionGate>>,
    ask_gate: Option<Arc<dyn ToolPermissionGate>>,
    child_tool_factory: Option<Arc<dyn ChildToolFactory>>,
    sensors: Vec<Arc<dyn Sensor>>,
    console: Option<Arc<dyn PumpConsole>>,
    result_manager: Option<Arc<dyn ToolResultManager>>,
    trace_store: Option<Arc<dyn TraceStore>>,
    event_journal: Option<Arc<dyn EventJournal>>,
    session_store: Option<Arc<dyn SessionStore>>,
    observer: Option<Arc<dyn TurnObserver>>,
    metrics: Option<MetricsRegistry>,
    system_prompt: Option<Arc<dyn SystemPromptSource>>,
    id_source: Option<Arc<dyn IdSource>>,
    memory: Option<Arc<dyn MemoryPort>>,
    skills: Option<Arc<dyn SkillPort>>,
    acceptance_check: Option<Arc<dyn AcceptanceCheck>>,
    allow_missing_approval_gate: bool,
    config: Option<EngineConfig>,
}

impl EngineBuilder {
    /// Creates an empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the LLM provider.
    pub fn provider(mut self, provider: Arc<dyn LlmProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    /// Sets the turn-scoped tool provider.
    pub fn tool_provider(mut self, tool_provider: Arc<dyn ToolProvider>) -> Self {
        self.tool_provider = Some(tool_provider);
        self
    }

    /// Sets the permission gate used by legacy-sensitive tools.
    ///
    /// This gate is also used for policy `ask` verdicts when
    /// [`Self::ask_gate`] is not installed.
    pub fn approval_gate(mut self, approval_gate: Arc<dyn ToolPermissionGate>) -> Self {
        self.approval_gate = Some(approval_gate);
        self
    }

    /// Sets the gate used by policy `ask` verdicts.
    ///
    /// Keeping this separate from [`Self::approval_gate`] lets a host install
    /// an interactive gate for explicit `ask` rules without changing the
    /// legacy sensitive-tool flow.
    pub fn ask_gate(mut self, ask_gate: Arc<dyn ToolPermissionGate>) -> Self {
        self.ask_gate = Some(ask_gate);
        self
    }

    /// Sets the factory used to build tools for delegated children.
    ///
    /// Required when [`EngineConfig::delegation`] is configured. The engine
    /// computes the parent allowlist and native set from the turn catalog, then
    /// passes only the narrowed names to this factory.
    pub fn child_tool_factory(mut self, factory: Arc<dyn ChildToolFactory>) -> Self {
        self.child_tool_factory = Some(factory);
        self
    }

    /// Sets the post-tool sensors run after every completed tool call.
    ///
    /// Sensor reports are rendered by the pump and never change the turn
    /// reason by themselves.
    pub fn sensors(mut self, sensors: Vec<Arc<dyn Sensor>>) -> Self {
        self.sensors = sensors;
        self
    }

    /// Sets the human-console renderer used by the pump.
    ///
    /// It is invoked only for [`PumpOutput::HumanConsole`]. Without one,
    /// human-readable rendering is suppressed so library code never writes to
    /// stdout.
    pub fn console(mut self, console: Arc<dyn PumpConsole>) -> Self {
        self.console = Some(console);
        self
    }

    /// Overrides the engine's built-in artifact result manager.
    ///
    /// The host manager runs after every tool result and before the
    /// result-size guard, transcript, trace, or model observes it.
    pub fn result_manager(mut self, manager: Arc<dyn ToolResultManager>) -> Self {
        self.result_manager = Some(manager);
        self
    }

    /// Allows assembly without a gate even when the policy can ask.
    ///
    /// A host that wants a missing or non-interactive gate to fail closed at
    /// execution time, rather than at assembly time, sets this. The governed
    /// tool then returns a policy denial for the ask call.
    pub fn allow_missing_approval_gate(mut self) -> Self {
        self.allow_missing_approval_gate = true;
        self
    }

    /// Sets the durable trace store.
    ///
    /// [`TracePolicy::Required`] is the default and fails assembly without a
    /// store. [`TracePolicy::Disabled`] writes no trace and leaves a configured
    /// store unused.
    pub fn trace_store(mut self, trace_store: Arc<dyn TraceStore>) -> Self {
        self.trace_store = Some(trace_store);
        self
    }

    /// Sets the event journal used by the full turn lifecycle and resume.
    ///
    /// This is a different seam from [`TraceStore`]: it preserves the
    /// per-attempt session attribution, outer-session terminal pair, child
    /// brackets, and integrity signal required by
    /// [`Engine::run_turn_request`] and [`Engine::resume_turn`]. A
    /// [`TracePolicy::Required`] engine must receive either this journal or a
    /// trace store; the method used at runtime determines which one is needed.
    pub fn event_journal(mut self, journal: Arc<dyn EventJournal>) -> Self {
        self.event_journal = Some(journal);
        self
    }

    /// Sets the session loader used by [`Engine::resume_turn`].
    pub fn session_store(mut self, store: Arc<dyn SessionStore>) -> Self {
        self.session_store = Some(store);
        self
    }

    /// Sets the system-prompt source.
    pub fn system_prompt(mut self, source: Arc<dyn SystemPromptSource>) -> Self {
        self.system_prompt = Some(source);
        self
    }

    /// Sets the turn/session identity source.
    pub fn id_source(mut self, source: Arc<dyn IdSource>) -> Self {
        self.id_source = Some(source);
        self
    }

    /// Sets the memory port.
    pub fn memory(mut self, memory: Arc<dyn MemoryPort>) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Sets the skill port.
    pub fn skills(mut self, skills: Arc<dyn SkillPort>) -> Self {
        self.skills = Some(skills);
        self
    }

    /// Sets the external acceptance check.
    ///
    /// Required when [`EngineConfig::acceptance`] is configured.
    pub fn acceptance_check(mut self, check: Arc<dyn AcceptanceCheck>) -> Self {
        self.acceptance_check = Some(check);
        self
    }

    /// Sets optional process-level metrics handles.
    ///
    /// This is additive observability: the registry is not part of the turn
    /// contract, and omitting it keeps the previous no-op behavior.
    pub fn metrics(mut self, metrics: MetricsRegistry) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Sets the observer that receives every event the pump processes.
    ///
    /// The observer runs after durable recording and before human-console
    /// rendering. It is optional even when a trace is required.
    pub fn observer(mut self, observer: Arc<dyn TurnObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Sets the immutable engine configuration.
    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = Some(config);
        self
    }

    /// Validates the supplied ports and configuration and builds an engine.
    ///
    /// The missing-dependency checks run in a fixed order so callers get a
    /// deterministic first error. A required trace needs a store, and an
    /// approval gate is required when the policy contains an ask rule or when
    /// an explicit ask mode is configured.
    pub fn build(self) -> Result<Engine, EngineError> {
        let provider = self.provider.ok_or(EngineError::MissingProvider)?;
        let tool_provider = self.tool_provider.ok_or(EngineError::MissingToolProvider)?;
        let config = self.config.ok_or(EngineError::MissingConfig)?;
        config.context().validate()?;
        if let Some(delegation) = config.delegation() {
            delegation
                .validate_for_parent_tool_timeout(config.tools().timeout)
                .map_err(EngineError::Delegation)?;
        }
        if config.trace_policy() == TracePolicy::Required
            && self.trace_store.is_none()
            && self.event_journal.is_none()
        {
            return Err(EngineError::MissingTraceStore);
        }
        if config.requires_approval_gate()
            && self.approval_gate.is_none()
            && self.ask_gate.is_none()
            && !self.allow_missing_approval_gate
        {
            return Err(EngineError::MissingApprovalGate);
        }
        if config.delegation().is_some() && self.child_tool_factory.is_none() {
            return Err(EngineError::MissingChildToolFactory);
        }
        if config.acceptance().is_some() && self.acceptance_check.is_none() {
            return Err(EngineError::MissingAcceptanceCheck);
        }

        Ok(Engine {
            config,
            dependencies: EngineDependencies {
                provider,
                tool_provider,
                approval_gate: self.approval_gate,
                ask_gate: self.ask_gate,
                child_tool_factory: self.child_tool_factory,
                sensors: self.sensors,
                console: self.console,
                result_manager: self.result_manager,
                trace_store: self.trace_store,
                event_journal: self.event_journal,
                session_store: self.session_store,
                observer: self.observer,
                metrics: self.metrics,
                system_prompt: self.system_prompt,
                id_source: self.id_source,
                memory: self.memory,
                skills: self.skills,
                acceptance_check: self.acceptance_check,
            },
            next_turn: AtomicU64::new(0),
            next_session: AtomicU64::new(0),
        })
    }
}
