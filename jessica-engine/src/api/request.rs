use super::*;

/// Input for one governed turn.
///
/// Fields are private on purpose: the `with_*` methods are the only way to
/// shape a request, so a caller cannot fabricate state the engine would not
/// accept.
///
/// ```compile_fail
/// use jessica_engine::TurnRequest;
///
/// // `input` and every other field are private.
/// let forged = TurnRequest {
///     input: "bypass".to_owned(),
///     ..TurnRequest::new("bypass")
/// };
/// ```
#[derive(Clone, Default)]
pub struct TurnRequest {
    input: String,
    workspace_root: PathBuf,
    history: Vec<Message>,
    session_id: Option<SessionId>,
    acceptance_retries: Option<u32>,
    cancellation: Option<CancellationToken>,
    observer: Option<Arc<dyn TurnObserver>>,
    output: Option<PumpOutput>,
}

impl std::fmt::Debug for TurnRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TurnRequest")
            .field("input", &self.input)
            .field("workspace_root", &self.workspace_root)
            .field("history_len", &self.history.len())
            .field("session_id", &self.session_id)
            .field("acceptance_retries", &self.acceptance_retries)
            .field(
                "cancelled",
                &self
                    .cancellation
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled()),
            )
            .field("has_observer", &self.observer.is_some())
            .field("output", &self.output)
            .finish()
    }
}

impl TurnRequest {
    /// Creates a request from the user's input.
    ///
    /// The workspace root defaults to the current directory and can be
    /// replaced with [`Self::with_workspace_root`]. The engine canonicalizes
    /// it before building tools, policy, or result management.
    pub fn new(input: impl Into<String>) -> Self {
        Self {
            input: input.into(),
            workspace_root: PathBuf::from("."),
            history: Vec::new(),
            session_id: None,
            acceptance_retries: None,
            cancellation: None,
            observer: None,
            output: None,
        }
    }

    /// Sets the workspace root for this turn.
    pub fn with_workspace_root(mut self, workspace_root: impl Into<PathBuf>) -> Self {
        self.workspace_root = workspace_root.into();
        self
    }

    /// Replaces the user input.
    ///
    /// Resume uses this to carry the recovered goal into the tool-provider
    /// context and post-turn memory.
    pub fn with_input(mut self, input: impl Into<String>) -> Self {
        self.input = input.into();
        self
    }

    /// Sets the conversation established before this turn's user input.
    ///
    /// History is placed after the system and guide messages and before the
    /// new user message. It is never counted as work created by this turn.
    pub fn with_history(mut self, history: Vec<Message>) -> Self {
        self.history = history;
        self
    }

    /// Uses `session_id` for the first attempt instead of an engine-generated
    /// identifier.
    ///
    /// Later acceptance attempts still receive engine-generated identifiers.
    pub fn with_session_id(mut self, session_id: SessionId) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Overrides the configured acceptance retry budget for this turn.
    ///
    /// `Some(0)` runs the check once without retrying even when the engine
    /// configuration allows retries. `None` uses
    /// [`EngineConfig::acceptance`](crate::EngineConfig::acceptance).
    pub fn with_acceptance_retries(mut self, retries: u32) -> Self {
        self.acceptance_retries = Some(retries);
        self
    }

    /// Binds the turn to `parent`.
    ///
    /// The engine derives a child token so cancelling the parent cancels the
    /// turn without affecting other turns.
    pub fn with_cancellation(mut self, parent: CancellationToken) -> Self {
        self.cancellation = Some(parent);
        self
    }

    /// Sets a programmatic observer for this turn.
    ///
    /// When present, the pump runs with [`PumpOutput::Silent`] unless
    /// [`Self::with_output`] overrides it. The observer receives events in pump
    /// order after durable recording.
    pub fn with_observer(mut self, observer: Arc<dyn TurnObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Overrides the pump's human-console output policy.
    ///
    /// The default is [`PumpOutput::Silent`] when an observer is installed and
    /// [`PumpOutput::HumanConsole`] otherwise.
    pub fn with_output(mut self, output: PumpOutput) -> Self {
        self.output = Some(output);
        self
    }

    /// Returns the user's input.
    pub fn input(&self) -> &str {
        &self.input
    }

    /// Returns the configured workspace root.
    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    /// Returns the conversation supplied by the caller.
    pub fn history(&self) -> &[Message] {
        &self.history
    }

    /// Returns the caller-supplied first session id, when any.
    pub fn session_id(&self) -> Option<&SessionId> {
        self.session_id.as_ref()
    }

    /// Returns the per-turn acceptance retry override, when any.
    pub fn acceptance_retries(&self) -> Option<u32> {
        self.acceptance_retries
    }

    /// Returns the cancellation parent, when any.
    pub fn cancellation(&self) -> Option<&CancellationToken> {
        self.cancellation.as_ref()
    }

    /// Returns the per-turn observer, when any.
    pub fn observer(&self) -> Option<&Arc<dyn TurnObserver>> {
        self.observer.as_ref()
    }

    /// Returns the pump output override, when any.
    pub fn output(&self) -> Option<PumpOutput> {
        self.output
    }
}
