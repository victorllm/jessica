use super::*;

/// Inputs captured while the session is marked busy.
pub(super) struct PreparedPrompt {
    /// Session that owns the prompt lease.
    pub(super) session: Arc<AcpSession>,
    /// Conversation snapshot taken before the new user input.
    pub(super) history: Vec<Message>,
    /// Assembled user text.
    pub(super) user_input: String,
    /// Internal session id for this turn.
    pub(super) turn_id: SessionId,
    /// Lease released by commit or drop.
    pub(super) guard: PromptGuard,
    /// Counted until the prompt worker sends its final response.
    pub(super) activity: PromptActivity,
    /// Session-scoped MCP tools snapshotted before the worker starts.
    ///
    /// The worker drops the session handle early, so the executable tool
    /// handles and their annotations must travel with the prepared prompt.
    pub(super) mcp_tools: Vec<CatalogCandidate>,
}

/// Counts active prompt workers and stops accepting new ones during shutdown.
pub(super) struct PromptTracker {
    /// Closing flag and active prompt count, changed together.
    pub(super) state: Mutex<PromptTrackerState>,
    /// Observable active prompt count.
    pub(super) changed: watch::Sender<usize>,
}

/// Mutable state protected by [`PromptTracker::state`].
pub(super) struct PromptTrackerState {
    /// Whether shutdown has stopped new prompts.
    closing: bool,
    /// Number of prompt workers that have not finished.
    active: usize,
}

impl PromptTracker {
    /// Creates an open tracker with no active prompts.
    pub(super) fn new() -> Self {
        let (changed, _receiver) = watch::channel(0);
        Self {
            state: Mutex::new(PromptTrackerState {
                closing: false,
                active: 0,
            }),
            changed,
        }
    }

    /// Starts one prompt unless shutdown has already begun.
    pub(super) fn begin(self: &Arc<Self>) -> Option<PromptActivity> {
        let active = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.closing {
                return None;
            }
            state.active += 1;
            state.active
        };
        self.changed.send_replace(active);
        Some(PromptActivity {
            tracker: Arc::clone(self),
        })
    }

    /// Stops accepting prompts. Existing workers still finish and decrement.
    pub(super) fn close(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing = true;
    }

    /// Returns whether prompt acceptance has stopped.
    pub(super) fn is_closing(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing
    }
}

/// One active prompt worker's activity count.
pub(super) struct PromptActivity {
    /// Tracker decremented when this guard drops.
    tracker: Arc<PromptTracker>,
}

impl Drop for PromptActivity {
    fn drop(&mut self) {
        let active = {
            let mut state = self
                .tracker
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.active = state.active.saturating_sub(1);
            state.active
        };
        self.tracker.changed.send_replace(active);
    }
}

/// Handles one `session/prompt` without blocking the dispatch loop.
pub(super) async fn handle_prompt(
    service: Arc<AcpService>,
    request: PromptRequest,
    responder: agent_client_protocol::v1::Responder<PromptResponse>,
    connection: ConnectionTo<Client>,
) -> Result<(), Error> {
    let prepared = match service.prepare_prompt(&request) {
        Ok(prepared) => prepared,
        Err(error) => return responder.respond_with_error(error),
    };

    let cancel = prepared.guard.token().clone();
    let (updates, receiver) = AcpOutputQueue::new(cancel);
    let worker_connection = connection.clone();
    let writer_connection = connection.clone();
    let writer_service = Arc::clone(&service);
    if connection
        .spawn(async move { run_update_writer(writer_connection, receiver, writer_service).await })
        .is_err()
    {
        // Dropping `prepared` releases the busy state and activity count.
        return responder.respond_with_error(internal_prompt_error());
    }

    let worker = async move {
        run_prompt_worker(service, prepared, responder, updates, worker_connection).await
    };
    match connection.spawn(worker) {
        Ok(()) => Ok(()),
        // The responder's drop guard sends the automatic internal error.
        Err(_) => Ok(()),
    }
}

/// Runs one prompt turn, its update writer barrier, and its response.
pub(super) async fn run_prompt_worker(
    service: Arc<AcpService>,
    prepared: PreparedPrompt,
    responder: agent_client_protocol::v1::Responder<PromptResponse>,
    updates: AcpOutputQueue,
    connection: ConnectionTo<Client>,
) -> Result<(), Error> {
    let started = std::time::Instant::now();
    service.metrics.prompts.increment();
    let PreparedPrompt {
        session,
        history,
        user_input,
        turn_id,
        mut guard,
        activity: _activity,
        mcp_tools,
    } = prepared;
    let session_id = session.id().to_owned();
    let cwd = session.cwd().to_path_buf();
    let terminals = session.terminals();
    let terminal_registry = terminals.clone();
    drop(session);

    let observations = Arc::new(PromptObservations::default());
    let in_flight = Arc::new(InFlightTools::default());
    let announced = Arc::new(AnnouncedToolCalls::default());
    let mapper = AcpEventMapper::new(cwd.clone(), MessageId::new(turn_id.to_string()));
    let acp_session_id = AcpSessionId::new(session_id.clone());
    let sink: Arc<dyn UpdateSink> = Arc::new(AcpUpdateSink {
        session_id: acp_session_id.clone(),
        mapper: mapper.clone(),
        observations: Arc::clone(&observations),
        in_flight: Arc::clone(&in_flight),
        announced: Arc::clone(&announced),
        updates: updates.clone(),
    });
    let permission_gate: Arc<dyn ToolPermissionGate> = Arc::new(AcpPermissionGate {
        session_id: acp_session_id.clone(),
        mapper,
        root: cwd.clone(),
        updates: updates.clone(),
        cancel: guard.token().clone(),
        timeout: TOOL_PERMISSION_TIMEOUT,
        announced,
    });
    let execution = execute_prompt(
        &service,
        PromptExecutionRequest {
            cwd,
            history,
            user_input,
            turn_id: turn_id.clone(),
            token: guard.token().clone(),
            sink,
            observations: Arc::clone(&observations),
            extra_tools: mcp_tools,
            permission_gate: Some(permission_gate),
            connection: Some(connection),
            updates: Some(updates.clone()),
            session_id: Some(acp_session_id),
            client_terminal: service.client_supports_terminal(),
            terminals,
        },
    )
    .await;

    // A tool future can be dropped between creating a terminal and releasing
    // it. Reclaim anything the runner did not release before closing the
    // prompt, so cancellation cannot leak a client process.
    if let Some(terminals) = terminal_registry {
        terminals.shutdown().await;
    }

    // A cancelled or failed turn can stop between a tool start and its result.
    // Close every remainder before the barrier so no client sees a tool stuck
    // in progress and the failed updates precede the prompt response.
    for call in in_flight.take_pending() {
        let notification = SessionNotification::new(
            AcpSessionId::new(session_id.clone()),
            interrupted_tool_update(&call),
        );
        let _ = updates.try_publish_update(notification);
    }

    let PromptExecution { terminal, commit } = execution;
    // A notice is optional and only legal when the client advertised
    // `session.notices`. The stop reason already carries the budget outcome,
    // so dropping the notice for other clients loses no protocol information.
    if !guard.cancel_requested()
        && service.client_supports_notices()
        && let Some(update) = budget_notice(terminal)
    {
        let notification = SessionNotification::new(AcpSessionId::new(session_id.clone()), update);
        let _ = updates.try_publish_update(notification);
    }

    // Every update was enqueued before `execute_prompt` returned. The barrier
    // is ordered behind them, so a successful acknowledgement proves that the
    // writer attempted every update before the response is sent.
    let updates_delivered = update_barrier(&updates).await && !updates.overflowed();

    // A turn is committed exactly when the barrier succeeded and execution
    // produced commit messages. Persist its turn id before the response so a
    // successfully answered prompt is recoverable. Index failure only warns:
    // the in-memory session remains usable, while load falls back to an older
    // recoverable turn.
    if updates_delivered
        && commit.is_some()
        && let Some(persistence) = &service.persistence
        && let Err(error) = persistence.record_turn(&session_id, &turn_id).await
    {
        tracing::warn!(
            error = %error,
            "acp committed turn index update failed"
        );
    }

    // The cancel handler takes this gate before setting the flag. Holding it
    // until the response is enqueued makes the cancellation and response a
    // single ordered decision: a cancel that wins the gate forces `cancelled`
    // even if the underlying turn already completed or failed.
    let response_gate = guard.response_gate();
    let gate = response_gate.lock().unwrap_or_else(PoisonError::into_inner);
    let terminal = if guard.cancel_requested() {
        PromptTerminal::Stop(StopReason::Cancelled)
    } else {
        terminal
    };

    if updates_delivered
        && matches!(terminal, PromptTerminal::Stop(_))
        && let Some(messages) = commit
    {
        guard.commit(messages);
    }

    let failed = matches!(terminal, PromptTerminal::Error(_)) || !updates_delivered;
    let response = match prompt_reply(terminal, updates_delivered, &session_id, &turn_id) {
        PromptReply::Stop(reason) => responder.respond(PromptResponse::new(reason)),
        PromptReply::Failure(error) => responder.respond_with_error(error),
    };
    service
        .metrics
        .prompt_duration
        .observe_duration(started.elapsed());
    if failed {
        service.metrics.prompt_errors.increment();
    }
    if response.is_err() {
        // A response that cannot be written means the client is gone even if
        // no session update exposed the broken pipe first.
        service.fail_transport();
    }
    // Release only after the response is enqueued so a following prompt from
    // the client is not rejected as busy. The activity guard drops after this.
    guard.release();
    drop(gate);
    response
}

/// Inputs captured for one prompt execution.
pub(super) struct PromptExecutionRequest {
    /// Canonical session working directory.
    pub(super) cwd: PathBuf,
    /// History snapshot taken before the user message.
    pub(super) history: Vec<Message>,
    /// Assembled user text.
    pub(super) user_input: String,
    /// Internal session id for this turn.
    pub(super) turn_id: SessionId,
    /// Prompt cancellation token (owned by the session guard).
    pub(super) token: CancellationToken,
    /// Event sink for protocol updates.
    pub(super) sink: Arc<dyn UpdateSink>,
    /// Budget observations shared with the sink.
    pub(super) observations: Arc<PromptObservations>,
    /// Session-scoped MCP tool candidates to register for this turn.
    pub(super) extra_tools: Vec<CatalogCandidate>,
    /// Approval gate for sensitive native tools.
    ///
    /// `None` keeps policy-only behavior for direct in-process test turns.
    pub(super) permission_gate: Option<Arc<dyn ToolPermissionGate>>,
    /// Agent-to-client connection used by the ACP terminal backend.
    pub(super) connection: Option<ConnectionTo<Client>>,
    /// FIFO update writer used for terminal tool-call content.
    pub(super) updates: Option<AcpOutputQueue>,
    /// ACP session that owns any terminal.
    pub(super) session_id: Option<AcpSessionId>,
    /// Whether the client advertised the `terminal` capability.
    pub(super) client_terminal: bool,
    /// Session-owned terminal registry.
    pub(super) terminals: Option<Arc<TerminalRegistry>>,
}

/// Runs the agent loop and maps its terminal state.
pub(super) async fn execute_prompt(
    service: &AcpService,
    request: PromptExecutionRequest,
) -> PromptExecution {
    let PromptExecutionRequest {
        cwd,
        history,
        user_input,
        turn_id,
        token,
        sink,
        observations,
        extra_tools,
        permission_gate,
        connection,
        updates,
        session_id,
        client_terminal,
        terminals,
    } = request;
    let runtime = match service.runtime().await {
        Ok(runtime) => runtime,
        Err(_) => return PromptExecution::failure(),
    };
    let command_backend = runtime.command_backend();
    let scope = match TurnScope::new(cwd, token.clone()).await {
        Ok(scope) => scope,
        Err(_) => return PromptExecution::failure(),
    };
    let runner: Option<Arc<dyn CommandRunner>> = match command_backend {
        AppCommandBackend::Local => None,
        AppCommandBackend::Auto => {
            match (client_terminal, connection, session_id, updates, terminals) {
                (true, Some(connection), Some(session_id), Some(updates), Some(terminals)) => {
                    Some(AcpTerminalCommandRunner::new(
                        connection,
                        session_id,
                        token.clone(),
                        updates,
                        terminals,
                    ))
                }
                _ => None,
            }
        }
        AppCommandBackend::Acp => {
            match (client_terminal, connection, session_id, updates, terminals) {
                (true, Some(connection), Some(session_id), Some(updates), Some(terminals)) => {
                    Some(AcpTerminalCommandRunner::new(
                        connection,
                        session_id,
                        token.clone(),
                        updates,
                        terminals,
                    ))
                }
                _ => Some(Arc::new(UnavailableCommandRunner)),
            }
        }
    };
    let scope = match runner {
        Some(runner) => scope.with_command_runner(runner),
        None => scope,
    };
    let outcome = match runtime
        .run_turn_request(TurnRequest {
            scope,
            history,
            user_input,
            update_sink: Some(sink),
            // ACP-2 deliberately runs at most one acceptance attempt.
            acceptance_retries: Some(0),
            session_id: Some(turn_id),
            extra_tools,
            permission_gate,
        })
        .await
    {
        Ok(outcome) => outcome,
        Err(_) => return PromptExecution::failure(),
    };

    if outcome.lagged {
        // A protocol client must never receive a silently truncated
        // transcript. Cancel the prompt token and fail without committing.
        token.cancel();
        return PromptExecution::failure();
    }
    let terminal = outcome_terminal(
        outcome.reason,
        observations.budget_kind(),
        observations.failure(),
    );
    let commit = matches!(terminal, PromptTerminal::Stop(_)).then(|| turn_new_messages(&outcome));
    PromptExecution { terminal, commit }
}

/// Returns whether the initialize request advertises live session notices.
///
/// The ACP contract requires `{}` under `clientCapabilities.session.notices`;
/// omitted or `null` means unsupported.
pub(super) fn client_supports_notices(request: &InitializeRequest) -> bool {
    request
        .client_capabilities
        .session
        .as_ref()
        .and_then(|session| session.notices.as_ref())
        .is_some()
}

/// Builds the optional, content-free notice for a budget stop.
///
/// Policy denials and ordinary failures are already carried by
/// `tool_call_update` and JSON-RPC errors, so only budget exhaustion uses a
/// notice. The title is non-empty as the schema requires and neither field
/// contains prompt text, tool arguments, environment values, or credentials.
pub(super) fn budget_notice(terminal: PromptTerminal) -> Option<SessionUpdate> {
    match terminal {
        PromptTerminal::Stop(StopReason::MaxTokens) => Some(SessionUpdate::Notice(
            Notice::new(NoticeSeverity::Warning, "Token budget exhausted").description(
                "The prompt stopped at the configured token budget. Start a new session or raise the budget to continue.",
            ),
        )),
        PromptTerminal::Stop(StopReason::MaxTurnRequests) => Some(SessionUpdate::Notice(
            Notice::new(
                NoticeSeverity::Warning,
                "Turn request budget exhausted",
            )
            .description(
                "The prompt stopped at the configured model request limit. Start a new session or raise the budget to continue.",
            ),
        )),
        PromptTerminal::Stop(_) | PromptTerminal::Error(_) => None,
    }
}

/// Maps the outcome reason with the observed budget kind.
pub(super) fn stop_reason(
    reason: SessionEndReason,
    budget: Option<BudgetKind>,
) -> Option<StopReason> {
    match reason {
        SessionEndReason::Completed => Some(StopReason::EndTurn),
        SessionEndReason::Cancelled => Some(StopReason::Cancelled),
        SessionEndReason::BudgetExceeded => Some(match budget_stop_reason(budget) {
            BudgetStopReason::MaxTokens => StopReason::MaxTokens,
            BudgetStopReason::MaxTurnRequests => StopReason::MaxTurnRequests,
        }),
        SessionEndReason::AcceptanceFailed | SessionEndReason::Error => None,
    }
}

/// Maps the outcome reason and observed failure to the protocol terminal.
///
/// Acceptance failures are classified from the runtime reason; provider
/// failures carry the classification observed in the event stream.
pub(super) fn outcome_terminal(
    reason: SessionEndReason,
    budget: Option<BudgetKind>,
    failure: PromptFailure,
) -> PromptTerminal {
    match reason {
        SessionEndReason::AcceptanceFailed => {
            PromptTerminal::Error(PromptFailure::AcceptanceFailed)
        }
        SessionEndReason::Error => PromptTerminal::Error(failure),
        _ => match stop_reason(reason, budget) {
            Some(stop_reason) => PromptTerminal::Stop(stop_reason),
            None => PromptTerminal::Error(PromptFailure::Internal),
        },
    }
}

/// Extracts the user message and everything generated after it.
pub(super) fn turn_new_messages(outcome: &TurnOutcome) -> Vec<Message> {
    let start = outcome
        .turn_start
        .saturating_sub(1)
        .min(outcome.messages.len());
    outcome.messages[start..].to_vec()
}

/// Terminal classification of one prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PromptTerminal {
    /// Respond with this stop reason.
    Stop(StopReason),
    /// Respond with a content-free internal error carrying this classification.
    Error(PromptFailure),
}

/// Classified cause of a failed prompt that is safe to expose to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PromptFailure {
    /// The provider stopped at its configured output-token limit.
    OutputTruncated,
    /// The turn completed but did not satisfy the acceptance check.
    AcceptanceFailed,
    /// Any other failure whose details must not reach the client.
    Internal,
}

/// Protocol reply selected for a finished prompt.
#[derive(Debug)]
pub(super) enum PromptReply {
    /// The prompt reached a protocol stop reason.
    Stop(StopReason),
    /// The prompt failed with a content-free error.
    Failure(Error),
}

/// Selects the protocol reply for a finished prompt.
///
/// A failed update barrier makes every outcome untrustworthy, so it always
/// maps to [`PromptFailure::Internal`].
pub(super) fn prompt_reply(
    terminal: PromptTerminal,
    updates_delivered: bool,
    session_id: &str,
    turn_id: &SessionId,
) -> PromptReply {
    if !updates_delivered {
        return PromptReply::Failure(prompt_failure_error(
            PromptFailure::Internal,
            session_id,
            turn_id,
        ));
    }
    match terminal {
        PromptTerminal::Stop(reason) => PromptReply::Stop(reason),
        PromptTerminal::Error(failure) => {
            PromptReply::Failure(prompt_failure_error(failure, session_id, turn_id))
        }
    }
}

/// Builds a content-free JSON-RPC error for a failed prompt.
///
/// The message and data are fixed strings: provider errors, prompt text, tool
/// arguments, and credentials never reach the client. `data.reason` lets a
/// client classify the failure without parsing prose.
pub(super) fn prompt_failure_error(
    failure: PromptFailure,
    session_id: &str,
    turn_id: &SessionId,
) -> Error {
    let (message, reason) = match failure {
        PromptFailure::OutputTruncated => (
            "model output truncated at max_tokens; raise ANTHROPIC_MAX_TOKENS or request a smaller tool call",
            "provider_output_truncated",
        ),
        PromptFailure::AcceptanceFailed => ("prompt failed acceptance checks", "acceptance_failed"),
        PromptFailure::Internal => ("prompt failed", "internal"),
    };
    Error::new(ErrorCode::INTERNAL_ERROR, message).data(json!({
        "reason": reason,
        "sessionId": session_id,
        "turnId": turn_id.to_string(),
    }))
}

/// Execution result before the update barrier and history commit.
pub(super) struct PromptExecution {
    /// Protocol outcome of the turn.
    pub(super) terminal: PromptTerminal,
    /// Messages to append when the update barrier succeeds.
    pub(super) commit: Option<Vec<Message>>,
}

impl PromptExecution {
    /// A failed execution that changes neither history nor protocol state.
    fn failure() -> Self {
        Self {
            terminal: PromptTerminal::Error(PromptFailure::Internal),
            commit: None,
        }
    }
}

/// Budget and failure observations made while mapping the turn's events.
#[derive(Default)]
pub(super) struct PromptObservations {
    /// Last budget kind observed, if any.
    budget: Mutex<Option<BudgetKind>>,
    /// Recognized provider failure observed, if any.
    failure: Mutex<Option<PromptFailure>>,
}

impl PromptObservations {
    /// Records an event relevant to the prompt's final stop reason.
    pub(super) fn observe(&self, event: &AgentEvent) {
        match event {
            AgentEvent::BudgetExceeded { kind, .. } => *self.budget_lock() = Some(*kind),
            AgentEvent::Error { message } if is_output_truncation(message) => {
                *self.failure_lock() = Some(PromptFailure::OutputTruncated);
            }
            _ => {}
        }
    }

    /// Returns the observed budget kind.
    pub(super) fn budget_kind(&self) -> Option<BudgetKind> {
        *self.budget_lock()
    }

    /// Returns the recognized failure, or [`PromptFailure::Internal`].
    pub(super) fn failure(&self) -> PromptFailure {
        let failure = *self.failure_lock();
        failure.unwrap_or(PromptFailure::Internal)
    }

    /// Locks the budget observation, recovering from poisoning.
    fn budget_lock(&self) -> MutexGuard<'_, Option<BudgetKind>> {
        self.budget.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Locks the failure observation, recovering from poisoning.
    fn failure_lock(&self) -> MutexGuard<'_, Option<PromptFailure>> {
        self.failure.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Matches the stable, content-free prefix built by the Anthropic provider.
///
/// Keep in sync with `truncated_failure` in `jessica-providers`.
pub(super) fn is_output_truncation(message: &str) -> bool {
    message.contains("truncated at max_tokens=")
}
