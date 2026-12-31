use super::*;

impl Engine {
    /// Returns the configuration snapshot owned by this engine.
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// Runs one governed turn.
    ///
    /// The turn builds a fresh tool catalog, filters it through the allowlist,
    /// wraps every exposed tool with [`GovernedTool`], and drives
    /// [`jessica_runtime::AgentLoop`] through the token-counting provider. A
    /// required trace is opened before the agent starts, every producer event
    /// is recorded before it is broadcast, and the turn only succeeds after
    /// `turn_ended` is acknowledged.
    ///
    /// This path uses a [`TraceStore`] directly and does not run acceptance
    /// retries, memory/skill post-processing, delegation, or resume. Use
    /// [`Self::run_turn_request`] or [`Self::resume_turn`] for the complete
    /// lifecycle.
    ///
    /// A budget trip is reported as [`SessionEndReason::BudgetExceeded`] even
    /// when the runtime loop itself returned another reason, because the
    /// governance state is the authoritative budget signal.
    ///
    /// A pump gap does not discard a producer-complete trace: it sets
    /// [`TurnOutcome::lagged`] so the caller knows the observer-side projection,
    /// rendering, or sensor output is incomplete. Any trace write or close
    /// failure is returned as [`EngineError::TraceIncomplete`] instead of a
    /// success.
    pub async fn run_turn(&self, request: TurnRequest) -> Result<TurnOutcome, EngineError> {
        let workspace_root = tokio::fs::canonicalize(request.workspace_root())
            .await
            .map_err(|source| EngineError::Workspace {
                root: request.workspace_root().display().to_string(),
                source,
            })?;
        let sequence = self.next_turn.fetch_add(1, Ordering::SeqCst) + 1;
        let turn_id = format!("turn-{sequence}");
        let session_id = SessionId::new(turn_id.clone());
        let cancel = CancellationToken::new();
        let initial = vec![Message::user(request.input())];
        let turn_start = initial.len();
        let trace = TurnTrace {
            turn_id: turn_id.clone(),
            session_id: session_id.clone(),
            attempt: Some(1),
        };
        let trace_store = match self.config.trace_policy() {
            TracePolicy::Disabled => None,
            TracePolicy::Required => Some(Arc::clone(
                self.dependencies
                    .trace_store
                    .as_ref()
                    .ok_or(EngineError::MissingTraceStore)?,
            )),
        };

        let token_guard = Arc::new(TokenBudgetGuard::new(self.config.budget().max_tokens));
        let timeout_guard = Arc::new(ToolTimeoutGuard::new(self.config.tools().timeout));
        let stuck_guard = Arc::new(StuckDetectionGuard::new(self.config.max_stuck_rounds()));
        let result_guard = Arc::new(ResultSizeGuard::new(self.config.tools().max_result_bytes));
        let harness = Arc::new(Harness::new(Vec::new()).with_guards(vec![
            Arc::clone(&token_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&timeout_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&stuck_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&result_guard) as Arc<dyn jessica_core::guard::Guard>,
        ]));
        let events = harness.events();
        let trace_failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let sink: Option<Arc<dyn EventSink>> = trace_store.as_ref().map(|store| {
            Arc::new(TraceEventSink {
                store: Arc::clone(store),
                trace: trace.clone(),
                cancel: cancel.clone(),
                failure: Arc::clone(&trace_failure),
            }) as Arc<dyn EventSink>
        });
        let governance = Arc::new(
            GovernanceState::new(events.clone(), cancel.clone()).with_event_sink(sink.clone()),
        );

        let governed = self.governed_provider(
            Arc::clone(&governance),
            Arc::clone(&token_guard),
            sink.clone(),
        );
        if let Some(context) = &governed.context {
            context.begin_attempt();
        }
        let context = ToolContext {
            workspace_root: &workspace_root,
            cancellation: &cancel,
            request: &request,
        };
        let mut catalog = self.dependencies.tool_provider.provide(&context).await?;
        self.apply_catalog_profile(&mut catalog);
        self.enforce_catalog_limits(&catalog)?;
        let policy_v2 = Arc::new(
            PolicyV2::new(
                &workspace_root,
                self.config.policy(),
                self.config.approval(),
            )
            .await
            .map_err(EngineError::Policy)?,
        );
        let allowlist: Arc<dyn Policy> = Arc::new(AllowlistPolicy::new(
            self.config.policy().allowed_tools.clone(),
        ));
        let allowed: BTreeSet<&str> = self
            .config
            .policy()
            .allowed_tools
            .iter()
            .map(String::as_str)
            .collect();
        let result_manager = self.result_manager(&workspace_root);
        let tooling = TurnTooling {
            allowlist,
            governance: Arc::clone(&governance),
            policy_v2,
            result_manager,
            timeout_guard,
            result_guard,
        };
        let mut registry = ToolRegistry::new();
        for entry in catalog.iter() {
            if !allowed.contains(entry.descriptor.name.as_str()) {
                continue;
            }
            let governed = self.govern_tool(entry, &tooling);
            let name = entry.descriptor.name.clone();
            registry
                .register(Arc::new(governed))
                .map_err(|_| EngineError::DuplicateTool { name })?;
        }

        let agent = jessica_runtime::AgentLoop::new(
            governed.provider,
            Arc::new(registry),
            self.config.budget().clone(),
            events,
        );
        let agent = match &sink {
            Some(sink) => agent.with_event_sink(Arc::clone(sink)),
            None => agent,
        };
        let agent = if self.config.delta_coalescing() {
            agent.with_delta_coalescing(DELTA_COALESCE_BYTES, DELTA_COALESCE_DELTAS)
        } else {
            agent
        };
        let agent = agent.with_pre_tool_gate(Arc::new(EnginePreToolGate {
            harness: Arc::clone(&harness),
            governance: Arc::clone(&governance),
        }));
        let pump = Arc::new(EventPump::new(
            Arc::clone(&harness),
            Arc::clone(&governance),
            Arc::new(EnginePumpIntegrity),
            PumpOutput::Silent,
            self.dependencies.observer.clone(),
        ));

        if let Some(store) = &trace_store {
            store
                .begin_turn(&trace, TraceTurnMode::Fresh, &initial)
                .await
                .map_err(|error| trace_incomplete(&turn_id, error))?;
        }

        let pump_task = tokio::spawn(Arc::clone(&pump).run(harness.subscribe()));
        pump.register(session_id.clone(), initial.clone());

        let transcript = agent
            .run_with_transcript(
                session_id.clone(),
                initial,
                self.config.max_tool_calls(),
                cancel.clone(),
            )
            .await;
        if let Some(cause) = failure_slot(&trace_failure).clone() {
            pump_task.abort();
            return Err(EngineError::TraceIncomplete { turn_id, cause });
        }

        let observed = tokio::time::timeout(PUMP_TIMEOUT, pump.wait_for(&session_id)).await;
        if !matches!(observed, Ok(Some(_))) {
            pump.mark_observation_incomplete();
            tracing::warn!(
                session = %session_id,
                "event pump did not complete before the observation deadline"
            );
        }
        let reason =
            if governance.tripped() && transcript.reason != SessionEndReason::BudgetExceeded {
                SessionEndReason::BudgetExceeded
            } else {
                transcript.reason
            };
        let lagged = pump.has_lagged();
        let messages = transcript.messages;
        let last_output = last_assistant_output(&messages);

        let outcome = TurnOutcome {
            reason,
            messages,
            last_output,
            turn_start,
            turn_id: turn_id.clone(),
            lagged,
        };
        if let Some(store) = &trace_store
            && let Err(error) = store.finish_turn(&trace, &outcome).await
        {
            pump.shutdown_sensors().await;
            pump_task.abort();
            return Err(trace_incomplete(&turn_id, error));
        }
        pump.shutdown_sensors().await;
        pump_task.abort();
        Ok(outcome)
    }

    /// Runs one complete governed turn: recall, acceptance, trace lifecycle,
    /// and post-turn memory/skill processing.
    ///
    /// The initial conversation is built in the fixed order `system prompt →
    /// memory recall → skill recall → history → user input`. Both guides are
    /// recalled exactly once, before the first attempt, so acceptance retries
    /// reuse the same prefix. Every attempt gets its own session; an acceptance
    /// retry reuses the accumulated conversation and adds the check's feedback
    /// message. A turn that exhausts retries reports `AcceptanceFailed` on an
    /// outer session whose terminal pair is recorded before it is broadcast.
    ///
    /// The turn trace is opened before any provider call and closed with
    /// `turn_ended` only after the governed reason is known. A trace write or
    /// close failure returns [`EngineError::TraceIncomplete`], never a normal
    /// outcome. Memory and skill post-processing run only when the governed
    /// reason is `Completed` and no guard tripped; their failures are logged and
    /// never change the outcome.
    ///
    /// A budget trip overrides the runtime reason with
    /// `SessionEndReason::BudgetExceeded`. A broadcast lag or observer wait
    /// deadline is exposed through [`TurnOutcome::lagged`]; because the
    /// producer journal is authoritative, observation loss never invalidates a
    /// trace that contains every event and a durable `turn_ended` marker.
    pub async fn run_turn_request(&self, request: TurnRequest) -> Result<TurnOutcome, EngineError> {
        if self.config.acceptance().is_some() && self.dependencies.acceptance_check.is_none() {
            return Err(EngineError::MissingAcceptanceCheck);
        }
        let workspace_root = tokio::fs::canonicalize(request.workspace_root())
            .await
            .map_err(|source| EngineError::Workspace {
                root: request.workspace_root().display().to_string(),
                source,
            })?;
        let cancel = request
            .cancellation()
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let setup = self
            .build_turn_setup(&request, &workspace_root, cancel.clone(), true)
            .await?;
        let first_session = request
            .session_id()
            .cloned()
            .unwrap_or_else(|| self.next_session_id());
        let turn_id = self.next_turn_id();

        if cancel.is_cancelled() {
            let result = close_empty_turn(
                &setup.journal,
                TurnId::new(turn_id.clone()),
                TraceTurnMode::Fresh,
                Vec::new(),
                first_session,
            )
            .await;
            setup.shutdown().await;
            result.map_err(|error| trace_incomplete(&turn_id, error))?;
            return Ok(TurnOutcome {
                reason: SessionEndReason::Cancelled,
                messages: Vec::new(),
                last_output: String::new(),
                turn_start: 0,
                turn_id,
                lagged: false,
            });
        }

        let initial = self.initial_messages(&first_session, &request).await;
        let turn_start = initial.len();
        setup
            .journal
            .begin_turn(
                TurnId::new(turn_id.clone()),
                TraceTurnMode::Fresh,
                initial.clone(),
                first_session.clone(),
            )
            .await
            .map_err(|error| trace_incomplete(&turn_id, error.into()))?;

        let context = AttemptContext::from_setup(&setup);
        let (
            reason,
            emit_outer,
            final_session,
            final_output,
            final_messages,
            signals,
            attempt_start,
        ) = if let Some(acceptance) = self.config.acceptance() {
            let check = Arc::clone(
                self.dependencies
                    .acceptance_check
                    .as_ref()
                    .ok_or(EngineError::MissingAcceptanceCheck)?,
            );
            let retries = request
                .acceptance_retries()
                .unwrap_or_else(|| acceptance.max_retries());
            let runner = AcceptanceRunner::new(check, retries, setup.events.clone());
            let runner = match setup.journal.sink() {
                Some(sink) => runner.with_event_sink(sink),
                None => runner,
            };
            let mut next_session = Some(first_session.clone());
            let mut latest_session = None;
            let mut latest_attempt_start = turn_start;
            let mut attempt_number = 0_u32;
            let outcome = runner
                .run(initial, |messages| {
                    latest_attempt_start = messages.len();
                    attempt_number = attempt_number.saturating_add(1);
                    let session_id = next_session
                        .take()
                        .unwrap_or_else(|| self.next_session_id());
                    latest_session = Some(session_id.clone());
                    let context = context.clone();
                    async move {
                        run_attempt(
                            context,
                            AttemptStart::Fresh {
                                session_id,
                                messages,
                            },
                            attempt_number,
                        )
                        .await
                    }
                })
                .await;
            let signals = acceptance_signals(&outcome, latest_attempt_start);

            (
                outcome.reason,
                true,
                latest_session.unwrap_or(first_session),
                outcome.last_output,
                outcome.messages,
                signals,
                latest_attempt_start,
            )
        } else {
            let attempt = run_attempt(
                context,
                AttemptStart::Fresh {
                    session_id: first_session.clone(),
                    messages: initial,
                },
                1,
            )
            .await;
            let (tool_calls, rounds) = structured_counts(&attempt.messages, turn_start);
            (
                attempt.reason,
                setup.governance.tripped(),
                first_session,
                attempt.last_output,
                attempt.messages,
                TurnSignals::new(attempt.reason, tool_calls, rounds),
                turn_start,
            )
        };

        if let Some(cause) = setup.journal.integrity_failure() {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete { turn_id, cause });
        }

        if emit_outer {
            let session_id = self.next_session_id();
            if let Err(error) = emit_outer_session(
                &setup.journal,
                &setup.pump,
                &setup.events,
                &session_id,
                reason,
            )
            .await
            {
                let cause = format!("failed to persist the outer session: {error}");
                setup.journal.fail_integrity(cause.clone(), true);
                let _ = setup.journal.flush().await;
                setup.shutdown().await;
                return Err(EngineError::TraceIncomplete { turn_id, cause });
            }
        }
        if let Some(cause) = setup.journal.integrity_failure() {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete { turn_id, cause });
        }
        if let Err(error) = setup.journal.finish_turn(reason).await {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete {
                turn_id,
                cause: error.to_string(),
            });
        }

        let governed_completed =
            reason == SessionEndReason::Completed && !setup.governance.tripped();
        if governed_completed {
            self.post_process_completed_turn(
                &final_session,
                &request,
                &final_output,
                &final_messages,
                turn_start,
                attempt_start,
                &signals,
            )
            .await;
        }

        let lagged = setup.pump.has_lagged();
        setup.shutdown().await;
        Ok(TurnOutcome {
            reason,
            messages: final_messages,
            last_output: final_output,
            turn_start,
            turn_id,
            lagged,
        })
    }

    /// Resumes an interrupted recorded session.
    ///
    /// The checkpoint is rebuilt from the durable event stream. Work already
    /// present in the log is never replayed: the agent resumes at the first
    /// missing model round, with the remaining round budget. A session that
    /// already has a terminal event returns its recorded reason without opening
    /// a provider call or a new trace.
    ///
    /// `request` supplies the workspace root, cancellation parent, observer,
    /// and tool-provider context for the resumed turn. Its `input` is used for
    /// metadata and memory only; the conversation comes from the checkpoint.
    /// Memory and skills are not recalled on resume, matching the CLI. A
    /// completed resumed turn may still enqueue idempotent post-turn work.
    pub async fn resume_turn(
        &self,
        session_id: SessionId,
        request: TurnRequest,
    ) -> Result<TurnOutcome, EngineError> {
        let store = self
            .dependencies
            .session_store
            .as_ref()
            .ok_or(EngineError::MissingSessionStore)?;
        let stored = store
            .load_session(session_id.clone())
            .await?
            .ok_or_else(|| EngineError::UnknownSession {
                session_id: session_id.to_string(),
            })?;
        let checkpoint =
            recover_session(&session_id, stored.initial_messages, &stored.events, None)?;
        let turn_id = self.next_turn_id();
        if let Some(reason) = checkpoint.end_reason() {
            let messages = checkpoint.messages().to_vec();
            let last_output = last_assistant_output(&messages);
            return Ok(TurnOutcome {
                reason,
                messages,
                last_output,
                turn_start: 0,
                turn_id,
                lagged: false,
            });
        }

        let user_input = first_user_message(checkpoint.messages());
        let request = request.with_input(user_input).with_history(Vec::new());
        let workspace_root = tokio::fs::canonicalize(request.workspace_root())
            .await
            .map_err(|source| EngineError::Workspace {
                root: request.workspace_root().display().to_string(),
                source,
            })?;
        let cancel = request
            .cancellation()
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let setup = self
            .build_turn_setup(&request, &workspace_root, cancel.clone(), false)
            .await?;
        let trace_messages = checkpoint.messages().to_vec();
        if cancel.is_cancelled() {
            let result = close_empty_turn(
                &setup.journal,
                TurnId::new(turn_id.clone()),
                TraceTurnMode::Resumed,
                trace_messages,
                session_id,
            )
            .await;
            setup.shutdown().await;
            result.map_err(|error| trace_incomplete(&turn_id, error))?;
            return Ok(TurnOutcome {
                reason: SessionEndReason::Cancelled,
                messages: Vec::new(),
                last_output: String::new(),
                turn_start: 0,
                turn_id,
                lagged: false,
            });
        }

        setup
            .journal
            .begin_turn(
                TurnId::new(turn_id.clone()),
                TraceTurnMode::Resumed,
                trace_messages,
                session_id.clone(),
            )
            .await
            .map_err(|error| trace_incomplete(&turn_id, error.into()))?;

        let context = AttemptContext::from_setup(&setup);
        let attempt = run_attempt(context, AttemptStart::Continue { checkpoint }, 1).await;
        let reason = attempt.reason;

        if let Some(cause) = setup.journal.integrity_failure() {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete { turn_id, cause });
        }
        if setup.governance.tripped() {
            let outer_session = self.next_session_id();
            if let Err(error) = emit_outer_session(
                &setup.journal,
                &setup.pump,
                &setup.events,
                &outer_session,
                reason,
            )
            .await
            {
                let cause = format!("failed to persist the outer session: {error}");
                setup.journal.fail_integrity(cause.clone(), true);
                let _ = setup.journal.flush().await;
                setup.shutdown().await;
                return Err(EngineError::TraceIncomplete { turn_id, cause });
            }
        }
        if let Some(cause) = setup.journal.integrity_failure() {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete { turn_id, cause });
        }
        if let Err(error) = setup.journal.finish_turn(reason).await {
            let _ = setup.journal.flush().await;
            setup.shutdown().await;
            return Err(EngineError::TraceIncomplete {
                turn_id,
                cause: error.to_string(),
            });
        }

        let governed_completed =
            reason == SessionEndReason::Completed && !setup.governance.tripped();
        if governed_completed {
            let (tool_calls, rounds) = structured_counts(&attempt.messages, 0);
            let signals = TurnSignals::new(reason, tool_calls, rounds);
            self.post_process_completed_turn(
                &session_id,
                &request,
                &attempt.last_output,
                &attempt.messages,
                0,
                0,
                &signals,
            )
            .await;
        }

        let lagged = setup.pump.has_lagged();
        setup.shutdown().await;
        Ok(TurnOutcome {
            reason,
            messages: attempt.messages,
            last_output: attempt.last_output,
            turn_start: 0,
            turn_id,
            lagged,
        })
    }

    /// Builds the harness, governance wrappers, agent, journal, and pump for
    /// one turn.
    async fn build_turn_setup(
        &self,
        request: &TurnRequest,
        workspace_root: &Path,
        cancel: CancellationToken,
        allow_delegation: bool,
    ) -> Result<TurnSetup, EngineError> {
        let event_journal = match self.config.trace_policy() {
            TracePolicy::Disabled => None,
            TracePolicy::Required => Some(Arc::clone(
                self.dependencies
                    .event_journal
                    .as_ref()
                    .ok_or(EngineError::MissingEventJournal)?,
            )),
        };
        let timeout = self.config.tools().timeout;
        let token_guard = Arc::new(TokenBudgetGuard::new(self.config.budget().max_tokens));
        let timeout_guard = Arc::new(ToolTimeoutGuard::new(timeout));
        let stuck_guard = Arc::new(StuckDetectionGuard::new(self.config.max_stuck_rounds()));
        let result_guard = Arc::new(ResultSizeGuard::new(self.config.tools().max_result_bytes));
        let result_manager = self.result_manager(workspace_root);

        let guards: Vec<Arc<dyn jessica_core::guard::Guard>> = vec![
            Arc::clone(&token_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&timeout_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&stuck_guard) as Arc<dyn jessica_core::guard::Guard>,
            Arc::clone(&result_guard) as Arc<dyn jessica_core::guard::Guard>,
        ];
        let allowlist: Arc<dyn Policy> = Arc::new(AllowlistPolicy::new(
            self.config.policy().allowed_tools.clone(),
        ));
        let policy_v2 = Arc::new(
            PolicyV2::new(workspace_root, self.config.policy(), self.config.approval())
                .await
                .map_err(EngineError::Policy)?,
        );
        let harness = Arc::new(
            Harness::with_event_capacity(Vec::new(), DEFAULT_EVENT_CAPACITY)
                .with_guards(guards)
                .with_policy(Arc::clone(&allowlist))
                .with_sensors(self.dependencies.sensors.clone()),
        );
        let events = harness.events();
        let journal = TurnJournal::with_metrics(
            event_journal,
            cancel.clone(),
            self.dependencies.metrics.clone(),
        );
        let sink = journal.sink();
        let governance = Arc::new(
            GovernanceState::new(events.clone(), cancel.clone()).with_event_sink(sink.clone()),
        );
        let governed =
            self.governed_provider(Arc::clone(&governance), Arc::clone(&token_guard), sink);
        let provider = Arc::clone(&governed.provider);

        let context = ToolContext {
            workspace_root,
            cancellation: &cancel,
            request,
        };
        let mut catalog = self.dependencies.tool_provider.provide(&context).await?;
        self.apply_catalog_profile(&mut catalog);
        let allowed: BTreeSet<&str> = self
            .config
            .policy()
            .allowed_tools
            .iter()
            .map(String::as_str)
            .collect();
        let delegation_limits = if allow_delegation {
            self.config.delegation()
        } else {
            None
        };
        let delegation_enabled = delegation_limits.is_some()
            && allowed.contains(jessica_runtime::DELEGATE_TASK_TOOL_NAME);
        if delegation_enabled {
            self.add_delegation_tool(
                &mut catalog,
                &allowed,
                governed.child_provider(),
                &journal,
                &events,
            )?;
        }
        self.enforce_catalog_limits(&catalog)?;
        let tooling = TurnTooling {
            allowlist,
            governance: Arc::clone(&governance),
            policy_v2,
            result_manager,
            timeout_guard,
            result_guard,
        };
        let mut registry = ToolRegistry::new();
        for entry in catalog.iter() {
            if !allowed.contains(entry.descriptor.name.as_str()) {
                continue;
            }
            let governed = self.govern_tool(entry, &tooling);
            let name = entry.descriptor.name.clone();
            registry
                .register(Arc::new(governed))
                .map_err(|_| EngineError::DuplicateTool { name })?;
        }

        let agent = jessica_runtime::AgentLoop::new(
            provider,
            Arc::new(registry),
            self.config.budget().clone(),
            events.clone(),
        );
        let agent = match journal.sink() {
            Some(sink) => agent.with_event_sink(sink),
            None => agent,
        };
        let agent = if self.config.delta_coalescing() {
            agent.with_delta_coalescing(DELTA_COALESCE_BYTES, DELTA_COALESCE_DELTAS)
        } else {
            agent
        };
        let agent = agent.with_pre_tool_gate(Arc::new(EnginePreToolGate {
            harness: Arc::clone(&harness),
            governance: Arc::clone(&governance),
        }));
        let agent = match delegation_limits {
            Some(limits) if delegation_enabled => agent.with_batch_policy(Arc::new(
                jessica_runtime::DelegationBatchPolicy::new(limits.max_concurrent_children),
            )),
            _ => agent,
        };
        let agent = Arc::new(agent);
        let observer = request
            .observer()
            .cloned()
            .or_else(|| self.dependencies.observer.clone());
        let output = request.output().unwrap_or(if observer.is_some() {
            PumpOutput::Silent
        } else {
            PumpOutput::HumanConsole
        });
        let integrity: Arc<dyn PumpIntegrity> = Arc::new(EnginePumpIntegrity);
        let pump = Arc::new(EventPump::new_with_console(
            Arc::clone(&harness),
            Arc::clone(&governance),
            integrity,
            output,
            self.dependencies.console.clone(),
            observer,
        ));
        let pump_task = tokio::spawn(Arc::clone(&pump).run(harness.subscribe()));

        Ok(TurnSetup {
            harness,
            events,
            cancel,
            governance,
            agent,
            journal,
            pump,
            pump_task,
            stuck_guard,
            context: governed.context,
        })
    }

    /// Builds the initial conversation for a fresh turn.
    async fn initial_messages(&self, session: &SessionId, request: &TurnRequest) -> Vec<Message> {
        let system_prompt = self.dependencies.system_prompt.as_ref().map_or_else(
            || DEFAULT_SYSTEM_PROMPT.to_owned(),
            |source| source.system_prompt(),
        );
        let memory = match &self.dependencies.memory {
            Some(memory) => match memory.recall(session, request.input()).await {
                Ok(message) => message,
                Err(error) => {
                    tracing::warn!(
                        session = %session,
                        error = %error,
                        "memory recall failed; continuing without it"
                    );
                    None
                }
            },
            None => None,
        };
        let skills = match &self.dependencies.skills {
            Some(skills) => match skills.recall(session, request.input()).await {
                Ok(message) => message,
                Err(error) => {
                    tracing::warn!(
                        session = %session,
                        error = %error,
                        "skill recall failed; continuing without it"
                    );
                    None
                }
            },
            None => None,
        };
        fresh_conversation(
            &system_prompt,
            memory,
            skills,
            request.history(),
            request.input(),
        )
    }

    /// Runs memory and skill post-processing after a governed completion.
    #[allow(clippy::too_many_arguments)]
    async fn post_process_completed_turn(
        &self,
        session_id: &SessionId,
        request: &TurnRequest,
        assistant_answer: &str,
        messages: &[Message],
        turn_start: usize,
        attempt_start: usize,
        signals: &TurnSignals,
    ) {
        let turn_index = stable_turn_index(messages);
        if let Some(memory) = &self.dependencies.memory {
            let this_turn = messages.get(turn_start..).unwrap_or(&[]);
            let tool_call_count = this_turn
                .iter()
                .map(|message| message.tool_calls.len())
                .sum();
            if let Err(error) = memory
                .record_completed_turn(
                    session_id,
                    turn_index,
                    request.input(),
                    assistant_answer,
                    tool_call_count,
                )
                .await
            {
                tracing::warn!(
                    session = %session_id,
                    error = %error,
                    "memory write failed; the turn remains successful"
                );
            }
        }
        if let Some(skills) = &self.dependencies.skills {
            let final_attempt = messages.get(attempt_start..).unwrap_or(&[]);
            if let Err(error) = skills
                .after_completed_turn(
                    session_id,
                    turn_index,
                    request.input(),
                    assistant_answer,
                    signals,
                    final_attempt,
                )
                .await
            {
                tracing::warn!(
                    session = %session_id,
                    error = %error,
                    "skill enqueue failed; the turn remains successful"
                );
            }
        }
    }

    /// Returns the next turn identifier.
    fn next_turn_id(&self) -> String {
        match &self.dependencies.id_source {
            Some(source) => source.next_turn_id(),
            None => {
                let sequence = self.next_turn.fetch_add(1, Ordering::SeqCst) + 1;
                format!("turn-{sequence}")
            }
        }
    }

    /// Returns the next session identifier.
    fn next_session_id(&self) -> SessionId {
        match &self.dependencies.id_source {
            Some(source) => source.next_session_id(),
            None => {
                let sequence = self.next_session.fetch_add(1, Ordering::SeqCst) + 1;
                SessionId::new(format!("session-{sequence}"))
            }
        }
    }

    /// Wraps the host provider with token accounting and per-turn context
    /// management, in that order.
    ///
    /// The context manager is installed only when [`ContextConfig::enabled`]
    /// is true and a trace sink can record compression evidence. Because the
    /// manager wraps the token-counting provider, both the main request and any
    /// compression summary are charged against the turn budget. A summary call
    /// uses the manager's inner provider, which has no context manager of its
    /// own, so it cannot recursively compress. Delegated children also use the
    /// inner provider, so their requests are never attributed to the parent's
    /// compression evidence.
    ///
    /// [`ContextConfig::enabled`]: crate::ContextConfig::enabled
    fn governed_provider(
        &self,
        governance: Arc<GovernanceState>,
        token_guard: Arc<TokenBudgetGuard>,
        sink: Option<Arc<dyn EventSink>>,
    ) -> GovernedProvider {
        let provider: Arc<dyn LlmProvider> = Arc::new(TokenCountingProvider::new(
            Arc::clone(&self.dependencies.provider),
            governance,
            token_guard,
        ));
        let (provider, context) =
            ContextBudgetProvider::install(provider, self.config.context(), sink);
        GovernedProvider { provider, context }
    }

    /// Wraps one host tool in the complete E1 governance chain.
    fn govern_tool(&self, entry: &ToolEntry, tooling: &TurnTooling) -> GovernedTool {
        let timeout = entry
            .descriptor
            .limits
            .timeout
            .unwrap_or(self.config.tools().timeout);
        let max_args = entry
            .descriptor
            .limits
            .max_args_bytes
            .or(self.config.tools().max_args_bytes);
        let permission = self.dependencies.approval_gate.clone();
        let ask_gate = self
            .dependencies
            .ask_gate
            .clone()
            .or_else(|| permission.clone());
        GovernedTool::new(
            Arc::clone(&entry.tool),
            Arc::clone(&tooling.allowlist),
            Arc::clone(&tooling.governance),
            timeout,
            Arc::clone(&tooling.timeout_guard),
            Arc::clone(&tooling.result_guard),
        )
        .with_policy_v2(
            Arc::clone(&tooling.policy_v2),
            PolicyTool::from_descriptor(&entry.descriptor),
        )
        .with_max_args_bytes(max_args)
        .with_result_manager(
            Some(Arc::clone(&tooling.result_manager)),
            entry.descriptor.result_format,
        )
        .with_permission_gate(permission)
        .with_ask_gate(ask_gate)
    }

    /// Returns the host result manager, or the engine's artifact manager when
    /// the host did not install one.
    fn result_manager(&self, workspace_root: &Path) -> Arc<dyn ToolResultManager> {
        match &self.dependencies.result_manager {
            Some(manager) => Arc::clone(manager),
            None => Arc::new(ResultManager::new(
                workspace_root,
                self.config.result(),
                self.config.tools().max_result_bytes,
            )),
        }
    }

    /// Narrows a host-provided catalog to the configured [`CatalogProfile`].
    ///
    /// This runs before exposure budgets, delegation assembly, and registry
    /// construction, so a tool rejected by the profile cannot consume budget,
    /// become a child capability, or reach the model.
    fn apply_catalog_profile(&self, catalog: &mut ToolCatalog) {
        let profile = self.config.catalog_profile();
        catalog.retain(|entry| profile.allows(entry.descriptor.source, &entry.descriptor.name));
    }

    /// Detects an over-budget model-visible catalog before any provider call.
    fn enforce_catalog_limits(&self, catalog: &ToolCatalog) -> Result<(), EngineError> {
        let allowed: BTreeSet<&str> = self
            .config
            .policy()
            .allowed_tools
            .iter()
            .map(String::as_str)
            .collect();
        let limits = self.config.catalog_limits();
        let exposed = catalog
            .iter()
            .filter(|entry| allowed.contains(entry.descriptor.name.as_str()));
        let mut count = 0;
        let mut bytes: usize = 0;
        for entry in exposed {
            count += 1;
            bytes = bytes.saturating_add(entry.descriptor.schema_bytes);
        }
        if count > limits.max_exposed_tools {
            return Err(EngineError::CatalogTooLarge {
                exposed: count,
                limit: limits.max_exposed_tools,
            });
        }
        if bytes > limits.max_tool_schema_bytes {
            return Err(EngineError::SchemaBudgetExceeded {
                bytes,
                limit: limits.max_tool_schema_bytes,
            });
        }
        Ok(())
    }

    /// Adds the executable `delegate_task` tool for a fresh turn.
    ///
    /// Parent capabilities are computed from the host catalog after the engine
    /// allowlist, before the delegation tool itself is present, so a child can
    /// never receive `delegate_task` or a tool its parent does not expose.
    fn add_delegation_tool(
        &self,
        catalog: &mut ToolCatalog,
        allowed: &BTreeSet<&str>,
        provider: Arc<dyn LlmProvider>,
        journal: &Arc<TurnJournal>,
        events: &tokio::sync::broadcast::Sender<AgentEvent>,
    ) -> Result<(), EngineError> {
        if !allowed.contains(DELEGATE_TASK_TOOL_NAME) {
            return Ok(());
        }
        let limits = self
            .config
            .delegation()
            .ok_or(EngineError::MissingChildToolFactory)?;
        let factory = Arc::clone(
            self.dependencies
                .child_tool_factory
                .as_ref()
                .ok_or(EngineError::MissingChildToolFactory)?,
        );
        let parent_allowed: Vec<String> = catalog
            .iter()
            .filter(|entry| allowed.contains(entry.descriptor.name.as_str()))
            .map(|entry| entry.descriptor.name.clone())
            .collect();
        let parent_native: Vec<String> = catalog
            .iter()
            .filter(|entry| {
                allowed.contains(entry.descriptor.name.as_str())
                    && entry.descriptor.source == ToolSource::Native
            })
            .map(|entry| entry.descriptor.name.clone())
            .collect();
        let parent = ParentCapabilities::new(parent_allowed, parent_native);
        let mut executor = AgentChildExecutor::new(provider, factory, parent, limits)
            .map_err(EngineError::Delegation)?;
        if let Some(sink) = journal.sink() {
            executor = executor.with_event_sink(sink);
        }
        if let Some(child_sink) = journal.child_sink() {
            executor = executor.with_child_event_sink(child_sink);
        }
        executor = executor.with_event_sender(events.clone());

        let limits = ToolLimits {
            timeout: Some(self.config.tools().timeout),
            max_args_bytes: self.config.tools().max_args_bytes,
            max_inline_bytes: self
                .config
                .result()
                .max_inline_bytes
                .min(limits.max_result_bytes),
            max_artifact_bytes: Some(self.config.result().max_artifact_bytes),
            max_output_lines: None,
        };
        let descriptor = ToolDescriptor::new(
            DELEGATE_TASK_TOOL_NAME.to_owned(),
            ToolSource::Delegation,
            delegate_task_schema(),
            env!("CARGO_PKG_VERSION"),
            limits,
            ApprovalPolicy::Interactive,
            &ToolMetadata::default(),
        )
        .map_err(|error| EngineError::HostPort {
            component: "delegation tool descriptor".to_owned(),
            message: error.to_string(),
        })?;
        catalog.insert(ToolEntry {
            tool: Arc::new(DelegateTaskTool::new(Arc::new(executor))),
            descriptor,
        })
    }
}

/// System prompt used when an embedder does not supply a source.
const DEFAULT_SYSTEM_PROMPT: &str = "You are Jessica, a deterministic coding agent.";

/// The provider chain installed for one turn.
struct GovernedProvider {
    /// Provider used by the parent agent loop, including context compression.
    provider: Arc<dyn LlmProvider>,
    /// Context manager handle, absent when compression is disabled or cannot
    /// be recorded.
    context: Option<Arc<ContextBudgetProvider>>,
}

impl GovernedProvider {
    /// Returns the token-counted provider without context compression.
    ///
    /// Delegated children must not appear in the parent attempt's compression
    /// evidence, so they bypass the context wrapper.
    fn child_provider(&self) -> Arc<dyn LlmProvider> {
        match &self.context {
            Some(context) => context.inner_provider(),
            None => Arc::clone(&self.provider),
        }
    }
}

/// How a new attempt enters the agent loop.
enum AttemptStart {
    /// A new session with a fresh conversation.
    Fresh {
        /// Identifier assigned to the new session.
        session_id: SessionId,
        /// Messages the session starts with.
        messages: Vec<Message>,
    },
    /// A recovered session continuing an interrupted loop.
    Continue {
        /// Checkpoint rebuilt from the recorded events.
        checkpoint: SessionCheckpoint,
    },
}

/// Handles shared by every attempt in one turn.
#[derive(Clone)]
struct AttemptContext {
    /// Agent loop for this turn.
    agent: Arc<jessica_runtime::AgentLoop>,
    /// Harness owning middleware and the event channel.
    harness: Arc<Harness>,
    /// Rendering, protocol projection, and observer-side sensor worker.
    pump: Arc<EventPump>,
    /// Budget and policy state observed by the wrappers and pump.
    governance: Arc<GovernanceState>,
    /// Stateful stuck guard reset per attempt.
    stuck_guard: Arc<StuckDetectionGuard>,
    /// Producer-side journal for this turn.
    journal: Arc<TurnJournal>,
    /// Context manager whose provider-call sequence is reset per attempt.
    context: Option<Arc<ContextBudgetProvider>>,
    /// Cancellation token for the turn.
    cancel: CancellationToken,
}

impl AttemptContext {
    /// Clones the per-turn handles into an attempt context.
    fn from_setup(setup: &TurnSetup) -> Self {
        Self {
            agent: Arc::clone(&setup.agent),
            harness: Arc::clone(&setup.harness),
            pump: Arc::clone(&setup.pump),
            governance: Arc::clone(&setup.governance),
            stuck_guard: Arc::clone(&setup.stuck_guard),
            journal: Arc::clone(&setup.journal),
            context: setup.context.clone(),
            cancel: setup.cancel.clone(),
        }
    }
}

/// Per-turn middleware, agent, journal, and pump wiring.
struct TurnSetup {
    /// Harness owning the events, guards, and policy.
    harness: Arc<Harness>,
    /// Event channel shared by the harness, agent, and governance.
    events: tokio::sync::broadcast::Sender<AgentEvent>,
    /// Cancellation token for the turn.
    cancel: CancellationToken,
    /// Budget and policy state observed by the wrappers and pump.
    governance: Arc<GovernanceState>,
    /// Agent loop for this turn.
    agent: Arc<jessica_runtime::AgentLoop>,
    /// Producer-side journal shared by every emitter and the turn lifecycle.
    journal: Arc<TurnJournal>,
    /// Rendering, protocol projection, and observer-side sensor worker.
    pump: Arc<EventPump>,
    /// Background task draining the event channel into the pump.
    pump_task: tokio::task::JoinHandle<()>,
    /// Stateful stuck guard reset per attempt.
    stuck_guard: Arc<StuckDetectionGuard>,
    /// Context manager whose provider-call sequence is reset per attempt.
    context: Option<Arc<ContextBudgetProvider>>,
}

impl TurnSetup {
    /// Stops the background tasks owned by this turn.
    async fn shutdown(self) {
        self.pump.shutdown_sensors().await;
        self.pump_task.abort();
        self.journal.shutdown_and_wait().await;
    }
}

/// Outcome of racing the pump wait against a journal failure.
enum PumpWait {
    /// The pump returned its session snapshot or lost the session.
    Snapshot(Option<crate::pump::SessionSnapshot>),
    /// The journal failed before the pump could observe a terminal event.
    JournalFailed,
}

/// Starts and immediately closes a turn that never ran an attempt.
async fn close_empty_turn(
    journal: &TurnJournal,
    turn_id: TurnId,
    mode: TraceTurnMode,
    messages: Vec<Message>,
    first_session: SessionId,
) -> Result<(), EngineError> {
    journal
        .begin_turn(turn_id.clone(), mode, messages, first_session)
        .await
        .map_err(|error| EngineError::TraceIncomplete {
            turn_id: turn_id.to_string(),
            cause: error.to_string(),
        })?;
    journal
        .finish_turn(SessionEndReason::Cancelled)
        .await
        .map_err(|error| EngineError::TraceIncomplete {
            turn_id: turn_id.to_string(),
            cause: error.to_string(),
        })
}

/// Runs one agent attempt and waits until its transcript is complete.
///
/// The stuck guard is stateful per session, so it is reset before every
/// acceptance retry; token usage remains cumulative across the whole turn.
async fn run_attempt(
    context: AttemptContext,
    start: AttemptStart,
    attempt_number: u32,
) -> SessionAttempt {
    context.stuck_guard.reset();
    let (session_id, initial_messages) = match &start {
        AttemptStart::Fresh {
            session_id,
            messages,
        } => (session_id.clone(), messages.clone()),
        AttemptStart::Continue { checkpoint } => (
            checkpoint.session_id().clone(),
            checkpoint.messages().to_vec(),
        ),
    };
    let fallback_messages = initial_messages.clone();

    // Once the trace is broken, no further attempt may start: its events could
    // not be attributed and the turn can never close successfully.
    if let Some(cause) = context.journal.integrity_failure() {
        context.journal.fail_integrity(cause, true);
        return SessionAttempt {
            messages: fallback_messages,
            last_output: String::new(),
            reason: SessionEndReason::Error,
        };
    }

    // A fresh session needs its immutable bootstrap messages before any event
    // is appended. A resumed session already has them in the store.
    if let AttemptStart::Fresh { messages, .. } = &start
        && let Err(error) = context
            .journal
            .record_session_start(&session_id, messages)
            .await
    {
        let cause = format!("failed to record session metadata for {session_id}: {error}");
        context.journal.fail_integrity(cause, true);
        return SessionAttempt {
            messages: fallback_messages,
            last_output: String::new(),
            reason: SessionEndReason::Error,
        };
    }

    if let Err(error) = context.journal.begin_attempt(attempt_number, &session_id) {
        let cause = format!(
            "failed to attribute attempt {attempt_number} to session {session_id}: {error}"
        );
        context.journal.fail_integrity(cause, true);
        return SessionAttempt {
            messages: fallback_messages,
            last_output: String::new(),
            reason: SessionEndReason::Error,
        };
    }

    if let Some(context) = &context.context {
        context.begin_attempt();
    }

    context
        .pump
        .register(session_id.clone(), initial_messages.clone());

    let run = match start {
        AttemptStart::Fresh { messages, .. } => {
            context
                .harness
                .run_with_output(
                    &session_id,
                    context.agent.run_with_transcript(
                        session_id.clone(),
                        messages,
                        None,
                        context.cancel.clone(),
                    ),
                )
                .await
        }
        AttemptStart::Continue { checkpoint } => {
            context
                .harness
                .run_with_output(
                    &session_id,
                    context
                        .agent
                        .resume_with_transcript(checkpoint, None, context.cancel.clone()),
                )
                .await
        }
    };
    let reason = if context.governance.tripped() && run.reason != SessionEndReason::BudgetExceeded {
        SessionEndReason::BudgetExceeded
    } else {
        run.reason
    };

    // The pump is only an observer now. Wait for it to flush the terminal
    // output, but never use its reconstructed snapshot as the semantic
    // transcript returned to acceptance or the caller.
    let waited = tokio::time::timeout(PUMP_TIMEOUT, async {
        tokio::select! {
            snapshot = context.pump.wait_for(&session_id) => PumpWait::Snapshot(snapshot),
            _ = context.journal.failure_signal() => PumpWait::JournalFailed,
        }
    })
    .await;
    let observation_incomplete = match waited {
        Ok(PumpWait::Snapshot(Some(_))) => false,
        Ok(PumpWait::Snapshot(None)) => {
            tracing::warn!(session = %session_id, "event pump lost session");
            true
        }
        Ok(PumpWait::JournalFailed) => false,
        Err(_) => {
            tracing::warn!(session = %session_id, "event pump timed out");
            true
        }
    };
    if observation_incomplete {
        context.pump.mark_observation_incomplete();
    }

    SessionAttempt {
        last_output: last_assistant_output(&run.messages),
        messages: run.messages,
        reason: if context.journal.integrity_failure().is_some() {
            SessionEndReason::Error
        } else {
            reason
        },
    }
}

/// Emits a final outer session event after acceptance orchestration.
async fn emit_outer_session(
    journal: &TurnJournal,
    pump: &EventPump,
    events: &tokio::sync::broadcast::Sender<AgentEvent>,
    session_id: &SessionId,
    reason: SessionEndReason,
) -> Result<(), String> {
    if journal.enabled() {
        // Fail closed before broadcasting: the outer session's metadata and
        // terminal pair must be durable before any observer sees them.
        journal
            .record_outer_session(session_id, reason)
            .await
            .map_err(|error| error.to_string())?;
    }
    pump.register(session_id.clone(), Vec::new());
    let _ = events.send(AgentEvent::SessionStarted {
        session_id: session_id.clone(),
        messages: Vec::new(),
    });
    let _ = events.send(AgentEvent::SessionEnded {
        session_id: session_id.clone(),
        reason,
    });

    let waited = tokio::time::timeout(PUMP_TIMEOUT, pump.wait_for(session_id)).await;
    if !matches!(waited, Ok(Some(_))) {
        pump.mark_observation_incomplete();
        tracing::warn!("outer session observation did not complete before the deadline");
    }
    Ok(())
}

/// Builds a fresh conversation in its required order.
fn fresh_conversation(
    system_prompt: &str,
    memory_message: Option<Message>,
    skill_message: Option<Message>,
    history: &[Message],
    input: &str,
) -> Vec<Message> {
    let mut messages = Vec::with_capacity(4 + history.len());
    messages.push(Message::system(system_prompt));
    if let Some(message) = memory_message {
        messages.push(message);
    }
    if let Some(message) = skill_message {
        messages.push(message);
    }
    messages.extend_from_slice(history);
    messages.push(Message::user(input));
    messages
}

/// Counts tool calls and assistant rounds in `messages[attempt_start..]`.
fn structured_counts(messages: &[Message], attempt_start: usize) -> (usize, usize) {
    let attempt = messages.get(attempt_start..).unwrap_or(&[]);
    let tool_calls = attempt.iter().map(|message| message.tool_calls.len()).sum();
    let rounds = attempt
        .iter()
        .filter(|message| message.role == Role::Assistant)
        .count();
    (tool_calls, rounds)
}

/// Builds trigger signals from an acceptance outcome and the final attempt
/// start offset.
fn acceptance_signals(outcome: &AcceptanceOutcome, attempt_start: usize) -> TurnSignals {
    let (tool_calls, rounds) = structured_counts(&outcome.messages, attempt_start);
    TurnSignals::from_acceptance(outcome, tool_calls, rounds)
}

/// Derives a stable turn index from the session transcript.
fn stable_turn_index(messages: &[Message]) -> u64 {
    let user_turns = messages
        .iter()
        .filter(|message| message.role == Role::User)
        .count();
    u64::try_from(user_turns.saturating_sub(1)).unwrap_or(u64::MAX)
}

/// Returns the final assistant text in a conversation.
fn last_assistant_output(messages: &[Message]) -> String {
    messages
        .iter()
        .rev()
        .find(|message| message.role == Role::Assistant)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

/// Returns the first user message's content.
fn first_user_message(messages: &[Message]) -> String {
    messages
        .iter()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

/// Producer-side sink that records every event before it is broadcast.
///
/// The first failure is retained so `run_turn` can return the authoritative
/// cause even though the runtime only reports a generic sink failure.
struct TraceEventSink {
    /// Durable trace store for the turn.
    store: Arc<dyn TraceStore>,
    /// Turn and session attribution for every recorded event.
    trace: TurnTrace,
    /// Cancels the agent so no later event is produced.
    cancel: CancellationToken,
    /// First trace failure, shared with `run_turn`.
    failure: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl EventSink for TraceEventSink {
    async fn emit(&self, event: AgentEvent) -> Result<(), EventSinkError> {
        if let Some(cause) = failure_slot(&self.failure).clone() {
            return Err(EventSinkError::new(cause));
        }
        match self.store.record(&self.trace, event).await {
            Ok(()) => Ok(()),
            Err(error) => {
                let cause = trace_cause(error);
                *failure_slot(&self.failure) = Some(cause.clone());
                self.cancel.cancel();
                Err(EventSinkError::new(cause))
            }
        }
    }
}

/// Synchronous control gate backed by the turn's guards and governance state.
///
/// The guard context is evaluated at the model-round boundary, before any
/// requested tool is admitted. A trip reserves the single governance trip and
/// lets [`AgentLoop`](jessica_runtime::AgentLoop) record the returned
/// `BudgetExceeded` event through the producer sink.
struct EnginePreToolGate {
    harness: Arc<Harness>,
    governance: Arc<GovernanceState>,
}

impl PreToolGate for EnginePreToolGate {
    fn check(&self, checkpoint: &PreToolCheckpoint<'_>) -> PreToolDecision {
        if self.governance.tripped() {
            return PreToolDecision::Stop { event: None };
        }
        let mut context = jessica_core::guard::GuardContext::new(
            checkpoint.round,
            self.governance.tokens_used(),
            checkpoint.last_output,
        );
        if let Some(call) = checkpoint.tool_calls.first() {
            context = context.with_tool_call(call);
        }
        match self.harness.check_guards(&context) {
            Some(event) => {
                let newly_reserved = self.governance.reserve_trip();
                PreToolDecision::Stop {
                    event: newly_reserved.then(|| Box::new(event)),
                }
            }
            None => PreToolDecision::Allow,
        }
    }
}

/// Pump policy for engine-owned turns: a gap is reported in the outcome.
///
/// Producer-side trace completeness is tracked by `TurnJournal`; this policy
/// never converts observer loss into a trace failure.
struct EnginePumpIntegrity;

impl PumpIntegrity for EnginePumpIntegrity {
    fn broadcast_lagged(&self, _skipped: u64, _output: PumpOutput) -> LagHandling {
        LagHandling::Continue
    }
}

/// Locks the first trace-failure slot, recovering from poisoning.
fn failure_slot(failure: &Mutex<Option<String>>) -> MutexGuard<'_, Option<String>> {
    failure
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Normalizes any trace-port failure into [`EngineError::TraceIncomplete`].
fn trace_incomplete(turn_id: &str, error: EngineError) -> EngineError {
    match error {
        error @ EngineError::TraceIncomplete { .. } => error,
        other => EngineError::TraceIncomplete {
            turn_id: turn_id.to_owned(),
            cause: other.to_string(),
        },
    }
}

/// Extracts the underlying cause from a trace-port failure.
fn trace_cause(error: EngineError) -> String {
    match error {
        EngineError::TraceIncomplete { cause, .. } => cause,
        other => other.to_string(),
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Engine")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}
