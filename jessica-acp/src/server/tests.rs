use super::*;

use std::collections::VecDeque;
use std::path::Path;

use agent_client_protocol::v1::schema::{
    ContentBlock, SelectedPermissionOutcome, TextContent, ToolCallStatus, ToolCallUpdate,
};
use async_trait::async_trait;
use futures::StreamExt;
use jessica_app::shutdown::ShutdownSignal;
use jessica_config::HarnessConfig;
use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
use jessica_core::tool::ToolSchema;
use jessica_core::types::{TokenUsage, ToolCall};
use tokio::sync::Notify;
use tokio::sync::watch;

/// One provider call observed by the scripted provider.
#[derive(Clone)]
struct ProviderCall {
    /// Messages sent by the agent loop.
    messages: Vec<Message>,
}

/// Provider that replays scripted event batches and records calls.
struct ScriptedProvider {
    /// Responses in call order.
    responses: Mutex<VecDeque<Vec<LlmEvent>>>,
    /// Calls observed so far.
    calls: Mutex<Vec<ProviderCall>>,
}

impl ScriptedProvider {
    /// Creates a provider from sequential responses.
    fn new(responses: Vec<Vec<LlmEvent>>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            calls: Mutex::new(Vec::new()),
        }
    }

    /// Returns a snapshot of observed calls.
    fn calls(&self) -> Vec<ProviderCall> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl LlmProvider for ScriptedProvider {
    async fn stream_chat(
        &self,
        messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ProviderCall {
                messages: messages.to_vec(),
            });
        let events = self
            .responses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .ok_or_else(|| LlmError::Request {
                message: "script exhausted".to_owned(),
            })?;
        Ok(futures::stream::iter(events).boxed())
    }
}

/// Provider whose stream never yields.
struct PendingProvider {
    /// Notified when the provider is entered.
    started: Arc<Notify>,
}

#[async_trait]
impl LlmProvider for PendingProvider {
    async fn stream_chat(
        &self,
        _messages: &[Message],
        _tools: &[ToolSchema],
    ) -> Result<LlmStream, LlmError> {
        self.started.notify_one();
        Ok(futures::stream::pending().boxed())
    }
}

/// Update sink that feeds the prompt's budget and failure observations.
struct ObservingSink {
    /// Shared observations.
    observations: Arc<PromptObservations>,
}

impl UpdateSink for ObservingSink {
    fn publish(&self, event: &AgentEvent) {
        self.observations.observe(event);
    }
}

/// Builds one successful text response.
fn done_text(text: &str) -> Vec<LlmEvent> {
    vec![
        LlmEvent::TextDelta {
            text: text.to_owned(),
        },
        LlmEvent::Done {
            usage: Some(TokenUsage::new(1, 1)),
        },
    ]
}

/// Builds one model turn that requests a tool call.
fn tool_call_response(id: &str, name: &str, arguments: serde_json::Value) -> Vec<LlmEvent> {
    vec![
        LlmEvent::ToolCallRequested {
            call: ToolCall::new(id, name, arguments),
        },
        LlmEvent::Done {
            usage: Some(TokenUsage::new(1, 1)),
        },
    ]
}

/// Creates a unique temporary workspace.
fn temp_root(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "jessica-acp-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock must follow the epoch")
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).expect("temporary root must be creatable");
    std::fs::canonicalize(root).expect("temporary root must resolve")
}

/// Converts a test configuration into the neutral ACP options snapshot.
fn acp_options(config: &HarnessConfig) -> AcpOptions {
    AcpOptions {
        max_sessions: config.acp.max_sessions,
        max_prompt_bytes: config.acp.max_prompt_bytes,
        max_history_messages: config.acp.max_history_messages,
        max_history_bytes: config.acp.max_history_bytes,
        max_terminals_per_session: config.tools.command.max_terminals_per_session,
        state_dir: config.acp.state_dir.clone(),
        events_path: config.events.path.clone(),
    }
}

/// Builds a runtime around a scripted provider and one root.
fn runtime_with(
    provider: Arc<ScriptedProvider>,
    config: Arc<HarnessConfig>,
    root: &Path,
    shutdown: Arc<ShutdownController>,
) -> Arc<RuntimeAssembly> {
    let (_sender, receiver) = watch::channel(config);
    Arc::new(RuntimeAssembly::new(
        provider,
        receiver,
        root.to_path_buf(),
        Vec::new(),
        None,
        None,
        None,
        shutdown,
    ))
}

/// Creates a service whose lazy runtime is already assembled.
fn service_with(
    provider: Arc<ScriptedProvider>,
    root: &Path,
    config: HarnessConfig,
) -> (Arc<AcpService>, Arc<HarnessConfig>) {
    let config = Arc::new(config);
    let shutdown = Arc::new(ShutdownController::new());
    let runtime = runtime_with(provider, Arc::clone(&config), root, Arc::clone(&shutdown));
    let manager = Arc::new(RuntimeManager::with_runtime(
        Arc::clone(&config),
        root.to_path_buf(),
        runtime,
        Arc::clone(&shutdown),
    ));
    (
        Arc::new(AcpService::with_runtime(
            Arc::new(acp_options(&config)),
            root.to_path_buf(),
            shutdown,
            manager,
        )),
        config,
    )
}

/// Creates a session through the same validation path as `session/new`.
async fn create_session(service: &AcpService, cwd: PathBuf) -> Arc<AcpSession> {
    service
        .registry
        .create(cwd)
        .await
        .expect("session must be created")
}

/// Executes one prompt directly and commits it on success.
async fn run_turn_for_test(
    service: &AcpService,
    session: &Arc<AcpSession>,
    input: &str,
) -> PromptTerminal {
    let (history, mut guard) = session.begin_prompt().expect("prompt must start");
    let observations = Arc::new(PromptObservations::default());
    let execution = execute_prompt(
        service,
        PromptExecutionRequest {
            cwd: session.cwd().to_path_buf(),
            history,
            user_input: input.to_owned(),
            turn_id: session.next_turn_id(),
            token: guard.token().clone(),
            sink: Arc::new(ObservingSink {
                observations: Arc::clone(&observations),
            }),
            observations,
            extra_tools: Vec::new(),
            permission_gate: None,
            connection: None,
            updates: None,
            session_id: None,
            client_terminal: false,
            terminals: None,
        },
    )
    .await;
    if let Some(messages) = execution.commit {
        guard.commit(messages);
    } else {
        drop(guard);
    }
    execution.terminal
}

#[tokio::test]
async fn a_second_prompt_receives_the_first_turn_in_bootstrap_history_order() {
    let root = temp_root("history");
    let provider = Arc::new(ScriptedProvider::new(vec![
        done_text("first answer"),
        done_text("second answer"),
    ]));
    let (service, _config) = service_with(Arc::clone(&provider), &root, HarnessConfig::default());
    let session = create_session(&service, root).await;

    assert_eq!(
        run_turn_for_test(&service, &session, "first question").await,
        PromptTerminal::Stop(StopReason::EndTurn)
    );
    assert_eq!(
        run_turn_for_test(&service, &session, "second question").await,
        PromptTerminal::Stop(StopReason::EndTurn)
    );

    let calls = provider.calls();
    assert_eq!(calls.len(), 2, "each prompt must make one provider call");
    let second = &calls[1].messages;
    let contents: Vec<&str> = second
        .iter()
        .map(|message| message.content.as_str())
        .collect();
    assert!(
        second[0].content.contains("You are Jessica"),
        "the first message must be the Jessica system prompt"
    );
    assert_eq!(second[1].content, "first question");
    assert_eq!(second[2].content, "first answer");
    assert_eq!(
        second.last().map(|message| message.content.as_str()),
        Some("second question")
    );
    assert_eq!(
        &contents[contents.len() - 2..],
        ["first answer", "second question"]
    );
}

#[tokio::test]
async fn trimmed_history_keeps_tool_pairs_while_dropping_the_oldest_turn() {
    let root = temp_root("history-trim-provider");
    std::fs::write(root.join("NOTE.txt"), "note contents").expect("fixture note must be written");
    let config = HarnessConfig::from_toml_str("[acp]\nmax_history_messages = 4\n")
        .expect("history limit config must parse");
    let provider = Arc::new(ScriptedProvider::new(vec![
        done_text("first answer"),
        tool_call_response("call_read", "read_file", json!({"path": "NOTE.txt"})),
        done_text("tool answer"),
        done_text("third answer"),
    ]));
    let (service, _config) = service_with(Arc::clone(&provider), &root, config);
    let session = create_session(&service, root).await;

    assert_eq!(
        run_turn_for_test(&service, &session, "first question").await,
        PromptTerminal::Stop(StopReason::EndTurn)
    );
    assert_eq!(
        run_turn_for_test(&service, &session, "use the tool").await,
        PromptTerminal::Stop(StopReason::EndTurn)
    );
    assert_eq!(
        run_turn_for_test(&service, &session, "third question").await,
        PromptTerminal::Stop(StopReason::EndTurn)
    );

    let calls = provider.calls();
    assert_eq!(calls.len(), 4, "the tool turn makes two provider calls");
    let third_prompt = &calls[3].messages;
    let contents: Vec<&str> = third_prompt
        .iter()
        .map(|message| message.content.as_str())
        .collect();
    assert!(
        !contents.contains(&"first question") && !contents.contains(&"first answer"),
        "the oldest complete turn must be gone: {contents:?}"
    );

    let start = third_prompt
        .iter()
        .position(|message| message.content == "use the tool")
        .expect("the retained turn must start at its user message");
    assert_eq!(start + 4, third_prompt.len() - 1);
    assert_eq!(
        third_prompt[start + 1].role,
        jessica_core::types::Role::Assistant
    );
    assert_eq!(third_prompt[start + 1].tool_calls.len(), 1);
    assert_eq!(
        third_prompt[start + 2].role,
        jessica_core::types::Role::Tool
    );
    assert_eq!(
        third_prompt[start + 2].tool_call_id.as_deref(),
        Some(third_prompt[start + 1].tool_calls[0].id.as_str()),
        "the tool result must immediately follow its call and use the same id"
    );
    assert_eq!(third_prompt[start + 3].content, "tool answer");
    assert_eq!(third_prompt[start + 4].content, "third question");
}

#[tokio::test]
async fn prompt_content_errors_do_not_call_the_provider() {
    let root = temp_root("invalid-content");
    let provider = Arc::new(ScriptedProvider::new(vec![done_text("unused")]));
    let (service, _config) = service_with(Arc::clone(&provider), &root, HarnessConfig::default());
    let session = create_session(&service, root).await;
    let request = PromptRequest::new(
        AcpSessionId::new(session.id().to_owned()),
        vec![ContentBlock::Image(
            agent_client_protocol::v1::schema::ImageContent::new("data", "image/png"),
        )],
    );

    let error = match service.prepare_prompt(&request) {
        Ok(_) => panic!("image prompt must be rejected"),
        Err(error) => error,
    };

    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert!(provider.calls().is_empty());
    assert_eq!(session.history_len(), 0);
}

#[tokio::test]
async fn busy_is_reported_without_waiting_for_the_active_prompt() {
    let root = temp_root("busy-service");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let session = create_session(&service, root).await;
    let prompt = vec![ContentBlock::Text(TextContent::new("hello"))];
    let request = PromptRequest::new(AcpSessionId::new(session.id().to_owned()), prompt.clone());
    let _prepared = service.prepare_prompt(&request).expect("first prompt");

    let error = match service.prepare_prompt(&request) {
        Ok(_) => panic!("the second prompt must be busy"),
        Err(error) => error,
    };

    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert_eq!(error.message, "session busy");
    assert_eq!(error.data, Some(json!({"reason": "session_busy"})));
}

#[tokio::test]
async fn cancel_marks_only_the_target_session_prompt() {
    let root = temp_root("cancel-scope");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let first = create_session(&service, root.clone()).await;
    let second = create_session(&service, root).await;
    let request_for = |session: &Arc<AcpSession>| {
        PromptRequest::new(
            AcpSessionId::new(session.id().to_owned()),
            vec![ContentBlock::Text(TextContent::new("hello"))],
        )
    };
    let first_prompt = service
        .prepare_prompt(&request_for(&first))
        .expect("first session prompt");
    let second_prompt = service
        .prepare_prompt(&request_for(&second))
        .expect("second session prompt");

    service.cancel(&AcpSessionId::new(first.id().to_owned()));

    assert!(first_prompt.guard.cancel_requested());
    assert!(first_prompt.guard.token().is_cancelled());
    assert!(
        !second_prompt.guard.token().is_cancelled(),
        "cancelling one prompt must not cancel another session"
    );
    assert!(
        !second_prompt.guard.cancel_requested(),
        "only an explicit client cancel marks the flag"
    );
    assert!(
        !service.cancel(&AcpSessionId::new("acp-missing")),
        "an unknown session cancel is ignored"
    );
}

#[tokio::test]
async fn shutdown_rejects_new_work_and_waits_for_active_prompts() {
    let root = temp_root("drain");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let session = create_session(&service, root.clone()).await;
    let request = PromptRequest::new(
        AcpSessionId::new(session.id().to_owned()),
        vec![ContentBlock::Text(TextContent::new("active"))],
    );
    let active = service.prepare_prompt(&request).expect("active prompt");

    service.begin_shutdown();

    assert!(service.is_closing());
    assert!(
        active.guard.token().is_cancelled(),
        "shutdown must cancel the session lifetime token"
    );
    assert!(
        !service.wait_for_prompts(Duration::from_millis(10)).await,
        "the active prompt must still be counted"
    );
    let error = service
        .prepare_prompt(&request)
        .err()
        .expect("shutdown must reject a new prompt");
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    assert_eq!(error.message, "agent is shutting down");
    let new_session_error = service
        .new_session(NewSessionRequest::new(root), None)
        .await
        .expect_err("shutdown must reject session creation");
    assert_eq!(new_session_error.code, ErrorCode::INTERNAL_ERROR);

    drop(active);
    assert!(
        service.wait_for_prompts(Duration::from_secs(1)).await,
        "dropping the final prompt must release the drain wait"
    );
}

#[tokio::test]
async fn a_transport_failure_cancels_all_sessions_and_wakes_the_run_loop() {
    let root = temp_root("transport-failure");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let first = create_session(&service, root.clone()).await;
    let second = create_session(&service, root).await;
    let request = |session: &Arc<AcpSession>| {
        PromptRequest::new(
            AcpSessionId::new(session.id().to_owned()),
            vec![ContentBlock::Text(TextContent::new("active"))],
        )
    };
    let first_prompt = service
        .prepare_prompt(&request(&first))
        .expect("first prompt");
    let second_prompt = service
        .prepare_prompt(&request(&second))
        .expect("second prompt");

    service.fail_transport();

    assert!(service.transport_failure.is_cancelled());
    assert!(service.is_closing());
    assert!(first_prompt.guard.token().is_cancelled());
    assert!(second_prompt.guard.token().is_cancelled());
}

#[tokio::test]
async fn session_new_rejects_unsupported_mcp_transports_and_fields() {
    let root = temp_root("new-session");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());

    let mut with_http = NewSessionRequest::new(root.clone());
    with_http.mcp_servers = vec![agent_client_protocol::v1::schema::McpServer::Http(
        agent_client_protocol::v1::schema::McpServerHttp::new(
            "remote",
            "https://example.invalid/mcp",
        ),
    )];
    let mut with_sse = NewSessionRequest::new(root.clone());
    with_sse.mcp_servers = vec![agent_client_protocol::v1::schema::McpServer::Sse(
        agent_client_protocol::v1::schema::McpServerSse::new(
            "remote",
            "https://example.invalid/mcp",
        ),
    )];
    let mut with_relative_command = NewSessionRequest::new(root.clone());
    with_relative_command.mcp_servers = vec![agent_client_protocol::v1::schema::McpServer::Stdio(
        agent_client_protocol::v1::schema::McpServerStdio::new(
            "server",
            PathBuf::from("relative-server"),
        ),
    )];
    let mut with_directory = NewSessionRequest::new(root.clone());
    with_directory.additional_directories = vec![root.clone()];
    let mut with_prompt = NewSessionRequest::new(root);
    with_prompt.system_prompt = Some(agent_client_protocol::v1::schema::SystemPrompt::new(vec![
        ContentBlock::Text(TextContent::new("custom")),
    ]));

    for request in [
        with_http,
        with_sse,
        with_relative_command,
        with_directory,
        with_prompt,
    ] {
        let error = service
            .new_session(request, None)
            .await
            .expect_err("unsupported session field must be rejected");
        assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    }
    assert_eq!(service.registry.len(), 0);
}

#[tokio::test]
async fn provider_errors_return_internal_error_and_leave_history_unchanged() {
    let root = temp_root("provider-error");
    let provider = Arc::new(ScriptedProvider::new(vec![]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let session = create_session(&service, root).await;

    let terminal = run_turn_for_test(&service, &session, "will fail").await;

    assert_eq!(
        terminal,
        PromptTerminal::Error(PromptFailure::Internal),
        "an unrecognized provider error must stay internal"
    );
    assert_eq!(session.history_len(), 0);

    let reply = prompt_reply(terminal, true, "session-1", &SessionId::new("turn-1"));
    let PromptReply::Failure(error) = reply else {
        panic!("a failed turn must reply with an error");
    };
    assert_eq!(error.message, "prompt failed");
    assert_eq!(
        error.data.as_ref().expect("error data must be present")["reason"],
        "internal"
    );
}

#[tokio::test]
async fn truncated_provider_errors_are_classified_without_leaking_content() {
    let root = temp_root("provider-truncated");
    let prompt_secret = "PROMPT-SECRET-42";
    let provider = Arc::new(ScriptedProvider::new(vec![vec![LlmEvent::Error {
        message: format!(
            "Anthropic response was truncated at max_tokens=8192; increase ANTHROPIC_MAX_TOKENS; echoed {prompt_secret}"
        ),
    }]]));
    let (service, _config) = service_with(provider, &root, HarnessConfig::default());
    let session = create_session(&service, root).await;

    let terminal = run_turn_for_test(&service, &session, prompt_secret).await;

    assert_eq!(
        terminal,
        PromptTerminal::Error(PromptFailure::OutputTruncated),
        "the H1 truncation marker must select the truncation class"
    );
    assert_eq!(session.history_len(), 0);

    let reply = prompt_reply(terminal, true, "session-1", &SessionId::new("turn-1"));
    let PromptReply::Failure(error) = reply else {
        panic!("a failed turn must reply with an error");
    };
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    assert!(error.message.contains("max_tokens"));
    let data = error.data.as_ref().expect("error data must be present");
    assert_eq!(data["reason"], "provider_output_truncated");
    assert_eq!(data["sessionId"], "session-1");
    assert_eq!(data["turnId"], "turn-1");
    assert!(
        !error.to_string().contains(prompt_secret),
        "the raw provider message must not reach the client: {error}"
    );
}

#[tokio::test]
async fn a_cancelled_prompt_retains_partial_output_and_closes_tool_calls() {
    let root = temp_root("cancel");
    let started = Arc::new(Notify::new());
    let provider: Arc<dyn LlmProvider> = Arc::new(PendingProvider {
        started: Arc::clone(&started),
    });
    let config = Arc::new(HarnessConfig::default());
    let shutdown = Arc::new(ShutdownController::new());
    let (_sender, receiver) = watch::channel(Arc::clone(&config));
    let runtime = Arc::new(RuntimeAssembly::new(
        provider,
        receiver,
        root.clone(),
        Vec::new(),
        None,
        None,
        None,
        Arc::clone(&shutdown),
    ));
    let manager = Arc::new(RuntimeManager::with_runtime(
        Arc::clone(&config),
        root.clone(),
        runtime,
        Arc::clone(&shutdown),
    ));
    let service = Arc::new(AcpService::with_runtime(
        Arc::new(acp_options(&config)),
        root.clone(),
        Arc::clone(&shutdown),
        manager,
    ));
    let session = create_session(&service, root).await;

    let turn = run_turn_for_test(&service, &session, "cancel me");
    let canceller = async {
        started.notified().await;
        shutdown.request_shutdown(ShutdownSignal::SigTerm);
    };
    let (terminal, ()) = tokio::join!(turn, canceller);

    assert_eq!(terminal, PromptTerminal::Stop(StopReason::Cancelled));
    let history = session.history_snapshot();
    assert_eq!(history[0], Message::user("cancel me"));
    for (index, message) in history.iter().enumerate() {
        if message.role == jessica_core::types::Role::Assistant && !message.tool_calls.is_empty() {
            for call in &message.tool_calls {
                assert!(
                    history[index + 1..]
                        .iter()
                        .any(|later| later.role == jessica_core::types::Role::Tool
                            && later.tool_call_id.as_deref() == Some(call.id.as_str())),
                    "cancelled history must close every tool call"
                );
            }
        }
    }
}

#[test]
fn stop_reasons_cover_completed_cancelled_and_budget_boundaries() {
    assert_eq!(
        stop_reason(SessionEndReason::Completed, None),
        Some(StopReason::EndTurn)
    );
    assert_eq!(
        stop_reason(SessionEndReason::Cancelled, None),
        Some(StopReason::Cancelled)
    );
    assert_eq!(
        stop_reason(
            SessionEndReason::BudgetExceeded,
            Some(BudgetKind::TokenLimit)
        ),
        Some(StopReason::MaxTokens)
    );
    for kind in [
        BudgetKind::MaxRounds,
        BudgetKind::ToolTimeout,
        BudgetKind::Stuck,
        BudgetKind::ResultSize,
    ] {
        assert_eq!(
            stop_reason(SessionEndReason::BudgetExceeded, Some(kind)),
            Some(StopReason::MaxTurnRequests)
        );
    }
    assert_eq!(stop_reason(SessionEndReason::Error, None), None);
    assert_eq!(stop_reason(SessionEndReason::AcceptanceFailed, None), None);
}

#[test]
fn outcome_terminal_keeps_failure_classification() {
    assert_eq!(
        outcome_terminal(
            SessionEndReason::Error,
            None,
            PromptFailure::OutputTruncated
        ),
        PromptTerminal::Error(PromptFailure::OutputTruncated)
    );
    assert_eq!(
        outcome_terminal(
            SessionEndReason::AcceptanceFailed,
            None,
            PromptFailure::Internal
        ),
        PromptTerminal::Error(PromptFailure::AcceptanceFailed),
        "acceptance failures are classified from the runtime reason"
    );
    assert_eq!(
        outcome_terminal(SessionEndReason::Completed, None, PromptFailure::Internal),
        PromptTerminal::Stop(StopReason::EndTurn)
    );
    assert_eq!(
        outcome_terminal(SessionEndReason::Error, None, PromptFailure::Internal),
        PromptTerminal::Error(PromptFailure::Internal)
    );
}

#[test]
fn prompt_failure_errors_are_content_free_and_classified() {
    let turn_id = SessionId::new("turn-7");
    for (failure, reason, message_fragment) in [
        (
            PromptFailure::OutputTruncated,
            "provider_output_truncated",
            "max_tokens",
        ),
        (
            PromptFailure::AcceptanceFailed,
            "acceptance_failed",
            "acceptance",
        ),
        (PromptFailure::Internal, "internal", "prompt failed"),
    ] {
        let error = prompt_failure_error(failure, "session-7", &turn_id);
        assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
        assert!(error.message.contains(message_fragment));
        let data = error.data.as_ref().expect("error data must be present");
        assert_eq!(data["reason"], reason);
        assert_eq!(data["sessionId"], "session-7");
        assert_eq!(data["turnId"], "turn-7");
    }
}

#[test]
fn turn_messages_start_with_the_new_user_message() {
    let outcome = TurnOutcome {
        reason: SessionEndReason::Completed,
        messages: vec![
            Message::system("system"),
            Message::user("old"),
            Message::assistant("old answer"),
            Message::user("new"),
            Message::assistant("new answer"),
        ],
        last_output: "new answer".to_owned(),
        // The generated messages begin after the new user message.
        turn_start: 4,
        turn_id: "turn-test".to_owned(),
        lagged: false,
    };

    let messages = turn_new_messages(&outcome);

    assert_eq!(messages[0], Message::user("new"));
    assert_eq!(messages[1], Message::assistant("new answer"));
}

#[test]
fn budget_stop_reason_helper_is_used_without_acceptance_errors() {
    // Keeps the shared helper's contract visible beside the stop mapping.
    assert_eq!(
        budget_stop_reason(Some(BudgetKind::TokenLimit)),
        BudgetStopReason::MaxTokens
    );
}

#[test]
fn notice_capability_requires_an_explicit_session_notices_entry() {
    let mut request = InitializeRequest::new(ProtocolVersion::V1);
    assert!(
        !client_supports_notices(&request),
        "an empty clientCapabilities object means no notices"
    );

    request.client_capabilities = agent_client_protocol::v1::schema::ClientCapabilities::new()
        .session(agent_client_protocol::v1::schema::ClientSessionCapabilities::new());
    assert!(
        !client_supports_notices(&request),
        "session capabilities without notices are not support"
    );

    request.client_capabilities = agent_client_protocol::v1::schema::ClientCapabilities::new()
        .session(
            agent_client_protocol::v1::schema::ClientSessionCapabilities::new()
                .notices(agent_client_protocol::v1::schema::NoticeCapabilities::new()),
        );
    assert!(
        client_supports_notices(&request),
        "an explicit empty notices object advertises support"
    );
}

#[test]
fn budget_stops_build_schema_valid_content_free_notices() {
    for (stop, expected_title) in [
        (StopReason::MaxTokens, "Token budget exhausted"),
        (StopReason::MaxTurnRequests, "Turn request budget exhausted"),
    ] {
        let update = budget_notice(PromptTerminal::Stop(stop))
            .expect("a budget stop may be accompanied by a notice");
        let value = serde_json::to_value(update).expect("notice must serialize");
        assert_eq!(value["sessionUpdate"], "notice");
        assert_eq!(value["severity"], "warning");
        assert_eq!(value["title"], expected_title);
        assert!(
            value["description"]
                .as_str()
                .is_some_and(|description| !description.is_empty()),
            "the notice should explain how to continue"
        );
    }
    for stop in [
        StopReason::EndTurn,
        StopReason::Cancelled,
        StopReason::Refusal,
    ] {
        assert!(
            budget_notice(PromptTerminal::Stop(stop)).is_none(),
            "non-budget stops must not produce notices"
        );
    }
    assert!(budget_notice(PromptTerminal::Error(PromptFailure::Internal)).is_none());
}

#[test]
fn list_cursors_are_versioned_and_reject_malformed_values() {
    let cursor = decode_list_cursor("acp-list-v1:1700000000123:acp-1-2-0")
        .expect("a versioned cursor must decode");
    assert_eq!(cursor.updated_at, 1_700_000_000_123);
    assert_eq!(cursor.session_id, "acp-1-2-0");

    for invalid in [
        "",
        "1700000000123:acp-1",
        "acp-list-v1:not-a-number:acp-1",
        "acp-list-v1:1700000000123:",
        "acp-list-v1:1700000000123",
    ] {
        let error = decode_list_cursor(invalid).expect_err("malformed cursors must be rejected");
        assert_eq!(
            error.code,
            ErrorCode::INVALID_PARAMS,
            "cursor `{invalid}` must fail as invalid params"
        );
    }
}

#[test]
fn updated_at_formatting_is_utc_rfc3339_with_milliseconds() {
    for (millis, expected) in [
        (0, "1970-01-01T00:00:00.000Z"),
        (951_782_400_000, "2000-02-29T00:00:00.000Z"),
        (1_700_000_000_123, "2023-11-14T22:13:20.123Z"),
    ] {
        assert_eq!(
            format_rfc3339_millis(millis).as_deref(),
            Some(expected),
            "Unix millisecond {millis} must format deterministically"
        );
    }
}

#[test]
fn initialize_advertises_v1_and_only_the_configured_optional_capabilities() {
    let response = initialize_response(&InitializeRequest::new(ProtocolVersion::V1), false);
    assert_eq!(response.protocol_version, ProtocolVersion::V1);
    assert!(!response.agent_capabilities.load_session);
    let session = &response.agent_capabilities.session_capabilities;
    assert!(
        session.close.is_some(),
        "close only releases live state and needs no persistence"
    );
    assert!(session.list.is_none());
    assert!(session.delete.is_none());
    assert!(session.resume.is_none());

    let persisted = initialize_response(&InitializeRequest::new(ProtocolVersion::V1), true);
    assert!(
        persisted.agent_capabilities.load_session,
        "persistence must advertise session/load"
    );
    let session = &persisted.agent_capabilities.session_capabilities;
    assert!(session.list.is_some(), "persistence must advertise list");
    assert!(
        session.delete.is_some(),
        "persistence must advertise delete"
    );
    assert!(
        session.resume.is_some(),
        "persistence must advertise resume"
    );
    assert!(session.close.is_some(), "close is always advertised");
    assert!(!response.agent_capabilities.prompt_capabilities.image);
    assert!(!response.agent_capabilities.prompt_capabilities.audio);
    assert!(
        !response
            .agent_capabilities
            .prompt_capabilities
            .embedded_context
    );
    assert!(!response.agent_capabilities.mcp_capabilities.http);
    assert!(!response.agent_capabilities.mcp_capabilities.sse);
    assert!(response.auth_methods.is_empty());
    let info = response
        .agent_info
        .expect("initialize must identify the agent");
    assert_eq!(info.name, "jessica");
    assert_eq!(info.version, env!("CARGO_PKG_VERSION"));
}

#[test]
fn initialize_with_a_different_version_still_answers_with_v1() {
    for requested in [
        ProtocolVersion::V0,
        ProtocolVersion::from(2_u16),
        ProtocolVersion::from(999_u16),
    ] {
        let response = initialize_response(&InitializeRequest::new(requested), false);

        assert_eq!(
            response.protocol_version,
            ProtocolVersion::V1,
            "the agent must answer with its latest supported version, not the requested one"
        );
    }
}

/// Creates a gate and the receiving end of its writer queue.
fn permission_gate(
    timeout: Duration,
) -> (
    Arc<AcpPermissionGate>,
    mpsc::Receiver<QueuedWriterMessage>,
    Arc<AnnouncedToolCalls>,
    CancellationToken,
) {
    let cancel = CancellationToken::new();
    let (updates, receiver) = AcpOutputQueue::new(cancel.clone());
    let announced = Arc::new(AnnouncedToolCalls::default());
    let gate = Arc::new(AcpPermissionGate {
        session_id: AcpSessionId::new("sess-1"),
        mapper: AcpEventMapper::new(PathBuf::from("/workspace"), MessageId::new("turn-1")),
        root: PathBuf::from("/workspace"),
        updates,
        cancel: cancel.clone(),
        timeout,
        announced: Arc::clone(&announced),
    });
    (gate, receiver, announced, cancel)
}

/// Replies to the next queued permission request.
async fn answer_permission(
    receiver: &mut mpsc::Receiver<QueuedWriterMessage>,
    outcome: RequestPermissionOutcome,
) -> RequestPermissionRequest {
    let queued = receiver
        .recv()
        .await
        .expect("a permission request must be queued");
    let WriterMessage::Permission { request, reply, .. } = queued.message else {
        panic!("expected a permission request");
    };
    let _ = reply.send(PermissionReply::Outcome(outcome));
    *request
}

/// Waits for the next queued update and returns its tool update.
async fn next_tool_update(receiver: &mut mpsc::Receiver<QueuedWriterMessage>) -> ToolCallUpdate {
    let queued = receiver.recv().await.expect("an update must be queued");
    let WriterMessage::Update(notification) = queued.message else {
        panic!("expected an update");
    };
    let SessionUpdate::ToolCallUpdate(update) = notification.update else {
        panic!("expected a tool_call_update");
    };
    update
}

fn selected(option: &'static str) -> RequestPermissionOutcome {
    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option))
}

#[tokio::test]
async fn permission_gate_waits_for_the_call_announcement_before_asking() {
    let (gate, mut receiver, announced, _cancel) = permission_gate(Duration::from_secs(1));
    let call = ToolCall::new("call-wait", "bash", json!({"command": "true"}));
    let task = tokio::spawn(async move { gate.request_permission(&call).await });

    assert!(
        timeout(Duration::from_millis(30), receiver.recv())
            .await
            .is_err(),
        "no permission request may be sent before the tool_call update is queued"
    );

    announced.mark("call-wait");
    let request = answer_permission(&mut receiver, selected(PERMISSION_ALLOW_ONCE)).await;
    assert_eq!(request.tool_call.tool_call_id.to_string(), "call-wait");
    let update = next_tool_update(&mut receiver).await;
    assert_eq!(update.fields.status, Some(ToolCallStatus::InProgress));
    assert_eq!(
        task.await.expect("gate task must finish"),
        ToolPermissionDecision::Allow
    );
}

#[tokio::test]
async fn a_cancelled_prompt_wakes_a_gate_waiting_for_the_announcement() {
    let (gate, mut receiver, _announced, cancel) = permission_gate(Duration::from_secs(60));
    let call = ToolCall::new("call-cancel", "bash", json!({"command": "true"}));
    cancel.cancel();

    let decision = gate.request_permission(&call).await;

    assert_eq!(decision, ToolPermissionDecision::Cancelled);
    assert!(
        receiver.try_recv().is_err(),
        "no request may be queued after cancellation"
    );
}

#[tokio::test]
async fn allow_once_returns_allow_and_sends_the_in_progress_update() {
    let (gate, mut receiver, announced, _cancel) = permission_gate(Duration::from_secs(1));
    announced.mark("call-allow");
    let call = ToolCall::new("call-allow", "bash", json!({"command": "true"}));
    let task = tokio::spawn(async move { gate.request_permission(&call).await });

    let request = answer_permission(&mut receiver, selected(PERMISSION_ALLOW_ONCE)).await;
    assert_eq!(request.session_id.0.as_ref(), "sess-1");
    assert_eq!(request.tool_call.tool_call_id.to_string(), "call-allow");
    assert_eq!(
        request.tool_call.fields.status,
        Some(ToolCallStatus::Pending)
    );
    assert_eq!(
        request.tool_call.fields.title.as_deref(),
        Some("bash: true")
    );
    assert_eq!(
        request
            .options
            .iter()
            .map(|option| (option.option_id.0.as_ref(), option.kind))
            .collect::<Vec<_>>(),
        vec![
            (PERMISSION_ALLOW_ONCE, PermissionOptionKind::AllowOnce),
            (PERMISSION_REJECT_ONCE, PermissionOptionKind::RejectOnce),
        ]
    );
    let update = next_tool_update(&mut receiver).await;
    assert_eq!(update.tool_call_id.to_string(), "call-allow");
    assert_eq!(update.fields.status, Some(ToolCallStatus::InProgress));

    assert_eq!(
        task.await.expect("gate task must finish"),
        ToolPermissionDecision::Allow
    );
}

#[tokio::test]
async fn reject_once_returns_reject_without_an_execution_update() {
    let (gate, mut receiver, announced, cancel) = permission_gate(Duration::from_secs(1));
    announced.mark("call-reject");
    let call = ToolCall::new("call-reject", "write_file", json!({"path": "out.txt"}));
    let task = tokio::spawn(async move { gate.request_permission(&call).await });

    let request = answer_permission(&mut receiver, selected(PERMISSION_REJECT_ONCE)).await;
    assert_eq!(request.tool_call.tool_call_id.to_string(), "call-reject");
    assert_eq!(
        task.await.expect("gate task must finish"),
        ToolPermissionDecision::Reject
    );
    assert!(
        receiver.try_recv().is_err(),
        "a rejected call must not get an in_progress update"
    );
    assert!(
        !cancel.is_cancelled(),
        "rejection must not cancel the prompt"
    );
}

#[tokio::test]
async fn a_cancelled_outcome_ends_the_prompt_and_never_approves() {
    let (gate, mut receiver, announced, cancel) = permission_gate(Duration::from_secs(1));
    announced.mark("call-cancel-outcome");
    let call = ToolCall::new("call-cancel-outcome", "bash", json!({"command": "true"}));
    let task = tokio::spawn(async move { gate.request_permission(&call).await });

    answer_permission(&mut receiver, RequestPermissionOutcome::Cancelled).await;

    assert_eq!(
        task.await.expect("gate task must finish"),
        ToolPermissionDecision::Cancelled
    );
    assert!(cancel.is_cancelled(), "the prompt must end cancelled");
    assert!(
        receiver.try_recv().is_err(),
        "a cancelled permission must not open an execution phase"
    );
}

#[tokio::test]
async fn unknown_or_future_outcomes_fail_closed() {
    for outcome in [
        selected("allow_always"),
        selected("something_else"),
        selected(""),
    ] {
        let (gate, mut receiver, announced, _cancel) = permission_gate(Duration::from_secs(1));
        announced.mark("call-unknown");
        let call = ToolCall::new("call-unknown", "bash", json!({"command": "true"}));
        let task = tokio::spawn(async move { gate.request_permission(&call).await });

        answer_permission(&mut receiver, outcome).await;

        assert_eq!(
            task.await.expect("gate task must finish"),
            ToolPermissionDecision::Reject,
            "an unoffered option must never authorize the tool"
        );
        assert!(receiver.try_recv().is_err());
    }
}

#[tokio::test]
async fn an_unanswered_request_times_out_and_cancels_only_that_request() {
    let (gate, mut receiver, announced, cancel) = permission_gate(Duration::from_millis(10));
    announced.mark("call-timeout");
    let call = ToolCall::new("call-timeout", "bash", json!({"command": "true"}));

    let decision = gate.request_permission(&call).await;

    assert_eq!(decision, ToolPermissionDecision::TimedOut);
    assert!(
        !cancel.is_cancelled(),
        "a timeout fails the tool but does not cancel the prompt"
    );
    let queued = receiver.recv().await.expect("the request must be queued");
    let WriterMessage::Permission {
        cancel: request_cancel,
        ..
    } = queued.message
    else {
        panic!("expected a permission request");
    };
    assert!(
        request_cancel.is_cancelled(),
        "the abandoned request must be cancelled on the wire"
    );
}

#[tokio::test]
async fn a_prompt_cancel_while_the_request_is_pending_returns_cancelled() {
    let (gate, mut receiver, announced, cancel) = permission_gate(Duration::from_secs(60));
    announced.mark("call-pending-cancel");
    let call = ToolCall::new("call-pending-cancel", "bash", json!({"command": "true"}));
    let task = tokio::spawn(async move { gate.request_permission(&call).await });

    let queued = receiver.recv().await.expect("the request must be queued");
    let WriterMessage::Permission {
        cancel: request_cancel,
        ..
    } = queued.message
    else {
        panic!("expected a permission request");
    };
    cancel.cancel();

    assert_eq!(
        task.await.expect("gate task must finish"),
        ToolPermissionDecision::Cancelled
    );
    assert!(
        request_cancel.is_cancelled(),
        "prompt cancellation must withdraw the pending request"
    );
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn a_closed_writer_queue_fails_the_permission_request() {
    let (gate, receiver, announced, _cancel) = permission_gate(Duration::from_secs(1));
    announced.mark("call-closed");
    drop(receiver);
    let call = ToolCall::new("call-closed", "bash", json!({"command": "true"}));

    assert_eq!(
        gate.request_permission(&call).await,
        ToolPermissionDecision::TransportFailed
    );
}

#[tokio::test]
async fn bounded_update_queue_overflows_closed_and_reserves_control_capacity() {
    let cancel = CancellationToken::new();
    let (queue, _receiver) = AcpOutputQueue::new(cancel.clone());
    let call = ToolCall::new("call-bounded", "read_file", json!({}));
    let notification = SessionNotification::new(
        AcpSessionId::new("sess-bounded"),
        interrupted_tool_update(&call),
    );
    for _ in 0..ACP_UPDATE_QUEUE_EVENTS {
        assert!(
            queue.try_publish_update(notification.clone()),
            "updates within the queue budget must be admitted"
        );
    }
    assert!(
        !queue.try_publish_update(notification),
        "the next update must exceed the bounded queue"
    );
    assert!(queue.overflowed());
    assert!(cancel.is_cancelled(), "overflow must cancel the prompt");

    let (acknowledge, _acknowledged) = oneshot::channel();
    let reserved = tokio::time::timeout(
        Duration::from_millis(100),
        queue.send_control(WriterMessage::Barrier(acknowledge)),
    )
    .await
    .expect("control capacity must remain available when updates are full");
    assert!(reserved, "a control message must fit in the reserved slots");
}
