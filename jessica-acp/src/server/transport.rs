use super::*;

/// Serves stable ACP v1 over stdin/stdout until EOF or shutdown.
///
/// A clean stdin EOF is a successful termination. On SIGINT or SIGTERM the
/// caller's [`ShutdownController`] is cancelled, every session lifetime token
/// is cancelled, active prompts are drained with a bound, skills are drained,
/// and queued responses get a short flush window. A drain timeout only logs a
/// warning; the process never waits forever for a stuck prompt.
pub async fn run(
    options: AcpOptions,
    runtime: Arc<RuntimeManager>,
    root: PathBuf,
    shutdown: Arc<ShutdownController>,
) -> Result<(), AcpError> {
    let root = canonical_startup_root(root).await?;
    let options = Arc::new(options);
    let persistence = AcpPersistence::open(&options, &root).await?.map(Arc::new);
    let service = Arc::new(AcpService::new(
        options,
        runtime,
        root,
        Arc::clone(&shutdown),
        persistence,
    ));

    let initialize_service = Arc::clone(&service);
    let new_session_service = Arc::clone(&service);
    let load_session_service = Arc::clone(&service);
    let list_sessions_service = Arc::clone(&service);
    let delete_session_service = Arc::clone(&service);
    let resume_session_service = Arc::clone(&service);
    let close_session_service = Arc::clone(&service);
    let prompt_service = Arc::clone(&service);
    let cancel_service = Arc::clone(&service);
    let connection = Agent
        .v1()
        .name("jessica")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _connection| {
                initialize_service.initialize(&request, responder)
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: NewSessionRequest, responder, connection| match new_session_service
                .new_session(request, Some(connection))
                .await
            {
                Ok(response) => responder.respond(response),
                Err(error) => responder.respond_with_error(error),
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: LoadSessionRequest, responder, connection| {
                load_session_service
                    .load_session(request, responder, connection)
                    .await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ListSessionsRequest, responder, _connection| {
                match list_sessions_service.list_sessions(request).await {
                    Ok(response) => responder.respond(response),
                    Err(error) => responder.respond_with_error(error),
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: DeleteSessionRequest, responder, _connection| {
                match delete_session_service.delete_session(request).await {
                    Ok(response) => responder.respond(response),
                    Err(error) => responder.respond_with_error(error),
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: ResumeSessionRequest, responder, connection| {
                match resume_session_service
                    .resume_session(request, connection)
                    .await
                {
                    Ok(response) => responder.respond(response),
                    Err(error) => responder.respond_with_error(error),
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: CloseSessionRequest, responder, _connection| {
                match close_session_service.close_session(request).await {
                    Ok(response) => responder.respond(response),
                    Err(error) => responder.respond_with_error(error),
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |request: PromptRequest, responder, connection| {
                handle_prompt(Arc::clone(&prompt_service), request, responder, connection).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |notification: CancelNotification, _connection| {
                cancel_service.cancel(&notification.session_id);
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_to(Stdio::new());
    tokio::pin!(connection);
    let transport_failed = service.transport_failure.clone();

    let mut connection_result = None;
    tokio::select! {
        // A signal that is already recorded takes precedence when the client
        // closes stdin at the same time: the signal determines the exit code.
        biased;
        _ = shutdown.cancelled() => {}
        _ = transport_failed.cancelled() => {}
        result = &mut connection => connection_result = Some(result),
    }

    service.begin_shutdown();
    match connection_result {
        Some(_) => {
            // The transport is gone and the SDK has cancelled its spawned
            // tasks. Wait briefly for their guards, then drain skills.
            if !service.wait_for_prompts(PROMPT_DRAIN_TIMEOUT).await {
                tracing::warn!("acp prompt drain timed out after transport close");
            }
        }
        None => {
            // Keep driving the connection while prompt workers observe their
            // cancellation and enqueue final updates and responses.
            let drained = service.wait_for_prompts(PROMPT_DRAIN_TIMEOUT);
            tokio::pin!(drained);
            tokio::select! {
                _ = &mut drained => {}
                result = &mut connection => connection_result = Some(result),
            }
            if connection_result.is_none() {
                if let Ok(result) = timeout(TRANSPORT_FLUSH_GRACE, &mut connection).await {
                    connection_result = Some(result);
                }
            } else if !service.wait_for_prompts(PROMPT_DRAIN_TIMEOUT).await {
                tracing::warn!("acp prompt drain timed out after transport close");
            }
        }
    }
    service.drain_skills().await;
    match connection_result {
        Some(result) => result.map_err(AcpError::Transport),
        None => Ok(()),
    }
}

/// Canonicalizes the startup root once so session cwd containment is reliable.
async fn canonical_startup_root(root: PathBuf) -> Result<PathBuf, AcpError> {
    let requested = root.display().to_string();
    tokio::task::spawn_blocking(move || std::fs::canonicalize(root))
        .await
        .map_err(AcpError::CanonicalizeRootTask)?
        .map_err(|source| AcpError::CanonicalizeRoot {
            path: requested,
            source,
        })
}
