use super::*;

/// Permission gate backed by ACP `session/request_permission`.
pub(super) struct AcpPermissionGate {
    /// Session id carried by every request.
    pub(super) session_id: AcpSessionId,
    /// Mapper shared with the update sink so request and update fields agree.
    pub(super) mapper: AcpEventMapper,
    /// Session workspace root used for bounded write-file diff summaries.
    pub(super) root: PathBuf,
    /// Bounded writer queue shared with session updates.
    pub(super) updates: AcpOutputQueue,
    /// Prompt cancellation token.
    pub(super) cancel: CancellationToken,
    /// Fixed deadline for one client answer.
    pub(super) timeout: Duration,
    /// Announcements already queued for this prompt.
    pub(super) announced: Arc<AnnouncedToolCalls>,
}

#[async_trait]
impl ToolPermissionGate for AcpPermissionGate {
    async fn request_permission(&self, call: &ToolCall) -> ToolPermissionDecision {
        // The client must know the id before it can be asked about it. This
        // also guarantees the `tool_call` update precedes the request on the
        // same writer queue.
        if !self.announced.wait(&call.id, &self.cancel).await {
            return ToolPermissionDecision::Cancelled;
        }

        let raw_input = approval_request_input(&self.root, call).await;
        let request = RequestPermissionRequest::new(
            self.session_id.clone(),
            self.mapper.permission_request_update(call, raw_input),
            permission_options(),
        );
        // The child token lets the writer drop this one request (and send
        // `$/cancel_request`) without ending the writer task.
        let cancel = self.cancel.child_token();
        let (reply, response) = oneshot::channel();
        if !self
            .updates
            .send_control(WriterMessage::Permission {
                request: Box::new(request),
                cancel: cancel.clone(),
                reply,
            })
            .await
        {
            return ToolPermissionDecision::TransportFailed;
        }

        let outcome = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                cancel.cancel();
                return ToolPermissionDecision::Cancelled;
            }
            _ = tokio::time::sleep(self.timeout) => {
                cancel.cancel();
                return ToolPermissionDecision::TimedOut;
            }
            outcome = response => outcome,
        };

        let outcome = match outcome {
            // The writer task disappeared before answering.
            Err(_) => return ToolPermissionDecision::TransportFailed,
            Ok(PermissionReply::Cancelled) => {
                // The prompt was cancelled while the request was pending; the
                // ACP contract requires the turn to end cancelled.
                return ToolPermissionDecision::Cancelled;
            }
            Ok(PermissionReply::Failed) => return ToolPermissionDecision::TransportFailed,
            Ok(PermissionReply::Outcome(outcome)) => outcome,
        };

        match outcome {
            RequestPermissionOutcome::Cancelled => {
                // The client aborted the turn while answering. Ending the
                // prompt is the only way to honour that cancellation.
                self.cancel.cancel();
                ToolPermissionDecision::Cancelled
            }
            RequestPermissionOutcome::Selected(selected) => {
                match selected.option_id.0.as_ref() {
                    PERMISSION_ALLOW_ONCE => {
                        let update = self.mapper.permission_granted_update(call);
                        let notification = SessionNotification::new(
                            self.session_id.clone(),
                            SessionUpdate::ToolCallUpdate(update),
                        );
                        if !self.updates.try_publish_update(notification) {
                            return ToolPermissionDecision::TransportFailed;
                        }
                        ToolPermissionDecision::Allow
                    }
                    PERMISSION_REJECT_ONCE => ToolPermissionDecision::Reject,
                    _ => {
                        // Only the two offered ids are valid. Anything else is
                        // treated as a rejection so a malformed or unexpected
                        // answer can never authorize execution.
                        tracing::warn!("acp permission response selected an unknown option");
                        ToolPermissionDecision::Reject
                    }
                }
            }
            // `RequestPermissionOutcome` is non-exhaustive; an unknown future
            // outcome must fail closed.
            _ => {
                tracing::warn!("acp permission response used an unknown outcome");
                ToolPermissionDecision::Reject
            }
        }
    }
}

/// Options offered to the client for every permission request.
///
/// Only one-shot choices are offered: Jessica keeps no persistent approval
/// state across calls or turns.
pub(super) fn permission_options() -> Vec<PermissionOption> {
    vec![
        PermissionOption::new(
            PERMISSION_ALLOW_ONCE,
            "Allow this execution",
            PermissionOptionKind::AllowOnce,
        ),
        PermissionOption::new(
            PERMISSION_REJECT_ONCE,
            "Reject this execution",
            PermissionOptionKind::RejectOnce,
        ),
    ]
}
