use super::*;

/// Update sink that maps events and enqueues protocol notifications.
pub(super) struct AcpUpdateSink {
    /// ACP session id carried by every notification.
    pub(super) session_id: AcpSessionId,
    /// Per-prompt event mapper.
    pub(super) mapper: AcpEventMapper,
    /// Shared budget observations.
    pub(super) observations: Arc<PromptObservations>,
    /// Tool calls announced but not yet finished.
    pub(super) in_flight: Arc<InFlightTools>,
    /// Tool calls whose announcement update has been queued.
    pub(super) announced: Arc<AnnouncedToolCalls>,
    /// Bounded writer queue.
    pub(super) updates: AcpOutputQueue,
}

impl UpdateSink for AcpUpdateSink {
    fn publish(&self, event: &AgentEvent) {
        self.observations.observe(event);
        self.in_flight.observe(event);
        let Some(update) = self.mapper.map(event) else {
            return;
        };
        let notification = SessionNotification::new(self.session_id.clone(), update);
        let queued = self.updates.try_publish_update(notification);
        // Mark only after the queue received the update: a permission gate
        // waiting on this id may then enqueue its request behind it.
        if queued && let AgentEvent::ToolCallStarted { call } = event {
            self.announced.mark(&call.id);
        }
    }
}

/// Tool calls whose `tool_call` update is already in the writer queue.
///
/// The event pump publishes asynchronously while the agent loop continues into
/// tool execution, so a permission request could overtake the update that
/// announced its own call id. The gate waits here before enqueueing the
/// request. The writer queue is FIFO, so once the update is queued the request
/// cannot be written first.
#[derive(Default)]
pub(super) struct AnnouncedToolCalls {
    /// Provider ids whose announcement is queued.
    ids: Mutex<HashSet<String>>,
    /// Wakes gates waiting for an announcement.
    notify: Notify,
}

impl AnnouncedToolCalls {
    /// Records that `id`'s announcement update is queued.
    pub(super) fn mark(&self, id: &str) {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id.to_owned());
        self.notify.notify_waiters();
    }

    /// Waits until `id` is announced or `cancel` fires.
    ///
    /// Returns whether the announcement was observed. A `false` result means
    /// the prompt was cancelled first and no permission request may be sent.
    pub(super) async fn wait(&self, id: &str, cancel: &CancellationToken) -> bool {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before checking the set so a `mark` between the check
            // and the await cannot lose its wakeup.
            notified.as_mut().enable();
            if self
                .ids
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(id)
            {
                return true;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return false,
                () = &mut notified => {}
            }
        }
    }
}

/// Messages consumed by the dedicated protocol write task.
pub(crate) enum WriterMessage {
    /// One session update notification.
    Update(Box<SessionNotification>),
    /// One client permission request, answered through `reply`.
    Permission {
        /// Request sent as an agent-to-client JSON-RPC request.
        request: Box<RequestPermissionRequest>,
        /// Per-request cancellation from the permission gate.
        cancel: CancellationToken,
        /// Reply carrying the client's outcome or a failure.
        reply: oneshot::Sender<PermissionReply>,
    },
    /// Flush boundary; the bool reports whether every prior update was sent.
    Barrier(oneshot::Sender<bool>),
}

/// Bounded per-prompt output queue shared by updates and control messages.
#[derive(Clone)]
pub(crate) struct AcpOutputQueue {
    /// Bounded FIFO channel to the dedicated writer task.
    sender: mpsc::Sender<QueuedWriterMessage>,
    /// Shared admission state.
    state: Arc<AcpOutputState>,
}

/// Admission state for one prompt's bounded output queue.
pub(super) struct AcpOutputState {
    /// Limits concurrent queued update notifications.
    update_slots: Arc<Semaphore>,
    /// Estimated bytes currently queued by update notifications.
    used_bytes: AtomicUsize,
    /// Set when an update could not be admitted.
    overflowed: AtomicBool,
    /// Prompt cancellation token fired on overflow.
    cancel: CancellationToken,
}

/// One queued writer message plus its optional update reservation.
pub(crate) struct QueuedWriterMessage {
    /// Protocol writer command.
    pub(crate) message: WriterMessage,
    /// Reservation released after the writer processes this message.
    _update: Option<AcpUpdateReservation>,
}

/// RAII reservation for one queued update notification.
pub(super) struct AcpUpdateReservation {
    /// Update slot released on drop.
    _slot: OwnedSemaphorePermit,
    /// Shared queue state whose byte counter is decremented on drop.
    state: Arc<AcpOutputState>,
    /// Estimated bytes reserved by this notification.
    bytes: usize,
}

impl Drop for AcpUpdateReservation {
    fn drop(&mut self) {
        self.state
            .used_bytes
            .fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

impl AcpOutputQueue {
    /// Creates a bounded queue whose overflow cancels `cancel`.
    pub(super) fn new(cancel: CancellationToken) -> (Self, mpsc::Receiver<QueuedWriterMessage>) {
        let (sender, receiver) =
            mpsc::channel(ACP_UPDATE_QUEUE_EVENTS.saturating_add(ACP_CONTROL_RESERVE_EVENTS));
        let state = Arc::new(AcpOutputState {
            update_slots: Arc::new(Semaphore::new(ACP_UPDATE_QUEUE_EVENTS)),
            used_bytes: AtomicUsize::new(0),
            overflowed: AtomicBool::new(false),
            cancel,
        });
        (
            Self {
                sender,
                state: Arc::clone(&state),
            },
            receiver,
        )
    }

    /// Tries to admit one session update without blocking the event pump.
    ///
    /// On any budget/slot/channel overflow the queue records the loss, cancels
    /// the prompt, and returns `false`; the prompt worker fails closed without
    /// committing the truncated history.
    pub(crate) fn try_publish_update(&self, notification: SessionNotification) -> bool {
        let bytes = serde_json::to_vec(&notification)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX);
        let slot = match Arc::clone(&self.state.update_slots).try_acquire_owned() {
            Ok(slot) => slot,
            Err(_) => {
                self.mark_overflow();
                return false;
            }
        };
        let reserved =
            self.state
                .used_bytes
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                    let next = used.checked_add(bytes)?;
                    (next <= ACP_UPDATE_QUEUE_BYTES).then_some(next)
                });
        if reserved.is_err() {
            drop(slot);
            self.mark_overflow();
            return false;
        }
        let queued = QueuedWriterMessage {
            message: WriterMessage::Update(Box::new(notification)),
            _update: Some(AcpUpdateReservation {
                _slot: slot,
                state: Arc::clone(&self.state),
                bytes,
            }),
        };
        if self.sender.try_send(queued).is_err() {
            self.mark_overflow();
            return false;
        }
        true
    }

    /// Sends a control message, waiting for reserved channel capacity.
    pub(super) async fn send_control(&self, message: WriterMessage) -> bool {
        self.sender
            .send(QueuedWriterMessage {
                message,
                _update: None,
            })
            .await
            .is_ok()
    }

    /// Returns whether any update was rejected by the bounded queue.
    pub(super) fn overflowed(&self) -> bool {
        self.state.overflowed.load(Ordering::SeqCst)
    }

    /// Marks overflow once and cancels the prompt.
    fn mark_overflow(&self) {
        if !self.state.overflowed.swap(true, Ordering::SeqCst) {
            self.state.cancel.cancel();
        }
    }
}

/// Result of delivering one permission request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PermissionReply {
    /// The client answered with this outcome.
    Outcome(RequestPermissionOutcome),
    /// The request was cancelled before an answer arrived.
    Cancelled,
    /// The request could not be delivered or answered.
    Failed,
}

/// Writes queued session updates in order and acknowledges the barrier.
///
/// Permission requests share the same FIFO queue, so every update enqueued
/// before a request is written first. While a request is pending this task
/// waits for the client; cancellation drops the request, which sends
/// `$/cancel_request`, and the writer continues with later messages.
pub(super) async fn run_update_writer(
    connection: ConnectionTo<Client>,
    mut receiver: mpsc::Receiver<QueuedWriterMessage>,
    service: Arc<AcpService>,
) -> Result<(), Error> {
    let mut failed = false;
    while let Some(queued) = receiver.recv().await {
        let QueuedWriterMessage {
            message,
            _update: _reservation,
        } = queued;
        match message {
            WriterMessage::Update(notification) => {
                if !failed && connection.send_notification(*notification).is_err() {
                    failed = true;
                    // The client is gone. Stop every session instead of
                    // continuing tools whose output can never be delivered.
                    service.fail_transport();
                }
            }
            WriterMessage::Permission {
                request,
                cancel,
                reply,
            } => {
                if failed {
                    let _ = reply.send(PermissionReply::Failed);
                    continue;
                }
                if cancel.is_cancelled() {
                    let _ = reply.send(PermissionReply::Cancelled);
                    continue;
                }

                let sent = connection.send_request(*request);
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        // Dropping `sent` requests cancellation from the
                        // client with the same JSON-RPC id.
                        let _ = reply.send(PermissionReply::Cancelled);
                        continue;
                    }
                    result = sent.block_task() => result,
                };

                match result {
                    Ok(response) => {
                        let _ = reply.send(PermissionReply::Outcome(response.outcome));
                    }
                    Err(error) => {
                        // Local termination means every later write is
                        // meaningless too; a peer error response fails only
                        // this permission and leaves the transport usable.
                        if is_connection_terminated(&error) || is_incoming_transport_closed(&error)
                        {
                            failed = true;
                            service.fail_transport();
                        } else {
                            tracing::debug!(
                                code = %error.code,
                                "acp permission request received an error response"
                            );
                        }
                        let _ = reply.send(PermissionReply::Failed);
                    }
                }
            }
            WriterMessage::Barrier(acknowledge) => {
                let _ = acknowledge.send(!failed);
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Waits until the writer has attempted every previously queued update.
pub(super) async fn update_barrier(updates: &AcpOutputQueue) -> bool {
    let (acknowledge, acknowledged) = oneshot::channel();
    if !updates
        .send_control(WriterMessage::Barrier(acknowledge))
        .await
    {
        return false;
    }
    matches!(acknowledged.await, Ok(true))
}
