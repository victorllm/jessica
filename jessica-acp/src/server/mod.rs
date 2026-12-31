//! Stable ACP v1 agent transport over stdio.
//!
//! The server implements `initialize`, `session/new`, `session/prompt`,
//! `session/cancel`, and `session/close`. When persistence is configured it
//! also implements `session/load`, `session/list`, `session/resume`, and
//! `session/delete`. A prompt is prepared synchronously (session lookup,
//! content validation, busy check), then model and tool work runs in a task
//! spawned on the connection so the SDK dispatch loop keeps receiving
//! messages. Cancellation is scoped to one session prompt; sessions run
//! concurrently and process shutdown or stdin EOF cancels every session
//! before a bounded drain.
//!
//! When `[acp].state_dir` and `[events].path` are both configured, each ACP
//! session is indexed on disk and every committed prompt turn is linked to its
//! event-store stream. `session/load` reconstructs the newest stable history
//! from those turns and replays it as `session/update` notifications before the
//! load response. `session/resume` restores the same context without replay.
//! `session/list` exposes only session id, cwd, and last-update time.
//! `session/delete` removes only the index; the event store stays append-only.
//! Without persistence, `loadSession` and all indexed lifecycle methods are
//! not advertised; `session/close` remains available because it only releases
//! live in-memory sessions.
//!
//! `session/new` starts stdio MCP servers supplied by the client. Their tools
//! are exposed as `mcp__<server>__<tool>` and pass through the same policy,
//! timeout, and result-size guards as native tools; they are not automatically
//! allowed by the default policy. MCP children are reclaimed on close, delete,
//! transport failure, and process shutdown. HTTP/SSE MCP servers and MCP
//! servers on `session/load` or `session/resume` remain unsupported and are
//! rejected with `-32602`.
//!
//! Sensitive native tools (`bash`, `exec`, `write_file`, `delegate_task`) ask through
//! `session/request_permission` before they run. The pending `tool_call` update
//! is queued first on the same FIFO writer, so the client always sees the call
//! it is being asked about. Only one-shot `allow_once`/`reject_once` options
//! are offered. An approval publishes `in_progress` with the same provider
//! `toolCallId` and then executes; rejection, cancellation, the fixed
//! five-minute answer deadline, and transport failures never execute the tool.
//! Only the top-level `delegate_task` call is asked about; child tools run
//! under that approval.
//!
//! Limits are copied from the `[acp]` section at startup. Session IDs remain
//! bounded by `max_sessions`, prompt text by `max_prompt_bytes`, and history by
//! its message and byte limits; trimming removes only the oldest complete user
//! turn. Optional session notices are emitted only when the client advertised
//! `clientCapabilities.session.notices`. Reloadable configuration is observed
//! by a watcher started beside the lazily assembled runtime, so the next prompt
//! uses the latest reloadable snapshot while startup-only sections keep their
//! original values.
//!
//! Stdout is reserved for newline-delimited JSON-RPC. This module never writes
//! to stdout itself, and the CLI installs no tracing subscriber, so ACP
//! diagnostics cannot corrupt the protocol stream. Errors and diagnostics are
//! content-free: they never include prompt text, tool arguments, environment
//! values, or credentials.

#![allow(deprecated)]
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    AgentCapabilities, CancelNotification, CloseSessionRequest, CloseSessionResponse,
    DeleteSessionRequest, DeleteSessionResponse, Implementation, InitializeRequest,
    InitializeResponse, ListSessionsRequest, ListSessionsResponse, LoadSessionRequest,
    LoadSessionResponse, McpCapabilities, McpServer, MessageId, NewSessionRequest,
    NewSessionResponse, Notice, NoticeSeverity, PermissionOption, PermissionOptionKind,
    PromptCapabilities, PromptRequest, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, ResumeSessionRequest, ResumeSessionResponse, SessionCapabilities,
    SessionCloseCapabilities, SessionDeleteCapabilities, SessionId as AcpSessionId, SessionInfo,
    SessionListCapabilities, SessionNotification, SessionResumeCapabilities, SessionUpdate,
    StopReason,
};
use agent_client_protocol::{
    Agent, Client, Error, ErrorCode, Stdio, is_connection_terminated, is_incoming_transport_closed,
};
use async_trait::async_trait;
use jessica_core::types::{AgentEvent, BudgetKind, Message, SessionEndReason, SessionId, ToolCall};
use jessica_engine::UpdateSink;
use jessica_tools::CommandRunner;
use serde_json::json;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::error::AcpError;
use crate::events::{
    AcpEventMapper, BudgetStopReason, InFlightTools, budget_stop_reason, history_updates,
    interrupted_tool_update,
};
use crate::options::AcpOptions;
use crate::session::{
    AcpSession, AcpSessionMetrics, AcpSessionRegistry, HistoryLimits, PromptGuard, SessionError,
    prompt_text,
};
use crate::store::{AcpLoadError, AcpPersistence, AcpSessionIndex};
use crate::terminal::{AcpTerminalCommandRunner, TerminalRegistry, UnavailableCommandRunner};
use jessica_app::approval::approval_request_input;
use jessica_app::governance::{ToolPermissionDecision, ToolPermissionGate};
use jessica_app::shutdown::ShutdownController;
use jessica_app::tools::CatalogCandidate;
use jessica_app::{
    AppCommandBackend, RuntimeAssembly, RuntimeManager, TurnOutcome, TurnRequest, TurnScope,
};
use jessica_mcp::{
    MAX_MCP_SERVERS_PER_SESSION, McpError, McpMetrics, McpSession, StdioServerConfig,
};
use jessica_observability::metrics::{Counter, Histogram, MetricsRegistry};

/// Maximum time spent waiting for active prompts to finish during shutdown.
const PROMPT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Time allowed for the transport to flush after prompts have drained.
const TRANSPORT_FLUSH_GRACE: Duration = Duration::from_millis(250);

/// Number of sessions returned by one `session/list` page.
const SESSION_LIST_PAGE_SIZE: usize = 100;

/// Prefix marking the versioned opaque `session/list` cursor.
const SESSION_LIST_CURSOR_PREFIX: &str = "acp-list-v1:";

/// Maximum accepted cursor length, well above any real cursor.
const SESSION_LIST_CURSOR_MAX_BYTES: usize = 512;

/// Bounded wait for a closed or deleted session's active prompt to stop.
const SESSION_CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Fixed time a client has to answer one `session/request_permission`.
///
/// The deadline is not configurable: an unanswered request must never leave a
/// prompt blocked indefinitely, and a timeout never authorizes the tool.
const TOOL_PERMISSION_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum number of session updates queued for one prompt.
const ACP_UPDATE_QUEUE_EVENTS: usize = 1024;

/// Maximum estimated serialized bytes of queued session updates.
const ACP_UPDATE_QUEUE_BYTES: usize = 4 * 1024 * 1024;

/// Extra queue slots reserved for permission requests and writer barriers.
const ACP_CONTROL_RESERVE_EVENTS: usize = 8;

/// Option id the client selects to approve one execution.
const PERMISSION_ALLOW_ONCE: &str = "allow_once";

/// Option id the client selects to reject one execution.
const PERMISSION_REJECT_ONCE: &str = "reject_once";

mod helpers;
mod output;
mod permission;
mod prompt;
#[cfg(test)]
mod tests;
mod transport;

pub(crate) use output::AcpOutputQueue;
pub use transport::run;

use helpers::*;
#[cfg(test)]
use output::QueuedWriterMessage;
use output::{
    AcpUpdateSink, AnnouncedToolCalls, PermissionReply, WriterMessage, run_update_writer,
    update_barrier,
};
use permission::*;
use prompt::*;

/// Metrics owned by one ACP service instance.
#[derive(Debug, Clone, Default)]
struct AcpMetrics {
    /// Prompt requests accepted for execution.
    prompts: Counter,
    /// Prompt requests that ended in a protocol failure.
    prompt_errors: Counter,
    /// End-to-end prompt execution duration.
    prompt_duration: Histogram,
    /// Session lifecycle metric handles.
    sessions: AcpSessionMetrics,
    /// Optional MCP metric handles.
    mcp: Option<McpMetrics>,
}

impl AcpMetrics {
    fn from_registry(registry: &MetricsRegistry) -> Self {
        Self {
            prompts: registry.counter("jessica_acp_prompts_total", &[]),
            prompt_errors: registry.counter("jessica_acp_prompt_errors_total", &[]),
            prompt_duration: registry.histogram("jessica_acp_prompt_duration_ms", &[]),
            sessions: AcpSessionMetrics::from_registry(registry),
            mcp: Some(McpMetrics::from_registry(registry)),
        }
    }
}

/// Runtime state shared by the ACP request handlers.
struct AcpService {
    /// Immutable startup ACP options and limits.
    options: Arc<AcpOptions>,
    /// Canonical startup workspace root.
    root: PathBuf,
    /// Process-level shutdown token source.
    shutdown: Arc<ShutdownController>,
    /// Optional durable ACP session index and event-store reader.
    persistence: Option<Arc<AcpPersistence>>,
    /// Live sessions and their bounded histories.
    registry: AcpSessionRegistry,
    /// Tracks prompt workers and rejects new prompts once shutdown begins.
    prompts: Arc<PromptTracker>,
    /// Whether the initialized client advertised `session.notices`.
    ///
    /// Defaults to false. A notice must never be sent unless this is set by a
    /// completed `initialize` request.
    client_notices: AtomicBool,
    /// Whether the initialized client advertised all `terminal/*` methods.
    ///
    /// Defaults to false. ACP terminal execution is never attempted unless
    /// this flag is set.
    client_terminal: AtomicBool,
    /// Cancelled when a protocol write fails because the client disconnected.
    transport_failure: CancellationToken,
    /// Lazily assembled provider/recorder/workspace runtime.
    runtime: Arc<RuntimeManager>,
    /// Runtime metric handles.
    metrics: AcpMetrics,
}

impl AcpService {
    /// Creates the service around a canonical startup root.
    fn new(
        options: Arc<AcpOptions>,
        runtime: Arc<RuntimeManager>,
        root: PathBuf,
        shutdown: Arc<ShutdownController>,
        persistence: Option<Arc<AcpPersistence>>,
    ) -> Self {
        let metrics = AcpMetrics::from_registry(&runtime.metrics_registry());
        let registry = AcpSessionRegistry::new_with_metrics(
            root.clone(),
            options.max_sessions,
            HistoryLimits {
                max_messages: options.max_history_messages,
                max_bytes: options.max_history_bytes,
            },
            shutdown.child_token(),
            Some(metrics.sessions.clone()),
        );
        Self {
            options,
            root,
            shutdown,
            persistence,
            registry,
            prompts: Arc::new(PromptTracker::new()),
            client_notices: AtomicBool::new(false),
            client_terminal: AtomicBool::new(false),
            transport_failure: CancellationToken::new(),
            runtime,
            metrics,
        }
    }

    /// Returns whether this service no longer accepts new sessions or prompts.
    fn is_closing(&self) -> bool {
        self.prompts.is_closing()
            || self.shutdown.is_shutting_down()
            || self.transport_failure.is_cancelled()
    }

    /// Stops accepting work and cancels every session lifetime token.
    ///
    /// This is idempotent and synchronous so it can be called from request
    /// handlers and the transport writer without awaiting.
    fn begin_shutdown(&self) {
        self.prompts.close();
        self.registry.cancel_all();
    }

    /// Records a broken transport, cancels work, and wakes the transport loop.
    fn fail_transport(&self) {
        self.begin_shutdown();
        self.transport_failure.cancel();
    }

    /// Cancels the active prompt of one session, ignoring unknown sessions.
    ///
    /// Returns whether an active prompt was cancelled. A notification for an
    /// unknown or idle session is a silent no-op, as ACP requires.
    fn cancel(&self, session_id: &AcpSessionId) -> bool {
        let Some(session) = self.registry.get(&session_id.to_string()) else {
            return false;
        };
        let cancelled = session.cancel_prompt();
        tracing::debug!(
            session_id = session.id(),
            cancelled,
            "acp session cancel requested"
        );
        cancelled
    }

    /// Waits until every prompt worker has released its activity guard.
    ///
    /// Returns `false` if the bound expires. A drain timeout only logs at the
    /// call site; it never extends the process lifetime without bound.
    async fn wait_for_prompts(&self, limit: Duration) -> bool {
        let mut active = self.prompts.changed.subscribe();
        if *active.borrow_and_update() == 0 {
            return true;
        }
        timeout(limit, async {
            loop {
                if *active.borrow_and_update() == 0 {
                    break;
                }
                if active.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .is_ok()
    }

    /// Drains already assembled skills, if a runtime exists.
    ///
    /// A runtime that was never assembled has no skill worker to drain. This
    /// avoids starting provider or memory initialization during shutdown.
    async fn drain_skills(&self) {
        self.runtime.shutdown().await;
    }

    /// Implements `initialize`.
    fn initialize(
        &self,
        request: &InitializeRequest,
        responder: agent_client_protocol::v1::Responder<InitializeResponse>,
    ) -> Result<(), Error> {
        if self.is_closing() {
            return responder.respond_with_error(shutting_down_error());
        }
        self.client_notices
            .store(client_supports_notices(request), Ordering::SeqCst);
        self.client_terminal
            .store(request.client_capabilities.terminal, Ordering::SeqCst);
        responder.respond(initialize_response(request, self.persistence.is_some()))
    }

    /// Returns whether the client advertised `session.notices`.
    fn client_supports_notices(&self) -> bool {
        self.client_notices.load(Ordering::SeqCst)
    }

    /// Returns whether the initialized client advertised `terminal`.
    fn client_supports_terminal(&self) -> bool {
        self.client_terminal.load(Ordering::SeqCst)
    }

    /// Returns the shared runtime, assembling it exactly once.
    async fn runtime(&self) -> Result<Arc<RuntimeAssembly>, jessica_app::RuntimeUnavailable> {
        self.runtime.runtime().await
    }

    /// Implements `session/new`.
    async fn new_session(
        &self,
        request: NewSessionRequest,
        connection: Option<ConnectionTo<Client>>,
    ) -> Result<NewSessionResponse, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let mcp_configs = stdio_mcp_configs(&request.mcp_servers).map_err(mcp_config_error)?;
        if !request.additional_directories.is_empty() {
            return Err(invalid_params(
                "additionalDirectories are not supported in this ACP version",
            ));
        }
        if request.system_prompt.is_some() {
            return Err(invalid_params(
                "systemPrompt is not supported in this ACP version",
            ));
        }

        let session = self
            .registry
            .create(request.cwd)
            .await
            .map_err(session_error)?;
        if self.client_supports_terminal()
            && let Some(connection) = connection
        {
            session.attach_terminals(TerminalRegistry::new(
                connection,
                AcpSessionId::new(session.id()),
                self.options.max_terminals_per_session,
            ));
        }
        if !mcp_configs.is_empty() {
            // Start MCP before returning session/new so the client never sees
            // a session whose declared servers failed silently. Any already
            // started child is reclaimed by McpSession::start; the session
            // itself is removed here before the error response.
            let mcp = match McpSession::start_with_metrics(
                mcp_configs,
                session.cwd(),
                self.metrics.mcp.clone(),
            )
            .await
            {
                Ok(mcp) => mcp,
                Err(error) => {
                    self.registry.remove(session.id());
                    tracing::warn!(
                        error = %error,
                        "acp MCP server startup failed"
                    );
                    return Err(mcp_start_error(error));
                }
            };
            session.attach_mcp(mcp);
        }
        if let Some(persistence) = &self.persistence
            && let Err(error) = persistence
                .create_session(session.id(), session.cwd())
                .await
        {
            self.registry.remove(session.id());
            tracing::warn!(
                error = %error,
                "acp session index creation failed"
            );
            return Err(internal_session_error());
        }
        tracing::debug!(session_id = session.id(), "acp session created");
        Ok(NewSessionResponse::new(session.id().to_owned()))
    }

    /// Implements `session/load`.
    ///
    /// The request cwd must resolve to the canonical cwd recorded when the
    /// session was created. Replay notifications are written before the load
    /// response, and the restored session is immediately usable for prompts.
    async fn load_session(
        &self,
        request: LoadSessionRequest,
        responder: agent_client_protocol::v1::Responder<LoadSessionResponse>,
        connection: ConnectionTo<Client>,
    ) -> Result<(), Error> {
        if self.is_closing() {
            return responder.respond_with_error(shutting_down_error());
        }
        let Some(persistence) = &self.persistence else {
            return responder.respond_with_error(persistence_required());
        };
        if let Err(error) = reject_unsupported_lifecycle_fields(
            !request.mcp_servers.is_empty(),
            !request.additional_directories.is_empty(),
            request.system_prompt.is_some(),
        ) {
            return responder.respond_with_error(error);
        }

        let session_id = request.session_id.to_string();
        if self.registry.get(&session_id).is_some() {
            return responder.respond_with_error(invalid_params("session is already loaded"));
        }

        let index = match self
            .resolve_persisted_session(persistence, &request.session_id, request.cwd)
            .await
        {
            Ok(index) => index,
            Err(error) => return responder.respond_with_error(error),
        };

        let history = match persistence.history_for(&index).await {
            Ok(history) => history,
            Err(AcpLoadError::NoRecoverableTurn { .. }) => {
                tracing::warn!("acp session has no recoverable turn");
                return responder.respond_with_error(internal_load_error());
            }
        };
        let replay_history = history.clone();
        let session = match self
            .registry
            .restore(session_id.clone(), index.cwd().to_path_buf(), history)
            .await
        {
            Ok(session) => session,
            Err(error) => return responder.respond_with_error(session_error(error)),
        };
        if self.client_supports_terminal() {
            session.attach_terminals(TerminalRegistry::new(
                connection.clone(),
                AcpSessionId::new(session.id()),
                self.options.max_terminals_per_session,
            ));
        }

        for update in history_updates(session.cwd(), &replay_history) {
            let notification =
                SessionNotification::new(AcpSessionId::new(session_id.clone()), update);
            if connection.send_notification(notification).is_err() {
                self.fail_transport();
                self.registry.remove(&session_id);
                return responder.respond_with_error(internal_load_error());
            }
        }
        if responder.respond(LoadSessionResponse::new()).is_err() {
            self.fail_transport();
            self.registry.remove(&session_id);
            return Ok(());
        }
        tracing::debug!(session_id = session.id(), "acp session loaded");
        Ok(())
    }

    /// Looks up a persisted session and verifies its canonical cwd.
    ///
    /// The request cwd must resolve to exactly the cwd recorded when the
    /// session was created. The caller receives the index whose cwd is already
    /// canonical, so it can restore the session without resolving it again.
    async fn resolve_persisted_session(
        &self,
        persistence: &AcpPersistence,
        session_id: &AcpSessionId,
        requested_cwd: PathBuf,
    ) -> Result<AcpSessionIndex, Error> {
        let session_id_string = session_id.to_string();
        let index = match persistence.lookup(&session_id_string).await {
            Ok(Some(index)) => index,
            Ok(None) => return Err(session_not_found(session_id)),
            Err(error) => {
                tracing::warn!(error = %error, "acp session index lookup failed");
                return Err(internal_load_error());
            }
        };
        let cwd = self
            .registry
            .validate_cwd(requested_cwd)
            .await
            .map_err(session_error)?;
        if cwd != index.cwd() {
            return Err(invalid_params("cwd does not match the persisted session"));
        }
        Ok(index)
    }

    /// Implements `session/list`.
    ///
    /// Results are filtered to the startup workspace root and optionally to
    /// one exact canonical cwd. Ordering is `updatedAt` descending with the
    /// session id ascending as a deterministic tie-break. Only session id,
    /// cwd, and `updatedAt` are exposed; titles and conversation content are
    /// never returned.
    async fn list_sessions(
        &self,
        request: ListSessionsRequest,
    ) -> Result<ListSessionsResponse, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let Some(persistence) = &self.persistence else {
            return Err(persistence_required());
        };
        let cwd_filter = match request.cwd {
            Some(cwd) => Some(
                self.registry
                    .validate_cwd(cwd)
                    .await
                    .map_err(session_error)?,
            ),
            None => None,
        };
        let cursor = match request.cursor.as_deref() {
            Some(value) => Some(decode_list_cursor(value)?),
            None => None,
        };

        let mut indexes = persistence.list().await.map_err(|error| {
            tracing::warn!(error = %error, "acp session index listing failed");
            internal_list_error()
        })?;
        indexes.retain(|index| {
            index.cwd().starts_with(&self.root)
                && cwd_filter.as_ref().is_none_or(|cwd| index.cwd() == cwd)
        });
        indexes.sort_by(|left, right| {
            right
                .updated_at()
                .cmp(&left.updated_at())
                .then_with(|| left.session_id().cmp(right.session_id()))
        });
        if let Some(cursor) = &cursor {
            indexes.retain(|index| cursor.is_before(index));
        }

        let page_len = indexes.len().min(SESSION_LIST_PAGE_SIZE);
        let sessions = indexes[..page_len]
            .iter()
            .map(|index| {
                let mut info = SessionInfo::new(
                    AcpSessionId::new(index.session_id().to_owned()),
                    index.cwd().to_path_buf(),
                );
                if let Some(updated_at) = format_rfc3339_millis(index.updated_at()) {
                    info = info.updated_at(updated_at);
                }
                info
            })
            .collect();
        let next_cursor = if indexes.len() > page_len {
            Some(encode_list_cursor(&indexes[page_len - 1]))
        } else {
            None
        };
        Ok(ListSessionsResponse::new(sessions).next_cursor(next_cursor))
    }

    /// Implements `session/delete`.
    ///
    /// Deleting removes the ACP index and cancels a live session, but never
    /// removes event-store rows. A repeated delete of an unknown session maps
    /// to the protocol's session-not-found error.
    async fn delete_session(
        &self,
        request: DeleteSessionRequest,
    ) -> Result<DeleteSessionResponse, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let Some(persistence) = &self.persistence else {
            return Err(persistence_required());
        };
        let session_id = request.session_id.to_string();
        let live = self.registry.get(&session_id);
        let was_live = live.is_some();
        let deleted = persistence.delete(&session_id).await.map_err(|error| {
            tracing::warn!(error = %error, "acp session index deletion failed");
            internal_delete_error()
        })?;
        if let Some(session) = live {
            self.registry.remove(&session_id);
            if !session.wait_idle(SESSION_CLOSE_DRAIN_TIMEOUT).await {
                tracing::warn!(
                    session_id = %session_id,
                    "acp deleted session drain timed out"
                );
            }
            session.shutdown_terminals().await;
        }
        if !deleted && !was_live {
            return Err(session_not_found(&request.session_id));
        }
        tracing::debug!(session_id = %session_id, "acp session deleted");
        Ok(DeleteSessionResponse::new())
    }

    /// Implements `session/resume`.
    ///
    /// Unlike `session/load`, resume restores conversation context without
    /// replaying it. Resuming an already live session with the same cwd is
    /// idempotent. The index is retained on disk.
    async fn resume_session(
        &self,
        request: ResumeSessionRequest,
        connection: ConnectionTo<Client>,
    ) -> Result<ResumeSessionResponse, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let Some(persistence) = &self.persistence else {
            return Err(persistence_required());
        };
        reject_unsupported_lifecycle_fields(
            !request.mcp_servers.is_empty(),
            !request.additional_directories.is_empty(),
            request.system_prompt.is_some(),
        )?;

        let session_id = request.session_id.to_string();
        if let Some(session) = self.registry.get(&session_id) {
            let cwd = self
                .registry
                .validate_cwd(request.cwd)
                .await
                .map_err(session_error)?;
            if session.cwd() != cwd {
                return Err(invalid_params("cwd does not match the persisted session"));
            }
            tracing::debug!(session_id = %session_id, "acp live session resumed");
            return Ok(ResumeSessionResponse::new());
        }

        let index = self
            .resolve_persisted_session(persistence, &request.session_id, request.cwd)
            .await?;
        let history = match persistence.history_for(&index).await {
            Ok(history) => history,
            Err(AcpLoadError::NoRecoverableTurn { .. }) => {
                tracing::warn!("acp session has no recoverable turn");
                return Err(internal_resume_error());
            }
        };
        let session = self
            .registry
            .restore(session_id.clone(), index.cwd().to_path_buf(), history)
            .await
            .map_err(session_error)?;
        if self.client_supports_terminal() {
            session.attach_terminals(TerminalRegistry::new(
                connection,
                AcpSessionId::new(session.id()),
                self.options.max_terminals_per_session,
            ));
        }
        tracing::debug!(session_id = session.id(), "acp session resumed");
        Ok(ResumeSessionResponse::new())
    }

    /// Implements `session/close`.
    ///
    /// Close always releases in-memory state and cancels active work. When
    /// persistence is configured, the index is deliberately retained so the
    /// client can load or resume the session later. Closing an indexed session
    /// that is not live is an idempotent success.
    async fn close_session(
        &self,
        request: CloseSessionRequest,
    ) -> Result<CloseSessionResponse, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let session_id = request.session_id.to_string();
        if let Some(session) = self.registry.get(&session_id) {
            self.registry.remove(&session_id);
            if !session.wait_idle(SESSION_CLOSE_DRAIN_TIMEOUT).await {
                tracing::warn!(
                    session_id = %session_id,
                    "acp closed session drain timed out"
                );
            }
            session.shutdown_terminals().await;
            tracing::debug!(session_id = %session_id, "acp session closed");
            return Ok(CloseSessionResponse::new());
        }
        if let Some(persistence) = &self.persistence {
            match persistence.exists(&session_id).await {
                Ok(true) => return Ok(CloseSessionResponse::new()),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(error = %error, "acp session existence check failed");
                    return Err(internal_close_error());
                }
            }
        }
        Err(session_not_found(&request.session_id))
    }

    /// Validates a prompt and acquires the session's single prompt lease.
    fn prepare_prompt(&self, request: &PromptRequest) -> Result<PreparedPrompt, Error> {
        if self.is_closing() {
            return Err(shutting_down_error());
        }
        let session = self
            .registry
            .get(&request.session_id.to_string())
            .ok_or_else(|| session_not_found(&request.session_id))?;
        let user_input = prompt_text(&request.prompt, self.options.max_prompt_bytes)
            .map_err(|error| invalid_params(error.to_string()))?;
        let activity = self.prompts.begin().ok_or_else(shutting_down_error)?;
        let (history, guard) = match session.begin_prompt() {
            Ok(started) => started,
            Err(_) => {
                return Err(invalid_params("session busy").data(json!({"reason": "session_busy"})));
            }
        };
        let turn_id = session.next_turn_id();
        let mcp_tools = session.mcp_tools();
        Ok(PreparedPrompt {
            session,
            history,
            user_input,
            turn_id,
            guard,
            activity,
            mcp_tools,
        })
    }

    /// Injects an already assembled runtime for unit tests.
    #[cfg(test)]
    fn with_runtime(
        options: Arc<AcpOptions>,
        root: PathBuf,
        shutdown: Arc<ShutdownController>,
        runtime: Arc<RuntimeManager>,
    ) -> Self {
        Self::new(options, runtime, root, shutdown, None)
    }
}
