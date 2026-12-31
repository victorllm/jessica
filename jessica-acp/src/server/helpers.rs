use super::*;

/// Position of the last session returned by one `session/list` page.
#[derive(Debug)]
pub(super) struct SessionListCursor {
    /// Update time of the last returned session.
    pub(super) updated_at: u64,
    /// Session id of the last returned session.
    pub(super) session_id: String,
}

impl SessionListCursor {
    /// Returns whether `index` sorts strictly after this cursor.
    pub(super) fn is_before(&self, index: &AcpSessionIndex) -> bool {
        index.updated_at() < self.updated_at
            || (index.updated_at() == self.updated_at
                && index.session_id() > self.session_id.as_str())
    }
}

/// Encodes the opaque cursor for the last session on a page.
pub(super) fn encode_list_cursor(index: &AcpSessionIndex) -> String {
    format!(
        "{SESSION_LIST_CURSOR_PREFIX}{}:{}",
        index.updated_at(),
        index.session_id()
    )
}

/// Decodes and validates an opaque `session/list` cursor.
pub(super) fn decode_list_cursor(value: &str) -> Result<SessionListCursor, Error> {
    if value.len() > SESSION_LIST_CURSOR_MAX_BYTES {
        return Err(invalid_params("cursor is invalid"));
    }
    let rest = value
        .strip_prefix(SESSION_LIST_CURSOR_PREFIX)
        .ok_or_else(|| invalid_params("cursor is invalid"))?;
    let (updated_at, session_id) = rest
        .split_once(':')
        .ok_or_else(|| invalid_params("cursor is invalid"))?;
    if session_id.is_empty() {
        return Err(invalid_params("cursor is invalid"));
    }
    let updated_at = updated_at
        .parse::<u64>()
        .map_err(|_| invalid_params("cursor is invalid"))?;
    Ok(SessionListCursor {
        updated_at,
        session_id: session_id.to_owned(),
    })
}

/// Formats Unix milliseconds as a UTC RFC 3339 timestamp.
///
/// The ACP schema describes `updatedAt` as ISO 8601. Jessica does not depend
/// on a date-formatting crate, so this implements the civil-date conversion
/// directly. Out-of-range years are omitted instead of returning an invalid
/// timestamp; current wall-clock times always fit.
pub(crate) fn format_rfc3339_millis(millis: u64) -> Option<String> {
    let seconds = i64::try_from(millis / 1_000).ok()?;
    let milliseconds = millis % 1_000;
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    if !(0..=9_999).contains(&year) {
        return None;
    }
    Some(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milliseconds:03}Z"
    ))
}

/// Converts days since the Unix epoch to a civil Gregorian date.
///
/// This is Howard Hinnant's `civil_from_days` algorithm, which is valid for
/// the full range needed by RFC 3339 formatting.
pub(super) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

/// Converts ACP MCP server declarations to validated stdio configurations.
///
/// Only `session/new` calls this. HTTP and SSE transports are rejected; the
/// remaining name, command, duplicate, and tool-shape validation happens in
/// [`McpSession::start`] before any child process is spawned.
pub(super) fn stdio_mcp_configs(servers: &[McpServer]) -> Result<Vec<StdioServerConfig>, McpError> {
    if servers.len() > MAX_MCP_SERVERS_PER_SESSION {
        return Err(McpError::TooManyServers {
            max: MAX_MCP_SERVERS_PER_SESSION,
        });
    }
    let mut configs = Vec::with_capacity(servers.len());
    for server in servers {
        match server {
            McpServer::Stdio(server) => configs.push(StdioServerConfig {
                name: server.name.clone(),
                command: server.command.clone(),
                args: server.args.clone(),
                env: server
                    .env
                    .iter()
                    .map(|variable| (variable.name.clone(), variable.value.clone()))
                    .collect(),
            }),
            McpServer::Http(_) => {
                return Err(McpError::UnsupportedTransport { transport: "http" });
            }
            McpServer::Sse(_) => {
                return Err(McpError::UnsupportedTransport { transport: "sse" });
            }
            _ => {
                return Err(McpError::UnsupportedTransport {
                    transport: "unknown",
                });
            }
        }
    }
    Ok(configs)
}

/// Maps MCP configuration errors to invalid params.
///
/// These errors are all caused by the client's `mcpServers` declaration and
/// occur before any process is started.
pub(super) fn mcp_config_error(error: McpError) -> Error {
    invalid_params(error.to_string())
}

/// Maps MCP startup failures to a stable JSON-RPC error.
///
/// Configuration and discovery-shape failures use `-32602`; process startup,
/// protocol, timeout, and JSON-RPC failures use a content-free `-32603`.
pub(super) fn mcp_start_error(error: McpError) -> Error {
    match error {
        McpError::TooManyServers { .. }
        | McpError::EmptyServerName
        | McpError::DuplicateServerName { .. }
        | McpError::InvalidCommand { .. }
        | McpError::TooManyTools { .. }
        | McpError::ToolNameCollision { .. }
        | McpError::InvalidTool { .. } => invalid_params(error.to_string()),
        McpError::UnsupportedTransport { .. }
        | McpError::Spawn { .. }
        | McpError::Protocol { .. }
        | McpError::Timeout { .. }
        | McpError::Rpc { .. }
        | McpError::Closed { .. } => Error::new(
            ErrorCode::INTERNAL_ERROR,
            "MCP server initialization failed",
        )
        .data(json!({"reason": "mcp_server_startup_failed"})),
    }
}

/// Rejects session lifecycle fields Jessica does not support.
///
/// `session/load` and `session/resume` share these fields. MCP servers are
/// only started by `session/new`; load and resume still reject them, as do
/// additional roots and custom prompts.
pub(super) fn reject_unsupported_lifecycle_fields(
    has_mcp_servers: bool,
    has_additional_directories: bool,
    has_system_prompt: bool,
) -> Result<(), Error> {
    if has_mcp_servers {
        return Err(invalid_params(
            "mcpServers are only supported on session/new",
        ));
    }
    if has_additional_directories {
        return Err(invalid_params(
            "additionalDirectories are not supported in this ACP version",
        ));
    }
    if has_system_prompt {
        return Err(invalid_params(
            "systemPrompt is not supported in this ACP version",
        ));
    }
    Ok(())
}

/// Builds the `initialize` response for one client request.
///
/// Jessica supports only stable ACP v1. A client that requests a different
/// version receives v1, as the v1 schema requires when the requested version
/// is unsupported; the client decides whether to disconnect. Indexed session
/// lifecycle methods are advertised only when a persistence index and event
/// store were opened at startup. `session/close` is always advertised because
/// it only releases live in-memory state and needs no index. Every other
/// optional capability stays explicitly disabled so clients never probe
/// unsupported content types, HTTP/SSE MCP transports, or lifecycle methods.
/// Stdio MCP has no capability flag in ACP v1 and is accepted by `session/new`.
/// Baseline text and resource-link prompts are always supported.
pub(super) fn initialize_response(
    request: &InitializeRequest,
    persistence: bool,
) -> InitializeResponse {
    tracing::debug!(
        requested_protocol_version = request.protocol_version.as_u16(),
        supported_protocol_version = ProtocolVersion::V1.as_u16(),
        persistence,
        "acp initialize"
    );

    let mut session_capabilities =
        SessionCapabilities::new().close(SessionCloseCapabilities::new());
    if persistence {
        session_capabilities = session_capabilities
            .list(SessionListCapabilities::new())
            .delete(SessionDeleteCapabilities::new())
            .resume(SessionResumeCapabilities::new());
    }

    InitializeResponse::new(ProtocolVersion::V1)
        .agent_capabilities(
            AgentCapabilities::new()
                .load_session(persistence)
                .prompt_capabilities(
                    PromptCapabilities::new()
                        .image(false)
                        .audio(false)
                        .embedded_context(false),
                )
                .mcp_capabilities(McpCapabilities::new().http(false).sse(false))
                .session_capabilities(session_capabilities),
        )
        .auth_methods(Vec::new())
        .agent_info(Implementation::new("jessica", env!("CARGO_PKG_VERSION")))
}

/// Builds an invalid-params error with a stable, content-free message.
pub(super) fn invalid_params(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::INVALID_PARAMS, message)
}

/// Maps session creation failures to JSON-RPC errors.
pub(super) fn session_error(error: SessionError) -> Error {
    match &error {
        SessionError::LimitReached { max_sessions } => invalid_params("session limit reached")
            .data(json!({
                "reason": "session_limit_reached",
                "maxSessions": max_sessions,
            })),
        _ => invalid_params(error.to_string()),
    }
}

/// Builds the protocol-specific resource-not-found error.
pub(super) fn session_not_found(session_id: &AcpSessionId) -> Error {
    agent_client_protocol::v1::schema::Error::session_not_found(session_id.clone()).into()
}

/// Generic internal error that cannot leak provider or prompt details.
pub(super) fn internal_prompt_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "prompt failed")
}

/// Generic internal error for a session that could not be indexed.
pub(super) fn internal_session_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session creation failed")
}

/// Generic internal error for an unreadable or unrecoverable session.
pub(super) fn internal_load_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session load failed")
}

/// Generic internal error for an unlistable session index.
pub(super) fn internal_list_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session list failed")
}

/// Generic internal error for an undeletable session index.
pub(super) fn internal_delete_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session delete failed")
}

/// Generic internal error for an unrestorable session.
pub(super) fn internal_resume_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session resume failed")
}

/// Generic internal error for an unreadable close target.
pub(super) fn internal_close_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "session close failed")
}

/// Method-not-found error when an indexed method has no persistence.
pub(super) fn persistence_required() -> Error {
    Error::method_not_found()
}

/// Error returned once shutdown has stopped accepting new work.
pub(super) fn shutting_down_error() -> Error {
    Error::new(ErrorCode::INTERNAL_ERROR, "agent is shutting down")
}
