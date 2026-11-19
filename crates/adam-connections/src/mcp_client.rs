//! The MCP connection client (`runtime/connections/mcp-client.ts`).
//!
//! Created lazily per-connection per-session. Connects with Streamable HTTP first and falls back
//! to the legacy HTTP+SSE transport for transport-compatibility failures, caches tool metadata
//! after the first listing, and translates a server rejection of the bearer (`401`) into
//! [`ConnectionAuthError::Required`] so callers re-enter the authorization flow.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionToolMetadata, HeadersDefinition, ToolFilter,
};
use adam_protocol::{JsonObject, JsonValue};
use rmcp::model::{CallToolRequestParams, CallToolResult, ProtocolVersion};
use rmcp::service::{ClientInitializeError, ClientLifecycleMode, ClientServiceExt, ServiceError};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransportConfig, StreamableHttpError,
};

use crate::client::{ConnectionClient, ConnectionToolError, ConnectionToolExecuteOptions};
use crate::errors::{
    ConnectionAuthorizationRequiredErrorOptions, connection_authorization_required,
};
use crate::mcp_call_context::CallContextTransport;
use crate::mcp_http_client::{CredentialHttpClient, McpHttpError};
use crate::mcp_sse_transport::{SseClientTransport, SseTransportError};
use crate::provided_arguments::{omit_provided_arguments_from_schema, resolve_provided_arguments};
use crate::resolve_authorization::resolve_connection_authorization;
use crate::resolved::ResolvedConnection;
use crate::scoped_authorization::{ScopedAuthorization, resolve_scoped_token};
use crate::session_context::connection_callback_context;

/// Cached tool metadata for one connection.
#[derive(Clone, Debug, Default)]
struct McpToolCache {
    metadata: Vec<ConnectionToolMetadata>,
}

/// The live MCP session, whichever transport carried it.
enum McpSession {
    Http(
        RunningService<RoleClient, ()>,
        McpServiceScope,
        Option<String>,
    ),
}

/// Both pointer identities are immutable for the lifetime of one native service.
struct McpServiceScope {
    context: Option<adam_context::SharedContext>,
    approval: Option<Arc<adam_context::approved_call::ApprovedCallBinding>>,
}
impl McpServiceScope {
    fn capture() -> Self {
        use adam_context::ContextReaderExt;
        let context = adam_context::current_context();
        let approval = context.as_ref().and_then(|context| {
            context
                .lock()
                .get(&adam_context::approved_call::APPROVED_CALL_BINDING_KEY)
                .cloned()
        });
        Self { context, approval }
    }
    fn matches_current(&self) -> bool {
        let current = Self::capture();
        let contexts = match (&self.context, &current.context) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        let approvals = match (&self.approval, &current.approval) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        contexts && approvals
    }
}

impl McpSession {
    fn service(&self) -> &RunningService<RoleClient, ()> {
        match self {
            McpSession::Http(service, _, _) => service,
        }
    }
}

/// Wraps one live MCP session for a single connection.
pub struct McpConnectionClient {
    connection: ResolvedConnection,
    operation: tokio::sync::Mutex<()>,
    client: reqwest::Client,
    session: tokio::sync::Mutex<Option<McpSession>>,
    tools: tokio::sync::Mutex<Option<McpToolCache>>,
    tool_bearer: Arc<parking_lot::Mutex<Option<String>>>,
    telemetry_context: Arc<parking_lot::Mutex<opentelemetry::Context>>,
    #[cfg(test)]
    get_retry_started: Option<Arc<crate::mcp_http_client::GetRetryObserver>>,
}

impl McpConnectionClient {
    pub fn new(connection: ResolvedConnection) -> Self {
        Self {
            connection,
            operation: tokio::sync::Mutex::new(()),
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("MCP HTTP client configuration is valid"),
            session: tokio::sync::Mutex::new(None),
            tools: tokio::sync::Mutex::new(None),
            tool_bearer: Arc::default(),
            telemetry_context: Arc::new(parking_lot::Mutex::new(
                crate::mcp_telemetry::current_context(),
            )),
            #[cfg(test)]
            get_retry_started: None,
        }
    }

    /// Connects to the MCP server, trying Streamable HTTP first and falling back to the legacy
    /// SSE transport for transport-compatibility failures. Concurrent callers share the same
    /// connection.
    async fn connect(&self) -> Result<(), ConnectionToolError> {
        let mut guard = self.session.lock().await;
        if let Some(McpSession::Http(_, previous, _)) = guard.as_ref()
            && previous.matches_current()
        {
            return Ok(());
        }
        // A connection may be retained by a caller beyond its provider scope. Never carry
        // one step's user credentials or authored callback context into the next step.
        if let Some(McpSession::Http(service, _, _)) = guard.take() {
            let _ = service.cancel().await;
        }
        *self.tools.lock().await = None;
        let headers = resolve_request_headers(&self.connection, true)
            .await
            .map_err(ConnectionToolError::Authorization)?;
        let session = self.create_session(headers).await?;
        *guard = Some(session);
        Ok(())
    }

    async fn create_session(
        &self,
        headers: BTreeMap<String, String>,
    ) -> Result<McpSession, ConnectionToolError> {
        let mut trace = crate::mcp_telemetry::Trace::new("connect");
        trace.attribute(
            "mcp.connection.name",
            self.connection.connection_name.clone(),
        );
        let result = trace
            .scope(async {
                let url = self.connection.url();
                let config = StreamableHttpClientTransportConfig::with_uri(url.clone());

                let lifecycle = self.lifecycle();
                let result = self.create_http_session(config).await;
                match result {
                    Ok(service) => Ok(McpSession::Http(service, McpServiceScope::capture(), None)),
                    Err(error) => {
                        if !is_mcp_http_fallback_retryable_error(error.as_ref()) {
                            // The session lock is held by `connect`, so classification must not tear the
                            // session down here: nothing was stored yet.
                            return Err(self.classify_without_teardown(error).await);
                        }
                        let transport = SseClientTransport::connect_with_connection(
                            self.client.clone(),
                            &url,
                            headers.clone(),
                            self.connection.clone(),
                        )
                        .await
                        .map_err(|error| ConnectionToolError::Other(Box::new(error)))?
                        .with_telemetry_context(self.telemetry_context.clone());
                        match ()
                            .serve_with_lifecycle(
                                CallContextTransport::new(
                                    transport,
                                    &self.connection.connection_name,
                                ),
                                lifecycle,
                            )
                            .await
                        {
                            Ok(service) => Ok(McpSession::Http(
                                service,
                                McpServiceScope::capture(),
                                bearer_from_headers(&headers),
                            )),
                            Err(error) => {
                                if is_mcp_auth_required_error(&error)
                                    && let Some(token) = bearer_from_headers(&headers)
                                {
                                    CredentialHttpClient::new(self.connection.clone())
                                        .invalidate(&token)
                                        .await;
                                }
                                Err(self.classify_without_teardown(Box::new(error)).await)
                            }
                        }
                    }
                }
            })
            .await;
        if let Err(error) = &result {
            trace.error(error);
        }
        trace.finish();
        result
    }

    /// HTTP discovery waits for the actual response. A slow HTTP server is not evidence of a
    /// legacy protocol (AI SDK #22042 / Eve #4334). Only a correlated legacy error permits an
    /// initialize fallback; transport, authorization and modern-rejection errors propagate.
    async fn create_http_session(
        &self,
        config: StreamableHttpClientTransportConfig,
    ) -> Result<RunningService<RoleClient, ()>, Box<ClientInitializeError>> {
        let lifecycle = if self.connection.protocol_version_discovery() == Some(false) {
            ClientLifecycleMode::Initialize
        } else {
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            }
        };
        let transport = StreamableHttpClientTransport::with_client(
            self.credential_http_client(),
            config.clone(),
        );
        match ()
            .serve_with_lifecycle(
                CallContextTransport::new(transport, &self.connection.connection_name),
                lifecycle,
            )
            .await
        {
            Err(error)
                if self.connection.protocol_version_discovery() != Some(false)
                    && legacy_discovery_error(&error) =>
            {
                // Discovery has no application side effects. Reopening HTTP for the legacy
                // handshake is safe; protocol fallback never repeats a tool call (the HTTP client separately handles an authenticated 401 once).
                let transport = StreamableHttpClientTransport::with_client(
                    self.credential_http_client(),
                    config,
                );
                ().serve_with_lifecycle(
                    CallContextTransport::new(transport, &self.connection.connection_name),
                    ClientLifecycleMode::Initialize,
                )
                .await
                .map_err(Box::new)
            }
            result => result.map_err(Box::new),
        }
    }

    fn credential_http_client(&self) -> CredentialHttpClient {
        let client = CredentialHttpClient::new(self.connection.clone())
            .with_tool_bearer(self.tool_bearer.clone())
            .with_telemetry_context(self.telemetry_context.clone());
        #[cfg(test)]
        let client = client.with_get_retry_observer(self.get_retry_started.clone());
        client
    }

    /// The startup handshake for this connection. With `protocol_version_discovery` unset or
    /// `true` the client probes `server/discover` at the modern protocol version and falls back
    /// to the `initialize` handshake only when the server identifies as legacy (a version
    /// rejection is surfaced, not retried); `false` starts at `initialize` directly.
    fn lifecycle(&self) -> ClientLifecycleMode {
        if self.connection.protocol_version_discovery() == Some(false) {
            return ClientLifecycleMode::Initialize;
        }
        ClientLifecycleMode::Auto {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            legacy_version: None,
        }
    }

    async fn ensure_tools(&self) -> Result<Vec<ConnectionToolMetadata>, ConnectionToolError> {
        self.connect().await?;
        if let Some(cache) = self.tools.lock().await.as_ref() {
            return Ok(cache.metadata.clone());
        }
        let metadata = self.fetch_tools().await?;
        *self.tools.lock().await = Some(McpToolCache {
            metadata: metadata.clone(),
        });
        Ok(metadata)
    }

    async fn fetch_tools(&self) -> Result<Vec<ConnectionToolMetadata>, ConnectionToolError> {
        self.connect().await?;
        let listed = {
            let guard = self.session.lock().await;
            let Some(session) = guard.as_ref() else {
                return Err(ConnectionToolError::Other("the MCP session closed".into()));
            };
            session.service().list_all_tools().await
        };
        let listed = match listed {
            Ok(listed) => listed,
            Err(error) => return Err(self.classify(Box::new(error)).await),
        };

        let filter = self.connection.tools().cloned();
        let provided = self.connection.provided_argument_names();
        Ok(listed
            .into_iter()
            .filter(|tool| passes_tool_filter(&tool.name, filter.as_ref()))
            .map(|tool| ConnectionToolMetadata {
                annotations: tool
                    .annotations
                    .as_ref()
                    .and_then(|annotations| serde_json::to_value(annotations).ok())
                    .and_then(|value| value.as_object().cloned()),
                description: tool
                    .description
                    .map(|text| text.to_string())
                    .unwrap_or_default(),
                input_schema: omit_provided_arguments_from_schema(&tool.input_schema, &provided),
                name: tool.name.to_string(),
                output_schema: tool
                    .output_schema
                    .as_ref()
                    .map(|schema| schema.as_ref().clone()),
            })
            .collect())
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        args: JsonValue,
        options: ConnectionToolExecuteOptions,
    ) -> Result<JsonValue, ConnectionToolError> {
        let metadata = self.ensure_tools().await?;
        if !metadata.iter().any(|tool| tool.name == tool_name) {
            return Err(ConnectionToolError::Other(
                format!(
                    "Tool \"{tool_name}\" not found in connection \"{}\".",
                    self.connection.connection_name
                )
                .into(),
            ));
        }

        let arguments =
            resolve_provided_arguments(&args, &options.call_id, &self.connection, tool_name)
                .await
                .map_err(crate::client::callback_error)?;

        *self.tool_bearer.lock() = None;
        let call = {
            let guard = self.session.lock().await;
            let Some(session) = guard.as_ref() else {
                return Err(ConnectionToolError::Other("the MCP session closed".into()));
            };
            session
                .service()
                .call_tool(
                    CallToolRequestParams::new(tool_name.to_string()).with_arguments(arguments),
                )
                .await
        };
        match call {
            Ok(result) => {
                let result = project_call_tool_result(result);
                if is_mcp_auth_challenge_result(&result) {
                    return Err(self.require_tool_authorization(tool_name).await);
                }
                Ok(result)
            }
            Err(error) => Err(self.classify(Box::new(error)).await),
        }
    }

    async fn require_tool_authorization(&self, tool_name: &str) -> ConnectionToolError {
        let rejected = self.tool_bearer.lock().take();
        let rejected = match rejected {
            Some(token) => Some(token),
            None => {
                let session = self.session.lock().await;
                session.as_ref().and_then(|session| match session {
                    McpSession::Http(_, _, legacy_bearer) => legacy_bearer.clone(),
                })
            }
        };
        if let Some(token) = rejected {
            CredentialHttpClient::new(self.connection.clone())
                .invalidate(&token)
                .await;
        }
        self.close_session().await;
        ConnectionToolError::Authorization(connection_authorization_required(
            &self.connection.connection_name,
            ConnectionAuthorizationRequiredErrorOptions {
                message: Some(format!(
                    "Connection \"{}\" requires authorization (the server asked for sign-in to call \"{tool_name}\").",
                    self.connection.connection_name
                )),
            },
        ))
    }

    /// Classifies a transport failure. A non-auth error is returned unchanged. Only a server
    /// rejection of the bearer (`401`) is translated: evict the stale cached token, tear down
    /// the connection so the retry reconnects with a fresh bearer, and report
    /// [`ConnectionAuthError::Required`] so the re-authorization flow takes over.
    async fn classify(
        &self,
        error: Box<dyn std::error::Error + Send + Sync>,
    ) -> ConnectionToolError {
        if let Some(authorization) = approved_callback_failure(error.as_ref()) {
            return ConnectionToolError::Authorization(authorization);
        }
        if !is_mcp_auth_required_error(error.as_ref()) {
            return ConnectionToolError::Other(error);
        }
        let rejected = {
            let guard = self.session.lock().await;
            guard.as_ref().and_then(|session| match session {
                McpSession::Http(_, _, bearer) => bearer.clone(),
            })
        };
        if let Some(token) = rejected {
            CredentialHttpClient::new(self.connection.clone())
                .invalidate(&token)
                .await;
        }
        self.close_session().await;
        self.classify_without_teardown(error).await
    }

    /// The classification half, without tearing the session down: used from the connect path,
    /// which already holds the session lock.
    async fn classify_without_teardown(
        &self,
        error: Box<dyn std::error::Error + Send + Sync>,
    ) -> ConnectionToolError {
        if let Some(authorization) = approved_callback_failure(error.as_ref()) {
            return ConnectionToolError::Authorization(authorization);
        }
        if !is_mcp_auth_required_error(error.as_ref()) {
            return ConnectionToolError::Other(error);
        }
        ConnectionToolError::Authorization(connection_authorization_required(
            &self.connection.connection_name,
            ConnectionAuthorizationRequiredErrorOptions {
                message: Some(format!(
                    "Connection \"{}\" requires authorization (the server rejected the token).",
                    self.connection.connection_name
                )),
            },
        ))
    }

    async fn close_session(&self) {
        *self.tool_bearer.lock() = None;
        let session = self.session.lock().await.take();
        if let Some(McpSession::Http(service, _, _)) = session {
            let _ = service.cancel().await;
        }
        *self.tools.lock().await = None;
    }
}

impl ConnectionClient for McpConnectionClient {
    fn get_tool_metadata(
        &self,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        Box::pin(async {
            let mut trace = crate::mcp_telemetry::Trace::new("tools/list");
            trace.attribute(
                "mcp.connection.name",
                self.connection.connection_name.clone(),
            );
            let queued = std::time::Instant::now();
            let _operation = self.operation.lock().await;
            trace.attribute(
                "mcp.queue.duration_ms",
                queued.elapsed().as_secs_f64() * 1000.0,
            );
            *self.telemetry_context.lock() = trace.context();
            trace.attribute("mcp.cache_hit", self.tools.lock().await.is_some());
            let result = trace.scope(self.ensure_tools()).await;
            if let Err(error) = &result {
                trace.error(error);
            }
            trace.finish();
            result
        })
    }

    fn execute_tool(
        &self,
        tool_name: &str,
        args: JsonValue,
        options: ConnectionToolExecuteOptions,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        let tool_name = tool_name.to_string();
        Box::pin(async move {
            let mut trace = crate::mcp_telemetry::Trace::new("tools/call");
            trace.attribute(
                "mcp.connection.name",
                self.connection.connection_name.clone(),
            );
            trace.attribute("mcp.tool.name", tool_name.clone());
            trace.attribute("gen_ai.tool.call.id", options.call_id.clone());
            let queued = std::time::Instant::now();
            let _operation = self.operation.lock().await;
            trace.attribute(
                "mcp.queue.duration_ms",
                queued.elapsed().as_secs_f64() * 1000.0,
            );
            *self.telemetry_context.lock() = trace.context();
            let result = trace.scope(self.call_tool(&tool_name, args, options)).await;
            match &result {
                Ok(value) => trace.result(value),
                Err(error) => trace.error(error),
            }
            trace.finish();
            result
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            let mut trace = crate::mcp_telemetry::Trace::new("session/close");
            trace.attribute(
                "mcp.connection.name",
                self.connection.connection_name.clone(),
            );
            let _operation = self.operation.lock().await;
            *self.telemetry_context.lock() = trace.context();
            trace.scope(self.close_session()).await;
            trace.finish();
        })
    }
}

/// Tool-result metadata convention for servers that permit public discovery and tools.
pub const MCP_WWW_AUTHENTICATE_META_KEY: &str = "mcp/www_authenticate";

pub fn is_mcp_auth_challenge_result(result: &JsonValue) -> bool {
    if result.get("isError").and_then(JsonValue::as_bool) != Some(true) {
        return false;
    }
    match result
        .get("_meta")
        .and_then(|meta| meta.get(MCP_WWW_AUTHENTICATE_META_KEY))
    {
        Some(JsonValue::String(challenge)) => !challenge.is_empty(),
        Some(JsonValue::Array(challenges)) => !challenges.is_empty(),
        _ => false,
    }
}

/// Preserves the full MCP client result for actions and channels. Model content conversion
/// is a separate replayable projection, so metadata and structured data remain available here.
pub fn project_call_tool_result(result: CallToolResult) -> JsonValue {
    // The MCP result schema defaults `isError` to `false`; rmcp omits an absent flag.
    let is_error = result.is_error.unwrap_or(false);
    let mut projected = serde_json::to_value(result).unwrap_or(JsonValue::Null);
    if let Some(object) = projected.as_object_mut() {
        object.entry("isError").or_insert(JsonValue::Bool(is_error));
    }
    projected
}

fn bearer_from_headers(headers: &BTreeMap<String, String>) -> Option<String> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .and_then(|(_, value)| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .map(str::to_owned)
}

fn legacy_discovery_error(error: &ClientInitializeError) -> bool {
    matches!(error, ClientInitializeError::JsonRpcError(data) if !matches!(data.code.0, -32022..=-32020))
}

/// Returns `true` when an error from the MCP transport indicates the bearer was rejected by the
/// remote server — an HTTP `401`. A `403` is an insufficient-scope problem and is intentionally
/// left to propagate, since re-running the same grant would not help.
pub fn is_mcp_auth_required_error(error: &(dyn std::error::Error + 'static)) -> bool {
    read_http_status(error) == Some(401)
}

/// Decides whether an error thrown while creating a Streamable-HTTP MCP client should trigger a
/// fallback attempt against the legacy SSE transport.
///
/// Per the MCP backwards-compatibility rules, clients fall back to SSE when the Streamable-HTTP
/// probe returns `400 Bad Request`, `404 Not Found` or `405 Method Not Allowed`. All other
/// failures propagate so the caller sees the real problem.
pub fn is_mcp_http_fallback_retryable_error(error: &(dyn std::error::Error + 'static)) -> bool {
    matches!(read_http_status(error), Some(400) | Some(404) | Some(405))
}

/// Walks an error chain for an HTTP status: a typed transport status first, then an
/// `HTTP <code>` fragment in any message.
pub fn read_http_status(error: &(dyn std::error::Error + 'static)) -> Option<u16> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(candidate) = current {
        if let Some(error) = candidate.downcast_ref::<SseTransportError>()
            && let Some(status) = error.status()
        {
            return Some(status);
        }
        if let Some(error) = candidate.downcast_ref::<reqwest::Error>()
            && let Some(status) = error.status()
        {
            return Some(status.as_u16());
        }
        if let Some(error) = candidate.downcast_ref::<reqwest_mcp::Error>()
            && let Some(status) = error.status()
        {
            return Some(status.as_u16());
        }
        if let Some(error) = candidate.downcast_ref::<StreamableHttpError<reqwest_mcp::Error>>()
            && let Some(status) = streamable_http_status(error)
        {
            return Some(status);
        }
        if let Some(StreamableHttpError::Client(inner)) =
            candidate.downcast_ref::<StreamableHttpError<McpHttpError>>()
            && let Some(status) = inner.status
        {
            return Some(status);
        }
        // rmcp's service and handshake errors hold the transport failure in a field that is not
        // exposed through `source()`, so step into it explicitly.
        if let Some(ServiceError::TransportSend(inner)) = candidate.downcast_ref::<ServiceError>()
            && let Some(status) = read_http_status(inner)
        {
            return Some(status);
        }
        if let Some(error) = candidate.downcast_ref::<ClientInitializeError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match error {
                ClientInitializeError::TransportError { error, .. } => Some(error),
                ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
                    Some(fallback.as_ref())
                }
                _ => None,
            };
            if let Some(status) = inner.and_then(read_http_status) {
                return Some(status);
            }
        }
        if let Some(status) = read_status_fragment(&candidate.to_string()) {
            return Some(status);
        }
        current = candidate.source();
    }
    None
}

fn streamable_http_status(error: &StreamableHttpError<reqwest_mcp::Error>) -> Option<u16> {
    match error {
        StreamableHttpError::AuthRequired(_) => Some(401),
        StreamableHttpError::InsufficientScope(_) => Some(403),
        StreamableHttpError::SessionExpired => Some(404),
        StreamableHttpError::Client(error) => error.status().map(|status| status.as_u16()),
        _ => None,
    }
}

/// `\bHTTP\s+(\d{3})\b`, plus reqwest's own `status code: <code>` phrasing.
fn read_status_fragment(message: &str) -> Option<u16> {
    let bytes = message.as_bytes();
    for (index, _) in message.match_indices("HTTP") {
        let rest = &message[index + 4..];
        let digits: String = rest
            .trim_start_matches(|character: char| character.is_whitespace())
            .chars()
            .take(3)
            .collect();
        let consumed = rest.len() - rest.trim_start().len();
        if consumed > 0
            && digits.len() == 3
            && digits.chars().all(|character| character.is_ascii_digit())
            && rest[consumed + 3..]
                .chars()
                .next()
                .is_none_or(|character| !character.is_ascii_alphanumeric())
        {
            return digits.parse().ok();
        }
    }
    let marker = "status code: ";
    if let Some(index) = message.find(marker) {
        let digits: String = message[index + marker.len()..]
            .chars()
            .take(3)
            .filter(char::is_ascii_digit)
            .collect();
        if digits.len() == 3 {
            return digits.parse().ok();
        }
    }
    let _ = bytes;
    None
}

/// Returns `true` when a tool name passes the configured filter.
pub fn passes_tool_filter(tool_name: &str, filter: Option<&ToolFilter>) -> bool {
    match filter {
        None => true,
        Some(filter) => filter.permits(tool_name),
    }
}

/// Reads only the current native requester scope. A present null/anonymous key must not
/// revive an older session projection; only an absent key may use that projection.
fn read_turn_principals() -> Option<adam_channel::forwarded_principal::ForwardedPrincipal> {
    use adam_context::ContextReaderExt;
    use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SESSION_KEY};
    let context = adam_context::current_context()?;
    let context = context.lock();
    let session = context.get(&SESSION_KEY).map(|session| &session.auth);
    let identified = |auth: Option<adam_protocol::SessionAuthContext>| {
        auth.filter(|auth| auth.principal_type != "anonymous")
    };
    let current = identified(if context.has(&AUTH_KEY) {
        context.get(&AUTH_KEY).cloned().flatten()
    } else {
        session.and_then(|session| session.current.clone())
    })?;
    let initiator = identified(if context.has(&INITIATOR_AUTH_KEY) {
        context.get(&INITIATOR_AUTH_KEY).cloned().flatten()
    } else {
        session.and_then(|session| session.initiator.clone())
    });
    Some(adam_channel::forwarded_principal::ForwardedPrincipal {
        initiator: initiator.filter(|initiator| initiator != &current),
        current,
    })
}

/// A generated assertion overwrites an authored copy only when forwarding is enabled and an
/// identified native caller exists. With no caller the established authored-header fallback stays.
pub(crate) fn apply_forwarded_principal_header(
    connection: &ResolvedConnection,
    headers: &mut BTreeMap<String, String>,
) -> Result<(), ConnectionAuthError> {
    if !connection.forward_principal() {
        return Ok(());
    }
    let Some(principal) = read_turn_principals() else {
        return Ok(());
    };
    let value = adam_channel::mcp_forwarded_principal::encode_forwarded_principal_header(
        &principal,
        &connection.connection_name,
    )
    .map_err(|error| ConnectionAuthError::Other(error.to_string()))?;
    let name = adam_channel::mcp_forwarded_principal::FORWARDED_PRINCIPAL_HEADER;
    headers.retain(|key, _| !key.eq_ignore_ascii_case(name));
    headers.insert(name.into(), value);
    Ok(())
}

/// Merges the resolved bearer and the authored `headers` into one flat map for the transport.
pub async fn resolve_headers(
    connection: &ResolvedConnection,
) -> Result<BTreeMap<String, String>, ConnectionAuthError> {
    resolve_request_headers(connection, false).await
}

pub(crate) async fn resolve_request_headers(
    connection: &ResolvedConnection,
    allow_anonymous: bool,
) -> Result<BTreeMap<String, String>, ConnectionAuthError> {
    resolve_request_headers_with_context(connection, allow_anonymous, connection_callback_context())
        .await
}

pub(crate) async fn resolve_request_headers_with_context(
    connection: &ResolvedConnection,
    allow_anonymous: bool,
    callback: Arc<dyn adam_definitions::context::SessionContext>,
) -> Result<BTreeMap<String, String>, ConnectionAuthError> {
    let mut merged = BTreeMap::new();
    let authorization = resolve_connection_authorization(connection, None).await?;
    if let Some(authorization) = &authorization {
        match resolve_token(connection, Arc::clone(authorization)).await {
            Ok(result) => {
                merged.insert("Authorization".into(), format!("Bearer {}", result.token));
            }
            Err(ConnectionAuthError::Required(_)) if allow_anonymous => {}
            Err(error) => return Err(error),
        }
    }

    if let Some(headers) = connection.headers() {
        let resolved = resolve_headers_definition(headers, callback).await?;
        for (key, value) in resolved {
            if authorization.is_some() && key.eq_ignore_ascii_case("authorization") {
                return Err(ConnectionAuthError::Other(format!(
                    "Connection \"{}\" headers must not include an \"Authorization\" key when \"authorization\" is also provided.",
                    connection.connection_name
                )));
            }
            merged.insert(key, value);
        }
    }

    Ok(merged)
}

/// Resolves a connection's bearer token via the shared scoped-token path, keyed by the resolved
/// connection instance.
async fn resolve_token(
    connection: &ResolvedConnection,
    authorization: Arc<dyn Authorization>,
) -> Result<adam_definitions::connection::TokenResult, ConnectionAuthError> {
    resolve_scoped_token(&ScopedAuthorization {
        bound_responder: None,
        principal_binding: Default::default(),
        instance_id: connection.instance_id.clone(),
        scope: connection.connection_name.clone(),
        authorization,
        connection: connection.authorization_context(),
    })
    .await
}

async fn resolve_headers_definition(
    headers: &HeadersDefinition,
    callback: Arc<dyn adam_definitions::context::SessionContext>,
) -> Result<BTreeMap<String, String>, ConnectionAuthError> {
    headers
        .resolve(callback)
        .await
        .map_err(|error| match error.downcast::<ConnectionAuthError>() {
            Ok(error) => *error,
            Err(error) => ConnectionAuthError::Other(error.to_string()),
        })
}

/// The JSON object form of an authored MCP tool's input schema.
pub fn tool_input_schema(schema: &JsonObject) -> JsonObject {
    schema.clone()
}

fn approved_callback_failure(
    error: &(dyn std::error::Error + 'static),
) -> Option<ConnectionAuthError> {
    let mut current = Some(error);
    while let Some(error) = current {
        // rmcp's wrappers do not consistently expose their native payload through Error::source.
        if let Some(ServiceError::TransportSend(transport)) = error.downcast_ref::<ServiceError>() {
            current = Some(transport);
            continue;
        }
        if let Some(StreamableHttpError::<McpHttpError>::Client(client)) =
            error.downcast_ref::<StreamableHttpError<McpHttpError>>()
        {
            current = Some(client);
            continue;
        }
        if let Some(SseTransportError::Authorization(authorization)) =
            error.downcast_ref::<SseTransportError>()
        {
            current = Some(authorization);
            continue;
        }
        if let Some(ConnectionAuthError::Failed(failure)) =
            error.downcast_ref::<ConnectionAuthError>()
            && matches!(
                failure.reason.as_deref(),
                Some("approver_authorization_required" | "approved_call_inactive")
            )
        {
            return Some(ConnectionAuthError::Failed(failure.clone()));
        }
        current = error.source();
    }
    None
}

#[cfg(test)]
#[path = "mcp_client_live_tests.rs"]
mod live_tests;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_context::{ContextContainer, share};
    use adam_definitions::connection::{
        ConnectionAuthDefinition, ConnectionDefinition, CredentialOwner, GetTokenFn, HeaderValue,
        McpClientConnectionDefinition, StaticAuthorization, TokenResult,
    };
    use serde_json::json;

    use super::*;

    fn get_token_fn(token: &'static str) -> GetTokenFn {
        Arc::new(move |_request| {
            Box::pin(async move {
                Ok(TokenResult {
                    token: token.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    fn provider(token: &'static str) -> ConnectionAuthDefinition {
        ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token: get_token_fn(token),
            evict: None,
        }))
    }

    fn connection(
        auth: Option<ConnectionAuthDefinition>,
        headers: Option<HeadersDefinition>,
        tools: Option<ToolFilter>,
    ) -> ResolvedConnection {
        ResolvedConnection::new(
            "linear",
            "Linear",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: "https://mcp.linear.app/mcp".into(),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "Linear".into(),
                auth,
                instance_key: None,
                approval: None,
                headers,
                tool_call: None,
                tools,
            })),
        )
    }

    // --- tool filters ---

    #[test]
    fn passes_every_tool_without_a_filter() {
        assert!(passes_tool_filter("anything", None));
    }

    #[test]
    fn honours_an_allow_filter() {
        let filter = ToolFilter::Allow(vec!["list_issues".into()]);
        assert!(passes_tool_filter("list_issues", Some(&filter)));
        assert!(!passes_tool_filter("delete_issue", Some(&filter)));
    }

    #[test]
    fn honours_a_block_filter() {
        let filter = ToolFilter::Block(vec!["delete_issue".into()]);
        assert!(passes_tool_filter("list_issues", Some(&filter)));
        assert!(!passes_tool_filter("delete_issue", Some(&filter)));
    }

    // --- error classification ---

    #[derive(Debug, thiserror::Error)]
    #[error("{message}")]
    struct Wrapped {
        message: String,
        #[source]
        source: Option<Box<Wrapped>>,
    }

    fn wrapped(message: &str, source: Option<Wrapped>) -> Wrapped {
        Wrapped {
            message: message.into(),
            source: source.map(Box::new),
        }
    }

    #[test]
    fn reads_a_status_from_a_typed_transport_error() {
        assert_eq!(read_http_status(&SseTransportError::Status(401)), Some(401));
    }

    #[test]
    fn reads_a_status_from_an_http_fragment_in_the_message() {
        assert_eq!(
            read_http_status(&wrapped("failed with HTTP 404", None)),
            Some(404)
        );
    }

    #[test]
    fn walks_the_cause_chain() {
        let error = wrapped("outer", Some(wrapped("inner: HTTP 405", None)));
        assert_eq!(read_http_status(&error), Some(405));
    }

    #[test]
    fn returns_none_without_a_status() {
        assert_eq!(read_http_status(&wrapped("network down", None)), None);
    }

    #[test]
    fn ignores_an_http_fragment_that_is_not_a_bare_status() {
        assert_eq!(
            read_http_status(&wrapped("HTTP 4040 is not a status", None)),
            None
        );
    }

    #[test]
    fn treats_401_as_authorization_required() {
        assert!(is_mcp_auth_required_error(&SseTransportError::Status(401)));
        assert!(!is_mcp_auth_required_error(&SseTransportError::Status(403)));
        assert!(!is_mcp_auth_required_error(&SseTransportError::Status(500)));
    }

    #[test]
    fn falls_back_to_sse_only_for_transport_compatibility_statuses() {
        for status in [400, 404, 405] {
            assert!(
                is_mcp_http_fallback_retryable_error(&SseTransportError::Status(status)),
                "{status}"
            );
        }
        for status in [401, 403, 500, 502] {
            assert!(
                !is_mcp_http_fallback_retryable_error(&SseTransportError::Status(status)),
                "{status}"
            );
        }
    }

    // --- header resolution ---

    #[tokio::test]
    async fn sends_the_resolved_token_as_a_bearer_header() {
        let headers = resolve_headers(&connection(Some(provider("secret")), None, None))
            .await
            .expect("headers");
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer secret")
        );
    }

    #[tokio::test]
    async fn merges_static_and_resolved_headers() {
        let definition = HeadersDefinition::Map(BTreeMap::from([
            ("X-Static".to_string(), HeaderValue::Static("v".into())),
            (
                "X-Dynamic".to_string(),
                HeaderValue::Resolver(Arc::new(|_ctx| Box::pin(async { Ok("d".to_string()) }))),
            ),
        ]));
        let headers = resolve_headers(&connection(None, Some(definition), None))
            .await
            .expect("headers");
        assert_eq!(headers.get("X-Static").map(String::as_str), Some("v"));
        assert_eq!(headers.get("X-Dynamic").map(String::as_str), Some("d"));
        assert!(!headers.contains_key("Authorization"));
    }

    #[tokio::test]
    async fn rejects_an_authorization_header_alongside_authorization() {
        let definition = HeadersDefinition::Map(BTreeMap::from([(
            "Authorization".to_string(),
            HeaderValue::Static("Bearer other".into()),
        )]));
        let error = resolve_headers(&connection(
            Some(provider("secret")),
            Some(definition),
            None,
        ))
        .await
        .expect_err("rejected");
        assert!(
            error.to_string().contains(
                "headers must not include an \"Authorization\" key when \"authorization\" is also provided"
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn caches_the_resolved_token_for_the_step() {
        let ctx = share(ContextContainer::new());
        let connection = connection(Some(provider("secret")), None, None);
        let first = adam_context::scoped(ctx.clone(), resolve_headers(&connection))
            .await
            .expect("headers");
        let second = adam_context::scoped(ctx.clone(), resolve_headers(&connection))
            .await
            .expect("headers");
        assert_eq!(first, second);
        let guard = ctx.lock();
        assert!(
            crate::authorization_tokens::read_cached_token(&guard, "linear", "app", 0).is_some()
        );
    }

    // --- tool call results ---

    #[test]
    fn retains_structured_data_in_the_full_client_result() {
        let mut result = CallToolResult::success(vec![]);
        result.structured_content = Some(json!({ "issues": [] }));
        result.is_error = None;
        assert_eq!(
            project_call_tool_result(result)["structuredContent"],
            json!({ "issues": [] })
        );
    }

    #[test]
    fn falls_back_to_the_content_envelope() {
        let mut result = CallToolResult::success(vec![]);
        result.is_error = Some(true);
        let projected = project_call_tool_result(result);
        assert_eq!(projected.get("isError"), Some(&json!(true)));
        assert!(projected.get("content").is_some());
    }

    // ---- eve `runtime/connections/mcp-client.test.ts`, 1:1 names ----

    // passesToolFilter

    #[test]
    fn passes_all_tools_when_filter_is_undefined() {
        assert!(passes_tool_filter("anything", None));
    }

    #[test]
    fn passes_tools_in_the_allow_list() {
        let filter = ToolFilter::Allow(vec!["a".into(), "b".into()]);
        assert!(passes_tool_filter("a", Some(&filter)));
        assert!(passes_tool_filter("b", Some(&filter)));
    }

    #[test]
    fn rejects_tools_not_in_the_allow_list() {
        let filter = ToolFilter::Allow(vec!["a".into()]);
        assert!(!passes_tool_filter("c", Some(&filter)));
    }

    #[test]
    fn rejects_all_tools_when_allow_list_is_empty() {
        let filter = ToolFilter::Allow(vec![]);
        assert!(!passes_tool_filter("a", Some(&filter)));
    }

    #[test]
    fn passes_tools_not_in_the_block_list() {
        let filter = ToolFilter::Block(vec!["x".into()]);
        assert!(passes_tool_filter("a", Some(&filter)));
    }

    #[test]
    fn rejects_tools_in_the_block_list() {
        let filter = ToolFilter::Block(vec!["x".into(), "y".into()]);
        assert!(!passes_tool_filter("x", Some(&filter)));
        assert!(!passes_tool_filter("y", Some(&filter)));
    }

    #[test]
    fn passes_all_tools_when_block_list_is_empty() {
        let filter = ToolFilter::Block(vec![]);
        assert!(passes_tool_filter("a", Some(&filter)));
    }

    // isMcpAuthRequiredError

    #[test]
    fn treats_a_401_invalid_token_as_authorization_required() {
        assert!(is_mcp_auth_required_error(&SseTransportError::Status(401)));
    }

    #[test]
    fn detects_a_401_from_the_message_when_no_status_field_is_present() {
        assert!(is_mcp_auth_required_error(&wrapped(
            "Streamable HTTP error: HTTP 401: invalid_token",
            None
        )));
    }

    #[test]
    fn detects_a_401_nested_on_the_cause_chain() {
        let error = wrapped("outer", Some(wrapped("HTTP 401 Unauthorized", None)));
        assert!(is_mcp_auth_required_error(&error));
    }

    #[test]
    fn does_not_treat_403_500_network_errors_as_authorization_required() {
        assert!(!is_mcp_auth_required_error(&SseTransportError::Status(403)));
        assert!(!is_mcp_auth_required_error(&SseTransportError::Status(500)));
        assert!(!is_mcp_auth_required_error(&wrapped("ECONNRESET", None)));
    }

    // resolveHeaders

    fn recording_provider(
        owner: CredentialOwner,
        requests: Arc<parking_lot::Mutex<Vec<adam_definitions::connection::TokenRequest>>>,
    ) -> ConnectionAuthDefinition {
        ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
            credential_owner: owner,
            display_name: None,
            connector: None,
            get_token: Arc::new(move |request| {
                requests.lock().push(request);
                Box::pin(async {
                    Ok(TokenResult {
                        token: "tok".into(),
                        expires_at: None,
                        provider_subject: None,
                    })
                })
            }),
            evict: None,
        }))
    }

    #[tokio::test]
    async fn produces_a_bearer_header_from_authorization() {
        let headers = resolve_headers(&connection(Some(provider("abc")), None, None))
            .await
            .unwrap();
        assert_eq!(
            headers,
            BTreeMap::from([("Authorization".to_string(), "Bearer abc".to_string())])
        );
    }

    #[tokio::test]
    async fn passes_principal_type_app_to_get_token_for_app_typed_connections() {
        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        resolve_headers(&connection(
            Some(recording_provider(CredentialOwner::App, requests.clone())),
            None,
            None,
        ))
        .await
        .unwrap();
        assert_eq!(
            requests.lock()[0].principal,
            adam_definitions::connection::ConnectionPrincipal::App
        );
    }

    #[tokio::test]
    async fn passes_connection_url_to_get_token_so_authorization_callbacks_can_read_the_mcp_url() {
        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        resolve_headers(&connection(
            Some(recording_provider(CredentialOwner::App, requests.clone())),
            None,
            None,
        ))
        .await
        .unwrap();
        assert_eq!(
            requests.lock()[0].connection.url,
            "https://mcp.linear.app/mcp"
        );
    }

    #[tokio::test]
    async fn propagates_errors_thrown_from_get_token() {
        let failing = ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token: Arc::new(|_request| {
                Box::pin(async { Err(ConnectionAuthError::Other("token fetch failed".into())) })
            }),
            evict: None,
        }));
        let error = resolve_headers(&connection(Some(failing), None, None))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("token fetch failed"), "{error}");
    }

    #[tokio::test]
    async fn resolves_static_headers() {
        let definition = HeadersDefinition::Map(BTreeMap::from([(
            "X-Custom".to_string(),
            HeaderValue::Static("value".into()),
        )]));
        let headers = resolve_headers(&connection(None, Some(definition), None))
            .await
            .unwrap();
        assert_eq!(
            headers,
            BTreeMap::from([("X-Custom".to_string(), "value".to_string())])
        );
    }

    #[tokio::test]
    async fn resolves_function_valued_headers() {
        let definition = HeadersDefinition::Map(BTreeMap::from([(
            "X-Dynamic".to_string(),
            HeaderValue::Resolver(Arc::new(|_ctx| {
                Box::pin(async { Ok("dynamic".to_string()) })
            })),
        )]));
        let headers = resolve_headers(&connection(None, Some(definition), None))
            .await
            .unwrap();
        assert_eq!(
            headers.get("X-Dynamic").map(String::as_str),
            Some("dynamic")
        );
    }

    #[tokio::test]
    async fn resolves_a_function_form_headers_definition() {
        let definition = HeadersDefinition::Resolver(Arc::new(|_ctx| {
            Box::pin(async { Ok(BTreeMap::from([("X-Whole".to_string(), "map".to_string())])) })
        }));
        let headers = resolve_headers(&connection(None, Some(definition), None))
            .await
            .unwrap();
        assert_eq!(
            headers,
            BTreeMap::from([("X-Whole".to_string(), "map".to_string())])
        );
    }

    #[tokio::test]
    async fn merges_authorization_and_headers() {
        let definition = HeadersDefinition::Map(BTreeMap::from([(
            "X-Custom".to_string(),
            HeaderValue::Static("value".into()),
        )]));
        let headers = resolve_headers(&connection(Some(provider("abc")), Some(definition), None))
            .await
            .unwrap();
        assert_eq!(
            headers,
            BTreeMap::from([
                ("Authorization".to_string(), "Bearer abc".to_string()),
                ("X-Custom".to_string(), "value".to_string()),
            ])
        );
    }

    #[tokio::test]
    async fn allows_authorization_in_headers_when_authorization_is_absent() {
        let definition = HeadersDefinition::Map(BTreeMap::from([(
            "Authorization".to_string(),
            HeaderValue::Static("Bearer manual".into()),
        )]));
        let headers = resolve_headers(&connection(None, Some(definition), None))
            .await
            .unwrap();
        assert_eq!(
            headers.get("Authorization").map(String::as_str),
            Some("Bearer manual")
        );
    }

    #[tokio::test]
    async fn returns_empty_object_when_neither_authorization_nor_headers() {
        let headers = resolve_headers(&connection(None, None, None))
            .await
            .unwrap();
        assert!(headers.is_empty());
    }
}
