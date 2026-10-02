//! A generic, stateless MCP Streamable-HTTP server over arbitrary tools
//! (`internal/mcp/streamable-http-server.ts`: `createMcpStreamableHttpServer`, `defineMcpTool`,
//! `McpToolOperationError`, `callTool`).
//!
//! eve wraps the official TypeScript SDK's `createMcpHandler` in its dual-era mode: MCP
//! 2026-07-28 clients send a per-request envelope (`params._meta` carrying the protocol
//! version, client info and client capabilities, plus the `MCP-Protocol-Version` header), and
//! older clients fall back to the SDK's stateless 2025 Streamable HTTP handling. adam has no SDK
//! underneath, so this module implements the SDK validation rungs eve relies on directly, in the
//! same order eve observes them:
//!
//! 1. authenticate (a [`ChannelResponse`] short-circuits every method);
//! 2. non-POST: GET and DELETE (2025 session operations) are 405 `Method not allowed.`, as the
//!    SDK's `legacy: 'stateless'` fallback answers them: a stateless server never opens a
//!    process-local SSE session, so there is no session for DELETE to terminate;
//! 3. the POST body is bounded ([`MCP_REQUEST_BODY_MAX_BYTES`], declared `content-length` first)
//!    and parsed (`-32700`);
//! 4. media types: `Accept` must name `application/json` and `text/event-stream` (406),
//!    `Content-Type` must be `application/json` (415);
//! 5. envelope: a JSON-RPC object with a string `method` (`-32600`); a modern `_meta` protocol
//!    version must be supported (`-32022`) and carry client info and capabilities (`-32602`);
//! 6. eve's own preflight: a modern envelope without the `MCP-Protocol-Version` header, or with
//!    a different one, is a `-32020` HeaderMismatch;
//! 7. dispatch: `initialize`, `server/discover`, `ping`, `tools/list`, `tools/call`;
//!    notifications are acknowledged with an empty 202; anything else is `-32601`.
//!
//! Response framing follows the SDK's two eras. A modern (2026-07-28) request is answered with a
//! single JSON body (the per-request transport's `auto` mode, which only upgrades to SSE when a
//! handler emits a related message first; adam's tools never do). A request-bearing 2025-era
//! POST is answered over SSE, as the stateless `WebStandardStreamableHTTPServerTransport` does
//! with its default `enableJsonResponse: false`: a `200 text/event-stream` whose body is one
//! `event: message` frame carrying the JSON-RPC response, preceded by `: keepalive` comment
//! frames every [`MCP_SSE_KEEP_ALIVE`] while the call is pending, and closed once the response is
//! written. Validation-rung rejections keep their JSON status in both eras. No response carries
//! an `mcp-session-id`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use futures::future::BoxFuture;
use http::{Method, StatusCode};
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use serde_json::{Map as JsonObject, Value as JsonValue, json};

use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome};
use adam_definitions::CancelToken;
use adam_protocol::SessionAuthContext;

/// The per-request-envelope MCP revision (`MCP_PROTOCOL_VERSION`).
pub const MCP_PROTOCOL_VERSION: &str = "2026-07-28";
/// The connection-oriented revision older clients negotiate through `initialize`
/// (`MCP_LEGACY_PROTOCOL_VERSION`).
pub const MCP_LEGACY_PROTOCOL_VERSION: &str = "2025-11-25";
/// Upper bound for any MCP POST body. Tool arguments are small JSON; the largest legitimate
/// payload is an `outputSchema`, itself capped at 64 KiB (`MCP_REQUEST_BODY_MAX_BYTES`).
pub const MCP_REQUEST_BODY_MAX_BYTES: usize = 1024 * 1024;
/// Interval between SSE keep-alive comment frames on a pending 2025-era response (the SDK's
/// `DEFAULT_SSE_KEEP_ALIVE_MS`).
pub const MCP_SSE_KEEP_ALIVE: Duration = Duration::from_millis(15_000);

/// Revisions a 2025-era client may negotiate through `initialize` or name in its
/// `MCP-Protocol-Version` header (the SDK's `SUPPORTED_PROTOCOL_VERSIONS`).
const LEGACY_PROTOCOL_VERSIONS: &[&str] = &[
    MCP_LEGACY_PROTOCOL_VERSION,
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
    "2024-10-07",
];

const PROTOCOL_VERSION_META_KEY: &str = "io.modelcontextprotocol/protocolVersion";
const CLIENT_INFO_META_KEY: &str = "io.modelcontextprotocol/clientInfo";
const CLIENT_CAPABILITIES_META_KEY: &str = "io.modelcontextprotocol/clientCapabilities";

/// A tool's advertised definition (`McpToolDefinition`): name, description, annotations, input
/// schema and optional output schema, in the official MCP model shape.
pub type McpToolDefinition = Tool;

/// A tool call's result (`McpCallToolResult`).
pub type McpCallToolResult = CallToolResult;

/// Stable, client-actionable reason a tool call was rejected before it could return a result
/// (`McpToolOperationErrorCode`). `InvalidInput` and `Conflict` mean the caller should change or
/// re-read something; `NotFound` means stop; `Internal` means the server failed and `errorId`
/// correlates with its logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpToolOperationErrorCode {
    InvalidInput,
    NotFound,
    Conflict,
    Internal,
}

impl McpToolOperationErrorCode {
    /// The wire name (`invalid_input`, `not_found`, `conflict`, `internal`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::Internal => "internal",
        }
    }

    /// Only `conflict` is retryable: the caller re-reads state and tries again.
    pub fn retryable(self) -> bool {
        matches!(self, Self::Conflict)
    }
}

/// Returned by tool handlers to produce a structured `isError` result (`McpToolOperationError`).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct McpToolOperationError {
    pub code: McpToolOperationErrorCode,
    pub message: String,
}

impl McpToolOperationError {
    pub fn new(code: McpToolOperationErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// What a tool handler receives besides its validated arguments: the authenticated principal
/// and the request's abort signal (eve's `{ auth, signal }`).
#[derive(Clone, Debug)]
pub struct McpToolContext {
    pub auth: Option<SessionAuthContext>,
    pub signal: CancelToken,
}

/// A tool handler (`defineMcpTool`'s `call`). Errors that downcast to [`McpToolOperationError`]
/// become structured operation errors; anything else is sanitized behind an error id.
pub type McpToolCallFn = Arc<
    dyn Fn(
            JsonObject<String, JsonValue>,
            McpToolContext,
        ) -> BoxFuture<'static, Result<McpCallToolResult, crate::BoxError>>
        + Send
        + Sync,
>;

/// Checks a tool's arguments before its handler runs, returning the first violation.
pub type McpToolInputValidator =
    Arc<dyn Fn(&JsonObject<String, JsonValue>) -> Result<(), String> + Send + Sync>;

/// One tool the server publishes and dispatches (`McpServerTool`).
#[derive(Clone)]
pub struct McpServerTool {
    definition: McpToolDefinition,
    validate: McpToolInputValidator,
    call: McpToolCallFn,
}

impl McpServerTool {
    /// The tool name.
    pub fn name(&self) -> &str {
        &self.definition.name
    }

    /// The advertised definition returned from `tools/list`.
    pub fn definition(&self) -> &McpToolDefinition {
        &self.definition
    }

    /// Replaces the JSON-Schema input check with a hand-written one (for tools whose schema the
    /// SDK would enforce with constraints JSON Schema cannot express, such as UTF-8 byte bounds).
    pub fn with_input_validator(mut self, validate: McpToolInputValidator) -> Self {
        self.validate = validate;
        self
    }
}

/// `defineMcpTool`: couples a definition with its handler. Arguments are validated against the
/// definition's `inputSchema` before the handler runs; a schema that does not compile rejects
/// every call rather than skipping validation.
pub fn define_mcp_tool<F, Fut>(definition: McpToolDefinition, call: F) -> McpServerTool
where
    F: Fn(JsonObject<String, JsonValue>, McpToolContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<McpCallToolResult, crate::BoxError>> + Send + 'static,
{
    let schema = JsonValue::Object((*definition.input_schema).clone());
    let validator = jsonschema::validator_for(&schema).map_err(|error| error.to_string());
    let validate: McpToolInputValidator = Arc::new(move |arguments| {
        let validator = validator.as_ref().map_err(Clone::clone)?;
        let instance = JsonValue::Object(arguments.clone());
        let issues: Vec<String> = validator
            .iter_errors(&instance)
            .map(|error| {
                let path = error
                    .instance_path()
                    .segments()
                    .map(|segment| match segment {
                        jsonschema::paths::LocationSegment::Property(name) => name.into_owned(),
                        jsonschema::paths::LocationSegment::Index(index) => index.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                if path.is_empty() {
                    error.to_string()
                } else {
                    format!("{path}: {error}")
                }
            })
            .collect();
        if issues.is_empty() {
            Ok(())
        } else {
            Err(issues.join("; "))
        }
    });
    McpServerTool {
        definition,
        validate,
        call: Arc::new(move |arguments, context| Box::pin(call(arguments, context))),
    }
}

/// Resolves the request principal, or answers the request itself (eve's
/// `SessionAuthContext | null | Response`).
pub type McpAuthenticateFn = Arc<
    dyn Fn(&ChannelRequest) -> BoxFuture<'static, Outcome<Option<SessionAuthContext>>>
        + Send
        + Sync,
>;

/// `McpStreamableHttpServerOptions`.
pub struct McpStreamableHttpServerOptions {
    pub name: String,
    pub version: String,
    /// Server-level usage guidance returned from `initialize` and `server/discover`.
    pub instructions: Option<String>,
    pub tools: Vec<McpServerTool>,
    pub authenticate: McpAuthenticateFn,
}

/// Construction failures (`createMcpStreamableHttpServer` throws).
#[derive(Debug, thiserror::Error)]
pub enum McpServerError {
    #[error("MCP tool names must be unique.")]
    DuplicateToolName(String),
}

/// A dual-era, stateless MCP HTTP request handler (`createMcpStreamableHttpServer`'s result).
pub struct McpStreamableHttpServer {
    name: String,
    version: String,
    instructions: Option<String>,
    tools: Vec<McpServerTool>,
    by_name: HashMap<String, usize>,
    ui_resource: Option<crate::McpUiResource>,
    authenticate: McpAuthenticateFn,
}

/// `createMcpStreamableHttpServer`: rejects duplicate tool names at construction.
pub fn create_mcp_streamable_http_server(
    options: McpStreamableHttpServerOptions,
) -> Result<McpStreamableHttpServer, McpServerError> {
    let mut by_name = HashMap::new();
    for (index, tool) in options.tools.iter().enumerate() {
        if by_name.insert(tool.name().to_string(), index).is_some() {
            return Err(McpServerError::DuplicateToolName(tool.name().to_string()));
        }
    }
    Ok(McpStreamableHttpServer {
        name: options.name,
        version: options.version,
        instructions: options.instructions,
        tools: options.tools,
        by_name,
        ui_resource: None,
        authenticate: options.authenticate,
    })
}

impl McpStreamableHttpServer {
    /// Adds a packaged MCP App to this server without changing default tool-only servers.
    pub fn with_ui_resource(self, resource: crate::McpUiResource) -> Self {
        Self {
            ui_resource: Some(resource),
            ..self
        }
    }

    fn capabilities(&self) -> JsonValue {
        match &self.ui_resource {
            None => capabilities(),
            Some(_) => {
                json!({"tools":{"listChanged":false}, "resources":{"listChanged":false,"subscribe":false},
                "extensions":{"io.modelcontextprotocol/ui":{"mimeTypes":["text/html;profile=mcp-app"]}}})
            }
        }
    }

    /// Handles one MCP HTTP request.
    pub async fn handle(&self, request: ChannelRequest) -> ChannelResponse {
        let auth = match (self.authenticate)(&request).await {
            Outcome::Value(auth) => auth,
            Outcome::Response(response) => return response,
        };
        match request.method {
            Method::POST => self.handle_post(request, auth).await,
            _ => method_not_allowed_response(),
        }
    }

    async fn handle_post(
        &self,
        request: ChannelRequest,
        auth: Option<SessionAuthContext>,
    ) -> ChannelResponse {
        // Every POST body is bounded before anything else reads it. A declared length is trusted
        // only to fail fast; the actual length is the guard.
        let declared_too_large = request
            .header("content-length")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .is_some_and(|length| length > MCP_REQUEST_BODY_MAX_BYTES as u64);
        if declared_too_large || request.body.len() > MCP_REQUEST_BODY_MAX_BYTES {
            return request_body_too_large_response();
        }
        let Ok(body) = serde_json::from_slice::<JsonValue>(&request.body) else {
            return parse_error_response();
        };

        if !accepts_streamable_http(&request) {
            return json_rpc_error(
                JsonValue::Null,
                StatusCode::NOT_ACCEPTABLE,
                -32_000,
                "Not Acceptable: Client must accept both application/json and text/event-stream",
                None,
            );
        }
        if !is_json_content_type(&request) {
            return json_rpc_error(
                JsonValue::Null,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                -32_000,
                "Unsupported Media Type: Content-Type must be application/json",
                None,
            );
        }

        let id = read_json_rpc_request_id(&body);
        let Some(message) = body.as_object() else {
            return invalid_request_response(id);
        };
        let Some(method) = message.get("method").and_then(JsonValue::as_str) else {
            return invalid_request_response(id);
        };
        if let Some(failure) = validate_envelope(&request, message, method, &id) {
            return failure;
        }

        // A JSON-RPC notification carries no id and gets an empty acknowledgement.
        if !message.contains_key("id") {
            return ChannelResponse::new(StatusCode::ACCEPTED);
        }
        let modern = message
            .get("params")
            .and_then(JsonValue::as_object)
            .and_then(|params| params.get("_meta"))
            .and_then(JsonValue::as_object)
            .is_some_and(|meta| meta.contains_key(PROTOCOL_VERSION_META_KEY));
        let context = McpToolContext {
            auth,
            signal: request.abort.clone(),
        };
        let reply = self.dispatch(method, id, message.get("params"), context);
        if modern {
            ChannelResponse::json(StatusCode::OK, &reply.await)
        } else {
            sse_response(reply)
        }
    }

    /// Answers one request-bearing JSON-RPC message. Everything past the validation rungs is a
    /// 200 exchange, so only the JSON-RPC message is produced here; the caller frames it for the
    /// request's era.
    fn dispatch(
        &self,
        method: &str,
        id: JsonValue,
        params: Option<&JsonValue>,
        context: McpToolContext,
    ) -> BoxFuture<'static, JsonValue> {
        fn ready(message: JsonValue) -> BoxFuture<'static, JsonValue> {
            Box::pin(std::future::ready(message))
        }
        let params = params.and_then(JsonValue::as_object);
        match method {
            "initialize" => {
                let requested = params
                    .and_then(|params| params.get("protocolVersion"))
                    .and_then(JsonValue::as_str);
                let protocol_version = requested
                    .filter(|version| LEGACY_PROTOCOL_VERSIONS.contains(version))
                    .unwrap_or(MCP_LEGACY_PROTOCOL_VERSION);
                let mut result = json!({
                    "capabilities": self.capabilities(),
                    "protocolVersion": protocol_version,
                    "serverInfo": self.server_info(),
                });
                self.add_instructions(&mut result);
                ready(json_rpc_success_message(id, result))
            }
            "server/discover" => {
                let mut result = json!({
                    "capabilities": self.capabilities(),
                    "serverInfo": self.server_info(),
                    "supportedVersions": [MCP_PROTOCOL_VERSION],
                });
                self.add_instructions(&mut result);
                ready(json_rpc_success_message(id, result))
            }
            "ping" => ready(json_rpc_success_message(id, json!({}))),
            "tools/list" => {
                let definitions = self.tools.iter().map(|tool| tool.definition().clone());
                let tools = match &self.ui_resource {
                    Some(resource) => resource.tools(definitions),
                    None => definitions.collect(),
                };
                ready(json_rpc_success_message(id, json!({ "tools": tools })))
            }
            "resources/list" if self.ui_resource.is_some() => ready(json_rpc_success_message(
                id,
                json!({"resources":[self.ui_resource.as_ref().unwrap().descriptor()]}),
            )),
            "resources/read" if self.ui_resource.is_some() => {
                let uri = params
                    .and_then(|p| p.get("uri"))
                    .and_then(JsonValue::as_str);
                let result = uri.and_then(|uri| self.ui_resource.as_ref().unwrap().read(uri));
                ready(match result {
                    Some(result) => json_rpc_success_message(id, result),
                    None => json_rpc_error_message(
                        id,
                        if uri.is_some() { -32_002 } else { -32_602 },
                        "Resource not found or URI missing",
                        None,
                    ),
                })
            }
            "tools/call" => {
                let Some(name) = params
                    .and_then(|params| params.get("name"))
                    .and_then(JsonValue::as_str)
                else {
                    return ready(json_rpc_error_message(
                        id,
                        -32_602,
                        "Invalid params: params.name is required.",
                        None,
                    ));
                };
                let arguments = params
                    .and_then(|params| params.get("arguments"))
                    .and_then(JsonValue::as_object)
                    .cloned()
                    .unwrap_or_default();
                let call = self.call_tool(name, arguments, context);
                Box::pin(async move {
                    let result = call.await;
                    json_rpc_success_message(
                        id,
                        serde_json::to_value(result).unwrap_or(JsonValue::Null),
                    )
                })
            }
            _ => ready(json_rpc_error_message(
                id,
                -32_601,
                "Method not found",
                None,
            )),
        }
    }

    fn server_info(&self) -> JsonValue {
        json!({ "name": self.name, "version": self.version })
    }

    fn add_instructions(&self, result: &mut JsonValue) {
        if let (Some(instructions), Some(result)) = (&self.instructions, result.as_object_mut()) {
            result.insert("instructions".into(), json!(instructions));
        }
    }

    /// `callTool`: validates the arguments, then folds handler failures into `isError` results.
    /// The returned future owns everything it needs, so a 2025-era SSE body can drive it after
    /// the handler has returned its response head.
    fn call_tool(
        &self,
        name: &str,
        arguments: JsonObject<String, JsonValue>,
        context: McpToolContext,
    ) -> BoxFuture<'static, McpCallToolResult> {
        let Some(tool) = self.by_name.get(name).map(|index| &self.tools[*index]) else {
            let result = error_text_result(format!("MCP error -32602: Tool {name} not found"));
            return Box::pin(std::future::ready(result));
        };
        if let Err(message) = (tool.validate)(&arguments) {
            let result = error_text_result(format!(
                "Input validation error: Invalid arguments for tool {name}: {message}"
            ));
            return Box::pin(std::future::ready(result));
        }
        let call = (tool.call)(arguments, context);
        Box::pin(async move {
            match call.await {
                Ok(result) => result,
                Err(error) => match error.downcast::<McpToolOperationError>() {
                    Ok(operation_error) => {
                        tool_error(operation_error.code, &operation_error.message, None)
                    }
                    // Unexpected failures never forward their message: it may carry provider
                    // responses, hostnames, or workflow payloads. The errorId is the handle.
                    Err(error) => {
                        let error_id = uuid::Uuid::new_v4().to_string();
                        tracing::error!(error_id, error = %error, "MCP tool call failed");
                        tool_error(
                            McpToolOperationErrorCode::Internal,
                            "The server could not complete this tool call.",
                            Some(&error_id),
                        )
                    }
                },
            }
        })
    }
}

/// `toolError`: a structured `isError` result. `errorId` is present only for internal failures.
pub fn tool_error(
    code: McpToolOperationErrorCode,
    message: &str,
    error_id: Option<&str>,
) -> McpCallToolResult {
    let text = match error_id {
        Some(id) => format!("{message} (errorId: {id})"),
        None => message.to_string(),
    };
    let mut error = json!({
        "code": code.as_str(),
        "message": message,
        "retryable": code.retryable(),
    });
    if let Some(error_id) = error_id {
        error["errorId"] = json!(error_id);
    }
    let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
    result.is_error = Some(true);
    result.structured_content = Some(json!({ "error": error }));
    result
}

fn error_text_result(text: String) -> McpCallToolResult {
    let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
    result.is_error = Some(true);
    result
}

fn capabilities() -> JsonValue {
    json!({ "tools": { "listChanged": false } })
}

/// The SDK's modern-envelope rungs plus eve's missing-header preflight.
fn validate_envelope(
    request: &ChannelRequest,
    message: &JsonObject<String, JsonValue>,
    method: &str,
    id: &JsonValue,
) -> Option<ChannelResponse> {
    let header_version = request.header("mcp-protocol-version");
    let meta = message
        .get("params")
        .and_then(JsonValue::as_object)
        .and_then(|params| params.get("_meta"))
        .and_then(JsonValue::as_object);
    let Some(body_version) = meta.and_then(|meta| meta.get(PROTOCOL_VERSION_META_KEY)) else {
        // A 2025-era request: only a named header version has to be one the server speaks.
        return header_version
            .filter(|version| {
                *version != MCP_PROTOCOL_VERSION && !LEGACY_PROTOCOL_VERSIONS.contains(version)
            })
            .map(|version| {
                json_rpc_error(
                    id.clone(),
                    StatusCode::BAD_REQUEST,
                    -32_000,
                    &format!("Bad Request: Unsupported protocol version: {version}"),
                    None,
                )
            });
    };
    let meta = meta?;
    let Some(body_version) = body_version
        .as_str()
        .filter(|version| *version == MCP_PROTOCOL_VERSION)
    else {
        return Some(json_rpc_error(
            id.clone(),
            StatusCode::BAD_REQUEST,
            -32_022,
            "Unsupported protocol version",
            Some(json!({ "requested": body_version, "supported": [MCP_PROTOCOL_VERSION] })),
        ));
    };
    for key in [CLIENT_INFO_META_KEY, CLIENT_CAPABILITIES_META_KEY] {
        if !meta.get(key).is_some_and(JsonValue::is_object) {
            return Some(json_rpc_error(
                id.clone(),
                StatusCode::BAD_REQUEST,
                -32_602,
                &format!("Invalid params: _meta[\"{key}\"] is required"),
                None,
            ));
        }
    }
    let mismatch = match header_version {
        None => Some((
            "(missing)".to_string(),
            "the body carries a modern MCP envelope but the required MCP-Protocol-Version header is absent"
                .to_string(),
        )),
        Some(header) if header != body_version => Some((
            header.to_string(),
            format!("the body declares protocol version {body_version}"),
        )),
        Some(_) => request
            .header("mcp-method")
            .filter(|header| *header != method)
            .map(|header| {
                (
                    header.to_string(),
                    format!("the body declares method {method}"),
                )
            }),
    };
    mismatch.map(|(header, body)| {
        json_rpc_error(
            id.clone(),
            StatusCode::BAD_REQUEST,
            -32_020,
            &format!("Bad Request: the request headers and body disagree: {body}"),
            Some(json!({ "mismatch": { "body": body, "header": header } })),
        )
    })
}

fn accepts_streamable_http(request: &ChannelRequest) -> bool {
    let accept = request
        .header("accept")
        .unwrap_or_default()
        .to_ascii_lowercase();
    accept.contains("application/json") && accept.contains("text/event-stream")
}

fn is_json_content_type(request: &ChannelRequest) -> bool {
    request
        .header("content-type")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .contains("application/json")
}

fn read_json_rpc_request_id(body: &JsonValue) -> JsonValue {
    match body.get("id") {
        Some(id @ (JsonValue::String(_) | JsonValue::Number(_))) => id.clone(),
        _ => JsonValue::Null,
    }
}

fn json_rpc_success_message(id: JsonValue, result: JsonValue) -> JsonValue {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn json_rpc_error_message(
    id: JsonValue,
    code: i64,
    message: &str,
    data: Option<JsonValue>,
) -> JsonValue {
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    json!({ "jsonrpc": "2.0", "id": id, "error": error })
}

fn json_rpc_error(
    id: JsonValue,
    status: StatusCode,
    code: i64,
    message: &str,
    data: Option<JsonValue>,
) -> ChannelResponse {
    ChannelResponse::json(status, &json_rpc_error_message(id, code, message, data))
}

/// The stateless 2025 transport's SSE answer to a request-bearing POST: the response head goes
/// out immediately, `: keepalive` comments hold the stream open while the call is pending, and
/// the stream closes after the single `event: message` frame carrying the JSON-RPC response.
/// Dropping the body (the client went away) drops the pending call with it.
fn sse_response(reply: BoxFuture<'static, JsonValue>) -> ChannelResponse {
    let keep_alive = tokio::time::interval_at(
        tokio::time::Instant::now() + MCP_SSE_KEEP_ALIVE,
        MCP_SSE_KEEP_ALIVE,
    );
    let frames = futures::stream::unfold(Some((reply, keep_alive)), |state| async move {
        let (mut reply, mut keep_alive) = state?;
        tokio::select! {
            message = &mut reply => Some((Ok(sse_message_frame(&message)), None)),
            _ = keep_alive.tick() => Some((
                Ok(Bytes::from_static(b": keepalive\n\n")),
                Some((reply, keep_alive)),
            )),
        }
    });
    ChannelResponse::stream(StatusCode::OK, Box::pin(frames))
        .with_header("content-type", "text/event-stream")
        .with_header("cache-control", "no-cache, no-transform")
        .with_header("x-accel-buffering", "no")
}

/// `writeSSEEvent` without an event id (a stateless transport has no event store).
fn sse_message_frame(message: &JsonValue) -> Bytes {
    Bytes::from(format!("event: message\ndata: {message}\n\n"))
}

fn parse_error_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::BAD_REQUEST,
        -32_700,
        "Parse error",
        None,
    )
}

fn invalid_request_response(id: JsonValue) -> ChannelResponse {
    json_rpc_error(
        id,
        StatusCode::BAD_REQUEST,
        -32_600,
        "Invalid Request",
        None,
    )
}

fn request_body_too_large_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::PAYLOAD_TOO_LARGE,
        -32_000,
        "Request body too large",
        None,
    )
}

fn method_not_allowed_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::METHOD_NOT_ALLOWED,
        -32_000,
        "Method not allowed.",
        None,
    )
}

#[cfg(test)]
#[path = "streamable_http_server_tests.rs"]
mod streamable_http_server_tests;
