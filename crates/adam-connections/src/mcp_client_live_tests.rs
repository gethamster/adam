//! Live-transport cases from `runtime/connections/mcp-client.test.ts` and
//! `runtime/connections/mcp-client.integration.test.ts`.
//!
//! eve mocks `createMCPClient` (or stubs `fetch`) and asserts on the calls; adam drives the real
//! rmcp client and SSE transport against a minimal in-process HTTP server that records every
//! request, so these cases assert on what actually went over the wire: which transport was
//! tried, which headers were sent, which JSON-RPC methods were called, and how HTTP failures are
//! classified.

#[path = "mcp_client_live_tests/approver.rs"]
mod approver;
#[path = "mcp_client_live_tests/forwarded.rs"]
mod forwarded;

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use adam_context::{ContextContainer, ContextReaderExt, share};
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, ConnectionToolCallDefinition, CredentialOwner,
    HeaderValue, HeadersDefinition, McpClientConnectionDefinition, ProvidedArgumentValue,
    StaticAuthorization, TokenResult,
};
use adam_protocol::{SessionAuth, SessionAuthContext, SessionTurn};
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::tcp::OwnedWriteHalf;

use super::*;
use crate::client::ConnectionToolExecuteOptions;

// ---------------------------------------------------------------------------------------------
// The in-process MCP server
// ---------------------------------------------------------------------------------------------

/// One request the server saw.
#[derive(Clone, Debug)]
struct Recorded {
    http_method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: JsonValue,
}

impl Recorded {
    fn rpc_method(&self) -> Option<&str> {
        self.body.get("method").and_then(JsonValue::as_str)
    }
}

/// How the server answers one JSON-RPC request.
enum RpcReply {
    Result(JsonValue),
    DelayedResult(std::time::Duration, JsonValue),
    Error(JsonValue),
    /// A bare HTTP status (with a `WWW-Authenticate` challenge for `401`).
    Status(u16),
}

type RpcHandler = Arc<dyn Fn(&str, &JsonValue) -> RpcReply + Send + Sync>;

struct ServerConfig {
    /// When set, every Streamable-HTTP `POST` to the connection URL fails with this status.
    reject_streamable: Option<u16>,
    /// Whether `GET` on the connection URL opens a legacy SSE stream.
    sse: bool,
    handler: RpcHandler,
}

struct McpTestServer {
    url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for McpTestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl McpTestServer {
    async fn start(config: ServerConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let sse_writer: Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>> = Arc::default();
        let config = Arc::new(config);
        let task = {
            let requests = Arc::clone(&requests);
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let requests = Arc::clone(&requests);
                    let config = Arc::clone(&config);
                    let sse_writer = Arc::clone(&sse_writer);
                    tokio::spawn(async move {
                        serve_connection(stream, config, requests, sse_writer).await;
                    });
                }
            })
        };
        Self {
            url: format!("http://{address}/mcp"),
            requests,
            task,
        }
    }

    fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().clone()
    }

    /// `(http method, JSON-RPC method)` for every request, in arrival order.
    fn calls(&self) -> Vec<(String, Option<String>)> {
        self.requests()
            .into_iter()
            .map(|request| {
                let rpc = request.rpc_method().map(str::to_string);
                (request.http_method, rpc)
            })
            .collect()
    }
}

async fn serve_connection(
    stream: tokio::net::TcpStream,
    config: Arc<ServerConfig>,
    requests: Arc<Mutex<Vec<Recorded>>>,
    sse_writer: Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>>,
) {
    let (mut reader, mut writer) = stream.into_split();
    let mut buffer = Vec::new();
    loop {
        // Read one request head.
        let head_end = loop {
            if let Some(index) = find(&buffer, b"\r\n\r\n") {
                break index;
            }
            let mut chunk = [0u8; 4096];
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
        };
        let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
        buffer.drain(..head_end + 4);
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap_or_default().split(' ');
        let http_method = request_line.next().unwrap_or_default().to_string();
        let path = request_line.next().unwrap_or_default().to_string();
        let headers: BTreeMap<String, String> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        let length: usize = headers
            .get("content-length")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        while buffer.len() < length {
            let mut chunk = [0u8; 4096];
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
            }
        }
        let body_bytes: Vec<u8> = buffer.drain(..length).collect();
        let body: JsonValue = serde_json::from_slice(&body_bytes).unwrap_or(JsonValue::Null);
        requests.lock().push(Recorded {
            http_method: http_method.clone(),
            path: path.clone(),
            headers,
            body: body.clone(),
        });

        match (http_method.as_str(), path.starts_with("/messages")) {
            ("GET", _) if config.sse => {
                let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n";
                if writer.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                let _ = writer
                    .write_all(b"event: endpoint\ndata: /messages?session=1\n\n")
                    .await;
                let _ = writer.flush().await;
                *sse_writer.lock().await = Some(writer);
                return;
            }
            ("GET", _) | ("DELETE", _) => {
                write_response(&mut writer, 405, "text/plain", &[], b"").await;
            }
            ("POST", true) => {
                write_response(&mut writer, 202, "text/plain", &[], b"").await;
                if let Some(id) = body.get("id").cloned() {
                    let frame = match dispatch(&config, &body) {
                        RpcReply::Result(result) => {
                            json!({ "jsonrpc": "2.0", "id": id, "result": result })
                        }
                        RpcReply::DelayedResult(delay, result) => {
                            tokio::time::sleep(delay).await;
                            json!({ "jsonrpc": "2.0", "id": id, "result": result })
                        }
                        RpcReply::Error(error) => {
                            json!({ "jsonrpc": "2.0", "id": id, "error": error })
                        }
                        RpcReply::Status(_) => continue,
                    };
                    if let Some(sse) = sse_writer.lock().await.as_mut() {
                        let _ = sse
                            .write_all(format!("event: message\ndata: {frame}\n\n").as_bytes())
                            .await;
                        let _ = sse.flush().await;
                    }
                }
            }
            ("POST", false) => {
                if let Some(status) = config.reject_streamable {
                    write_status(&mut writer, status).await;
                    continue;
                }
                let Some(id) = body.get("id").cloned() else {
                    write_response(&mut writer, 202, "text/plain", &[], b"").await;
                    continue;
                };
                let payload = match dispatch(&config, &body) {
                    RpcReply::Result(result) => {
                        json!({ "jsonrpc": "2.0", "id": id, "result": result })
                    }
                    RpcReply::DelayedResult(delay, result) => {
                        tokio::time::sleep(delay).await;
                        json!({ "jsonrpc": "2.0", "id": id, "result": result })
                    }
                    RpcReply::Error(error) => json!({ "jsonrpc": "2.0", "id": id, "error": error }),
                    RpcReply::Status(status) => {
                        write_status(&mut writer, status).await;
                        continue;
                    }
                };
                let bytes = serde_json::to_vec(&payload).expect("payload");
                write_response(&mut writer, 200, "application/json", &[], &bytes).await;
            }
            _ => write_response(&mut writer, 404, "text/plain", &[], b"").await,
        }
    }
}

fn dispatch(config: &ServerConfig, body: &JsonValue) -> RpcReply {
    let method = body
        .get("method")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let params = body.get("params").cloned().unwrap_or(JsonValue::Null);
    (config.handler)(method, &params)
}

async fn write_status(writer: &mut OwnedWriteHalf, status: u16) {
    let extra: &[(&str, &str)] = if status == 401 {
        &[("www-authenticate", "Bearer error=\"invalid_token\"")]
    } else {
        &[]
    };
    let body = format!("HTTP {status}");
    write_response(writer, status, "text/plain", extra, body.as_bytes()).await;
}

async fn write_response(
    writer: &mut OwnedWriteHalf,
    status: u16,
    content_type: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) {
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Status",
    };
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\n",
        body.len()
    );
    for (name, value) in extra {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let _ = writer.write_all(head.as_bytes()).await;
    let _ = writer.write_all(body).await;
    let _ = writer.flush().await;
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

/// A legacy (initialize-handshake) MCP server exposing `tools`, answering `tools/call` through
/// `call`.
fn handler(
    tools: JsonValue,
    call: impl Fn(&JsonValue) -> RpcReply + Send + Sync + 'static,
) -> RpcHandler {
    Arc::new(move |method, params| match method {
        "initialize" => RpcReply::Result(json!({
            "protocolVersion": params
                .get("protocolVersion")
                .cloned()
                .unwrap_or(json!("2025-11-25")),
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "fixture", "version": "1.0.0" },
        })),
        "tools/list" => RpcReply::Result(json!({ "tools": tools.clone() })),
        "tools/call" => call(params),
        _ => RpcReply::Error(json!({ "code": -32601, "message": "Method not found" })),
    })
}

fn lookup_tool() -> JsonValue {
    json!([{ "name": "do_thing", "description": "", "inputSchema": { "type": "object" } }])
}

fn ok_call(_params: &JsonValue) -> RpcReply {
    RpcReply::Result(json!({ "content": [{ "type": "text", "text": "ok" }] }))
}

fn static_token(token: &'static str, owner: CredentialOwner) -> ConnectionAuthDefinition {
    ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
        credential_owner: owner,
        display_name: None,
        connector: None,
        get_token: Arc::new(move |_request| {
            Box::pin(async move {
                Ok(TokenResult {
                    token: token.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    }))
}

#[derive(Default)]
struct Overrides {
    auth: Option<ConnectionAuthDefinition>,
    headers: Option<HeadersDefinition>,
    tool_call: Option<ConnectionToolCallDefinition>,
    protocol_version_discovery: Option<bool>,
    forward_principal: Option<bool>,
}

fn make_connection(url: &str, overrides: Overrides) -> ResolvedConnection {
    ResolvedConnection::new(
        "test",
        "test connection",
        Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: url.into(),
            protocol_version_discovery: overrides.protocol_version_discovery,
            forward_principal: overrides.forward_principal,
            description: "test connection".into(),
            auth: overrides.auth,
            instance_key: None,
            approval: None,
            headers: overrides.headers,
            tool_call: overrides.tool_call,
            tools: None,
        })),
    )
    .with_source("connections/test", "connections/test.rs")
}

/// eve's `makeConnection()` default: a static app token.
fn with_test_token(url: &str) -> ResolvedConnection {
    make_connection(
        url,
        Overrides {
            auth: Some(static_token("test-token", CredentialOwner::App)),
            ..Default::default()
        },
    )
}

fn execute_options(call_id: &str) -> ConnectionToolExecuteOptions {
    ConnectionToolExecuteOptions {
        abort: Default::default(),
        call_id: call_id.into(),
    }
}

fn session_container(current: Option<SessionAuthContext>) -> ContextContainer {
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, current.clone());
    container.set_virtual_context(
        &SESSION_KEY,
        adam_context::keys::Session {
            session_id: "session-1".into(),
            auth: SessionAuth {
                current: current.clone(),
                initiator: current,
            },
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
            parent: None,
        },
    );
    container
}

fn user_auth(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "jwt-hmac".into(),
        issuer: Some("idp".into()),
        principal_id: id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn is_authorization_required(error: &ConnectionToolError) -> bool {
    matches!(
        error,
        ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
    )
}

// ---------------------------------------------------------------------------------------------
// McpConnectionClient
// ---------------------------------------------------------------------------------------------

/// "hides provided arguments from schemas and adds resolved values at execution"
#[tokio::test]
async fn hides_provided_arguments_from_schemas_and_adds_resolved_values_at_execution() {
    let tools = json!([{
        "name": "lookup",
        "description": "Look up a product",
        "inputSchema": {
            "additionalProperties": false,
            "properties": { "context": { "type": "object" }, "query": { "type": "string" } },
            "required": ["query", "context"],
            "type": "object",
        },
    }]);
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(tools, |_| {
            RpcReply::Result(json!({ "structuredContent": { "ok": true }, "content": [] }))
        }),
    })
    .await;

    let resolver_calls = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&resolver_calls);
    let resolver = ProvidedArgumentValue::Resolver(Arc::new(move |context| {
        let session_id = context.session.session().id.clone();
        seen.lock().push(context.tool_name.clone());
        Box::pin(async move {
            Ok(json!({
                "callId": context.call_id,
                "sessionId": session_id,
                "toolName": context.tool_name,
            }))
        })
    }));
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            tool_call: Some(ConnectionToolCallDefinition {
                provided_arguments: Some(BTreeMap::from([("context".to_string(), resolver)])),
            }),
            ..Default::default()
        },
    ));

    let ctx = share(session_container(None));
    let (metadata, result) = adam_context::scoped(ctx, async {
        let metadata = client.get_tool_metadata().await.expect("metadata");
        let result = client
            .execute_tool(
                "lookup",
                json!({ "context": { "from": "model" }, "query": "boots" }),
                execute_options("call-1"),
            )
            .await
            .expect("result");
        (metadata, result)
    })
    .await;

    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].name, "lookup");
    assert_eq!(
        JsonValue::Object(metadata[0].input_schema.clone()),
        json!({
            "additionalProperties": false,
            "properties": { "query": { "type": "string" } },
            "required": ["query"],
            "type": "object",
        })
    );
    assert_eq!(result["structuredContent"], json!({ "ok": true }));
    assert_eq!(*resolver_calls.lock(), vec!["lookup".to_string()]);

    let call = server
        .requests()
        .into_iter()
        .find(|request| request.rpc_method() == Some("tools/call"))
        .expect("a tools/call request");
    assert_eq!(
        call.body["params"]["arguments"],
        json!({
            "context": { "callId": "call-1", "sessionId": "session-1", "toolName": "lookup" },
            "query": "boots",
        })
    );
}

/// "creates an HTTP MCP client with resolved connection headers"
#[tokio::test]
async fn creates_an_http_mcp_client_with_resolved_connection_headers() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(static_token("test-token", CredentialOwner::App)),
            headers: Some(HeadersDefinition::Map(BTreeMap::from([(
                "X-Api-Key".to_string(),
                HeaderValue::Static("key123".into()),
            )]))),
            ..Default::default()
        },
    ));

    client.get_tool_metadata().await.expect("metadata");

    let requests = server.requests();
    let initialize = requests
        .iter()
        .find(|request| request.rpc_method() == Some("initialize"))
        .expect("initialize");
    assert_eq!(initialize.http_method, "POST");
    assert_eq!(initialize.path, "/mcp");
    assert_eq!(
        initialize.headers.get("authorization").map(String::as_str),
        Some("Bearer test-token")
    );
    assert_eq!(
        initialize.headers.get("x-api-key").map(String::as_str),
        Some("key123")
    );
    assert!(
        requests.iter().all(|request| request.path == "/mcp"),
        "only the Streamable-HTTP endpoint is used: {:?}",
        server.calls()
    );
}

async fn assert_falls_back_to_sse(status: u16) {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: Some(status),
        sse: true,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));

    let metadata = client.get_tool_metadata().await.expect("metadata over SSE");
    assert_eq!(metadata[0].name, "do_thing");

    let requests = server.requests();
    // First attempt: Streamable HTTP, rejected with `status`.
    assert_eq!(requests[0].http_method, "POST");
    assert_eq!(requests[0].path, "/mcp");
    // Then: the legacy SSE stream on the same URL, carrying the same headers.
    let sse = requests
        .iter()
        .find(|request| request.http_method == "GET")
        .expect("an SSE GET");
    assert_eq!(sse.path, "/mcp");
    assert_eq!(
        sse.headers.get("authorization").map(String::as_str),
        Some("Bearer test-token")
    );
    assert_eq!(
        sse.headers.get("accept").map(String::as_str),
        Some("text/event-stream")
    );
    // And the handshake and listing are posted to the announced endpoint.
    let posted: Vec<_> = requests
        .iter()
        .filter(|request| request.path.starts_with("/messages"))
        .filter_map(|request| request.rpc_method().map(str::to_string))
        .collect();
    // Discovery is on by default, so the SSE session probes first; the fixture is legacy.
    assert_eq!(
        posted,
        [
            "server/discover",
            "initialize",
            "notifications/initialized",
            "tools/list"
        ]
    );
    let result = client
        .execute_tool("do_thing", json!({}), execute_options("call-1"))
        .await
        .expect("a call over SSE");
    assert_eq!(result["content"][0]["text"], "ok");
}

/// "falls back to SSE when HTTP transport is unsupported"
#[tokio::test]
async fn falls_back_to_sse_when_http_transport_is_unsupported() {
    assert_falls_back_to_sse(404).await;
}

/// "falls back to SSE when HTTP transport reports bad request"
#[tokio::test]
async fn falls_back_to_sse_when_http_transport_reports_bad_request() {
    assert_falls_back_to_sse(400).await;
}

/// "falls back to SSE when HTTP transport reports method not allowed"
#[tokio::test]
async fn falls_back_to_sse_when_http_transport_reports_method_not_allowed() {
    assert_falls_back_to_sse(405).await;
}

/// "does not fall back to SSE for non-retryable HTTP client creation errors"
#[tokio::test]
async fn does_not_fall_back_to_sse_for_non_retryable_http_client_creation_errors() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: Some(500),
        sse: true,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));

    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(!is_authorization_required(&error), "{error}");
    assert_eq!(read_http_status(&error), Some(500), "{error}");
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.http_method == "POST" && request.path == "/mcp"),
        "no SSE attempt: {:?}",
        server.calls()
    );
}

/// "preserves protocol discovery %s when switching to SSE"
#[tokio::test]
async fn preserves_protocol_discovery_when_switching_to_sse() {
    for discovery in [false, true] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: Some(405),
            sse: true,
            handler: handler(lookup_tool(), ok_call),
        })
        .await;
        let client = McpConnectionClient::new(make_connection(
            &server.url,
            Overrides {
                auth: Some(static_token("test-token", CredentialOwner::App)),
                protocol_version_discovery: Some(discovery),
                forward_principal: None,
                ..Default::default()
            },
        ));
        client.get_tool_metadata().await.expect("metadata over SSE");
        let posted: Vec<_> = server
            .requests()
            .iter()
            .filter(|request| request.path.starts_with("/messages"))
            .filter_map(|request| request.rpc_method().map(str::to_string))
            .collect();
        // With discovery enabled the SSE session still probes `server/discover` first (the
        // fixture is legacy, so the client falls back to `initialize`); with it disabled the
        // SSE session starts straight at `initialize`.
        let expected: &[&str] = if discovery {
            &[
                "server/discover",
                "initialize",
                "notifications/initialized",
                "tools/list",
            ]
        } else {
            &["initialize", "notifications/initialized", "tools/list"]
        };
        assert_eq!(posted, expected, "discovery {discovery}");
    }
}

// ---------------------------------------------------------------------------------------------
// McpConnectionClient authorization recovery
// ---------------------------------------------------------------------------------------------

/// "maps a 401 from listTools into ConnectionAuthorizationRequiredError"
#[tokio::test]
async fn maps_a_401_from_list_tools_into_connection_authorization_required_error() {
    let base = handler(lookup_tool(), ok_call);
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: Arc::new(move |method, params| {
            if method == "tools/list" {
                RpcReply::Status(401)
            } else {
                base(method, params)
            }
        }),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(is_authorization_required(&error), "{error}");
}

/// "maps a 401 from the transport (connect) into ConnectionAuthorizationRequiredError on load"
#[tokio::test]
async fn maps_a_401_from_the_transport_connect_into_connection_authorization_required_error_on_load()
 {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: Some(401),
        sse: true,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(is_authorization_required(&error), "{error}");
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.http_method == "POST"),
        "a 401 never falls back to SSE: {:?}",
        server.calls()
    );
}

/// "does not classify a 403 as authorization-required (propagates as-is)"
#[tokio::test]
async fn does_not_classify_a_403_as_authorization_required_propagates_as_is() {
    let base = handler(lookup_tool(), ok_call);
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: Arc::new(move |method, params| {
            if method == "tools/list" {
                RpcReply::Status(403)
            } else {
                base(method, params)
            }
        }),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(!is_authorization_required(&error), "{error}");
    assert!(matches!(error, ConnectionToolError::Other(_)), "{error}");
    assert_eq!(read_http_status(&error), Some(403), "{error}");
}

/// "maps a 401 from executeTool into ConnectionAuthorizationRequiredError"
#[tokio::test]
async fn maps_a_401_from_execute_tool_into_connection_authorization_required_error() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), |_| RpcReply::Status(401)),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    let error = client
        .execute_tool("do_thing", json!({}), execute_options("call-1"))
        .await
        .expect_err("rejected");
    assert!(is_authorization_required(&error), "{error}");
}

/// "evicts the stale cached token when the server rejects it with 401"
#[tokio::test]
async fn evicts_the_stale_cached_token_when_the_server_rejects_it_with_401() {
    let base = handler(lookup_tool(), ok_call);
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: Arc::new(move |method, params| {
            if method == "tools/list" {
                RpcReply::Status(401)
            } else {
                base(method, params)
            }
        }),
    })
    .await;
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(static_token("stale", CredentialOwner::User)),
            ..Default::default()
        },
    ));
    let ctx = share(session_container(Some(user_auth("alice"))));
    let error = adam_context::scoped(ctx.clone(), client.get_tool_metadata())
        .await
        .expect_err("rejected");
    assert!(is_authorization_required(&error), "{error}");
    // The bearer was cached during connect and must be evicted on 401 so the re-authorization
    // retry does not reuse the dead token.
    let guard = ctx.lock();
    let cached = guard
        .get(&crate::authorization_tokens::CONNECTION_AUTHORIZATION_TOKENS_KEY)
        .and_then(|tokens| tokens.get("test"))
        .cloned()
        .unwrap_or_default();
    assert!(cached.is_empty(), "{cached:?}");
}

// ---------------------------------------------------------------------------------------------
// `mcp-client.integration.test.ts`: MCP protocol configuration with the real client
// ---------------------------------------------------------------------------------------------

/// The integration fixture: a Plain-style server that rejects the modern discovery version
/// unless `discovery_error` is cleared, and records the negotiated version header.
fn plain_handler(
    discovery_error: Option<JsonValue>,
    initialize_error: Option<JsonValue>,
) -> RpcHandler {
    Arc::new(move |method, params| match method {
        "server/discover" => match &discovery_error {
            Some(error) => RpcReply::Error(error.clone()),
            None => RpcReply::Result(json!({
                "capabilities": { "tools": {} },
                "supportedVersions": ["2026-07-28"],
                "resultType": "complete",
                // rmcp requires the draft's cache fields, which eve's fixture omits.
                "ttlMs": 0,
                "cacheScope": "private",
            })),
        },
        "initialize" => {
            assert_eq!(params["protocolVersion"], "2025-11-25");
            match &initialize_error {
                Some(error) => RpcReply::Error(error.clone()),
                None => RpcReply::Result(json!({
                    "capabilities": { "tools": {} },
                    "protocolVersion": "2025-11-25",
                    "serverInfo": { "name": "support-fixture", "version": "1.0.0" },
                })),
            }
        }
        "tools/list" => RpcReply::Result(json!({
            "tools": [{ "name": "getMyUser", "inputSchema": { "type": "object", "properties": {} } }],
        })),
        "tools/call" => {
            assert_eq!(params["name"], "getMyUser");
            RpcReply::Result(json!({ "content": [{ "type": "text", "text": "fixture-user" }] }))
        }
        _ => RpcReply::Error(json!({ "code": -32601, "message": "Method not found" })),
    })
}

fn unsupported_version_error() -> JsonValue {
    json!({
        "code": -32022,
        "data": {
            "requested": "2026-07-28",
            "supported": ["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"],
        },
        "message": "Unsupported protocol version",
    })
}

fn plain_connection(url: &str, discovery: Option<bool>) -> ResolvedConnection {
    make_connection(
        url,
        Overrides {
            headers: Some(HeadersDefinition::Map(BTreeMap::from([
                (
                    "Authorization".to_string(),
                    HeaderValue::Static("Bearer fixture-token".into()),
                ),
                (
                    "X-Workspace".to_string(),
                    HeaderValue::Static("fixture-workspace".into()),
                ),
            ]))),
            protocol_version_discovery: discovery,
            forward_principal: None,
            ..Default::default()
        },
    )
}

fn methods_and_versions(server: &McpTestServer) -> Vec<(String, Option<String>)> {
    server
        .requests()
        .iter()
        .filter(|request| request.http_method == "POST")
        .map(|request| {
            assert_eq!(
                request.headers.get("authorization").map(String::as_str),
                Some("Bearer fixture-token")
            );
            assert_eq!(
                request.headers.get("x-workspace").map(String::as_str),
                Some("fixture-workspace")
            );
            (
                request.rpc_method().unwrap_or_default().to_string(),
                request.headers.get("mcp-protocol-version").cloned(),
            )
        })
        .collect()
}

/// "initializes and calls Plain-style tools with discovery disabled"
#[tokio::test]
async fn initializes_and_calls_plain_style_tools_with_discovery_disabled() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: plain_handler(Some(unsupported_version_error()), None),
    })
    .await;
    let client = McpConnectionClient::new(plain_connection(&server.url, Some(false)));
    let metadata = client.get_tool_metadata().await.expect("metadata");
    assert_eq!(metadata[0].name, "getMyUser");
    let result = client
        .execute_tool("getMyUser", json!({}), execute_options("read-user"))
        .await
        .expect("result");
    assert_eq!(
        result["content"],
        json!([{ "type": "text", "text": "fixture-user" }])
    );
    assert_eq!(result["isError"], json!(false));
    let v = Some("2025-11-25".to_string());
    let observed = methods_and_versions(&server);
    assert_eq!(observed[0].0, "initialize");
    assert_eq!(
        observed[1..].to_vec(),
        vec![
            ("notifications/initialized".to_string(), v.clone()),
            ("tools/list".to_string(), v.clone()),
            ("tools/call".to_string(), v),
        ]
    );
    client.close().await;
}

/// "keeps discovery enabled when the option is %s"
#[tokio::test]
async fn keeps_discovery_enabled_when_the_option_is_unset_or_true() {
    for option in [None, Some(true)] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: None,
            sse: false,
            handler: plain_handler(None, None),
        })
        .await;
        let client = McpConnectionClient::new(plain_connection(&server.url, option));
        let metadata = client.get_tool_metadata().await.expect("metadata");
        assert_eq!(metadata[0].name, "getMyUser");
        let v = Some("2026-07-28".to_string());
        assert_eq!(
            methods_and_versions(&server),
            vec![
                ("server/discover".to_string(), v.clone()),
                ("tools/list".to_string(), v),
            ],
            "option {option:?}"
        );
        client.close().await;
    }
}

/// "preserves Plain's version error when discovery is not disabled"
#[tokio::test]
async fn preserves_plains_version_error_when_discovery_is_not_disabled() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: plain_handler(Some(unsupported_version_error()), None),
    })
    .await;
    let client = McpConnectionClient::new(plain_connection(&server.url, None));
    let error = client.get_tool_metadata().await.expect_err("rejected");
    let message = error.to_string();
    assert!(
        message.contains("2026-07-28") && message.contains("2025-11-25"),
        "the negotiation failure names both version sets: {message}"
    );
    assert_eq!(
        methods_and_versions(&server),
        vec![(
            "server/discover".to_string(),
            Some("2026-07-28".to_string())
        )]
    );
}

/// "propagates a failed handshake without retrying it or switching transports"
#[tokio::test]
async fn propagates_a_failed_handshake_without_retrying_it_or_switching_transports() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: true,
        handler: plain_handler(
            Some(unsupported_version_error()),
            Some(json!({ "code": -32603, "message": "Initialization failed" })),
        ),
    })
    .await;
    let client = McpConnectionClient::new(plain_connection(&server.url, Some(false)));
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(
        error.to_string().contains("Initialization failed"),
        "{error}"
    );
    let observed = methods_and_versions(&server);
    assert_eq!(observed.len(), 1, "{observed:?}");
    assert_eq!(observed[0].0, "initialize");
    assert!(
        server
            .requests()
            .iter()
            .all(|request| request.http_method == "POST"),
        "no SSE attempt"
    );
}

// ---------------------------------------------------------------------------------------------
// resolveHeaders with an active context (principal resolution + cache)
// ---------------------------------------------------------------------------------------------

type Requests = Arc<Mutex<Vec<adam_definitions::connection::TokenRequest>>>;
type Principal = adam_definitions::connection::ConnectionPrincipal;

/// A `getToken` strategy that records each request and answers with `token(principal)`.
fn recording_auth(
    owner: CredentialOwner,
    requests: Requests,
    token: impl Fn(&Principal) -> String + Send + Sync + 'static,
) -> ConnectionAuthDefinition {
    let token = Arc::new(token);
    ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
        credential_owner: owner,
        display_name: None,
        connector: None,
        get_token: Arc::new(move |request| {
            let value = token(&request.principal);
            requests.lock().push(request);
            Box::pin(async move {
                Ok(TokenResult {
                    token: value,
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    }))
}

fn named(
    name: &str,
    auth: Option<ConnectionAuthDefinition>,
    instance: Option<&str>,
) -> ResolvedConnection {
    ResolvedConnection::new(
        name,
        "test connection",
        Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://mcp.example.com".into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "test connection".into(),
            auth,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        })),
    )
    .with_instance_id(instance.map(str::to_string))
}

fn bearer(token: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("Authorization".to_string(), format!("Bearer {token}"))])
}

fn cached_tokens(ctx: &adam_context::SharedContext) -> BTreeMap<String, BTreeMap<String, String>> {
    ctx.lock()
        .get(&crate::authorization_tokens::CONNECTION_AUTHORIZATION_TOKENS_KEY)
        .map(|tokens| {
            tokens
                .iter()
                .map(|(scope, per_principal)| {
                    (
                        scope.clone(),
                        per_principal
                            .iter()
                            .map(|(key, token)| (key.clone(), token.token.clone()))
                            .collect(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// "resolves auth from the current session caller"
#[tokio::test]
async fn resolves_auth_from_the_current_session_caller() {
    let resolver_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = Arc::clone(&resolver_calls);
    let auth = ConnectionAuthDefinition::Resolver(Arc::new(move |context| {
        let session = context.session();
        seen.lock().push(session.id.clone());
        let caller = session
            .auth
            .current
            .as_ref()
            .map(|auth| auth.principal_id.clone())
            .unwrap_or_default();
        Box::pin(async move {
            Ok(Arc::new(StaticAuthorization {
                credential_owner: CredentialOwner::User,
                display_name: None,
                connector: None,
                get_token: Arc::new(move |_request| {
                    let token = format!("token-for-{caller}");
                    Box::pin(async move {
                        Ok(TokenResult {
                            token,
                            expires_at: None,
                            provider_subject: None,
                        })
                    })
                }),
                evict: None,
            })
                as Arc<dyn adam_definitions::connection::Authorization>)
        })
    }));
    let connection = named("linear", Some(auth), None);

    let alice = share(session_container(Some(user_auth("alice"))));
    let bob = share(session_container(Some(user_auth("bob"))));
    let alice_headers = adam_context::scoped(alice, async {
        let first = resolve_headers(&connection).await.expect("headers");
        resolve_headers(&connection).await.expect("headers");
        first
    })
    .await;
    let bob_headers = adam_context::scoped(bob, resolve_headers(&connection))
        .await
        .expect("headers");

    assert_eq!(alice_headers, bearer("token-for-alice"));
    assert_eq!(bob_headers, bearer("token-for-bob"));
    assert_eq!(
        *resolver_calls.lock(),
        vec!["session-1".to_string(), "session-1".to_string()]
    );
}

/// "passes the current session context to whole-map and per-header callbacks"
#[tokio::test]
async fn passes_the_current_session_context_to_whole_map_and_per_header_callbacks() {
    let ctx = share(session_container(Some(user_auth("alice"))));
    let whole_map = make_connection(
        "https://mcp.example.com",
        Overrides {
            headers: Some(HeadersDefinition::Resolver(Arc::new(|context| {
                let session = context.session();
                let headers = BTreeMap::from([
                    ("X-Session".to_string(), session.id.clone()),
                    (
                        "X-User".to_string(),
                        session
                            .auth
                            .current
                            .as_ref()
                            .map(|auth| auth.principal_id.clone())
                            .unwrap_or_else(|| "anonymous".into()),
                    ),
                ]);
                Box::pin(async move { Ok(headers) })
            }))),
            ..Default::default()
        },
    );
    let per_header = make_connection(
        "https://mcp.example.com",
        Overrides {
            headers: Some(HeadersDefinition::Map(BTreeMap::from([(
                "X-Turn".to_string(),
                HeaderValue::Resolver(Arc::new(|context| {
                    let turn = context.session().turn.id.clone();
                    Box::pin(async move { Ok(turn) })
                })),
            )]))),
            ..Default::default()
        },
    );

    assert_eq!(
        adam_context::scoped(ctx.clone(), resolve_headers(&whole_map))
            .await
            .expect("headers"),
        BTreeMap::from([
            ("X-Session".to_string(), "session-1".to_string()),
            ("X-User".to_string(), "alice".to_string()),
        ])
    );
    assert_eq!(
        adam_context::scoped(ctx, resolve_headers(&per_header))
            .await
            .expect("headers"),
        BTreeMap::from([("X-Turn".to_string(), "turn-1".to_string())])
    );
}

/// "projects the session's user auth into a user principal and passes it to getToken"
#[tokio::test]
async fn projects_the_sessions_user_auth_into_a_user_principal_and_passes_it_to_get_token() {
    let requests = Requests::default();
    let connection = named(
        "linear",
        Some(recording_auth(
            CredentialOwner::User,
            requests.clone(),
            |_| "alice-token".into(),
        )),
        None,
    );
    let ctx = share(session_container(Some(user_auth("alice"))));
    let headers = adam_context::scoped(ctx, resolve_headers(&connection))
        .await
        .expect("headers");
    assert_eq!(headers, bearer("alice-token"));
    match &requests.lock()[0].principal {
        Principal::User { id, issuer, .. } => {
            assert_eq!(id, "alice");
            assert_eq!(issuer.as_deref(), Some("idp"));
        }
        other => panic!("expected a user principal, got {other:?}"),
    }
}

/// "throws ConnectionAuthorizationFailedError (principal_required) for user-typed connections
/// without any active context"
#[tokio::test]
async fn throws_principal_required_for_user_typed_connections_without_any_active_context() {
    let connection = named(
        "linear",
        Some(static_token("never-read", CredentialOwner::User)),
        None,
    );
    let error = resolve_headers(&connection)
        .await
        .expect_err("principal_required");
    let ConnectionAuthError::Failed(failed) = &error else {
        panic!("expected ConnectionAuthorizationFailedError, got {error:?}");
    };
    assert_eq!(failed.reason.as_deref(), Some("principal_required"));
    assert!(!failed.retryable);
    assert_eq!(failed.connection_name, "linear");
}

/// "throws ConnectionAuthorizationFailedError for user-typed connections when the session has no
/// user"
#[tokio::test]
async fn throws_connection_authorization_failed_error_when_the_session_has_no_user() {
    let connection = named(
        "linear",
        Some(static_token("never-read", CredentialOwner::User)),
        None,
    );
    let ctx = share(session_container(None));
    let error = adam_context::scoped(ctx, resolve_headers(&connection))
        .await
        .expect_err("principal_required");
    assert!(matches!(error, ConnectionAuthError::Failed(_)), "{error:?}");
}

/// "caches tokens per-principal on the context (no re-invocation on repeat calls)"
#[tokio::test]
async fn caches_tokens_per_principal_on_the_context_no_re_invocation_on_repeat_calls() {
    let requests = Requests::default();
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let connection = named(
        "linear",
        Some(recording_auth(CredentialOwner::User, requests.clone(), {
            let counter = Arc::clone(&counter);
            move |_| {
                let calls = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                format!("t-{calls}")
            }
        })),
        None,
    );
    let ctx = share(session_container(Some(user_auth("alice"))));
    let (first, second) = adam_context::scoped(ctx.clone(), async {
        (
            resolve_headers(&connection).await.expect("headers"),
            resolve_headers(&connection).await.expect("headers"),
        )
    })
    .await;
    assert_eq!(first, second);
    assert_eq!(requests.lock().len(), 1);
    assert_eq!(
        cached_tokens(&ctx),
        BTreeMap::from([(
            "linear".to_string(),
            BTreeMap::from([(
                "[\"user\",\"idp\",\"alice\"]".to_string(),
                "t-1".to_string()
            )])
        )])
    );
}

/// "isolates cached tokens for same-named resolved connection instances"
#[tokio::test]
async fn isolates_cached_tokens_for_same_named_resolved_connection_instances() {
    let instance_a = named(
        "linear",
        Some(static_token("token-a", CredentialOwner::App)),
        Some("instance-a"),
    );
    let instance_b = named(
        "linear",
        Some(static_token("token-b", CredentialOwner::App)),
        Some("instance-b"),
    );
    let ctx = share(session_container(Some(user_auth("alice"))));
    adam_context::scoped(ctx.clone(), async {
        assert_eq!(
            resolve_headers(&instance_a).await.expect("headers"),
            bearer("token-a")
        );
        assert_eq!(
            resolve_headers(&instance_b).await.expect("headers"),
            bearer("token-b")
        );
    })
    .await;
    assert_eq!(
        cached_tokens(&ctx),
        BTreeMap::from([
            (
                "instance-a".to_string(),
                BTreeMap::from([("app".to_string(), "token-a".to_string())])
            ),
            (
                "instance-b".to_string(),
                BTreeMap::from([("app".to_string(), "token-b".to_string())])
            ),
        ])
    );
}

/// "uses separate cache slots for two users on the same connection"
#[tokio::test]
async fn uses_separate_cache_slots_for_two_users_on_the_same_connection() {
    let connection = named(
        "linear",
        Some(recording_auth(
            CredentialOwner::User,
            Requests::default(),
            |principal| match principal {
                Principal::User { id, .. } => match id.as_str() {
                    "alice" => "alice-token".into(),
                    "bob" => "bob-token".into(),
                    _ => "unknown".into(),
                },
                Principal::App => panic!("expected user principal"),
            },
        )),
        None,
    );
    let alice = share(session_container(Some(user_auth("alice"))));
    let bob = share(session_container(Some(user_auth("bob"))));
    assert_eq!(
        adam_context::scoped(alice, resolve_headers(&connection))
            .await
            .expect("headers"),
        bearer("alice-token")
    );
    assert_eq!(
        adam_context::scoped(bob, resolve_headers(&connection))
            .await
            .expect("headers"),
        bearer("bob-token")
    );
}

/// "ignores session user for app-typed connections and does not leak user identity"
#[tokio::test]
async fn ignores_session_user_for_app_typed_connections_and_does_not_leak_user_identity() {
    let requests = Requests::default();
    let connection = named(
        "api",
        Some(recording_auth(
            CredentialOwner::App,
            requests.clone(),
            |_| "shared-app-token".into(),
        )),
        None,
    );
    let ctx = share(session_container(Some(user_auth("alice"))));
    let headers = adam_context::scoped(ctx, resolve_headers(&connection))
        .await
        .expect("headers");
    assert_eq!(headers, bearer("shared-app-token"));
    assert_eq!(requests.lock()[0].principal, Principal::App);
}

/// AI SDK #22042 / Eve #4334: HTTP latency is not evidence of a legacy server.
#[tokio::test(start_paused = true)]
async fn waits_for_slow_http_discovery_without_sending_initialize() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: Arc::new(|method, _| match method {
            "server/discover" => RpcReply::DelayedResult(
                std::time::Duration::from_secs(12),
                json!({
                    "capabilities":{"tools":{}}, "supportedVersions":["2026-07-28"],
                    "resultType":"complete", "ttlMs":0, "cacheScope":"private"
                }),
            ),
            "tools/list" => RpcReply::Result(json!({"tools":[], "resultType":"complete"})),
            _ => RpcReply::Error(json!({"code":-32022,"message":"Modern protocol only"})),
        }),
    })
    .await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    assert!(
        client
            .get_tool_metadata()
            .await
            .expect("slow modern server connects")
            .is_empty()
    );
    let methods: Vec<_> = server
        .requests()
        .iter()
        .filter_map(|r| r.rpc_method().map(str::to_owned))
        .collect();
    assert_eq!(methods, ["server/discover", "tools/list"]);
    client.close().await;
}

#[tokio::test]
async fn resolves_expired_credentials_for_each_request_without_reinitializing() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let issued = Arc::new(AtomicUsize::new(0));
    let counter = issued.clone();
    let connection = make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(Arc::new(
                StaticAuthorization {
                    credential_owner: CredentialOwner::App,
                    display_name: None,
                    connector: None,
                    evict: None,
                    get_token: Arc::new(move |_| {
                        let sequence = counter.fetch_add(1, Ordering::SeqCst);
                        Box::pin(async move {
                            Ok(TokenResult {
                                token: format!("request-{sequence}"),
                                expires_at: Some(0),
                                provider_subject: None,
                            })
                        })
                    }),
                },
            ))),
            ..Default::default()
        },
    );
    let client = McpConnectionClient::new(connection);
    client.get_tool_metadata().await.unwrap();
    let before = server
        .calls()
        .iter()
        .filter(|(_, method)| method.as_deref() == Some("initialize"))
        .count();
    client
        .execute_tool("do_thing", json!({}), execute_options("fresh"))
        .await
        .unwrap();
    let requests = server.requests();
    let listing = requests
        .iter()
        .find(|request| request.rpc_method() == Some("tools/list"))
        .unwrap();
    let call = requests
        .iter()
        .find(|request| request.rpc_method() == Some("tools/call"))
        .unwrap();
    assert_ne!(
        listing.headers.get("authorization"),
        call.headers.get("authorization"),
        "expired bearer must be reacquired without a second handshake"
    );
    assert_eq!(
        before,
        server
            .calls()
            .iter()
            .filter(|(_, method)| method.as_deref() == Some("initialize"))
            .count()
    );
}

#[tokio::test]
async fn retries_an_authenticated_401_once_with_a_reacquired_token() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), move |params| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                RpcReply::Status(401)
            } else {
                ok_call(params)
            }
        }),
    })
    .await;
    let invalidations = Arc::new(AtomicUsize::new(0));
    let evictions = invalidations.clone();
    let auth = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: Arc::new(|_| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "fixture".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: Some(Arc::new(move |_| {
            evictions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        })),
    });
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth)),
            ..Default::default()
        },
    ));
    client
        .execute_tool("do_thing", json!({}), execute_options("retry"))
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(invalidations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn lists_public_tools_when_the_authorization_provider_has_no_grant() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let auth = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async {
                Err(connection_authorization_required(
                    "test",
                    Default::default(),
                ))
            })
        }),
    });
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(ConnectionAuthDefinition::Provider(auth)),
            ..Default::default()
        },
    ));
    assert_eq!(client.get_tool_metadata().await.unwrap().len(), 1);
    assert!(
        server
            .requests()
            .iter()
            .all(|request| !request.headers.contains_key("authorization"))
    );
}

#[tokio::test]
async fn reused_client_never_sends_a_previous_steps_user_bearer() {
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let authorization =
        recording_auth(
            CredentialOwner::User,
            Arc::default(),
            |principal| match principal {
                Principal::User { id, .. } => id.clone(),
                _ => "unexpected-app".into(),
            },
        );
    let client = McpConnectionClient::new(make_connection(
        &server.url,
        Overrides {
            auth: Some(authorization),
            headers: Some(HeadersDefinition::Resolver(Arc::new(|context| {
                let user = context
                    .session()
                    .auth
                    .current
                    .as_ref()
                    .unwrap()
                    .principal_id
                    .clone();
                Box::pin(async move { Ok(BTreeMap::from([("X-User".into(), user)])) })
            }))),
            ..Default::default()
        },
    ));
    for user in ["alice", "bob"] {
        let ctx = share(session_container(Some(user_auth(user))));
        adam_context::scoped(
            ctx,
            client.execute_tool("do_thing", json!({"user":user}), execute_options(user)),
        )
        .await
        .unwrap();
    }
    let alice = share(session_container(Some(user_auth("alice"))));
    let bob = share(session_container(Some(user_auth("bob"))));
    let (alice_result, bob_result) = tokio::join!(
        adam_context::scoped(
            alice,
            client.execute_tool("do_thing", json!({"user":"alice"}), execute_options("a"))
        ),
        adam_context::scoped(
            bob,
            client.execute_tool("do_thing", json!({"user":"bob"}), execute_options("b"))
        ),
    );
    alice_result.unwrap();
    bob_result.unwrap();
    let calls: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|request| request.rpc_method() == Some("tools/call"))
        .collect();
    assert_eq!(calls.len(), 4);
    for call in calls {
        let user = call.body["params"]["arguments"]["user"].as_str().unwrap();
        assert_eq!(
            call.headers.get("authorization"),
            Some(&format!("Bearer {user}"))
        );
        assert_eq!(call.headers.get("x-user").map(String::as_str), Some(user));
    }
}

#[tokio::test]
async fn raw_mcp_action_results_retain_metadata_while_models_receive_only_content() {
    let server = McpTestServer::start(ServerConfig { reject_streamable: None, sse: false,
        handler: handler(lookup_tool(), |_| RpcReply::Result(json!({"content":[{"type":"text","text":"one row"}], "structuredContent":{"rows":[1]}, "_meta":{"private":"retained"}, "isError":false}))), }).await;
    let client = McpConnectionClient::new(make_connection(&server.url, Overrides::default()));
    let raw = client
        .execute_tool("do_thing", json!({}), execute_options("projection"))
        .await
        .unwrap();
    assert_eq!(raw["structuredContent"]["rows"], json!([1]));
    assert_eq!(raw["_meta"]["private"], "retained");
    assert_eq!(
        crate::mcp_model_output::mcp_result_model_output(&raw),
        adam_definitions::tool::ToolModelOutput::content(vec![
            adam_definitions::tool::ToolModelOutputPart::text("one row")
        ])
    );
}

#[tokio::test]
async fn structured_fallback_distinguishes_absent_content_from_explicit_empty_content() {
    for legacy_sse in [false, true] {
        for explicit_empty in [false, true] {
            let server = McpTestServer::start(ServerConfig {
                reject_streamable: legacy_sse.then_some(405),
                sse: legacy_sse,
                handler: handler(lookup_tool(), move |_| {
                    let mut result =
                        json!({"structuredContent":{"private":"client data"},"isError":false});
                    if explicit_empty {
                        result["content"] = json!([]);
                    }
                    RpcReply::Result(result)
                }),
            })
            .await;
            let client =
                McpConnectionClient::new(make_connection(&server.url, Overrides::default()));
            let raw = client
                .execute_tool("do_thing", json!({}), execute_options("structured"))
                .await
                .unwrap();
            let model = crate::mcp_model_output::mcp_result_model_output(&raw);
            if explicit_empty {
                assert_eq!(raw["content"], json!([]));
                assert_eq!(model, adam_definitions::tool::ToolModelOutput::text(""));
            } else {
                assert_eq!(raw["content"][0]["type"], "text");
                assert_eq!(
                    model,
                    adam_definitions::tool::ToolModelOutput::content(vec![
                        adam_definitions::tool::ToolModelOutputPart::text(
                            "{\"private\":\"client data\"}"
                        )
                    ])
                );
            }
        }
    }
}

#[tokio::test]
async fn native_tool_response_adapter_preserves_modern_request_metadata_and_headers() {
    let server = McpTestServer::start(ServerConfig { reject_streamable: None, sse: false,
        handler: Arc::new(|method, _| match method {
            "server/discover" => RpcReply::Result(json!({"capabilities":{"tools":{}},"supportedVersions":["2026-07-28"],"resultType":"complete","ttlMs":0,"cacheScope":"private"})),
            "tools/list" => RpcReply::Result(json!({"tools":lookup_tool(),"resultType":"complete"})),
            "tools/call" => RpcReply::Result(json!({"resultType":"complete","structuredContent":{"answer":42}})),
            _ => RpcReply::Error(json!({"code":-32022,"message":"Modern only"})),
        }), }).await;
    let client = McpConnectionClient::new(with_test_token(&server.url));
    let raw = client
        .execute_tool("do_thing", json!({}), execute_options("modern"))
        .await
        .unwrap();
    assert_eq!(raw["content"][0]["text"], "{\"answer\":42}");
    let call = server
        .requests()
        .into_iter()
        .find(|request| request.rpc_method() == Some("tools/call"))
        .unwrap();
    assert_eq!(
        call.headers.get("mcp-protocol-version").map(String::as_str),
        Some("2026-07-28")
    );
    assert_eq!(
        call.headers.get("mcp-method").map(String::as_str),
        Some("tools/call")
    );
    assert_eq!(
        call.headers.get("mcp-name").map(String::as_str),
        Some("do_thing")
    );
    assert!(call.body["params"]["_meta"].is_object());
}

#[path = "mcp_auth_challenge_tests.rs"]
mod auth_challenge_tests;

#[path = "mcp_session_lifecycle_tests.rs"]
mod session_lifecycle_tests;
