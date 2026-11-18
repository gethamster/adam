//! Cases adapted from eve `internal/mcp/streamable-http-server.test.ts`.
//!
//! eve's echo tool uses `z.strictObject({ value: z.number() })`; here it is the equivalent JSON
//! Schema. eve's `vi.fn` call spy is a recorded argument list. eve's `jsonRpcResponse` reads a
//! JSON body or the first SSE `data:` event, as here: 2025-era request-bearing POSTs are
//! answered over SSE. The three trailing cases are adam-only: they pin
//! the SDK behavior eve inherits from `createMcpHandler({ legacy: "stateless" })` (SSE framing
//! and the `405` for DELETE), which eve's own suite exercises only through `jsonRpcResponse`.

use std::sync::{Arc, Mutex};

use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome};
use adam_protocol::SessionAuthContext;
use http::{Method, StatusCode};
use rmcp::model::Tool;
use serde_json::{Map as JsonObject, Value as JsonValue, json};
use url::Url;

use super::*;

const MCP_PROTOCOL_VERSION_META_KEY: &str = "io.modelcontextprotocol/protocolVersion";

fn auth() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".to_string(),
        issuer: None,
        principal_id: "alice".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }
}

fn request_with(body: Vec<u8>, headers: &[(&'static str, &str)]) -> ChannelRequest {
    let mut request = ChannelRequest::new(
        Method::POST,
        Url::parse("https://agent.example/mcp").unwrap(),
    )
    .with_header("accept", "application/json, text/event-stream")
    .with_header("content-type", "application/json")
    .with_body(body);
    for (name, value) in headers {
        request = request.with_header(name, value);
    }
    request
}

fn request(body: &JsonValue, headers: &[(&'static str, &str)]) -> ChannelRequest {
    request_with(serde_json::to_vec(body).unwrap(), headers)
}

fn negotiated_request(mut body: JsonValue, headers: &[(&'static str, &str)]) -> ChannelRequest {
    let method = body["method"].as_str().unwrap().to_owned();
    let params = body
        .as_object_mut()
        .unwrap()
        .entry("params")
        .or_insert(json!({}));
    params["_meta"] = json!({
        MCP_PROTOCOL_VERSION_META_KEY: "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name":"adam-test", "version":"1"},
    });
    let name = params
        .get("name")
        .or_else(|| params.get("uri"))
        .and_then(JsonValue::as_str)
        .map(str::to_owned);
    let mut standard = vec![
        ("mcp-protocol-version", "2026-07-28"),
        ("mcp-method", method.as_str()),
    ];
    if let Some(name) = name.as_deref() {
        standard.push(("mcp-name", name));
    }
    standard.extend_from_slice(headers);
    request(&body, &standard)
}

/// Runs the handler and buffers a streamed (SSE) body, keeping status and headers, so the cases
/// can read a response the way eve's tests read a Fetch `Response`.
trait HandleBuffered {
    async fn handle_buffered(&self, request: ChannelRequest) -> ChannelResponse;
}

impl HandleBuffered for McpStreamableHttpServer {
    async fn handle_buffered(&self, request: ChannelRequest) -> ChannelResponse {
        buffered(self.handle(request).await).await
    }
}

async fn buffered(response: ChannelResponse) -> ChannelResponse {
    let status = response.status;
    let headers = response.headers.clone();
    let body = response.collect_body().await.expect("response body");
    let mut buffered = ChannelResponse::new(status).with_body(body);
    buffered.headers = headers;
    buffered
}

/// eve's `jsonRpcResponse`: a JSON body, or the first `data:` event of an SSE body.
fn json_rpc_response(response: &ChannelResponse) -> JsonValue {
    let event_stream = response
        .header("content-type")
        .is_some_and(|value| value.contains("text/event-stream"));
    if !event_stream {
        return response.body_json().expect("JSON-RPC body");
    }
    let text = String::from_utf8(response.body_bytes().to_vec()).expect("UTF-8 SSE body");
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("MCP SSE response did not contain a data event.");
    serde_json::from_str(data).expect("JSON-RPC SSE event")
}

/// Asserts every key in `expected` is present in `actual` with a matching value, recursively
/// (vitest's `toMatchObject`: arrays must match element for element).
fn assert_match(actual: &JsonValue, expected: &JsonValue) {
    fn matches(actual: &JsonValue, expected: &JsonValue) -> bool {
        match (actual, expected) {
            (JsonValue::Object(actual), JsonValue::Object(expected)) => expected
                .iter()
                .all(|(key, value)| actual.get(key).is_some_and(|found| matches(found, value))),
            (JsonValue::Array(actual), JsonValue::Array(expected)) => {
                actual.len() == expected.len()
                    && actual
                        .iter()
                        .zip(expected)
                        .all(|(found, value)| matches(found, value))
            }
            _ => actual == expected,
        }
    }
    assert!(
        matches(actual, expected),
        "{actual:#} does not match {expected:#}"
    );
}

fn fixed_auth() -> McpAuthenticateFn {
    Arc::new(|_request| Box::pin(async { Outcome::Value(Some(auth())) }))
}

fn tool_definition(name: &str, description: Option<&str>, input_schema: JsonValue) -> Tool {
    let schema = Arc::new(input_schema.as_object().unwrap().clone());
    let mut tool = Tool::new(name.to_string(), String::new(), schema);
    tool.description = description.map(|value| value.to_string().into());
    tool
}

fn strict_empty_object() -> JsonValue {
    json!({ "type": "object", "properties": {}, "additionalProperties": false })
}

type Calls = Arc<Mutex<Vec<(JsonObject<String, JsonValue>, McpToolContext)>>>;

struct TestServer {
    calls: Calls,
    handle: McpStreamableHttpServer,
}

fn server() -> TestServer {
    let calls: Calls = Arc::default();
    let recorded = calls.clone();
    let echo = define_mcp_tool(
        tool_definition(
            "echo",
            Some("Echoes input."),
            json!({
                "type": "object",
                "properties": { "value": { "type": "number" } },
                "required": ["value"],
                "additionalProperties": false,
            }),
        ),
        move |input, context| {
            recorded.lock().unwrap().push((input.clone(), context));
            async move {
                Ok(CallToolResult::success(vec![ContentBlock::text(
                    serde_json::to_string(&input).unwrap(),
                )]))
            }
        },
    );
    TestServer {
        calls,
        handle: create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
            authenticate: fixed_auth(),
            instructions: None,
            name: "eve-test".into(),
            tools: vec![echo],
            version: "0.0.0".into(),
        })
        .unwrap(),
    }
}

fn single_tool_server<F, Fut>(name: &str, call: F) -> McpStreamableHttpServer
where
    F: Fn(JsonObject<String, JsonValue>, McpToolContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<McpCallToolResult, crate::BoxError>> + Send + 'static,
{
    create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        authenticate: fixed_auth(),
        instructions: None,
        name: "eve-test".into(),
        tools: vec![define_mcp_tool(
            tool_definition(name, None, strict_empty_object()),
            call,
        )],
        version: "0.0.0".into(),
    })
    .unwrap()
}

fn initialize_body(protocol_version: &str) -> JsonValue {
    json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "initialize",
        "params": {
            "capabilities": {},
            "clientInfo": { "name": "eve-test-client", "version": "0.0.0" },
            "protocolVersion": protocol_version,
        },
    })
}

#[tokio::test]
async fn advertises_only_implemented_revisions_and_lists_tools() {
    let TestServer { handle, .. } = server();
    let discovered = handle
        .handle_buffered(negotiated_request(
            json!({ "id": 1, "jsonrpc": "2.0", "method": "server/discover" }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&discovered),
        &json!({ "id": 1, "result": { "supportedVersions": [MCP_PROTOCOL_VERSION] } }),
    );

    let listed = handle
        .handle_buffered(negotiated_request(
            json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list" }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&listed),
        &json!({ "result": { "tools": [{ "name": "echo" }] } }),
    );
}

#[tokio::test]
async fn rejects_future_protocol_envelopes_with_supported_revision_details() {
    let handle = server().handle;
    for method in ["server/discover", "tools/list", "resources/list"] {
        let response = handle
            .handle_buffered(request(
                &json!({"id": 1, "jsonrpc": "2.0", "method": method,
                "params": {"_meta": {MCP_PROTOCOL_VERSION_META_KEY: "2027-01-01"}}}),
                &[("mcp-protocol-version", "2027-01-01")],
            ))
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        let body = json_rpc_response(&response);
        assert_eq!(body["error"]["code"], -32_022);
        assert_eq!(
            body["error"]["data"]["supported"],
            json!(SUPPORTED_PROTOCOL_VERSIONS)
        );
    }
}

#[tokio::test]
async fn newer_native_client_negotiates_implemented_revision_before_listing() {
    let resource =
        crate::McpUiResource::new("ui://system/work.html", "System work", "<html></html>").unwrap();
    let handle = server().handle.with_ui_resource(resource);
    let initialized = handle
        .handle_buffered(request(&initialize_body("2026-07-28"), &[]))
        .await;
    let result = json_rpc_response(&initialized);
    assert_eq!(result["result"]["protocolVersion"], "2025-11-25");
    for (method, field) in [("tools/list", "tools"), ("resources/list", "resources")] {
        let listed = handle
            .handle_buffered(request(
                &json!({"jsonrpc": "2.0", "id": 2, "method": method}),
                &[("mcp-protocol-version", "2025-11-25")],
            ))
            .await;
        assert_eq!(listed.status, StatusCode::OK);
        let body = json_rpc_response(&listed);
        assert!(
            body["result"][field]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        );
        assert!(body["result"].get("resultType").is_none());
    }
    let called = handle
        .handle_buffered(request(
            &json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "echo", "arguments": {"value": 42}}}),
            &[("mcp-protocol-version", "2025-11-25")],
        ))
        .await;
    assert_eq!(called.status, StatusCode::OK);
    assert!(json_rpc_response(&called)["result"]["content"].is_array());
}

#[tokio::test]
async fn preserves_each_supported_requested_revision() {
    let handle = server().handle;
    for version in SUPPORTED_PROTOCOL_VERSIONS
        .iter()
        .filter(|version| **version != MCP_PROTOCOL_VERSION)
    {
        let response = handle
            .handle_buffered(request(&initialize_body(version), &[]))
            .await;
        assert_eq!(
            json_rpc_response(&response)["result"]["protocolVersion"],
            *version
        );
    }
}

#[tokio::test]
async fn rejects_newer_native_list_version_without_modern_envelope() {
    let resource =
        crate::McpUiResource::new("ui://system/work.html", "System work", "<html></html>").unwrap();
    let handle = server().handle.with_ui_resource(resource);
    for method in ["tools/list", "resources/list"] {
        let response = handle
            .handle_buffered(request(
                &json!({"jsonrpc": "2.0", "id": 2, "method": method}),
                &[("mcp-protocol-version", "2026-07-28")],
            ))
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert_eq!(json_rpc_response(&response)["error"]["code"], -32_602);
    }
}

#[tokio::test]
async fn keeps_stateless_compatibility_with_2025_clients() {
    let TestServer { handle, .. } = server();
    let initialized = handle
        .handle_buffered(request(&initialize_body(MCP_LEGACY_PROTOCOL_VERSION), &[]))
        .await;
    assert_match(
        &json_rpc_response(&initialized),
        &json!({
            "id": 1,
            "result": {
                "capabilities": { "tools": { "listChanged": false } },
                "protocolVersion": MCP_LEGACY_PROTOCOL_VERSION,
                "serverInfo": { "name": "eve-test", "version": "0.0.0" },
            },
        }),
    );
    assert_eq!(initialized.header("mcp-session-id"), None);

    let listed = handle
        .handle_buffered(request(
            &json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list" }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&listed),
        &json!({ "result": { "tools": [{ "name": "echo" }] } }),
    );
}

#[tokio::test]
async fn calls_negotiated_tools_with_authenticated_context_and_cancellation() {
    let TestServer { calls, handle } = server();
    let response = handle
        .handle_buffered(negotiated_request(
            json!({
                "id": "call-1",
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "arguments": { "value": 42 }, "name": "echo" },
            }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&response),
        &json!({
            "id": "call-1",
            "result": { "content": [{ "text": "{\"value\":42}", "type": "text" }] },
        }),
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (input, context) = &calls[0];
    assert_eq!(JsonValue::Object(input.clone()), json!({ "value": 42 }));
    assert_eq!(context.auth, Some(auth()));
    assert!(!context.signal.is_cancelled());
}

#[tokio::test]
async fn enforces_the_advertised_tool_input_schema_before_dispatch() {
    let TestServer { calls, handle } = server();
    let response = handle
        .handle_buffered(negotiated_request(
            json!({
                "id": "invalid-call",
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "arguments": { "extra": true, "value": "not-a-number" }, "name": "echo" },
            }),
            &[],
        ))
        .await;

    let body = json_rpc_response(&response);
    assert_match(
        &body,
        &json!({ "id": "invalid-call", "result": { "isError": true } }),
    );
    let text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("Invalid arguments for tool echo"), "{text}");
    assert_eq!(
        body["result"]["structuredContent"]["error"]["code"],
        "invalid_input"
    );
    assert_eq!(body["result"]["content"][0]["type"], "text");
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn returns_structured_operation_errors_for_expected_tool_failures() {
    let handle = single_tool_server("conflicting", |_input, _context| async {
        Err(Box::new(McpToolOperationError::new(
            McpToolOperationErrorCode::Conflict,
            "Invocation is not waiting for input.",
        )) as crate::BoxError)
    });

    for request_ in [
        negotiated_request(
            json!({
                "id": "negotiated",
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "arguments": {}, "name": "conflicting" },
            }),
            &[],
        ),
        request(
            &json!({
                "id": "legacy",
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "arguments": {}, "name": "conflicting" },
            }),
            &[],
        ),
    ] {
        assert_match(
            &json_rpc_response(&handle.handle_buffered(request_).await),
            &json!({
                "result": {
                    "content": [{ "text": "Invocation is not waiting for input.", "type": "text" }],
                    "isError": true,
                    "structuredContent": {
                        "error": {
                            "code": "conflict",
                            "message": "Invocation is not waiting for input.",
                            "retryable": true,
                        },
                    },
                },
            }),
        );
    }
}

#[tokio::test]
async fn sanitizes_unexpected_tool_failures_behind_an_error_id() {
    let handle = single_tool_server("exploding", |_input, _context| async {
        Err("ECONNREFUSED 10.0.0.7:5432 while reading secret=abc".into())
    });

    let body = json_rpc_response(
        &handle
            .handle_buffered(negotiated_request(
                json!({
                    "id": "boom",
                    "jsonrpc": "2.0",
                    "method": "tools/call",
                    "params": { "arguments": {}, "name": "exploding" },
                }),
                &[],
            ))
            .await,
    );
    let result = &body["result"];
    assert_eq!(result["isError"], true);
    assert_match(
        &result["structuredContent"]["error"],
        &json!({ "code": "internal", "retryable": false }),
    );
    let error_id = result["structuredContent"]["error"]["errorId"]
        .as_str()
        .expect("errorId is a string");
    let serialized = result.to_string();
    assert!(!serialized.contains("ECONNREFUSED"));
    assert!(!serialized.contains("secret="));
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(error_id)
    );
}

#[tokio::test]
async fn returns_json_rpc_errors_and_acknowledges_notifications() {
    let TestServer { handle, .. } = server();
    let unknown = handle
        .handle_buffered(negotiated_request(
            json!({ "id": 3, "jsonrpc": "2.0", "method": "unknown" }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&unknown),
        &json!({
            "error": { "code": -32601, "message": "Method not found" },
            "id": 3,
            "jsonrpc": "2.0",
        }),
    );

    let notification = handle
        .handle_buffered(request(
            &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            &[
                ("mcp-method", "notifications/initialized"),
                ("mcp-protocol-version", MCP_PROTOCOL_VERSION),
            ],
        ))
        .await;
    assert_eq!(notification.status, StatusCode::ACCEPTED);
    assert!(notification.body_bytes().is_empty());
}

#[tokio::test]
async fn authenticates_before_transport_handling() {
    let handle = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        authenticate: Arc::new(|_request| {
            Box::pin(async {
                Outcome::Response(ChannelResponse::new(StatusCode::UNAUTHORIZED).with_header(
                    "www-authenticate",
                    "Bearer resource_metadata=\"https://agent.example/.well-known/oauth-protected-resource\"",
                ))
            })
        }),
        instructions: None,
        name: "test".into(),
        tools: vec![],
        version: "0".into(),
    })
    .unwrap();

    let unauthorized = handle
        .handle_buffered(request(&json!("not relevant"), &[]))
        .await;
    assert_eq!(unauthorized.status, StatusCode::UNAUTHORIZED);
    assert!(
        unauthorized
            .header("www-authenticate")
            .unwrap()
            .contains("resource_metadata=")
    );

    let streamed = handle
        .handle_buffered(ChannelRequest::new(
            Method::GET,
            Url::parse("https://agent.example/mcp").unwrap(),
        ))
        .await;
    assert_eq!(streamed.status, StatusCode::UNAUTHORIZED);

    let deleted = handle
        .handle_buffered(ChannelRequest::new(
            Method::DELETE,
            Url::parse("https://agent.example/mcp").unwrap(),
        ))
        .await;
    assert_eq!(deleted.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn does_not_open_a_process_local_session_for_authenticated_get() {
    let response = server()
        .handle
        .handle_buffered(
            ChannelRequest::new(
                Method::GET,
                Url::parse("https://agent.example/mcp").unwrap(),
            )
            .with_header("accept", "text/event-stream"),
        )
        .await;

    assert_eq!(response.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn enforces_streamable_http_media_types() {
    let response = server()
        .handle
        .handle_buffered(request(
            &initialize_body(MCP_LEGACY_PROTOCOL_VERSION),
            &[("accept", "application/json")],
        ))
        .await;

    assert_eq!(response.status, StatusCode::NOT_ACCEPTABLE);
    assert_match(
        &json_rpc_response(&response),
        &json!({ "error": { "code": -32000 } }),
    );
}

#[tokio::test]
async fn bounds_every_post_body_before_the_transport_reads_it() {
    let TestServer { calls, handle } = server();
    let padding = "x".repeat(MCP_REQUEST_BODY_MAX_BYTES + 1);
    let oversized = [
        // Legacy-era request without a protocol version header.
        request(
            &json!({ "id": 1, "jsonrpc": "2.0", "method": "tools/list", "params": { "padding": padding } }),
            &[],
        ),
        // Legacy-era request that declares the 2025 header.
        request(
            &json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list", "params": { "padding": padding } }),
            &[("mcp-protocol-version", MCP_LEGACY_PROTOCOL_VERSION)],
        ),
        // Modern-era request with a complete envelope and header.
        negotiated_request(
            json!({
                "id": 3,
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "arguments": { "value": 1, "padding": padding }, "name": "echo" },
            }),
            &[],
        ),
    ];

    for oversized_request in oversized {
        let response = handle.handle_buffered(oversized_request).await;
        assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_match(
            &json_rpc_response(&response),
            &json!({
                "error": { "code": -32_000, "message": "Request body too large" },
                "id": null,
                "jsonrpc": "2.0",
            }),
        );
    }
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fails_fast_on_an_oversized_declared_content_length() {
    let TestServer { handle, .. } = server();
    let declared = (MCP_REQUEST_BODY_MAX_BYTES + 1).to_string();
    let response = handle
        .handle_buffered(request(
            &json!({ "id": 1, "jsonrpc": "2.0", "method": "tools/list" }),
            &[
                ("content-length", declared.as_str()),
                ("mcp-protocol-version", MCP_PROTOCOL_VERSION),
            ],
        ))
        .await;
    assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn rejects_malformed_json_on_every_post_path_with_a_parse_error() {
    let TestServer { handle, .. } = server();
    let response = handle
        .handle_buffered(request_with(
            b"{not json".to_vec(),
            &[("mcp-protocol-version", MCP_PROTOCOL_VERSION)],
        ))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert_match(
        &json_rpc_response(&response),
        &json!({ "error": { "code": -32_700 } }),
    );
}

#[test]
fn rejects_duplicate_tool_names_at_construction() {
    let tool = define_mcp_tool(
        tool_definition("duplicate", None, strict_empty_object()),
        |_input, _context| async { Ok(CallToolResult::success(vec![])) },
    );
    let error = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        authenticate: fixed_auth(),
        instructions: None,
        name: "test".into(),
        tools: vec![tool.clone(), tool],
        version: "0".into(),
    })
    .err()
    .expect("duplicate names are rejected");
    assert!(error.to_string().contains("MCP tool names must be unique"));
}

#[tokio::test]
async fn answers_request_bearing_2025_posts_over_a_single_sse_message_event() {
    let TestServer { handle, .. } = server();
    let listed = handle
        .handle_buffered(request(
            &json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list" }),
            &[],
        ))
        .await;

    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(listed.header("content-type"), Some("text/event-stream"));
    assert_eq!(
        listed.header("cache-control"),
        Some("no-cache, no-transform")
    );
    assert_eq!(listed.header("mcp-session-id"), None);
    let body = String::from_utf8(listed.body_bytes().to_vec()).unwrap();
    let data = body
        .strip_prefix("event: message\ndata: ")
        .and_then(|rest| rest.strip_suffix("\n\n"))
        .unwrap_or_else(|| panic!("one SSE message frame: {body:?}"));
    assert_match(
        &serde_json::from_str(data).unwrap(),
        &json!({ "id": 2, "jsonrpc": "2.0", "result": { "tools": [{ "name": "echo" }] } }),
    );

    // Validation-rung rejections keep their JSON status on the 2025 path.
    let rejected = handle
        .handle_buffered(request(&json!({ "id": 3, "jsonrpc": "2.0" }), &[]))
        .await;
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    assert_eq!(rejected.header("content-type"), Some("application/json"));
}

#[tokio::test]
async fn answers_modern_posts_as_json_with_complete_results() {
    let TestServer { handle, .. } = server();
    let listed = handle
        .handle_buffered(negotiated_request(
            json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list" }),
            &[],
        ))
        .await;

    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(listed.header("content-type"), Some("application/json"));
    assert_match(
        &json_rpc_response(&listed),
        &json!({ "id": 2, "result": { "resultType":"complete", "tools": [{ "name": "echo" }], "cacheScope":"private", "ttlMs":300000, "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"eve-test", "version":"0.0.0"}} } }),
    );
}

#[tokio::test]
async fn answers_authenticated_delete_as_a_stateless_method_not_allowed() {
    let response = server()
        .handle
        .handle_buffered(ChannelRequest::new(
            Method::DELETE,
            Url::parse("https://agent.example/mcp").unwrap(),
        ))
        .await;

    assert_eq!(response.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(response.header("allow"), None);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({
            "error": { "code": -32_000, "message": "Method not allowed." },
            "id": null,
            "jsonrpc": "2.0",
        })
    );
}

#[tokio::test]
async fn ui_resources_are_opt_in_and_read_only_by_exact_uri() {
    let plain = server().handle;
    let resource =
        crate::McpUiResource::new("ui://system/work.html", "System work", "<html></html>").unwrap();
    let enabled = server().handle.with_ui_resource(resource);
    let call = |method: &str, params: JsonValue| {
        negotiated_request(
            json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
            &[],
        )
    };
    let disabled = json_rpc_response(
        &plain
            .handle_buffered(call("resources/list", json!({})))
            .await,
    );
    assert_eq!(disabled["error"]["code"], -32601);
    let discovery = json_rpc_response(
        &enabled
            .handle_buffered(call("server/discover", json!({})))
            .await,
    );
    assert_eq!(
        discovery["result"]["capabilities"]["resources"]["listChanged"],
        false
    );
    let listed = json_rpc_response(
        &enabled
            .handle_buffered(call("resources/list", json!({})))
            .await,
    );
    assert_eq!(
        listed["result"]["resources"][0]["uri"],
        "ui://system/work.html"
    );
    let read = json_rpc_response(
        &enabled
            .handle_buffered(call(
                "resources/read",
                json!({"uri":"ui://system/work.html"}),
            ))
            .await,
    );
    assert_eq!(read["result"]["contents"][0]["text"], "<html></html>");
    assert_eq!(
        read["result"]["contents"][0]["mimeType"],
        "text/html;profile=mcp-app"
    );
    for uri in [
        "ui://system/other.html",
        "file:///etc/passwd",
        "https://example.com",
    ] {
        let failed = json_rpc_response(
            &enabled
                .handle_buffered(call("resources/read", json!({"uri":uri})))
                .await,
        );
        assert_eq!(failed["error"]["code"], -32002);
    }
    let tools = json_rpc_response(&enabled.handle_buffered(call("tools/list", json!({}))).await);
    assert_eq!(
        tools["result"]["tools"][0]["_meta"]["ui"]["resourceUri"],
        "ui://system/work.html"
    );
    assert_eq!(
        tools["result"]["tools"][0]["_meta"]["openai/outputTemplate"],
        "ui://system/work.html"
    );
}

#[tokio::test]
async fn ui_resources_require_the_same_authentication_as_tools() {
    let resource =
        crate::McpUiResource::new("ui://system/work.html", "System work", "<html></html>").unwrap();
    let server = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        name: "System".into(),
        version: "1".into(),
        instructions: None,
        tools: vec![],
        authenticate: Arc::new(|_| {
            Box::pin(async { Outcome::Response(ChannelResponse::new(StatusCode::UNAUTHORIZED)) })
        }),
    })
    .unwrap()
    .with_ui_resource(resource);
    for method in ["resources/list", "resources/read", "tools/list"] {
        let response = server.handle_buffered(negotiated_request(json!({"jsonrpc":"2.0","id":1,"method":method,"params":{"uri":"ui://system/work.html"}}), &[])).await;
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        assert!(response.body_bytes().is_empty());
    }
}

#[path = "streamable_http_modern_tests.rs"]
mod modern;

#[path = "streamable_http_validation_tests.rs"]
mod bounded_validation;
