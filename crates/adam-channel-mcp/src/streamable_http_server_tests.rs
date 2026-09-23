//! Cases ported 1:1 from eve `internal/mcp/streamable-http-server.test.ts`.
//!
//! eve's echo tool uses `z.strictObject({ value: z.number() })`; here it is the equivalent JSON
//! Schema. eve's `vi.fn` call spy is a recorded argument list. adam's server always answers with
//! a single JSON body, so eve's `jsonRpcResponse` SSE branch has no counterpart.

use std::sync::{Arc, Mutex};

use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome};
use adam_protocol::SessionAuthContext;
use http::{Method, StatusCode};
use rmcp::model::Tool;
use serde_json::{Map as JsonObject, Value as JsonValue, json};
use url::Url;

use super::*;

const MCP_PROTOCOL_VERSION_META_KEY: &str = "io.modelcontextprotocol/protocolVersion";
const MCP_CLIENT_INFO_META_KEY: &str = "io.modelcontextprotocol/clientInfo";
const MCP_CLIENT_CAPABILITIES_META_KEY: &str = "io.modelcontextprotocol/clientCapabilities";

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

fn modern_request(body: JsonValue, headers: &[(&'static str, &str)]) -> ChannelRequest {
    let method = body["method"].as_str().unwrap().to_string();
    let mut body = body;
    let mut params = body
        .get("params")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    let tool_name = params
        .get("name")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    params.insert(
        "_meta".into(),
        json!({
            MCP_CLIENT_CAPABILITIES_META_KEY: {},
            MCP_CLIENT_INFO_META_KEY: { "name": "eve-test-client", "version": "0.0.0" },
            MCP_PROTOCOL_VERSION_META_KEY: MCP_PROTOCOL_VERSION,
        }),
    );
    body["params"] = JsonValue::Object(params);
    let mut standard: Vec<(&'static str, &str)> = vec![
        ("mcp-method", method.as_str()),
        ("mcp-protocol-version", MCP_PROTOCOL_VERSION),
    ];
    if let Some(name) = tool_name.as_deref() {
        standard.push(("mcp-name", name));
    }
    standard.extend_from_slice(headers);
    request(&body, &standard)
}

fn json_rpc_response(response: &ChannelResponse) -> JsonValue {
    response.body_json().expect("JSON-RPC body")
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
async fn serves_mcp_2026_07_28_discovery_and_tools_without_initialize() {
    let TestServer { handle, .. } = server();
    let discovered = handle
        .handle(modern_request(
            json!({ "id": 1, "jsonrpc": "2.0", "method": "server/discover" }),
            &[],
        ))
        .await;
    assert_match(
        &json_rpc_response(&discovered),
        &json!({ "id": 1, "result": { "supportedVersions": [MCP_PROTOCOL_VERSION] } }),
    );

    let listed = handle
        .handle(modern_request(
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
async fn rejects_a_modern_post_without_mcp_protocol_version_as_header_mismatch() {
    let TestServer { handle, .. } = server();
    let response = handle
        .handle(request(
            &json!({
                "id": "missing-version",
                "jsonrpc": "2.0",
                "method": "server/discover",
                "params": {
                    "_meta": {
                        MCP_CLIENT_CAPABILITIES_META_KEY: {},
                        MCP_CLIENT_INFO_META_KEY: { "name": "eve-test-client", "version": "0.0.0" },
                        MCP_PROTOCOL_VERSION_META_KEY: MCP_PROTOCOL_VERSION,
                    },
                },
            }),
            &[("mcp-method", "server/discover")],
        ))
        .await;

    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    let body = json_rpc_response(&response);
    assert_match(
        &body,
        &json!({ "error": { "code": -32_020 }, "id": "missing-version", "jsonrpc": "2.0" }),
    );
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("MCP-Protocol-Version header is absent")
    );
}

#[tokio::test]
async fn leaves_malformed_and_unsupported_modern_envelopes_to_earlier_sdk_validation_rungs() {
    let TestServer { handle, .. } = server();
    let malformed = handle
        .handle(request(
            &json!({
                "id": "malformed-envelope",
                "jsonrpc": "2.0",
                "method": "server/discover",
                "params": { "_meta": { MCP_PROTOCOL_VERSION_META_KEY: MCP_PROTOCOL_VERSION } },
            }),
            &[("mcp-method", "server/discover")],
        ))
        .await;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_match(
        &json_rpc_response(&malformed),
        &json!({ "error": { "code": -32_602 }, "id": "malformed-envelope" }),
    );

    let unsupported = handle
        .handle(request(
            &json!({
                "id": "unsupported-version",
                "jsonrpc": "2.0",
                "method": "server/discover",
                "params": {
                    "_meta": {
                        MCP_CLIENT_CAPABILITIES_META_KEY: {},
                        MCP_CLIENT_INFO_META_KEY: { "name": "eve-test-client", "version": "0.0.0" },
                        MCP_PROTOCOL_VERSION_META_KEY: "2027-01-01",
                    },
                },
            }),
            &[("mcp-method", "server/discover")],
        ))
        .await;
    assert_eq!(unsupported.status, StatusCode::BAD_REQUEST);
    assert_match(
        &json_rpc_response(&unsupported),
        &json!({ "error": { "code": -32_022 }, "id": "unsupported-version" }),
    );
}

#[tokio::test]
async fn keeps_stateless_compatibility_with_2025_clients() {
    let TestServer { handle, .. } = server();
    let initialized = handle
        .handle(request(&initialize_body(MCP_LEGACY_PROTOCOL_VERSION), &[]))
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
        .handle(request(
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
async fn calls_modern_tools_with_authenticated_context_and_sdk_cancellation() {
    let TestServer { calls, handle } = server();
    let response = handle
        .handle(modern_request(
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
        .handle(modern_request(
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
    assert!(text.contains("Input validation error"), "{text}");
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
        modern_request(
            json!({
                "id": "modern",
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
            &json_rpc_response(&handle.handle(request_).await),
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
            .handle(modern_request(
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
        .handle(modern_request(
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
        .handle(request(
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

    let unauthorized = handle.handle(request(&json!("not relevant"), &[])).await;
    assert_eq!(unauthorized.status, StatusCode::UNAUTHORIZED);
    assert!(
        unauthorized
            .header("www-authenticate")
            .unwrap()
            .contains("resource_metadata=")
    );

    let streamed = handle
        .handle(ChannelRequest::new(
            Method::GET,
            Url::parse("https://agent.example/mcp").unwrap(),
        ))
        .await;
    assert_eq!(streamed.status, StatusCode::UNAUTHORIZED);

    let deleted = handle
        .handle(ChannelRequest::new(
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
        .handle(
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
        .handle(request(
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
        modern_request(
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
        let response = handle.handle(oversized_request).await;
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
        .handle(request(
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
        .handle(request_with(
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
