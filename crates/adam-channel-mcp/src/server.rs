//! Per-request MCP JSON-RPC dispatch (`createMcpStreamableHttpServer`, `createServer`,
//! `callTool` in `internal/mcp/streamable-http-server.ts`).
//!
//! adam's server is stateless per request rather than per connection (there is no
//! `McpServer`/session object to construct once and reuse): every POST is parsed, dispatched
//! against `initialize` / `server/discover` / `tools/list` / `tools/call` /
//! `notifications/initialized`, and
//! answered with a single JSON response body. eve's dual-era (2025 vs. 2026-07-28) legacy
//! compatibility shimming around the official TypeScript SDK's `createMcpHandler` is not
//! reproduced: that logic exists to work around a specific TS SDK version-negotiation gap
//! (`modelcontextprotocol/typescript-sdk#2589`), which does not apply to this from-scratch
//! dispatcher. GET returns 405 (this server never pushes server-initiated messages, so opening
//! a standalone SSE stream would never emit anything); DELETE is a no-op 204 (there is no
//! per-connection session to terminate).

use http::{Method, StatusCode};
use serde_json::{Value as JsonValue, json};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::RouteHandlerArgs;
use adam_protocol::SessionAuthContext;
use rmcp::model::{Implementation, InitializeResult, ProtocolVersion, ServerCapabilities};

use crate::tools;

/// Upper bound for any MCP POST body. Tool arguments are small JSON; the largest legitimate
/// payload is an `outputSchema`, itself capped at 64 KiB (`MCP_REQUEST_BODY_MAX_BYTES`).
pub const MCP_REQUEST_BODY_MAX_BYTES: usize = 1024 * 1024;

/// The per-request-envelope MCP revision (`MCP_PROTOCOL_VERSION`).
pub const MCP_PROTOCOL_VERSION: &str = "2026-07-28";
/// The connection-oriented revision older clients negotiate through `initialize`
/// (`MCP_LEGACY_PROTOCOL_VERSION`).
pub const MCP_LEGACY_PROTOCOL_VERSION: &str = "2025-11-25";

/// `createMcpStreamableHttpServer(options)(request)`: handles one already-authenticated MCP HTTP
/// request.
pub async fn handle_mcp_request(
    request: ChannelRequest,
    args: &RouteHandlerArgs,
    auth: SessionAuthContext,
    server_name: &str,
    server_version: &str,
    instructions: &str,
    agent_description: Option<&str>,
) -> ChannelResponse {
    match request.method {
        Method::DELETE => ChannelResponse::new(StatusCode::NO_CONTENT),
        Method::GET => method_not_allowed_response(),
        Method::POST => {
            handle_post(
                request,
                args,
                auth,
                server_name,
                server_version,
                instructions,
                agent_description,
            )
            .await
        }
        _ => method_not_allowed_response(),
    }
}

async fn handle_post(
    request: ChannelRequest,
    args: &RouteHandlerArgs,
    auth: SessionAuthContext,
    server_name: &str,
    server_version: &str,
    instructions: &str,
    agent_description: Option<&str>,
) -> ChannelResponse {
    if request.body.len() > MCP_REQUEST_BODY_MAX_BYTES {
        return request_body_too_large_response();
    }
    let body: JsonValue = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(_) => return invalid_json_response(),
    };
    let id = body.get("id").cloned().unwrap_or(JsonValue::Null);
    let Some(method) = body.get("method").and_then(JsonValue::as_str) else {
        return invalid_request_response(id);
    };

    match method {
        "initialize" => {
            let result =
                InitializeResult::new(ServerCapabilities::builder().enable_tools().build())
                    .with_protocol_version(ProtocolVersion::LATEST)
                    .with_server_info(Implementation::new(
                        server_name.to_string(),
                        server_version.to_string(),
                    ))
                    .with_instructions(instructions.to_string());
            json_rpc_success(id, serde_json::to_value(result).unwrap_or(JsonValue::Null))
        }
        // MCP 2026-07-28 clients discover the server per request instead of initializing a
        // connection; the answer carries the same server info and instructions.
        "server/discover" => json_rpc_success(
            id,
            json!({
                "capabilities": { "tools": { "listChanged": false } },
                "instructions": instructions,
                "serverInfo": { "name": server_name, "version": server_version },
                "supportedVersions": [MCP_PROTOCOL_VERSION, MCP_LEGACY_PROTOCOL_VERSION],
            }),
        ),
        "notifications/initialized" | "ping" => {
            // Notifications carry no `id` and get no response body in the wire protocol; a
            // bare 202 acknowledges receipt without a JSON-RPC envelope. `ping` is answered as
            // an empty success result for clients that send it as a request.
            if body.get("id").is_none() {
                ChannelResponse::new(StatusCode::ACCEPTED)
            } else {
                json_rpc_success(id, json!({}))
            }
        }
        "tools/list" => {
            let public_access = auth.authenticator == "none" && auth.principal_type == "anonymous";
            let tools = tools::invocation_tools(agent_description, public_access);
            json_rpc_success(id, json!({ "tools": tools }))
        }
        "tools/call" => {
            let Some(params) = body.get("params") else {
                return invalid_params_response(id, "params is required.");
            };
            let Some(name) = params.get("name").and_then(JsonValue::as_str) else {
                return invalid_params_response(id, "params.name is required.");
            };
            let empty = serde_json::Map::new();
            let arguments = params
                .get("arguments")
                .and_then(JsonValue::as_object)
                .unwrap_or(&empty);
            let result = tools::call_tool(name, arguments, args, &auth).await;
            json_rpc_success(id, serde_json::to_value(result).unwrap_or(JsonValue::Null))
        }
        other => method_not_found_response(id, other),
    }
}

fn json_rpc_success(id: JsonValue, result: JsonValue) -> ChannelResponse {
    ChannelResponse::json(
        StatusCode::OK,
        &json!({ "jsonrpc": "2.0", "id": id, "result": result }),
    )
}

fn json_rpc_error(id: JsonValue, status: StatusCode, code: i64, message: &str) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } }),
    )
}

fn invalid_json_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::BAD_REQUEST,
        -32_700,
        "Parse error",
    )
}

fn invalid_request_response(id: JsonValue) -> ChannelResponse {
    json_rpc_error(id, StatusCode::BAD_REQUEST, -32_600, "Invalid Request")
}

fn invalid_params_response(id: JsonValue, message: &str) -> ChannelResponse {
    json_rpc_error(id, StatusCode::BAD_REQUEST, -32_602, message)
}

fn method_not_found_response(id: JsonValue, method: &str) -> ChannelResponse {
    json_rpc_error(
        id,
        StatusCode::NOT_FOUND,
        -32_601,
        &format!("Method not found: {method}"),
    )
}

fn request_body_too_large_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::PAYLOAD_TOO_LARGE,
        -32_000,
        "Request body too large",
    )
}

fn method_not_allowed_response() -> ChannelResponse {
    ChannelResponse::new(StatusCode::METHOD_NOT_ALLOWED)
}
