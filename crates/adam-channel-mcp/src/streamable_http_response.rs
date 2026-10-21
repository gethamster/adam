//! Stateless MCP JSON-RPC replies and one-message legacy SSE responses.
use super::MCP_SSE_KEEP_ALIVE;
use adam_channel::http::ChannelResponse;
use bytes::Bytes;
use futures::future::BoxFuture;
use http::StatusCode;
use serde_json::{Value as JsonValue, json};

pub(super) fn json_rpc_success_message(id: JsonValue, result: JsonValue) -> JsonValue {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

pub(super) fn json_rpc_error_message(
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

pub(super) fn json_rpc_error(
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
pub(super) fn sse_response(reply: BoxFuture<'static, JsonValue>) -> ChannelResponse {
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

pub(super) fn parse_error_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::BAD_REQUEST,
        -32_700,
        "Parse error",
        None,
    )
}

pub(super) fn invalid_request_response(id: JsonValue) -> ChannelResponse {
    json_rpc_error(
        id,
        StatusCode::BAD_REQUEST,
        -32_600,
        "Invalid Request",
        None,
    )
}

pub(super) fn request_body_too_large_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::PAYLOAD_TOO_LARGE,
        -32_000,
        "Request body too large",
        None,
    )
}

pub(super) fn method_not_allowed_response() -> ChannelResponse {
    json_rpc_error(
        JsonValue::Null,
        StatusCode::METHOD_NOT_ALLOWED,
        -32_000,
        "Method not allowed.",
        None,
    )
}
