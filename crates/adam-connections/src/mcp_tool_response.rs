//! Normalizes structured-only MCP tool results before rmcp erases absent-vs-empty content.
//! Explicit empty content is authoritative and never exposes client-only structured data.
use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt};
use http::{HeaderName, HeaderValue};
use rmcp::{
    model::{ClientJsonRpcMessage, JsonRpcMessage, ServerJsonRpcMessage},
    transport::{
        common::client_side_sse::BoxedSseResponse,
        streamable_http_client::{
            AuthRequiredError, InsufficientScopeError, StreamableHttpError,
            StreamableHttpPostResponse,
        },
    },
};
use serde_json::{Value, json};

type Error = StreamableHttpError<reqwest_mcp::Error>;
// JSON tool results may include multiple base64 images. Error envelopes need much less room.
const MAX_TOOL_JSON_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const MAX_TOOL_ERROR_RESPONSE_BYTES: usize = 64 * 1024;

async fn collect_body_limited<S>(stream: S, max: usize) -> Result<Vec<u8>, Error>
where
    S: Stream<Item = Result<Bytes, reqwest_mcp::Error>>,
{
    futures::pin_mut!(stream);
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(Error::Client)?;
        if chunk.len() > max.saturating_sub(body.len()) {
            return Err(Error::UnexpectedServerResponse(
                "MCP response exceeded configured body size limit".into(),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(crate) fn is_tool_call(message: &ClientJsonRpcMessage) -> bool {
    matches!(message, JsonRpcMessage::Request(request) if matches!(&request.request, rmcp::model::ClientRequest::CallToolRequest(_)))
}

pub(crate) fn normalize_tool_response(value: &mut Value) {
    let Some(result) = value.get_mut("result").and_then(Value::as_object_mut) else {
        return;
    };
    if result.contains_key("content") {
        return;
    }
    if let Some(structured) = result.get("structuredContent") {
        result.insert(
            "content".into(),
            json!([{"type":"text","text":structured.to_string()}]),
        );
    }
}

/// Native tools/call POST path. Other protocol messages keep rmcp's own transport handling.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn post_tool_message(
    client: &reqwest_mcp::Client,
    uri: Arc<str>,
    message: ClientJsonRpcMessage,
    session: Option<Arc<str>>,
    auth: Option<String>,
    headers: HashMap<HeaderName, HeaderValue>,
    max_sse: usize,
) -> Result<StreamableHttpPostResponse, Error> {
    let mut request = client
        .post(uri.as_ref())
        .header("accept", "text/event-stream, application/json");
    if let Some(token) = auth {
        request = request.bearer_auth(token);
    }
    for (name, value) in headers {
        if matches!(name.as_str(), "accept" | "mcp-session-id" | "last-event-id") {
            return Err(Error::ReservedHeaderConflict(name.to_string()));
        }
        request = request.header(name, value);
    }
    if let Some(session) = &session {
        request = request.header("mcp-session-id", session.as_ref());
    }
    let response = request.json(&message).send().await.map_err(Error::Client)?;
    let status = response.status();
    if status.as_u16() == 401
        && let Some(challenge) = response.headers().get("www-authenticate")
    {
        let challenge = challenge.to_str().map_err(|_| {
            Error::UnexpectedServerResponse("Invalid www-authenticate header".into())
        })?;
        return Err(Error::AuthRequired(AuthRequiredError::new(
            challenge.into(),
        )));
    }
    // Preserve the challenge for callers, but a permission failure never refreshes a grant.
    if status.as_u16() == 403 {
        if let Some(challenge) = response.headers().get("www-authenticate") {
            let challenge = challenge.to_str().map_err(|_| {
                Error::UnexpectedServerResponse("Invalid www-authenticate header".into())
            })?;
            return Err(Error::InsufficientScope(InsufficientScopeError::new(
                challenge.into(),
                required_scope(challenge),
            )));
        }
        response.error_for_status_ref().map_err(Error::Client)?;
    }
    if matches!(status.as_u16(), 202 | 204) {
        return Ok(StreamableHttpPostResponse::Accepted);
    }
    if status.as_u16() == 404 && session.is_some() {
        return Err(Error::SessionExpired);
    }
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let session = response
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    if !status.is_success() {
        let body =
            collect_body_limited(response.bytes_stream(), MAX_TOOL_ERROR_RESPONSE_BYTES).await?;
        if content_type
            .as_deref()
            .is_some_and(|value| value.starts_with("application/json"))
            && let Ok(error @ JsonRpcMessage::Error(_)) =
                serde_json::from_slice::<ServerJsonRpcMessage>(&body)
        {
            return Ok(StreamableHttpPostResponse::Json(error, session));
        }
        return Err(Error::UnexpectedServerResponse(
            format!("HTTP {status}: MCP server returned an unsuccessful response").into(),
        ));
    }
    match content_type.as_deref() {
        Some(kind) if kind.starts_with("application/json") => {
            let body =
                collect_body_limited(response.bytes_stream(), MAX_TOOL_JSON_RESPONSE_BYTES).await?;
            let mut value: Value = serde_json::from_slice(&body).map_err(Error::Deserialize)?;
            normalize_tool_response(&mut value);
            Ok(StreamableHttpPostResponse::Json(
                serde_json::from_value(value).map_err(Error::Deserialize)?,
                session,
            ))
        }
        Some(kind) if kind.starts_with("text/event-stream") => Ok(StreamableHttpPostResponse::Sse(
            normalized_sse(response.bytes_stream(), max_sse),
            session,
        )),
        _ => Err(Error::UnexpectedContentType(content_type)),
    }
}

fn required_scope(challenge: &str) -> Option<String> {
    static SCOPE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"(?i)(?:^|[\s,;])scope=(?:"([^"]*)"|([^\s,;]+))"#)
            .expect("static scope pattern")
    });
    SCOPE
        .captures(challenge)
        .and_then(|captures| captures.get(1).or_else(|| captures.get(2)))
        .map(|value| value.as_str().to_owned())
}

#[derive(Default)]
struct FrameLimit {
    bytes: usize,
    line_bytes: usize,
    after_cr: bool,
    failed: bool,
}
impl FrameLimit {
    // Count retained raw frame bytes before the parser allocates an unterminated event. CRLF
    // is one line ending even across network chunks; an empty line starts the next event.
    fn observe(&mut self, chunk: &[u8], max: usize) -> bool {
        for &byte in chunk {
            if self.after_cr {
                self.after_cr = false;
                if byte == b'\n' {
                    continue;
                }
            }
            if matches!(byte, b'\r' | b'\n') {
                if self.line_bytes == 0 {
                    self.bytes = 0;
                } else {
                    self.bytes = self.bytes.saturating_add(1);
                }
                self.line_bytes = 0;
                self.after_cr = byte == b'\r';
            } else {
                self.bytes = self.bytes.saturating_add(1);
                self.line_bytes = self.line_bytes.saturating_add(1);
            }
            if self.bytes > max {
                return false;
            }
        }
        true
    }
}

fn normalized_sse<S, E>(stream: S, max: usize) -> BoxedSseResponse
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    let limited = stream.scan(FrameLimit::default(), move |limit, chunk| {
        let output = if limit.failed {
            None
        } else {
            let item = match chunk {
                Ok(chunk) if limit.observe(&chunk, max) => Ok(chunk),
                Ok(_) => Err(std::io::Error::other(
                    "MCP SSE event exceeded configured size limit",
                )),
                Err(error) => Err(std::io::Error::other(error)),
            };
            limit.failed = item.is_err();
            Some(item)
        };
        futures::future::ready(output)
    });
    normalize_event_stream(sse_stream::SseStream::from_bytes_stream(limited).boxed())
}

pub(crate) fn normalize_event_stream(stream: BoxedSseResponse) -> BoxedSseResponse {
    stream
        .map(|event| {
            event.map(|mut event| {
                if let Some(data) = &mut event.data
                    && let Ok(mut value) = serde_json::from_str::<Value>(data)
                {
                    normalize_tool_response(&mut value);
                    *data = value.to_string();
                }
                event
            })
        })
        .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    #[test]
    fn only_absent_content_gets_a_structured_fallback() {
        let mut explicit = json!({"jsonrpc":"2.0","id":1,"result":{"content":[],"structuredContent":{"private":"hidden"}}});
        let original = explicit.clone();
        normalize_tool_response(&mut explicit);
        assert_eq!(explicit, original);
        let mut absent = json!({"jsonrpc":"2.0","id":1,"result":{"structuredContent":[1,2]}});
        normalize_tool_response(&mut absent);
        assert_eq!(
            absent["result"]["content"],
            json!([{"type":"text","text":"[1,2]"}])
        );
    }
    #[tokio::test]
    async fn sse_normalizes_before_rpc_decode_and_preserves_event_identity() {
        let data = "id:resume-1\nevent:message\ndata:{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"structuredContent\":[1,2]}}\n\n";
        let source = stream::iter([Ok::<_, std::io::Error>(Bytes::from(data))]);
        let mut events = normalized_sse(source, 1024);
        let event = events.next().await.unwrap().unwrap();
        assert_eq!(event.id.as_deref(), Some("resume-1"));
        let value: Value = serde_json::from_str(event.data.as_deref().unwrap()).unwrap();
        assert_eq!(value["result"]["content"][0]["text"], "[1,2]");
    }
    #[tokio::test]
    async fn unterminated_oversized_sse_is_rejected_before_buffering_the_whole_body() {
        let source = stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"data: 123")),
            Ok(Bytes::from_static(b"456789")),
        ]);
        let mut events = normalized_sse(source, 10);
        assert!(events.next().await.unwrap().is_err());
    }
    #[test]
    fn raw_sse_limit_resets_on_crlf_boundaries_split_between_chunks() {
        let mut limit = FrameLimit::default();
        assert!(limit.observe(b"data: 1\r", 8));
        assert!(limit.observe(b"\n\r", 8));
        assert!(limit.observe(b"\ndata: 2\r\n\r\n", 8));
    }
}

#[cfg(test)]
#[path = "mcp_tool_response_tests.rs"]
mod response_bound_tests;
