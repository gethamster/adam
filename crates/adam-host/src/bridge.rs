//! Converts between axum's HTTP types and adam-channel's runtime-agnostic
//! [`ChannelRequest`]/[`ChannelResponse`] (`internal/nitro/routes/channel-dispatch.ts`'s H3-to-Web
//! `Request`/`Response` bridging, minus H3).

use std::pin::Pin;
use std::task::{Context, Poll};

use adam_channel::http::{ChannelRequest, ChannelResponse, ResponseBody};
use adam_definitions::CancelToken;
use axum::body::{Body, to_bytes};
use axum::extract::Request as AxumRequest;
use axum::response::Response as AxumResponse;
use bytes::Bytes;
use futures::Stream;
use futures::stream::BoxStream;
use http::{HeaderMap, StatusCode};
use url::Url;

/// eve's Nitro default max JSON body size; callers can lower it further per route (upload
/// policy). Enforced here as a second gate under whatever `tower_http::limit` already applied.
pub const MAX_BODY_BYTES: usize = crate::config::DEFAULT_MAX_BODY_BYTES;

/// Reconstructs the absolute request URL a visitor used, honoring forwarded headers the way
/// `resolveDeploymentUrl` (`internal/nitro/routes/index.ts`) does for the home page, and every
/// channel route relies on for CORS / signature-covered URLs.
pub fn resolve_request_url(headers: &HeaderMap, path_and_query: &str) -> Url {
    let forwarded_host = first_forwarded_value(headers, "x-forwarded-host");
    let forwarded_proto = first_forwarded_value(headers, "x-forwarded-proto");
    let host = forwarded_host
        .or_else(|| header_str(headers, "host").map(str::to_string))
        .unwrap_or_else(|| "localhost".to_string());
    let proto = forwarded_proto.unwrap_or_else(|| "http".to_string());
    let raw = format!("{proto}://{host}{path_and_query}");
    Url::parse(&raw).unwrap_or_else(|_| {
        Url::parse(&format!("http://localhost{path_and_query}")).expect("fallback URL parses")
    })
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn first_forwarded_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = header_str(headers, name)?;
    let first = raw.split(',').next()?.trim();
    (!first.is_empty()).then(|| first.to_string())
}

/// Best-effort client IP (`requestIp`): the first `x-forwarded-for` hop, else the header host.
/// The real peer address comes from axum's `ConnectInfo` at the call site, which this function
/// does not have access to; `dispatch` fills it in from there when present.
pub fn forwarded_client_ip(headers: &HeaderMap) -> Option<String> {
    first_forwarded_value(headers, "x-forwarded-for")
}

/// Converts an inbound axum request into a [`ChannelRequest`], buffering the body up to
/// `max_body_bytes`. `Err` carries the 413 response to return immediately.
pub async fn to_channel_request(
    request: AxumRequest,
    max_body_bytes: usize,
) -> Result<ChannelRequest, ChannelResponse> {
    let (parts, body) = request.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let url = resolve_request_url(&parts.headers, &path_and_query);
    let body_bytes = to_bytes(body, max_body_bytes).await.map_err(|_| {
        ChannelResponse::json(
            StatusCode::PAYLOAD_TOO_LARGE,
            &serde_json::json!({ "ok": false, "error": "Request body too large." }),
        )
    })?;
    Ok(ChannelRequest {
        method: parts.method,
        url,
        headers: parts.headers,
        body: body_bytes,
        extensions: Default::default(),
        abort: adam_definitions::CancelToken::new(),
    })
}

/// Converts a [`ChannelResponse`] into an axum response.
pub fn to_axum_response(response: ChannelResponse) -> AxumResponse {
    let ChannelResponse {
        status,
        headers,
        body,
        extensions: _,
    } = response;
    let axum_body = match body {
        ResponseBody::Bytes(bytes) => Body::from(bytes),
        ResponseBody::Stream(stream) => Body::from_stream(stream),
    };
    let mut builder = AxumResponse::builder().status(status);
    if let Some(response_headers) = builder.headers_mut() {
        *response_headers = headers;
    }
    builder
        .body(axum_body)
        .unwrap_or_else(|_| AxumResponse::new(Body::empty()))
}

/// Stream wrapper that cancels `abort` when dropped before yielding its natural end
/// (`Poll::Ready(None)`).
///
/// There is no separate "the client disconnected" future axum/hyper hands a streaming response
/// body: once a write to the peer's socket fails (because it closed the connection), hyper stops
/// polling the response body and drops it. A `Drop` guard is therefore the actual disconnect
/// signal available at this boundary — wrapping a leased NDJSON (or any other streaming route
/// response) body in this type is what makes `ChannelRequest.abort` (already raced against inside
/// `adam-channel-eve`'s `serialize_as_ndjson`) fire when the peer goes away mid-stream.
struct CancelOnDrop {
    inner: BoxStream<'static, Result<Bytes, adam_channel::BoxError>>,
    finished: bool,
    abort: CancelToken,
}

impl Stream for CancelOnDrop {
    type Item = Result<Bytes, adam_channel::BoxError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        use futures::StreamExt;
        let poll = self.inner.poll_next_unpin(cx);
        if let Poll::Ready(None) = &poll {
            self.finished = true;
        }
        poll
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.finished {
            self.abort.cancel();
        }
    }
}

/// Wraps a streaming response body so dropping it before it naturally ends cancels `abort`
/// (a no-op for a buffered body, which carries no ongoing work to cancel). Callers pass the
/// originating request's `abort` token — the same one the matched route handler already received
/// and, for a leased stream, is already watching.
pub fn cancel_stream_on_drop(response: ChannelResponse, abort: CancelToken) -> ChannelResponse {
    let ChannelResponse {
        status,
        headers,
        body,
        extensions,
    } = response;
    let body = match body {
        ResponseBody::Stream(inner) => {
            let wrapped: BoxStream<'static, Result<Bytes, adam_channel::BoxError>> =
                Box::pin(CancelOnDrop {
                    inner,
                    finished: false,
                    abort,
                });
            ResponseBody::Stream(wrapped)
        }
        bytes @ ResponseBody::Bytes(_) => bytes,
    };
    ChannelResponse {
        status,
        headers,
        body,
        extensions,
    }
}

/// Raw bytes helper for handlers that already hold a body (dev routes, cron trigger).
pub fn bytes_response(status: StatusCode, content_type: &'static str, body: Bytes) -> AxumResponse {
    AxumResponse::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .unwrap_or_else(|_| AxumResponse::new(Body::empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use http::StatusCode as Status;

    fn streaming_response() -> ChannelResponse {
        let stream: BoxStream<'static, Result<Bytes, adam_channel::BoxError>> =
            Box::pin(futures::stream::iter([
                Ok(Bytes::from_static(b"one\n")),
                Ok(Bytes::from_static(b"two\n")),
                Ok(Bytes::from_static(b"three\n")),
            ]));
        ChannelResponse::stream(Status::OK, stream)
    }

    #[tokio::test]
    async fn dropping_the_stream_mid_read_cancels_the_abort_token() {
        let abort = CancelToken::new();
        let wrapped = cancel_stream_on_drop(streaming_response(), abort.clone());
        let ResponseBody::Stream(mut stream) = wrapped.body else {
            panic!("expected a streaming body");
        };
        // Read one chunk, then drop the stream before it reaches its natural end — the way
        // hyper drops a response body once a write to a disconnected client fails.
        assert!(stream.next().await.is_some());
        assert!(!abort.is_cancelled());
        drop(stream);
        assert!(
            abort.is_cancelled(),
            "dropping the stream before it finished must cancel the abort token"
        );
    }

    #[tokio::test]
    async fn draining_the_stream_to_completion_does_not_cancel() {
        let abort = CancelToken::new();
        let wrapped = cancel_stream_on_drop(streaming_response(), abort.clone());
        let ResponseBody::Stream(mut stream) = wrapped.body else {
            panic!("expected a streaming body");
        };
        while stream.next().await.is_some() {}
        drop(stream);
        assert!(
            !abort.is_cancelled(),
            "a stream that reached its natural end must not cancel the abort token"
        );
    }

    #[test]
    fn buffered_bodies_are_left_untouched() {
        let abort = CancelToken::new();
        let response = ChannelResponse::ok_json(&serde_json::json!({ "ok": true }));
        let wrapped = cancel_stream_on_drop(response, abort.clone());
        assert!(matches!(wrapped.body, ResponseBody::Bytes(_)));
    }

    fn post_with_body(body: Vec<u8>) -> AxumRequest {
        http::Request::builder()
            .method(http::Method::POST)
            .uri("http://localhost/x")
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn oversized_body_is_rejected_with_413() {
        let request = post_with_body(vec![0u8; 11]);
        let error = to_channel_request(request, 10)
            .await
            .expect_err("a body over the cap must be rejected");
        assert_eq!(error.status, Status::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn body_exactly_at_the_cap_is_accepted() {
        let request = post_with_body(vec![0u8; 10]);
        let channel_request = to_channel_request(request, 10)
            .await
            .expect("a body at the cap must be accepted");
        assert_eq!(channel_request.body.len(), 10);
    }

    #[tokio::test]
    async fn default_max_body_bytes_rejects_a_body_one_byte_over() {
        let request = post_with_body(vec![0u8; MAX_BODY_BYTES + 1]);
        let error = to_channel_request(request, MAX_BODY_BYTES)
            .await
            .expect_err("a body one byte over the real production cap must be rejected");
        assert_eq!(error.status, Status::PAYLOAD_TOO_LARGE);
    }
}
