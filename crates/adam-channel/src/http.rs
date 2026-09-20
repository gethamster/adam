//! Runtime-agnostic HTTP request and response types.
//!
//! eve hands routes the Fetch `Request`/`Response`. adam keeps the same shape over the `http`
//! crate so channels compile without an HTTP server dependency; `adam-host` converts at the
//! boundary.

use std::collections::BTreeMap;

use adam_definitions::CancelToken;
use bytes::Bytes;
use futures::stream::BoxStream;
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use http::{HeaderMap, Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;

use crate::BoxError;
use crate::route_context::TypeMap;

/// One inbound HTTP request as seen by a route handler.
#[derive(Clone, Debug)]
pub struct ChannelRequest {
    pub method: Method,
    /// Absolute request URL as reconstructed by the host.
    pub url: Url,
    pub headers: HeaderMap,
    pub body: Bytes,
    /// Host-attached values (raw upgrade access, local dev provenance, ...).
    pub extensions: TypeMap,
    /// Fires when the client disconnects (`request.signal`).
    pub abort: CancelToken,
}

impl ChannelRequest {
    pub fn new(method: Method, url: Url) -> Self {
        Self {
            method,
            url,
            headers: HeaderMap::new(),
            body: Bytes::new(),
            extensions: TypeMap::default(),
            abort: CancelToken::new(),
        }
    }

    pub fn with_header(mut self, name: &'static str, value: &str) -> Self {
        if let Ok(value) = HeaderValue::from_str(value) {
            self.headers.insert(HeaderName::from_static(name), value);
        }
        self
    }

    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    pub fn with_json_body<T: Serialize>(self, value: &T) -> Self {
        let body = serde_json::to_vec(value).expect("serializable body");
        self.with_header("content-type", "application/json")
            .with_body(body)
    }

    /// First value of a header as text, or `None` when absent or non-UTF-8.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// First value of a query parameter.
    pub fn query(&self, name: &str) -> Option<String> {
        self.url
            .query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }

    /// Parses the body as JSON.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.body)
    }

    pub fn text(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.body)
    }

    pub fn path(&self) -> &str {
        self.url.path()
    }
}

/// Response body: buffered bytes or a byte stream (NDJSON session streams).
pub enum ResponseBody {
    Bytes(Bytes),
    Stream(BoxStream<'static, Result<Bytes, BoxError>>),
}

impl std::fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResponseBody::Bytes(b) => f.debug_tuple("Bytes").field(&b.len()).finish(),
            ResponseBody::Stream(_) => f.write_str("Stream(..)"),
        }
    }
}

/// One outbound HTTP response produced by a route handler.
#[derive(Debug)]
pub struct ChannelResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: ResponseBody,
    /// Host-visible side data (for example a WebSocket upgrade decision).
    pub extensions: TypeMap,
}

impl ChannelResponse {
    pub fn new(status: StatusCode) -> Self {
        Self {
            status,
            headers: HeaderMap::new(),
            body: ResponseBody::Bytes(Bytes::new()),
            extensions: TypeMap::default(),
        }
    }

    /// `Response.json(value, { status })`.
    pub fn json<T: Serialize + ?Sized>(status: StatusCode, value: &T) -> Self {
        let body = serde_json::to_vec(value).expect("serializable response");
        let mut response = Self::new(status).with_body(body);
        response
            .headers
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }

    pub fn ok_json<T: Serialize + ?Sized>(value: &T) -> Self {
        Self::json(StatusCode::OK, value)
    }

    pub fn text(status: StatusCode, text: impl Into<String>) -> Self {
        let mut response = Self::new(status).with_body(text.into().into_bytes());
        response.headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain;charset=UTF-8"),
        );
        response
    }

    pub fn html(status: StatusCode, html: impl Into<String>) -> Self {
        let mut response = Self::new(status).with_body(html.into().into_bytes());
        response.headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        response
    }

    pub fn stream(status: StatusCode, stream: BoxStream<'static, Result<Bytes, BoxError>>) -> Self {
        let mut response = Self::new(status);
        response.body = ResponseBody::Stream(stream);
        response
    }

    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = ResponseBody::Bytes(body.into());
        self
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            self.headers.insert(name, value);
        }
        self
    }

    pub fn with_headers(mut self, headers: &BTreeMap<String, String>) -> Self {
        for (name, value) in headers {
            self = self.with_header(name, value);
        }
        self
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    pub fn is_ok(&self) -> bool {
        self.status.is_success()
    }

    /// Buffered body bytes, or empty for a streaming body.
    pub fn body_bytes(&self) -> Bytes {
        match &self.body {
            ResponseBody::Bytes(bytes) => bytes.clone(),
            ResponseBody::Stream(_) => Bytes::new(),
        }
    }

    /// Parses a buffered JSON body.
    pub fn body_json<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.body_bytes())
    }

    /// Collects a streaming body into bytes (tests and in-process callers).
    pub async fn collect_body(self) -> Result<Bytes, BoxError> {
        match self.body {
            ResponseBody::Bytes(bytes) => Ok(bytes),
            ResponseBody::Stream(mut stream) => {
                use futures::StreamExt;
                let mut out = Vec::new();
                while let Some(chunk) = stream.next().await {
                    out.extend_from_slice(&chunk?);
                }
                Ok(Bytes::from(out))
            }
        }
    }
}

/// `Response.json({ error, ok: false }, { status })`, the framework's standard error body.
pub fn json_error(status: StatusCode, message: impl Into<String>) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &serde_json::json!({ "error": message.into(), "ok": false }),
    )
}

/// `json_error` with an `errorId` correlating to a logged failure.
pub fn json_error_with_id(
    status: StatusCode,
    message: impl Into<String>,
    error_id: impl Into<String>,
) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &serde_json::json!({ "error": message.into(), "errorId": error_id.into(), "ok": false }),
    )
}

/// Either a handler result or an early-return error response (eve's `T | Response` unions).
pub enum Outcome<T> {
    Value(T),
    Response(ChannelResponse),
}

impl<T> From<ChannelResponse> for Outcome<T> {
    fn from(response: ChannelResponse) -> Self {
        Outcome::Response(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_error_shape_matches_eve() {
        let response = json_error(StatusCode::FORBIDDEN, "nope");
        assert_eq!(response.status, StatusCode::FORBIDDEN);
        assert_eq!(
            response.body_json::<serde_json::Value>().unwrap(),
            serde_json::json!({ "error": "nope", "ok": false })
        );
        assert_eq!(response.header("content-type"), Some("application/json"));
    }

    #[test]
    fn request_helpers_read_headers_query_and_json() {
        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("http://localhost/eve/v1/session?startIndex=-1").unwrap(),
        )
        .with_json_body(&serde_json::json!({ "message": "hi" }));
        assert_eq!(request.header("content-type"), Some("application/json"));
        assert_eq!(request.query("startIndex").as_deref(), Some("-1"));
        assert_eq!(
            request.json::<serde_json::Value>().unwrap()["message"],
            "hi"
        );
    }
}
