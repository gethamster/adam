//! `HttpTransport`: the seam between the client's request/stream logic and the wire.
//!
//! eve's client calls the platform `fetch()` directly; adam factors that call behind a trait so
//! `open_stream`, `session`, and `client` can be driven in tests by [`ScriptedTransport`] with
//! canned statuses, headers, and NDJSON bodies instead of a live server. [`ReqwestTransport`] is
//! the production implementation.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::Stream;
use futures::stream::{self, StreamExt};
use tokio::sync::Mutex;

use crate::cancel::CancelSignal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

#[cfg(not(target_arch = "wasm32"))]
impl Method {
    fn as_reqwest(self) -> reqwest::Method {
        match self {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
        }
    }
}

/// Redirect policy for a transport request, mirroring `RequestInit.redirect`.
/// Redirects are refused by default so credentials stay bound to the selected agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum RedirectPolicy {
    Follow,
    #[default]
    Error,
    Manual,
}

#[derive(Clone, Debug)]
pub struct TransportRequest {
    pub method: Method,
    pub url: String,
    /// Header names are sent verbatim; callers normalize casing as needed.
    pub headers: Vec<(String, String)>,
    pub body: Option<Bytes>,
    pub redirect: RedirectPolicy,
    pub signal: Option<CancelSignal>,
}

impl TransportRequest {
    pub fn get(url: impl Into<String>) -> Self {
        Self {
            method: Method::Get,
            url: url.into(),
            headers: Vec::new(),
            body: None,
            redirect: RedirectPolicy::default(),
            signal: None,
        }
    }

    pub fn post(url: impl Into<String>) -> Self {
        Self {
            method: Method::Post,
            url: url.into(),
            headers: Vec::new(),
            body: None,
            redirect: RedirectPolicy::default(),
            signal: None,
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.headers = headers;
        self
    }

    pub fn body(mut self, body: Bytes) -> Self {
        self.body = Some(body);
        self
    }

    pub fn redirect(mut self, policy: RedirectPolicy) -> Self {
        self.redirect = policy;
        self
    }

    pub fn signal(mut self, signal: CancelSignal) -> Self {
        self.signal = Some(signal);
        self
    }
}

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, TransportError>> + Send>>;

pub struct TransportResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: ByteStream,
}

impl TransportResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Buffers the full body. Used for the small JSON responses (health/info/session commands).
    pub async fn text(mut self) -> Result<String, TransportError> {
        let mut buf = Vec::new();
        while let Some(chunk) = self.body.next().await {
            buf.extend_from_slice(&chunk?);
        }
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }
}

/// Classifies a transport failure the way `client/ndjson.ts::isStreamDisconnectError` does,
/// so callers can decide whether a failure is worth reconnecting over.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("request was aborted")]
    Aborted,
    #[error("stream disconnected: {0}")]
    Disconnected(String),
    #[error("{0}")]
    Other(String),
}

impl TransportError {
    /// Mirrors `isStreamDisconnectError`: true for aborts and transport-level disconnects that
    /// are safe to retry, false for anything else (which callers must propagate).
    pub fn is_stream_disconnect(&self) -> bool {
        matches!(
            self,
            TransportError::Aborted | TransportError::Disconnected(_)
        )
    }
}

#[async_trait::async_trait]
pub trait HttpTransport: Send + Sync {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError>;
}

/// Production transport backed by `reqwest`. Native only — wasm32 has no `reqwest` dependency at
/// all (see the crate's `wasm` feature); use `GlooTransport` there instead.
#[cfg(not(target_arch = "wasm32"))]
pub struct ReqwestTransport {
    client: reqwest::Client,
    /// Serves `RedirectPolicy::Manual`/`Error` requests: reqwest has no per-request redirect
    /// override, so a second client never follows (a credential-bearing request must not reach
    /// another origin, eve's `redirect: "manual"`).
    no_redirect_client: Result<reqwest::Client, reqwest::Error>,
}

#[cfg(not(target_arch = "wasm32"))]
impl ReqwestTransport {
    /// `client` serves `RedirectPolicy::Follow` requests; non-following requests use a default
    /// client with redirects disabled.
    pub fn new(client: reqwest::Client) -> Self {
        let no_redirect_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build();
        Self {
            client,
            no_redirect_client,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Default for ReqwestTransport {
    fn default() -> Self {
        Self::new(reqwest::Client::new())
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl HttpTransport for ReqwestTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        if request
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(TransportError::Aborted);
        }

        let client = match request.redirect {
            RedirectPolicy::Follow => &self.client,
            RedirectPolicy::Error | RedirectPolicy::Manual => self
                .no_redirect_client
                .as_ref()
                .map_err(|error| TransportError::Other(error.to_string()))?,
        };
        let mut builder = client.request(request.method.as_reqwest(), &request.url);
        for (name, value) in &request.headers {
            builder = builder.header(name, value);
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }
        let signal = request.signal.clone();
        let send = builder.send();
        let response = match signal {
            Some(signal) => tokio::select! {
                biased;
                _ = signal.cancelled() => return Err(TransportError::Aborted),
                result = send => result,
            },
            None => send.await,
        }
        .map_err(classify_reqwest_error)?;

        let status = response.status().as_u16();
        // fetch's `redirect: "error"` rejects a redirect response instead of returning it.
        if request.redirect == RedirectPolicy::Error
            && matches!(status, 301 | 302 | 303 | 307 | 308)
        {
            return Err(TransportError::Other(format!(
                "unexpected redirect (status {status}) with redirect: \"error\""
            )));
        }
        let headers = response
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();

        // Any failure while reading an opened body is a dropped connection: eve reconnects after
        // a mid-stream `TypeError` whatever its message (`isStreamDisconnectError`), and hyper
        // reports an abruptly closed chunked body as a body/decode error, not a connect error.
        let byte_stream = response
            .bytes_stream()
            .map(|item| item.map_err(|error| TransportError::Disconnected(error.to_string())));
        let body: ByteStream = if let Some(signal) = request.signal {
            Box::pin(abortable(byte_stream, signal))
        } else {
            Box::pin(byte_stream)
        };

        Ok(TransportResponse {
            status,
            headers,
            body,
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn classify_reqwest_error(error: reqwest::Error) -> TransportError {
    if error.is_redirect() {
        TransportError::Other(error.to_string())
    } else if error.is_timeout() || error.is_connect() || error.is_request() {
        TransportError::Disconnected(error.to_string())
    } else {
        TransportError::Other(error.to_string())
    }
}

// Unused when compiled for wasm32 without this crate's `wasm` feature (its only wasm32 caller,
// `GlooTransport`, is gated behind that feature too); still used unconditionally by
// `ReqwestTransport` on native.
#[cfg_attr(all(target_arch = "wasm32", not(feature = "wasm")), allow(dead_code))]
fn abortable<S>(
    stream: S,
    signal: CancelSignal,
) -> impl Stream<Item = Result<Bytes, TransportError>>
where
    S: Stream<Item = Result<Bytes, TransportError>> + Send + 'static,
{
    stream::unfold(
        (Box::pin(stream), signal),
        |(mut stream, signal)| async move {
            if signal.is_cancelled() {
                return None;
            }
            tokio::select! {
                biased;
                _ = signal.cancelled() => None,
                next = stream.next() => next.map(|item| (item, (stream, signal))),
            }
        },
    )
}

/// Production transport backed by the browser `fetch()` API via `gloo-net`, for wasm32 builds of
/// this crate (`adam-web`'s `use_agent` hook wires it in — see the crate's `wasm` feature).
///
/// `gloo-net`'s request/response types wrap a `web_sys::Request`/`Response`, which hold a
/// `JsValue` and so are `!Send` — meaningless on wasm32's single JS thread, but incompatible with
/// [`HttpTransport`]'s `Send` supertrait bound (kept as-is so native code, which does share
/// `Arc<dyn HttpTransport>` across real `tokio::spawn`ed tasks, is unaffected). Every `!Send`
/// future/stream here is wrapped in a [`SendWrapper`](send_wrapper::SendWrapper), which asserts
/// `Send` and enforces at runtime that it is only ever polled from the thread that created it —
/// always true on wasm32-unknown-unknown, which has no real threads. `reqwest`'s own wasm32
/// backend uses the same technique.
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
#[derive(Clone, Copy, Default)]
pub struct GlooTransport;

#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
impl Method {
    fn as_gloo(self) -> gloo_net::http::Method {
        match self {
            Method::Get => gloo_net::http::Method::GET,
            Method::Post => gloo_net::http::Method::POST,
        }
    }
}

#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
#[async_trait::async_trait]
impl HttpTransport for GlooTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        // The `async fn` this expands to must itself be `Send` (the trait's supertrait, needed
        // by native's `ReqwestTransport`): the only thing it holds across an await point is this
        // `SendWrapper`, which is unconditionally `Send`, so the wrapped `!Send` body inside
        // never has to be.
        send_wrapper::SendWrapper::new(gloo_send(request)).await
    }
}

#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
async fn gloo_send(request: TransportRequest) -> Result<TransportResponse, TransportError> {
    if request
        .signal
        .as_ref()
        .is_some_and(CancelSignal::is_cancelled)
    {
        return Err(TransportError::Aborted);
    }

    // Fetch rejects `redirect: error` with an indistinguishable network TypeError. Use
    // manual mode to identify a refused redirect without retrying it as a disconnect.
    let redirect = match request.redirect {
        RedirectPolicy::Follow => web_sys::RequestRedirect::Follow,
        RedirectPolicy::Error | RedirectPolicy::Manual => web_sys::RequestRedirect::Manual,
    };
    let mut builder = gloo_net::http::RequestBuilder::new(&request.url)
        .method(request.method.as_gloo())
        .redirect(redirect);
    for (name, value) in &request.headers {
        builder = builder.header(name, value);
    }

    let controller = web_sys::AbortController::new().ok();
    if let Some(controller) = &controller {
        builder = builder.abort_signal(Some(&controller.signal()));
    }

    let built = match request.body {
        Some(body) => builder
            .body(js_sys::Uint8Array::from(body.as_ref()))
            .map_err(|error| TransportError::Other(error.to_string()))?,
        None => builder
            .build()
            .map_err(|error| TransportError::Other(error.to_string()))?,
    };

    let result = match request.signal.clone() {
        Some(signal) => {
            let send_fut = std::pin::pin!(built.send());
            let cancel_fut = std::pin::pin!(signal.cancelled());
            match futures::future::select(send_fut, cancel_fut).await {
                futures::future::Either::Left((result, _)) => result,
                futures::future::Either::Right(((), _)) => {
                    if let Some(controller) = &controller {
                        controller.abort();
                    }
                    return Err(TransportError::Aborted);
                }
            }
        }
        None => built.send().await,
    };
    let response = result.map_err(classify_gloo_error)?;

    let status = response.status();
    if request.redirect == RedirectPolicy::Error
        && (response.type_() == web_sys::ResponseType::Opaqueredirect
            || matches!(status, 301 | 302 | 303 | 307 | 308))
    {
        return Err(TransportError::Other(
            "unexpected redirect with redirect: \"error\"".into(),
        ));
    }
    let headers = response.headers().entries().collect();

    let body: ByteStream = match response.body() {
        Some(raw) => {
            let byte_stream = wasm_streams::ReadableStream::from_raw(raw)
                .into_stream()
                .map(|item| {
                    item.map(|chunk| Bytes::from(js_sys::Uint8Array::new(&chunk).to_vec()))
                        .map_err(|_| TransportError::Other("readable stream error".into()))
                });
            let sendable = send_wrapper::SendWrapper::new(byte_stream);
            if let Some(signal) = request.signal {
                Box::pin(abortable(sendable, signal))
            } else {
                Box::pin(sendable)
            }
        }
        // No body (e.g. an empty 204, or a browser that streams eagerly into `.binary()`
        // instead of exposing `ReadableStream`): buffer it as a single chunk.
        None => {
            let bytes = response
                .binary()
                .await
                .map(Bytes::from)
                .map_err(classify_gloo_error);
            Box::pin(send_wrapper::SendWrapper::new(stream::once(async move {
                bytes
            })))
        }
    };

    Ok(TransportResponse {
        status,
        headers,
        body,
    })
}

#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
fn classify_gloo_error(error: gloo_net::Error) -> TransportError {
    // gloo-net folds network failures, aborts, and JS-thrown fetch errors into one `JsError`
    // variant; all are safe to treat as retryable disconnects, matching
    // `isStreamDisconnectError`'s intent for the transport-failure half of its checks.
    TransportError::Disconnected(error.to_string())
}

/// A scripted, in-memory transport for tests: replays a queue of canned responses (or invokes a
/// handler) instead of making real network calls.
pub struct ScriptedTransport {
    responses: Mutex<VecDeque<ScriptedResponse>>,
    handler: Option<Arc<dyn Fn(&TransportRequest) -> ScriptedResponse + Send + Sync>>,
    pub requests: Mutex<Vec<TransportRequest>>,
}

pub struct ScriptedResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    /// Body chunks yielded one at a time; an `Err` chunk simulates a mid-stream disconnect.
    pub chunks: Vec<Result<Bytes, TransportError>>,
}

impl ScriptedResponse {
    pub fn json(status: u16, body: impl serde::Serialize) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            chunks: vec![Ok(Bytes::from(serde_json::to_vec(&body).unwrap()))],
        }
    }

    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            chunks: vec![Ok(Bytes::from(body.into()))],
        }
    }

    pub fn ndjson(status: u16, headers: Vec<(String, String)>, lines: Vec<&str>) -> Self {
        let chunks = lines
            .into_iter()
            .map(|line| Ok(Bytes::from(format!("{line}\n"))))
            .collect();
        Self {
            status,
            headers,
            chunks,
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

impl ScriptedTransport {
    pub fn new(responses: Vec<ScriptedResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            handler: None,
            requests: Mutex::new(Vec::new()),
        }
    }

    pub fn empty() -> Self {
        Self::new(Vec::new())
    }

    pub fn with_handler(
        handler: impl Fn(&TransportRequest) -> ScriptedResponse + Send + Sync + 'static,
    ) -> Self {
        Self {
            responses: Mutex::new(VecDeque::new()),
            handler: Some(Arc::new(handler)),
            requests: Mutex::new(Vec::new()),
        }
    }

    pub fn push(&self, response: ScriptedResponse) {
        // Only meaningful before concurrent use; tests build the queue up front.
        if let Ok(mut guard) = self.responses.try_lock() {
            guard.push_back(response);
        }
    }
}

#[async_trait::async_trait]
impl HttpTransport for ScriptedTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        if request
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(TransportError::Aborted);
        }
        let scripted = if let Some(handler) = &self.handler {
            handler(&request)
        } else {
            let mut queue = self.responses.lock().await;
            queue.pop_front().unwrap_or(ScriptedResponse {
                status: 500,
                headers: Vec::new(),
                chunks: vec![Ok(Bytes::from_static(b"no scripted response"))],
            })
        };
        self.requests.lock().await.push(request);
        let body: ByteStream = Box::pin(stream::iter(scripted.chunks));
        Ok(TransportResponse {
            status: scripted.status,
            headers: scripted.headers,
            body,
        })
    }
}
