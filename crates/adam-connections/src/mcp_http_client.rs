//! Request-time credentials for the MCP HTTP transport. No bearer is frozen into a session.
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use adam_context::{SharedContext, current_context, scoped};
use adam_definitions::connection::ConnectionAuthError;
use http::{HeaderName, HeaderValue};
use rmcp::{
    model::ClientJsonRpcMessage,
    transport::{
        common::client_side_sse::BoxedSseResponse,
        streamable_http_client::{
            StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
        },
    },
};

use crate::{
    mcp_client::read_http_status,
    resolve_authorization::resolve_connection_authorization,
    resolved::ResolvedConnection,
    scoped_authorization::{ScopedAuthorization, invalidate_rejected_scoped_token},
};

#[cfg(test)]
#[derive(Default)]
pub(crate) struct GetRetryObserver {
    pub started: tokio::sync::Notify,
    pub cancelled: std::sync::atomic::AtomicBool,
}
#[cfg(test)]
struct RetryWaitGuard {
    observer: Option<Arc<GetRetryObserver>>,
    finished: bool,
}
#[cfg(test)]
impl Drop for RetryWaitGuard {
    fn drop(&mut self) {
        if !self.finished
            && let Some(observer) = &self.observer
        {
            observer
                .cancelled
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("MCP HTTP request failed{status_text}", status_text = .status.map(|status| format!(" (HTTP {status})")).unwrap_or_default())]
pub(crate) struct McpHttpError {
    pub status: Option<u16>,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl McpHttpError {
    fn transport(error: StreamableHttpError<reqwest_mcp::Error>) -> StreamableHttpError<Self> {
        let status = read_http_status(&error);
        StreamableHttpError::Client(Self {
            status,
            source: Box::new(error),
        })
    }
    fn auth(error: ConnectionAuthError) -> StreamableHttpError<Self> {
        StreamableHttpError::Client(Self {
            status: None,
            source: Box::new(error),
        })
    }
}

#[derive(Clone)]
pub(crate) struct CredentialHttpClient {
    inner: reqwest_mcp::Client,
    connection: ResolvedConnection,
    context: Option<SharedContext>,
    telemetry_context: Arc<parking_lot::Mutex<opentelemetry::Context>>,
    tool_bearer: Arc<parking_lot::Mutex<Option<String>>>,
    first_get_session: Arc<parking_lot::Mutex<Option<Arc<str>>>>,
    call_context: Option<crate::session_context::ConnectionCallContext>,
    #[cfg(test)]
    get_retry_started: Option<Arc<GetRetryObserver>>,
}

impl CredentialHttpClient {
    pub fn new(connection: ResolvedConnection) -> Self {
        Self {
            inner: reqwest_mcp::Client::builder()
                .redirect(reqwest_mcp::redirect::Policy::none())
                .build()
                .expect("MCP HTTP client configuration is valid"),
            connection,
            context: current_context(),
            telemetry_context: Arc::new(parking_lot::Mutex::new(
                crate::mcp_telemetry::current_context(),
            )),
            tool_bearer: Arc::default(),
            first_get_session: Arc::default(),
            call_context: None,
            #[cfg(test)]
            get_retry_started: None,
        }
    }

    pub(crate) fn with_telemetry_context(
        mut self,
        context: Arc<parking_lot::Mutex<opentelemetry::Context>>,
    ) -> Self {
        self.telemetry_context = context;
        self
    }

    pub(crate) fn with_tool_bearer(
        mut self,
        bearer: Arc<parking_lot::Mutex<Option<String>>>,
    ) -> Self {
        self.tool_bearer = bearer;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_get_retry_observer(
        mut self,
        observer: Option<Arc<GetRetryObserver>>,
    ) -> Self {
        self.get_retry_started = observer;
        self
    }

    fn claim_initial_legacy_get(
        &self,
        session: &Option<Arc<str>>,
        headers: &HashMap<HeaderName, HeaderValue>,
    ) -> bool {
        let Some(session) = session else {
            return false;
        };
        if !legacy_get_headers(headers) {
            return false;
        }
        // rmcp aborts the previous session's stream task before opening the next.
        // Keep one session identity, without accumulating server-controlled IDs.
        let mut previous = self.first_get_session.lock();
        if previous.as_ref() == Some(session) {
            return false;
        }
        *previous = Some(session.clone());
        true
    }

    async fn open_get(
        &self,
        uri: Arc<str>,
        session: Option<Arc<str>>,
        last: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
        max: usize,
    ) -> Result<BoxedSseResponse, StreamableHttpError<McpHttpError>> {
        let retry_initial = last.is_none() && self.claim_initial_legacy_get(&session, &headers);
        let outbound_legacy = AtomicBool::new(false);
        let mut retry = 0;
        let mut trace = crate::mcp_telemetry::Trace::with_parent(
            "http/get_stream",
            &self.telemetry_context.lock().clone(),
        );
        trace.attribute("http.request.method", "GET");
        loop {
            let result = self
                .send(headers.clone(), |auth, headers| {
                    // Authored headers merge during send. Classify the final headers of
                    // this exact attempt without resolving credentials a second time.
                    outbound_legacy.store(legacy_get_headers(&headers), Ordering::Relaxed);
                    self.inner.get_stream_with_max_sse_event_size(
                        uri.clone(),
                        session.clone(),
                        last.clone(),
                        auth,
                        headers,
                        max,
                    )
                })
                .await;
            if !retry_initial
                || !outbound_legacy.load(Ordering::Relaxed)
                || retry == 2
                || !result.as_ref().err().is_some_and(get_network_failure)
            {
                trace.attribute("mcp.retry_count", i64::from(retry));
                return match result {
                    Ok(stream) => Ok(trace.stream(
                        crate::mcp_tool_response::normalize_event_stream(stream),
                        false,
                    )),
                    Err(error) => {
                        trace.error(&error);
                        trace.finish();
                        Err(error)
                    }
                };
            }
            // Match the pinned AI SDK initial-open policy: two retries, 1s then 1.5s.
            // This future stays owned by rmcp's single common-stream task. Drop/close
            // aborts its wait; no detached timer can reopen a stopped session.
            let wait = tokio::time::sleep(std::time::Duration::from_millis(if retry == 0 {
                1000
            } else {
                1500
            }));
            retry += 1;
            #[cfg(test)]
            let mut wait_guard = RetryWaitGuard {
                observer: self.get_retry_started.clone(),
                finished: false,
            };
            #[cfg(test)]
            if let Some(observer) = &self.get_retry_started {
                observer.started.notify_one();
            }
            wait.await;
            #[cfg(test)]
            {
                wait_guard.finished = true;
            }
        }
    }

    fn for_message(&self, message: &ClientJsonRpcMessage) -> Self {
        let mut client = self.clone();
        client.call_context = crate::mcp_call_context::context(message).cloned();
        if let Some(call) = &client.call_context {
            client.context = call.requester.clone();
        }
        client
    }

    async fn headers(
        &self,
        mut protocol: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(Option<String>, HashMap<HeaderName, HeaderValue>), StreamableHttpError<McpHttpError>>
    {
        if let Some(call) = &self.call_context {
            call.ensure_active().map_err(McpHttpError::auth)?;
        }
        let future = async {
            let callback = self
                .call_context
                .as_ref()
                .map(|call| call.callback.clone())
                .unwrap_or_else(crate::session_context::connection_callback_context);
            let mut headers = match crate::mcp_client::resolve_request_headers_with_context(
                &self.connection,
                true,
                callback,
            )
            .await
            {
                Ok(headers) => headers,
                // Metadata/public tools may be available without a grant (Eve #4415).
                // Principal forwarding still belongs to this actual request's caller.
                Err(ConnectionAuthError::Required(_)) => Default::default(),
                Err(error) => return Err(error),
            };
            crate::mcp_client::apply_forwarded_principal_header(&self.connection, &mut headers)?;
            Ok(headers)
        };
        let result = match &self.context {
            Some(ctx) => scoped(ctx.clone(), future).await,
            None => future.await,
        };
        if let Some(call) = &self.call_context {
            call.ensure_active().map_err(McpHttpError::auth)?;
        }
        let mut headers = result.map_err(McpHttpError::auth)?;
        let key = headers
            .keys()
            .find(|name| name.eq_ignore_ascii_case("authorization"))
            .cloned();
        let auth = key.and_then(|key| headers.remove(&key)).map(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
                .unwrap_or(&value)
                .to_string()
        });
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                McpHttpError::auth(ConnectionAuthError::Other(
                    "Invalid MCP request header name".into(),
                ))
            })?;
            let value = HeaderValue::from_str(&value).map_err(|_| {
                McpHttpError::auth(ConnectionAuthError::Other(
                    "Invalid MCP request header value".into(),
                ))
            })?;
            protocol.insert(name, value);
        }
        Ok((auth, protocol))
    }

    pub(crate) async fn invalidate(&self, token: &str) {
        if self
            .call_context
            .as_ref()
            .is_some_and(|call| call.ensure_active().is_err())
        {
            return;
        }
        let future = async {
            let Ok(Some(authorization)) =
                resolve_connection_authorization(&self.connection, None).await
            else {
                return;
            };
            invalidate_rejected_scoped_token(
                &ScopedAuthorization {
                    bound_responder: None,
                    principal_binding: Default::default(),
                    instance_id: self.connection.instance_id.clone(),
                    scope: self.connection.connection_name.clone(),
                    authorization,
                    connection: self.connection.authorization_context(),
                },
                token,
            )
            .await;
        };
        match &self.context {
            Some(ctx) => scoped(ctx.clone(), future).await,
            None => future.await,
        }
    }

    async fn send<T, F, Fut>(
        &self,
        protocol: HashMap<HeaderName, HeaderValue>,
        send: F,
    ) -> Result<T, StreamableHttpError<McpHttpError>>
    where
        F: Fn(Option<String>, HashMap<HeaderName, HeaderValue>) -> Fut,
        Fut: Future<Output = Result<T, StreamableHttpError<reqwest_mcp::Error>>>,
    {
        let mut trace = crate::mcp_telemetry::Trace::with_parent(
            "http/attempt",
            &self.telemetry_context.lock().clone(),
        );
        trace.attribute("mcp.attempt", 1_i64);
        let prepared = trace.scope(self.headers(protocol.clone())).await;
        let (auth, headers) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                trace.error(&error);
                trace.finish();
                return Err(error);
            }
        };
        let result = trace.scope(send(auth.clone(), headers)).await;
        if let Err(error) = &result {
            trace.error(error);
        }
        trace.finish();
        if result.as_ref().err().and_then(read_http_status_generic) == Some(401)
            && let Some(rejected) = auth
        {
            let mut refresh = crate::mcp_telemetry::Trace::with_parent(
                "authorization/refresh",
                &self.telemetry_context.lock().clone(),
            );
            refresh.scope(self.invalidate(&rejected)).await;
            let prepared = refresh.scope(self.headers(protocol)).await;
            let (fresh, headers) = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    refresh.error(&error);
                    refresh.finish();
                    return Err(error);
                }
            };
            refresh.finish();
            // A refused refresh must not cause an anonymous retry of an authenticated effect.
            if fresh.is_some() {
                let mut retry = crate::mcp_telemetry::Trace::with_parent(
                    "http/attempt",
                    &self.telemetry_context.lock().clone(),
                );
                retry.attribute("mcp.attempt", 2_i64);
                let retried = retry.scope(send(fresh.clone(), headers)).await;
                if let Err(error) = &retried {
                    retry.error(error);
                }
                retry.finish();
                if retried.as_ref().err().and_then(read_http_status_generic) == Some(401)
                    && let Some(token) = fresh
                {
                    self.invalidate(&token).await;
                }
                return retried.map_err(McpHttpError::transport);
            }
        }
        result.map_err(McpHttpError::transport)
    }
}

fn legacy_get_headers(headers: &HashMap<HeaderName, HeaderValue>) -> bool {
    !headers.contains_key(&HeaderName::from_static("last-event-id"))
        && headers
            .get(&HeaderName::from_static("mcp-protocol-version"))
            .is_some_and(|value| {
                value.to_str().is_ok_and(|version| {
                    matches!(
                        version,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | "2025-11-25"
                    )
                })
            })
}

fn get_network_failure(error: &StreamableHttpError<McpHttpError>) -> bool {
    let StreamableHttpError::Client(error) = error else {
        return false;
    };
    let Some(StreamableHttpError::Client(error)) = error
        .source
        .downcast_ref::<StreamableHttpError<reqwest_mcp::Error>>()
    else {
        return false;
    };
    error.status().is_none()
        && (error.is_connect() || error.is_timeout() || (error.is_request() && !error.is_builder()))
}

fn read_http_status_generic(error: &StreamableHttpError<reqwest_mcp::Error>) -> Option<u16> {
    read_http_status(error)
}

impl StreamableHttpClient for CredentialHttpClient {
    type Error = McpHttpError;
    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        _auth: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let client = self.for_message(&message);
        let mut trace =
            crate::mcp_telemetry::Trace::message(&message, &self.telemetry_context.lock().clone());
        trace.attribute("http.request.method", "POST");
        let result = trace
            .scope(client.send(headers, |auth, mut headers| async {
                if let Some(value) = traceparent(&self.telemetry_context.lock().clone())
                    && !headers.contains_key("traceparent")
                {
                    headers.insert(HeaderName::from_static("traceparent"), value);
                }
                if crate::mcp_tool_response::is_tool_call(&message) {
                    // This closure runs for each actual attempt, including an authenticated 401
                    // retry. GET/control requests cannot overwrite a tool's rejection identity.
                    *self.tool_bearer.lock() = auth.clone();
                    crate::mcp_tool_response::post_tool_message(
                        &self.inner,
                        uri.clone(),
                        message.clone(),
                        session.clone(),
                        auth,
                        headers,
                        16 * 1024 * 1024,
                    )
                    .await
                } else {
                    self.inner
                        .post_message(uri.clone(), message.clone(), session.clone(), auth, headers)
                        .await
                }
            }))
            .await;
        match result {
            Ok(response) => Ok(trace.post_response(response)),
            Err(error) => {
                trace.error(&error);
                trace.finish();
                Err(error)
            }
        }
    }
    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        _auth: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
        max: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let client = self.for_message(&message);
        let mut trace =
            crate::mcp_telemetry::Trace::message(&message, &self.telemetry_context.lock().clone());
        trace.attribute("http.request.method", "POST");
        let result = trace
            .scope(client.send(headers, |auth, mut headers| async {
                if let Some(value) = traceparent(&self.telemetry_context.lock().clone())
                    && !headers.contains_key("traceparent")
                {
                    headers.insert(HeaderName::from_static("traceparent"), value);
                }
                if crate::mcp_tool_response::is_tool_call(&message) {
                    // This closure runs for each actual attempt, including an authenticated 401
                    // retry. GET/control requests cannot overwrite a tool's rejection identity.
                    *self.tool_bearer.lock() = auth.clone();
                    crate::mcp_tool_response::post_tool_message(
                        &self.inner,
                        uri.clone(),
                        message.clone(),
                        session.clone(),
                        auth,
                        headers,
                        max,
                    )
                    .await
                } else {
                    self.inner
                        .post_message_with_max_sse_event_size(
                            uri.clone(),
                            message.clone(),
                            session.clone(),
                            auth,
                            headers,
                            max,
                        )
                        .await
                }
            }))
            .await;
        match result {
            Ok(response) => Ok(trace.post_response(response)),
            Err(error) => {
                trace.error(&error);
                trace.finish();
                Err(error)
            }
        }
    }
    async fn delete_session(
        &self,
        uri: Arc<str>,
        session: Arc<str>,
        _auth: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        self.send(headers, |auth, headers| {
            self.inner
                .delete_session(uri.clone(), session.clone(), auth, headers)
        })
        .await
    }
    async fn get_stream(
        &self,
        uri: Arc<str>,
        session: Option<Arc<str>>,
        last: Option<String>,
        _auth: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<BoxedSseResponse, StreamableHttpError<Self::Error>> {
        self.open_get(uri, session, last, headers, 16 * 1024 * 1024)
            .await
    }
    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session: Option<Arc<str>>,
        last: Option<String>,
        _auth: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
        max: usize,
    ) -> Result<BoxedSseResponse, StreamableHttpError<Self::Error>> {
        self.open_get(uri, session, last, headers, max).await
    }
}

fn traceparent(context: &opentelemetry::Context) -> Option<HeaderValue> {
    use opentelemetry::trace::TraceContextExt;
    let span = context.span();
    let parent = span.span_context();
    parent
        .is_valid()
        .then(|| {
            HeaderValue::from_str(&format!(
                "00-{}-{}-{:02x}",
                parent.trace_id(),
                parent.span_id(),
                parent.trace_flags().to_u8()
            ))
            .ok()
        })
        .flatten()
}
