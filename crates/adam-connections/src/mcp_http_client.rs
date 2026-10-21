//! Request-time credentials for the MCP HTTP transport. No bearer is frozen into a session.
use std::{collections::HashMap, sync::Arc};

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
    mcp_client::{read_http_status, resolve_request_headers},
    resolve_authorization::resolve_connection_authorization,
    resolved::ResolvedConnection,
    scoped_authorization::{ScopedAuthorization, invalidate_rejected_scoped_token},
};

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
    tool_bearer: Arc<parking_lot::Mutex<Option<String>>>,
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
            tool_bearer: Arc::default(),
        }
    }

    pub(crate) fn with_tool_bearer(
        mut self,
        bearer: Arc<parking_lot::Mutex<Option<String>>>,
    ) -> Self {
        self.tool_bearer = bearer;
        self
    }

    async fn headers(
        &self,
        mut protocol: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(Option<String>, HashMap<HeaderName, HeaderValue>), StreamableHttpError<McpHttpError>>
    {
        let future = resolve_request_headers(&self.connection, true);
        let result = match &self.context {
            Some(ctx) => scoped(ctx.clone(), future).await,
            None => future.await,
        };
        let mut headers = match result {
            Ok(headers) => headers,
            // Metadata and public tools may be available without a grant. Authorization starts
            // only when the server actually challenges the request (Eve #4415).
            Err(ConnectionAuthError::Required(_)) => Default::default(),
            Err(error) => return Err(McpHttpError::auth(error)),
        };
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
        let (auth, headers) = self.headers(protocol.clone()).await?;
        let result = send(auth.clone(), headers).await;
        if result.as_ref().err().and_then(read_http_status_generic) == Some(401)
            && let Some(rejected) = auth
        {
            self.invalidate(&rejected).await;
            let (fresh, headers) = self.headers(protocol).await?;
            // A refused refresh must not cause an anonymous retry of an authenticated effect.
            if fresh.is_some() {
                let retried = send(fresh.clone(), headers).await;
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
        self.send(headers, |auth, headers| async {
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
        })
        .await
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
        self.send(headers, |auth, headers| async {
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
        })
        .await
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
        self.send(headers, |auth, headers| {
            self.inner
                .get_stream(uri.clone(), session.clone(), last.clone(), auth, headers)
        })
        .await
        .map(crate::mcp_tool_response::normalize_event_stream)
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
        self.send(headers, |auth, headers| {
            self.inner.get_stream_with_max_sse_event_size(
                uri.clone(),
                session.clone(),
                last.clone(),
                auth,
                headers,
                max,
            )
        })
        .await
        .map(crate::mcp_tool_response::normalize_event_stream)
    }
}
