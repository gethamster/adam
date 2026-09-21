//! HTTP client for talking to a deployed eve agent (`client/client.ts`).

use std::sync::Arc;

use adam_protocol::routes::{EVE_HEALTH_ROUTE_PATH, EVE_INFO_ROUTE_PATH};
use bytes::Bytes;
use futures::future::BoxFuture;

use crate::agent_info::{AgentInfoResponseError, AgentInfoResult, parse_agent_info_result};
use crate::cancel::CancelSignal;
use crate::client_error::ClientError;
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
use crate::clock::GlooSleeper;
use crate::clock::Sleeper;
#[cfg(not(target_arch = "wasm32"))]
use crate::clock::TokioSleeper;
use crate::health::{HealthResponseError, HealthResult, parse_health_result};
use crate::sessions::ClientSessions;
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
use crate::transport::GlooTransport;
#[cfg(not(target_arch = "wasm32"))]
use crate::transport::ReqwestTransport;
use crate::transport::{
    HttpTransport, Method, RedirectPolicy, TransportRequest, TransportResponse,
};
use crate::types::{ClientAuth, ClientOptions, HeadersValue, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER};

#[derive(Debug, thiserror::Error)]
pub enum HealthError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error(transparent)]
    Response(#[from] HealthResponseError),
}

#[derive(Debug, thiserror::Error)]
pub enum InfoError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error(transparent)]
    Response(#[from] AgentInfoResponseError),
}

/// Internal configuration a [`crate::session::ClientSession`] uses without depending on `Client`.
#[derive(Clone)]
pub struct SessionContext {
    pub host: String,
    pub redirect: RedirectPolicy,
    pub transport: Arc<dyn HttpTransport>,
    pub sleeper: Arc<dyn Sleeper>,
    resolve_headers_fn: Arc<
        dyn Fn(Option<Vec<(String, String)>>) -> BoxFuture<'static, Vec<(String, String)>>
            + Send
            + Sync,
    >,
}

impl SessionContext {
    pub async fn resolve_headers(
        &self,
        per_request: Option<Vec<(String, String)>>,
    ) -> Vec<(String, String)> {
        (self.resolve_headers_fn)(per_request).await
    }
}

/// HTTP client for talking to a deployed eve agent.
///
/// A single client is bound to one host and auth configuration. Its `sessions` collection can
/// create or attach many independent fixed session handles.
pub struct Client {
    auth: Option<ClientAuth>,
    headers: Option<HeadersValue>,
    host: String,
    redirect: RedirectPolicy,
    transport: Arc<dyn HttpTransport>,
    pub sessions: ClientSessions,
}

impl Client {
    /// Native production constructor: `reqwest` + a real tokio-backed clock. See
    /// [`Client::new_wasm`] for the wasm32 (`gloo-net`/`gloo-timers`) equivalent, or
    /// [`Client::with_transport`] to plug in any other [`HttpTransport`]/[`Sleeper`] pair.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(options: ClientOptions) -> Self {
        Self::with_transport(
            options,
            Arc::new(ReqwestTransport::default()),
            Arc::new(TokioSleeper),
        )
    }

    /// wasm32 production constructor: `gloo-net` (browser `fetch()`) + `gloo-timers`/`Date.now()`
    /// — the `use_agent` hook's target (`adam-web`'s only allowed non-`adam-protocol` dependency
    /// is this crate). Requires the `wasm` feature.
    #[cfg(all(target_arch = "wasm32", feature = "wasm"))]
    pub fn new_wasm(options: ClientOptions) -> Self {
        Self::with_transport(options, Arc::new(GlooTransport), Arc::new(GlooSleeper))
    }

    pub fn with_transport(
        options: ClientOptions,
        transport: Arc<dyn HttpTransport>,
        sleeper: Arc<dyn Sleeper>,
    ) -> Self {
        let ClientOptions {
            host,
            auth,
            headers,
            redirect,
        } = options;
        let redirect = redirect.unwrap_or_default();
        let context = build_session_context(
            host.clone(),
            redirect,
            transport.clone(),
            sleeper,
            auth.clone(),
            headers.clone(),
        );
        Self {
            auth,
            headers,
            host,
            redirect,
            transport,
            sessions: ClientSessions::new(context),
        }
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    /// Checks the health of the eve agent server.
    pub async fn health(&self) -> Result<HealthResult, HealthError> {
        let url = crate::url::create_client_url(&self.host, EVE_HEALTH_ROUTE_PATH, None);
        let headers = self.resolve_headers(None).await;
        let request = TransportRequest::get(url)
            .headers(headers)
            .redirect(self.redirect);
        let response = self.transport.send(request).await?;
        let status = response.status;
        let text = response.text().await?;
        if !(200..300).contains(&status) {
            return Err(ClientError::new(status, text, Vec::new()).into());
        }
        Ok(parse_health_result(&text)?)
    }

    /// Fetches the agent inspection payload from `GET /eve/v1/info`.
    pub async fn info(&self, signal: Option<CancelSignal>) -> Result<AgentInfoResult, InfoError> {
        let response = self
            .fetch_raw(EVE_INFO_ROUTE_PATH, Method::Get, None, None, signal)
            .await?;
        let status = response.status;
        let text = response.text().await?;
        if !(200..300).contains(&status) {
            return Err(ClientError::new(status, text, Vec::new()).into());
        }
        Ok(parse_agent_info_result(&text)?)
    }

    /// Performs an authenticated fetch against a path on this eve target.
    pub async fn fetch(
        &self,
        path: &str,
        method: Method,
        body: Option<Bytes>,
        headers: Option<Vec<(String, String)>>,
        signal: Option<CancelSignal>,
    ) -> Result<TransportResponse, crate::transport::TransportError> {
        self.fetch_raw(path, method, body, headers, signal).await
    }

    async fn fetch_raw(
        &self,
        path: &str,
        method: Method,
        body: Option<Bytes>,
        headers: Option<Vec<(String, String)>>,
        signal: Option<CancelSignal>,
    ) -> Result<TransportResponse, crate::transport::TransportError> {
        let url = crate::url::create_client_url(&self.host, path, None);
        let resolved_headers = self.resolve_headers(headers).await;
        let request = TransportRequest {
            method,
            url,
            headers: resolved_headers,
            body,
            redirect: self.redirect,
            signal,
        };
        self.transport.send(request).await
    }

    async fn resolve_headers(
        &self,
        per_request: Option<Vec<(String, String)>>,
    ) -> Vec<(String, String)> {
        resolve_client_headers(&self.headers, &self.auth, per_request).await
    }
}

pub(crate) fn build_session_context(
    host: String,
    redirect: RedirectPolicy,
    transport: Arc<dyn HttpTransport>,
    sleeper: Arc<dyn Sleeper>,
    auth: Option<ClientAuth>,
    headers: Option<HeadersValue>,
) -> SessionContext {
    let resolve_headers_fn: Arc<
        dyn Fn(Option<Vec<(String, String)>>) -> BoxFuture<'static, Vec<(String, String)>>
            + Send
            + Sync,
    > = Arc::new(move |per_request: Option<Vec<(String, String)>>| {
        let headers = headers.clone();
        let auth = auth.clone();
        Box::pin(async move { resolve_client_headers(&headers, &auth, per_request).await })
    });
    SessionContext {
        host,
        redirect,
        transport,
        sleeper,
        resolve_headers_fn,
    }
}

async fn resolve_client_headers(
    headers: &Option<HeadersValue>,
    auth: &Option<ClientAuth>,
    per_request: Option<Vec<(String, String)>>,
) -> Vec<(String, String)> {
    let base = match headers {
        Some(h) => h.resolve().await,
        None => Vec::new(),
    };
    let auth_headers = resolve_auth_headers(auth).await;

    let mut resolved: Vec<(String, String)> = Vec::new();
    let mut set = |name: String, value: String| {
        if let Some(existing) = resolved
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(&name))
        {
            existing.1 = value;
        } else {
            resolved.push((name, value));
        }
    };
    for (k, v) in base {
        set(k, v);
    }
    for (k, v) in auth_headers {
        set(k, v);
    }
    if let Some(per_request) = per_request {
        for (k, v) in per_request {
            set(k, v);
        }
    }
    resolved
}

async fn resolve_auth_headers(auth: &Option<ClientAuth>) -> Vec<(String, String)> {
    let Some(auth) = auth else { return Vec::new() };
    match auth {
        ClientAuth::VercelOidc { token } => {
            let value = token.resolve().await;
            let value = value.trim();
            if value.is_empty() {
                Vec::new()
            } else {
                vec![
                    ("authorization".to_string(), format!("Bearer {value}")),
                    (
                        VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER.to_string(),
                        value.to_string(),
                    ),
                ]
            }
        }
        ClientAuth::Bearer(token) => {
            let value = token.resolve().await;
            let value = value.trim();
            if value.is_empty() {
                Vec::new()
            } else {
                vec![("authorization".to_string(), format!("Bearer {value}"))]
            }
        }
        ClientAuth::Basic { username, password } => {
            let password = password.resolve().await;
            vec![(
                "authorization".to_string(),
                format!("Basic {}", encode_basic_credentials(username, &password)),
            )]
        }
    }
}

fn encode_basic_credentials(username: &str, password: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"))
}
