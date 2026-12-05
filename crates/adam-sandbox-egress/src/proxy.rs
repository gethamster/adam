//! The proxy server itself: an HTTP CONNECT + plain-HTTP forward proxy listening on localhost.
//!
//! A plain (non-`CONNECT`) request is treated as classic HTTP forward-proxying: the request's
//! absolute-form URI names the upstream directly. Plain HTTP is policy-checked and relayed
//! only when the matching policy has no header transforms; broker credentials require TLS.
//! A `CONNECT host:port` request is the HTTPS path: once
//! the policy allows `host`, the proxy answers `200 Connection Established`, takes over the
//! raw TCP stream (`hyper::upgrade`), terminates TLS on it itself using a certificate
//! [`crate::cert_resolver::DynamicCertResolver`] mints for `host` on the fly, and relays each
//! decrypted inner request to the real `host` over its own (real-CA-verified) outbound TLS
//! connection — the "TLS-terminating" half of this crate's job, which is what makes header
//! injection possible on an HTTPS request in the first place (a plain forward proxy can only see
//! the encrypted bytes of a `CONNECT`ed HTTPS request; it cannot inject a header into it).

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use adam_definitions::BoxError;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::header::{HOST, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::Client as LegacyClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::RwLock;
use tokio::net::{TcpListener, TcpStream};

use adam_definitions::sandbox::{SandboxCredentialOverlay, SandboxNetworkPolicy};

use crate::ca::CertificateAuthority;
use crate::cert_resolver::DynamicCertResolver;
use crate::policy::{self, PolicyDecision};

type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

const BODY_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const MAX_IN_FLIGHT_REQUESTS: usize = 32;
const MAX_CONNECTIONS: usize = 64;

// Streams retain no complete body and hold their admission slot until consumed or dropped.
struct StreamingBody<B> {
    inner: Pin<Box<B>>,
    deadline: Pin<Box<tokio::time::Sleep>>,
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl<B: Body<Data = Bytes> + Send + 'static> Body for StreamingBody<B>
where
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err("egress body deadline exceeded".into())));
        }
        match self.inner.as_mut().poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error.into()))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn streaming_body<B>(body: B, permit: Option<tokio::sync::OwnedSemaphorePermit>) -> ProxyBody
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    StreamingBody {
        inner: Box::pin(body),
        deadline: Box::pin(tokio::time::sleep(BODY_TIMEOUT)),
        _permit: permit,
    }
    .boxed_unsync()
}

fn full_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}
type OutboundClient = LegacyClient<hyper_rustls::HttpsConnector<HttpConnector>, ProxyBody>;

/// One forwarded-or-denied request, handed to the proxy's optional logging hook.
#[derive(Clone, Debug)]
pub struct EgressLogEntry {
    pub method: String,
    pub host: String,
    pub path: String,
    pub allowed: bool,
    pub status: Option<u16>,
}

pub type LogFn = Arc<dyn Fn(&EgressLogEntry) + Send + Sync>;

struct SharedState {
    policy: RwLock<SandboxNetworkPolicy>,
    overlays: RwLock<BTreeMap<String, SandboxCredentialOverlay>>,
    ca: Arc<CertificateAuthority>,
    tls_config: Arc<rustls::ServerConfig>,
    outbound: OutboundClient,
    request_slots: Arc<tokio::sync::Semaphore>,
    connection_slots: Arc<tokio::sync::Semaphore>,
    stopped: tokio::sync::watch::Sender<bool>,
    credential_ports: Vec<u16>,
    log: Option<LogFn>,
    /// When set, every accepted connection must open with `ADAM-EGRESS <token>\n` before any
    /// HTTP bytes; connections that do not are dropped unanswered.
    connection_token: Option<String>,
    /// When set, every request must carry `Proxy-Authorization` with exactly this value
    /// (`Basic base64(adam:<password>)`); others get `407`.
    proxy_authorization: Option<String>,
}

/// The preamble a relay sends ahead of the proxied bytes when the proxy requires a
/// [connection token](EgressProxyOptions::connection_token).
pub const CONNECTION_TOKEN_PREAMBLE: &str = "ADAM-EGRESS ";

/// Extra knobs for [`EgressProxy::spawn_with_options`].
#[derive(Clone, Debug, Default)]
pub struct EgressProxyOptions {
    /// Requires every accepted connection to open with `ADAM-EGRESS <token>\n`. A backend that
    /// exposes the proxy to more than one sandbox (every container that can reach the host can
    /// reach its listener) sets this so only its own relay — which knows the token — can use the
    /// session's policy and the credentials it injects.
    pub connection_token: Option<String>,
    /// Requires every request to authenticate with HTTP Basic proxy credentials
    /// ([`PROXY_USERNAME`] and this password) in `Proxy-Authorization`, answering `407` otherwise.
    /// For a proxy on a host loopback port that any local process can connect to, where the
    /// sandboxed client cannot send a connection-token preamble but does honour credentials in
    /// `HTTP(S)_PROXY` (`http://adam:<password>@127.0.0.1:<port>`). The header is stripped
    /// before a request is forwarded upstream.
    pub proxy_password: Option<String>,
    /// Additional HTTPS ports explicitly trusted for policy-injected headers. Port 443 is
    /// always trusted; the default rejects credential-bearing requests to other ports.
    pub credential_ports: Vec<u16>,
}

/// The user name paired with [`EgressProxyOptions::proxy_password`].
pub const PROXY_USERNAME: &str = "adam";

/// The `Proxy-Authorization` value a client sends for `password`.
pub fn proxy_authorization_value(password: &str) -> String {
    use base64::Engine as _;
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{PROXY_USERNAME}:{password}"))
    )
}

/// A running egress proxy. Dropping this stops accepting new connections (the accept loop holds
/// only a `Weak` reference to `SharedState`... actually holds the listener directly and exits
/// when told to via [`EgressProxy::shutdown`]).
pub struct EgressProxy {
    local_addr: SocketAddr,
    state: Arc<SharedState>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    accept_task: Option<tokio::task::JoinHandle<()>>,
}

impl EgressProxy {
    /// Binds `bind_addr` (use `127.0.0.1:0` for an ephemeral port, as the integration test
    /// does) and starts accepting connections in the background.
    ///
    /// `extra_trusted_ca_pem`, when given, is added to the *outbound* leg's trust store (the
    /// public Mozilla root set from `webpki-roots` stays trusted too) — the certificate the
    /// proxy itself presents to real upstreams when re-establishing TLS after terminating a
    /// `CONNECT` tunnel. Production use leaves this `None`; it exists so a test (or a
    /// deployment that fronts an internal upstream signed by a private CA) can make the
    /// outbound leg trust a specific additional root without weakening the public trust store.
    pub async fn spawn(
        bind_addr: SocketAddr,
        initial_policy: SandboxNetworkPolicy,
        ca: Arc<CertificateAuthority>,
        log: Option<LogFn>,
        extra_trusted_ca_pem: Option<&str>,
    ) -> Result<Self, BoxError> {
        Self::spawn_with_options(
            bind_addr,
            initial_policy,
            ca,
            log,
            extra_trusted_ca_pem,
            EgressProxyOptions::default(),
        )
        .await
    }

    /// [`EgressProxy::spawn`] with [`EgressProxyOptions`].
    pub async fn spawn_with_options(
        bind_addr: SocketAddr,
        initial_policy: SandboxNetworkPolicy,
        ca: Arc<CertificateAuthority>,
        log: Option<LogFn>,
        extra_trusted_ca_pem: Option<&str>,
        options: EgressProxyOptions,
    ) -> Result<Self, BoxError> {
        crate::ensure_crypto_provider();

        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;

        let tls_config = Arc::new(
            rustls::ServerConfig::builder_with_provider(crate::crypto_provider())
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca.clone()))),
        );

        let mut root_store = rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        if let Some(pem) = extra_trusted_ca_pem {
            let mut reader = pem.as_bytes();
            for cert in rustls_pemfile::certs(&mut reader) {
                root_store.add(cert?)?;
            }
        }
        let outbound_tls_config =
            rustls::ClientConfig::builder_with_provider(crate::crypto_provider())
                .with_safe_default_protocol_versions()?
                .with_root_certificates(root_store)
                .with_no_client_auth();
        let https_connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(outbound_tls_config)
            .https_or_http()
            .enable_http1()
            .build();
        let outbound = LegacyClient::builder(TokioExecutor::new()).build(https_connector);

        let state = Arc::new(SharedState {
            policy: RwLock::new(initial_policy),
            overlays: RwLock::new(BTreeMap::new()),
            ca,
            tls_config,
            outbound,
            request_slots: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_REQUESTS)),
            connection_slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS)),
            stopped: tokio::sync::watch::channel(false).0,
            credential_ports: options.credential_ports,
            log,
            connection_token: options.connection_token,
            proxy_authorization: options
                .proxy_password
                .as_deref()
                .map(proxy_authorization_value),
        });

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
        let accept_state = state.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                let Ok(permit) = accept_state.connection_slots.clone().try_acquire_owned() else {
                                    continue;
                                };
                                let state = accept_state.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    tokio::select! {
                                        result = serve_connection(stream, state.clone()) => {
                                            if let Err(error) = result {
                                                tracing::debug!(%error, "egress proxy connection ended with an error");
                                            }
                                        }
                                        _ = wait_for_shutdown(&state) => {}
                                    }
                                });
                            }
                            Err(error) => {
                                tracing::warn!(%error, "egress proxy accept() failed");
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            state,
            shutdown: Some(shutdown_tx),
            accept_task: Some(accept_task),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn ca_cert_pem(&self) -> String {
        self.state.ca.ca_cert_pem().to_string()
    }

    pub fn ca(&self) -> &Arc<CertificateAuthority> {
        &self.state.ca
    }

    /// Reads the current base policy without any runtime-only credential overlays.
    /// The returned policy may contain authored header secrets and must not be logged.
    pub fn current_base_policy(&self) -> SandboxNetworkPolicy {
        self.state.policy.read().clone()
    }

    /// Replaces the live network policy every subsequent request (on new and already-open
    /// `CONNECT` tunnels alike — the check happens per request) is evaluated against.
    pub fn set_policy(&self, policy: SandboxNetworkPolicy) {
        *self.state.policy.write() = policy;
    }

    /// Installs a runtime-only credential generation without modifying the base policy.
    pub fn install_credential_overlay(
        &self,
        overlay: SandboxCredentialOverlay,
    ) -> Result<(), BoxError> {
        overlay.validate()?;
        let mut overlays = self.state.overlays.write();
        if overlays.len() >= 64 && !overlays.contains_key(&overlay.owner) {
            return Err("Too many active credential overlay owners.".into());
        }
        overlays.insert(overlay.owner.clone(), overlay);
        Ok(())
    }

    /// A stale owner cannot revoke a successor's credentials or another broker's overlay.
    pub fn remove_credential_overlay(&self, owner: &str, lease_id: &str) {
        let mut overlays = self.state.overlays.write();
        if overlays
            .get(owner)
            .is_some_and(|overlay| overlay.lease_id == lease_id)
        {
            overlays.remove(owner);
        }
    }

    pub fn has_credential_overlays(&self) -> bool {
        !self.state.overlays.read().is_empty()
    }

    /// Stops accepting connections and closes existing requests and TLS tunnels.
    pub async fn shutdown(mut self) {
        *self.state.policy.write() = SandboxNetworkPolicy::DENY_ALL;
        self.state.stopped.send_replace(true);
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.accept_task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for EgressProxy {
    fn drop(&mut self) {
        *self.state.policy.write() = SandboxNetworkPolicy::DENY_ALL;
        self.state.stopped.send_replace(true);
    }
}

async fn wait_for_shutdown(state: &SharedState) {
    let mut stopped = state.stopped.subscribe();
    if !*stopped.borrow() {
        let _ = stopped.changed().await;
    }
}

async fn serve_connection(mut stream: TcpStream, state: Arc<SharedState>) -> Result<(), BoxError> {
    if let Some(token) = &state.connection_token
        && !read_connection_token(&mut stream, token).await
    {
        return Err("egress proxy connection did not present the connection token".into());
    }
    let io = TokioIo::new(stream);
    let service = hyper::service::service_fn(move |req| handle_request(req, state.clone()));
    hyper::server::conn::http1::Builder::new()
        .serve_connection(io, service)
        .with_upgrades()
        .await?;
    Ok(())
}

async fn handle_request(
    mut req: Request<Incoming>,
    state: Arc<SharedState>,
) -> Result<Response<ProxyBody>, Infallible> {
    let presented = req.headers_mut().remove(PROXY_AUTHORIZATION);
    if let Some(expected) = &state.proxy_authorization {
        let authorized = presented
            .as_ref()
            .is_some_and(|value| constant_time_eq(value.as_bytes(), expected.as_bytes()));
        if !authorized {
            return Ok(proxy_auth_required());
        }
    }
    if req.method() == Method::CONNECT {
        return Ok(handle_connect(req, state).await);
    }
    Ok(handle_plain(req, state).await)
}

/// Reads the `ADAM-EGRESS <token>\n` preamble byte by byte (so no HTTP bytes after it are
/// consumed) and reports whether it matched. Bounded in length and time.
async fn read_connection_token(stream: &mut TcpStream, token: &str) -> bool {
    use tokio::io::AsyncReadExt;
    let expected = format!("{CONNECTION_TOKEN_PREAMBLE}{token}\n");
    let read = async {
        let mut line = Vec::with_capacity(expected.len());
        while line.len() < expected.len() {
            let byte = stream.read_u8().await.ok()?;
            line.push(byte);
            if byte == b'\n' {
                break;
            }
        }
        Some(line)
    };
    match tokio::time::timeout(std::time::Duration::from_secs(10), read).await {
        Ok(Some(line)) => constant_time_eq(&line, expected.as_bytes()),
        _ => false,
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

/// Handles a `CONNECT host:port` request: policy-checks `host`, answers
/// `200 Connection Established` (or a denial status), and — only on allow — takes over the
/// connection to terminate TLS and relay the tunnel.
async fn handle_connect(req: Request<Incoming>, state: Arc<SharedState>) -> Response<ProxyBody> {
    let authority = req
        .uri()
        .authority()
        .map(ToString::to_string)
        .unwrap_or_default();
    let host = host_only(&authority);
    let decision = policy::evaluate(&state.policy.read(), &host);
    log_entry(&state, "CONNECT", &host, "", decision.allowed, None);

    if !decision.allowed {
        return denied_response();
    }

    // The upgraded tunnel outlives the outer HTTP connection task, so it retains its own slot.
    let Ok(permit) = state.connection_slots.clone().try_acquire_owned() else {
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(full_body(Bytes::new()))
            .unwrap();
    };
    tokio::spawn(async move {
        let _permit = permit;
        tokio::select! {
            _ = wait_for_shutdown(&state) => {}
            result = async {
                let upgraded = hyper::upgrade::on(req).await?;
                relay_tls_tunnel(upgraded, host, authority, state.clone()).await
            } => {
                if let Err(error) = result {
                    tracing::debug!(%error, "egress proxy TLS tunnel ended with an error");
                }
            }
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

async fn relay_tls_tunnel(
    upgraded: hyper::upgrade::Upgraded,
    host: String,
    authority: String,
    state: Arc<SharedState>,
) -> Result<(), BoxError> {
    let acceptor = tokio_rustls::TlsAcceptor::from(state.tls_config.clone());
    let tls_stream = acceptor.accept(TokioIo::new(upgraded)).await?;
    let io = TokioIo::new(tls_stream);

    let service = hyper::service::service_fn(move |inner_req: Request<Incoming>| {
        let host = host.clone();
        let authority = authority.clone();
        let state = state.clone();
        async move { Ok::<_, Infallible>(forward_https(inner_req, &host, &authority, &state).await) }
    });

    hyper::server::conn::http1::Builder::new()
        .serve_connection(io, service)
        .await?;
    Ok(())
}

async fn forward_https(
    req: Request<Incoming>,
    host: &str,
    authority: &str,
    state: &Arc<SharedState>,
) -> Response<ProxyBody> {
    let path = req
        .uri()
        .path_and_query()
        .map(ToString::to_string)
        .unwrap_or_else(|| "/".to_string());
    // `authority` (not `host`) so the CONNECT target's port survives onto the outbound leg — a
    // bare `host` would silently default to port 443, which is wrong whenever the CONNECT
    // target used a non-default port (every test in this module does, since they bind ephemeral
    // ports; a real `CONNECT host:443` still round-trips correctly through this same path).
    let uri: Uri = match format!("https://{authority}{path}").parse() {
        Ok(uri) => uri,
        Err(_) => return bad_gateway(),
    };
    let decision = evaluate_request(state, host, req.headers());
    if !decision.allowed || !headers_allowed(&uri, &decision, state) {
        log_entry(state, req.method().as_str(), host, &path, false, None);
        return denied_response();
    }
    let response = forward(req, uri, &decision, state).await;
    let status = response.as_ref().ok().map(|r| r.status().as_u16());
    log_entry(state, "GET", host, &path, true, status);
    response.unwrap_or_else(|error| {
        tracing::warn!(%error, host, "egress proxy failed to forward a tunneled HTTPS request");
        bad_gateway()
    })
}

/// Handles a plain (non-`CONNECT`) forward-proxy request: the request line already names the
/// upstream in full (`GET http://host/path HTTP/1.1`). Header transforms require HTTPS;
/// ordinary HTTP without transforms remains available when policy permits it.
async fn handle_plain(req: Request<Incoming>, state: Arc<SharedState>) -> Response<ProxyBody> {
    let host = req
        .uri()
        .host()
        .map(str::to_string)
        .or_else(|| header_host(&req))
        .unwrap_or_default();
    let path = req
        .uri()
        .path_and_query()
        .map(ToString::to_string)
        .unwrap_or_else(|| "/".to_string());
    let method = req.method().to_string();

    let decision = evaluate_request(&state, &host, req.headers());
    if !decision.allowed || !headers_allowed(req.uri(), &decision, &state) {
        log_entry(&state, &method, &host, &path, false, None);
        return denied_response();
    }

    let uri = req.uri().clone();
    let response = forward(req, uri, &decision, &state).await;
    let status = response.as_ref().ok().map(|r| r.status().as_u16());
    log_entry(&state, &method, &host, &path, true, status);
    response.unwrap_or_else(|error| {
        tracing::warn!(%error, host, "egress proxy failed to forward a plain HTTP request");
        bad_gateway()
    })
}

async fn forward(
    req: Request<Incoming>,
    uri: Uri,
    decision: &PolicyDecision,
    state: &Arc<SharedState>,
) -> Result<Response<ProxyBody>, BoxError> {
    let Ok(permit) = state.request_slots.clone().try_acquire_owned() else {
        return Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(full_body(Bytes::new()))?);
    };
    let (mut parts, body) = req.into_parts();
    parts.uri = uri;
    for (name, value) in &decision.inject_headers {
        if let (Ok(name), Ok(value)) = (
            hyper::header::HeaderName::try_from(name.as_str()),
            hyper::header::HeaderValue::try_from(value.as_str()),
        ) {
            parts.headers.insert(name, value);
        }
    }
    let outbound_req = Request::from_parts(parts, streaming_body(body, None));
    let upstream_response =
        tokio::time::timeout(BODY_TIMEOUT, state.outbound.request(outbound_req)).await??;
    let (parts, body) = upstream_response.into_parts();
    Ok(Response::from_parts(
        parts,
        streaming_body(body, Some(permit)),
    ))
}

fn evaluate_request(state: &SharedState, host: &str, headers: &hyper::HeaderMap) -> PolicyDecision {
    let mut decision = policy::evaluate_request(&state.policy.read(), host, headers);
    if !decision.allowed {
        return decision;
    }
    // Overlays may inject credentials only where the separately owned base permits egress.
    for overlay in state.overlays.read().values() {
        let policy = SandboxNetworkPolicy::Allow {
            allow: overlay.rules.clone(),
        };
        let matched = policy::evaluate_request(&policy, host, headers);
        decision.inject_headers.extend(matched.inject_headers);
    }
    decision
}

fn headers_allowed(uri: &Uri, decision: &PolicyDecision, state: &SharedState) -> bool {
    decision.inject_headers.is_empty()
        || (uri.scheme_str() == Some("https")
            && uri
                .port_u16()
                .is_none_or(|port| port == 443 || state.credential_ports.contains(&port)))
}

fn denied_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .body(full_body(Bytes::from_static(
            b"denied by adam sandbox network policy",
        )))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn proxy_auth_required() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::PROXY_AUTHENTICATION_REQUIRED)
        .header(PROXY_AUTHENTICATE, "Basic realm=\"adam-egress\"")
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn bad_gateway() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn host_only(authority: &str) -> String {
    authority
        .rsplit_once(':')
        .map_or(authority, |(host, _)| host)
        .to_string()
}

fn header_host(req: &Request<Incoming>) -> Option<String> {
    req.headers()
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .map(host_only)
}

fn log_entry(
    state: &Arc<SharedState>,
    method: &str,
    host: &str,
    path: &str,
    allowed: bool,
    status: Option<u16>,
) {
    if let Some(log) = &state.log {
        log(&EgressLogEntry {
            method: method.to_string(),
            host: host.to_string(),
            path: path.to_string(),
            allowed,
            status,
        });
    }
}

#[cfg(test)]
#[path = "proxy_git_tests.rs"]
mod git_tests;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_definitions::sandbox::{DomainRule, HeaderTransform};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use wiremock::matchers::{method as http_method, path as http_path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::ensure_crypto_provider;

    fn reqwest_client_trusting(ca_pem: &str, proxy_url: &str) -> reqwest::Client {
        let cert = reqwest::Certificate::from_pem(ca_pem.as_bytes()).unwrap();
        reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(proxy_url).unwrap())
            .add_root_certificate(cert)
            .build()
            .unwrap()
    }

    /// Spins up a bare-bones TLS "upstream" (not `wiremock`, which is plain-HTTP-only — see
    /// `adam-sandbox-egress`'s crate doc comment for why the proxy's outbound leg after a
    /// `CONNECT` tunnel needs a real TLS peer to round-trip through). Reads exactly one HTTP
    /// request, replies with a body that names whether `header_name` was present so a test can
    /// assert header injection happened on the *decrypted* request, and reports whether the
    /// caller's TLS handshake completed via the returned `CertificateAuthority`'s cert for
    /// `"localhost"`.
    async fn accept_tls_echo_loop(
        listener: TcpListener,
        tls_config: Arc<rustls::ServerConfig>,
        header_name: &'static str,
    ) {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let acceptor = tokio_rustls::TlsAcceptor::from(tls_config.clone());
            let mut tls = match acceptor.accept(stream).await {
                Ok(tls) => tls,
                Err(_) => continue,
            };
            let mut buf = vec![0u8; 8192];
            let mut total = 0;
            loop {
                let n = match tls.read(&mut buf[total..]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                total += n;
                if buf[..total].windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let request_text = String::from_utf8_lossy(&buf[..total]).to_lowercase();
            let saw_header = request_text.contains(&header_name.to_lowercase());
            let body = if saw_header {
                "header-seen"
            } else {
                "no-header"
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = tls.write_all(response.as_bytes()).await;
            let _ = tls.shutdown().await;
        }
    }

    /// Spins up the echo server on `127.0.0.1:<port>` and, at the *same* port number, on
    /// `[::1]:<port>` too — `localhost` can resolve to either address depending on the host's
    /// resolver configuration (macOS commonly tries the IPv6 result first), and the proxy's own
    /// outbound `HttpConnector` uses the system resolver the same way a real deployment's would,
    /// so the test upstream needs to be reachable on whichever one it happens to pick.
    async fn spawn_tls_upstream(
        ca: Arc<CertificateAuthority>,
        header_name: &'static str,
    ) -> SocketAddr {
        let listener_v4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener_v4.local_addr().unwrap();
        let listener_v6 = TcpListener::bind(("::1", addr.port())).await.ok();

        let tls_config = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca))),
        );
        tokio::spawn(accept_tls_echo_loop(
            listener_v4,
            tls_config.clone(),
            header_name,
        ));
        if let Some(listener_v6) = listener_v6 {
            tokio::spawn(accept_tls_echo_loop(listener_v6, tls_config, header_name));
        }
        addr
    }

    fn credential_policy(value: Option<&str>) -> SandboxNetworkPolicy {
        SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([(
                "localhost".into(),
                value
                    .map(|value| {
                        vec![DomainRule {
                            match_: None,
                            transform: Some(vec![HeaderTransform {
                                headers: BTreeMap::from([("authorization".into(), value.into())]),
                            }]),
                        }]
                    })
                    .unwrap_or_default(),
            )]),
        }
    }

    fn conditional_credential_policy(placeholder: &str, real: &str) -> SandboxNetworkPolicy {
        use adam_definitions::sandbox::{
            SandboxNetworkHeaderMatch, SandboxNetworkMatch, SandboxNetworkMatcher,
        };
        let mut policy = credential_policy(Some(real));
        let SandboxNetworkPolicy::Allow { allow } = &mut policy else {
            unreachable!()
        };
        allow.get_mut("localhost").unwrap()[0].match_ = Some(SandboxNetworkMatch {
            headers: Some(vec![SandboxNetworkHeaderMatch {
                key: Some(SandboxNetworkMatcher::Exact("AUTHORIZATION".into())),
                value: Some(SandboxNetworkMatcher::Regex(format!(
                    "^(Bearer|token|Basic) {placeholder}$"
                ))),
            }]),
        });
        policy
    }

    #[tokio::test]
    async fn existing_tls_tunnel_uses_live_permissions_and_credentials() {
        ensure_crypto_provider();
        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let config = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca.clone()))),
        );
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = upstream.accept().await {
                let config = config.clone();
                tokio::spawn(async move {
                    let tls = tokio_rustls::TlsAcceptor::from(config)
                        .accept(stream)
                        .await
                        .unwrap();
                    let service = hyper::service::service_fn(|req: Request<Incoming>| async move {
                        let authorization = req
                            .headers()
                            .get("authorization")
                            .map(|v| v.to_str().unwrap())
                            .unwrap_or("none")
                            .to_owned();
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(authorization))))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(tls), service)
                        .await;
                });
            }
        });
        let proxy = EgressProxy::spawn_with_options(
            "127.0.0.1:0".parse().unwrap(),
            credential_policy(Some("old")),
            ca.clone(),
            None,
            Some(ca.ca_cert_pem()),
            EgressProxyOptions {
                credential_ports: vec![addr.port()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut stream = TcpStream::connect(proxy.local_addr()).await.unwrap();
        stream
            .write_all(
                format!(
                    "CONNECT localhost:{} HTTP/1.1\r\nHost: localhost:{}\r\n\r\n",
                    addr.port(),
                    addr.port()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"HTTP/1.1 200"));
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca.ca_cert_pem().as_bytes()) {
            roots.add(cert.unwrap()).unwrap();
        }
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                rustls_pki_types::ServerName::try_from("localhost").unwrap(),
                stream,
            )
            .await
            .unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        for (policy, input, expected) in [
            (credential_policy(Some("old")), None, "old"),
            (credential_policy(Some("new")), None, "new"),
            (credential_policy(None), None, "none"),
            (
                conditional_credential_policy("old-placeholder", "real-old"),
                Some("Basic old-placeholder"),
                "real-old",
            ),
            (
                conditional_credential_policy("old-placeholder", "real-old"),
                Some("token old-placeholder"),
                "real-old",
            ),
            (
                conditional_credential_policy("old-placeholder", "real-old"),
                Some("Bearer old-placeholder"),
                "real-old",
            ),
            (
                conditional_credential_policy("old-placeholder", "real-old"),
                None,
                "none",
            ),
            (
                conditional_credential_policy("old-placeholder", "real-old"),
                Some("Bearer wrong"),
                "Bearer wrong",
            ),
            (
                conditional_credential_policy("new-placeholder", "real-new"),
                Some("Bearer old-placeholder"),
                "Bearer old-placeholder",
            ),
            (
                conditional_credential_policy("new-placeholder", "real-new"),
                Some("Bearer new-placeholder"),
                "real-new",
            ),
            (
                credential_policy(None),
                Some("Bearer new-placeholder"),
                "Bearer new-placeholder",
            ),
        ] {
            proxy.set_policy(policy);
            let mut request = Request::builder().uri("/").header(HOST, "localhost");
            if let Some(input) = input {
                request = request.header("Authorization", input);
            }
            let req = request.body(Full::new(Bytes::new())).unwrap();
            let response = sender.send_request(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                expected
            );
        }
        let overlay = |owner: &str, lease: &str, placeholder: &str, secret: &str| {
            let SandboxNetworkPolicy::Allow { allow } =
                conditional_credential_policy(placeholder, secret)
            else {
                unreachable!()
            };
            SandboxCredentialOverlay {
                owner: owner.into(),
                lease_id: lease.into(),
                rules: allow,
            }
        };
        proxy.set_policy(credential_policy(None));
        proxy
            .install_credential_overlay(overlay("git", "old", "old-placeholder", "old-secret"))
            .unwrap();
        proxy
            .install_credential_overlay(overlay(
                "other",
                "other",
                "other-placeholder",
                "other-secret",
            ))
            .unwrap();
        proxy
            .install_credential_overlay(overlay("git", "new", "new-placeholder", "new-secret"))
            .unwrap();
        proxy.remove_credential_overlay("git", "old");
        for (input, expected) in [
            ("Bearer old-placeholder", "Bearer old-placeholder"),
            ("Basic new-placeholder", "new-secret"),
            ("token other-placeholder", "other-secret"),
        ] {
            let request = Request::builder()
                .uri("/")
                .header(HOST, "localhost")
                .header("authorization", input)
                .body(Full::new(Bytes::new()))
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                expected
            );
        }
        // An overlay cannot widen a changed base, and a base change does not erase its owner.
        proxy.set_policy(SandboxNetworkPolicy::DENY_ALL);
        let request = Request::builder()
            .uri("/")
            .header(HOST, "localhost")
            .header("authorization", "Bearer new-placeholder")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        response.into_body().collect().await.unwrap();
        proxy.set_policy(credential_policy(None));
        proxy.remove_credential_overlay("git", "new");
        assert!(
            proxy.has_credential_overlays(),
            "other broker must survive cleanup"
        );
        for (input, expected) in [
            ("Bearer new-placeholder", "Bearer new-placeholder"),
            ("Bearer other-placeholder", "other-secret"),
        ] {
            let request = Request::builder()
                .uri("/")
                .header(HOST, "localhost")
                .header("authorization", input)
                .body(Full::new(Bytes::new()))
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                expected
            );
        }
        proxy.remove_credential_overlay("other", "other");
        assert!(!proxy.has_credential_overlays());
        proxy.set_policy(SandboxNetworkPolicy::DENY_ALL);
        let req = Request::builder()
            .uri("/")
            .header(HOST, "localhost")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(
            sender.send_request(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        proxy.shutdown().await;
        let req = Request::builder()
            .uri("/")
            .header(HOST, "localhost")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert!(
            sender.send_request(req).await.is_err(),
            "shutdown must close an existing tunnel"
        );
        task.abort();
    }

    #[tokio::test]
    async fn credentials_are_rejected_on_unapproved_tls_ports() {
        ensure_crypto_provider();
        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let upstream = spawn_tls_upstream(ca.clone(), "authorization").await;
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            credential_policy(Some("secret")),
            ca.clone(),
            None,
            Some(ca.ca_cert_pem()),
        )
        .await
        .unwrap();
        let client =
            reqwest_client_trusting(ca.ca_cert_pem(), &format!("http://{}", proxy.local_addr()));
        let response = client
            .get(format!("https://localhost:{}/", upstream.port()))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        proxy.set_policy(conditional_credential_policy("placeholder", "real-secret"));
        let response = client
            .get(format!("https://localhost:{}/", upstream.port()))
            .header("authorization", "Bearer placeholder")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn body_completion_and_cancellation_release_admission_slots() {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let body = streaming_body(Full::new(Bytes::from_static(b"ok")), Some(permit));
        assert!(slots.clone().try_acquire_owned().is_err());
        assert_eq!(body.collect().await.unwrap().to_bytes(), "ok");
        assert_eq!(slots.available_permits(), 1);
        let body = streaming_body(
            Full::new(Bytes::from_static(b"ok")),
            Some(slots.clone().try_acquire_owned().unwrap()),
        );
        drop(body);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn body_deadline_fails_closed() {
        let body = StreamingBody {
            inner: Box::pin(Full::new(Bytes::from_static(b"ok"))),
            deadline: Box::pin(tokio::time::sleep(Duration::ZERO)),
            _permit: None,
        };
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            body.collect()
                .await
                .unwrap_err()
                .to_string()
                .contains("deadline")
        );
    }

    #[tokio::test]
    async fn saturated_request_budget_rejects_without_contacting_upstream() {
        ensure_crypto_provider();
        let upstream = MockServer::start().await;
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            Arc::new(CertificateAuthority::generate().unwrap()),
            None,
            None,
        )
        .await
        .unwrap();
        let permits = proxy
            .state
            .request_slots
            .clone()
            .try_acquire_many_owned(MAX_IN_FLIGHT_REQUESTS as u32)
            .unwrap();
        let client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(format!("http://{}", proxy.local_addr())).unwrap())
            .build()
            .unwrap();
        assert_eq!(
            client.get(upstream.uri()).send().await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(upstream.received_requests().await.unwrap().is_empty());
        drop(permits);
        assert_eq!(
            client.get(upstream.uri()).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn large_declared_transfers_start_streaming_without_total_byte_caps() {
        ensure_crypto_provider();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = upstream.accept().await.unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(stream.read_u8().await.unwrap());
            }
            let text = String::from_utf8(header).unwrap().to_lowercase();
            assert!(text.contains("content-length: 268435457"));
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 1073741825\r\nConnection: close\r\n\r\nstreamed",
                )
                .await
                .unwrap();
        });
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            Arc::new(CertificateAuthority::generate().unwrap()),
            None,
            None,
        )
        .await
        .unwrap();
        let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
        client.write_all(format!("POST http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 268435457\r\nConnection: close\r\n\r\nabcdefgh").as_bytes()).await.unwrap();
        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !received.ends_with(b"\r\n\r\nstreamed") {
                received.push(client.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        assert!(received.starts_with(b"HTTP/1.1 200"));
        // Deliberately cancel before transferring gigabytes; accepting both declared lengths
        // and delivering the first response bytes proves neither path buffers to EOF or caps it.
        drop(client);
        task.await.unwrap();
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn chunked_bodies_stream_in_both_directions() {
        ensure_crypto_provider();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let (mut stream, _) = upstream.accept().await.unwrap();
            let mut received = Vec::new();
            while !received.windows(3).any(|bytes| bytes == b"abc") {
                received.push(stream.read_u8().await.unwrap());
            }
            seen_tx.send(()).unwrap();
            stream.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nxyz\r\n").await.unwrap();
            finish_rx.await.unwrap();
            stream.write_all(b"0\r\n\r\n").await.unwrap();
        });
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            Arc::new(CertificateAuthority::generate().unwrap()),
            None,
            None,
        )
        .await
        .unwrap();
        let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
        client.write_all(format!("POST http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n").as_bytes()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), seen_rx)
            .await
            .unwrap()
            .unwrap();
        client.write_all(b"0\r\n\r\n").await.unwrap();
        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !received.windows(3).any(|bytes| bytes == b"xyz") {
                received.push(client.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        finish_tx.send(()).unwrap();
        client.read_to_end(&mut received).await.unwrap();
        task.await.unwrap();
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn plain_http_rejects_header_transforms_without_contacting_upstream() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        // Only the header-conditioned mock is registered: if header injection is broken, the
        // request still reaches wiremock (the policy allows the host) but matches no mock, so
        // wiremock's default 404 makes the failure obvious instead of a decoy mock silently
        // absorbing it.
        Mock::given(http_method("GET"))
            .and(http_path("/ok"))
            .and(wiremock::matchers::header("x-adam-injected", "yes"))
            .respond_with(ResponseTemplate::new(200).set_body_string("saw-injected-header"))
            .mount(&mock_server)
            .await;
        let upstream_host = mock_server.address().ip().to_string();

        let mut headers = BTreeMap::new();
        headers.insert("x-adam-injected".to_string(), "yes".to_string());
        let mut allow = BTreeMap::new();
        allow.insert(
            upstream_host,
            vec![DomainRule {
                match_: None,
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );

        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::Allow { allow },
            ca,
            None,
            None,
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());

        let client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).unwrap())
            .build()
            .unwrap();
        let response = client
            .get(format!("{}/ok", mock_server.uri()))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
        assert!(mock_server.received_requests().await.unwrap().is_empty());

        let host = mock_server.address().ip().to_string();
        let SandboxNetworkPolicy::Allow { mut allow } =
            conditional_credential_policy("placeholder", "real-secret")
        else {
            unreachable!()
        };
        let rules = allow.remove("localhost").unwrap();
        allow.insert(host, rules);
        proxy.set_policy(SandboxNetworkPolicy::Allow { allow });
        let response = client
            .get(format!("{}/ok", mock_server.uri()))
            .header("authorization", "Bearer placeholder")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
        assert!(mock_server.received_requests().await.unwrap().is_empty());
        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn plain_http_denies_a_host_not_on_the_allow_list() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        Mock::given(http_method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("should-not-be-seen"))
            .mount(&mock_server)
            .await;

        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::DENY_ALL,
            ca,
            None,
            None,
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());

        let client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).unwrap())
            .build()
            .unwrap();
        let response = client.get(mock_server.uri()).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn connect_tls_terminates_and_injects_headers_when_allowed() {
        ensure_crypto_provider();
        let upstream_ca = Arc::new(CertificateAuthority::generate().unwrap());
        let upstream_addr = spawn_tls_upstream(upstream_ca.clone(), "x-adam-injected").await;

        let mut headers = BTreeMap::new();
        headers.insert("x-adam-injected".to_string(), "yes".to_string());
        let mut allow = BTreeMap::new();
        allow.insert(
            "localhost".to_string(),
            vec![DomainRule {
                match_: None,
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );

        let proxy_ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn_with_options(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::Allow { allow },
            proxy_ca.clone(),
            None,
            Some(upstream_ca.ca_cert_pem()),
            EgressProxyOptions {
                credential_ports: vec![upstream_addr.port()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());

        let client = reqwest_client_trusting(proxy.ca_cert_pem().as_str(), &proxy_url);
        let response = client
            .get(format!("https://localhost:{}/", upstream_addr.port()))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        let body = response.text().await.unwrap();
        assert_eq!(
            body, "header-seen",
            "the proxy must inject the policy's header before forwarding"
        );

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn connect_tls_denies_a_host_not_on_the_allow_list() {
        ensure_crypto_provider();
        let upstream_ca = Arc::new(CertificateAuthority::generate().unwrap());
        let upstream_addr = spawn_tls_upstream(upstream_ca.clone(), "irrelevant").await;

        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::DENY_ALL,
            ca,
            None,
            None,
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());

        let client = reqwest_client_trusting(proxy.ca_cert_pem().as_str(), &proxy_url);
        let result = client
            .get(format!("https://localhost:{}/", upstream_addr.port()))
            .send()
            .await;
        // A denied CONNECT never reaches "200 Connection Established", so the client's TLS
        // handshake never even starts; reqwest surfaces this as a connect-layer error rather
        // than a successful response.
        assert!(
            result.is_err(),
            "expected the denied CONNECT to fail, got {result:?}"
        );

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn set_policy_takes_effect_on_the_next_request() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        Mock::given(http_method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("ok"))
            .mount(&mock_server)
            .await;

        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::DENY_ALL,
            ca,
            None,
            None,
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());
        let client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).unwrap())
            .build()
            .unwrap();

        let denied = client.get(mock_server.uri()).send().await.unwrap();
        assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);

        proxy.set_policy(SandboxNetworkPolicy::ALLOW_ALL);

        let allowed = client.get(mock_server.uri()).send().await.unwrap();
        assert!(allowed.status().is_success());

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn a_connection_token_gates_every_connection() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        Mock::given(http_method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("ok"))
            .mount(&mock_server)
            .await;

        let token = crate::random_token().unwrap();
        assert_eq!(token.len(), 64);
        let proxy = EgressProxy::spawn_with_options(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            Arc::new(CertificateAuthority::generate().unwrap()),
            None,
            None,
            EgressProxyOptions {
                connection_token: Some(token.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let request = format!(
            "GET {}/ HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            mock_server.uri(),
            mock_server.address()
        );
        let exchange = |preamble: String| {
            let request = request.clone();
            let addr = proxy.local_addr();
            async move {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                stream.write_all(preamble.as_bytes()).await.unwrap();
                stream.write_all(request.as_bytes()).await.unwrap();
                let mut response = Vec::new();
                let _ = stream.read_to_end(&mut response).await;
                String::from_utf8_lossy(&response).into_owned()
            }
        };

        // Without the token (a plain proxy client) the connection is dropped unanswered.
        assert_eq!(exchange(String::new()).await, "");
        assert_eq!(
            exchange(format!("{CONNECTION_TOKEN_PREAMBLE}wrong\n")).await,
            ""
        );
        // With it, the request behind the preamble is proxied as usual.
        let allowed = exchange(format!("{CONNECTION_TOKEN_PREAMBLE}{token}\n")).await;
        assert!(allowed.starts_with("HTTP/1.1 200"), "{allowed}");
        assert!(allowed.ends_with("ok"), "{allowed}");

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn a_proxy_password_gates_every_request_and_is_not_forwarded() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        Mock::given(http_method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("ok"))
            .mount(&mock_server)
            .await;

        let password = crate::random_token().unwrap();
        let proxy = EgressProxy::spawn_with_options(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            Arc::new(CertificateAuthority::generate().unwrap()),
            None,
            None,
            EgressProxyOptions {
                proxy_password: Some(password.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let addr = proxy.local_addr();

        let anonymous = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(format!("http://{addr}")).unwrap())
            .build()
            .unwrap();
        let rejected = anonymous.get(mock_server.uri()).send().await.unwrap();
        assert_eq!(
            rejected.status(),
            reqwest::StatusCode::PROXY_AUTHENTICATION_REQUIRED
        );

        let wrong = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(format!("http://adam:nope@{addr}")).unwrap())
            .build()
            .unwrap();
        let rejected = wrong.get(mock_server.uri()).send().await.unwrap();
        assert_eq!(
            rejected.status(),
            reqwest::StatusCode::PROXY_AUTHENTICATION_REQUIRED
        );

        let authorized = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(format!("http://adam:{password}@{addr}")).unwrap())
            .build()
            .unwrap();
        let allowed = authorized.get(mock_server.uri()).send().await.unwrap();
        assert!(allowed.status().is_success());
        let received = mock_server.received_requests().await.unwrap();
        assert!(
            received
                .iter()
                .all(|request| !request.headers.contains_key("proxy-authorization")),
            "the proxy credentials must not reach the upstream"
        );

        proxy.shutdown().await;
    }

    #[tokio::test]
    async fn logs_every_forwarded_and_denied_request() {
        ensure_crypto_provider();
        let mock_server = MockServer::start().await;
        Mock::given(http_method("GET"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock_server)
            .await;

        let entries: Arc<parking_lot::Mutex<Vec<EgressLogEntry>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let entries_for_log = entries.clone();
        let log: LogFn = Arc::new(move |entry: &EgressLogEntry| {
            entries_for_log.lock().push(entry.clone());
        });

        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::ALLOW_ALL,
            ca,
            Some(log),
            None,
        )
        .await
        .unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr());
        let client = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(&proxy_url).unwrap())
            .build()
            .unwrap();
        client.get(mock_server.uri()).send().await.unwrap();
        proxy.shutdown().await;

        let logged = entries.lock();
        assert_eq!(logged.len(), 1);
        assert!(logged[0].allowed);
        assert_eq!(logged[0].status, Some(200));
    }
}
