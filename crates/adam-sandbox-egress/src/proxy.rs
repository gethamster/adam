//! The proxy server itself: an HTTP CONNECT + plain-HTTP forward proxy listening on localhost.
//!
//! A plain (non-`CONNECT`) request is treated as classic HTTP forward-proxying: the request's
//! absolute-form URI names the upstream directly, so it is policy-checked, header-injected, and
//! relayed with no TLS involvement at all. A `CONNECT host:port` request is the HTTPS path: once
//! the policy allows `host`, the proxy answers `200 Connection Established`, takes over the
//! raw TCP stream (`hyper::upgrade`), terminates TLS on it itself using a certificate
//! [`crate::cert_resolver::DynamicCertResolver`] mints for `host` on the fly, and relays each
//! decrypted inner request to the real `host` over its own (real-CA-verified) outbound TLS
//! connection — the "TLS-terminating" half of this crate's job, which is what makes header
//! injection possible on an HTTPS request in the first place (a plain forward proxy can only see
//! the encrypted bytes of a `CONNECT`ed HTTPS request; it cannot inject a header into it).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use adam_definitions::BoxError;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HOST, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::Client as LegacyClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::RwLock;
use tokio::net::{TcpListener, TcpStream};

use adam_definitions::sandbox::SandboxNetworkPolicy;

use crate::ca::CertificateAuthority;
use crate::cert_resolver::DynamicCertResolver;
use crate::policy::{self, PolicyDecision};

type ProxyBody = Full<Bytes>;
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
    ca: Arc<CertificateAuthority>,
    tls_config: Arc<rustls::ServerConfig>,
    outbound: OutboundClient,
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
            rustls::ServerConfig::builder()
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
        let outbound_tls_config = rustls::ClientConfig::builder()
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
            ca,
            tls_config,
            outbound,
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
                                let state = accept_state.clone();
                                tokio::spawn(async move {
                                    if let Err(error) = serve_connection(stream, state).await {
                                        tracing::debug!(%error, "egress proxy connection ended with an error");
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

    /// Replaces the live network policy every subsequent request (on new and already-open
    /// `CONNECT` tunnels alike — the check happens per request) is evaluated against.
    pub fn set_policy(&self, policy: SandboxNetworkPolicy) {
        *self.state.policy.write() = policy;
    }

    /// Stops accepting new connections and waits for the accept loop to exit. Already-open
    /// connections are left to finish on their own.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.accept_task.take() {
            let _ = task.await;
        }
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

    tokio::spawn(async move {
        match hyper::upgrade::on(req).await {
            Ok(upgraded) => {
                if let Err(error) =
                    relay_tls_tunnel(upgraded, host, authority, decision, state).await
                {
                    tracing::debug!(%error, "egress proxy TLS tunnel ended with an error");
                }
            }
            Err(error) => tracing::debug!(%error, "egress proxy failed to upgrade CONNECT tunnel"),
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .body(ProxyBody::default())
        .unwrap_or_else(|_| Response::new(ProxyBody::default()))
}

async fn relay_tls_tunnel(
    upgraded: hyper::upgrade::Upgraded,
    host: String,
    authority: String,
    decision: PolicyDecision,
    state: Arc<SharedState>,
) -> Result<(), BoxError> {
    let acceptor = tokio_rustls::TlsAcceptor::from(state.tls_config.clone());
    let tls_stream = acceptor.accept(TokioIo::new(upgraded)).await?;
    let io = TokioIo::new(tls_stream);

    let service = hyper::service::service_fn(move |inner_req: Request<Incoming>| {
        let host = host.clone();
        let authority = authority.clone();
        let decision = decision.clone();
        let state = state.clone();
        async move {
            Ok::<_, Infallible>(
                forward_https(inner_req, &host, &authority, &decision, &state).await,
            )
        }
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
    decision: &PolicyDecision,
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
    let response = forward(req, uri, decision, &state.outbound).await;
    let status = response.as_ref().ok().map(|r| r.status().as_u16());
    log_entry(state, "GET", host, &path, true, status);
    response.unwrap_or_else(|error| {
        tracing::warn!(%error, host, "egress proxy failed to forward a tunneled HTTPS request");
        bad_gateway()
    })
}

/// Handles a plain (non-`CONNECT`) forward-proxy request: the request line already names the
/// upstream in full (`GET http://host/path HTTP/1.1`), so this is policy-check, header-inject,
/// forward — no TLS termination involved (there is no TLS to terminate; the client-to-proxy leg
/// is already plaintext HTTP).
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

    let decision = policy::evaluate(&state.policy.read(), &host);
    if !decision.allowed {
        log_entry(&state, &method, &host, &path, false, None);
        return denied_response();
    }

    let uri = req.uri().clone();
    let response = forward(req, uri, &decision, &state.outbound).await;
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
    client: &OutboundClient,
) -> Result<Response<ProxyBody>, BoxError> {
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
    let bytes = body.collect().await?.to_bytes();
    let outbound_req = Request::from_parts(parts, ProxyBody::new(bytes));

    let upstream_response = client.request(outbound_req).await?;
    let (parts, body) = upstream_response.into_parts();
    let bytes = body.collect().await?.to_bytes();
    Ok(Response::from_parts(parts, ProxyBody::new(bytes)))
}

fn denied_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .body(ProxyBody::from(Bytes::from_static(
            b"denied by adam sandbox network policy",
        )))
        .unwrap_or_else(|_| Response::new(ProxyBody::default()))
}

fn proxy_auth_required() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::PROXY_AUTHENTICATION_REQUIRED)
        .header(PROXY_AUTHENTICATE, "Basic realm=\"adam-egress\"")
        .body(ProxyBody::default())
        .unwrap_or_else(|_| Response::new(ProxyBody::default()))
}

fn bad_gateway() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(ProxyBody::default())
        .unwrap_or_else(|_| Response::new(ProxyBody::default()))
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

    #[tokio::test]
    async fn plain_http_forwards_and_injects_headers_when_allowed() {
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
        assert!(response.status().is_success());
        let body = response.text().await.unwrap();
        assert_eq!(body, "saw-injected-header");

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
                transform: Some(vec![HeaderTransform { headers }]),
            }],
        );

        let proxy_ca = Arc::new(CertificateAuthority::generate().unwrap());
        let proxy = EgressProxy::spawn(
            "127.0.0.1:0".parse().unwrap(),
            SandboxNetworkPolicy::Allow { allow },
            proxy_ca.clone(),
            None,
            Some(upstream_ca.ca_cert_pem()),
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
