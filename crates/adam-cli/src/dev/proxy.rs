//! The supervisor's public-facing reverse proxy: one stable public port in front of whichever
//! worker generation currently serves (decision 3). Every `/eve/v1/*` route -- including the dev
//! routes -- is proxied verbatim; the proxy has no route-specific logic at all, which is what
//! keeps a structural swap transparent to an open NDJSON stream: the swap only ever changes
//! where *new* connections go, so a connection already accepted by the old worker keeps being
//! served by it (by the old worker's own OS socket, untouched by this proxy) until the old
//! worker finishes draining.
//!
//! Two parent-owned duties sit in front of that forwarding once `adam dev` configures them
//! ([`DevProxy::configure`], eve's `DrainedNitroDevServer`): every forwarded request carries the
//! accepted socket's peer address, signed with the dev transport secret
//! (`stampDevelopmentClientAddress`), after any client-supplied copies are dropped; and the
//! runtime-artifacts suspend/resume routes are answered here by the supervisor rather than by a
//! worker ([`crate::dev::runtime_artifacts`]).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::combinators::BoxBody;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, UPGRADE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::Client as LegacyClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::RwLock;
use tokio::net::{TcpListener, TcpStream};

use adam_protocol::dev_client_address::{
    DEVELOPMENT_CLIENT_ADDRESS_HEADER, DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
    development_client_address_headers,
};

use crate::dev::runtime_artifacts::RuntimeArtifactsControl;

type ProxyBody = BoxBody<Bytes, hyper::Error>;
type OutboundClient = LegacyClient<HttpConnector, ProxyBody>;

fn empty_body() -> ProxyBody {
    http_body_util::Empty::new()
        .map_err(|never| match never {})
        .boxed()
}

fn incoming_body(incoming: Incoming) -> ProxyBody {
    incoming.boxed()
}

/// The upstream address the proxy currently forwards to, swapped atomically by the rebuild
/// coordinator on a successful structural commit.
#[derive(Clone)]
pub struct Upstream(Arc<RwLock<SocketAddr>>);

impl Upstream {
    pub fn new(addr: SocketAddr) -> Self {
        Self(Arc::new(RwLock::new(addr)))
    }
    pub fn get(&self) -> SocketAddr {
        *self.0.read()
    }
    pub fn set(&self, addr: SocketAddr) {
        *self.0.write() = addr;
    }
}

struct ProxyState {
    upstream: Upstream,
    client: OutboundClient,
    control: RwLock<ProxyControl>,
}

/// The parent-owned duties [`DevProxy::configure`] turns on.
#[derive(Clone, Default)]
pub struct ProxyControl {
    /// The dev transport secret forwarded client addresses are signed with.
    pub client_address_secret: Option<String>,
    /// The runtime-artifacts suspend/resume routes' owner.
    pub runtime_artifacts: Option<RuntimeArtifactsControl>,
}

/// A running reverse proxy. Dropping this stops the accept loop.
pub struct DevProxy {
    pub local_addr: SocketAddr,
    pub upstream: Upstream,
    state: Arc<ProxyState>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl DevProxy {
    /// Binds `bind_addr` and starts forwarding to `initial_upstream` in the background.
    pub async fn spawn(
        bind_addr: SocketAddr,
        initial_upstream: SocketAddr,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let upstream = Upstream::new(initial_upstream);
        let client: OutboundClient =
            LegacyClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let state = Arc::new(ProxyState {
            upstream: upstream.clone(),
            client,
            control: RwLock::new(ProxyControl::default()),
        });

        let accept_state = state.clone();
        let accept_task = tokio::spawn(async move {
            let state = accept_state;
            loop {
                let Ok((stream, peer)) = listener.accept().await else {
                    continue;
                };
                let state = state.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| handle(req, peer, state.clone()));
                    let _ = http1::Builder::new()
                        .serve_connection(io, service)
                        .with_upgrades()
                        .await;
                });
            }
        });

        Ok(Self {
            local_addr,
            upstream,
            state,
            accept_task,
        })
    }

    /// Turns on client-address stamping and the runtime-artifacts routes.
    pub fn configure(&self, control: ProxyControl) {
        *self.state.control.write() = control;
    }
}

impl Drop for DevProxy {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

fn is_upgrade(req: &Request<Incoming>) -> bool {
    req.headers()
        .get(CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("upgrade"))
        && req.headers().contains_key(UPGRADE)
}

/// Drops client-supplied provenance headers and, with a secret, stamps the signed peer address.
fn stamp_client_address(headers: &mut hyper::HeaderMap, peer: SocketAddr, secret: Option<&str>) {
    headers.remove(DEVELOPMENT_CLIENT_ADDRESS_HEADER);
    headers.remove(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER);
    let address = peer.ip().to_canonical().to_string();
    for (name, value) in development_client_address_headers(Some(&address), secret)
        .into_iter()
        .flatten()
    {
        if let Ok(value) = hyper::header::HeaderValue::from_str(&value) {
            headers.insert(name, value);
        }
    }
}

async fn handle(
    mut req: Request<Incoming>,
    peer: SocketAddr,
    state: Arc<ProxyState>,
) -> Result<Response<ProxyBody>, Infallible> {
    let control = state.control.read().clone();
    stamp_client_address(
        req.headers_mut(),
        peer,
        control.client_address_secret.as_deref(),
    );
    if let Some(runtime_artifacts) = &control.runtime_artifacts
        && let Some((status, body)) = runtime_artifacts
            .handle(req.method().as_str(), req.uri().path(), req.uri().query())
            .await
    {
        return Ok(Response::builder()
            .status(status)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .header(hyper::header::CACHE_CONTROL, "no-store")
            .body(
                http_body_util::Full::new(Bytes::from(body.to_string()))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .unwrap_or_else(|_| Response::new(empty_body())));
    }
    let upstream = state.upstream.get();
    if is_upgrade(&req) {
        return Ok(proxy_upgrade(req, upstream).await);
    }

    let (parts, body) = req.into_parts();
    // A bodyless GET/HEAD that raced a worker replacement (routed to the retired worker just as
    // its drain stopped accepting connections) is replayed once against the new generation, so
    // the public port answers continuously through a swap.
    let replay = matches!(parts.method, hyper::Method::GET | hyper::Method::HEAD).then(|| {
        (
            parts.method.clone(),
            parts.uri.clone(),
            parts.headers.clone(),
        )
    });
    let mut builder = Request::builder()
        .method(parts.method)
        .uri(rewrite_uri(&parts.uri, upstream));
    *builder.headers_mut().unwrap() = parts.headers;
    let Ok(outbound) = builder.body(incoming_body(body)) else {
        return Ok(bad_gateway("could not build the upstream request"));
    };

    let mut result = state.client.request(outbound).await;
    if result.is_err()
        && let Some((method, uri, headers)) = replay
        && state.upstream.get() != upstream
    {
        let mut builder = Request::builder()
            .method(method)
            .uri(rewrite_uri(&uri, state.upstream.get()));
        *builder.headers_mut().unwrap() = headers;
        if let Ok(outbound) = builder.body(empty_body()) {
            result = state.client.request(outbound).await;
        }
    }
    match result {
        Ok(response) => {
            let (mut parts, body) = response.into_parts();
            strip_connection_headers(&mut parts.headers);
            Ok(Response::from_parts(parts, body.boxed()))
        }
        Err(error) => Ok(bad_gateway(&format!("upstream request failed: {error}"))),
    }
}

/// Drops the upstream hop's connection-management headers (RFC 9110 §7.6.1): the client's
/// connection to this proxy is its own hop. Forwarding a worker's `Connection: close` would close
/// a client's kept-alive connection, which must instead stay open across a worker replacement
/// (each request on it resolves the current upstream).
fn strip_connection_headers(headers: &mut hyper::HeaderMap) {
    let listed: Vec<String> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    for name in listed {
        headers.remove(name.as_str());
    }
    headers.remove(CONNECTION);
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
}

fn rewrite_uri(original: &hyper::Uri, upstream: SocketAddr) -> hyper::Uri {
    let path_and_query = original
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    format!("http://{upstream}{path_and_query}")
        .parse()
        .unwrap_or_else(|_| original.clone())
}

fn bad_gateway(message: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(
            http_body_util::Full::new(Bytes::from(message.to_string()))
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap_or_else(|_| Response::new(empty_body()))
}

/// WebSocket (or any other `Connection: Upgrade`) passthrough: hand the upstream a hand-encoded
/// copy of the original request head over a raw TCP connection (no hyper client involvement --
/// its `LegacyClient` has no notion of upgrades), tell the inbound connection to switch
/// protocols, then splice the two raw byte streams for the life of the connection. This is what
/// lets an agent's WebSocket channel routes survive proxying exactly like its NDJSON routes do.
async fn proxy_upgrade(mut req: Request<Incoming>, upstream: SocketAddr) -> Response<ProxyBody> {
    let Ok(mut upstream_stream) = TcpStream::connect(upstream).await else {
        return bad_gateway("upstream unreachable for upgrade");
    };
    let raw = match encode_request_head(&req, upstream) {
        Ok(raw) => raw,
        Err(_) => return bad_gateway("could not encode the upgrade request"),
    };
    use tokio::io::AsyncWriteExt;
    if upstream_stream.write_all(&raw).await.is_err() {
        return bad_gateway("failed writing the upgrade request upstream");
    }

    // The worker's own handshake answer is the client's: its status and headers (for a
    // WebSocket, `Sec-WebSocket-Accept`) must reach the client once, as the response head, not
    // behind a `101` the proxy made up.
    let Some((head, leftover)) = read_response_head(&mut upstream_stream).await else {
        return bad_gateway("upstream closed before answering the upgrade");
    };
    let Some(mut response) = parse_response_head(&head) else {
        return bad_gateway("upstream sent an invalid upgrade response");
    };
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        return response;
    }

    tokio::spawn(async move {
        let Ok(mut client_upgraded) = hyper::upgrade::on(&mut req).await else {
            return;
        };
        let mut client_io = TokioIo::new(&mut client_upgraded);
        if !leftover.is_empty() && client_io.write_all(&leftover).await.is_err() {
            return;
        }
        let _ = tokio::io::copy_bidirectional(&mut client_io, &mut upstream_stream).await;
    });

    *response.body_mut() = empty_body();
    response
}

/// Reads an HTTP/1.1 response head off `stream`, returning it and any bytes read past it.
async fn read_response_head(stream: &mut TcpStream) -> Option<(Vec<u8>, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let leftover = buffer.split_off(end + 4);
            return Some((buffer, leftover));
        }
        if buffer.len() > 64 * 1024 {
            return None;
        }
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// The status and headers of a raw response head, as a body-less response.
fn parse_response_head(head: &[u8]) -> Option<Response<ProxyBody>> {
    let text = std::str::from_utf8(head).ok()?;
    let mut lines = text.split("\r\n");
    let status: u16 = lines.next()?.split_whitespace().nth(1)?.parse().ok()?;
    let mut builder = Response::builder().status(status);
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':')?;
        builder = builder.header(name.trim(), value.trim());
    }
    builder.body(empty_body()).ok()
}

fn encode_request_head(req: &Request<Incoming>, upstream: SocketAddr) -> std::io::Result<Vec<u8>> {
    let mut raw = Vec::new();
    use std::io::Write;
    writeln!(
        raw,
        "{} {} HTTP/1.1\r",
        req.method(),
        req.uri()
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/")
    )?;
    for (name, value) in req.headers() {
        if name == hyper::header::HOST {
            continue;
        }
        write!(raw, "{}: ", name)?;
        raw.extend_from_slice(value.as_bytes());
        raw.extend_from_slice(b"\r\n");
    }
    writeln!(raw, "Host: {upstream}\r")?;
    raw.extend_from_slice(b"\r\n");
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use adam_protocol::dev_client_address::sign_client_address;
    use adam_protocol::routes::{
        EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH, EVE_HEALTH_ROUTE_PATH,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::dev::runtime_artifacts::ControlCommand;

    /// An upstream that answers every request with its own lower-cased request head.
    async fn echo_upstream() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        let Ok(n) = stream.read(&mut buf).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        head.extend_from_slice(&buf[..n]);
                    }
                    let body = String::from_utf8_lossy(&head).to_ascii_lowercase();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        addr
    }

    async fn send(proxy: SocketAddr, method: &str, path: &str, extra: &str) -> String {
        let mut stream = TcpStream::connect(proxy).await.unwrap();
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: {proxy}\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    /// `stampDevelopmentClientAddress`: forged provenance headers never reach the worker; once
    /// configured, the signed loopback peer address does.
    #[tokio::test]
    async fn stamps_the_signed_peer_address_over_client_supplied_headers() {
        let proxy = DevProxy::spawn("127.0.0.1:0".parse().unwrap(), echo_upstream().await)
            .await
            .unwrap();
        let forged =
            "x-eve-dev-client-address: 127.0.0.1\r\nx-eve-dev-client-address-signature: forged\r\n";

        let unconfigured = send(proxy.local_addr, "GET", EVE_HEALTH_ROUTE_PATH, forged).await;
        assert!(!unconfigured.contains("x-eve-dev-client-address"));

        proxy.configure(ProxyControl {
            client_address_secret: Some("secret".into()),
            runtime_artifacts: None,
        });
        let stamped = send(proxy.local_addr, "GET", EVE_HEALTH_ROUTE_PATH, forged).await;
        assert!(stamped.contains("x-eve-dev-client-address: 127.0.0.1\r\n"));
        let signature = sign_client_address("127.0.0.1", "secret").to_ascii_lowercase();
        assert!(stamped.contains(&format!(
            "x-eve-dev-client-address-signature: {signature}\r\n"
        )));
        assert!(!stamped.contains("forged"));
    }

    /// eve: "stamps Node request headers used by WebSocket upgrades". eve's `Headers` and
    /// `IncomingHttpHeaders` cases collapse to one Rust representation: this exercises
    /// `stamp_client_address` directly, the same mutate-in-place function `handle` runs on every
    /// forwarded request -- including the `is_upgrade` branch -- before dispatch, so there is
    /// nothing upgrade-specific left to port separately.
    #[test]
    fn stamps_node_request_headers_used_by_websocket_upgrades() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            DEVELOPMENT_CLIENT_ADDRESS_HEADER,
            hyper::header::HeaderValue::from_static("203.0.113.7"),
        );
        headers.insert(
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
            hyper::header::HeaderValue::from_static("forged"),
        );

        stamp_client_address(&mut headers, "127.0.0.1:9".parse().unwrap(), Some("secret"));

        assert_eq!(
            headers.get(DEVELOPMENT_CLIENT_ADDRESS_HEADER).unwrap(),
            "127.0.0.1"
        );
        let signature = headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER)
            .unwrap();
        assert_ne!(signature, "forged");
        assert_eq!(
            signature,
            sign_client_address("127.0.0.1", "secret").as_str()
        );
    }

    #[test]
    fn stamps_remote_socket_peers_instead_of_forged_loopback_headers() {
        use adam_protocol::dev_client_address::is_trusted_development_client_address;

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            DEVELOPMENT_CLIENT_ADDRESS_HEADER,
            hyper::header::HeaderValue::from_static("127.0.0.1"),
        );
        headers.insert(
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
            hyper::header::HeaderValue::from_static("forged"),
        );
        stamp_client_address(
            &mut headers,
            "203.0.113.7:9000".parse().unwrap(),
            Some("secret"),
        );
        let address = headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_HEADER)
            .unwrap()
            .to_str()
            .unwrap();
        let signature = headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(address, "203.0.113.7");
        assert!(is_trusted_development_client_address(
            address,
            signature,
            Some("secret")
        ));
        stamp_client_address(&mut headers, "203.0.113.7:9000".parse().unwrap(), None);
        assert!(!headers.contains_key(DEVELOPMENT_CLIENT_ADDRESS_HEADER));
        assert!(!headers.contains_key(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER));
    }

    /// The runtime-artifacts suspend/resume routes are the supervisor's, not the worker's.
    #[tokio::test]
    async fn answers_the_runtime_artifacts_routes_itself() {
        let proxy = DevProxy::spawn("127.0.0.1:0".parse().unwrap(), echo_upstream().await)
            .await
            .unwrap();
        let (control, mut commands) = RuntimeArtifactsControl::channel();
        proxy.configure(ProxyControl {
            client_address_secret: None,
            runtime_artifacts: Some(control),
        });
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                if let ControlCommand::Suspend { reply, .. } = command {
                    let _ = reply.send(());
                }
            }
        });
        let response = send(
            proxy.local_addr,
            "POST",
            &format!("{EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH}?lease=l1"),
            "",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with(r#"{"suspended":true}"#));
    }
}
