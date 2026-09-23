//! 1:1 port of eve's `execution/web-fetch/request.test.ts` (`requestPublicUrl`, the web_fetch
//! SSRF suite), plus `execution/web-fetch/dispatcher.scenario.test.ts`.
//!
//! eve mocks `node:dns` `lookup` and the global `fetch` / undici `Agent`. adam injects the same
//! two seams through [`PublicUrlNetwork`]: a fake [`HostLookup`] (queued answers, recorded
//! hostnames) and a fake [`PublicUrlTransport`] (queued responses, recorded hops). Like eve's
//! `connectThroughDispatcher`, the fake transport resolves a hostname hop through the hop's
//! [`PublicLookup`] (the only resolver a transport may use) and records the addresses the
//! socket would connect to.
//!
//! eve's `agentClose` counts have no counterpart: each hop's reqwest client and response are
//! dropped when the hop ends. The undici `Dispatcher1Wrapper` case is re-expressed as "every
//! hop carries the validating lookup", and the dispatcher scenario drives the real reqwest
//! transport against a local listener.

// Test harness code: bounded waits on a local listener.
#![allow(clippy::disallowed_methods)]

use std::collections::{BTreeMap, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::tool::ToolError;
use adam_tools::web_fetch::{
    HostLookup, PublicLookup, PublicUrlHop, PublicUrlHopResponse, PublicUrlNetwork,
    PublicUrlRequestOptions, PublicUrlTransport, ReqwestPublicUrlTransport,
    request_public_url_with,
};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{StreamExt, stream};
use parking_lot::Mutex;
use url::Url;

const UNSAFE: &str = "URL must not target localhost, private, link-local, or reserved IP addresses";

fn request_options() -> PublicUrlRequestOptions {
    PublicUrlRequestOptions {
        headers: BTreeMap::from([("Accept".to_string(), "text/plain".to_string())]),
        max_response_size: 100,
        timeout: Duration::from_secs(30),
        abort: None,
    }
}

#[derive(Default)]
struct FakeDns {
    queued: Mutex<VecDeque<Vec<IpAddr>>>,
    calls: Mutex<Vec<String>>,
}

impl HostLookup for FakeDns {
    fn lookup<'a>(&'a self, hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        self.calls.lock().push(hostname.to_string());
        let answer = self
            .queued
            .lock()
            .pop_front()
            .unwrap_or_else(|| vec!["93.184.216.34".parse().unwrap()]);
        Box::pin(async move { Ok(answer) })
    }
}

#[derive(Default)]
struct MockResponse {
    body: Option<Vec<u8>>,
    headers: Vec<(&'static str, String)>,
    status: Option<u16>,
    /// Stream the body in several chunks (no declared length), like a chunked response.
    chunked: bool,
}

#[derive(Default)]
struct FakeTransport {
    queued: Mutex<VecDeque<MockResponse>>,
    hops: Mutex<Vec<PublicUrlHop>>,
    socket_addresses: Mutex<Vec<Vec<IpAddr>>>,
}

impl PublicUrlTransport for FakeTransport {
    fn fetch(&self, hop: PublicUrlHop) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>> {
        Box::pin(async move {
            self.hops.lock().push(hop.clone());
            let response = self.queued.lock().pop_front().unwrap_or_default();
            // connectThroughDispatcher: hostname hops connect through the public lookup.
            if let Some(url::Host::Domain(hostname)) = hop.url.host() {
                let addresses = hop
                    .lookup
                    .resolve(hostname)
                    .await
                    .map_err(|error| ToolError::message(format!("fetch failed: {error}")))?;
                self.socket_addresses.lock().push(addresses);
            }
            let body = response.body.unwrap_or_default();
            let mut headers: BTreeMap<String, String> = response
                .headers
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect();
            let chunks: Vec<Result<Bytes, ToolError>> = if response.chunked {
                body.chunks(10)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect()
            } else {
                if !body.is_empty() {
                    headers
                        .entry("content-length".into())
                        .or_insert_with(|| body.len().to_string());
                }
                vec![Ok(Bytes::from(body))]
            };
            Ok(PublicUrlHopResponse {
                status: response.status.unwrap_or(200),
                headers,
                body: stream::iter(chunks).boxed(),
            })
        })
    }
}

struct Harness {
    dns: Arc<FakeDns>,
    transport: Arc<FakeTransport>,
    network: PublicUrlNetwork,
}

fn harness() -> Harness {
    let dns = Arc::new(FakeDns::default());
    let transport = Arc::new(FakeTransport::default());
    let network = PublicUrlNetwork {
        dns: dns.clone(),
        transport: transport.clone(),
    };
    Harness {
        dns,
        transport,
        network,
    }
}

impl Harness {
    fn queue_response(&self, response: MockResponse) {
        self.transport.queued.lock().push_back(response);
    }
    fn queue_lookup(&self, addresses: &[&str]) {
        self.dns
            .queued
            .lock()
            .push_back(addresses.iter().map(|a| a.parse().unwrap()).collect());
    }
    fn fetch_count(&self) -> usize {
        self.transport.hops.lock().len()
    }
    fn lookup_count(&self) -> usize {
        self.dns.calls.lock().len()
    }
    async fn request(&self, url: &str) -> Result<adam_tools::web_fetch::PublicUrlResponse, String> {
        request_public_url_with(&self.network, url, &request_options())
            .await
            .map_err(|error| error.to_string())
    }
}

fn assert_err_contains(result: Result<impl std::fmt::Debug, String>, needle: &str, label: &str) {
    match result {
        Ok(value) => panic!("{label}: expected an error containing {needle:?}, got {value:?}"),
        Err(error) => assert!(error.contains(needle), "{label}: {error}"),
    }
}

#[tokio::test]
async fn rejects_http_and_non_network_urls() {
    let h = harness();
    for url in ["http://example.com", "file:///etc/passwd"] {
        assert_err_contains(h.request(url).await, "URL must start with https://", url);
    }
    assert_eq!(h.lookup_count(), 0);
    assert_eq!(h.fetch_count(), 0);
}

#[tokio::test]
async fn rejects_direct_loopback_private_link_local_and_address_translation_targets() {
    let h = harness();
    for url in [
        "https://127.0.0.1",
        "https://2130706433",
        "https://10.0.0.1",
        "https://169.254.169.254/latest/meta-data",
        "https://[::1]",
        "https://[fc00::1]",
        "https://[::ffff:7f00:1]",
        "https://[::ffff:c0a8:1]",
        "https://[64:ff9b::a9fe:a9fe]",
    ] {
        assert_err_contains(h.request(url).await, UNSAFE, url);
    }
    assert_eq!(h.lookup_count(), 0);
    assert_eq!(h.fetch_count(), 0);
}

#[tokio::test]
async fn rejects_localhost_names_before_dns_resolution() {
    let h = harness();
    for url in [
        "https://localhost",
        "https://localhost.",
        "https://service.localhost",
        "https://service.localhost.",
    ] {
        assert_err_contains(h.request(url).await, "URL must not target localhost", url);
    }
    assert_eq!(h.lookup_count(), 0);
}

#[tokio::test]
async fn rejects_a_hostname_when_any_resolved_address_is_private() {
    let h = harness();
    h.queue_lookup(&["93.184.216.34", "10.0.0.8"]);
    h.queue_response(MockResponse::default());

    assert_err_contains(h.request("https://example.com").await, UNSAFE, "mixed");

    assert_eq!(h.fetch_count(), 1);
    assert!(h.transport.socket_addresses.lock().is_empty());
}

#[tokio::test]
async fn resolves_and_validates_addresses_inside_the_socket_lookup() {
    let h = harness();
    h.queue_lookup(&["2606:2800:220:1:248:1893:25c8:1946", "93.184.216.34"]);
    h.queue_response(MockResponse {
        body: Some(b"public content".to_vec()),
        headers: vec![("content-type", "text/plain".into())],
        ..MockResponse::default()
    });

    let response = h.request("https://example.com/page").await.unwrap();

    assert_eq!(response.body, b"public content");
    assert_eq!(h.fetch_count(), 1);
    let expected: Vec<IpAddr> = vec![
        "2606:2800:220:1:248:1893:25c8:1946".parse().unwrap(),
        "93.184.216.34".parse().unwrap(),
    ];
    assert_eq!(*h.transport.socket_addresses.lock(), vec![expected]);
    assert_eq!(*h.dns.calls.lock(), vec!["example.com".to_string()]);
    // The hop carries the request headers; redirects are the caller's (manual).
    let hops = h.transport.hops.lock();
    assert_eq!(
        hops[0].headers.get("Accept").map(String::as_str),
        Some("text/plain")
    );
}

/// eve: "wraps the agent for Node fetch's legacy dispatcher API". adam has no dispatcher
/// wrapper; the invariant it protected is that the fetch uses the per-request validating
/// lookup, so every hop must carry one wired to the injected DNS.
#[tokio::test]
async fn every_hop_resolves_through_the_request_s_public_lookup() {
    let h = harness();
    h.queue_response(MockResponse {
        body: Some(b"public content".to_vec()),
        ..MockResponse::default()
    });

    h.request("https://example.com/page").await.unwrap();

    let hops = h.transport.hops.lock();
    assert_eq!(hops.len(), 1);
    assert_eq!(h.lookup_count(), 1);
    assert_eq!(hops[0].lookup.rejection(), None);
}

#[tokio::test]
async fn rejects_private_redirect_targets_without_requesting_them() {
    let h = harness();
    h.queue_response(MockResponse {
        headers: vec![(
            "location",
            "https://169.254.169.254/latest/meta-data".into(),
        )],
        status: Some(302),
        ..MockResponse::default()
    });

    assert_err_contains(h.request("https://example.com").await, UNSAFE, "redirect");

    assert_eq!(h.fetch_count(), 1);
    assert_eq!(h.lookup_count(), 1);
}

#[tokio::test]
async fn rejects_redirects_that_downgrade_to_http() {
    let h = harness();
    h.queue_response(MockResponse {
        headers: vec![("location", "http://example.com/insecure".into())],
        status: Some(302),
        ..MockResponse::default()
    });

    assert_err_contains(
        h.request("https://example.com").await,
        "URL must start with https://",
        "downgrade",
    );

    assert_eq!(h.fetch_count(), 1);
    assert_eq!(h.lookup_count(), 1);
}

#[tokio::test]
async fn follows_at_most_ten_relative_https_redirects() {
    let h = harness();
    for index in 1..=11 {
        h.queue_response(MockResponse {
            headers: vec![("location", format!("/redirect-{index}"))],
            status: Some(301),
            ..MockResponse::default()
        });
    }

    let response = h.request("https://example.com/start").await.unwrap();

    assert_eq!(response.status, 301);
    assert_eq!(h.fetch_count(), 11);
    assert_eq!(h.lookup_count(), 11);
    assert_eq!(
        h.transport.hops.lock()[10].url,
        Url::parse("https://example.com/redirect-10").unwrap()
    );
}

#[tokio::test]
async fn rejects_declared_and_streamed_bodies_over_the_response_limit() {
    let h = harness();
    h.queue_response(MockResponse {
        headers: vec![("content-length", "101".into())],
        ..MockResponse::default()
    });
    assert_err_contains(
        h.request("https://example.com/declared").await,
        "Response too large",
        "declared",
    );

    h.queue_response(MockResponse {
        body: Some(vec![b'x'; 101]),
        chunked: true,
        ..MockResponse::default()
    });
    assert_err_contains(
        h.request("https://example.com/streamed").await,
        "Response too large",
        "streamed",
    );
}

// adam additions covering the time limit, which eve applies through `AbortSignal.timeout`
// in `execute.ts` and adam applies inside the request.

struct StalledTransport;

impl PublicUrlTransport for StalledTransport {
    fn fetch(&self, _hop: PublicUrlHop) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>> {
        Box::pin(futures::future::pending())
    }
}

#[tokio::test]
async fn the_timeout_bounds_the_whole_request() {
    let network = PublicUrlNetwork {
        dns: Arc::new(FakeDns::default()),
        transport: Arc::new(StalledTransport),
    };
    let options = PublicUrlRequestOptions {
        timeout: Duration::from_millis(50),
        ..request_options()
    };
    let error = request_public_url_with(&network, "https://example.com", &options)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "The operation was aborted due to timeout"
    );
}

#[tokio::test]
async fn a_body_that_never_finishes_is_bounded_by_the_timeout() {
    struct StalledBody;
    impl PublicUrlTransport for StalledBody {
        fn fetch(
            &self,
            _hop: PublicUrlHop,
        ) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>> {
            Box::pin(async {
                Ok(PublicUrlHopResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: stream::once(async { Ok(Bytes::from_static(b"x")) })
                        .chain(stream::pending())
                        .boxed(),
                })
            })
        }
    }
    let network = PublicUrlNetwork {
        dns: Arc::new(FakeDns::default()),
        transport: Arc::new(StalledBody),
    };
    let options = PublicUrlRequestOptions {
        timeout: Duration::from_millis(50),
        ..request_options()
    };
    let error = request_public_url_with(&network, "https://example.com", &options)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "The operation was aborted due to timeout"
    );
}

// dispatcher.scenario.test.ts, against the real reqwest transport.

async fn serve_once(body: &'static str) -> (std::net::SocketAddr, tokio::task::JoinHandle<usize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let mut accepted = 0;
        while let Ok(Ok((mut socket, _))) =
            tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
        {
            accepted += 1;
            let mut buffer = [0u8; 4096];
            let _ = socket.read(&mut buffer).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
        accepted
    });
    (address, handle)
}

#[tokio::test]
async fn bridges_the_pinned_transport_to_a_real_listener() {
    let (address, server) = serve_once("wrapped response").await;
    let hop = PublicUrlHop {
        url: Url::parse(&format!("http://127.0.0.1:{}/", address.port())).unwrap(),
        headers: BTreeMap::new(),
        lookup: PublicLookup::new(Arc::new(FakeDns::default())),
    };
    let response = ReqwestPublicUrlTransport.fetch(hop).await.unwrap();
    assert_eq!(response.status, 200);
    let body: Vec<Bytes> = response.body.map(Result::unwrap).collect::<Vec<_>>().await;
    assert_eq!(body.concat(), b"wrapped response");
    assert_eq!(server.await.unwrap(), 1);
}

/// DNS rebinding: the real transport resolves the hostname only through the validating lookup
/// at connect time, so a name that resolves to a private address never reaches a socket.
#[tokio::test]
async fn the_real_transport_connects_only_through_the_validating_lookup() {
    let (address, server) = serve_once("private").await;
    let dns = Arc::new(FakeDns::default());
    dns.queued.lock().push_back(vec![address.ip()]);
    let lookup = PublicLookup::new(dns.clone());
    let hop = PublicUrlHop {
        url: Url::parse(&format!("http://rebind.example:{}/", address.port())).unwrap(),
        headers: BTreeMap::new(),
        lookup: lookup.clone(),
    };
    let error = ReqwestPublicUrlTransport.fetch(hop).await.unwrap_err();
    assert!(error.to_string().contains(UNSAFE), "{error}");
    assert_eq!(*dns.calls.lock(), vec!["rebind.example".to_string()]);
    assert_eq!(server.await.unwrap(), 0, "no connection may be opened");
}
