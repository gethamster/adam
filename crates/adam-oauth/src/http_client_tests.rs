use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

struct FixedLookup {
    addresses: Vec<IpAddr>,
    calls: AtomicUsize,
}
impl HostLookup for FixedLookup {
    fn lookup<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(self.addresses.clone()) })
    }
}

fn dns_client(addresses: &[&str]) -> (OAuthHttpClient, Arc<FixedLookup>) {
    let lookup = Arc::new(FixedLookup {
        addresses: addresses.iter().map(|a| a.parse().unwrap()).collect(),
        calls: AtomicUsize::new(0),
    });
    let client = OAuthHttpClient {
        lookup: lookup.clone(),
        ..OAuthHttpClient::new()
    };
    (client, lookup)
}

#[tokio::test]
async fn public_hostname_private_or_mixed_dns_never_connects() {
    let server = MockServer::start().await;
    let url = format!(
        "http://oauth.example.test:{}/metadata",
        server.address().port()
    );
    for addresses in [
        vec!["127.0.0.1"],
        vec!["8.8.8.8", "127.0.0.1"],
        vec![],
        vec!["fec0::1"],
        vec!["::ffff:0:7f00:1"],
    ] {
        let (client, lookup) = dns_client(&addresses);
        let error = client
            .send(client.request(Method::GET, &url))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            OAuthHttpError::UnsafeTarget | OAuthHttpError::Dns
        ));
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn rejects_literal_and_hostname_targets_before_dns() {
    for url in [
        "http://localhost/a",
        "http://a.LOCALHOST./a",
        "https://router.local/",
        "https://127.1/",
        "http://0x7f000001/",
        "http://169.254.169.254/",
        "http://10.0.0.1/",
        "http://[::1]/",
        "https://[fec0::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[::ffff:0:7f00:1]/",
        "http://[64:ff9b::7f00:1]/",
        "file:///token",
        "http://user:synthetic@example.test/",
    ] {
        assert!(
            validate_url(&Url::parse(url).unwrap(), false).is_err(),
            "{url}"
        );
    }
    for url in [
        "https://8.8.8.8/",
        "https://[2606:4700:4700::1111]/",
        "https://oauth.example/",
    ] {
        assert!(
            validate_url(&Url::parse(url).unwrap(), false).is_ok(),
            "{url}"
        );
    }
}

#[tokio::test]
async fn configured_origin_pins_connector_and_keeps_original_host() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let url = format!(
        "http://oauth.example.test:{}/metadata",
        server.address().port()
    );
    let (client, lookup) = dns_client(&["127.0.0.1"]);
    let client = client.with_configured_origin(&url).unwrap();
    assert_eq!(
        client
            .send(client.request(Method::GET, &url))
            .await
            .unwrap()
            .status(),
        200
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].headers.get("host").unwrap(),
        &format!("oauth.example.test:{}", server.address().port())
    );
    assert_eq!(
        lookup.calls.load(Ordering::SeqCst),
        1,
        "connector uses the one validated DNS result"
    );
}

#[tokio::test]
async fn configured_origin_does_not_trust_another_port_or_scheme() {
    let server = MockServer::start().await;
    let client = OAuthHttpClient::new()
        .with_configured_origin("http://127.0.0.1:1")
        .unwrap();
    assert!(matches!(
        client
            .send(client.request(Method::GET, &server.uri()))
            .await,
        Err(OAuthHttpError::UnsafeTarget)
    ));
    let client = OAuthHttpClient::new()
        .with_configured_origin(&server.uri())
        .unwrap();
    let https = server.uri().replacen("http:", "https:", 1);
    assert!(matches!(
        client.send(client.request(Method::GET, &https)).await,
        Err(OAuthHttpError::UnsafeTarget)
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn metadata_redirects_validate_each_hop_and_credential_posts_never_redirect() {
    let source = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(path("/redirect"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/private", other.uri())),
        )
        .mount(&source)
        .await;
    Mock::given(path("/same"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", "/ok"))
        .mount(&source)
        .await;
    Mock::given(path("/ok"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&source)
        .await;
    let client = OAuthHttpClient::new()
        .with_configured_origin(&source.uri())
        .unwrap();
    assert!(matches!(
        client
            .send(client.request(Method::GET, &format!("{}/redirect", source.uri())))
            .await,
        Err(OAuthHttpError::UnsafeTarget)
    ));
    assert_eq!(
        client
            .send(client.request(Method::GET, &format!("{}/same", source.uri())))
            .await
            .unwrap()
            .status(),
        200
    );
    for status in [302, 307, 308] {
        Mock::given(path("/effect"))
            .respond_with(ResponseTemplate::new(status).insert_header("location", "/ok"))
            .mount(&source)
            .await;
        assert!(matches!(
            client
                .send(
                    client
                        .request(Method::POST, &format!("{}/effect", source.uri()))
                        .body("synthetic-code-and-verifier")
                )
                .await,
            Err(OAuthHttpError::CredentialRedirect)
        ));
    }
    assert!(other.received_requests().await.unwrap().is_empty());
    assert_eq!(
        source
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/ok")
            .count(),
        1
    );
}

#[tokio::test]
async fn cross_origin_metadata_drops_headers_and_redirect_chain_is_bounded() {
    let source = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(path("/redirect"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("location", format!("{}/ok", other.uri())),
        )
        .mount(&source)
        .await;
    Mock::given(path("/loop"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", "/loop"))
        .mount(&source)
        .await;
    Mock::given(path("/ok"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&other)
        .await;
    let client = OAuthHttpClient::new()
        .with_configured_origin(&source.uri())
        .unwrap()
        .with_configured_origin(&other.uri())
        .unwrap();
    client
        .send(
            client
                .request(Method::GET, &format!("{}/redirect", source.uri()))
                .header("authorization", "Bearer synthetic")
                .header("x-api-key", "synthetic"),
        )
        .await
        .unwrap();
    let requests = other.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].headers.contains_key("authorization"));
    assert!(!requests[0].headers.contains_key("x-api-key"));
    assert!(matches!(
        client
            .send(client.request(Method::GET, &format!("{}/loop", source.uri())))
            .await,
        Err(OAuthHttpError::MetadataRedirect)
    ));
    assert_eq!(
        source
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/loop")
            .count(),
        11
    );
}

#[tokio::test]
async fn oidc_discovered_jwks_cannot_expand_trusted_origin() {
    let source = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(path("/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "issuer":source.uri(), "authorization_endpoint":format!("{}/authorize",source.uri()),
            "jwks_uri":format!("{}/jwks",other.uri()), "response_types_supported":["code"],
            "subject_types_supported":["public"], "id_token_signing_alg_values_supported":["RS256"]
        })))
        .mount(&source)
        .await;
    Mock::given(path("/jwks"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"keys":[]})))
        .mount(&other)
        .await;
    let client = OAuthHttpClient::new()
        .with_configured_origin(&source.uri())
        .unwrap();
    assert!(
        crate::discovery::discover_oidc_provider_metadata_with_transport(&client, &source.uri())
            .await
            .is_err()
    );
    assert_eq!(source.received_requests().await.unwrap().len(), 1);
    assert!(other.received_requests().await.unwrap().is_empty());
    let client = client.with_configured_origin(&other.uri()).unwrap();
    assert!(
        crate::discovery::discover_oidc_provider_metadata_with_transport(&client, &source.uri())
            .await
            .is_ok()
    );
    assert_eq!(other.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn cancelling_request_drops_its_pending_dns_lookup() {
    struct WaitingLookup {
        started: tokio::sync::Notify,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }
    impl HostLookup for WaitingLookup {
        fn lookup<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
            struct Guard(Arc<std::sync::atomic::AtomicBool>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            Box::pin(async move {
                let _guard = Guard(self.dropped.clone());
                self.started.notify_one();
                std::future::pending().await
            })
        }
    }
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lookup = Arc::new(WaitingLookup {
        started: tokio::sync::Notify::new(),
        dropped: dropped.clone(),
    });
    let client = OAuthHttpClient {
        lookup: lookup.clone(),
        ..OAuthHttpClient::new()
    };
    let task = tokio::spawn(async move {
        client
            .send(client.request(Method::GET, "http://oauth.example.test/metadata"))
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), lookup.started.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        dropped.load(Ordering::SeqCst),
        "request cancellation must release the resolver future"
    );
}

#[tokio::test]
async fn token_adapter_streams_and_bounds_response_before_retaining_it() {
    use oauth2::AsyncHttpClient;
    let server = MockServer::start().await;
    Mock::given(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; MAX_RESPONSE_BYTES + 1]))
        .mount(&server)
        .await;
    let client = OAuthHttpClient::new()
        .with_configured_origin(&server.uri())
        .unwrap();
    let request = oauth2::http::Request::builder()
        .method("POST")
        .uri(format!("{}/token", server.uri()))
        .body(Vec::new())
        .unwrap();
    assert!(matches!(
        client.call(request).await,
        Err(OAuthHttpError::ResponseLimit)
    ));
}

#[tokio::test]
async fn native_device_endpoints_use_policy_while_custom_client_keeps_explicit_headers() {
    use crate::device_code::{
        DevicePollOutcome, poll_device_token_with_transport, request_device_code_with_transport,
    };
    let server = MockServer::start().await;
    Mock::given(path("/device")).respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
        "device_code":"synthetic-device", "user_code":"SYNTHETIC", "verification_uri":"https://example.test/device"
    }))).mount(&server).await;
    Mock::given(path("/token"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(serde_json::json!({"error":"authorization_pending"})),
        )
        .mount(&server)
        .await;
    let denied = OAuthHttpClient::new();
    assert!(
        request_device_code_with_transport(
            &denied,
            &format!("{}/device", server.uri()),
            "client",
            &[]
        )
        .await
        .is_err()
    );
    assert!(
        poll_device_token_with_transport(
            &denied,
            &format!("{}/token", server.uri()),
            "client",
            "device",
            0
        )
        .await
        .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    let client = denied.with_configured_origin(&server.uri()).unwrap();
    assert_eq!(
        request_device_code_with_transport(
            &client,
            &format!("{}/device", server.uri()),
            "client",
            &[]
        )
        .await
        .unwrap()
        .device_code,
        "synthetic-device"
    );
    assert_eq!(
        poll_device_token_with_transport(
            &client,
            &format!("{}/token", server.uri()),
            "client",
            "device",
            0
        )
        .await
        .unwrap(),
        DevicePollOutcome::Pending
    );
    let headers = reqwest::header::HeaderMap::from_iter([(
        reqwest::header::HeaderName::from_static("x-custom-transport"),
        reqwest::header::HeaderValue::from_static("operator-owned"),
    )]);
    let raw = Client::builder().default_headers(headers).build().unwrap();
    crate::device_code::request_device_code(
        &raw,
        &format!("{}/device", server.uri()),
        "client",
        &[],
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].headers.contains_key("x-custom-transport"));
    assert_eq!(
        requests[2].headers.get("x-custom-transport").unwrap(),
        "operator-owned"
    );
}

#[tokio::test]
async fn native_requests_ignore_environment_proxies() {
    const CHILD_URL: &str = "ADAM_OAUTH_PROXY_TEST_URL";
    if let Ok(url) = std::env::var(CHILD_URL) {
        let (client, lookup) = dns_client(&["127.0.0.1"]);
        let client = client.with_configured_origin(&url).unwrap();
        let response = client
            .send(client.request(Method::GET, &url))
            .await
            .unwrap();
        assert_eq!(read_text(response).await.unwrap(), "target");
        assert_eq!(lookup.calls.load(Ordering::SeqCst), 1);
        return;
    }
    let target = MockServer::start().await;
    let proxy = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("target"))
        .mount(&target)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("proxy"))
        .mount(&proxy)
        .await;
    let url = format!(
        "http://oauth.example.test:{}/metadata",
        target.address().port()
    );
    let output = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "http_client::tests::native_requests_ignore_environment_proxies",
            "--nocapture",
        ])
        .env(CHILD_URL, url)
        .env("HTTP_PROXY", proxy.uri())
        .env("http_proxy", proxy.uri())
        .env("HTTPS_PROXY", proxy.uri())
        .env("https_proxy", proxy.uri())
        .env("ALL_PROXY", proxy.uri())
        .env("all_proxy", proxy.uri())
        .env("NO_PROXY", "")
        .env("no_proxy", "")
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "child failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(proxy.received_requests().await.unwrap().is_empty());
    assert_eq!(target.received_requests().await.unwrap().len(), 1);
}
