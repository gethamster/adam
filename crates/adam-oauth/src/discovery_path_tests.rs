use super::*;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

// AI #22248 / #22249: a path starting with // must remain a path, never an authority.
#[test]
fn discovery_suffix_preserves_repeated_slashes_and_the_issuer_origin() {
    let cases = [
        ("", "/.well-known/openid-configuration"),
        ("/tenant1", "/tenant1/.well-known/openid-configuration"),
        ("/tenant1/", "/tenant1/.well-known/openid-configuration"),
        (
            "//evil.example",
            "//evil.example/.well-known/openid-configuration",
        ),
        (
            "//evil.example/",
            "//evil.example/.well-known/openid-configuration",
        ),
        (
            "///evil.example/tenant",
            "///evil.example/tenant/.well-known/openid-configuration",
        ),
        (
            "//user@evil.example:8443",
            "//user@evil.example:8443/.well-known/openid-configuration",
        ),
        (
            "/%2F%2Fevil.example",
            "/%2F%2Fevil.example/.well-known/openid-configuration",
        ),
        (
            "/\\evil.example",
            "//evil.example/.well-known/openid-configuration",
        ),
        ("//", "//.well-known/openid-configuration"),
        ("///", "///.well-known/openid-configuration"),
    ];
    for (issuer_path, expected_suffix) in cases {
        let issuer = format!("https://auth.example.com:8443{issuer_path}");
        let candidates = authorization_server_metadata_urls(&issuer).expect("candidates");
        for candidate in &candidates {
            let url = url::Url::parse(candidate).expect("candidate URL");
            assert_eq!(
                url.origin().ascii_serialization(),
                "https://auth.example.com:8443",
                "{issuer}"
            );
        }
        let suffix = url::Url::parse(candidates.last().unwrap()).unwrap();
        assert_eq!(suffix.path(), expected_suffix, "{issuer}");
    }
}

#[test]
fn discovery_candidates_strip_query_fragment_and_retain_ipv6_origin() {
    let candidates =
        authorization_server_metadata_urls("https://[::1]:8443/tenant/?ignored=yes#ignored")
            .unwrap();
    assert_eq!(
        candidates.last().unwrap(),
        "https://[::1]:8443/tenant/.well-known/openid-configuration"
    );
    assert!(candidates.iter().all(|value| {
        let url = url::Url::parse(value).unwrap();
        url.query().is_none() && url.fragment().is_none()
    }));
}

#[test]
fn discovery_rejects_an_issuer_without_an_http_origin_before_io() {
    for issuer in [
        "file:///tenant",
        "data:text/plain,issuer",
        "ftp://auth.example/tenant",
    ] {
        assert!(
            authorization_server_metadata_urls(issuer).is_err(),
            "{issuer}"
        );
    }
}

#[tokio::test]
async fn repeated_slash_suffix_is_fetched_from_the_original_authorization_server() {
    let server = MockServer::start().await;
    let issuer = format!("{}//", server.uri());
    Mock::given(method("GET"))
        .and(path("//.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{}/authorize", server.uri()),
            "token_endpoint": format!("{}/token", server.uri()),
        })))
        .expect(1)
        .mount(&server)
        .await;
    let metadata = discover_authorization_server(&reqwest::Client::new(), &issuer)
        .await
        .expect("original-origin OIDC suffix metadata");
    assert_eq!(metadata.issuer, issuer);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[0].url.path(),
        "/.well-known/oauth-authorization-server/"
    );
    assert_eq!(requests[1].url.path(), "/.well-known/openid-configuration/");
    assert!(
        requests
            .iter()
            .all(|request| request.headers.get("authorization").is_none())
    );
}
