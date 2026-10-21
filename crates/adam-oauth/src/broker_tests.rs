//! Broker tests: discovery, dynamic client registration, the park/resume bridge, the token
//! vault and single-flight refresh, driven against a wiremock identity provider.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::connection::{AuthorizationCallback, ConnectionAuthorizationContext};
use serde_json::json;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use crate::clock::FixedClock;
use crate::db::open_in_memory;
use crate::vault::VaultKey;

use super::*;

const NOW: u64 = 1_700_000_000_000;
const HOOK_URL: &str =
    "https://agent.example/eve/v1/connections/linear/callback/attempt-1/eve%3Ainbox%3Av1%3Atok";

struct Harness {
    broker: OAuthBroker,
    pending: Arc<PendingStore>,
    vault: Arc<TokenVault>,
    clock: Arc<FixedClock>,
    server: MockServer,
}

async fn idp() -> MockServer {
    let server = MockServer::start().await;
    let uri = server.uri();
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-protected-resource/mcp"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "resource": format!("{uri}/mcp"),
            "authorization_servers": [uri],
            "scopes_supported": ["read"],
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/.well-known/oauth-authorization-server"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "issuer": uri,
            "authorization_endpoint": format!("{uri}/authorize"),
            "token_endpoint": format!("{uri}/token"),
            "registration_endpoint": format!("{uri}/register"),
            "device_authorization_endpoint": format!("{uri}/device"),
            "code_challenge_methods_supported": ["S256"],
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/register"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "client_id": "client-1",
            "client_secret_expires_at": 0,
        })))
        .mount(&server)
        .await;
    server
}

async fn harness() -> Harness {
    let server = idp().await;
    let pool = open_in_memory().await.expect("a database");
    let vault = Arc::new(TokenVault::new(pool.clone(), VaultKey::derive("s3cret")));
    let pending = Arc::new(PendingStore::new(pool));
    let clock = Arc::new(FixedClock::new(NOW));
    let config = BrokerConfig::new("linear", "https://agent.example")
        .with_display_name("Linear")
        .with_resource(format!("{}/mcp", server.uri()));
    let broker = OAuthBroker::new(config, Arc::clone(&vault), Arc::clone(&pending))
        .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    Harness {
        broker,
        pending,
        vault,
        clock,
        server,
    }
}

fn principal() -> ConnectionPrincipal {
    ConnectionPrincipal::User {
        id: "u1".into(),
        issuer: Some("idp".into()),
        attributes: None,
    }
}

fn callback(params: &[(&str, &str)]) -> BTreeMap<String, String> {
    params
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

async fn mount_token(server: &MockServer, body: serde_json::Value) {
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

// --- discovery and registration ---

#[tokio::test]
async fn discovers_the_authorization_server_from_the_mcp_resource() {
    let harness = harness().await;
    let endpoints = harness.broker.resolve_endpoints().await.expect("endpoints");
    assert_eq!(
        endpoints.authorization_endpoint,
        format!("{}/authorize", harness.server.uri())
    );
    assert_eq!(endpoints.scopes, vec!["read".to_string()]);
}

#[tokio::test]
async fn caches_the_discovered_endpoints() {
    let harness = harness().await;
    let first = harness.broker.resolve_endpoints().await.expect("endpoints");
    harness.server.reset().await;
    let second = harness.broker.resolve_endpoints().await.expect("endpoints");
    assert_eq!(first, second);
}

#[tokio::test]
async fn registers_a_client_dynamically_and_caches_it_in_the_vault() {
    let harness = harness().await;
    let endpoints = harness.broker.resolve_endpoints().await.expect("endpoints");
    let client = harness
        .broker
        .resolve_client(&endpoints)
        .await
        .expect("a client");
    assert_eq!(client.client_id, "client-1");
    assert_eq!(
        harness
            .vault
            .get_client(
                &endpoints.issuer,
                "https://agent.example/eve/v1/oauth/callback"
            )
            .await
            .expect("read")
            .map(|client| client.client_id),
        Some("client-1".to_string())
    );
}

#[tokio::test]
async fn prefers_a_statically_configured_client() {
    let server = idp().await;
    let pool = open_in_memory().await.expect("a database");
    let vault = Arc::new(TokenVault::new(pool.clone(), VaultKey::derive("s")));
    let pending = Arc::new(PendingStore::new(pool));
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", server.uri()))
            .with_client("static-client", Some("shh".into()))
            .with_client_issuer(server.uri()),
        vault,
        pending,
    );
    let endpoints = broker.resolve_endpoints().await.expect("endpoints");
    let client = broker.resolve_client(&endpoints).await.expect("a client");
    assert_eq!(client.client_id, "static-client");
    assert_eq!(client.client_secret.as_deref(), Some("shh"));
}

#[tokio::test]
async fn requires_endpoints_or_a_resource() {
    let pool = open_in_memory().await.expect("a database");
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example"),
        Arc::new(TokenVault::new(pool.clone(), VaultKey::derive("s"))),
        Arc::new(PendingStore::new(pool)),
    );
    let error = broker.resolve_endpoints().await.expect_err("rejected");
    assert!(
        error.to_string().contains("neither configured endpoints"),
        "{error}"
    );
}

// --- start_authorization ---

#[tokio::test]
async fn starts_an_authorization_with_pkce_state_and_the_stable_redirect() {
    let harness = harness().await;
    let (challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");

    let url = url::Url::parse(challenge.url.as_deref().expect("a url")).expect("a url");
    let params: BTreeMap<String, String> = url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    assert_eq!(
        params.get("response_type").map(String::as_str),
        Some("code")
    );
    assert_eq!(
        params.get("client_id").map(String::as_str),
        Some("client-1")
    );
    assert_eq!(
        params.get("redirect_uri").map(String::as_str),
        Some("https://agent.example/eve/v1/oauth/callback")
    );
    assert_eq!(
        params.get("code_challenge_method").map(String::as_str),
        Some("S256")
    );
    assert_eq!(params.get("state"), Some(&resume.state));
    assert_eq!(params.get("scope").map(String::as_str), Some("read"));
    assert_eq!(
        params.get("resource").map(String::as_str),
        Some(format!("{}/mcp", harness.server.uri()).as_str())
    );
    assert_eq!(challenge.display_name.as_deref(), Some("Linear"));
}

#[tokio::test]
async fn records_the_pending_request_against_the_per_attempt_hook_url() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let pending = harness
        .pending
        .get(&resume.state)
        .await
        .expect("read")
        .expect("a row");
    assert_eq!(pending.hook_url, HOOK_URL);
    assert_eq!(pending.scope, "linear");
    assert_eq!(pending.principal_key, principal().key());
    assert!(pending.code_verifier.is_some());
    assert_eq!(pending.expires_at, NOW + 10 * 60 * 1_000);
}

#[tokio::test]
async fn stamps_the_challenge_expiry_as_iso_8601() {
    let harness = harness().await;
    let (challenge, _resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let expires_at = challenge.expires_at.expect("an expiry");
    assert!(expires_at.ends_with('Z'), "{expires_at}");
    assert_eq!(
        expires_at,
        to_iso8601(NOW + 10 * 60 * 1_000),
        "the challenge clamps the turn to the pending TTL"
    );
}

// --- the stable-redirect bridge ---

#[tokio::test]
async fn the_callback_route_redirects_onto_the_recorded_hook_url() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let response = crate::routes::handle_oauth_callback(
        &format!("code=abc&state={}", resume.state),
        &harness.pending,
        NOW,
    )
    .await;
    assert_eq!(response.status, 303);
    let location = response.location().expect("a location");
    assert!(location.starts_with(HOOK_URL), "{location}");
    assert!(location.contains("code=abc"), "{location}");
}

// --- complete_authorization ---

#[tokio::test]
async fn exchanges_the_code_with_the_stored_verifier_and_seals_the_token() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let verifier = harness
        .pending
        .get(&resume.state)
        .await
        .expect("read")
        .expect("a row")
        .code_verifier
        .expect("a verifier");

    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=authorization_code"))
        .and(body_string_contains(format!("code_verifier={verifier}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at-1",
            "refresh_token": "rt-1",
            "token_type": "Bearer",
            "expires_in": 3600,
        })))
        .mount(&harness.server)
        .await;

    let token = harness
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(&resume).expect("serializes")),
            &callback(&[("code", "abc"), ("state", &resume.state)]),
        )
        .await
        .expect("completed");

    assert_eq!(token.access_token, "at-1");
    assert_eq!(token.expires_at, Some(NOW + 3_600_000));
    assert_eq!(
        harness
            .vault
            .get("linear", &principal().key())
            .await
            .expect("read")
            .map(|token| token.access_token),
        Some("at-1".to_string())
    );
    assert!(
        harness.pending.is_empty().await.expect("count"),
        "the pending row is consumed by the exchange"
    );
}

#[tokio::test]
async fn rejects_the_exchange_when_the_stored_verifier_does_not_match_the_challenge() {
    // Simulates a PKCE mismatch: the challenge sent in the authorize URL was derived from one
    // verifier, but a different verifier (an attacker's guess, or a corrupted pending row) is
    // the one that reaches the token endpoint. A real PKCE-enforcing provider rejects this; the
    // mock IdP plays that role here by only accepting the verifier that actually matches the
    // challenge `start()` sent.
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let mut pending = harness
        .pending
        .get(&resume.state)
        .await
        .expect("read")
        .expect("a row");
    let correct_verifier = pending.code_verifier.clone().expect("a verifier");

    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains(format!(
            "code_verifier={correct_verifier}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "at-1",
            "token_type": "Bearer",
        })))
        .mount(&harness.server)
        .await;

    harness.pending.remove(&resume.state).await.expect("remove");
    pending.code_verifier = Some("mismatched-verifier".into());
    harness.pending.insert(&pending).await.expect("reinsert");

    let error = harness
        .broker
        .complete(
            &principal(),
            None,
            &callback(&[("code", "abc"), ("state", &resume.state)]),
        )
        .await
        .expect_err("a mismatched PKCE verifier must not complete the exchange");
    assert!(matches!(error, OAuthError::Token(_)), "{error}");
    assert!(
        harness
            .vault
            .get("linear", &principal().key())
            .await
            .expect("read")
            .is_none(),
        "no token may be sealed when PKCE verification fails"
    );
}

#[tokio::test]
async fn rejects_a_replayed_state_on_a_second_callback() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    mount_token(
        &harness.server,
        json!({ "access_token": "at-1", "token_type": "Bearer" }),
    )
    .await;
    let params = callback(&[("code", "abc"), ("state", &resume.state)]);

    harness
        .broker
        .complete(&principal(), None, &params)
        .await
        .expect("the first callback completes");

    let error = harness
        .broker
        .complete(&principal(), None, &params)
        .await
        .expect_err("a replayed state must not complete a second time");
    assert!(matches!(error, OAuthError::UnknownState(_)), "{error}");
}

#[tokio::test]
async fn reports_a_provider_error_from_the_callback() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let error = harness
        .broker
        .complete(
            &principal(),
            None,
            &callback(&[
                ("error", "access_denied"),
                ("error_description", "The user declined"),
                ("state", &resume.state),
            ]),
        )
        .await
        .expect_err("rejected");
    assert!(error.to_string().contains("access_denied"), "{error}");
    assert!(!error.retryable());
    assert!(harness.pending.is_empty().await.expect("count"));
}

#[tokio::test]
async fn rejects_a_callback_for_an_unknown_state() {
    let harness = harness().await;
    let error = harness
        .broker
        .complete(
            &principal(),
            None,
            &callback(&[("code", "abc"), ("state", "nope")]),
        )
        .await
        .expect_err("rejected");
    assert!(matches!(error, OAuthError::UnknownState(_)), "{error}");
}

#[tokio::test]
async fn rejects_a_callback_that_expired() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    harness.clock.advance(11 * 60 * 1_000);
    let error = harness
        .broker
        .complete(
            &principal(),
            None,
            &callback(&[("code", "abc"), ("state", &resume.state)]),
        )
        .await
        .expect_err("rejected");
    assert!(matches!(error, OAuthError::Expired), "{error}");
}

#[tokio::test]
async fn rejects_a_callback_without_a_code() {
    let harness = harness().await;
    let (_challenge, resume) = harness
        .broker
        .start(&principal(), HOOK_URL)
        .await
        .expect("started");
    let error = harness
        .broker
        .complete(&principal(), None, &callback(&[("state", &resume.state)]))
        .await
        .expect_err("rejected");
    assert!(error.to_string().contains("carried no code"), "{error}");
}

// --- get_token, refresh and eviction ---

#[tokio::test]
async fn reports_authorization_required_without_a_credential() {
    let harness = harness().await;
    let error = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect_err("rejected");
    assert!(matches!(error, ConnectionAuthError::Required(_)), "{error}");
}

#[path = "broker_token_tests.rs"]
mod token_tests;

#[path = "broker_security_tests.rs"]
mod security_tests;

#[path = "broker_discovery_path_tests.rs"]
mod discovery_path_tests;

#[path = "broker_target_tests.rs"]
mod target_tests;

#[path = "broker_refresh_tests.rs"]
mod refresh_recovery_tests;
