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
            .with_client("static-client", Some("shh".into())),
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

#[tokio::test]
async fn serves_a_live_credential_from_the_vault() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                expires_at: Some(NOW + 3_600_000),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    let token = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(token.token, "at-1");
}

#[tokio::test]
async fn refreshes_an_expired_credential() {
    let harness = harness().await;
    mount_token(
        &harness.server,
        json!({ "access_token": "at-2", "token_type": "Bearer", "expires_in": 3600 }),
    )
    .await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                refresh_token: Some("rt-1".into()),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");

    let token = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(token.token, "at-2");

    let stored = harness
        .vault
        .get("linear", &principal().key())
        .await
        .expect("read")
        .expect("a token");
    assert_eq!(
        stored.refresh_token.as_deref(),
        Some("rt-1"),
        "a provider that does not rotate the refresh token keeps the original"
    );
}

#[tokio::test]
async fn refreshes_once_for_concurrent_callers() {
    let harness = Arc::new(harness().await);
    let exchanges = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&exchanges);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |_request: &Request| {
            let index = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            ResponseTemplate::new(200).set_body_json(json!({
                "access_token": format!("at-{index}"),
                "token_type": "Bearer",
                "expires_in": 3600,
            }))
        })
        .mount(&harness.server)
        .await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-0".into(),
                refresh_token: Some("rt-1".into()),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");

    let mut handles = Vec::new();
    for _ in 0..6 {
        let harness = Arc::clone(&harness);
        handles.push(tokio::spawn(async move {
            harness
                .broker
                .resolve_token(&principal())
                .await
                .expect("a token")
                .expect("a token")
                .access_token
        }));
    }
    let mut tokens = Vec::new();
    for handle in handles {
        tokens.push(handle.await.expect("joined"));
    }

    assert_eq!(exchanges.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(tokens.iter().all(|token| token == "at-1"), "{tokens:?}");
}

#[tokio::test]
async fn reports_required_when_an_expired_credential_has_no_refresh_token() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                expires_at: Some(NOW - 1),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    assert!(
        harness
            .broker
            .resolve_token(&principal())
            .await
            .expect("resolved")
            .is_none()
    );
}

#[tokio::test]
async fn keeps_two_principals_apart() {
    let harness = harness().await;
    let other = ConnectionPrincipal::User {
        id: "u2".into(),
        issuer: Some("idp".into()),
        attributes: None,
    };
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "u1-token".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    assert_eq!(
        harness
            .broker
            .resolve_token(&principal())
            .await
            .expect("resolved")
            .map(|token| token.access_token),
        Some("u1-token".to_string())
    );
    assert!(
        harness
            .broker
            .resolve_token(&other)
            .await
            .expect("resolved")
            .is_none()
    );
}

#[tokio::test]
async fn evicts_only_the_named_principal() {
    let harness = harness().await;
    harness
        .vault
        .put(
            "linear",
            &principal().key(),
            &StoredToken {
                access_token: "at-1".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .expect("stored");
    harness
        .broker
        .evict(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await;
    assert!(
        harness
            .vault
            .get("linear", &principal().key())
            .await
            .expect("read")
            .is_none()
    );
}

// --- the Authorization contract ---

#[tokio::test]
async fn is_an_interactive_user_scoped_strategy() {
    let harness = harness().await;
    assert_eq!(harness.broker.credential_owner(), CredentialOwner::User);
    assert_eq!(harness.broker.display_name(), Some("Linear"));
    assert!(harness.broker.interactive().is_some());
}

#[tokio::test]
async fn drives_the_whole_flow_through_the_authorization_trait() {
    let harness = harness().await;
    let started = harness
        .broker
        .start_authorization(
            TokenRequest {
                principal: principal(),
                connection: ConnectionAuthorizationContext::default(),
            },
            HOOK_URL.to_string(),
        )
        .await
        .expect("started");
    let resume = started.resume.clone().expect("a resume value");
    let state = serde_json::from_value::<BrokerResume>(resume.clone())
        .expect("a resume value")
        .state;

    mount_token(
        &harness.server,
        json!({ "access_token": "at-1", "token_type": "Bearer", "expires_in": 3600 }),
    )
    .await;

    let token = harness
        .broker
        .complete_authorization(CompleteAuthorizationRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
            callback_url: HOOK_URL.into(),
            resume: Some(resume),
            callback: AuthorizationCallback {
                params: callback(&[("code", "abc"), ("state", &state)]),
                method: "GET".into(),
                body: None,
            },
        })
        .await
        .expect("completed");
    assert_eq!(token.token, "at-1");

    let served = harness
        .broker
        .get_token(TokenRequest {
            principal: principal(),
            connection: ConnectionAuthorizationContext::default(),
        })
        .await
        .expect("a token");
    assert_eq!(served.token, "at-1");
}

// --- helpers ---

#[test]
fn projects_a_raw_token_response() {
    let token = stored_token_from_response(
        &json!({
            "access_token": "at",
            "refresh_token": "rt",
            "expires_in": 60,
            "scope": "read",
            "token_type": "Bearer",
        }),
        1_000,
    )
    .expect("a token");
    assert_eq!(token.access_token, "at");
    assert_eq!(token.refresh_token.as_deref(), Some("rt"));
    assert_eq!(token.expires_at, Some(61_000));
    assert_eq!(token.scope.as_deref(), Some("read"));
}

#[test]
fn rejects_a_token_response_without_an_access_token() {
    let error =
        stored_token_from_response(&json!({ "token_type": "Bearer" }), 0).expect_err("rejected");
    assert!(error.to_string().contains("no access_token"), "{error}");
}

#[test]
fn formats_an_iso_8601_expiry() {
    assert_eq!(to_iso8601(0), "1970-01-01T00:00:00.000Z");
}

#[test]
fn derives_the_redirect_from_the_public_url() {
    assert_eq!(
        BrokerConfig::new("linear", "https://agent.example/").redirect_uri(),
        "https://agent.example/eve/v1/oauth/callback"
    );
}

#[tokio::test]
async fn refuses_callback_completion_for_a_different_principal_before_exchange() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let other = ConnectionPrincipal::User {
        id: "other-user".into(),
        issuer: Some("idp".into()),
        attributes: None,
    };
    let result = h
        .broker
        .complete(
            &other,
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "code-1")]),
        )
        .await;
    assert!(matches!(result, Err(OAuthError::AccessDenied)));
    assert_eq!(
        h.pending.len().await.unwrap(),
        1,
        "wrong caller cannot consume the legitimate pending request"
    );
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() != "/token")
    );
}

#[tokio::test]
async fn failed_callback_code_preserves_existing_tokens_and_client_registration() {
    let h = harness().await;
    let stored = StoredToken {
        access_token: "existing-access".into(),
        refresh_token: Some("existing-refresh".into()),
        ..Default::default()
    };
    h.vault
        .put(
            "linear",
            &OAuthBroker::principal_key(&principal()),
            &stored,
            NOW,
        )
        .await
        .unwrap();
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error":"invalid_grant"})))
        .mount(&h.server)
        .await;
    assert!(
        h.broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "forged-code")])
            )
            .await
            .is_err()
    );
    assert_eq!(
        h.vault
            .get("linear", &OAuthBroker::principal_key(&principal()))
            .await
            .unwrap(),
        Some(stored)
    );
    assert!(
        h.vault
            .get_client(&h.server.uri(), &h.broker.config.redirect_uri())
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn rejects_conflicting_callback_state_without_consuming_the_frozen_attempt() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let result = h
        .broker
        .complete(
            &principal(),
            Some(&serde_json::to_value(resume).unwrap()),
            &callback(&[("code", "code-1"), ("state", "different-state")]),
        )
        .await;
    assert!(matches!(result, Err(OAuthError::AccessDenied)));
    assert_eq!(h.pending.len().await.unwrap(), 1);
}

#[tokio::test]
async fn refuses_static_client_credentials_at_another_authorization_server() {
    let h = harness().await;
    let broker = OAuthBroker::new(
        BrokerConfig::new("linear", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri()))
            .with_client("static-client", Some("synthetic-secret".into())),
        h.vault.clone(),
        h.pending.clone(),
    );
    let endpoints = broker.resolve_endpoints().await.unwrap();
    let other = ProviderEndpoints {
        issuer: "https://other.example".into(),
        ..endpoints
    };
    let error = broker.resolve_client(&other).await.unwrap_err();
    assert!(matches!(
        error,
        OAuthError::AuthorizationServerMismatch { .. }
    ));
    assert!(!error.retryable());
    assert_eq!(error.reason(), "authorization_server_mismatch");
}

#[tokio::test]
async fn refuses_cross_origin_token_endpoint_redirects() {
    let h = harness().await;
    let other = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(
            ResponseTemplate::new(307).insert_header("location", format!("{}/token", other.uri())),
        )
        .mount(&h.server)
        .await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    assert!(
        h.broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("code", "code-1")])
            )
            .await
            .is_err()
    );
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn refuses_cross_scope_error_callback_without_consuming_the_attempt() {
    let h = harness().await;
    let (_, resume) = h.broker.start(&principal(), HOOK_URL).await.unwrap();
    let other = OAuthBroker::new(
        BrokerConfig::new("other-scope", "https://agent.example")
            .with_resource(format!("{}/mcp", h.server.uri())),
        h.vault.clone(),
        h.pending.clone(),
    );
    assert!(matches!(
        other
            .complete(
                &principal(),
                Some(&serde_json::to_value(resume).unwrap()),
                &callback(&[("error", "access_denied")]),
            )
            .await,
        Err(OAuthError::AccessDenied)
    ));
    assert_eq!(h.pending.len().await.unwrap(), 1);
    assert!(
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.url.path() != "/token")
    );
}
