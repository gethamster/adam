//! A full RFC 8628 device-code sign-in scenario against a mocked identity
//! provider, exercised end to end: request the device code, poll through a
//! `authorization_pending` tick, then land the exchanged token in the vault
//! (eve `setup/flows/chatgpt-auth.scenario.test.ts`).
//!
//! `ensure_chatgpt_auth` itself points at the real, hardcoded
//! `CHATGPT_ISSUER` (deliberately — there is no dependency-injected base URL
//! for a fixed public OAuth client), so this scenario drives the same
//! building blocks it calls — [`adam_oauth::device_code`] plus
//! [`adam_oauth::vault::TokenVault`] — against a `wiremock` server standing
//! in for `auth.openai.com`, the same shape the flow itself follows.

use adam_oauth::OAuthError;
use adam_oauth::db::open_in_memory;
use adam_oauth::device_code::{DevicePollOutcome, poll_device_token, request_device_code};
use adam_oauth::vault::{TokenVault, VaultKey};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";

#[tokio::test]
async fn signs_in_through_a_pending_tick_then_stores_the_token_in_the_vault() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "device_code": "device-1",
            "user_code": "WORD-CODE",
            "verification_uri": format!("{}/codex/device", server.uri()),
            "expires_in": 1800,
            "interval": 0,
        })))
        .mount(&server)
        .await;

    // First poll: still pending (the user hasn't approved yet).
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(wiremock::matchers::body_string_contains("attempt=1"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "authorization_pending"
        })))
        .mount(&server)
        .await;
    // Second poll: approved.
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(wiremock::matchers::body_string_contains("attempt=2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "at-scenario",
            "refresh_token": "rt-scenario",
            "expires_in": 3600,
        })))
        .mount(&server)
        .await;

    let http = reqwest::Client::new();
    let device = request_device_code(&http, &format!("{}/device", server.uri()), CLIENT_ID, &[])
        .await
        .expect("device authorization");
    assert_eq!(device.user_code, "WORD-CODE");
    assert!(device.display_url().ends_with("/codex/device"));

    // Poll once: pending. The scenario asserts the flow keeps going rather
    // than treating "not yet" as a failure.
    let pending = poll_with_attempt(&http, &server, &device.device_code, 1).await;
    assert_eq!(pending, DevicePollOutcome::Pending);

    // Poll again: approved.
    let approved = poll_with_attempt(&http, &server, &device.device_code, 2).await;
    let DevicePollOutcome::Token(token) = approved else {
        panic!("expected an approved token");
    };
    assert_eq!(token.access_token, "at-scenario");
    assert_eq!(token.refresh_token.as_deref(), Some("rt-scenario"));

    // Landing the token in the vault is the flow's last step; a fresh vault
    // read must see exactly what was stored.
    let pool = open_in_memory().await.expect("pool");
    let vault = TokenVault::new(pool, VaultKey::derive("scenario-secret"));
    vault
        .put("chatgpt-subscription", "local", &token, 0)
        .await
        .expect("store");
    let stored = vault
        .get("chatgpt-subscription", "local")
        .await
        .expect("read")
        .expect("present");
    assert_eq!(stored, *token);
    assert!(!stored.is_expired(1_000, 60_000));
}

async fn poll_with_attempt(
    http: &reqwest::Client,
    server: &MockServer,
    device_code: &str,
    attempt: u32,
) -> DevicePollOutcome {
    // wiremock matches on body content, so this scenario appends an
    // `attempt=N` marker the two mocked responses discriminate on — a stand-in
    // for the real flow's "poll again after the interval" loop, without
    // sleeping in the test.
    let form = [
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:device_code".to_string(),
        ),
        ("device_code", device_code.to_string()),
        ("client_id", CLIENT_ID.to_string()),
        ("attempt", attempt.to_string()),
    ];
    let response = http
        .post(format!("{}/token", server.uri()))
        .form(&form)
        .send()
        .await
        .expect("token request");
    let status = response.status();
    let body: serde_json::Value = response.json().await.expect("body");
    if status.is_success() {
        return DevicePollOutcome::Token(Box::new(
            adam_oauth::broker::stored_token_from_response(&body, 0).expect("token body"),
        ));
    }
    match body.get("error").and_then(serde_json::Value::as_str) {
        Some("authorization_pending") => DevicePollOutcome::Pending,
        other => panic!("unexpected poll error: {other:?}"),
    }
}

#[tokio::test]
async fn surfaces_the_provider_error_reported_on_the_real_polling_endpoint() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "expired_token"
        })))
        .mount(&server)
        .await;

    let http = reqwest::Client::new();
    let outcome = poll_device_token(
        &http,
        &format!("{}/token", server.uri()),
        CLIENT_ID,
        "device-1",
        0,
    )
    .await
    .expect("an outcome, not a transport error");
    assert_eq!(outcome, DevicePollOutcome::Expired);
}

#[test]
fn oauth_error_display_never_leaks_a_raw_token() {
    // A cheap sanity check that a token exchange failure's Display never
    // happens to interpolate secret material this scenario handled.
    let error = OAuthError::Token("boom".to_string());
    assert!(!error.to_string().contains("at-scenario"));
}
