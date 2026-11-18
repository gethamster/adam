//! Ported 1:1 from eve `public/channels/auth.test.ts`.
//!
//! Cases not representable in Rust, and so not ported:
//! - "recognizes response-carrying auth errors from another bundle instance": adam has one
//!   [`AuthError`] type, so there is no duck-typed foreign error to recognize.
//! - "rejects unknown environment values" (`vercelSubject`): the environment is the closed
//!   [`VercelSubjectEnvironment`] enum.
//! - "emits debug logs on the auth.vercel-oidc namespace for rejection paths": adam logs the
//!   same rejection reasons through `tracing::debug!` rather than eve's `console.log` logger.
//!
//! eve's `installMockedVercelIssuer` stubs `fetch` for the discovery and JWKS URLs; the port
//! seeds the same two URLs into the OIDC caches ([`crate::oidc::seed_oidc_issuer_for_tests`]).
//! Tests that read or stub process environment hold [`ENV_LOCK`] through an [`EnvGuard`].

use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine;
use http::Method;
use jsonwebtoken::jwk::JwkSet;
use p256::elliptic_curve::Generate;
use p256::pkcs8::{EncodePrivateKey, EncodePublicKey};
use serde_json::json;

use super::*;
use crate::jwt::test_support::{now, sign_hs256};
use crate::vercel_oidc_project::{VercelOidcProjectResolver, attach_vercel_oidc_project_resolver};

const TEST_ROUTE_URL: &str = "https://example.com/eve/v1/session";

fn request_to(url: &str, authorization: Option<&str>) -> ChannelRequest {
    let request = ChannelRequest::new(Method::POST, url::Url::parse(url).unwrap());
    match authorization {
        Some(value) => request.with_header("authorization", value),
        None => request,
    }
}

fn make_request() -> ChannelRequest {
    request_to(TEST_ROUTE_URL, None)
}

fn authorized(authorization: &str) -> ChannelRequest {
    request_to(TEST_ROUTE_URL, Some(authorization))
}

fn basic(credentials: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(credentials.as_bytes())
    )
}

fn ops_credentials() -> HttpBasicCredentials {
    HttpBasicCredentials {
        username: "ops".into(),
        password: "top-secret".into(),
    }
}

/// Joins every `www-authenticate` header the way a fetch `Headers.get` does.
fn www_authenticate(response: &ChannelResponse) -> Option<String> {
    let values: Vec<&str> = response
        .headers
        .get_all("www-authenticate")
        .iter()
        .map(|value| value.to_str().unwrap())
        .collect();
    (!values.is_empty()).then(|| values.join(", "))
}

async fn expect_response(request: &ChannelRequest, auth: &[AuthFn]) -> ChannelResponse {
    match route_auth(request, auth).await.unwrap() {
        Outcome::Response(response) => response,
        Outcome::Value(value) => panic!("expected a response, got {value:?}"),
    }
}

async fn expect_principal(request: &ChannelRequest, auth: &[AuthFn]) -> SessionAuthContext {
    match route_auth(request, auth).await.unwrap() {
        Outcome::Value(value) => value,
        Outcome::Response(response) => panic!("expected a principal, got {}", response.status),
    }
}

fn returning(value: Option<SessionAuthContext>) -> AuthFn {
    AuthFn::new(move |_| {
        let value = value.clone();
        async move { Ok(value) }
    })
}

fn sample_context() -> SessionAuthContext {
    SessionAuthContext {
        attributes: AuthAttributes::new(),
        authenticator: "test".into(),
        issuer: None,
        principal_id: "user-1".into(),
        principal_type: "user".into(),
        subject: None,
    }
}

// ---------------------------------------------------------------------------------------------
// Process environment
// ---------------------------------------------------------------------------------------------

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const ENV_VARS: [&str; 7] = [
    "EVE_DEV",
    "ADAM_DEV",
    "VERCEL",
    "VERCEL_ENV",
    "ADAM_ENV",
    "VERCEL_PROJECT_ID",
    "VERCEL_TARGET_ENV",
];

/// Clears every deployment variable the auth surface reads, applies `vars`, and restores the
/// original values on drop (eve's `vi.stubEnv` / `vi.unstubAllEnvs`).
struct EnvGuard {
    saved: Vec<(&'static str, Option<String>)>,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

async fn stub_env(vars: &[(&'static str, &str)]) -> EnvGuard {
    let lock = ENV_LOCK.lock().await;
    let saved = ENV_VARS
        .iter()
        .map(|name| (*name, std::env::var(name).ok()))
        .collect();
    for name in ENV_VARS {
        // SAFETY: every test that reads or writes these variables holds `ENV_LOCK`.
        unsafe { std::env::remove_var(name) };
    }
    for (name, value) in vars {
        // SAFETY: as above.
        unsafe { std::env::set_var(name, value) };
    }
    EnvGuard { saved, _lock: lock }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (name, value) in &self.saved {
            // SAFETY: the guard still holds `ENV_LOCK`.
            unsafe {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Mocked Vercel OIDC issuer
// ---------------------------------------------------------------------------------------------

struct MockedVercelIssuer {
    issuer: String,
    audience: String,
    key_id: String,
    encoding_key: jsonwebtoken::EncodingKey,
}

static ISSUER_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A fresh ES256 key published at a unique issuer's discovery + JWKS URLs.
fn install_mocked_vercel_issuer(slug: &str, global: bool) -> MockedVercelIssuer {
    let team_slug = format!("{slug}-{}", ISSUER_COUNTER.fetch_add(1, Ordering::Relaxed));
    let issuer = if global {
        "https://oidc.vercel.com".to_string()
    } else {
        format!("https://oidc.vercel.com/{team_slug}")
    };
    let key_id = format!("test-key-{team_slug}");
    let signing = p256::ecdsa::SigningKey::generate();
    let point = signing.verifying_key().to_sec1_point(false);
    let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let keys: JwkSet = serde_json::from_value(json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "x": b64(point.x().unwrap()),
            "y": b64(point.y().unwrap()),
            "kid": key_id,
            "use": "sig",
        }]
    }))
    .unwrap();
    crate::oidc::seed_oidc_issuer_for_tests(
        &format!("{issuer}/.well-known/openid-configuration"),
        &format!("{issuer}/.well-known/jwks.json"),
        keys,
    );
    let der = signing.to_pkcs8_der().unwrap();
    MockedVercelIssuer {
        audience: format!("https://vercel.com/{team_slug}"),
        issuer,
        key_id,
        encoding_key: jsonwebtoken::EncodingKey::from_ec_der(der.as_bytes()),
    }
}

impl MockedVercelIssuer {
    fn sign_token(&self, claims: serde_json::Value) -> String {
        self.sign_token_for(claims, &self.audience.clone())
    }

    fn sign_token_for(&self, claims: serde_json::Value, audience: &str) -> String {
        let mut payload = claims.as_object().cloned().unwrap_or_default();
        payload
            .entry("sub")
            .or_insert_with(|| json!("owner:acme:project:test:environment:production"));
        payload.insert("aud".into(), json!(audience));
        payload.insert("iss".into(), json!(self.issuer));
        payload.insert("iat".into(), json!(now()));
        payload.insert("exp".into(), json!(now() + 300));
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some(self.key_id.clone());
        jsonwebtoken::encode(&header, &payload, &self.encoding_key).unwrap()
    }
}

fn session_auth(result: VerifyResult) -> SessionAuthContext {
    result
        .into_session_auth()
        .expect("expected the token to verify")
}

// ---------------------------------------------------------------------------------------------
// verifyHttpBasic
// ---------------------------------------------------------------------------------------------

#[test]
fn returns_ok_with_the_authenticated_principal_when_credentials_match() {
    let auth = session_auth(verify_http_basic(
        Some(&basic("ops:top-secret")),
        &ops_credentials(),
    ));
    assert_eq!(auth.authenticator, "http-basic");
    assert_eq!(auth.principal_id, "ops");
    assert_eq!(auth.principal_type, "user");
}

#[test]
fn rejects_mismatched_credentials() {
    assert!(!verify_http_basic(Some(&basic("ops:wrong")), &ops_credentials()).ok());
}

#[test]
fn normalizes_credentials_to_nfc_before_comparison() {
    let result = verify_http_basic(
        Some(&basic("caf\u{00e9}:s\u{00e9}cret")),
        &HttpBasicCredentials {
            username: "cafe\u{0301}".into(),
            password: "se\u{0301}cret".into(),
        },
    );
    assert!(result.ok());
}

#[test]
fn rejects_requests_with_no_authorization_header() {
    assert!(!verify_http_basic(None, &ops_credentials()).ok());
}

#[test]
fn rejects_requests_with_a_non_basic_scheme() {
    assert!(!verify_http_basic(Some("Bearer some.jwt.token"), &ops_credentials()).ok());
}

// ---------------------------------------------------------------------------------------------
// verifyJwtHmac / verifyJwtEcdsa
// ---------------------------------------------------------------------------------------------

const HMAC_SECRET: &str = "shared-secret";

fn hmac_token(subject: &str) -> String {
    sign_hs256(
        HMAC_SECRET,
        &json!({
            "aud": "weather-agent",
            "exp": now() + 300,
            "iat": now(),
            "iss": "https://internal.example",
            "sub": subject,
        }),
    )
}

fn hmac_config(secret: &str, subjects: Option<Vec<String>>) -> VerifyJwtHmacConfig {
    VerifyJwtHmacConfig {
        algorithm: HmacAlgorithm::HS256,
        audiences: vec!["weather-agent".into()],
        issuer: "https://internal.example".into(),
        secret: secret.into(),
        clock_skew_seconds: None,
        subjects,
        claims: None,
    }
}

#[test]
fn verifies_a_valid_hmac_jwt_and_returns_the_authenticated_principal() {
    let auth = session_auth(verify_jwt_hmac(
        Some(&hmac_token("worker:cron")),
        &hmac_config(HMAC_SECRET, Some(vec!["worker:*".into()])),
    ));
    assert_eq!(auth.authenticator, "jwt-hmac");
    assert_eq!(auth.subject.as_deref(), Some("worker:cron"));
}

#[test]
fn rejects_when_the_subject_matcher_is_not_satisfied() {
    let result = verify_jwt_hmac(
        Some(&hmac_token("intern:cron")),
        &hmac_config(HMAC_SECRET, Some(vec!["worker:*".into()])),
    );
    assert!(!result.ok());
}

#[test]
fn rejects_when_the_secret_is_wrong() {
    let result = verify_jwt_hmac(
        Some(&hmac_token("worker:cron")),
        &hmac_config("wrong-secret", None),
    );
    assert!(!result.ok());
}

#[test]
fn rejects_null_or_empty_tokens_without_throwing() {
    assert_eq!(
        verify_jwt_hmac(None, &hmac_config(HMAC_SECRET, None)),
        VerifyResult::Failed
    );
    assert_eq!(
        verify_jwt_hmac(Some(""), &hmac_config(HMAC_SECRET, None)),
        VerifyResult::Failed
    );
}

#[test]
fn verifies_a_valid_ecdsa_jwt_and_returns_the_authenticated_principal() {
    let signing = p256::ecdsa::SigningKey::generate();
    let public_key = signing
        .verifying_key()
        .to_public_key_pem(p256::pkcs8::LineEnding::LF)
        .unwrap();
    let der = signing.to_pkcs8_der().unwrap();
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256),
        &json!({
            "aud": "weather-agent",
            "exp": now() + 300,
            "iat": now(),
            "iss": "https://partner.example",
            "sub": "partner-sync",
        }),
        &jsonwebtoken::EncodingKey::from_ec_der(der.as_bytes()),
    )
    .unwrap();
    let auth = session_auth(verify_jwt_ecdsa(
        Some(&token),
        &VerifyJwtEcdsaConfig {
            algorithm: EcdsaAlgorithm::ES256,
            audiences: vec!["weather-agent".into()],
            issuer: "https://partner.example".into(),
            public_key,
            clock_skew_seconds: None,
            subjects: Some(vec!["partner-sync".into()]),
            claims: None,
        },
    ));
    assert_eq!(auth.authenticator, "jwt-ecdsa");
    assert_eq!(auth.subject.as_deref(), Some("partner-sync"));
}

// ---------------------------------------------------------------------------------------------
// extractBearerToken, IP allow list
// ---------------------------------------------------------------------------------------------

#[test]
fn extracts_the_value_after_the_bearer_scheme() {
    assert_eq!(
        extract_bearer_token(Some("Bearer abc.def.ghi")).as_deref(),
        Some("abc.def.ghi")
    );
}

#[test]
fn is_case_insensitive_on_the_scheme() {
    assert_eq!(
        extract_bearer_token(Some("bearer abc.def.ghi")).as_deref(),
        Some("abc.def.ghi")
    );
}

#[test]
fn trims_surrounding_whitespace_from_the_token() {
    assert_eq!(
        extract_bearer_token(Some("Bearer    abc.def.ghi   ")).as_deref(),
        Some("abc.def.ghi")
    );
}

#[test]
fn returns_null_for_missing_or_non_bearer_headers() {
    assert_eq!(extract_bearer_token(None), None);
    assert_eq!(extract_bearer_token(Some("Basic abc=")), None);
    assert_eq!(extract_bearer_token(Some("Bearer ")), None);
}

#[test]
fn matches_exact_ips_and_cidr_ranges() {
    let allow_list = create_ip_allow_list(&["127.0.0.1".into(), "10.0.0.0/8".into()]).unwrap();
    assert!(is_ip_allowed(Some("127.0.0.1"), &allow_list));
    assert!(is_ip_allowed(Some("10.1.2.3"), &allow_list));
    assert!(!is_ip_allowed(Some("192.168.1.1"), &allow_list));
}

#[test]
fn returns_false_for_null_inputs() {
    let allow_list = create_ip_allow_list(&["127.0.0.1".into()]).unwrap();
    assert!(!is_ip_allowed(None, &allow_list));
}

// ---------------------------------------------------------------------------------------------
// createUnauthorizedResponse, auth errors
// ---------------------------------------------------------------------------------------------

#[test]
fn emits_a_default_401_with_no_challenges() {
    let response = create_unauthorized_response(UnauthorizedResponseOptions::default());
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(response.header("cache-control"), Some("no-store"));
    assert_eq!(www_authenticate(&response), None);
    let body = response.body_json::<JsonValue>().unwrap();
    assert_eq!(body["code"], "unauthorized");
    assert_eq!(body["ok"], false);
}

#[test]
fn emits_a_403_when_status_is_overridden() {
    let response = create_unauthorized_response(UnauthorizedResponseOptions {
        status: Some(403),
        message: Some("Nope.".into()),
        ..Default::default()
    });
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({ "code": "forbidden", "error": "Nope.", "ok": false })
    );
}

#[test]
fn renders_every_supplied_challenge_into_a_www_authenticate_header() {
    let response = create_unauthorized_response(UnauthorizedResponseOptions {
        challenges: vec![
            UnauthorizedChallenge::basic(vec![("realm".into(), "weather".into())]),
            UnauthorizedChallenge {
                scheme: ChallengeScheme::Bearer,
                parameters: vec![("error".into(), "need \\\"token\"".into())],
            },
        ],
        ..Default::default()
    });
    let header = www_authenticate(&response).unwrap();
    assert!(header.contains("Basic realm=\"weather\""), "{header}");
    assert!(
        header.contains("Bearer error=\"need \\\\\\\"token\\\"\""),
        "{header}"
    );
}

#[test]
fn carries_a_structured_401_auth_response() {
    let error = AuthError::unauthenticated(AuthErrorOptions {
        message: Some("Sign in.".into()),
        ..Default::default()
    });
    assert_eq!(error.to_string(), "Sign in.");
    let response = error.response().unwrap();
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({ "code": "unauthorized", "error": "Sign in.", "ok": false })
    );
}

#[test]
fn carries_a_structured_403_auth_response() {
    let error = AuthError::forbidden(AuthErrorOptions {
        message: Some("Nope.".into()),
        ..Default::default()
    });
    assert_eq!(error.to_string(), "Nope.");
    let response = error.response().unwrap();
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({ "code": "forbidden", "error": "Nope.", "ok": false })
    );
}

// ---------------------------------------------------------------------------------------------
// none, localDev
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn returns_an_auth_fn_that_produces_a_synthetic_anonymous_principal() {
    let auth = none().call(make_request()).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(auth).unwrap(),
        json!({
            "attributes": {},
            "authenticator": "none",
            "principalId": "anonymous",
            "principalType": "anonymous",
        })
    );
}

#[tokio::test]
async fn terminates_a_route_auth_walk_so_it_accepts_anonymously() {
    let auth = expect_principal(&make_request(), &[none()]).await;
    assert_eq!(auth.authenticator, "none");
    assert_eq!(auth.principal_type, "anonymous");
}

async fn local_dev_for(url: &str) -> Option<SessionAuthContext> {
    local_dev().call(request_to(url, None)).await.unwrap()
}

#[tokio::test]
async fn authenticates_when_the_process_is_an_eve_dev_server() {
    let _env = stub_env(&[("EVE_DEV", "1"), ("VERCEL", ""), ("VERCEL_ENV", "")]).await;
    let auth = local_dev_for("http://localhost:3000/eve/v1/info")
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(auth).unwrap(),
        json!({
            "attributes": {},
            "authenticator": "local-dev",
            "principalId": "local-dev",
            "principalType": "local-dev",
        })
    );
}

#[tokio::test]
async fn authenticates_when_the_process_is_a_vercel_dev_server() {
    let _env = stub_env(&[
        ("EVE_DEV", ""),
        ("VERCEL", "1"),
        ("VERCEL_ENV", "development"),
    ])
    .await;
    let auth = local_dev_for("http://localhost:3000/").await.unwrap();
    assert_eq!(auth.principal_type, "local-dev");
}

#[tokio::test]
async fn rejects_cross_site_browser_and_rebound_host_requests_in_development() {
    let _env = stub_env(&[("EVE_DEV", "1"), ("VERCEL", ""), ("VERCEL_ENV", "")]).await;
    for url in [
        "http://rebound.attacker.test:3000/eve/v1/info",
        "http://localhost.attacker.test:3000/eve/v1/info",
        "http://0.0.0.0:3000/eve/v1/info",
    ] {
        assert_eq!(local_dev_for(url).await, None, "{url}");
    }
    for origin in [
        "https://attacker.test",
        "null",
        "not a URL",
        "http://localhost.attacker.test",
        "file://localhost",
    ] {
        let request =
            request_to("http://localhost:3000/eve/v1/info", None).with_header("origin", origin);
        assert_eq!(local_dev().call(request).await.unwrap(), None, "{origin}");
    }
    // Forwarded headers must not hide the browser's rebound Host.
    let request = request_to("http://localhost:3000/eve/v1/info", None)
        .with_header("host", "rebound.attacker.test:3000")
        .with_header("x-forwarded-host", "localhost:3000");
    assert_eq!(local_dev().call(request).await.unwrap(), None);
    let mut duplicate_origin = request_to("http://localhost:3000/eve/v1/info", None)
        .with_header("origin", "http://localhost:4000");
    duplicate_origin.headers.append(
        "origin",
        http::HeaderValue::from_static("https://attacker.test"),
    );
    assert_eq!(local_dev().call(duplicate_origin).await.unwrap(), None);
}

#[tokio::test]
async fn accepts_loopback_browser_frontends_on_other_hosts_and_ports() {
    let _env = stub_env(&[("EVE_DEV", "1"), ("VERCEL", ""), ("VERCEL_ENV", "")]).await;
    for (url, origin, host) in [
        (
            "http://localhost:3000/",
            "http://app.localhost:4000",
            "localhost:3000",
        ),
        (
            "http://127.5.5.5:3000/",
            "https://127.0.0.1:4000",
            "127.5.5.5:3000",
        ),
        (
            "http://[::1]:3000/",
            "http://[::ffff:7f00:1]:4000",
            "[::1]:3000",
        ),
    ] {
        let request = request_to(url, None)
            .with_header("origin", origin)
            .with_header("host", host);
        assert!(
            local_dev().call(request).await.unwrap().is_some(),
            "{url} {origin}"
        );
    }
}

#[tokio::test]
async fn denies_verified_remote_peers_and_ignores_forged_address_metadata() {
    use adam_protocol::dev_client_address::sign_client_address;

    let _env = stub_env(&[
        ("EVE_DEV", "1"),
        ("VERCEL", ""),
        ("VERCEL_ENV", ""),
        (DEVELOPMENT_WORKFLOW_SECRET_ENV, "transport-secret"),
    ])
    .await;
    let request = |address: &str, signature: &str| {
        request_to("http://localhost:3000/", None)
            .with_header(DEVELOPMENT_CLIENT_ADDRESS_HEADER, address)
            .with_header(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER, signature)
    };
    for remote in [
        "203.0.113.7",
        "192.0.2.8",
        "::ffff:c000:208",
        "rebound.attacker.test",
    ] {
        let signature = sign_client_address(remote, "transport-secret");
        assert_eq!(
            local_dev().call(request(remote, &signature)).await.unwrap(),
            None,
            "{remote}"
        );
    }
    let signature = sign_client_address("127.0.0.1", "transport-secret");
    assert!(
        local_dev()
            .call(request("127.0.0.1", &signature))
            .await
            .unwrap()
            .is_some()
    );
    for (address, signature) in [
        ("203.0.113.7", "forged"),
        ("203.0.113.7", signature.as_str()),
    ] {
        assert!(
            local_dev()
                .call(request(address, signature))
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn rejects_a_host_localhost_request_on_a_production_deployment() {
    let _env = stub_env(&[("EVE_DEV", ""), ("VERCEL", ""), ("VERCEL_ENV", "")]).await;
    for url in [
        "http://localhost:3000/eve/v1/info",
        "http://127.0.0.1:3000/",
        "http://[::1]:3000/",
        "http://agent.localhost:3000/",
    ] {
        assert_eq!(local_dev_for(url).await, None, "{url}");
    }
}

#[tokio::test]
async fn rejects_public_and_preview_requests_when_no_dev_flag_is_set() {
    let _env = stub_env(&[
        ("EVE_DEV", ""),
        ("VERCEL", "1"),
        ("VERCEL_ENV", "production"),
    ])
    .await;
    assert_eq!(local_dev_for("https://example.com/eve/v1/info").await, None);
    // SAFETY: `_env` holds `ENV_LOCK`.
    unsafe { std::env::set_var("VERCEL_ENV", "preview") };
    assert_eq!(local_dev_for("https://myapp.fly.dev/").await, None);
}

// ---------------------------------------------------------------------------------------------
// routeAuth
// ---------------------------------------------------------------------------------------------

fn recording(
    calls: &Arc<parking_lot::Mutex<Vec<&'static str>>>,
    name: &'static str,
    value: Option<SessionAuthContext>,
) -> AuthFn {
    let calls = calls.clone();
    AuthFn::new(move |_| {
        calls.lock().push(name);
        let value = value.clone();
        async move { Ok(value) }
    })
}

#[tokio::test]
async fn accepts_on_the_first_auth_fn_that_returns_a_session_auth_context() {
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let result = expect_principal(
        &make_request(),
        &[
            recording(&calls, "accept", Some(sample_context())),
            recording(&calls, "never", None),
        ],
    )
    .await;
    assert_eq!(result, sample_context());
    assert_eq!(*calls.lock(), vec!["accept"]);
}

#[tokio::test]
async fn skips_entries_that_return_null_or_undefined_and_tries_the_next() {
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let result = expect_principal(
        &make_request(),
        &[
            recording(&calls, "a", None),
            recording(&calls, "b", None),
            recording(&calls, "c", Some(sample_context())),
        ],
    )
    .await;
    assert_eq!(result, sample_context());
    assert_eq!(*calls.lock(), vec!["a", "b", "c"]);
}

#[tokio::test]
async fn returns_a_forbidden_error_response_immediately_and_stops_the_walk() {
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let forbidden = AuthFn::new(|_| async {
        Err(AuthError::forbidden(AuthErrorOptions {
            message: Some("custom auth rejection".into()),
            ..Default::default()
        }))
    });
    let response = expect_response(
        &make_request(),
        &[
            forbidden,
            recording(&calls, "never", Some(sample_context())),
        ],
    )
    .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({ "code": "forbidden", "error": "custom auth rejection", "ok": false })
    );
    assert!(calls.lock().is_empty());
}

#[tokio::test]
async fn propagates_untagged_auth_fn_errors_through_the_channel_failure_path() {
    let failing = AuthFn::new(|_| async { Err(AuthError::Other("auth lookup failed".into())) });
    let Err(error) = route_auth(&make_request(), &[failing]).await else {
        panic!("expected the error to propagate");
    };
    assert_eq!(error.to_string(), "auth lookup failed");
}

#[tokio::test]
async fn returns_a_401_response_when_the_walk_exhausts_with_no_winner() {
    let response = expect_response(&make_request(), &[returning(None), returning(None)]).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(www_authenticate(&response).as_deref(), Some("Bearer"));
}

#[tokio::test]
async fn returns_a_401_response_for_the_empty_array_case() {
    let response = expect_response(&make_request(), &[]).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn accepts_a_single_auth_fn_not_in_an_array_for_ergonomic_single_policy_routes() {
    let result = expect_principal(&make_request(), &[returning(Some(sample_context()))]).await;
    assert_eq!(result, sample_context());
}

#[tokio::test]
async fn awaits_async_auth_fn_entries() {
    let async_accept = AuthFn::new(|_| async {
        tokio::task::yield_now().await;
        Ok(Some(sample_context()))
    });
    assert_eq!(
        expect_principal(&make_request(), &[async_accept]).await,
        sample_context()
    );
}

#[tokio::test]
async fn advertises_a_basic_challenge_when_the_route_is_protected_only_by_http_basic() {
    let response = expect_response(
        &make_request(),
        &[http_basic(
            ops_credentials(),
            HttpBasicAuthOptions::default(),
        )],
    )
    .await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        www_authenticate(&response).as_deref(),
        Some("Basic realm=\"eve\", charset=\"UTF-8\"")
    );
}

#[tokio::test]
async fn renders_the_realm_before_charset_in_the_basic_challenge() {
    let response = expect_response(
        &make_request(),
        &[http_basic(
            ops_credentials(),
            HttpBasicAuthOptions {
                realm: Some("agent".into()),
            },
        )],
    )
    .await;
    assert_eq!(
        www_authenticate(&response).as_deref(),
        Some("Basic realm=\"agent\", charset=\"UTF-8\"")
    );
}

#[tokio::test]
async fn preserves_an_explicitly_empty_basic_realm() {
    let response = expect_response(
        &make_request(),
        &[http_basic(
            ops_credentials(),
            HttpBasicAuthOptions {
                realm: Some(String::new()),
            },
        )],
    )
    .await;
    assert_eq!(
        www_authenticate(&response).as_deref(),
        Some("Basic realm=\"\", charset=\"UTF-8\"")
    );
}

#[tokio::test]
async fn advertises_bearer_for_a_lone_jwt_hmac_strategy() {
    let response =
        expect_response(&make_request(), &[jwt_hmac(hmac_config(HMAC_SECRET, None))]).await;
    assert_eq!(www_authenticate(&response).as_deref(), Some("Bearer"));
}

#[tokio::test]
async fn marks_a_supplied_bearer_token_as_invalid_after_all_bearer_strategies_decline_it() {
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let response = expect_response(
        &authorized("Bearer expired-or-malformed"),
        &[
            with_auth_challenges(
                recording(&calls, "first", None),
                vec![UnauthorizedChallenge::bearer()],
            ),
            with_auth_challenges(
                recording(&calls, "second", None),
                vec![UnauthorizedChallenge::bearer()],
            ),
        ],
    )
    .await;
    assert_eq!(*calls.lock(), vec!["first", "second"]);
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        www_authenticate(&response).as_deref(),
        Some("Bearer error=\"invalid_token\"")
    );
}

#[tokio::test]
async fn keeps_a_missing_bearer_credential_as_a_bare_challenge() {
    let response = expect_response(
        &make_request(),
        &[with_auth_challenges(
            returning(None),
            vec![UnauthorizedChallenge::bearer()],
        )],
    )
    .await;
    assert_eq!(www_authenticate(&response).as_deref(), Some("Bearer"));
}

#[tokio::test]
async fn does_not_label_a_rejected_basic_credential_as_an_invalid_bearer_token() {
    let response = expect_response(
        &authorized(&basic("ops:wrong")),
        &[
            http_basic(ops_credentials(), HttpBasicAuthOptions::default()),
            with_auth_challenges(returning(None), vec![UnauthorizedChallenge::bearer()]),
        ],
    )
    .await;
    let challenge = www_authenticate(&response).unwrap();
    assert!(challenge.contains("Basic realm=\"eve\""), "{challenge}");
    assert!(challenge.contains("Bearer"), "{challenge}");
    assert!(!challenge.contains("invalid_token"), "{challenge}");
}

#[tokio::test]
async fn advertises_both_basic_and_bearer_for_a_mixed_http_basic_jwt_hmac_route() {
    let response = expect_response(
        &make_request(),
        &[
            http_basic(ops_credentials(), HttpBasicAuthOptions::default()),
            jwt_hmac(hmac_config(HMAC_SECRET, None)),
        ],
    )
    .await;
    let header = www_authenticate(&response).unwrap();
    assert!(
        header.contains("Basic realm=\"eve\", charset=\"UTF-8\""),
        "{header}"
    );
    assert!(header.contains("Bearer"), "{header}");
}

#[tokio::test]
async fn dedupes_repeated_bearer_challenges_from_multiple_bearer_strategies() {
    let response = expect_response(
        &make_request(),
        &[
            vercel_oidc(VerifyVercelOidcOptions::default()),
            jwt_hmac(hmac_config(HMAC_SECRET, None)),
        ],
    )
    .await;
    assert_eq!(www_authenticate(&response).as_deref(), Some("Bearer"));
}

#[tokio::test]
async fn does_not_emit_www_authenticate_on_a_successful_authentication() {
    let auth = expect_principal(
        &make_request(),
        &[
            http_basic(ops_credentials(), HttpBasicAuthOptions::default()),
            none(),
        ],
    )
    .await;
    assert_eq!(auth.principal_type, "anonymous");
}

#[tokio::test]
async fn gives_precedence_to_a_thrown_unauthenticated_error_over_collected_challenges() {
    let rejecting = AuthFn::new(|_| async {
        Err(AuthError::unauthenticated(AuthErrorOptions {
            message: Some("custom rejection".into()),
            ..Default::default()
        }))
    });
    let response = expect_response(
        &make_request(),
        &[
            rejecting,
            http_basic(ops_credentials(), HttpBasicAuthOptions::default()),
        ],
    )
    .await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(www_authenticate(&response), None);
    assert_eq!(
        response.body_json::<JsonValue>().unwrap()["error"],
        "custom rejection"
    );
}

#[tokio::test]
async fn falls_back_to_bearer_when_no_configured_strategy_declares_a_challenge() {
    let response = expect_response(&make_request(), &[returning(None), returning(None)]).await;
    assert_eq!(www_authenticate(&response).as_deref(), Some("Bearer"));
}

#[tokio::test]
async fn advertises_a_challenge_declared_on_a_custom_auth_fn_via_with_auth_challenges() {
    let custom = with_auth_challenges(
        returning(None),
        vec![UnauthorizedChallenge::basic(vec![(
            "realm".into(),
            "x".into(),
        )])],
    );
    let response = expect_response(&make_request(), &[custom]).await;
    assert_eq!(
        www_authenticate(&response).as_deref(),
        Some("Basic realm=\"x\"")
    );
}

// ---------------------------------------------------------------------------------------------
// placeholderAuth
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn skips_the_auth_walk_outside_production() {
    let _env = stub_env(&[("VERCEL_ENV", "preview")]).await;
    assert_eq!(placeholder_auth().call(make_request()).await.unwrap(), None);
}

#[tokio::test]
async fn throws_a_structured_auth_rejection_in_production() {
    let _env = stub_env(&[("VERCEL_ENV", "production")]).await;
    assert!(matches!(
        placeholder_auth().call(make_request()).await,
        Err(AuthError::Unauthenticated(_))
    ));
}

#[tokio::test]
async fn routes_the_production_placeholder_as_a_structured_401() {
    let _env = stub_env(&[("VERCEL_ENV", "production")]).await;
    let response = expect_response(&make_request(), &[placeholder_auth()]).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(response.header("cache-control"), Some("no-store"));
    // adam's scaffold names `placeholder_auth()` in `agent/channels/eve.rs`.
    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({
            "code": "eve_production_auth_not_configured",
            "error": "Production auth is not configured. Replace placeholder_auth() in agent/channels/eve.rs with your app's auth provider.",
            "ok": false,
        })
    );
}

// ---------------------------------------------------------------------------------------------
// verifyVercelOidc
// ---------------------------------------------------------------------------------------------

fn default_vercel() -> VerifyVercelOidcOptions {
    VerifyVercelOidcOptions::default()
}

/// A token signed by an unpublished key whose `iss` is an attacker-controlled host.
fn foreign_issuer_token() -> String {
    let issuer = install_mocked_vercel_issuer("unpublished", false);
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = None;
    jsonwebtoken::encode(
        &header,
        &json!({
            "aud": "https://vercel.com/acme",
            "exp": now() + 300,
            "iat": now(),
            "iss": "https://attacker.example/oidc",
            "sub": "acme",
        }),
        &issuer.encoding_key,
    )
    .unwrap()
}

#[tokio::test]
async fn rejects_null_and_empty_tokens_without_throwing() {
    assert_eq!(
        verify_vercel_oidc(None, &default_vercel()).await,
        VerifyResult::Failed
    );
    assert_eq!(
        verify_vercel_oidc(Some(""), &default_vercel()).await,
        VerifyResult::Failed
    );
}

#[tokio::test]
async fn rejects_tokens_that_fail_to_decode() {
    assert_eq!(
        verify_vercel_oidc(Some("not.a.real.jwt"), &default_vercel()).await,
        VerifyResult::Failed
    );
}

#[tokio::test]
async fn rejects_tokens_whose_issuer_is_not_on_the_vercel_oidc_prefix() {
    assert_eq!(
        verify_vercel_oidc(Some(&foreign_issuer_token()), &default_vercel()).await,
        VerifyResult::Failed
    );
}

#[tokio::test]
async fn rejects_tokens_with_no_audience_claim() {
    let issuer = install_mocked_vercel_issuer("no-audience", false);
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some(issuer.key_id.clone());
    let token = jsonwebtoken::encode(
        &header,
        &json!({ "exp": now() + 300, "iat": now(), "iss": issuer.issuer, "sub": "acme" }),
        &issuer.encoding_key,
    )
    .unwrap();
    assert_eq!(
        verify_vercel_oidc(Some(&token), &default_vercel()).await,
        VerifyResult::Failed
    );
}

#[tokio::test]
async fn authenticates_a_vercel_issued_token_whose_project_id_matches_vercel_project_id() {
    let _env = stub_env(&[
        ("VERCEL_PROJECT_ID", "prj_current"),
        ("VERCEL_TARGET_ENV", "production"),
    ])
    .await;
    let issuer = install_mocked_vercel_issuer("default-accept-current", false);
    let token = issuer.sign_token(json!({
        "environment": "production",
        "owner": "acme",
        "owner_id": "team_acme",
        "project": "weather-agent",
        "project_id": "prj_current",
        "sub": "owner:acme:project:weather-agent:environment:production",
    }));
    let auth = session_auth(verify_vercel_oidc(Some(&token), &default_vercel()).await);
    assert_eq!(auth.authenticator, "oidc");
    assert_eq!(auth.issuer.as_deref(), Some(issuer.issuer.as_str()));
    assert_eq!(auth.principal_type, "runtime");
    assert_eq!(
        auth.subject.as_deref(),
        Some("owner:acme:project:weather-agent:environment:production")
    );
}

#[tokio::test]
async fn authenticates_a_current_project_token_from_the_global_vercel_issuer() {
    let _env = stub_env(&[]).await;
    let issuer = install_mocked_vercel_issuer("global-issuer", true);
    let token = issuer.sign_token(json!({ "project_id": "prj_current" }));
    let result = verify_vercel_oidc(
        Some(&token),
        &VerifyVercelOidcOptions {
            current_vercel_project: Some(CurrentVercelProject {
                environment: None,
                project_id: "prj_current".into(),
            }),
            subjects: None,
        },
    )
    .await;
    assert!(result.ok());
}

#[tokio::test]
async fn authenticates_a_development_vercel_user_token_as_a_user_principal() {
    let _env = stub_env(&[
        ("VERCEL_PROJECT_ID", "prj_current"),
        ("VERCEL_TARGET_ENV", "development"),
    ])
    .await;
    let issuer = install_mocked_vercel_issuer("development-user-accept", false);
    let token = issuer.sign_token(json!({
        "environment": "development",
        "owner": "acme",
        "owner_id": "team_acme",
        "project": "weather-agent",
        "project_id": "prj_current",
        "sub": "owner:acme:project:weather-agent:environment:development",
        "user_id": "user_ada",
    }));
    let auth = session_auth(verify_vercel_oidc(Some(&token), &default_vercel()).await);
    assert_eq!(auth.authenticator, "oidc");
    assert_eq!(auth.principal_type, "user");
    assert_eq!(auth.subject.as_deref(), Some("user_ada"));
}

#[tokio::test]
async fn uses_an_explicit_current_project_binding_for_a_development_user_token() {
    let _env = stub_env(&[
        ("VERCEL_PROJECT_ID", ""),
        ("VERCEL_TARGET_ENV", ""),
        ("VERCEL_ENV", ""),
    ])
    .await;
    let issuer = install_mocked_vercel_issuer("development-user-explicit-project", false);
    let token = issuer.sign_token(json!({
        "environment": "development",
        "project_id": "prj_current",
        "sub": "owner:acme:project:weather-agent:environment:development",
        "user_id": "user_ada",
    }));
    let auth = session_auth(
        verify_vercel_oidc(
            Some(&token),
            &VerifyVercelOidcOptions {
                current_vercel_project: Some(CurrentVercelProject {
                    environment: Some("development".into()),
                    project_id: "prj_current".into(),
                }),
                subjects: None,
            },
        )
        .await,
    );
    assert_eq!(auth.principal_type, "user");
    assert_eq!(auth.subject.as_deref(), Some("user_ada"));
}

async fn development_user_token_on(target_env: &'static str, slug: &str) -> SessionAuthContext {
    let _env = stub_env(&[
        ("VERCEL_PROJECT_ID", "prj_current"),
        ("VERCEL_TARGET_ENV", target_env),
    ])
    .await;
    let issuer = install_mocked_vercel_issuer(slug, false);
    let token = issuer.sign_token(json!({
        "environment": "development",
        "project_id": "prj_current",
        "sub": "owner:acme:project:weather-agent:environment:development",
        "user_id": "user_ada",
    }));
    session_auth(verify_vercel_oidc(Some(&token), &default_vercel()).await)
}

#[tokio::test]
async fn authenticates_a_development_user_token_as_a_service_principal_on_preview() {
    let auth = development_user_token_on("preview", "development-user-preview-service").await;
    assert_eq!(auth.principal_type, "service");
    assert_eq!(
        auth.subject.as_deref(),
        Some("owner:acme:project:weather-agent:environment:development")
    );
}

#[tokio::test]
async fn authenticates_a_development_user_token_as_a_service_principal_on_production() {
    let auth = development_user_token_on("production", "development-user-production-reject").await;
    assert_eq!(auth.principal_type, "service");
    assert_eq!(
        auth.subject.as_deref(),
        Some("owner:acme:project:weather-agent:environment:development")
    );
}

/// Verifies `claims` against a fresh issuer with the given deployment variables.
async fn verify_with_env(
    vars: &[(&'static str, &str)],
    slug: &str,
    claims: serde_json::Value,
) -> VerifyResult {
    let _env = stub_env(vars).await;
    let issuer = install_mocked_vercel_issuer(slug, false);
    let token = issuer.sign_token(claims);
    verify_vercel_oidc(Some(&token), &default_vercel()).await
}

const CURRENT_PRODUCTION: [(&str, &str); 2] = [
    ("VERCEL_PROJECT_ID", "prj_current"),
    ("VERCEL_TARGET_ENV", "production"),
];

#[tokio::test]
async fn rejects_a_user_id_claim_outside_development() {
    let result = verify_with_env(
        &[
            ("VERCEL_PROJECT_ID", "prj_current"),
            ("VERCEL_TARGET_ENV", "preview"),
        ],
        "non-development-user-id",
        json!({
            "environment": "preview",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:preview",
            "user_id": "user_ada",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_issued_token_whose_project_id_does_not_match_vercel_project_id() {
    let result = verify_with_env(
        &CURRENT_PRODUCTION,
        "default-reject-other-project",
        json!({
            "environment": "production",
            "owner": "stranger",
            "owner_id": "team_stranger",
            "project": "stranger-agent",
            "project_id": "prj_other",
            "sub": "owner:stranger:project:stranger-agent:environment:production",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_issued_token_that_omits_the_project_id_claim() {
    let result = verify_with_env(
        &CURRENT_PRODUCTION,
        "default-reject-missing-project",
        json!({
            "environment": "production",
            "owner": "ghost",
            "sub": "owner:ghost:project:ghost-agent:environment:production",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn authenticates_a_vercel_external_subject_token_as_a_user_principal() {
    let result = verify_with_env(
        &[
            ("VERCEL_PROJECT_ID", "prj_current"),
            ("VERCEL_TARGET_ENV", ""),
            ("VERCEL_ENV", "preview"),
        ],
        "external-user-accept",
        json!({
            "connector_id": "connector_should_not_win",
            "email": "ada@example.com",
            "environment": "preview",
            "external_iss": "https://github.com",
            "external_sub": "github|ada",
            "name": "Ada Lovelace",
            "owner": "acme",
            "picture": "https://example.com/ada.png",
            "project": "weather-agent",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:preview",
        }),
    )
    .await;
    let auth = serde_json::to_value(session_auth(result)).unwrap();
    for (key, value) in [
        ("connector_id", "connector_should_not_win"),
        ("email", "ada@example.com"),
        ("external_iss", "https://github.com"),
        ("external_sub", "github|ada"),
        ("name", "Ada Lovelace"),
        ("picture", "https://example.com/ada.png"),
    ] {
        assert_eq!(auth["attributes"][key], value, "attribute {key}");
    }
    assert_eq!(auth["authenticator"], "oidc");
    assert_eq!(auth["issuer"], "https://github.com");
    assert_eq!(auth["principalId"], "https://github.com:github|ada");
    assert_eq!(auth["principalType"], "user");
    assert_eq!(auth["subject"], "github|ada");
}

#[tokio::test]
async fn falls_back_to_connector_id_as_issuer_for_a_vercel_external_subject_token() {
    let result = verify_with_env(
        &CURRENT_PRODUCTION,
        "external-user-connector-issuer",
        json!({
            "connector_id": "connex:github",
            "email": "ada@example.com",
            "environment": "production",
            "external_sub": "github|ada",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:production",
        }),
    )
    .await;
    let auth = session_auth(result);
    assert_eq!(auth.authenticator, "oidc");
    assert_eq!(auth.issuer.as_deref(), Some("connex:github"));
    assert_eq!(auth.principal_id, "connex:github:github|ada");
    assert_eq!(auth.principal_type, "user");
    assert_eq!(auth.subject.as_deref(), Some("github|ada"));
}

#[tokio::test]
async fn falls_back_to_the_vercel_issuer_for_external_subject_tokens_with_no_external_issuer() {
    let _env = stub_env(&CURRENT_PRODUCTION).await;
    let issuer = install_mocked_vercel_issuer("external-user-vercel-issuer", false);
    let token = issuer.sign_token(json!({
        "email": "ada@example.com",
        "environment": "production",
        "external_sub": "github|ada",
        "project_id": "prj_current",
        "sub": "owner:acme:project:weather-agent:environment:production",
    }));
    let auth = session_auth(verify_vercel_oidc(Some(&token), &default_vercel()).await);
    assert_eq!(auth.authenticator, "oidc");
    assert_eq!(auth.issuer.as_deref(), Some(issuer.issuer.as_str()));
    assert_eq!(auth.principal_id, format!("{}:github|ada", issuer.issuer));
    assert_eq!(auth.principal_type, "user");
    assert_eq!(auth.subject.as_deref(), Some("github|ada"));
}

#[tokio::test]
async fn rejects_a_vercel_external_subject_token_whose_project_id_does_not_match() {
    let result = verify_with_env(
        &CURRENT_PRODUCTION,
        "external-user-reject-project",
        json!({
            "email": "ada@example.com",
            "environment": "production",
            "external_sub": "github|ada",
            "project_id": "prj_other",
            "sub": "owner:acme:project:weather-agent:environment:production",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_external_subject_token_whose_environment_does_not_match() {
    let result = verify_with_env(
        &CURRENT_PRODUCTION,
        "external-user-reject-environment",
        json!({
            "email": "ada@example.com",
            "environment": "preview",
            "external_sub": "github|ada",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:preview",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_external_subject_token_when_vercel_project_id_is_unset() {
    let result = verify_with_env(
        &[
            ("VERCEL_PROJECT_ID", ""),
            ("VERCEL_TARGET_ENV", ""),
            ("VERCEL_ENV", "preview"),
        ],
        "external-user-reject-unset-project",
        json!({
            "email": "ada@example.com",
            "environment": "preview",
            "external_iss": "https://github.com",
            "external_sub": "github|ada",
            "owner": "acme",
            "project": "weather-agent",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:preview",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_external_subject_token_when_the_deployment_environment_is_unset() {
    let result = verify_with_env(
        &[
            ("VERCEL_PROJECT_ID", "prj_current"),
            ("VERCEL_TARGET_ENV", ""),
            ("VERCEL_ENV", ""),
        ],
        "external-user-reject-unset-environment",
        json!({
            "email": "ada@example.com",
            "environment": "production",
            "external_iss": "https://github.com",
            "external_sub": "github|ada",
            "owner": "acme",
            "project": "weather-agent",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:production",
        }),
    )
    .await;
    assert_eq!(result, VerifyResult::Failed);
}

#[tokio::test]
async fn rejects_a_vercel_issued_token_whose_audience_is_a_foreign_federation_target() {
    let _env = stub_env(&CURRENT_PRODUCTION).await;
    let issuer = install_mocked_vercel_issuer("foreign-audience-reject", false);
    let token = issuer.sign_token_for(
        json!({
            "environment": "production",
            "owner": "acme",
            "project": "weather-agent",
            "project_id": "prj_current",
            "sub": "owner:acme:project:weather-agent:environment:production",
        }),
        "sts.amazonaws.com",
    );
    assert_eq!(
        verify_vercel_oidc(Some(&token), &default_vercel()).await,
        VerifyResult::Failed
    );
}

// ---------------------------------------------------------------------------------------------
// vercelSubject
// ---------------------------------------------------------------------------------------------

fn subject(
    team_slug: &str,
    project_name: &str,
    environment: Option<VercelSubjectEnvironment>,
) -> Result<String, String> {
    vercel_subject(&VercelSubjectInput {
        team_slug: team_slug.into(),
        project_name: project_name.into(),
        environment,
    })
    .map_err(|error| error.to_string())
}

#[test]
fn formats_a_strict_project_subject_with_explicit_environment() {
    assert_eq!(
        subject(
            "acme",
            "weather-agent",
            Some(VercelSubjectEnvironment::Production)
        )
        .unwrap(),
        "owner:acme:project:weather-agent:environment:production"
    );
}

#[test]
fn defaults_environment_to_production_so_omissions_do_not_silently_widen() {
    assert_eq!(
        subject("acme", "weather-agent", None).unwrap(),
        "owner:acme:project:weather-agent:environment:production"
    );
}

#[test]
fn supports_project_names_with_underscores_per_the_vercel_sub_format() {
    assert_eq!(
        subject("acme", "acme_website", None).unwrap(),
        "owner:acme:project:acme_website:environment:production"
    );
}

#[test]
fn supports_the_explicit_any_environment_wildcard() {
    assert_eq!(
        subject("acme", "weather-agent", Some(VercelSubjectEnvironment::Any)).unwrap(),
        "owner:acme:project:weather-agent:environment:*"
    );
}

#[test]
fn rejects_wildcards_in_the_team_slug_to_prevent_cross_team_widening() {
    let error = subject(
        "*",
        "weather-agent",
        Some(VercelSubjectEnvironment::Production),
    )
    .unwrap_err();
    assert!(
        error.starts_with("vercelSubject: teamSlug ") && error.contains("may not contain '*'"),
        "{error}"
    );
}

#[test]
fn rejects_wildcards_in_the_project_name_to_prevent_same_name_collisions() {
    let error = subject("acme", "*", Some(VercelSubjectEnvironment::Production)).unwrap_err();
    assert!(
        error.contains("projectName ") && error.contains("may not contain '*'"),
        "{error}"
    );
}

#[test]
fn rejects_colons_in_slugs_because_they_are_subject_delimiters() {
    let error = subject("ac:me", "weather-agent", None).unwrap_err();
    assert!(
        error.contains("teamSlug ") && error.contains("may not contain ':'"),
        "{error}"
    );
}

#[test]
fn rejects_empty_slug_segments() {
    let error = subject("", "weather-agent", None).unwrap_err();
    assert!(
        error.contains("teamSlug must be a non-empty string"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------------------------
// Strategy helpers
// ---------------------------------------------------------------------------------------------

#[tokio::test]
/// eve's `vercelOidc strategy helper` "rejects requests with no Authorization header".
async fn vercel_oidc_strategy_helper_rejects_requests_with_no_authorization_header() {
    let auth = vercel_oidc(VerifyVercelOidcOptions::default());
    assert_eq!(auth.call(make_request()).await.unwrap(), None);
}

#[tokio::test]
async fn rejects_malformed_bearer_payloads_without_throwing() {
    let _env = stub_env(&[]).await;
    let auth = vercel_oidc(VerifyVercelOidcOptions::default());
    assert_eq!(
        auth.call(authorized("Bearer not.a.real.jwt"))
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn rejects_bearer_tokens_whose_issuer_is_not_on_the_vercel_oidc_prefix() {
    let _env = stub_env(&[]).await;
    let auth = vercel_oidc(VerifyVercelOidcOptions::default());
    let request = authorized(&format!("Bearer {}", foreign_issuer_token()));
    assert_eq!(auth.call(request).await.unwrap(), None);
}

#[tokio::test]
async fn uses_the_local_host_s_linked_project_binding_only_for_bearer_requests() {
    let _env = stub_env(&[
        ("VERCEL_PROJECT_ID", ""),
        ("VERCEL_TARGET_ENV", ""),
        ("VERCEL_ENV", ""),
        ("EVE_DEV", "1"),
    ])
    .await;
    let issuer = install_mocked_vercel_issuer("local-host-binding", false);
    let calls = Arc::new(AtomicUsize::new(0));
    let resolver = {
        let calls = calls.clone();
        VercelOidcProjectResolver::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(Some(CurrentVercelProject {
                    environment: Some("development".into()),
                    project_id: "prj_linked".into(),
                }))
            }
        })
    };
    let auth = vercel_oidc(VerifyVercelOidcOptions::default());

    let mut unauthenticated = request_to("http://localhost/eve/v1/session", None);
    attach_vercel_oidc_project_resolver(&mut unauthenticated, resolver.clone());
    assert_eq!(auth.call(unauthenticated).await.unwrap(), None);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let token = issuer.sign_token(json!({
        "environment": "development",
        "project_id": "prj_linked",
        "sub": "owner:acme:project:weather-agent:environment:development",
        "user_id": "user_ada",
    }));
    let mut request = request_to(
        "http://localhost/eve/v1/session",
        Some(&format!("Bearer {token}")),
    );
    attach_vercel_oidc_project_resolver(&mut request, resolver);
    let result = auth.call(request).await.unwrap().unwrap();
    assert_eq!(result.principal_type, "user");
    assert_eq!(result.subject.as_deref(), Some("user_ada"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn returns_the_verified_principal_on_a_matching_credential() {
    let auth = http_basic(ops_credentials(), HttpBasicAuthOptions::default());
    let result = auth
        .call(authorized(&basic("ops:top-secret")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.authenticator, "http-basic");
    assert_eq!(result.principal_id, "ops");
}

/// Extra coverage of [`rejects_mismatched_credentials`] through the exported `httpBasic`
/// strategy helper rather than `verifyHttpBasic` directly; eve's `httpBasic strategy helper`
/// describe block has no case of this title as of current HEAD.
#[tokio::test]
async fn http_basic_strategy_helper_rejects_mismatched_credentials() {
    let auth = http_basic(ops_credentials(), HttpBasicAuthOptions::default());
    assert_eq!(
        auth.call(authorized(&basic("ops:wrong"))).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn returns_the_verified_principal_on_a_valid_token() {
    let auth = jwt_hmac(hmac_config(HMAC_SECRET, Some(vec!["worker:*".into()])));
    let result = auth
        .call(authorized(&format!("Bearer {}", hmac_token("worker:cron"))))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.authenticator, "jwt-hmac");
    assert_eq!(result.subject.as_deref(), Some("worker:cron"));
}

#[tokio::test]
async fn rejects_requests_with_no_bearer_header() {
    let auth = jwt_hmac(hmac_config(HMAC_SECRET, None));
    assert_eq!(auth.call(make_request()).await.unwrap(), None);
}
