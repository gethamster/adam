//! Microsoft Teams inbound Bot Framework request verification (`public/channels/teams/verify.ts`).
//!
//! Teams sends bot activities through the Bot Connector service. adam verifies the bearer JWT
//! against Bot Connector OpenID keys and the bot's Microsoft app id before dispatching any
//! activity to the runtime.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use adam_channel::http::ChannelRequest;
use serde_json::Value;

use crate::BoxError;
use crate::api::{TeamsAppId, resolve_teams_app_id};

const DEFAULT_BOT_CONNECTOR_OPENID_METADATA_URL: &str =
    "https://login.botframework.com/v1/.well-known/openidconfiguration";
const BOT_CONNECTOR_ISSUER: &str = "https://api.botframework.com";

static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(format!("adam/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("reqwest client")
});

/// Outcome returned by a caller-supplied [`TeamsWebhookVerifier`].
pub enum TeamsWebhookVerifierOutcome {
    /// Rejects the request; verification fails.
    Reject,
    /// Accepts the request and replaces the verified body with this string.
    AcceptWithBody(String),
    /// Accepts the request, keeping the original body.
    Accept,
}

/// Caller-supplied inbound webhook verifier. Replaces Bot Connector JWT verification when a
/// trusted integration authenticates forwarded requests before they reach adam.
pub type TeamsWebhookVerifier = Arc<
    dyn Fn(
            &ChannelRequest,
            &str,
        ) -> Pin<Box<dyn Future<Output = TeamsWebhookVerifierOutcome> + Send>>
        + Send
        + Sync,
>;

/// Options for [`verify_teams_request`].
#[derive(Clone, Default)]
pub struct TeamsVerifyOptions {
    pub app_id: Option<TeamsAppId>,
    pub jwks_url: Option<String>,
    /// Max allowed clock skew, in seconds. Defaults to 5 minutes.
    pub max_skew_seconds: Option<u64>,
    pub open_id_metadata_url: Option<String>,
    pub webhook_verifier: Option<TeamsWebhookVerifier>,
}

/// Options for [`verify_teams_jwt`].
#[derive(Clone, Default)]
pub struct TeamsJwtVerifyOptions {
    pub app_id: Option<TeamsAppId>,
    pub jwks_url: Option<String>,
    /// Max allowed clock skew, in seconds. Defaults to 5 minutes.
    pub max_skew_seconds: Option<u64>,
    pub open_id_metadata_url: Option<String>,
}

/// Verifies an inbound Teams request and returns the raw body.
///
/// Uses `webhook_verifier` when provided, otherwise validates the bearer JWT against Bot
/// Connector keys and the resolved app id. Returns an error when the verifier rejects the
/// request, the bearer token is missing, no app id can be resolved (`app_id` option or
/// `MICROSOFT_APP_ID`/`TEAMS_APP_ID`), metadata or keys cannot be loaded, or JWT verification
/// fails. Bot Connector requests must carry a string `serviceurl` claim matching the
/// activity's exact `serviceUrl`; a trusted custom verifier owns its own authentication.
pub async fn verify_teams_request(
    request: &ChannelRequest,
    options: &TeamsVerifyOptions,
) -> Result<String, BoxError> {
    let body = String::from_utf8_lossy(&request.body).into_owned();

    if let Some(verifier) = &options.webhook_verifier {
        return match verifier(request, &body).await {
            TeamsWebhookVerifierOutcome::Reject => {
                Err("teamsChannel: inbound webhook verifier rejected the request.".into())
            }
            TeamsWebhookVerifierOutcome::AcceptWithBody(body) => Ok(body),
            TeamsWebhookVerifierOutcome::Accept => Ok(body),
        };
    }

    let authorization = request.header("authorization").unwrap_or_default();
    let token = read_bearer_token(authorization)
        .ok_or("teamsChannel: inbound request missing bearer token.")?;

    let claims = verify_teams_jwt(
        token,
        &TeamsJwtVerifyOptions {
            app_id: options.app_id.clone(),
            jwks_url: options.jwks_url.clone(),
            max_skew_seconds: options.max_skew_seconds,
            open_id_metadata_url: options.open_id_metadata_url.clone(),
        },
    )
    .await?;
    let service_url = claims
        .get("serviceurl")
        .and_then(Value::as_str)
        .ok_or("teamsChannel: verified token is missing its service URL claim.")?;
    // Malformed JSON is acknowledged by the route without dispatch. Bind every parsed
    // activity before its service URL can enter conversation state or a Connector request.
    if let Ok(activity) = serde_json::from_str::<Value>(&body)
        && activity.get("serviceUrl").and_then(Value::as_str) != Some(service_url)
    {
        return Err("teamsChannel: activity service URL does not match the verified token.".into());
    }
    Ok(body)
}

/// Verifies one Bot Connector JWT and returns its payload.
pub async fn verify_teams_jwt(
    token: &str,
    options: &TeamsJwtVerifyOptions,
) -> Result<serde_json::Map<String, Value>, BoxError> {
    let header =
        jsonwebtoken::decode_header(token).map_err(|_| "teamsChannel: invalid JWT header.")?;
    if header.alg != jsonwebtoken::Algorithm::RS256 {
        return Err("teamsChannel: inbound JWT must use RS256.".into());
    }
    let app_id = resolve_teams_app_id(options.app_id.as_ref())
        .await
        .map_err(|_| "teamsChannel: could not resolve app id.")?;
    let jwks = load_jwks(options).await?;
    let selected = select_jwk(&jwks, header.kid.as_deref(), header.x5t.as_deref())?;
    let jwk: jsonwebtoken::jwk::Jwk =
        serde_json::from_value(selected).map_err(|_| "teamsChannel: invalid JWK.")?;
    let decoding_key =
        jsonwebtoken::DecodingKey::from_jwk(&jwk).map_err(|_| "teamsChannel: invalid JWK.")?;

    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    validation.set_audience(&[app_id]);
    validation.set_issuer(&[BOT_CONNECTOR_ISSUER]);
    validation.leeway = options.max_skew_seconds.unwrap_or(60 * 5);

    let data =
        jsonwebtoken::decode::<serde_json::Map<String, Value>>(token, &decoding_key, &validation)
            .map_err(|_| "teamsChannel: JWT verification failed.")?;
    Ok(data.claims)
}

fn read_bearer_token(authorization: &str) -> Option<&str> {
    let mut parts = authorization.split_whitespace();
    let scheme = parts.next()?;
    let token = parts.next()?;
    if scheme.to_lowercase() != "bearer" || token.is_empty() {
        return None;
    }
    Some(token)
}

async fn load_jwks(options: &TeamsJwtVerifyOptions) -> Result<Vec<Value>, BoxError> {
    let jwks_url = match &options.jwks_url {
        Some(url) => url.clone(),
        None => load_jwks_url(options).await?,
    };
    let response = HTTP_CLIENT
        .get(&jwks_url)
        .header("accept", "application/json")
        .send()
        .await
        .map_err(|_| "Teams verification metadata request failed.")?;
    if !response.status().is_success() {
        return Err(format!(
            "Teams JWKS route returned HTTP {}.",
            response.status().as_u16()
        )
        .into());
    }
    let body: Value = response
        .json()
        .await
        .map_err(|_| "Teams verification metadata response is malformed.")?;
    let keys = body
        .get("keys")
        .and_then(Value::as_array)
        .ok_or("Teams JWKS response is malformed.")?;
    Ok(keys.iter().filter(|key| key.is_object()).cloned().collect())
}

async fn load_jwks_url(options: &TeamsJwtVerifyOptions) -> Result<String, BoxError> {
    let metadata_url = options
        .open_id_metadata_url
        .clone()
        .unwrap_or_else(|| DEFAULT_BOT_CONNECTOR_OPENID_METADATA_URL.to_string());
    let response = HTTP_CLIENT
        .get(&metadata_url)
        .header("accept", "application/json")
        .send()
        .await
        .map_err(|_| "Teams verification metadata request failed.")?;
    if !response.status().is_success() {
        return Err(format!(
            "Teams OpenID metadata route returned HTTP {}.",
            response.status().as_u16()
        )
        .into());
    }
    let body: Value = response
        .json()
        .await
        .map_err(|_| "Teams verification metadata response is malformed.")?;
    body.get("jwks_uri")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| "Teams OpenID metadata response is missing jwks_uri.".into())
}

fn select_jwk(keys: &[Value], kid: Option<&str>, x5t: Option<&str>) -> Result<Value, BoxError> {
    let found = keys.iter().find(|key| {
        (kid.is_some() && key.get("kid").and_then(Value::as_str) == kid)
            || (x5t.is_some() && key.get("x5t").and_then(Value::as_str) == x5t)
    });
    let selected = found.cloned().or_else(|| match keys {
        [only] => Some(only.clone()),
        _ => None,
    });
    selected.ok_or_else(|| "teamsChannel: inbound JWT key was not found in JWKS.".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde::Serialize;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[derive(Serialize)]
    struct Claims {
        aud: String,
        iss: String,
        exp: i64,
        nbf: i64,
    }

    /// Generates a fresh RSA keypair, a JWKS containing its public half under `kid-1`, and a
    /// signed JWT — mirroring `createJwtFixture` in `verify.test.ts`.
    fn jwt_fixture(audience: &str, issuer: &str) -> (String, Value) {
        // A fixed 2048-bit RSA test keypair (PKCS#8 PEM), reused across tests: generating a fresh
        // key per test would be needlessly slow.
        const PRIVATE_KEY_PEM: &str = include_str!("../tests/fixtures/rsa_test_key.pem");
        let encoding_key = EncodingKey::from_rsa_pem(PRIVATE_KEY_PEM.as_bytes()).unwrap();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("kid-1".to_string());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let claims = Claims {
            aud: audience.to_string(),
            iss: issuer.to_string(),
            exp: now + 300,
            nbf: 0,
        };
        let token = encode(&header, &claims, &encoding_key).unwrap();

        let public_key_pem = include_str!("../tests/fixtures/rsa_test_key_public.pem");
        let jwk = rsa_pem_to_jwk(public_key_pem, "kid-1");
        (token, jwk)
    }

    /// Minimal PEM→JWK conversion using the `rsa` crate would be overkill here; instead the
    /// fixture ships pre-computed `n`/`e` components alongside the PEM key.
    fn rsa_pem_to_jwk(_public_pem: &str, kid: &str) -> Value {
        let n = include_str!("../tests/fixtures/rsa_test_key_n.txt").trim();
        let e = include_str!("../tests/fixtures/rsa_test_key_e.txt").trim();
        serde_json::json!({ "kty": "RSA", "n": n, "e": e, "alg": "RS256", "kid": kid, "use": "sig" })
    }

    /// Like [`jwt_fixture`] but with an explicit `exp` offset (seconds from now, negative for an
    /// already-expired token).
    fn jwt_fixture_with_exp(audience: &str, issuer: &str, exp_offset_secs: i64) -> (String, Value) {
        const PRIVATE_KEY_PEM: &str = include_str!("../tests/fixtures/rsa_test_key.pem");
        let encoding_key = EncodingKey::from_rsa_pem(PRIVATE_KEY_PEM.as_bytes()).unwrap();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some("kid-1".to_string());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let claims = Claims {
            aud: audience.to_string(),
            iss: issuer.to_string(),
            exp: now + exp_offset_secs,
            nbf: 0,
        };
        let token = encode(&header, &claims, &encoding_key).unwrap();
        let public_key_pem = include_str!("../tests/fixtures/rsa_test_key_public.pem");
        let jwk = rsa_pem_to_jwk(public_key_pem, "kid-1");
        (token, jwk)
    }

    #[tokio::test]
    async fn verifies_bot_connector_jwts_from_jwks() {
        let (token, jwk) = jwt_fixture("APP", "https://api.botframework.com");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let payload = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(payload.get("aud").and_then(Value::as_str), Some("APP"));
        assert_eq!(
            payload.get("iss").and_then(Value::as_str),
            Some("https://api.botframework.com")
        );
    }

    #[tokio::test]
    async fn rejects_bad_audiences() {
        let (token, jwk) = jwt_fixture("OTHER", "https://api.botframework.com");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn rejects_bad_issuers() {
        let (token, jwk) = jwt_fixture("APP", "https://example.test");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn single_key_jwks_falls_back_when_kid_does_not_match() {
        let (token, mut jwk) = jwt_fixture("APP", "https://api.botframework.com");
        // Corrupt the published kid so the header's `kid-1` no longer matches by name; the
        // fallback-to-single-key rule should still select it.
        jwk["kid"] = Value::String("different-kid".to_string());
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn multi_key_jwks_rejects_an_unmatched_kid() {
        let (token, jwk) = jwt_fixture("APP", "https://api.botframework.com");
        let mut other = jwk.clone();
        other["kid"] = Value::String("other-kid".to_string());
        let mut mismatched = jwk.clone();
        mismatched["kid"] = Value::String("different-kid".to_string());
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "keys": [mismatched, other] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("was not found in JWKS")
        );
    }

    #[tokio::test]
    async fn rejects_expired_tokens() {
        let (token, jwk) = jwt_fixture_with_exp("APP", "https://api.botframework.com", -300);
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                // A tight skew so the 5-minute-expired fixture above isn't forgiven by leeway.
                max_skew_seconds: Some(5),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err(), "expired token must not verify");
    }

    /// `alg: "none"` must never verify: `jsonwebtoken::Algorithm` has no `None` variant, so a
    /// header claiming it should fail to parse rather than be accepted as "no signature needed".
    #[tokio::test]
    async fn rejects_alg_none_tokens() {
        fn b64(bytes: &[u8]) -> String {
            use base64::Engine as _;
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        }
        let header = b64(br#"{"alg":"none","typ":"JWT","kid":"kid-1"}"#);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let payload = b64(serde_json::json!({
            "aud": "APP",
            "iss": "https://api.botframework.com",
            "exp": now + 300,
            "nbf": 0,
        })
        .to_string()
        .as_bytes());
        // The defining feature of an `alg: none` forgery: an empty signature segment.
        let token = format!("{header}.{payload}.");

        let (_, jwk) = jwt_fixture("APP", "https://api.botframework.com");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(result.is_err(), "alg:none token must not verify");
    }

    /// Classic JWT "algorithm confusion": forge an HS256 token, using the RSA key's own public
    /// material (which is, by definition, public) as the HMAC secret, and set `kid` so the
    /// forged token resolves to the same JWKS entry a legitimate RS256 token would. If this ever
    /// verifies, an attacker who only knows the bot's public signing key can mint arbitrary
    /// activities.
    #[tokio::test]
    async fn rejects_hs256_forgery_using_the_rsa_public_key_as_the_hmac_secret() {
        let public_key_pem = include_str!("../tests/fixtures/rsa_test_key_public.pem");
        let jwk = rsa_pem_to_jwk(public_key_pem, "kid-1");

        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some("kid-1".to_string());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let claims = Claims {
            aud: "APP".to_string(),
            iss: "https://api.botframework.com".to_string(),
            exp: now + 300,
            nbf: 0,
        };
        let forged_secret = EncodingKey::from_secret(public_key_pem.as_bytes());
        let forged_token = encode(&header, &claims, &forged_secret).unwrap();

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "keys": [jwk] })),
            )
            .mount(&server)
            .await;

        let result = verify_teams_jwt(
            &forged_token,
            &TeamsJwtVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                jwks_url: Some(format!("{}/jwks", server.uri())),
                ..Default::default()
            },
        )
        .await;
        assert!(
            result.is_err(),
            "an HS256 token forged from the RSA public key must not verify"
        );
    }

    #[tokio::test]
    async fn rejects_requests_without_bearer_tokens() {
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://adam.test/teams").unwrap(),
        )
        .with_body(b"{}".to_vec());
        let result = verify_teams_request(
            &request,
            &TeamsVerifyOptions {
                app_id: Some(TeamsAppId::Value("APP".into())),
                ..Default::default()
            },
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("missing bearer token")
        );
    }

    #[tokio::test]
    async fn delegates_to_a_custom_webhook_verifier() {
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://adam.test/teams").unwrap(),
        )
        .with_body(b"old".to_vec());
        let verifier: TeamsWebhookVerifier = Arc::new(|_req, body| {
            let replaced = body.replace("old", "new");
            Box::pin(async move { TeamsWebhookVerifierOutcome::AcceptWithBody(replaced) })
        });
        let result = verify_teams_request(
            &request,
            &TeamsVerifyOptions {
                webhook_verifier: Some(verifier),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(result, "new");
    }

    #[tokio::test]
    async fn webhook_verifier_rejection_fails_verification() {
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://adam.test/teams").unwrap(),
        )
        .with_body(b"old".to_vec());
        let verifier: TeamsWebhookVerifier =
            Arc::new(|_req, _body| Box::pin(async move { TeamsWebhookVerifierOutcome::Reject }));
        let result = verify_teams_request(
            &request,
            &TeamsVerifyOptions {
                webhook_verifier: Some(verifier),
                ..Default::default()
            },
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("rejected the request")
        );
    }
}
