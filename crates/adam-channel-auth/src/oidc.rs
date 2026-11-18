//! OIDC verification with discovery + remote JWKS (`channel/auth/oidc.ts`).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use adam_protocol::{JsonValue, RuntimeSessionAuthenticator, RuntimeSessionPrincipalType};
use jsonwebtoken::DecodingKey;
use jsonwebtoken::jwk::{AlgorithmParameters, EllipticCurve, Jwk, JwkSet, PublicKeyUse};
use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;

use crate::BoxError;
use crate::jwt::{
    JwtKey, JwtVerifyOptions, decode_jwt_header, decode_jwt_payload, p521_from_jwk, verify_jwt,
};
use crate::token_claims::{
    JwtPayload, JwtPrincipalInput, are_token_claim_matchers_satisfied,
    create_jwt_authenticated_caller_principal,
};
use crate::types::{ResolvedOidcAuthStrategy, RouteStrategyAuthenticationResult};

const VERCEL_OIDC_ISSUER: &str = "https://oidc.vercel.com";

/// Whether `issuer` is a Vercel OIDC issuer (`shared/vercel-project.ts`).
pub fn is_vercel_oidc_issuer(issuer: Option<&str>) -> bool {
    issuer.is_some_and(|issuer| {
        issuer == VERCEL_OIDC_ISSUER || issuer.starts_with(&format!("{VERCEL_OIDC_ISSUER}/"))
    })
}

/// The subset of an OIDC discovery document eve reads.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct OidcDiscoveryDocument {
    #[serde(default)]
    pub issuer: Option<String>,
    pub jwks_uri: String,
}

static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(format!("adam/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("reqwest client")
});

static DISCOVERY_CACHE: LazyLock<Mutex<HashMap<String, Arc<OidcDiscoveryDocument>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static JWKS_CACHE: LazyLock<Mutex<HashMap<String, Arc<RemoteJwks>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// jose `createRemoteJWKSet` defaults.
const JWKS_COOLDOWN: Duration = Duration::from_secs(30);
const JWKS_MAX_AGE: Duration = Duration::from_secs(600);

/// A cached remote JWKS with jose-like refresh semantics: refetch when older than ten minutes,
/// and on an unknown `kid` at most once every thirty seconds.
pub struct RemoteJwks {
    url: String,
    state: AsyncMutex<Option<(Instant, JwkSet)>>,
}

impl RemoteJwks {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            state: AsyncMutex::new(None),
        }
    }

    async fn fetch(&self) -> Result<JwkSet, BoxError> {
        let response = HTTP_CLIENT
            .get(&self.url)
            .header("accept", "application/json")
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(format!("JWKS route returned HTTP {}.", response.status().as_u16()).into());
        }
        Ok(response.json::<JwkSet>().await?)
    }

    /// Resolves the verification key for a token header.
    pub async fn key_for(&self, alg: &str, kid: Option<&str>) -> Result<JwtKey, BoxError> {
        let mut state = self.state.lock().await;
        let stale = match &*state {
            None => true,
            Some((fetched_at, _)) => fetched_at.elapsed() > JWKS_MAX_AGE,
        };
        if stale {
            *state = Some((Instant::now(), self.fetch().await?));
        }
        let (fetched_at, keys) = state.as_ref().expect("populated");
        match select_key(keys, alg, kid) {
            Ok(key) => Ok(key),
            Err(KeySelectError::NoMatch) if fetched_at.elapsed() > JWKS_COOLDOWN => {
                *state = Some((Instant::now(), self.fetch().await?));
                let (_, keys) = state.as_ref().expect("populated");
                select_key(keys, alg, kid).map_err(|error| error.to_string().into())
            }
            Err(error) => Err(error.to_string().into()),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum KeySelectError {
    #[error("no applicable key found in the JSON Web Key Set")]
    NoMatch,
    #[error("multiple matching keys found in the JSON Web Key Set")]
    Multiple,
    #[error("{0}")]
    Import(String),
}

fn key_matches_alg(jwk: &Jwk, alg: &str) -> bool {
    if let Some(key_alg) = &jwk.common.key_algorithm
        && key_alg.to_string() != alg
    {
        return false;
    }
    if matches!(jwk.common.public_key_use, Some(PublicKeyUse::Encryption)) {
        return false;
    }
    match &jwk.algorithm {
        AlgorithmParameters::EllipticCurve(params) => matches!(
            (&params.curve, alg),
            (EllipticCurve::P256, "ES256")
                | (EllipticCurve::P384, "ES384")
                | (EllipticCurve::P521, "ES512")
        ),
        AlgorithmParameters::RSA(_) => alg.starts_with("RS") || alg.starts_with("PS"),
        AlgorithmParameters::OctetKeyPair(_) => alg == "EdDSA",
        AlgorithmParameters::OctetKey(_) => alg.starts_with("HS"),
    }
}

fn select_key(keys: &JwkSet, alg: &str, kid: Option<&str>) -> Result<JwtKey, KeySelectError> {
    let candidates: Vec<&Jwk> = keys
        .keys
        .iter()
        .filter(|jwk| kid.is_none_or(|kid| jwk.common.key_id.as_deref() == Some(kid)))
        .filter(|jwk| key_matches_alg(jwk, alg))
        .collect();
    let jwk = match candidates.as_slice() {
        [] => return Err(KeySelectError::NoMatch),
        [only] => *only,
        _ => return Err(KeySelectError::Multiple),
    };
    if alg == "ES512" {
        let value =
            serde_json::to_value(jwk).map_err(|error| KeySelectError::Import(error.to_string()))?;
        let object = value
            .as_object()
            .ok_or_else(|| KeySelectError::Import("JWK is not an object".into()))?;
        return p521_from_jwk(object)
            .map(JwtKey::P521)
            .map_err(|error| KeySelectError::Import(error.to_string()));
    }
    let algorithm = match alg {
        "ES256" => jsonwebtoken::Algorithm::ES256,
        "ES384" => jsonwebtoken::Algorithm::ES384,
        "RS256" => jsonwebtoken::Algorithm::RS256,
        "RS384" => jsonwebtoken::Algorithm::RS384,
        "RS512" => jsonwebtoken::Algorithm::RS512,
        "PS256" => jsonwebtoken::Algorithm::PS256,
        "PS384" => jsonwebtoken::Algorithm::PS384,
        "PS512" => jsonwebtoken::Algorithm::PS512,
        "EdDSA" => jsonwebtoken::Algorithm::EdDSA,
        other => {
            return Err(KeySelectError::Import(format!(
                "unsupported \"alg\" {other}"
            )));
        }
    };
    DecodingKey::from_jwk(jwk)
        .map(|key| JwtKey::Decoding(key, vec![algorithm]))
        .map_err(|error| KeySelectError::Import(error.to_string()))
}

/// Pre-populates the discovery and JWKS caches for one issuer so verifier tests never touch the
/// network (eve's tests stub `globalThis.fetch` for the same two URLs).
#[cfg(test)]
pub(crate) fn seed_oidc_issuer_for_tests(discovery_url: &str, jwks_uri: &str, keys: JwkSet) {
    let remote = Arc::new(RemoteJwks {
        url: jwks_uri.to_string(),
        state: AsyncMutex::new(Some((Instant::now(), keys))),
    });
    JWKS_CACHE.lock().insert(jwks_uri.to_string(), remote);
    DISCOVERY_CACHE.lock().insert(
        discovery_url.to_string(),
        Arc::new(OidcDiscoveryDocument {
            issuer: None,
            jwks_uri: jwks_uri.to_string(),
        }),
    );
}

async fn get_oidc_discovery_document(
    discovery_url: &str,
) -> Result<Arc<OidcDiscoveryDocument>, BoxError> {
    if let Some(cached) = DISCOVERY_CACHE.lock().get(discovery_url) {
        return Ok(cached.clone());
    }
    let response = HTTP_CLIENT
        .get(discovery_url)
        .header("accept", "application/json")
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(format!(
            "Discovery route returned HTTP {}.",
            response.status().as_u16()
        )
        .into());
    }
    let document: OidcDiscoveryDocument = response.json().await?;
    url::Url::parse(&document.jwks_uri).map_err(|_| "Invalid jwks_uri in discovery document.")?;
    let document = Arc::new(document);
    DISCOVERY_CACHE
        .lock()
        .insert(discovery_url.to_string(), document.clone());
    Ok(document)
}

async fn get_oidc_remote_jwks(
    strategy: &ResolvedOidcAuthStrategy,
) -> Result<Arc<RemoteJwks>, BoxError> {
    let document = get_oidc_discovery_document(&strategy.discovery_url).await?;
    if let Some(existing) = JWKS_CACHE.lock().get(&document.jwks_uri) {
        return Ok(existing.clone());
    }
    let remote = Arc::new(RemoteJwks::new(document.jwks_uri.clone()));
    JWKS_CACHE
        .lock()
        .insert(document.jwks_uri.clone(), remote.clone());
    Ok(remote)
}

/// Verifies one bearer token against a resolved OIDC strategy.
pub async fn authenticate_oidc_strategy(
    token: &str,
    strategy: &ResolvedOidcAuthStrategy,
) -> RouteStrategyAuthenticationResult {
    // Unverified claims can reject an unrelated token before discovery or key I/O, but
    // cannot grant access: verify_jwt below still checks the signature, issuer and audience.
    let Ok(unverified_payload) = decode_jwt_payload(token) else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    if unverified_payload.get("iss").and_then(JsonValue::as_str) != Some(strategy.issuer.as_str()) {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    }
    let Ok(header) = decode_jwt_header(token) else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    let Some(alg) = header.alg.as_deref() else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    let remote_jwks = match get_oidc_remote_jwks(strategy).await {
        Ok(jwks) => jwks,
        Err(error) => {
            return RouteStrategyAuthenticationResult::Misconfigured {
                message: format!("Failed to load OIDC discovery metadata. {error}"),
            };
        }
    };
    let Ok(key) = remote_jwks.key_for(alg, header.kid.as_deref()).await else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    let options = JwtVerifyOptions {
        algorithms: None,
        audiences: Some(strategy.audiences.clone()),
        clock_tolerance_seconds: strategy.clock_skew_seconds,
        issuer: Some(strategy.issuer.clone()),
    };
    let Ok(payload) = verify_jwt(token, &key, &options) else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    authenticate_verified_oidc_payload(payload, strategy)
}

/// The claim-level half of OIDC verification, applied after signature verification.
pub fn authenticate_verified_oidc_payload(
    payload: JwtPayload,
    strategy: &ResolvedOidcAuthStrategy,
) -> RouteStrategyAuthenticationResult {
    let vercel_bypass =
        strategy.accept_current_vercel_project && is_vercel_oidc_issuer(Some(&strategy.issuer));
    let string_claim = |name: &str| -> Option<&str> {
        payload
            .get(name)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
    };

    if vercel_bypass && payload.contains_key("external_sub") {
        if string_claim("external_sub").is_none()
            || !current_vercel_project_matches(&payload, strategy)
            || !current_vercel_environment_matches(&payload, strategy)
        {
            return RouteStrategyAuthenticationResult::CallerNotAllowed;
        }
        return match create_jwt_authenticated_caller_principal(JwtPrincipalInput {
            authenticator: RuntimeSessionAuthenticator::Oidc,
            issuer_claims: &["external_iss", "connector_id"],
            payload: &payload,
            principal_type: RuntimeSessionPrincipalType::User,
            subject_claim: Some("external_sub"),
        }) {
            Ok(principal) => RouteStrategyAuthenticationResult::Authenticated(principal),
            Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
        };
    }

    if vercel_bypass && payload.contains_key("user_id") {
        if string_claim("user_id").is_none()
            || payload.get("environment").and_then(JsonValue::as_str) != Some("development")
            || !current_vercel_project_matches(&payload, strategy)
        {
            return RouteStrategyAuthenticationResult::CallerNotAllowed;
        }
        if current_vercel_environment_matches(&payload, strategy) {
            return match create_jwt_authenticated_caller_principal(JwtPrincipalInput {
                authenticator: RuntimeSessionAuthenticator::Oidc,
                issuer_claims: &[],
                payload: &payload,
                principal_type: RuntimeSessionPrincipalType::User,
                subject_claim: Some("user_id"),
            }) {
                Ok(principal) => RouteStrategyAuthenticationResult::Authenticated(principal),
                Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
            };
        }
        // A same-project development credential for a different current environment identifies
        // the project, not the embedded local user: the generic service path authenticates it.
    }

    if string_claim("sub").is_none() {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    }

    let is_current_project_token = strategy.accept_current_vercel_project
        && is_vercel_oidc_issuer(Some(&strategy.issuer))
        && current_vercel_project_matches(&payload, strategy);
    let is_current_runtime_token =
        is_current_project_token && current_vercel_environment_matches(&payload, strategy);

    if !is_current_project_token
        && !are_token_claim_matchers_satisfied(&payload, &strategy.matchers)
    {
        return RouteStrategyAuthenticationResult::CallerNotAllowed;
    }

    match create_jwt_authenticated_caller_principal(JwtPrincipalInput {
        authenticator: RuntimeSessionAuthenticator::Oidc,
        issuer_claims: &[],
        payload: &payload,
        principal_type: if is_current_runtime_token {
            RuntimeSessionPrincipalType::Runtime
        } else {
            RuntimeSessionPrincipalType::Service
        },
        subject_claim: None,
    }) {
        Ok(principal) => RouteStrategyAuthenticationResult::Authenticated(principal),
        Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
    }
}

/// Whether the token's `project_id` matches the configured current project. Fails closed when
/// no project is configured.
fn current_vercel_project_matches(
    payload: &JwtPayload,
    strategy: &ResolvedOidcAuthStrategy,
) -> bool {
    let Some(current) = &strategy.current_vercel_project else {
        return false;
    };
    payload.get("project_id").and_then(JsonValue::as_str) == Some(current.project_id.as_str())
}

/// Whether the token's `environment` matches the configured current environment. Fails closed
/// when no environment is configured.
fn current_vercel_environment_matches(
    payload: &JwtPayload,
    strategy: &ResolvedOidcAuthStrategy,
) -> bool {
    let Some(environment) = strategy
        .current_vercel_project
        .as_ref()
        .and_then(|project| project.environment.as_deref())
        .filter(|environment| !environment.is_empty())
    else {
        return false;
    };
    payload.get("environment").and_then(JsonValue::as_str) == Some(environment)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::CurrentVercelProject;
    use serde_json::json;

    /// Mirrors `verifyVercelOidc`: `subjects` defaults to an empty list that matches nothing.
    fn strategy(accept: bool, project: Option<CurrentVercelProject>) -> ResolvedOidcAuthStrategy {
        ResolvedOidcAuthStrategy {
            accept_current_vercel_project: accept,
            audiences: vec!["https://vercel.com/acme".into()],
            clock_skew_seconds: 30,
            current_vercel_project: project,
            discovery_url: "https://oidc.vercel.com/acme/.well-known/openid-configuration".into(),
            issuer: "https://oidc.vercel.com/acme".into(),
            matchers: crate::types::ResolvedTokenClaimMatchers {
                claims: None,
                subjects: Some(Vec::new()),
            },
        }
    }

    fn payload(value: serde_json::Value) -> JwtPayload {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn vercel_current_project_tokens_are_runtime_or_service() {
        let project = CurrentVercelProject {
            environment: Some("production".into()),
            project_id: "prj_1".into(),
        };
        let token = payload(
            json!({ "iss": "https://oidc.vercel.com/acme", "sub": "owner:acme:project:x:environment:production", "project_id": "prj_1", "environment": "production" }),
        );
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_verified_oidc_payload(
                token.clone(),
                &strategy(true, Some(project.clone())),
            )
        else {
            panic!("runtime");
        };
        assert_eq!(
            principal.principal_type,
            RuntimeSessionPrincipalType::Runtime
        );

        let preview = payload(
            json!({ "iss": "https://oidc.vercel.com/acme", "sub": "s", "project_id": "prj_1", "environment": "preview" }),
        );
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_verified_oidc_payload(preview, &strategy(true, Some(project.clone())))
        else {
            panic!("service");
        };
        assert_eq!(
            principal.principal_type,
            RuntimeSessionPrincipalType::Service
        );

        let foreign = payload(
            json!({ "iss": "https://oidc.vercel.com/acme", "sub": "owner:other:project:y:environment:production", "project_id": "prj_2" }),
        );
        assert_eq!(
            authenticate_verified_oidc_payload(
                foreign.clone(),
                &strategy(true, Some(project.clone()))
            ),
            RouteStrategyAuthenticationResult::CallerNotAllowed
        );
        let mut allowing = strategy(true, Some(project.clone()));
        allowing.matchers.subjects = Some(vec!["owner:other:*".into()]);
        assert!(matches!(
            authenticate_verified_oidc_payload(foreign, &allowing),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));

        // Generic OIDC never grants the bypass: the token must satisfy the matchers.
        assert_eq!(
            authenticate_verified_oidc_payload(token.clone(), &strategy(false, None)),
            RouteStrategyAuthenticationResult::CallerNotAllowed
        );
        let mut generic = strategy(false, None);
        generic.matchers.subjects = None;
        assert_eq!(
            authenticate_verified_oidc_payload(token, &generic),
            RouteStrategyAuthenticationResult::Authenticated(create_jwt_authenticated_caller_principal(JwtPrincipalInput {
                authenticator: RuntimeSessionAuthenticator::Oidc,
                issuer_claims: &[],
                payload: &payload(json!({ "iss": "https://oidc.vercel.com/acme", "sub": "owner:acme:project:x:environment:production", "project_id": "prj_1", "environment": "production" })),
                principal_type: RuntimeSessionPrincipalType::Service,
                subject_claim: None,
            }).unwrap())
        );
    }

    #[test]
    fn vercel_user_tokens_require_project_and_environment_binds() {
        let project = CurrentVercelProject {
            environment: Some("development".into()),
            project_id: "prj_1".into(),
        };
        let external = payload(
            json!({ "iss": "https://oidc.vercel.com/acme", "sub": "s", "external_sub": "user-1", "external_iss": "https://idp", "project_id": "prj_1", "environment": "development", "name": "Ann" }),
        );
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_verified_oidc_payload(
                external.clone(),
                &strategy(true, Some(project.clone())),
            )
        else {
            panic!("user");
        };
        assert_eq!(principal.principal_type, RuntimeSessionPrincipalType::User);
        assert_eq!(principal.principal_id, "https://idp:user-1");
        assert!(principal.attributes.contains_key("name"));
        assert_eq!(
            authenticate_verified_oidc_payload(external, &strategy(true, None)),
            RouteStrategyAuthenticationResult::CallerNotAllowed
        );

        let dev_user = payload(
            json!({ "iss": "https://oidc.vercel.com/acme", "sub": "s", "user_id": "u1", "project_id": "prj_1", "environment": "development" }),
        );
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_verified_oidc_payload(dev_user.clone(), &strategy(true, Some(project)))
        else {
            panic!("dev user");
        };
        assert_eq!(principal.subject.as_deref(), Some("u1"));
        let production = CurrentVercelProject {
            environment: Some("production".into()),
            project_id: "prj_1".into(),
        };
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_verified_oidc_payload(dev_user, &strategy(true, Some(production)))
        else {
            panic!("service fallback");
        };
        assert_eq!(
            principal.principal_type,
            RuntimeSessionPrincipalType::Service
        );
    }

    #[tokio::test]
    async fn rejects_unrelated_issuers_before_discovery_or_key_requests() {
        use crate::jwt::test_support::sign_hs256;

        let server = wiremock::MockServer::start().await;
        let mut strategy = strategy(false, None);
        strategy.discovery_url = format!("{}/discovery", server.uri());
        for claims in [
            json!({"sub": "caller"}),
            json!({"iss": null}),
            json!({"iss": [strategy.issuer]}),
            json!({"iss": 123}),
            json!({"iss": "https://other-issuer.example"}),
        ] {
            let token = sign_hs256("test-secret", &claims);
            assert_eq!(
                authenticate_oidc_strategy(&token, &strategy).await,
                RouteStrategyAuthenticationResult::NotAuthenticated,
                "unexpected acceptance for claims {claims}",
            );
        }
        assert_eq!(
            authenticate_oidc_strategy("not.a.jwt", &strategy).await,
            RouteStrategyAuthenticationResult::NotAuthenticated,
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn matching_issuer_still_requires_a_valid_signature_and_audience() {
        use base64::Engine;
        use p256::elliptic_curve::Generate;
        use p256::pkcs8::EncodePrivateKey;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let signing = p256::ecdsa::SigningKey::generate();
        let point = signing.verifying_key().to_sec1_point(false);
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        let keys = json!({"keys": [{
            "kty": "EC", "crv": "P-256", "kid": "test-key", "use": "sig",
            "x": b64(point.x().unwrap()), "y": b64(point.y().unwrap()),
        }]});
        Mock::given(method("GET"))
            .and(path("/discovery"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "issuer": server.uri(),
                "jwks_uri": format!("{}/jwks", server.uri()),
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(ResponseTemplate::new(200).set_body_json(keys))
            .expect(1)
            .mount(&server)
            .await;
        let mut strategy = strategy(false, None);
        strategy.issuer = server.uri();
        strategy.discovery_url = format!("{}/discovery", server.uri());
        strategy.matchers.subjects = None;
        let sign = |key: &p256::ecdsa::SigningKey, audience: &str| {
            let der = key.to_pkcs8_der().unwrap();
            let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
            header.kid = Some("test-key".into());
            jsonwebtoken::encode(
                &header,
                &json!({
                    "iss": strategy.issuer,
                    "sub": "caller",
                    "aud": audience,
                    "exp": crate::jwt::test_support::now() + 300,
                }),
                &jsonwebtoken::EncodingKey::from_ec_der(der.as_bytes()),
            )
            .unwrap()
        };
        let token = sign(&signing, &strategy.audiences[0]);
        assert!(matches!(
            authenticate_oidc_strategy(&token, &strategy).await,
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
        let forged = sign(&p256::ecdsa::SigningKey::generate(), &strategy.audiences[0]);
        assert_eq!(
            authenticate_oidc_strategy(&forged, &strategy).await,
            RouteStrategyAuthenticationResult::NotAuthenticated,
        );
        let wrong_audience = sign(&signing, "https://other-audience.example");
        assert_eq!(
            authenticate_oidc_strategy(&wrong_audience, &strategy).await,
            RouteStrategyAuthenticationResult::NotAuthenticated,
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[test]
    fn selects_jwks_keys_by_kid_and_alg() {
        let keys: JwkSet = serde_json::from_value(json!({ "keys": [
            { "kty": "EC", "crv": "P-256", "kid": "a", "x": "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU", "y": "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0" },
            { "kty": "EC", "crv": "P-256", "kid": "b", "use": "enc", "x": "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU", "y": "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0" }
        ]}))
        .unwrap();
        assert!(select_key(&keys, "ES256", Some("a")).is_ok());
        assert!(matches!(
            select_key(&keys, "ES256", Some("zz")),
            Err(KeySelectError::NoMatch)
        ));
        assert!(matches!(
            select_key(&keys, "ES256", Some("b")),
            Err(KeySelectError::NoMatch)
        ));
        assert!(select_key(&keys, "ES256", None).is_ok());
        assert!(matches!(
            select_key(&keys, "RS256", None),
            Err(KeySelectError::NoMatch)
        ));
    }
}
