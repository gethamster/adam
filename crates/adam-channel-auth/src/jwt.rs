//! JWT verification with jose-equivalent claim checks (`channel/auth/jwt-hmac.ts`,
//! `channel/auth/jwt-ecdsa.ts`).
//!
//! Signatures are verified by `jsonwebtoken` (HS*, ES256/ES384, RS*/PS*, EdDSA) or, for
//! ES512, by `p521`. Claim validation is implemented here so the semantics match jose's
//! `jwtVerify`: `iss` equality, `aud` intersection, `exp` / `nbf` with clock tolerance, and
//! type checks on the registered claims.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use adam_protocol::{JsonValue, RuntimeSessionAuthenticator, RuntimeSessionPrincipalType};
use base64::Engine;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use parking_lot::Mutex;

use crate::BoxError;
use crate::token_claims::{
    JwtPayload, JwtPrincipalInput, are_token_claim_matchers_satisfied,
    create_jwt_authenticated_caller_principal,
};
use crate::types::{
    EcdsaAlgorithm, HmacAlgorithm, ResolvedJwtEcdsaAuthStrategy, ResolvedJwtHmacAuthStrategy,
    RouteStrategyAuthenticationResult,
};

/// Verification key for one JWT.
pub enum JwtKey {
    /// A `jsonwebtoken` key restricted to the given algorithms.
    Decoding(DecodingKey, Vec<Algorithm>),
    /// A P-521 public key for ES512.
    P521(p521::ecdsa::VerifyingKey),
}

/// Claim validation options (jose `JWTVerifyOptions`).
#[derive(Clone, Debug, Default)]
pub struct JwtVerifyOptions {
    /// Allowed `alg` header values. `None` accepts whatever the key supports.
    pub algorithms: Option<Vec<String>>,
    /// Required audience intersection. `None` skips the check.
    pub audiences: Option<Vec<String>>,
    pub clock_tolerance_seconds: u64,
    /// Required issuer. `None` skips the check.
    pub issuer: Option<String>,
}

/// Why a token failed verification.
#[derive(Debug, thiserror::Error)]
pub enum JwtVerifyError {
    #[error("Invalid Compact JWS")]
    Malformed,
    #[error("\"alg\" (Algorithm) Header Parameter value not allowed")]
    AlgorithmNotAllowed,
    #[error("signature verification failed")]
    Signature,
    #[error("unexpected \"iss\" claim value")]
    Issuer,
    #[error("unexpected \"aud\" claim value")]
    Audience,
    #[error("\"exp\" claim timestamp check failed")]
    Expired,
    #[error("\"nbf\" claim timestamp check failed")]
    NotYetValid,
    #[error("{0} claim must be a number")]
    ClaimType(&'static str),
    #[error("{0}")]
    Other(String),
}

/// Decoded, unverified JWT header.
#[derive(Clone, Debug, Default, serde::Deserialize)]
pub struct JwtHeader {
    pub alg: Option<String>,
    pub kid: Option<String>,
    pub typ: Option<String>,
}

fn decode_segment(segment: &str) -> Result<Vec<u8>, JwtVerifyError> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(segment.as_bytes())
        .map_err(|_| JwtVerifyError::Malformed)
}

/// Splits a compact JWS into its three segments.
pub fn split_compact_jws(token: &str) -> Result<(&str, &str, &str), JwtVerifyError> {
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(JwtVerifyError::Malformed);
    };
    Ok((header, payload, signature))
}

/// Decodes the header without verifying anything.
pub fn decode_jwt_header(token: &str) -> Result<JwtHeader, JwtVerifyError> {
    let (header, _, _) = split_compact_jws(token)?;
    serde_json::from_slice(&decode_segment(header)?).map_err(|_| JwtVerifyError::Malformed)
}

/// Decodes the payload without verifying anything (`decodeJwt`).
pub fn decode_jwt_payload(token: &str) -> Result<JwtPayload, JwtVerifyError> {
    let (_, payload, _) = split_compact_jws(token)?;
    match serde_json::from_slice::<JsonValue>(&decode_segment(payload)?) {
        Ok(JsonValue::Object(object)) => Ok(object),
        _ => Err(JwtVerifyError::Malformed),
    }
}

fn now_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Validates registered claims the way jose's `jwtVerify` does.
pub fn validate_jwt_claims(
    payload: &JwtPayload,
    options: &JwtVerifyOptions,
) -> Result<(), JwtVerifyError> {
    if let Some(issuer) = &options.issuer {
        match payload.get("iss") {
            Some(JsonValue::String(iss)) if iss == issuer => {}
            _ => return Err(JwtVerifyError::Issuer),
        }
    }
    if let Some(audiences) = &options.audiences {
        let matched = match payload.get("aud") {
            Some(JsonValue::String(aud)) => audiences.contains(aud),
            Some(JsonValue::Array(items)) => items
                .iter()
                .filter_map(JsonValue::as_str)
                .any(|aud| audiences.iter().any(|expected| expected == aud)),
            _ => false,
        };
        if !matched {
            return Err(JwtVerifyError::Audience);
        }
    }
    let now = now_seconds();
    let tolerance = options.clock_tolerance_seconds as f64;
    if let Some(iat) = payload.get("iat")
        && !iat.is_number()
    {
        return Err(JwtVerifyError::ClaimType("\"iat\""));
    }
    if let Some(nbf) = payload.get("nbf") {
        let Some(nbf) = nbf.as_f64() else {
            return Err(JwtVerifyError::ClaimType("\"nbf\""));
        };
        if nbf > now + tolerance {
            return Err(JwtVerifyError::NotYetValid);
        }
    }
    if let Some(exp) = payload.get("exp") {
        let Some(exp) = exp.as_f64() else {
            return Err(JwtVerifyError::ClaimType("\"exp\""));
        };
        if exp <= now - tolerance {
            return Err(JwtVerifyError::Expired);
        }
    }
    Ok(())
}

fn parse_algorithm(alg: &str) -> Option<Algorithm> {
    match alg {
        "HS256" => Some(Algorithm::HS256),
        "HS384" => Some(Algorithm::HS384),
        "HS512" => Some(Algorithm::HS512),
        "ES256" => Some(Algorithm::ES256),
        "ES384" => Some(Algorithm::ES384),
        "RS256" => Some(Algorithm::RS256),
        "RS384" => Some(Algorithm::RS384),
        "RS512" => Some(Algorithm::RS512),
        "PS256" => Some(Algorithm::PS256),
        "PS384" => Some(Algorithm::PS384),
        "PS512" => Some(Algorithm::PS512),
        "EdDSA" => Some(Algorithm::EdDSA),
        _ => None,
    }
}

/// Verifies a compact JWS signature with `key` and validates its claims. Returns the payload.
pub fn verify_jwt(
    token: &str,
    key: &JwtKey,
    options: &JwtVerifyOptions,
) -> Result<JwtPayload, JwtVerifyError> {
    let header = decode_jwt_header(token)?;
    let alg = header
        .alg
        .clone()
        .ok_or(JwtVerifyError::AlgorithmNotAllowed)?;
    if let Some(allowed) = &options.algorithms
        && !allowed.contains(&alg)
    {
        return Err(JwtVerifyError::AlgorithmNotAllowed);
    }
    let payload = match key {
        JwtKey::Decoding(decoding_key, allowed) => {
            let algorithm = parse_algorithm(&alg).ok_or(JwtVerifyError::AlgorithmNotAllowed)?;
            if !allowed.contains(&algorithm) {
                return Err(JwtVerifyError::AlgorithmNotAllowed);
            }
            let mut validation = Validation::new(algorithm);
            validation.required_spec_claims.clear();
            validation.validate_exp = false;
            validation.validate_nbf = false;
            validation.validate_aud = false;
            validation.iss = None;
            validation.aud = None;
            validation.sub = None;
            let data = jsonwebtoken::decode::<JwtPayload>(token, decoding_key, &validation)
                .map_err(|_| JwtVerifyError::Signature)?;
            data.claims
        }
        JwtKey::P521(verifying_key) => {
            if alg != "ES512" {
                return Err(JwtVerifyError::AlgorithmNotAllowed);
            }
            let (header_segment, payload_segment, signature_segment) = split_compact_jws(token)?;
            let signature_bytes = decode_segment(signature_segment)?;
            let signature = p521::ecdsa::Signature::from_slice(&signature_bytes)
                .map_err(|_| JwtVerifyError::Signature)?;
            use ecdsa::signature::Verifier;
            let signing_input = format!("{header_segment}.{payload_segment}");
            verifying_key
                .verify(signing_input.as_bytes(), &signature)
                .map_err(|_| JwtVerifyError::Signature)?;
            decode_jwt_payload(token)?
        }
    };
    validate_jwt_claims(&payload, options)?;
    Ok(payload)
}

/// Imports an ECDSA public key from SPKI PEM or a JWK JSON object for `algorithm`.
pub fn import_ecdsa_public_key(
    public_key: &str,
    algorithm: EcdsaAlgorithm,
) -> Result<JwtKey, BoxError> {
    let trimmed = public_key.trim();
    match algorithm {
        EcdsaAlgorithm::ES512 => {
            let verifying_key = if trimmed.starts_with('{') {
                let jwk: serde_json::Map<String, JsonValue> = serde_json::from_str(trimmed)?;
                p521_from_jwk(&jwk)?
            } else {
                use p521::pkcs8::DecodePublicKey;
                let public = p521::PublicKey::from_public_key_pem(trimmed)
                    .map_err(|error| format!("Failed to read SPKI public key: {error}"))?;
                p521::ecdsa::VerifyingKey::from_affine(*public.as_affine())
                    .map_err(|error| format!("Failed to read SPKI public key: {error}"))?
            };
            Ok(JwtKey::P521(verifying_key))
        }
        EcdsaAlgorithm::ES256 | EcdsaAlgorithm::ES384 => {
            let jwt_alg = if algorithm == EcdsaAlgorithm::ES256 {
                Algorithm::ES256
            } else {
                Algorithm::ES384
            };
            let key = if trimmed.starts_with('{') {
                let jwk: jsonwebtoken::jwk::Jwk = serde_json::from_str(trimmed)?;
                DecodingKey::from_jwk(&jwk)?
            } else {
                DecodingKey::from_ec_pem(trimmed.as_bytes())?
            };
            Ok(JwtKey::Decoding(key, vec![jwt_alg]))
        }
    }
}

/// Builds a P-521 verifying key from an EC JWK (`crv: "P-521"`).
pub fn p521_from_jwk(
    jwk: &serde_json::Map<String, JsonValue>,
) -> Result<p521::ecdsa::VerifyingKey, BoxError> {
    if jwk.get("kty").and_then(JsonValue::as_str) != Some("EC")
        || jwk.get("crv").and_then(JsonValue::as_str) != Some("P-521")
    {
        return Err("Expected an EC JWK on the P-521 curve.".into());
    }
    let coordinate = |name: &str| -> Result<Vec<u8>, BoxError> {
        let value = jwk
            .get(name)
            .and_then(JsonValue::as_str)
            .ok_or_else(|| format!("JWK is missing the \"{name}\" coordinate."))?;
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(value.as_bytes())?)
    };
    let x = coordinate("x")?;
    let y = coordinate("y")?;
    let mut sec1 = Vec::with_capacity(1 + 66 * 2);
    sec1.push(0x04);
    sec1.extend(std::iter::repeat_n(0u8, 66usize.saturating_sub(x.len())));
    sec1.extend_from_slice(&x);
    sec1.extend(std::iter::repeat_n(0u8, 66usize.saturating_sub(y.len())));
    sec1.extend_from_slice(&y);
    p521::ecdsa::VerifyingKey::from_sec1_bytes(&sec1)
        .map_err(|error| format!("Invalid P-521 JWK: {error}").into())
}

static IMPORTED_JWT_PUBLIC_KEY_CACHE: LazyLock<Mutex<HashMap<String, Arc<JwtKey>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn get_imported_jwt_public_key(
    strategy: &ResolvedJwtEcdsaAuthStrategy,
) -> Result<Arc<JwtKey>, BoxError> {
    let cache_key = format!("{}:{}", strategy.algorithm.as_str(), strategy.public_key);
    if let Some(cached) = IMPORTED_JWT_PUBLIC_KEY_CACHE.lock().get(&cache_key) {
        return Ok(cached.clone());
    }
    let imported = Arc::new(import_ecdsa_public_key(
        &strategy.public_key,
        strategy.algorithm,
    )?);
    IMPORTED_JWT_PUBLIC_KEY_CACHE
        .lock()
        .insert(cache_key, imported.clone());
    Ok(imported)
}

fn hmac_algorithm(algorithm: HmacAlgorithm) -> Algorithm {
    match algorithm {
        HmacAlgorithm::HS256 => Algorithm::HS256,
        HmacAlgorithm::HS384 => Algorithm::HS384,
        HmacAlgorithm::HS512 => Algorithm::HS512,
    }
}

fn finish_service_principal(
    payload: JwtPayload,
    matchers: &crate::types::ResolvedTokenClaimMatchers,
    authenticator: RuntimeSessionAuthenticator,
) -> RouteStrategyAuthenticationResult {
    if payload
        .get("sub")
        .and_then(JsonValue::as_str)
        .is_none_or(str::is_empty)
    {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    }
    if !are_token_claim_matchers_satisfied(&payload, matchers) {
        return RouteStrategyAuthenticationResult::CallerNotAllowed;
    }
    match create_jwt_authenticated_caller_principal(JwtPrincipalInput {
        authenticator,
        issuer_claims: &[],
        payload: &payload,
        principal_type: RuntimeSessionPrincipalType::Service,
        subject_claim: None,
    }) {
        Ok(principal) => RouteStrategyAuthenticationResult::Authenticated(principal),
        Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
    }
}

/// Verifies one bearer token against a resolved HMAC JWT strategy.
pub fn authenticate_jwt_hmac_strategy(
    token: &str,
    strategy: &ResolvedJwtHmacAuthStrategy,
) -> RouteStrategyAuthenticationResult {
    let key = JwtKey::Decoding(
        DecodingKey::from_secret(strategy.secret.as_bytes()),
        vec![hmac_algorithm(strategy.algorithm)],
    );
    let options = JwtVerifyOptions {
        algorithms: Some(vec![strategy.algorithm.as_str().to_string()]),
        audiences: Some(strategy.audiences.clone()),
        clock_tolerance_seconds: strategy.clock_skew_seconds,
        issuer: Some(strategy.issuer.clone()),
    };
    match verify_jwt(token, &key, &options) {
        Ok(payload) => finish_service_principal(
            payload,
            &strategy.matchers,
            RuntimeSessionAuthenticator::JwtHmac,
        ),
        Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
    }
}

/// Verifies one bearer token against a resolved ECDSA JWT strategy.
pub fn authenticate_jwt_ecdsa_strategy(
    token: &str,
    strategy: &ResolvedJwtEcdsaAuthStrategy,
) -> RouteStrategyAuthenticationResult {
    let key = match get_imported_jwt_public_key(strategy) {
        Ok(key) => key,
        Err(error) => {
            return RouteStrategyAuthenticationResult::Misconfigured {
                message: format!("Failed to import JWT ECDSA public key. {error}"),
            };
        }
    };
    let options = JwtVerifyOptions {
        algorithms: Some(vec![strategy.algorithm.as_str().to_string()]),
        audiences: Some(strategy.audiences.clone()),
        clock_tolerance_seconds: strategy.clock_skew_seconds,
        issuer: Some(strategy.issuer.clone()),
    };
    match verify_jwt(token, &key, &options) {
        Ok(payload) => finish_service_principal(
            payload,
            &strategy.matchers,
            RuntimeSessionAuthenticator::JwtEcdsa,
        ),
        Err(_) => RouteStrategyAuthenticationResult::NotAuthenticated,
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header};

    pub fn sign_hs256(secret: &str, claims: &serde_json::Value) -> String {
        jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap()
    }

    pub fn now() -> u64 {
        now_seconds() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use serde_json::json;

    fn strategy(secret: &str) -> ResolvedJwtHmacAuthStrategy {
        ResolvedJwtHmacAuthStrategy {
            algorithm: HmacAlgorithm::HS256,
            audiences: vec!["agent".into()],
            clock_skew_seconds: 30,
            issuer: "https://issuer".into(),
            secret: secret.into(),
            matchers: Default::default(),
        }
    }

    #[test]
    fn hmac_tokens_verify_with_claim_checks() {
        let token = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": ["other", "agent"], "exp": now() + 60 }),
        );
        let RouteStrategyAuthenticationResult::Authenticated(principal) =
            authenticate_jwt_hmac_strategy(&token, &strategy("s"))
        else {
            panic!("expected authenticated");
        };
        assert_eq!(principal.principal_id, "https://issuer:svc");
        assert_eq!(
            principal.authenticator,
            RuntimeSessionAuthenticator::JwtHmac
        );

        assert_eq!(
            authenticate_jwt_hmac_strategy(&token, &strategy("wrong")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        let expired = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent", "exp": now() - 120 }),
        );
        assert_eq!(
            authenticate_jwt_hmac_strategy(&expired, &strategy("s")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        let within_skew = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent", "exp": now() - 10 }),
        );
        assert!(matches!(
            authenticate_jwt_hmac_strategy(&within_skew, &strategy("s")),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
        let bad_aud = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "nope" }),
        );
        assert_eq!(
            authenticate_jwt_hmac_strategy(&bad_aud, &strategy("s")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        let no_sub = sign_hs256("s", &json!({ "iss": "https://issuer", "aud": "agent" }));
        assert_eq!(
            authenticate_jwt_hmac_strategy(&no_sub, &strategy("s")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        let mut restricted = strategy("s");
        restricted.matchers.subjects = Some(vec!["other-*".into()]);
        assert_eq!(
            authenticate_jwt_hmac_strategy(&token, &restricted),
            RouteStrategyAuthenticationResult::CallerNotAllowed
        );
        let no_exp = sign_hs256(
            "s",
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent" }),
        );
        assert!(matches!(
            authenticate_jwt_hmac_strategy(&no_exp, &strategy("s")),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
        assert_eq!(
            authenticate_jwt_hmac_strategy("not.a.jwt", &strategy("s")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
    }

    /// `alg: "none"` must never verify: `parse_algorithm` has no arm for `"none"`, so it is
    /// rejected before any signature check runs, whether or not a signature segment is present.
    #[test]
    fn rejects_alg_none() {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"none","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent", "exp": now() + 60 })
                .to_string(),
        );
        let forged = format!("{header}.{payload}.");
        assert_eq!(
            authenticate_jwt_hmac_strategy(&forged, &strategy("s")),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
    }

    /// Classic JWT "algorithm confusion": forge an HS256 token using the ECDSA route's own
    /// public key material (public, by definition, so an attacker has it) as the HMAC secret. A
    /// route configured for ECDSA only ever allows `alg: "ES256"` in its `JwtVerifyOptions`, so
    /// this is rejected before the key material is even consulted — if it ever verified, an
    /// attacker who only knows the service's public key could mint arbitrary tokens.
    #[test]
    fn rejects_hs256_forgery_using_the_ecdsa_public_key_as_the_hmac_secret() {
        use p256::ecdsa::SigningKey;
        use p256::pkcs8::EncodePublicKey;
        let signing = SigningKey::random(&mut rand_core::OsRng);
        let verifying = signing.verifying_key();
        let pem = verifying
            .to_public_key_pem(p256::pkcs8::LineEnding::LF)
            .unwrap();

        let forged = sign_hs256(
            &pem,
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent", "exp": now() + 60 }),
        );

        let strategy = ResolvedJwtEcdsaAuthStrategy {
            algorithm: EcdsaAlgorithm::ES256,
            audiences: vec!["agent".into()],
            clock_skew_seconds: 30,
            issuer: "https://issuer".into(),
            public_key: pem,
            matchers: Default::default(),
        };
        assert_eq!(
            authenticate_jwt_ecdsa_strategy(&forged, &strategy),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
    }

    #[test]
    fn ecdsa_es256_tokens_verify_against_pem_and_jwk_keys() {
        use p256::ecdsa::SigningKey;
        use p256::pkcs8::{EncodePrivateKey, EncodePublicKey};
        let signing = SigningKey::random(&mut rand_core::OsRng);
        let verifying = signing.verifying_key();
        let pem = verifying
            .to_public_key_pem(p256::pkcs8::LineEnding::LF)
            .unwrap();
        let point = verifying.to_encoded_point(false);
        let jwk = json!({
            "kty": "EC", "crv": "P-256",
            "x": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.y().unwrap()),
        })
        .to_string();
        let der = signing.to_pkcs8_der().unwrap();
        let encoding_key = jsonwebtoken::EncodingKey::from_ec_der(der.as_bytes());
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::ES256),
            &json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent", "exp": now() + 60 }),
            &encoding_key,
        )
        .unwrap();
        for public_key in [pem, jwk] {
            let strategy = ResolvedJwtEcdsaAuthStrategy {
                algorithm: EcdsaAlgorithm::ES256,
                audiences: vec!["agent".into()],
                clock_skew_seconds: 30,
                issuer: "https://issuer".into(),
                public_key,
                matchers: Default::default(),
            };
            assert!(matches!(
                authenticate_jwt_ecdsa_strategy(&token, &strategy),
                RouteStrategyAuthenticationResult::Authenticated(_)
            ));
        }
        let broken = ResolvedJwtEcdsaAuthStrategy {
            algorithm: EcdsaAlgorithm::ES256,
            audiences: vec![],
            clock_skew_seconds: 30,
            issuer: "x".into(),
            public_key: "garbage".into(),
            matchers: Default::default(),
        };
        assert!(matches!(
            authenticate_jwt_ecdsa_strategy(&token, &broken),
            RouteStrategyAuthenticationResult::Misconfigured { .. }
        ));
    }

    #[test]
    fn es512_tokens_verify_with_p521() {
        use ecdsa::signature::Signer;
        let signing = p521::ecdsa::SigningKey::random(&mut rand_core::OsRng);
        let verifying = p521::ecdsa::VerifyingKey::from(&signing);
        let point = verifying.to_encoded_point(false);
        let jwk = json!({
            "kty": "EC", "crv": "P-521",
            "x": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.y().unwrap()),
        })
        .to_string();
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"ES512","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(json!({ "iss": "https://issuer", "sub": "svc", "aud": "agent" }).to_string());
        let signing_input = format!("{header}.{payload}");
        let signature: p521::ecdsa::Signature = signing.sign(signing_input.as_bytes());
        let token = format!(
            "{signing_input}.{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signature.to_bytes())
        );
        let strategy = ResolvedJwtEcdsaAuthStrategy {
            algorithm: EcdsaAlgorithm::ES512,
            audiences: vec!["agent".into()],
            clock_skew_seconds: 30,
            issuer: "https://issuer".into(),
            public_key: jwk,
            matchers: Default::default(),
        };
        assert!(matches!(
            authenticate_jwt_ecdsa_strategy(&token, &strategy),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
        let tampered = format!("{header}.{payload}x.{}", token.rsplit('.').next().unwrap());
        assert_eq!(
            authenticate_jwt_ecdsa_strategy(&tampered, &strategy),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
    }
}
