//! `verify.ts` + the signature/verification primitives that eve delegates to the un-vendored
//! `@chat-adapter/twilio` package (`webhook.js`). That package's source is not present in the
//! shallow eve checkout this port was built from (only a build-manifest stub listing its entry
//! points exists); the exact algorithm below is transliterated byte-for-byte from
//! `verify.test.ts`'s fixtures rather than read from source.

use std::sync::Arc;

use adam_channel::http::ChannelRequest;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::BoxError;
use crate::BoxFuture;
use crate::inbound::TwilioParams;

/// Twilio Account SID or auth token, materialized directly or resolved asynchronously (for
/// example from a secret manager). Mirrors eve's `TwilioCredential` (`@chat-adapter/twilio`).
#[derive(Clone)]
pub enum TwilioCredential {
    /// A literal value.
    Value(String),
    /// An async resolver, invoked once per use.
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl std::fmt::Debug for TwilioCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TwilioCredential::Value(_) => f.write_str("TwilioCredential::Value(..)"),
            TwilioCredential::Resolver(_) => f.write_str("TwilioCredential::Resolver(..)"),
        }
    }
}

impl From<String> for TwilioCredential {
    fn from(value: String) -> Self {
        TwilioCredential::Value(value)
    }
}

impl From<&str> for TwilioCredential {
    fn from(value: &str) -> Self {
        TwilioCredential::Value(value.to_string())
    }
}

impl TwilioCredential {
    async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            TwilioCredential::Value(value) => Ok(value.clone()),
            TwilioCredential::Resolver(resolver) => resolver().await,
        }
    }
}

/// Twilio auth token, materialized directly or from an async secret provider.
pub type TwilioAuthToken = TwilioCredential;

/// Resolves a Twilio credential, falling back to an environment variable, erroring with
/// `"{env_var} is required."` when neither is available.
pub(crate) async fn resolve_twilio_credential(
    credential: Option<&TwilioCredential>,
    env_var: &str,
) -> Result<String, BoxError> {
    match credential {
        Some(credential) => credential.resolve().await,
        None => std::env::var(env_var).map_err(|_| format!("{env_var} is required.").into()),
    }
}

/// Resolves a Twilio auth token, falling back to `TWILIO_AUTH_TOKEN`.
pub async fn resolve_twilio_auth_token(
    auth_token: Option<&TwilioAuthToken>,
) -> Result<String, BoxError> {
    resolve_twilio_credential(auth_token, "TWILIO_AUTH_TOKEN").await
}

/// Public URL Twilio used for signing (`webhookUrl`): a literal string, or a resolver run
/// against the inbound request. Set this when a proxy or tunnel rewrites the request URL.
#[derive(Clone)]
pub enum TwilioWebhookUrl {
    Literal(String),
    Resolver(
        Arc<dyn Fn(&ChannelRequest) -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>,
    ),
}

impl std::fmt::Debug for TwilioWebhookUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TwilioWebhookUrl::Literal(url) => f.debug_tuple("Literal").field(url).finish(),
            TwilioWebhookUrl::Resolver(_) => f.write_str("Resolver(..)"),
        }
    }
}

impl From<String> for TwilioWebhookUrl {
    fn from(value: String) -> Self {
        TwilioWebhookUrl::Literal(value)
    }
}

impl From<&str> for TwilioWebhookUrl {
    fn from(value: &str) -> Self {
        TwilioWebhookUrl::Literal(value.to_string())
    }
}

async fn resolve_signing_url(
    request: &ChannelRequest,
    webhook_url: Option<&TwilioWebhookUrl>,
) -> Result<String, BoxError> {
    match webhook_url {
        None => Ok(request.url.to_string()),
        Some(TwilioWebhookUrl::Literal(url)) => Ok(url.clone()),
        Some(TwilioWebhookUrl::Resolver(resolver)) => resolver(request).await,
    }
}

/// Options for verifying Twilio inbound webhooks.
#[derive(Clone, Default)]
pub struct TwilioVerifyOptions {
    /// Auth token used to verify the signature. Defaults to `TWILIO_AUTH_TOKEN`.
    pub auth_token: Option<TwilioAuthToken>,
    /// Public URL Twilio signed. Set this when a proxy or tunnel rewrites `request.url`.
    pub webhook_url: Option<TwilioWebhookUrl>,
}

/// The raw body plus parsed params of a verified inbound Twilio webhook.
#[derive(Clone, Debug, PartialEq)]
pub struct TwilioVerifiedRequest {
    pub body: String,
    pub params: TwilioParams,
}

/// Verifies an inbound Twilio webhook and returns the raw body plus parsed params.
pub async fn verify_twilio_request(
    request: &ChannelRequest,
    options: &TwilioVerifyOptions,
) -> Result<TwilioVerifiedRequest, BoxError> {
    let signature = request
        .header("x-twilio-signature")
        .ok_or("twilioChannel: inbound request missing X-Twilio-Signature.")?
        .to_string();

    let auth_token = resolve_twilio_auth_token(options.auth_token.as_ref()).await?;
    let body_text = String::from_utf8_lossy(&request.body).into_owned();
    // Twilio's signature always covers exactly the request's own body params: empty for a GET
    // webhook (the params already live in the signed URL's query string), and the parsed
    // form body for a POST.
    let signing_params = TwilioParams::from_form(&body_text);
    let signing_url = resolve_signing_url(request, options.webhook_url.as_ref()).await?;
    let expected = sign_twilio_request(&auth_token, &signing_url, &signing_params);

    if !constant_time_str_eq(&expected, &signature) {
        return Err("twilioChannel: inbound request signature mismatch.".into());
    }

    let params = if body_text.is_empty() {
        TwilioParams::from_query(&request.url)
    } else {
        signing_params
    };
    Ok(TwilioVerifiedRequest {
        body: body_text,
        params,
    })
}

/// Computes Twilio's HMAC-SHA1 request signature.
pub fn sign_twilio_request(auth_token: &str, url: &str, params: &TwilioParams) -> String {
    let base = build_twilio_signature_base(url, params);
    let mut mac = Hmac::<Sha1>::new_from_slice(auth_token.as_bytes())
        .expect("HMAC-SHA1 accepts a key of any length");
    mac.update(base.as_bytes());
    BASE64.encode(mac.finalize().into_bytes())
}

/// Builds the string Twilio signs for a webhook request: the exact URL (no re-encoding) followed
/// by every `(key, value)` pair — sorted by key, raw values, no separators or escaping.
pub fn build_twilio_signature_base(url: &str, params: &TwilioParams) -> String {
    let mut base = String::from(url);
    for (key, value) in params.sorted_by_key() {
        base.push_str(key);
        base.push_str(value);
    }
    base
}

fn constant_time_str_eq(left: &str, right: &str) -> bool {
    let left = Sha256::digest(left.as_bytes());
    let right = Sha256::digest(right.as_bytes());
    left.ct_eq(&right).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;
    use url::Url;

    const AUTH_TOKEN: &str = "test-auth-token";

    fn params(pairs: &[(&str, &str)]) -> TwilioParams {
        TwilioParams::from_pairs(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())))
    }

    #[test]
    fn builds_signature_base_with_exact_url_and_sorted_params() {
        let params = params(&[
            ("Body", "hello"),
            ("From", "+15551234567"),
            ("AccountSid", "AC123"),
        ]);
        assert_eq!(
            build_twilio_signature_base("https://example.com/twilio?x=1", &params),
            "https://example.com/twilio?x=1AccountSidAC123BodyhelloFrom+15551234567"
        );
    }

    #[test]
    fn sign_twilio_request_matches_direct_hmac_sha1_base64() {
        let params = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let base = build_twilio_signature_base("https://example.com/twilio", &params);

        let mut mac = Hmac::<Sha1>::new_from_slice(AUTH_TOKEN.as_bytes()).unwrap();
        mac.update(base.as_bytes());
        let expected = BASE64.encode(mac.finalize().into_bytes());

        assert_eq!(
            sign_twilio_request(AUTH_TOKEN, "https://example.com/twilio", &params),
            expected
        );
    }

    fn signed_request(
        url: &str,
        body: &TwilioParams,
        auth_token: &str,
        signature_override: Option<&str>,
        omit_signature: bool,
    ) -> ChannelRequest {
        let body_text = body.to_form_string();
        let signature = signature_override
            .map(str::to_string)
            .unwrap_or_else(|| sign_twilio_request(auth_token, url, body));
        let mut request = ChannelRequest::new(Method::POST, Url::parse(url).unwrap())
            .with_header("content-type", "application/x-www-form-urlencoded")
            .with_body(body_text.into_bytes());
        if !omit_signature {
            request = request.with_header("x-twilio-signature", &signature);
        }
        request
    }

    #[tokio::test]
    async fn returns_raw_body_and_params_when_signature_matches() {
        let body = params(&[
            ("Body", "hello"),
            ("From", "+15551234567"),
            ("To", "+15557654321"),
        ]);
        let req = signed_request(
            "https://example.com/eve/v1/twilio/messages?foo=bar",
            &body,
            AUTH_TOKEN,
            None,
            false,
        );

        let verified = verify_twilio_request(
            &req,
            &TwilioVerifyOptions {
                auth_token: Some(AUTH_TOKEN.into()),
                webhook_url: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(verified.body, body.to_form_string());
    }

    #[tokio::test]
    async fn rejects_signature_computed_with_another_token() {
        let body = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let req = signed_request(
            "https://example.com/eve/v1/twilio/messages",
            &body,
            "wrong-token",
            None,
            false,
        );

        let error = verify_twilio_request(
            &req,
            &TwilioVerifyOptions {
                auth_token: Some(AUTH_TOKEN.into()),
                webhook_url: None,
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("signature mismatch"));
    }

    #[tokio::test]
    async fn rejects_missing_signature_header() {
        let body = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let req = signed_request(
            "https://example.com/eve/v1/twilio/messages",
            &body,
            AUTH_TOKEN,
            None,
            true,
        );

        let error = verify_twilio_request(
            &req,
            &TwilioVerifyOptions {
                auth_token: Some(AUTH_TOKEN.into()),
                webhook_url: None,
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("missing X-Twilio-Signature"));
    }

    #[tokio::test]
    async fn accepts_public_webhook_url_override_for_proxy_tunnel_deployments() {
        let body = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let public_url = "https://public.example.com/twilio/messages";
        let signature = sign_twilio_request(AUTH_TOKEN, public_url, &body);
        let req = signed_request(
            "http://127.0.0.1:3000/twilio/messages",
            &body,
            AUTH_TOKEN,
            Some(&signature),
            false,
        );

        let verified = verify_twilio_request(
            &req,
            &TwilioVerifyOptions {
                auth_token: Some(AUTH_TOKEN.into()),
                webhook_url: Some(public_url.into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(verified.body, body.to_form_string());
    }

    /// Serializes tests that mutate `TWILIO_AUTH_TOKEN` (a process-global) against each other.
    /// An async-aware mutex so the guard can be held across the `.await` points below.
    static ENV_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn resolves_auth_token_from_env_when_absent() {
        let _guard = ENV_GUARD.lock().await;
        // SAFETY: serialized by ENV_GUARD; no other thread reads/writes this var concurrently.
        unsafe {
            std::env::set_var("TWILIO_AUTH_TOKEN", AUTH_TOKEN);
        }
        let body = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let req = signed_request(
            "https://example.com/eve/v1/twilio/messages",
            &body,
            AUTH_TOKEN,
            None,
            false,
        );

        let result = verify_twilio_request(&req, &TwilioVerifyOptions::default()).await;
        unsafe {
            std::env::remove_var("TWILIO_AUTH_TOKEN");
        }
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn errors_when_no_auth_token_is_configured() {
        let _guard = ENV_GUARD.lock().await;
        // SAFETY: serialized by ENV_GUARD; no other thread reads/writes this var concurrently.
        unsafe {
            std::env::remove_var("TWILIO_AUTH_TOKEN");
        }
        let body = params(&[("Body", "hello"), ("From", "+15551234567")]);
        let req = signed_request(
            "https://example.com/eve/v1/twilio/messages",
            &body,
            AUTH_TOKEN,
            None,
            false,
        );

        let error = verify_twilio_request(&req, &TwilioVerifyOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "TWILIO_AUTH_TOKEN is required.");
    }
}
