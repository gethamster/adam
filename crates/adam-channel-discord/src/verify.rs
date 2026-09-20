//! Discord inbound-interaction verification (`verify.ts`, `verifyInbound.ts`).
//!
//! Discord signs interaction webhooks with Ed25519. The signed payload is the
//! `X-Signature-Timestamp` header concatenated with the exact raw request body string.
//!
//! eve verifies with Node's `node:crypto`, which needs the public key wrapped in a manual SPKI
//! DER prefix (`ED25519_SPKI_PREFIX`) before `createPublicKey` will accept a raw 32-byte Ed25519
//! key. `ed25519-dalek`'s `VerifyingKey::from_bytes` takes the raw 32-byte key directly, so that
//! prefix has no Rust equivalent here — it was a Node-crypto-only workaround.

use adam_channel::http::ChannelRequest;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};

use crate::BoxError;
use crate::BoxFuture;
use crate::channel::DiscordChannelCredentials;
use crate::clock::DiscordClock;
use crate::secret::{DiscordPublicKey, resolve_discord_public_key};

/// Result of a caller-supplied [`DiscordWebhookVerifierFn`] invocation.
///
/// Mirrors eve's `unknown | Promise<unknown>` return contract: falsy rejects, a string accepts
/// and rewrites the body, anything else truthy accepts and keeps the original body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiscordWebhookVerifierOutcome {
    /// A falsy return value: reject the request.
    Reject,
    /// A truthy return value: accept the request and keep the original body.
    Accept,
    /// A string return value: accept the request and use it as the (possibly rewritten) body.
    AcceptWithBody(String),
}

/// Caller-supplied inbound webhook verifier. Replaces Ed25519 verification when an integration
/// authenticates forwarded webhooks before they reach the channel. Receives the request and raw
/// body.
pub type DiscordWebhookVerifierFn = std::sync::Arc<
    dyn Fn(
            ChannelRequest,
            String,
        ) -> BoxFuture<'static, Result<DiscordWebhookVerifierOutcome, BoxError>>
        + Send
        + Sync,
>;

/// Options for [`verify_discord_request`].
#[derive(Clone, Default)]
pub struct DiscordVerifyOptions {
    pub public_key: Option<DiscordPublicKey>,
    pub webhook_verifier: Option<DiscordWebhookVerifierFn>,
    /// Max allowed clock skew, in seconds. Defaults to 5 minutes.
    pub max_skew_seconds: Option<i64>,
}

/// Verifies an inbound Discord interaction request and returns the raw body.
///
/// Errors when no public key/verifier is configured, required signature headers are missing,
/// timestamp checks fail, or the signature check fails.
pub async fn verify_discord_request(
    request: &ChannelRequest,
    options: &DiscordVerifyOptions,
    clock: &dyn DiscordClock,
) -> Result<String, BoxError> {
    let body = String::from_utf8(request.body.to_vec()).map_err(|error| -> BoxError {
        format!("discordChannel: inbound request body is not valid UTF-8 ({error}).").into()
    })?;

    if let Some(verifier) = &options.webhook_verifier {
        let outcome = verifier(request.clone(), body.clone()).await?;
        return match outcome {
            DiscordWebhookVerifierOutcome::Reject => {
                Err("discordChannel: inbound webhook verifier rejected the request.".into())
            }
            DiscordWebhookVerifierOutcome::AcceptWithBody(rewritten) => Ok(rewritten),
            DiscordWebhookVerifierOutcome::Accept => Ok(body),
        };
    }

    let public_key = resolve_discord_public_key(options.public_key.as_ref()).await?;
    let signature = request.header("x-signature-ed25519").unwrap_or("");
    let timestamp = request.header("x-signature-timestamp").unwrap_or("");
    if signature.is_empty() || timestamp.is_empty() {
        return Err("discordChannel: inbound request missing Discord signature headers.".into());
    }

    let timestamp_seconds: i64 = timestamp.parse().map_err(|_| -> BoxError {
        "discordChannel: inbound request has malformed timestamp.".into()
    })?;

    let max_skew = options.max_skew_seconds.unwrap_or(60 * 5);
    let now = clock.now_unix_seconds();
    if (now - timestamp_seconds).abs() > max_skew {
        return Err("discordChannel: inbound request timestamp outside allowed skew.".into());
    }

    if !verify_discord_signature(VerifyDiscordSignatureInput {
        body: &body,
        public_key: &public_key,
        signature,
        timestamp,
    }) {
        return Err("discordChannel: inbound request signature mismatch.".into());
    }

    Ok(body)
}

/// Input to [`verify_discord_signature`].
pub struct VerifyDiscordSignatureInput<'a> {
    pub body: &'a str,
    pub public_key: &'a str,
    pub signature: &'a str,
    pub timestamp: &'a str,
}

/// Verifies one Discord Ed25519 interaction signature over `timestamp + body`. `public_key` and
/// `signature` are hex-encoded. Returns `false` (never panics) on malformed input or a
/// length/signature mismatch.
pub fn verify_discord_signature(input: VerifyDiscordSignatureInput<'_>) -> bool {
    let Ok(public_key_bytes) = hex::decode(input.public_key) else {
        return false;
    };
    let Ok(signature_bytes) = hex::decode(input.signature) else {
        return false;
    };
    if public_key_bytes.len() != 32 || signature_bytes.len() != 64 {
        return false;
    }
    let Ok(key_bytes): Result<[u8; 32], _> = public_key_bytes.try_into() else {
        return false;
    };
    let Ok(sig_bytes): Result<[u8; 64], _> = signature_bytes.try_into() else {
        return false;
    };
    let Ok(verifying_key) = VerifyingKey::from_bytes(&key_bytes) else {
        return false;
    };
    let signature = Signature::from_bytes(&sig_bytes);
    let message = format!("{}{}", input.timestamp, input.body);
    verifying_key.verify(message.as_bytes(), &signature).is_ok()
}

/// Verifies an inbound Discord request and returns its raw body, or `None` when verification
/// fails.
pub async fn verify_discord_inbound(
    request: &ChannelRequest,
    credentials: Option<&DiscordChannelCredentials>,
    clock: &dyn DiscordClock,
) -> Option<String> {
    let options = DiscordVerifyOptions {
        public_key: credentials.and_then(|c| c.public_key.clone()),
        webhook_verifier: credentials.and_then(|c| c.webhook_verifier.clone()),
        max_skew_seconds: None,
    };
    match verify_discord_request(request, &options, clock).await {
        Ok(body) => Some(body),
        Err(error) => {
            tracing::warn!(error = %error, "discord inbound verification failed");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeDiscordClock;
    use ed25519_dalek::{Signer, SigningKey};
    use http::Method;
    use rand_core::OsRng;
    use url::Url;

    fn test_keys() -> (SigningKey, String) {
        let signing_key = SigningKey::generate(&mut OsRng);
        let public_key_hex = hex::encode(signing_key.verifying_key().to_bytes());
        (signing_key, public_key_hex)
    }

    fn sign(signing_key: &SigningKey, timestamp: &str, body: &str) -> String {
        let message = format!("{timestamp}{body}");
        hex::encode(signing_key.sign(message.as_bytes()).to_bytes())
    }

    fn signed_request(
        signing_key: &SigningKey,
        body: &str,
        timestamp: &str,
        signature_override: Option<&str>,
    ) -> ChannelRequest {
        let signature = signature_override
            .map(str::to_string)
            .unwrap_or_else(|| sign(signing_key, timestamp, body));
        ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/discord").unwrap(),
        )
        .with_header("content-type", "application/json")
        .with_header("x-signature-ed25519", &signature)
        .with_header("x-signature-timestamp", timestamp)
        .with_body(body.to_string().into_bytes())
    }

    #[test]
    fn verifies_a_discord_ed25519_signature() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let timestamp = "1700000000";
        let signature = sign(&signing_key, timestamp, &body);

        assert!(verify_discord_signature(VerifyDiscordSignatureInput {
            body: &body,
            public_key: &public_key_hex,
            signature: &signature,
            timestamp,
        }));
    }

    #[test]
    fn rejects_malformed_signatures() {
        let (_signing_key, public_key_hex) = test_keys();

        assert!(!verify_discord_signature(VerifyDiscordSignatureInput {
            body: "{}",
            public_key: &public_key_hex,
            signature: "not-hex",
            timestamp: "1700000000",
        }));
    }

    #[tokio::test]
    async fn returns_the_raw_body_for_a_verified_request() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let clock = FakeDiscordClock::new(1_700_000_000);
        let request = signed_request(&signing_key, &body, "1700000000", None);

        let result = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                public_key: Some(DiscordPublicKey::from(public_key_hex.as_str())),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap();
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn throws_when_the_signature_does_not_match() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let clock = FakeDiscordClock::new(1_700_000_000);
        let request = signed_request(&signing_key, &body, "1700000000", Some(&"00".repeat(64)));

        let error = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                public_key: Some(DiscordPublicKey::from(public_key_hex.as_str())),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("signature mismatch"));
    }

    #[tokio::test]
    async fn rejects_when_the_timestamp_is_older_than_the_default_five_minute_skew() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let now = 1_700_000_000;
        let clock = FakeDiscordClock::new(now);
        let timestamp = (now - 60 * 6).to_string();
        let request = signed_request(&signing_key, &body, &timestamp, None);

        let error = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                public_key: Some(DiscordPublicKey::from(public_key_hex.as_str())),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("timestamp outside allowed skew"));
    }

    #[tokio::test]
    async fn rejects_malformed_timestamps() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let clock = FakeDiscordClock::new(1_700_000_000);
        let request = signed_request(&signing_key, &body, "not-a-number", None);

        let error = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                public_key: Some(DiscordPublicKey::from(public_key_hex.as_str())),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("malformed timestamp"));
    }

    #[tokio::test]
    async fn accepts_older_timestamps_when_a_wider_skew_is_supplied() {
        let (signing_key, public_key_hex) = test_keys();
        let body = serde_json::json!({ "type": 1 }).to_string();
        let now = 1_700_000_000;
        let clock = FakeDiscordClock::new(now);
        let timestamp = (now - 60 * 30).to_string();
        let request = signed_request(&signing_key, &body, &timestamp, None);

        let result = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                public_key: Some(DiscordPublicKey::from(public_key_hex.as_str())),
                max_skew_seconds: Some(60 * 60),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap();
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn delegates_to_a_custom_verifier_when_supplied() {
        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/discord").unwrap(),
        )
        .with_body(b"{}".to_vec());
        let clock = FakeDiscordClock::new(1_700_000_000);

        let verifier: DiscordWebhookVerifierFn = std::sync::Arc::new(|_request, _body| {
            Box::pin(async {
                Ok(DiscordWebhookVerifierOutcome::AcceptWithBody(
                    r#"{"type":1}"#.to_string(),
                ))
            })
        });

        let result = verify_discord_request(
            &request,
            &DiscordVerifyOptions {
                webhook_verifier: Some(verifier),
                ..Default::default()
            },
            &clock,
        )
        .await
        .unwrap();
        assert_eq!(result, r#"{"type":1}"#);
    }

    #[tokio::test]
    async fn errors_without_a_configured_public_key() {
        let request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/discord").unwrap(),
        )
        .with_body(b"{}".to_vec());
        let clock = FakeDiscordClock::new(1_700_000_000);

        let error = verify_discord_request(&request, &DiscordVerifyOptions::default(), &clock)
            .await
            .unwrap_err();
        // Only asserted when DISCORD_PUBLIC_KEY is not set in the test process's environment.
        if crate::secret::env_var("DISCORD_PUBLIC_KEY").is_none() {
            assert!(error.to_string().contains("DISCORD_PUBLIC_KEY is required"));
        }
    }
}
