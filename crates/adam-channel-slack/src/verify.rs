//! Inbound webhook verification for the Slack route (`public/channels/slack/verify.ts`).

use std::sync::Arc;

use adam_channel::http::ChannelRequest;

use crate::chat_adapter_slack::webhook::{
    SlackWebhookError, SlackWebhookVerifier, SlackWebhookVerifyOptions,
    verify_slack_request as verify_webhook_request,
};
use crate::clock::SharedClock;
use crate::{BoxError, BoxFuture};

pub use crate::chat_adapter_slack::webhook::{
    SlackWebhookVerifier as SlackWebhookVerifierFn, SlackWebhookVerifierOutcome,
};

/// The Slack app's signing secret: a literal string, or a resolver called on every inbound
/// request so a rotated secret applies without rebuilding the channel (for example
/// `adam::channels::credential("slack").secret("SLACK_SIGNING_SECRET")`).
#[derive(Clone)]
pub enum SlackSigningSecret {
    /// A fixed secret.
    Literal(String),
    /// A per-request resolver.
    Provider(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl SlackSigningSecret {
    /// Wraps an asynchronous resolver, called once per inbound request.
    pub fn provider<F, Fut>(resolve: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        SlackSigningSecret::Provider(Arc::new(move || Box::pin(resolve())))
    }

    /// The current secret.
    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            SlackSigningSecret::Literal(secret) => Ok(secret.clone()),
            SlackSigningSecret::Provider(resolve) => resolve().await,
        }
    }
}

impl std::fmt::Debug for SlackSigningSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SlackSigningSecret::Literal(_) => {
                f.write_str("SlackSigningSecret::Literal(<redacted>)")
            }
            SlackSigningSecret::Provider(_) => f.write_str("SlackSigningSecret::Provider(..)"),
        }
    }
}

impl From<&str> for SlackSigningSecret {
    fn from(value: &str) -> Self {
        SlackSigningSecret::Literal(value.to_string())
    }
}

impl From<String> for SlackSigningSecret {
    fn from(value: String) -> Self {
        SlackSigningSecret::Literal(value)
    }
}

/// Verification inputs for adam's Slack webhook route.
#[derive(Clone)]
pub struct SlackVerifyOptions {
    /// Signing secret used for the `v0=` HMAC path.
    pub signing_secret: Option<String>,
    /// Caller-supplied verifier; wins over [`Self::signing_secret`].
    pub webhook_verifier: Option<SlackWebhookVerifier>,
    /// Allowed timestamp skew in seconds; defaults to five minutes.
    pub max_skew_seconds: Option<i64>,
    /// Clock used for the skew comparison.
    pub clock: SharedClock,
}

/// Verifies a Slack request with the webhook primitive, normalizing failures into eve's
/// `slackChannel:`-prefixed messages.
pub async fn verify_slack_request(
    request: &ChannelRequest,
    options: &SlackVerifyOptions,
) -> Result<String, BoxError> {
    if options.webhook_verifier.is_none()
        && options
            .signing_secret
            .as_deref()
            .is_none_or(|secret| secret.is_empty())
    {
        return Err("slackChannel: missing signing secret. Pass credentials.signing_secret, set SLACK_SIGNING_SECRET, or supply credentials.webhook_verifier.".into());
    }

    verify_webhook_request(
        request,
        &SlackWebhookVerifyOptions {
            signing_secret: options.signing_secret.clone(),
            webhook_verifier: options.webhook_verifier.clone(),
            max_skew_seconds: options.max_skew_seconds,
            clock: options.clock.clone(),
        },
    )
    .await
    .map_err(normalize_slack_webhook_error)
}

/// `normalizeSlackWebhookError`: rewrites the primitive's failures into the channel's own
/// user-facing messages, passing anything else through unchanged.
fn normalize_slack_webhook_error(error: BoxError) -> BoxError {
    let message = error.to_string();
    match () {
        _ if message.contains("verifier rejected") => {
            "slackChannel: inbound webhook verifier rejected the request.".into()
        }
        _ if message.contains("signature headers") => {
            "slackChannel: inbound request missing Slack signature headers.".into()
        }
        _ if message.contains("timestamp is invalid") => {
            "slackChannel: inbound request has malformed timestamp.".into()
        }
        _ if message.contains("timestamp is too old") => {
            "slackChannel: inbound request timestamp outside allowed skew.".into()
        }
        _ if message.contains("signature is invalid") => {
            "slackChannel: inbound request signature mismatch.".into()
        }
        _ => error,
    }
}

/// Re-exported for tests and callers that want to match on the primitive's failure kinds.
pub type SlackVerifyError = SlackWebhookError;

// eve-only: "accepts arbitrary truthy values (non-string) and returns the original body"
// (`public/channels/slack/verify.test.ts`) passes an arbitrary truthy object as the verifier's
// resolved value. `SlackWebhookVerifierOutcome` is a closed 3-variant enum (`Reject`, `Accept`,
// `AcceptWithBody(String)`); a Rust caller must pick one explicitly, so there is no duck-typed
// "truthy non-string" value distinct from `Accept` — already exercised by
// `delegates_to_the_webhook_verifier_and_skips_the_hmac_check`.
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::chat_adapter_slack::webhook::sign_slack_request;
    use crate::clock::FixedClock;
    use chrono::{DateTime, TimeZone, Utc};
    use http::Method;
    use url::Url;

    const SECRET: &str = "test-signing-secret";

    fn now() -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000, 0).unwrap()
    }

    fn clock() -> SharedClock {
        Arc::new(FixedClock(now()))
    }

    struct SignedRequest {
        body: String,
        timestamp: Option<i64>,
        secret: Option<String>,
        signature: Option<String>,
        omit_timestamp: bool,
        omit_signature: bool,
    }

    impl Default for SignedRequest {
        fn default() -> Self {
            Self {
                body: "{}".to_string(),
                timestamp: None,
                secret: None,
                signature: None,
                omit_timestamp: false,
                omit_signature: false,
            }
        }
    }

    fn signed_request(input: SignedRequest) -> ChannelRequest {
        let timestamp = input.timestamp.unwrap_or_else(|| now().timestamp());
        let secret = input.secret.unwrap_or_else(|| SECRET.to_string());
        let signature = input
            .signature
            .unwrap_or_else(|| sign_slack_request(&secret, &timestamp.to_string(), &input.body));

        let mut request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/slack").unwrap(),
        )
        .with_header("content-type", "application/json")
        .with_body(input.body.into_bytes());
        if !input.omit_timestamp {
            request = request.with_header("x-slack-request-timestamp", &timestamp.to_string());
        }
        if !input.omit_signature {
            request = request.with_header("x-slack-signature", &signature);
        }
        request
    }

    fn hmac_options() -> SlackVerifyOptions {
        SlackVerifyOptions {
            signing_secret: Some(SECRET.to_string()),
            webhook_verifier: None,
            max_skew_seconds: None,
            clock: clock(),
        }
    }

    // verifySlackRequest — HMAC path

    #[tokio::test]
    async fn returns_the_raw_body_when_the_v0_signature_matches() {
        let body = r#"{"type":"event_callback"}"#.to_string();
        let request = signed_request(SignedRequest {
            body: body.clone(),
            ..Default::default()
        });
        assert_eq!(
            verify_slack_request(&request, &hmac_options())
                .await
                .unwrap(),
            body
        );
    }

    #[tokio::test]
    async fn rejects_when_the_signature_was_computed_with_a_different_secret() {
        let request = signed_request(SignedRequest {
            body: r#"{"type":"event_callback"}"#.to_string(),
            secret: Some("wrong-secret".to_string()),
            ..Default::default()
        });
        let error = verify_slack_request(&request, &hmac_options())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("signature mismatch"), "{error}");
    }

    #[tokio::test]
    async fn rejects_when_the_timestamp_is_older_than_the_default_skew() {
        let request = signed_request(SignedRequest {
            body: r#"{"type":"event_callback"}"#.to_string(),
            timestamp: Some(now().timestamp() - 60 * 6),
            ..Default::default()
        });
        let error = verify_slack_request(&request, &hmac_options())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("timestamp outside allowed skew"), "{error}");
    }

    #[tokio::test]
    async fn rejects_when_the_timestamp_header_is_malformed() {
        let mut request = signed_request(SignedRequest {
            signature: Some("v0=deadbeef".to_string()),
            ..Default::default()
        });
        request = request.with_header("x-slack-request-timestamp", "not-a-number");
        let error = verify_slack_request(&request, &hmac_options())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("malformed timestamp"), "{error}");
    }

    #[tokio::test]
    async fn rejects_when_a_signature_header_is_missing() {
        for request in [
            signed_request(SignedRequest {
                omit_timestamp: true,
                ..Default::default()
            }),
            signed_request(SignedRequest {
                omit_signature: true,
                ..Default::default()
            }),
        ] {
            let error = verify_slack_request(&request, &hmac_options())
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("missing Slack signature headers"), "{error}");
        }
    }

    #[tokio::test]
    async fn rejects_when_neither_signing_secret_nor_verifier_is_configured() {
        let request = signed_request(SignedRequest::default());
        let error = verify_slack_request(
            &request,
            &SlackVerifyOptions {
                signing_secret: None,
                webhook_verifier: None,
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("missing signing secret"), "{error}");
    }

    #[tokio::test]
    async fn accepts_older_timestamps_when_a_wider_skew_is_supplied() {
        let body = "{}".to_string();
        let request = signed_request(SignedRequest {
            body: body.clone(),
            timestamp: Some(now().timestamp() - 60 * 30),
            ..Default::default()
        });
        let verified = verify_slack_request(
            &request,
            &SlackVerifyOptions {
                max_skew_seconds: Some(60 * 60),
                ..hmac_options()
            },
        )
        .await
        .unwrap();
        assert_eq!(verified, body);
    }

    #[tokio::test]
    async fn returns_the_raw_body_verbatim() {
        let body = r#"{"hello":"world","unicode":"é"}"#.to_string();
        let request = signed_request(SignedRequest {
            body: body.clone(),
            ..Default::default()
        });
        assert_eq!(
            verify_slack_request(&request, &hmac_options())
                .await
                .unwrap(),
            body
        );
    }

    // verifySlackRequest — caller-supplied verifier path

    fn verifier(
        outcome: Result<SlackWebhookVerifierOutcome, &'static str>,
        calls: Arc<AtomicUsize>,
    ) -> SlackWebhookVerifier {
        Arc::new(move |_request, _body| {
            calls.fetch_add(1, Ordering::SeqCst);
            let outcome = outcome.clone();
            Box::pin(async move { outcome.map_err(BoxError::from) })
        })
    }

    fn unsigned_request(body: &str) -> ChannelRequest {
        ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/slack").unwrap(),
        )
        .with_header("content-type", "application/json")
        .with_body(body.as_bytes().to_vec())
    }

    #[tokio::test]
    async fn delegates_to_the_webhook_verifier_and_skips_the_hmac_check() {
        let calls = Arc::new(AtomicUsize::new(0));
        let body = r#"{"type":"event_callback"}"#;
        let verified = verify_slack_request(
            &unsigned_request(body),
            &SlackVerifyOptions {
                signing_secret: None,
                webhook_verifier: Some(verifier(
                    Ok(SlackWebhookVerifierOutcome::Accept),
                    calls.clone(),
                )),
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap();
        assert_eq!(verified, body);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn propagates_the_rejection_when_the_webhook_verifier_throws() {
        let calls = Arc::new(AtomicUsize::new(0));
        let error = verify_slack_request(
            &unsigned_request("{}"),
            &SlackVerifyOptions {
                signing_secret: None,
                webhook_verifier: Some(verifier(Err("not authorized"), calls)),
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("not authorized"), "{error}");
    }

    #[tokio::test]
    async fn rejects_when_the_webhook_verifier_returns_a_falsy_value() {
        let calls = Arc::new(AtomicUsize::new(0));
        let error = verify_slack_request(
            &unsigned_request("{}"),
            &SlackVerifyOptions {
                signing_secret: None,
                webhook_verifier: Some(verifier(Ok(SlackWebhookVerifierOutcome::Reject), calls)),
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("verifier rejected"), "{error}");
    }

    #[tokio::test]
    async fn substitutes_the_body_when_the_webhook_verifier_returns_a_string() {
        let canonicalized = r#"{"type":"event_callback","canonicalized":true}"#;
        let calls = Arc::new(AtomicUsize::new(0));
        let verified = verify_slack_request(
            &unsigned_request(r#"{"type":"event_callback","raw":true}"#),
            &SlackVerifyOptions {
                signing_secret: None,
                webhook_verifier: Some(verifier(
                    Ok(SlackWebhookVerifierOutcome::AcceptWithBody(
                        canonicalized.to_string(),
                    )),
                    calls,
                )),
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap();
        assert_eq!(verified, canonicalized);
    }

    #[tokio::test]
    async fn prefers_the_verifier_over_an_available_signing_secret() {
        let calls = Arc::new(AtomicUsize::new(0));
        let body = "{}".to_string();
        let request = signed_request(SignedRequest {
            body: body.clone(),
            secret: Some("totally-wrong-secret".to_string()),
            ..Default::default()
        });
        let verified = verify_slack_request(
            &request,
            &SlackVerifyOptions {
                signing_secret: Some(SECRET.to_string()),
                webhook_verifier: Some(verifier(
                    Ok(SlackWebhookVerifierOutcome::Accept),
                    calls.clone(),
                )),
                max_skew_seconds: None,
                clock: clock(),
            },
        )
        .await
        .unwrap();
        assert_eq!(verified, body);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
