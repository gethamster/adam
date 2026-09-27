//! Ports eve's `public/channels/linear/verify.ts`.
//!
//! eve-only: "rejects invalid maxSkewMs values (%s)" (`it.each([NaN, Infinity, -1])`) — already
//! unrepresentable, since `LinearVerifyOptions::max_skew_ms` is `Option<u64>` and rejects
//! NaN/Infinity/-1 at the type level.

use std::sync::Arc;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::BoxError;
use crate::BoxFuture;
use crate::auth::{LinearWebhookSecret, resolve_linear_webhook_secret};
use crate::clock::Clock;
use crate::env::{SharedEnv, process_env};
use adam_channel::http::ChannelRequest;

/// Header Linear signs webhook deliveries with (`linear-signature`, lowercase on the wire).
const LINEAR_SIGNATURE_HEADER: &str = "linear-signature";

/// Outcome of a caller-supplied [`LinearWebhookVerifier`].
///
/// Mirrors eve's `unknown | Promise<unknown>` contract: "throw / reject / return falsy" rejects
/// the request, returning a string accepts the request and replaces the raw body with that
/// string, and any other truthy return accepts the request with the original body.
pub enum LinearWebhookVerifierOutcome {
    /// The verifier rejected the request outright (eve: falsy return).
    Rejected,
    /// The verifier accepted the request and the body should be replaced with this value (eve:
    /// a string return).
    AcceptedWithBody(String),
    /// The verifier accepted the request; keep the original raw body (eve: any other truthy
    /// return).
    Accepted,
}

/// Caller-supplied inbound webhook verifier. Use it as an alternative to Linear's HMAC secret,
/// for example when a trusted proxy authenticates the request before it reaches eve.
pub type LinearWebhookVerifier = Arc<
    dyn Fn(
            ChannelRequest,
            String,
        ) -> BoxFuture<'static, Result<LinearWebhookVerifierOutcome, BoxError>>
        + Send
        + Sync,
>;

/// Options for [`verify_linear_request`].
#[derive(Clone)]
pub struct LinearVerifyOptions {
    /// Max allowed webhook timestamp skew in milliseconds. Defaults to 60s.
    pub max_skew_ms: Option<u64>,
    pub webhook_secret: Option<LinearWebhookSecret>,
    pub webhook_verifier: Option<LinearWebhookVerifier>,
    /// Environment-variable source for `webhook_secret`'s `LINEAR_WEBHOOK_SECRET` fallback.
    /// Defaults to the real process environment.
    pub env: SharedEnv,
}

impl Default for LinearVerifyOptions {
    fn default() -> Self {
        Self {
            max_skew_ms: None,
            webhook_secret: None,
            webhook_verifier: None,
            env: process_env(),
        }
    }
}

/// Verifies a Linear webhook request and returns its raw body.
pub async fn verify_linear_request(
    request: ChannelRequest,
    options: &LinearVerifyOptions,
    clock: &dyn Clock,
) -> Result<String, BoxError> {
    let body = request
        .text()
        .map_err(|error| -> BoxError {
            format!("linearChannel: request body is not valid UTF-8: {error}").into()
        })?
        .to_string();

    if let Some(verifier) = &options.webhook_verifier {
        return match verifier(request.clone(), body.clone()).await? {
            LinearWebhookVerifierOutcome::Rejected => {
                Err("linearChannel: inbound webhook verifier rejected the request.".into())
            }
            LinearWebhookVerifierOutcome::AcceptedWithBody(replacement) => Ok(replacement),
            LinearWebhookVerifierOutcome::Accepted => Ok(body),
        };
    }

    let secret =
        resolve_linear_webhook_secret(options.webhook_secret.as_ref(), options.env.as_ref())
            .await?;
    let signature_header = request.header(LINEAR_SIGNATURE_HEADER).unwrap_or("");
    if signature_header.is_empty() {
        return Err("linearChannel: inbound request missing Linear-Signature.".into());
    }

    let expected = sign_linear_webhook_body(&body, &secret);
    if !constant_time_compare(&expected, signature_header) {
        return Err("linearChannel: inbound request signature mismatch.".into());
    }

    verify_webhook_timestamp(&body, options.max_skew_ms.unwrap_or(60_000), clock)?;
    Ok(body)
}

/// Signs a raw Linear webhook body for tests and local fixtures.
pub fn sign_linear_webhook_body(body: &str, secret: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts a key of any size");
    mac.update(body.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn verify_webhook_timestamp(
    body: &str,
    max_skew_ms: u64,
    clock: &dyn Clock,
) -> Result<(), BoxError> {
    // `max_skew_ms` is `u64` so it can never be negative or non-finite; eve's runtime check
    // (`Number.isFinite(maxSkewMs) && maxSkewMs >= 0`) is therefore encoded in the type itself
    // here rather than as a runtime branch.
    let parsed: serde_json::Value = serde_json::from_str(body).map_err(|_| -> BoxError {
        "linearChannel: inbound request body is not valid JSON.".into()
    })?;

    let timestamp = parsed
        .as_object()
        .and_then(|object| object.get("webhookTimestamp"))
        .and_then(serde_json::Value::as_f64);
    let Some(timestamp) = timestamp else {
        return Err("linearChannel: inbound request missing webhookTimestamp.".into());
    };

    let now = clock.now().timestamp_millis() as f64;
    if (now - timestamp).abs() > max_skew_ms as f64 {
        return Err("linearChannel: inbound request timestamp outside allowed skew.".into());
    }
    Ok(())
}

/// Constant-time signature comparison (`timingSafeEqual`, guarded against length mismatches the
/// way eve's `constantTimeCompare` is).
fn constant_time_compare(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FixedClock;
    use chrono::{DateTime, Utc};
    use http::Method;
    use url::Url;

    const SECRET: &str = "linear-secret";

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn signed_request(
        payload_extra: serde_json::Value,
        secret: &str,
        signature: Option<&str>,
        omit_signature: bool,
    ) -> ChannelRequest {
        let mut payload = serde_json::json!({
            "type": "AgentSessionEvent",
            "webhookTimestamp": now().timestamp_millis(),
        });
        if let (Some(extra), Some(payload_obj)) =
            (payload_extra.as_object(), payload.as_object_mut())
        {
            for (key, value) in extra {
                payload_obj.insert(key.clone(), value.clone());
            }
        }
        let body = serde_json::to_string(&payload).unwrap();
        let mut request = ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/linear").unwrap(),
        )
        .with_header("content-type", "application/json")
        .with_body(body.clone().into_bytes());
        if !omit_signature {
            let sig = signature
                .map(str::to_string)
                .unwrap_or_else(|| sign_linear_webhook_body(&body, secret));
            request = request.with_header(LINEAR_SIGNATURE_HEADER, &sig);
        }
        request
    }

    #[tokio::test]
    async fn returns_the_raw_body_when_the_signature_and_timestamp_are_valid() {
        let request = signed_request(serde_json::json!({}), SECRET, None, false);
        let options = LinearVerifyOptions {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        };
        let body = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap();
        assert!(body.contains("\"AgentSessionEvent\""));
    }

    #[tokio::test]
    async fn rejects_when_the_signature_was_computed_with_another_secret() {
        let request = signed_request(serde_json::json!({}), "wrong-secret", None, false);
        let options = LinearVerifyOptions {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        };
        let error = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("signature mismatch"));
    }

    #[tokio::test]
    async fn rejects_when_the_signature_header_is_missing() {
        let request = signed_request(serde_json::json!({}), SECRET, None, true);
        let options = LinearVerifyOptions {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        };
        let error = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing Linear-Signature"));
    }

    #[tokio::test]
    async fn rejects_stale_webhook_timestamps() {
        let stale = now() - chrono::Duration::milliseconds(120_000);
        let request = signed_request(
            serde_json::json!({ "webhookTimestamp": stale.timestamp_millis() }),
            SECRET,
            None,
            false,
        );
        let options = LinearVerifyOptions {
            webhook_secret: Some(SECRET.into()),
            ..Default::default()
        };
        let error = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("timestamp outside allowed skew"));
    }

    #[tokio::test]
    async fn uses_webhook_verifier_instead_of_hmac_when_supplied() {
        let request = signed_request(serde_json::json!({}), "wrong-secret", None, false);
        let options = LinearVerifyOptions {
            webhook_secret: Some(SECRET.into()),
            webhook_verifier: Some(Arc::new(|_req, _body| {
                Box::pin(async { Ok(LinearWebhookVerifierOutcome::Accepted) })
            })),
            ..Default::default()
        };
        let body = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap();
        assert!(body.contains("\"AgentSessionEvent\""));
    }

    #[tokio::test]
    async fn webhook_verifier_can_replace_the_body() {
        let request = signed_request(serde_json::json!({}), SECRET, None, false);
        let options = LinearVerifyOptions {
            webhook_verifier: Some(Arc::new(|_req, _body| {
                Box::pin(async {
                    Ok(LinearWebhookVerifierOutcome::AcceptedWithBody(
                        "replaced".into(),
                    ))
                })
            })),
            ..Default::default()
        };
        let body = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap();
        assert_eq!(body, "replaced");
    }

    #[tokio::test]
    async fn webhook_verifier_rejection_is_an_error() {
        let request = signed_request(serde_json::json!({}), SECRET, None, false);
        let options = LinearVerifyOptions {
            webhook_verifier: Some(Arc::new(|_req, _body| {
                Box::pin(async { Ok(LinearWebhookVerifierOutcome::Rejected) })
            })),
            ..Default::default()
        };
        let error = verify_linear_request(request, &options, &FixedClock(now()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("verifier rejected"));
    }

    #[test]
    fn sign_linear_webhook_body_is_deterministic() {
        let a = sign_linear_webhook_body("{}", SECRET);
        let b = sign_linear_webhook_body("{}", SECRET);
        assert_eq!(a, b);
        assert_ne!(a, sign_linear_webhook_body("{}", "other-secret"));
    }
}
