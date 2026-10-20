//! Inbound webhook verification: a signing-secret HMAC verifier for webhooks Linq delivers
//! directly, or a caller-supplied trusted-forwarder verifier (`vercelOidc()` in eve) for webhooks
//! relayed by a provider such as Vercel Connect (`LinqWebhookVerifier`).

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use adam_channel::http::ChannelRequest;

use crate::BoxError;

/// Header carrying the hex-encoded HMAC-SHA256 signature of the raw request body, computed with
/// the channel's signing secret.
pub const LINQ_SIGNATURE_HEADER: &str = "linq-signature";

/// Verifies an inbound Linq webhook request before its body is trusted (`LinqWebhookVerifier`).
#[async_trait]
pub trait LinqWebhookVerifier: Send + Sync {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError>;
}

/// The Standard Webhooks scheme used by the frozen Linq adapter and SDK. The delivery ID,
/// timestamp and exact bytes all participate in the signature; clock skew is bounded to 5 min.
pub struct StandardWebhookVerifier {
    pub signing_secret: String,
}
impl StandardWebhookVerifier {
    pub fn verify_at(&self, request: &ChannelRequest, now: i64) -> bool {
        use base64::{
            Engine,
            engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
        };
        let secret = self
            .signing_secret
            .strip_prefix("whsec_")
            .unwrap_or(&self.signing_secret);
        let key = STANDARD
            .decode(secret)
            .or_else(|_| STANDARD_NO_PAD.decode(secret))
            .or_else(|_| URL_SAFE.decode(secret))
            .or_else(|_| URL_SAFE_NO_PAD.decode(secret));
        let Ok(key) = key else { return false };
        if key.len() < 16 {
            return false;
        }
        let Some(id) = request.header("webhook-id").filter(|id| !id.is_empty()) else {
            return false;
        };
        let Some(timestamp) = request.header("webhook-timestamp") else {
            return false;
        };
        let Ok(epoch) = timestamp.parse::<i64>() else {
            return false;
        };
        if now.abs_diff(epoch) > 300 {
            return false;
        }
        let Some(signatures) = request.header("webhook-signature") else {
            return false;
        };
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(&key) else {
            return false;
        };
        mac.update(id.as_bytes());
        mac.update(b".");
        mac.update(timestamp.as_bytes());
        mac.update(b".");
        mac.update(&request.body);
        signatures
            .split_whitespace()
            .filter_map(|signature| signature.strip_prefix("v1,"))
            .filter_map(|signature| STANDARD.decode(signature).ok())
            .any(|signature| mac.clone().verify_slice(&signature).is_ok())
    }
}
#[async_trait]
impl LinqWebhookVerifier for StandardWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError> {
        Ok(self.verify_at(request, chrono::Utc::now().timestamp()))
    }
}

pub(crate) struct RejectUnconfiguredVerifier;
#[async_trait]
impl LinqWebhookVerifier for RejectUnconfiguredVerifier {
    async fn verify(&self, _: &ChannelRequest) -> Result<bool, BoxError> {
        Ok(false)
    }
}

/// Legacy body-only verifier from the original native port. Kept for callers that explicitly
/// use that forwarding contract. Direct Linq deliveries use [`StandardWebhookVerifier`].
pub struct HmacWebhookVerifier {
    pub signing_secret: String,
}

#[async_trait]
impl LinqWebhookVerifier for HmacWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError> {
        let Some(provided) = request.header(LINQ_SIGNATURE_HEADER) else {
            return Ok(false);
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(self.signing_secret.as_bytes())
            .map_err(|error| Box::new(error) as BoxError)?;
        mac.update(&request.body);
        let expected = hex::encode(mac.finalize().into_bytes());
        Ok(constant_time_eq(provided.as_bytes(), expected.as_bytes()))
    }
}

/// A verifier that trusts every request, for callers that deliberately want no inbound
/// verification. `adam-channel-linq` no longer falls back to this: when the channel is
/// configured with neither a signing secret nor an explicit verifier, it now defaults to
/// `adam-channel-auth`'s Vercel OIDC trusted-forwarder verifier, matching eve's `vercelOidc()`
/// default (`linqChannel.ts`).
pub struct AlwaysTrustVerifier;

#[async_trait]
impl LinqWebhookVerifier for AlwaysTrustVerifier {
    async fn verify(&self, _request: &ChannelRequest) -> Result<bool, BoxError> {
        Ok(true)
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn standard_webhooks_bind_delivery_timestamp_and_raw_body() {
        use base64::Engine;
        let key = [7u8; 32];
        let secret = format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode(key)
        );
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(b"event.1000.{}");
        let signature =
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("http://localhost/linq").unwrap(),
        )
        .with_header("webhook-id", "event")
        .with_header("webhook-timestamp", "1000")
        .with_header("webhook-signature", &format!("v1,{signature}"))
        .with_body(b"{}".to_vec());
        let verifier = StandardWebhookVerifier {
            signing_secret: secret,
        };
        assert!(verifier.verify_at(&request, 1000));
        assert!(!verifier.verify_at(&request, 1301));
        assert!(!verifier.verify_at(&request, 699));
        assert!(!verifier.verify_at(&request.with_body(b"{\"changed\":true}".to_vec()), 1000));
    }

    fn signed_request(secret: &str, body: &[u8]) -> ChannelRequest {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body);
        let signature = hex::encode(mac.finalize().into_bytes());
        ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        )
        .with_header(LINQ_SIGNATURE_HEADER, &signature)
        .with_body(Bytes::copy_from_slice(body))
    }

    #[tokio::test]
    async fn accepts_a_correctly_signed_request() {
        let verifier = HmacWebhookVerifier {
            signing_secret: "secret".into(),
        };
        let request = signed_request("secret", b"{\"text\":\"hi\"}");
        assert!(verifier.verify(&request).await.unwrap());
    }

    #[tokio::test]
    async fn rejects_a_wrong_signature_or_missing_header() {
        let verifier = HmacWebhookVerifier {
            signing_secret: "secret".into(),
        };
        let mut tampered = signed_request("secret", b"{\"text\":\"hi\"}");
        tampered.body = Bytes::from_static(b"{\"text\":\"tampered\"}");
        assert!(!verifier.verify(&tampered).await.unwrap());

        let unsigned = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        assert!(!verifier.verify(&unsigned).await.unwrap());
    }
}
