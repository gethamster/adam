//! Inbound webhook verification for Photon: a signing-secret HMAC verifier, or a caller-supplied
//! trusted-forwarder verifier (`iMessageWebhookVerifier`).

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use adam_channel::http::ChannelRequest;

use crate::BoxError;

/// Header carrying the hex-encoded HMAC-SHA256 signature of the raw request body
/// (`SPECTRUM_SIGNATURE_HEADER`, verified against `@photon-ai/chat-adapter-imessage`'s
/// `index.js`: Photon's iMessage transport is Spectrum, so it signs with Spectrum's header, not
/// a Photon-branded one).
pub const IMESSAGE_SIGNATURE_HEADER: &str = "x-spectrum-signature";

/// Verifies an inbound Photon webhook request before its body is trusted
/// (`iMessageWebhookVerifier`).
#[async_trait]
pub trait IMessageWebhookVerifier: Send + Sync {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError>;
}

/// Spectrum's versioned, timestamp-bound webhook signature from the pinned Photon adapter.
pub struct SpectrumWebhookVerifier {
    pub webhook_secret: String,
}
impl SpectrumWebhookVerifier {
    pub fn verify_at(&self, request: &ChannelRequest, now: i64) -> bool {
        if self.webhook_secret.is_empty() {
            return false;
        }
        let Some(timestamp) = request.header("x-spectrum-timestamp") else {
            return false;
        };
        let Ok(epoch) = timestamp.parse::<i64>() else {
            return false;
        };
        if now.abs_diff(epoch) > 300 {
            return false;
        }
        let Some(signature) = request
            .header(IMESSAGE_SIGNATURE_HEADER)
            .and_then(|value| value.strip_prefix("v0="))
        else {
            return false;
        };
        let Ok(signature) = hex::decode(signature) else {
            return false;
        };
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(self.webhook_secret.as_bytes()) else {
            return false;
        };
        mac.update(b"v0:");
        mac.update(timestamp.as_bytes());
        mac.update(b":");
        mac.update(&request.body);
        mac.verify_slice(&signature).is_ok()
    }
}
#[async_trait]
impl IMessageWebhookVerifier for SpectrumWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError> {
        Ok(self.verify_at(request, chrono::Utc::now().timestamp()))
    }
}

pub(crate) struct RejectUnconfiguredVerifier;
#[async_trait]
impl IMessageWebhookVerifier for RejectUnconfiguredVerifier {
    async fn verify(&self, _: &ChannelRequest) -> Result<bool, BoxError> {
        Ok(false)
    }
}

/// Legacy body-only verifier from the original native port. Explicit callers retain their
/// forwarding contract; direct Photon deliveries use [`SpectrumWebhookVerifier`].
pub struct HmacWebhookVerifier {
    pub webhook_secret: String,
}

#[async_trait]
impl IMessageWebhookVerifier for HmacWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, BoxError> {
        let Some(provided) = request.header(IMESSAGE_SIGNATURE_HEADER) else {
            return Ok(false);
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(self.webhook_secret.as_bytes())
            .map_err(|error| Box::new(error) as BoxError)?;
        mac.update(&request.body);
        let expected = hex::encode(mac.finalize().into_bytes());
        Ok(constant_time_eq(provided.as_bytes(), expected.as_bytes()))
    }
}

/// A verifier that trusts every request, for callers that deliberately want no inbound
/// verification. `adam-channel-photon` no longer falls back to this: when the channel is
/// configured with neither a webhook secret nor an explicit verifier, it now defaults to
/// `adam-channel-auth`'s Vercel OIDC trusted-forwarder verifier, matching eve's `vercelOidc()`
/// default (`photonIMessageChannel.ts`).
pub struct AlwaysTrustVerifier;

#[async_trait]
impl IMessageWebhookVerifier for AlwaysTrustVerifier {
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

    #[test]
    fn spectrum_signature_includes_version_timestamp_and_exact_body() {
        let mut mac = Hmac::<Sha256>::new_from_slice(b"test-secret").unwrap();
        mac.update(b"v0:1000:{}");
        let signature = format!("v0={}", hex::encode(mac.finalize().into_bytes()));
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("http://localhost/photon").unwrap(),
        )
        .with_header("x-spectrum-timestamp", "1000")
        .with_header(IMESSAGE_SIGNATURE_HEADER, &signature)
        .with_body(b"{}".to_vec());
        let verifier = SpectrumWebhookVerifier {
            webhook_secret: "test-secret".into(),
        };
        assert!(verifier.verify_at(&request, 1000));
        assert!(!verifier.verify_at(&request, 1301));
        assert!(!verifier.verify_at(&request, 699));
        assert!(!verifier.verify_at(&request.with_body(b"{\"changed\":true}".to_vec()), 1000));
    }
    use bytes::Bytes;

    fn signed_request(secret: &str, body: &[u8]) -> ChannelRequest {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body);
        let signature = hex::encode(mac.finalize().into_bytes());
        ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/photon").unwrap(),
        )
        .with_header(IMESSAGE_SIGNATURE_HEADER, &signature)
        .with_body(Bytes::copy_from_slice(body))
    }

    #[tokio::test]
    async fn accepts_a_correctly_signed_request() {
        let verifier = HmacWebhookVerifier {
            webhook_secret: "secret".into(),
        };
        let request = signed_request("secret", b"{\"text\":\"hi\"}");
        assert!(verifier.verify(&request).await.unwrap());
    }

    #[tokio::test]
    async fn rejects_a_wrong_signature() {
        let verifier = HmacWebhookVerifier {
            webhook_secret: "secret".into(),
        };
        let mut tampered = signed_request("secret", b"{\"text\":\"hi\"}");
        tampered.body = Bytes::from_static(b"{\"text\":\"tampered\"}");
        assert!(!verifier.verify(&tampered).await.unwrap());
    }
}
