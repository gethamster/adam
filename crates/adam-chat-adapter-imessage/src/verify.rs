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

/// Verifies `photon-signature: hex(hmac_sha256(webhook_secret, body))`, eve's
/// `webhookSecret`/`IMESSAGE_WEBHOOK_SECRET` path.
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
