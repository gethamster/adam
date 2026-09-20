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

/// Verifies `linq-signature: hex(hmac_sha256(signing_secret, body))` (eve's direct-delivery
/// path, when `credentials.signingSecret` is configured and no `webhookVerifier` override or
/// trusted forwarder is in play).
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

/// A verifier that trusts every request. Used only when the channel is deliberately configured
/// with neither a signing secret nor an explicit verifier — eve instead defaults to
/// `vercelOidc()` in that case; adam's equivalent trusted-forwarder verifier lives in
/// `adam-channel-auth` and channel authors should wire it in explicitly (see
/// `adam-channel-linq`'s `normalize_credentials`).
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
