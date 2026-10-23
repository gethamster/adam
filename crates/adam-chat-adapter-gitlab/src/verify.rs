use adam_channel::http::ChannelRequest;
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subtle::ConstantTimeEq;

pub type GitLabAsyncWebhookVerifier = Arc<
    dyn for<'a> Fn(
            &'a ChannelRequest,
        )
            -> futures::future::BoxFuture<'a, Result<bool, adam_chat_adapter::BoxError>>
        + Send
        + Sync,
>;

pub type GitLabWebhookVerifier = Arc<dyn Fn(&ChannelRequest) -> bool + Send + Sync>;

/// A configured custom verifier replaces token verification. Credentials are deliberately
/// excluded from Debug implementations and from diagnostic errors.
#[derive(Clone)]
pub enum GitLabWebhookVerification {
    Secret(String),
    SigningKey([u8; 32]),
    /// Prefer a supplied signature; a failed signature never falls back to the shared secret.
    Tokens {
        secret: String,
        signing_key: [u8; 32],
    },
    Custom(GitLabWebhookVerifier),
    AsyncCustom(GitLabAsyncWebhookVerifier),
}

impl GitLabWebhookVerification {
    pub fn from_signing_token(token: &str) -> Result<Self, crate::GitLabError> {
        Ok(Self::SigningKey(Self::decode_signing_token(token)?))
    }
    pub(crate) fn decode_signing_token(token: &str) -> Result<[u8; 32], crate::GitLabError> {
        let encoded = token.strip_prefix("whsec_").unwrap_or(token);
        STANDARD
            .decode(encoded)
            .ok()
            .and_then(|key| key.try_into().ok())
            .ok_or(crate::GitLabError::InvalidConfiguration)
    }

    pub async fn verify(&self, request: &ChannelRequest, now: i64) -> bool {
        use futures::FutureExt;
        if let Self::AsyncCustom(verify) = self {
            let Ok(future) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| verify(request)))
            else {
                return false;
            };
            return std::panic::AssertUnwindSafe(future)
                .catch_unwind()
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(false);
        }
        self.verify_at(request, now)
    }

    pub fn verify_at(&self, request: &ChannelRequest, now: i64) -> bool {
        match self {
            Self::AsyncCustom(_) => false,
            Self::Custom(verify) => {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| verify(request)))
                    .unwrap_or(false)
            }
            Self::Tokens {
                secret,
                signing_key,
            } => {
                if request.header("webhook-signature").is_some() {
                    Self::SigningKey(*signing_key).verify_at(request, now)
                } else {
                    Self::Secret(secret.clone()).verify_at(request, now)
                }
            }
            Self::Secret(secret) => request.header("x-gitlab-token").is_some_and(|received| {
                !secret.is_empty()
                    && bool::from(
                        Sha256::digest(secret.as_bytes())
                            .ct_eq(&Sha256::digest(received.as_bytes())),
                    )
            }),
            Self::SigningKey(key) => {
                let (Some(id), Some(timestamp), Some(signatures)) = (
                    request.header("webhook-id"),
                    request.header("webhook-timestamp"),
                    request.header("webhook-signature"),
                ) else {
                    return false;
                };
                if id.is_empty()
                    || timestamp
                        .parse::<i64>()
                        .ok()
                        .is_none_or(|time| now.abs_diff(time) > 300)
                {
                    return false;
                }
                let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(key) else {
                    return false;
                };
                mac.update(id.as_bytes());
                mac.update(b".");
                mac.update(timestamp.as_bytes());
                mac.update(b".");
                mac.update(&request.body);
                signatures.split_whitespace().any(|signature| {
                    signature
                        .strip_prefix("v1,")
                        .and_then(|s| STANDARD.decode(s).ok())
                        .is_some_and(|bytes| mac.clone().verify_slice(&bytes).is_ok())
                })
            }
        }
    }
}
