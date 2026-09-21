//! Backing code for `docs/channels/linq.md`.
//!
//! `adam_channel_linq::linq_channel` is `async fn(LinqChannelConfig) -> Channel` (it eagerly
//! resolves the signing secret to build the inbound HMAC verifier before returning). `adam::export!`
//! expands to a synchronous `fn() -> adam::Export`, so today `agent/channels/linq.rs` needs a
//! small blocking shim around the async constructor; there is no sync `try_linq_channel`
//! equivalent yet. The functions below are exercised with `#[tokio::test]` instead of a plain
//! `#[test]` for that reason.

use std::sync::Arc;

use adam_channel::compiled_channel::Channel;
use adam_channel_linq::{
    LinqChannelConfig, LinqChannelCredentials, LinqCredentialValue, LinqInboundResult, linq_channel,
};
use adam_protocol::TurnPolicy;

/// `agent/channels/linq.rs`: portable credentials read from `LINQ_API_KEY` /
/// `LINQ_WEBHOOK_SECRET`, mirroring eve's "other hosts" configuration.
pub async fn linq_channel_env_credentials() -> Channel {
    linq_channel(LinqChannelConfig {
        base_url: None,
        credentials: Some(LinqChannelCredentials {
            api_key: std::env::var("LINQ_API_KEY")
                .ok()
                .map(LinqCredentialValue::from),
            signing_secret: std::env::var("LINQ_WEBHOOK_SECRET")
                .ok()
                .map(LinqCredentialValue::from),
            webhook_verifier: None,
        }),
        on_message: None,
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
    })
    .await
}

/// Ignores messages from bot authors and adds sender context instead of dispatching with the
/// default auth, mirroring eve's `onMessage` example.
pub async fn linq_channel_with_on_message() -> Channel {
    linq_channel(LinqChannelConfig {
        base_url: None,
        credentials: Some(LinqChannelCredentials {
            api_key: Some(LinqCredentialValue::from("example-api-key")),
            signing_secret: Some(LinqCredentialValue::from("example-signing-secret")),
            webhook_verifier: None,
        }),
        on_message: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                if message.author.is_bot.is_true() {
                    return None;
                }
                Some(LinqInboundResult {
                    auth: None,
                    context: vec![format!("The sender is {}.", message.author.full_name)],
                    title: None,
                })
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Option<LinqInboundResult>> + Send>,
                >
        })),
        route: Some("/eve/v1/linq".to_string()),
        turn_policy: Some(TurnPolicy::Queue),
        user_name: Some("my-agent".to_string()),
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn channels_build() {
        let _ = linq_channel_env_credentials().await;
        let _ = linq_channel_with_on_message().await;
    }
}
