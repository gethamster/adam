//! Backing code for `docs/channels/linq.md`.
//!
//! `adam::channels::linq::linq_channel` is a synchronous `fn(LinqChannelConfig) -> Channel`, like
//! eve's `linqChannel`: credential values resolve lazily, so the module can export it directly.

use std::sync::Arc;

use adam::channels::linq::{
    LinqChannelConfig, LinqChannelCredentials, LinqCredentialValue, LinqInboundResult, linq_channel,
};
use adam_channel::compiled_channel::Channel;
use adam_protocol::TurnPolicy;

/// `agent/channels/linq.rs`: portable credentials read from `LINQ_API_KEY` /
/// `LINQ_WEBHOOK_SECRET`, mirroring eve's "other hosts" configuration.
pub fn linq_channel_env_credentials() -> Channel {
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
}

/// Ignores messages from bot authors and adds sender context instead of dispatching with the
/// default auth, mirroring eve's `onMessage` example.
pub fn linq_channel_with_on_message() -> Channel {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = linq_channel_env_credentials();
        let _ = linq_channel_with_on_message();
    }
}
