//! Backing code for `docs/channels/photon.md`.

use std::sync::Arc;

use adam::channels::photon::{
    PhotonIMessageChannelConfig, default_photon_auth, photon_imessage_channel,
};
use adam_channel::compiled_channel::Channel;
use adam_chat_adapter_imessage::client::IMessageCredentials;

/// `agent/channels/photon.rs`: reads the Photon project id/secret from the environment on every
/// outbound call (eve's lazy-credential-resolver equivalent) and the webhook secret from
/// `IMESSAGE_WEBHOOK_SECRET`, falling back to `AlwaysTrustVerifier` with a loud warning when
/// neither a secret nor an explicit verifier is supplied.
pub fn photon_channel_env_credentials() -> Channel {
    let credentials: adam_chat_adapter_imessage::adapter::IMessageCredentialProvider =
        Arc::new(|| {
            Box::pin(async move {
                let project_id = std::env::var("IMESSAGE_PROJECT_ID")
                    .map_err(|_| "IMESSAGE_PROJECT_ID is required".to_string())?;
                let project_secret = std::env::var("IMESSAGE_PROJECT_SECRET")
                    .map_err(|_| "IMESSAGE_PROJECT_SECRET is required".to_string())?;
                Ok(IMessageCredentials {
                    project_id,
                    project_secret,
                })
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<
                                    IMessageCredentials,
                                    adam_chat_adapter_imessage::BoxError,
                                >,
                            > + Send,
                    >,
                >
        });

    photon_imessage_channel(PhotonIMessageChannelConfig {
        credentials,
        on_message: None,
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
        webhook_secret: std::env::var("IMESSAGE_WEBHOOK_SECRET")
            .ok()
            .map(Into::into),
        webhook_verifier: None,
        base_url: None,
    })
}

/// Ignores messages from other bots and adds sender context, mirroring eve's `onMessage`
/// example. `default_photon_auth` derives the session auth from the message author.
pub fn photon_channel_with_on_message() -> Channel {
    let credentials: adam_chat_adapter_imessage::adapter::IMessageCredentialProvider =
        Arc::new(|| {
            Box::pin(async move {
                Ok(IMessageCredentials {
                    project_id: "example-project".to_string(),
                    project_secret: "example-secret".to_string(),
                })
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<
                                    IMessageCredentials,
                                    adam_chat_adapter_imessage::BoxError,
                                >,
                            > + Send,
                    >,
                >
        });

    photon_imessage_channel(PhotonIMessageChannelConfig {
        credentials,
        on_message: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                if message.author.is_bot.is_true() {
                    return None;
                }
                Some(adam::channels::photon::PhotonInboundResult {
                    auth: None,
                    context: vec![format!("The sender is {}.", message.author.full_name)],
                    title: None,
                })
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Option<adam::channels::photon::PhotonInboundResult>,
                            > + Send,
                    >,
                >
        })),
        route: None,
        turn_policy: None,
        user_name: Some("my-agent".to_string()),
        webhook_secret: Some("whsec_example".into()),
        webhook_verifier: None,
        base_url: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = photon_channel_env_credentials();
        let _ = photon_channel_with_on_message();
        // Keep `default_photon_auth` referenced so the compiler flags it if the port removes it.
        let message = adam_chat_adapter::message::Message::default();
        let _ = default_photon_auth(&message);
    }
}
