//! Backing code for `docs/channels/telegram.md`.

use adam::channels::telegram::channel::{TelegramChannelConfig, TelegramChannelCredentials};
use adam::channels::telegram::defaults::default_telegram_auth;
use adam::channels::telegram::telegram_channel;
use adam_channel::compiled_channel::Channel;
use adam_channel::upload_policy::{AllowedMediaTypes, UploadPolicyInput};

type TelegramChannel = Channel;

/// `agent/channels/telegram.rs`: bot token and webhook secret resolved from
/// `TELEGRAM_BOT_TOKEN` / `TELEGRAM_WEBHOOK_SECRET_TOKEN` at request time.
pub fn telegram_channel_env_credentials() -> TelegramChannel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        ..Default::default()
    })
}

/// Explicit credentials instead of environment variables.
pub fn telegram_channel_explicit_credentials() -> TelegramChannel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        credentials: TelegramChannelCredentials {
            bot_token: Some("123456:example-token".into()),
            webhook_secret_token: Some("example-secret".into()),
            webhook_verifier: None,
        },
        ..Default::default()
    })
}

/// Restricts inbound attachments to images and PDFs under 10 MB, mirroring eve's
/// `uploadPolicy` example.
pub fn telegram_channel_with_upload_policy() -> TelegramChannel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        upload_policy: UploadPolicyInput::Partial {
            max_bytes: Some(10 * 1024 * 1024),
            allowed_media_types: Some(AllowedMediaTypes::List(vec![
                "image/*".to_string(),
                "application/pdf".to_string(),
            ])),
        },
        ..Default::default()
    })
}

/// A custom `on_message` hook built on `default_telegram_auth`.
pub fn telegram_channel_with_on_message() -> TelegramChannel {
    telegram_channel(TelegramChannelConfig {
        bot_username: Some("my_bot".to_string()),
        on_message: Some(std::sync::Arc::new(|_ctx, message| {
            Box::pin(async move {
                Ok(default_telegram_auth(&message).map(|auth| {
                    adam::channels::telegram::channel::TelegramInboundResult {
                        auth: Some(auth),
                        context: None,
                        title: None,
                    }
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = telegram_channel_env_credentials();
        let _ = telegram_channel_explicit_credentials();
        let _ = telegram_channel_with_upload_policy();
        let _ = telegram_channel_with_on_message();
    }
}
