//! Backing code for `docs/channels/twilio.md`.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam::channels::twilio::twilio_channel::{
    TwilioChannel, TwilioChannelConfig, TwilioMessagingConfig,
};
use adam::channels::twilio::{TwilioAllowFrom, TwilioChannelCredentials, TwilioInboundResult};
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

/// `agent/channels/twilio.rs`: account SID and auth token resolved from `TWILIO_ACCOUNT_SID` /
/// `TWILIO_AUTH_TOKEN` at request time.
pub fn twilio_channel_env_credentials() -> TwilioChannel {
    adam::channels::twilio::twilio_channel::twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        messaging: Some(TwilioMessagingConfig {
            from: Some("+15557654321".to_string()),
            messaging_service_sid: None,
            status_callback_url: None,
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Multiple allowed senders instead of one.
pub fn twilio_channel_multiple_allowed_senders() -> TwilioChannel {
    adam::channels::twilio::twilio_channel::twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from(["+15551234567", "+15557654321"])),
        ..Default::default()
    })
}

/// Custom `on_text`: derives auth from the sender's number and stamps the recipient number as an
/// attribute, mirroring eve's `onText` example.
pub fn twilio_channel_with_on_text() -> TwilioChannel {
    adam::channels::twilio::twilio_channel::twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        on_text: Some(Arc::new(|_ctx, message| {
            Box::pin(async move {
                let mut attributes = BTreeMap::new();
                attributes.insert(
                    "to".to_string(),
                    AuthAttributeValue::One(message.to.clone().unwrap_or_default()),
                );
                Ok(Some(TwilioInboundResult {
                    auth: Some(SessionAuthContext {
                        attributes,
                        authenticator: "twilio".to_string(),
                        issuer: None,
                        principal_id: message.from.clone(),
                        principal_type: "user".to_string(),
                        subject: None,
                    }),
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}

/// Explicit credentials instead of `TWILIO_ACCOUNT_SID` / `TWILIO_AUTH_TOKEN`.
pub fn twilio_channel_explicit_credentials() -> TwilioChannel {
    adam::channels::twilio::twilio_channel::twilio_channel(TwilioChannelConfig {
        allow_from: Some(TwilioAllowFrom::from("+15551234567")),
        credentials: Some(TwilioChannelCredentials {
            account_sid: Some("ACexample".into()),
            auth_token: Some("authtoken".into()),
        }),
        messaging: Some(TwilioMessagingConfig {
            from: Some("+15557654321".to_string()),
            messaging_service_sid: None,
            status_callback_url: None,
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = twilio_channel_env_credentials();
        let _ = twilio_channel_multiple_allowed_senders();
        let _ = twilio_channel_with_on_text();
        let _ = twilio_channel_explicit_credentials();
    }
}
