//! Twilio (`adam add channel/twilio`): Put your agent on a phone number: SMS and speech-transcribed
//! calls.
//!
//! The account SID (`TWILIO_ACCOUNT_SID`) and auth token (`TWILIO_AUTH_TOKEN`) are read from the
//! environment on every request. Replace the numbers below with your own: `allow_from` is who may
//! text or call the agent, `messaging.from` the Twilio number it replies from.

adam::export!(adam::channels::twilio::twilio_channel(
    adam::channels::twilio::TwilioChannelConfig {
        allow_from: Some(adam::channels::twilio::TwilioAllowFrom::from("+15551234567")),
        messaging: Some(adam::channels::twilio::TwilioMessagingConfig {
            from: Some("+15557654321".to_string()),
            messaging_service_sid: None,
            status_callback_url: None,
            ..Default::default()
        }),
        ..Default::default()
    }
)
.into_export());
