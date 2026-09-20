//! `defaults.ts`: default phone-number auth projection, default inbound hooks, and default
//! session-lifecycle event handlers.

use std::sync::Arc;

use adam_channel::define_channel::ChannelContext;
use adam_definitions::SessionContext;
use adam_protocol::{
    AssistantStepFinishReason, AuthAttributeValue, AuthAttributes, MessageCompletedData,
    SessionAuthContext, SessionFailedData, TurnFailedData,
};

use crate::BoxError;
use crate::error_hint::{extract_error_id, format_error_hint};
use crate::inbound::{TwilioInboundChannel, TwilioTextMessage, TwilioVoiceTranscription};
use crate::twilio_channel::{TwilioContext, TwilioInboundResult, TwilioVoiceResult};

/// Default phone-number auth projection for Twilio webhook actors.
pub fn default_twilio_auth(
    from: &str,
    to: Option<&str>,
    channel: TwilioInboundChannel,
) -> SessionAuthContext {
    let mut attributes: AuthAttributes = AuthAttributes::new();
    attributes.insert(
        "channel".to_string(),
        AuthAttributeValue::One(
            match channel {
                TwilioInboundChannel::Text => "text",
                TwilioInboundChannel::Voice => "voice",
            }
            .to_string(),
        ),
    );
    attributes.insert(
        "from".to_string(),
        AuthAttributeValue::One(from.to_string()),
    );
    if let Some(to) = to {
        attributes.insert("to".to_string(), AuthAttributeValue::One(to.to_string()));
    }

    SessionAuthContext {
        attributes,
        authenticator: "twilio-webhook".to_string(),
        issuer: Some("twilio".to_string()),
        principal_id: format!("twilio:{from}"),
        principal_type: "user".to_string(),
        subject: None,
    }
}

/// Default inbound text hook: dispatch with Twilio phone-number auth.
pub fn default_on_text(
    _ctx: &TwilioContext,
    message: &TwilioTextMessage,
) -> Option<TwilioInboundResult> {
    Some(TwilioInboundResult {
        auth: Some(default_twilio_auth(
            &message.from,
            message.to.as_deref(),
            TwilioInboundChannel::Text,
        )),
        title: None,
    })
}

/// Default inbound voice hook: accept the call with configured voice defaults.
pub fn default_on_voice(
    _ctx: &TwilioContext,
    _call: &crate::inbound::TwilioVoiceCall,
) -> Option<TwilioVoiceResult> {
    Some(TwilioVoiceResult::default())
}

/// Default inbound voice-transcription hook: dispatch with Twilio phone-number auth.
pub fn default_on_voice_transcription(
    _ctx: &TwilioContext,
    transcription: &TwilioVoiceTranscription,
) -> Option<TwilioInboundResult> {
    Some(TwilioInboundResult {
        auth: Some(default_twilio_auth(
            &transcription.from,
            transcription.to.as_deref(),
            TwilioInboundChannel::Voice,
        )),
        title: None,
    })
}

/// Built-in `message.completed` handler: relays the finished assistant message as an outbound
/// text.
pub async fn default_message_completed(
    event: MessageCompletedData,
    channel: ChannelContext<TwilioContext>,
    _ctx: Arc<dyn SessionContext>,
) -> Result<(), BoxError> {
    if event.finish_reason == AssistantStepFinishReason::ToolCalls {
        return Ok(());
    }
    let Some(message) = event.message else {
        return Ok(());
    };
    channel.channel.twilio.send_message(&message, None).await?;
    Ok(())
}

/// Built-in `turn.failed` handler: tells the caller their turn failed and to retry.
pub async fn default_turn_failed(
    event: TurnFailedData,
    channel: ChannelContext<TwilioContext>,
    _ctx: Arc<dyn SessionContext>,
) -> Result<(), BoxError> {
    let hint = format_error_hint(Some(&event.message), event.details.as_ref());
    let error_id = extract_error_id(event.details.as_ref());
    let mut lines = vec![
        format!("I hit an error while handling your request{hint}."),
        String::new(),
        "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
    ];
    if let Some(error_id) = error_id {
        lines.push(String::new());
        lines.push(format!("Error id: {error_id}"));
    }
    channel
        .channel
        .twilio
        .send_message(&lines.join("\n"), None)
        .await?;
    Ok(())
}

/// Built-in `session.failed` handler: tells the caller the session could not recover.
pub async fn default_session_failed(
    event: SessionFailedData,
    channel: ChannelContext<TwilioContext>,
) -> Result<(), BoxError> {
    let hint = format_error_hint(Some(&event.message), event.details.as_ref());
    let error_id = extract_error_id(event.details.as_ref());
    let mut lines = vec![
        format!("This session could not recover from an error{hint}."),
        String::new(),
        "Start a new message to continue.".to_string(),
    ];
    if let Some(error_id) = error_id {
        lines.push(String::new());
        lines.push(format!("Error id: {error_id}"));
    }
    channel
        .channel
        .twilio
        .send_message(&lines.join("\n"), None)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbound::TwilioVoiceCall;

    #[test]
    fn default_twilio_auth_projects_phone_number_identity() {
        let auth = default_twilio_auth(
            "+15551234567",
            Some("+15557654321"),
            TwilioInboundChannel::Text,
        );
        assert_eq!(auth.authenticator, "twilio-webhook");
        assert_eq!(auth.issuer.as_deref(), Some("twilio"));
        assert_eq!(auth.principal_id, "twilio:+15551234567");
        assert_eq!(auth.principal_type, "user");
        assert_eq!(
            auth.attributes.get("from"),
            Some(&AuthAttributeValue::One("+15551234567".to_string()))
        );
        assert_eq!(
            auth.attributes.get("to"),
            Some(&AuthAttributeValue::One("+15557654321".to_string()))
        );
        assert_eq!(
            auth.attributes.get("channel"),
            Some(&AuthAttributeValue::One("text".to_string()))
        );
    }

    #[test]
    fn default_twilio_auth_omits_to_when_absent() {
        let auth = default_twilio_auth("+15551234567", None, TwilioInboundChannel::Voice);
        assert!(!auth.attributes.contains_key("to"));
        assert_eq!(
            auth.attributes.get("channel"),
            Some(&AuthAttributeValue::One("voice".to_string()))
        );
    }

    #[test]
    fn default_on_text_dispatches_with_phone_auth() {
        let context = TwilioContext {
            twilio: crate::twilio_channel::test_support::stub_handle("+15551234567", None),
        };
        let message = TwilioTextMessage {
            account_sid: None,
            body: "hi".to_string(),
            from: "+15551234567".to_string(),
            media: Vec::new(),
            message_sid: None,
            raw: crate::inbound::TwilioParams::default(),
            to: Some("+15557654321".to_string()),
        };
        let result = default_on_text(&context, &message).unwrap();
        assert_eq!(result.auth.unwrap().principal_id, "twilio:+15551234567");
        assert!(result.title.is_none());
    }

    #[test]
    fn default_on_voice_accepts_with_no_overrides() {
        let context = TwilioContext {
            twilio: crate::twilio_channel::test_support::stub_handle("+15551234567", None),
        };
        let call = TwilioVoiceCall {
            account_sid: None,
            call_sid: Some("CA123".to_string()),
            from: "+15551234567".to_string(),
            raw: crate::inbound::TwilioParams::default(),
            to: None,
        };
        let result = default_on_voice(&context, &call).unwrap();
        assert_eq!(result, TwilioVoiceResult::default());
    }
}
