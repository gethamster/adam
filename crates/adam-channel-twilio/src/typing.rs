//! Immutable typing capability captured from verified inbound or persisted channel state.
use super::*;
use crate::messaging::{
    TwilioTypingIndicator, TwilioTypingIndicatorInput, send_twilio_typing_indicator,
};

impl TwilioHandle {
    /// Best-effort WhatsApp/RCS typing for this inbound conversation. WhatsApp also marks the
    /// captured inbound message read. SMS, synthetic actions and unproven targets are no-ops.
    /// The public reply-address fields cannot retarget this capability.
    pub async fn start_typing(&self) {
        let indicator = if let Some(state) = &self.typing_state {
            let snapshot = state_from_json(&state.lock());
            if snapshot.last_call_sid.is_some() {
                None
            } else {
                target(
                    self.typing_rcs_sender_id.as_deref(),
                    snapshot.from.as_deref().unwrap_or(""),
                    snapshot.to.as_deref(),
                    snapshot.last_message_sid.as_deref(),
                )
            }
        } else {
            self.typing_target.clone()
        };
        let Some(indicator) = indicator else {
            return;
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send_twilio_typing_indicator(TwilioTypingIndicatorInput {
                credentials: self.credentials.as_ref(),
                api: &self.api,
                messaging_api_url: self.messaging_api_url.as_deref(),
                indicator,
            }),
        )
        .await;
        if !matches!(result, Ok(Ok(_))) {
            tracing::warn!("Twilio typing indicator failed");
        }
    }
}

pub(super) fn build_message_handle(
    config: &TwilioChannelConfig,
    from: &str,
    to: Option<String>,
    call_sid: Option<String>,
    message_sid: Option<&str>,
) -> TwilioHandle {
    let target = if call_sid.is_none() {
        target(
            config
                .messaging
                .as_ref()
                .and_then(|m| m.rcs_sender_id.as_deref()),
            from,
            to.as_deref(),
            message_sid,
        )
    } else {
        None
    };
    TwilioHandle {
        typing_target: target,
        ..build_twilio_handle(config, from, to, call_sid)
    }
}

fn target(
    rcs_sender_id: Option<&str>,
    from: &str,
    to: Option<&str>,
    sid: Option<&str>,
) -> Option<TwilioTypingIndicator> {
    let to = to?;
    let sid = sid.filter(|sid| !sid.is_empty() && !sid.starts_with("action:"));
    if from.starts_with("whatsapp:") || to.starts_with("whatsapp:") {
        return sid.map(|sid| TwilioTypingIndicator::WhatsApp {
            message_id: sid.into(),
        });
    }
    // Native persisted phone tuples do not imply the SDK's MG-only-RCS rekeying. Require
    // an RCS transport prefix before interpreting a Messaging Service as RCS.
    let sender = if to.starts_with("rcs:") {
        to.to_string()
    } else if to.starts_with("MG") && from.starts_with("rcs:") && sid.is_some() {
        let sender = rcs_sender_id?;
        if sender.is_empty() {
            return None;
        }
        if sender.starts_with("rcs:") {
            sender.into()
        } else {
            format!("rcs:{sender}")
        }
    } else {
        return None;
    };
    let recipient = if from.starts_with("rcs:") {
        from.into()
    } else if from.starts_with('+') {
        format!("rcs:{from}")
    } else {
        return None;
    };
    Some(TwilioTypingIndicator::Rcs {
        from: sender,
        to: recipient,
    })
}
