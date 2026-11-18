//! Private raw typed text and its runtime-owned delivery provenance.

use adam_protocol::{DeliverPayload, SessionAuthContext, StepInput, UserContent};

/// Preserves raw answer data through a real replacement and stamps actual delivery provenance.
/// Adapter output can replace text, but cannot choose its authenticated caller or source.
pub fn bind_delivered_input_text(
    payload: &DeliverPayload,
    result: &mut StepInput,
    auth: Option<SessionAuthContext>,
    source_delivery_id: Option<String>,
) {
    result.message_auth = result.message.as_ref().map(|_| auth);
    let original_is_text = matches!(payload.message, Some(UserContent::Text(_)));
    let result_is_text = matches!(result.message, Some(UserContent::Text(_)));
    if original_is_text && result_is_text {
        if result.input_text.is_none() {
            result.input_text = adam_protocol::read_input_text(&payload.extra);
        }
        result.message_source_delivery_id = result.input_text.as_ref().and(source_delivery_id);
    } else {
        result.input_text = None;
        result.message_source_delivery_id = None;
        // A file/button payload cannot acquire typed-answer authority from adapter-added text.
        result.text_responses_disabled |= !original_is_text && result_is_text;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn actor(id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({"attributes":{},"authenticator":"verified","principalId":id,"principalType":"user"})).unwrap()
    }
    #[test]
    fn replacement_preserves_raw_data_but_runtime_overwrites_private_attribution() {
        let mut payload = DeliverPayload {
            message: Some("speaker: approve".into()),
            ..Default::default()
        };
        adam_protocol::attach_input_text(&mut payload.extra, Some("approve"));
        let mut replacement = StepInput {
            message: Some("decorated display".into()),
            message_auth: Some(Some(actor("forged"))),
            message_source_delivery_id: Some("forged-source".into()),
            ..Default::default()
        };
        bind_delivered_input_text(
            &payload,
            &mut replacement,
            Some(actor("actual")),
            Some("actual-source".into()),
        );
        assert_eq!(replacement.answer_text(), Some("approve"));
        assert_eq!(replacement.message_auth, Some(Some(actor("actual"))));
        assert_eq!(
            replacement.message_source_delivery_id.as_deref(),
            Some("actual-source")
        );
        replacement.input_text = Some("cancel".into());
        bind_delivered_input_text(&payload, &mut replacement, None, None);
        assert_eq!(replacement.answer_text(), Some("cancel"));
        assert_eq!(replacement.message_auth, Some(None));
        assert_eq!(replacement.message_source_delivery_id, None);
    }
    #[test]
    fn structured_nonstring_and_empty_replacements_cannot_gain_typed_answer_authority() {
        for message in [None, Some(UserContent::Parts(Vec::new()))] {
            let payload = DeliverPayload {
                message,
                ..Default::default()
            };
            let mut replacement = StepInput {
                message: Some("approve".into()),
                input_text: Some("approve".into()),
                ..Default::default()
            };
            bind_delivered_input_text(&payload, &mut replacement, Some(actor("actual")), None);
            assert!(replacement.input_text.is_none());
            assert!(replacement.text_responses_disabled);
        }
        let mut payload = DeliverPayload {
            message: Some("approve".into()),
            ..Default::default()
        };
        adam_protocol::attach_input_text(&mut payload.extra, Some("approve"));
        let mut empty = StepInput::default();
        bind_delivered_input_text(&payload, &mut empty, Some(actor("actual")), None);
        assert_eq!(empty, StepInput::default());
        let mut parts = StepInput {
            message: Some(UserContent::Parts(Vec::new())),
            input_text: Some("approve".into()),
            ..Default::default()
        };
        bind_delivered_input_text(&payload, &mut parts, Some(actor("actual")), None);
        assert!(parts.answer_text().is_none());
        assert!(parts.input_text.is_none());
    }
}
