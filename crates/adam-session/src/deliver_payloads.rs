//! Coalescing channel payloads (`execution/deliver-payloads.ts`).
//!
//! Several payloads delivered in one envelope become one: the turn-input fields merge through the
//! harness's own coalescing, the task envelopes concatenate, and every adapter-specific field
//! keeps its last value.

use adam_harness::messages::coalesce_turn_inputs;
use adam_protocol::{DeliverPayload, DeliverTaskEnvelope, StepInput};

/// Coalesces channel payloads while preserving turn input and adapter-specific fields.
pub fn coalesce_deliver_payloads(payloads: &[DeliverPayload]) -> DeliverPayload {
    match payloads {
        [] => return DeliverPayload::default(),
        [single] => return single.clone(),
        _ => {}
    }
    let mut extra = adam_protocol::JsonObject::new();
    let mut task = DeliverTaskEnvelope::default();
    let mut turn_input = StepInput::default();
    for payload in payloads {
        if let Some(envelope) = &payload.task {
            append(&mut task.input_requests, &envelope.input_requests);
            append(&mut task.agent_requests, &envelope.agent_requests);
            append(
                &mut task.authorization_events,
                &envelope.authorization_events,
            );
            append(&mut task.views, &envelope.views);
        }
        for (key, value) in &payload.extra {
            extra.insert(key.clone(), value.clone());
        }
        let as_input = StepInput {
            input_responses: payload.input_responses.clone(),
            message: payload.message.clone(),
            context: payload.context.clone(),
            output_schema: payload.output_schema.clone(),
            ..Default::default()
        };
        turn_input = coalesce_turn_inputs(&turn_input, &as_input);
    }
    DeliverPayload {
        input_responses: turn_input.input_responses,
        message: turn_input.message,
        context: turn_input.context,
        output_schema: turn_input.output_schema,
        task: has_task(&task).then_some(task),
        extra,
    }
}

fn append<T: Clone>(target: &mut Option<Vec<T>>, source: &Option<Vec<T>>) {
    let Some(source) = source else { return };
    target.get_or_insert_with(Vec::new).extend(source.clone());
}

fn has_task(task: &DeliverTaskEnvelope) -> bool {
    task.input_requests.is_some()
        || task.agent_requests.is_some()
        || task.authorization_events.is_some()
        || task.views.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::UserContent;
    use serde_json::json;

    fn payload(message: &str, channel: &str) -> DeliverPayload {
        DeliverPayload {
            message: Some(UserContent::text(message)),
            extra: serde_json::from_value(json!({ "slackThread": channel })).unwrap(),
            ..Default::default()
        }
    }

    #[test]
    fn an_empty_list_coalesces_to_an_empty_payload() {
        assert_eq!(coalesce_deliver_payloads(&[]), DeliverPayload::default());
    }

    #[test]
    fn a_single_payload_passes_through() {
        let single = payload("a", "T1");
        assert_eq!(
            coalesce_deliver_payloads(std::slice::from_ref(&single)),
            single
        );
    }

    #[test]
    fn several_payloads_merge_their_turn_input_and_adapter_fields() {
        let merged = coalesce_deliver_payloads(&[payload("a", "T1"), payload("b", "T2")]);
        assert_eq!(
            merged.extra.get("slackThread"),
            Some(&json!("T2")),
            "the last adapter field wins"
        );
        // Two plain-text messages join with a blank line (`appendUserContent`).
        assert_eq!(merged.message, Some(UserContent::text("a\n\nb")));
    }
}
