//! Coalescing channel payloads (`execution/deliver-payloads.ts`).
//!
//! Several payloads delivered in one envelope become one: the turn-input fields merge through the
//! harness's own coalescing, the task envelopes concatenate, and every adapter-specific field
//! keeps its last value.

use adam_channel::adapter_context::AdapterContext;
use adam_harness::messages::coalesce_turn_inputs;
use adam_protocol::{DeliverPayload, DeliverTaskEnvelope, StepInput};

/// Shallow-merges one queued payload's adapter-state patch onto the live adapter state, if it
/// carries one: `ChannelRespondOptions.state` / `ChannelSendOptions.state` reaching an
/// already-running session through the inbox `deliver` payload. `turn_step.rs` calls this once
/// per payload, before running that payload through the channel's own `deliver` hook — the same
/// `{ ...state, ...patch }` semantics `ChannelAdapter::merge_state` applies when the patch
/// instead creates a new session (`ChannelAddress::deliver` in `adam-channel`).
pub fn apply_state_patch(payload: &DeliverPayload, adapter_ctx: &AdapterContext) {
    if let Some(patch) = &payload.state {
        adapter_ctx.merge_state(patch);
    }
}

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
    let mut state: Option<adam_protocol::JsonObject> = None;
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
        // Every adapter-specific field — `extra` and the adapter-state patch alike — keeps its
        // last value, matching eve's generic `Object.entries(payload)` overwrite.
        if payload.state.is_some() {
            state = payload.state.clone();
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
        state,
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
    use adam_context::{ContextContainer, share};
    use adam_protocol::UserContent;
    use serde_json::json;

    #[test]
    fn apply_state_patch_merges_the_payloads_patch_onto_the_live_adapter_state() {
        // The exact adapter context `turn_step.rs` hands each queued payload's `deliver` hook.
        let initial: adam_protocol::JsonObject =
            serde_json::from_value(json!({"pendingApprovalCards": {"r1": "old"}, "kept": true}))
                .unwrap();
        let adapter_ctx = AdapterContext::new(initial, share(ContextContainer::new()));
        let payload = DeliverPayload {
            message: Some(UserContent::text("approved")),
            state: Some(
                serde_json::from_value(json!({"pendingApprovalCards": {"r2": "new"}})).unwrap(),
            ),
            ..Default::default()
        };

        apply_state_patch(&payload, &adapter_ctx);

        assert_eq!(
            adapter_ctx.state_snapshot(),
            json!({"pendingApprovalCards": {"r2": "new"}, "kept": true})
                .as_object()
                .unwrap()
                .clone(),
            "consuming a payload with a state patch merges it onto the live adapter state, \
             the same as ChannelAddress::deliver does when the patch instead creates a session"
        );
    }

    #[test]
    fn apply_state_patch_is_a_no_op_without_one() {
        let initial: adam_protocol::JsonObject =
            serde_json::from_value(json!({"pendingApprovalCards": {"r1": "old"}})).unwrap();
        let adapter_ctx = AdapterContext::new(initial.clone(), share(ContextContainer::new()));
        let payload = DeliverPayload {
            message: Some(UserContent::text("hi")),
            ..Default::default()
        };

        apply_state_patch(&payload, &adapter_ctx);

        assert_eq!(adapter_ctx.state_snapshot(), initial);
    }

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

    #[test]
    fn the_last_adapter_state_patch_wins() {
        let first = DeliverPayload {
            message: Some(UserContent::text("a")),
            state: Some(
                serde_json::from_value(json!({"pendingApprovalCards": {"r1": 1}})).unwrap(),
            ),
            ..Default::default()
        };
        let second = DeliverPayload {
            message: Some(UserContent::text("b")),
            state: Some(
                serde_json::from_value(json!({"approvalResponderAccounts": {"u1": 1}})).unwrap(),
            ),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first, second.clone()]);
        assert_eq!(
            merged.state, second.state,
            "the whole state value is replaced, not deep-merged, matching eve's generic \
             Object.entries(payload) overwrite"
        );
    }

    #[test]
    fn an_absent_state_patch_does_not_clear_an_earlier_one() {
        let first = DeliverPayload {
            message: Some(UserContent::text("a")),
            state: Some(
                serde_json::from_value(json!({"pendingApprovalCards": {"r1": 1}})).unwrap(),
            ),
            ..Default::default()
        };
        let second = DeliverPayload {
            message: Some(UserContent::text("b")),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first.clone(), second]);
        assert_eq!(merged.state, first.state);
    }
}
