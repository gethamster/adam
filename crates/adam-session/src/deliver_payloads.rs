//! Coalescing channel payloads (`execution/deliver-payloads.ts`).
//!
//! Several payloads delivered in one envelope become one: the turn-input fields merge through the
//! harness's own coalescing, the task envelopes concatenate, and every adapter-specific field
//! keeps its last value.

use adam_harness::messages::coalesce_turn_inputs;
use adam_protocol::{DeliverPayload, DeliverTaskEnvelope, StepInput};

/// Keeps each selected payload's original channel delivery coordinates after filtering.
pub(crate) fn select_deliver_payloads(
    delivery: &adam_protocol::DeliverHookPayload,
    selected: &[(usize, DeliverPayload)],
) -> adam_protocol::DeliverHookPayload {
    adam_protocol::DeliverHookPayload {
        original_delivery_auth: delivery.select_original_delivery_auth(
            &selected.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
        ),
        payloads: selected
            .iter()
            .map(|(_, payload)| payload.clone())
            .collect(),
        delivery_metadata: delivery.delivery_metadata.as_ref().map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    let next_index = selected
                        .iter()
                        .position(|(index, _)| *index as u64 == entry.payload_index)?;
                    Some(adam_protocol::ChannelDeliveryMetadataEntry {
                        payload_index: next_index as u64,
                        ..entry.clone()
                    })
                })
                .collect()
        }),
        ..delivery.clone()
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
            input_text: adam_protocol::read_input_text(&payload.extra),
            context: payload.context.clone(),
            history: payload.history.clone(),
            output_schema: payload.output_schema.clone(),
            ..Default::default()
        };
        turn_input = coalesce_turn_inputs(&turn_input, &as_input);
    }
    extra.remove(adam_protocol::INPUT_TEXT_KEY);
    adam_protocol::attach_input_text(&mut extra, turn_input.input_text.as_deref());
    DeliverPayload {
        approval_response_source_id: None,
        input_responses: turn_input.input_responses,
        message: turn_input.message,
        context: turn_input.context,
        history: turn_input.history,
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
    use adam_protocol::{
        AuthorizationRequiredData, InputResponse, InternalAgentInput, SubagentAuthorizationEvent,
        SubagentAuthorizationEventHookPayload, SubagentAuthorizationEventKind,
        TaskAgentRequestDelivery, TaskAuthorizationEventDelivery, UserContent,
        WorkflowToolAgentRequest,
    };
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

    /// `preserves messages and authored callback context in arrival order`.
    #[test]
    fn preserves_messages_and_authored_callback_context_in_arrival_order() {
        let first = DeliverPayload {
            context: Some(vec![
                "Release policy: use the synthetic staging environment only.".to_string(),
            ]),
            message: Some(UserContent::text(
                "Please summarize the synthetic release checklist before the rollout.",
            )),
            ..Default::default()
        };
        let second = DeliverPayload {
            context: Some(vec![
                "Release policy: wait for the synthetic health check.".to_string(),
            ]),
            message: Some(UserContent::text(
                "Proceed after the synthetic health check passes.",
            )),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first, second]);
        assert_eq!(
            merged,
            DeliverPayload {
                context: Some(vec![
                    "Release policy: use the synthetic staging environment only.".to_string(),
                    "Release policy: wait for the synthetic health check.".to_string(),
                ]),
                message: Some(UserContent::text(
                    "Please summarize the synthetic release checklist before the rollout.\n\nProceed after the synthetic health check passes.",
                )),
                ..Default::default()
            }
        );
    }

    /// `omits blank messages after preserving adapter fields`.
    #[test]
    fn omits_blank_messages_after_preserving_adapter_fields() {
        let first = DeliverPayload {
            message: Some(UserContent::text(" ")),
            extra: serde_json::from_value(json!({ "adapterMetadata": { "deliverySequence": 1 } }))
                .unwrap(),
            ..Default::default()
        };
        let second = DeliverPayload {
            message: Some(UserContent::text("\n")),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first, second]);
        assert_eq!(
            merged,
            DeliverPayload {
                extra: serde_json::from_value(
                    json!({ "adapterMetadata": { "deliverySequence": 1 } })
                )
                .unwrap(),
                ..Default::default()
            }
        );
    }

    /// `preserves queued input responses and adapter fields`.
    #[test]
    fn preserves_queued_input_responses_and_adapter_fields() {
        let approve = InputResponse {
            option_id: Some("approve".to_string()),
            request_id: "approval_synthetic_release".to_string(),
            text: None,
        };
        let canary = InputResponse {
            option_id: None,
            request_id: "question_synthetic_rollout".to_string(),
            text: Some("Begin with the synthetic canary.".to_string()),
        };
        let first = DeliverPayload {
            input_responses: Some(vec![approve.clone()]),
            extra: serde_json::from_value(json!({
                "adapterMetadata": { "callbackKind": "button", "deliverySequence": 1 },
                "preservedAdapterMetadata": { "source": "synthetic-callback" },
            }))
            .unwrap(),
            ..Default::default()
        };
        let second = DeliverPayload {
            input_responses: Some(vec![canary.clone()]),
            extra: serde_json::from_value(json!({
                "adapterMetadata": { "callbackKind": "message", "deliverySequence": 2 },
                "nextAdapterMetadata": { "callbackVersion": 2 },
            }))
            .unwrap(),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first, second]);
        assert_eq!(
            merged,
            DeliverPayload {
                input_responses: Some(vec![approve, canary]),
                extra: serde_json::from_value(json!({
                    "adapterMetadata": { "callbackKind": "message", "deliverySequence": 2 },
                    "preservedAdapterMetadata": { "source": "synthetic-callback" },
                    "nextAdapterMetadata": { "callbackVersion": 2 },
                }))
                .unwrap(),
                ..Default::default()
            },
            "the last adapterMetadata wins, but a field absent from the later payload's extra \
             (like preservedAdapterMetadata here) survives from the earlier one"
        );
    }

    /// `preserves task agent requests and authorization events across queued payloads`.
    #[test]
    fn preserves_task_agent_requests_and_authorization_events_across_queued_payloads() {
        fn agent_request(index: u32, target: &str) -> TaskAgentRequestDelivery {
            TaskAgentRequestDelivery {
                reply_to: format!("agent-reply-{index}"),
                request: WorkflowToolAgentRequest::AgentInvoke {
                    input: InternalAgentInput {
                        model: None,
                        agent_id: None,
                        message: UserContent::text("Find it"),
                        output_schema: None,
                        target: target.to_string(),
                    },
                    invocation_id: format!("call-{index}:{target}"),
                },
                task_id: format!("task-{index}"),
            }
        }
        fn authorization_event(index: u32) -> TaskAuthorizationEventDelivery {
            TaskAuthorizationEventDelivery {
                answer_receipts: Vec::new(),
                hook_payload: SubagentAuthorizationEventHookPayload {
                    input_source: None,
                    call_id: format!("call-{index}"),
                    child_session_id: format!("child-{index}"),
                    event: SubagentAuthorizationEvent::AuthorizationRequired(
                        AuthorizationRequiredData {
                            principal_identity: None,
                            principal_id: None,
                            description: format!("synthetic authorization {index}"),
                            name: format!("agent-{index}"),
                            sequence: u64::from(index),
                            step_index: 0,
                            turn_id: format!("turn-{index}"),
                            attempt_id: None,
                            authorization: None,
                            candidate_id: None,
                            webhook_url: None,
                        },
                    ),
                    kind: SubagentAuthorizationEventKind,
                    subagent_name: format!("agent-{index}"),
                },
                task_id: format!("task-{index}"),
            }
        }

        let first = DeliverPayload {
            task: Some(DeliverTaskEnvelope {
                agent_requests: Some(vec![agent_request(1, "first")]),
                authorization_events: Some(vec![authorization_event(1)]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let second = DeliverPayload {
            task: Some(DeliverTaskEnvelope {
                agent_requests: Some(vec![agent_request(2, "second")]),
                authorization_events: Some(vec![authorization_event(2)]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let merged = coalesce_deliver_payloads(&[first, second]);
        assert_eq!(
            merged,
            DeliverPayload {
                task: Some(DeliverTaskEnvelope {
                    agent_requests: Some(vec![
                        agent_request(1, "first"),
                        agent_request(2, "second")
                    ]),
                    authorization_events: Some(vec![
                        authorization_event(1),
                        authorization_event(2)
                    ]),
                    ..Default::default()
                }),
                ..Default::default()
            }
        );
    }
}
