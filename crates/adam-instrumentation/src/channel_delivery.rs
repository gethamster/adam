//! Channel-delivery instrumentation (`instrumentation/channel-delivery.ts`).
//!
//! eve's `instrumentChannelDelivery` reads live channel-adapter payload types
//! (`DeliverHookPayload`/`DeliverPayload` from `#channel/types.js`) that belong to a channel tier
//! this crate must not depend on (see the crate's module docs). This module ports the same
//! shaping over the [`adam_context::keys`] types the task calls out
//! ([`InstrumentationChannelDeliveryRef`], [`ActiveChannelDelivery`],
//! [`ChannelInstrumentationProjection`](adam_context::keys::ChannelInstrumentationProjection)) plus a minimal, channel-agnostic
//! [`ChannelDeliveryPayload`] standing in for eve's `DeliverPayload`. A future channel-tier crate
//! adapts its own adapter payload into [`ChannelDeliveryPayload`] and calls these functions.

use adam_context::keys::{ActiveChannelDelivery, InstrumentationChannelDeliveryRef};

use crate::content::RecordDecision;
use crate::dispatch::InstrumentationHooks;
use crate::lifecycle::{
    InstrumentationChannelDeliveryInput, InstrumentationChannelDeliveryOutcome,
    InstrumentationChannelDeliveryStartedEvent, InstrumentationChannelDeliveryTerminalEvent,
    InstrumentationEvent, InstrumentationInputResponse, InstrumentationTraceContext,
    InstrumentationTraceSeed, channel_delivery_idempotency_key,
};
use crate::trace_policy::TraceCaptureContext;

/// eve's `DeliverPayload`, projected down to the fields eve's trace policy ever exposes.
#[derive(Clone, Debug, Default)]
pub struct ChannelDeliveryPayload {
    pub context: Option<Vec<String>>,
    pub message: Option<serde_json::Value>,
    pub output_schema: Option<serde_json::Value>,
    pub input_responses: Option<Vec<InstrumentationInputResponse>>,
}

/// One channel delivery's routing identity, as a channel adapter reports it
/// (`DeliverHookPayload`'s per-item metadata).
pub struct ChannelDeliveryMetadata {
    pub delivery_id: String,
    pub channel_kind: String,
    pub channel_name: String,
    pub request_id: Option<String>,
    pub request_trace_context: Option<InstrumentationTraceContext>,
    pub payload: Option<ChannelDeliveryPayload>,
}

fn project_delivery_input(payload: &ChannelDeliveryPayload) -> InstrumentationChannelDeliveryInput {
    InstrumentationChannelDeliveryInput {
        context: payload.context.clone(),
        input_responses: payload.input_responses.clone(),
        message: payload.message.clone(),
        output_schema: payload.output_schema.clone(),
    }
}

/// Starts instrumentation for every metadata item a delivery hook reports, skipping any delivery
/// id already active for this session (`instrumentChannelDelivery`, the `"delivery" in input`
/// branch).
///
/// Returns the deliveries that were newly started, in publish order; the caller merges these into
/// its own [`ActiveChannelDelivery`] list (via [`adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY`])
/// and republishes any it wants to keep across the step boundary.
// eve's equivalent groups these into one `ChannelDeliveryStartInstrumentation` options object;
// this port keeps them positional since Rust has no object-literal call-site sugar for a
// one-off struct, and every field here is a distinct required identity component, not an
// optional knob a builder would help with.
#[allow(clippy::too_many_arguments)]
pub async fn start_channel_deliveries(
    hooks: &InstrumentationHooks,
    already_active: &[ActiveChannelDelivery],
    conversation: TraceCaptureContext,
    policy_agent_name: &str,
    agent_name: Option<&str>,
    channel_type: Option<&str>,
    root_session_id: &str,
    session_id: &str,
    turn_id: &str,
    sequence: u64,
    parent_trace_context: Option<InstrumentationTraceContext>,
    trace_seed: Option<InstrumentationTraceSeed>,
    deliveries: &[ChannelDeliveryMetadata],
) -> Vec<ActiveChannelDelivery> {
    let bound_hooks = hooks
        .for_trace(
            TraceCaptureContext {
                agent_name: policy_agent_name.to_string(),
                ..conversation
            },
            Default::default(),
        )
        .unwrap_or_else(|| hooks.clone());
    let captures_inputs = bound_hooks
        .captures_inputs
        .unwrap_or(bound_hooks.captures_content);

    let mut started = Vec::new();
    for metadata in deliveries {
        let delivery = InstrumentationChannelDeliveryRef {
            channel_audience: Some(conversation.audience),
            channel_kind: metadata.channel_kind.clone(),
            channel_name: metadata.channel_name.clone(),
            delivery_id: metadata.delivery_id.clone(),
            request_id: metadata.request_id.clone(),
            request_trace_context: metadata
                .request_trace_context
                .as_ref()
                .map(|c| serde_json::to_value(c).expect("RuntimeTraceContext serializes")),
        };
        let already_started = already_active.iter().any(|candidate| {
            candidate.session_id == session_id
                && candidate.delivery.delivery_id == delivery.delivery_id
        }) || started.iter().any(|candidate: &ActiveChannelDelivery| {
            candidate.delivery.delivery_id == delivery.delivery_id
        });
        if already_started {
            continue;
        }
        let item = ActiveChannelDelivery {
            agent_name: agent_name.map(str::to_string),
            channel_type: channel_type.map(str::to_string),
            delivery: delivery.clone(),
            policy_agent_name: Some(policy_agent_name.to_string()),
            root_session_id: root_session_id.to_string(),
            sequence,
            session_id: session_id.to_string(),
            turn_id: turn_id.to_string(),
        };
        let input = if captures_inputs {
            metadata.payload.as_ref().map(project_delivery_input)
        } else {
            None
        };
        bound_hooks
            .publish(InstrumentationEvent::ChannelDeliveryStarted(
                InstrumentationChannelDeliveryStartedEvent {
                    agent_name: agent_name.map(str::to_string),
                    delivery,
                    idempotency_key: channel_delivery_idempotency_key(
                        session_id,
                        &metadata.delivery_id,
                    ),
                    parent_trace_context: parent_trace_context.clone(),
                    root_session_id: root_session_id.to_string(),
                    sequence: Some(sequence),
                    session_id: session_id.to_string(),
                    trace_seed: trace_seed.clone(),
                    turn_id: Some(turn_id.to_string()),
                    input,
                },
            ))
            .await;
        started.push(item);
    }
    started
}

/// Settles every still-active delivery for the current session/turn with one outcome
/// (`instrumentChannelDelivery`, the terminal branch). Returns nothing to persist: the caller
/// clears its `ActiveChannelDelivery` list after this returns, matching eve's `ctx.delete`.
pub async fn settle_channel_deliveries(
    hooks: &InstrumentationHooks,
    active: &[ActiveChannelDelivery],
    conversation: TraceCaptureContext,
    outcome: InstrumentationChannelDeliveryOutcome,
    include_turn: bool,
    error: Option<serde_json::Value>,
    error_code: Option<String>,
) {
    for item in active {
        let Some(policy_agent_name) = item
            .policy_agent_name
            .clone()
            .or_else(|| item.agent_name.clone())
        else {
            continue;
        };
        let bound_hooks = hooks
            .for_trace(
                TraceCaptureContext {
                    agent_name: policy_agent_name,
                    audience: item
                        .delivery
                        .channel_audience
                        .unwrap_or(conversation.audience),
                    environment: conversation.environment,
                    ..Default::default()
                },
                Default::default(),
            )
            .unwrap_or_else(|| hooks.clone());
        let captures_outputs = bound_hooks
            .captures_outputs
            .unwrap_or(bound_hooks.captures_content);
        let record = RecordDecision {
            record_inputs: bound_hooks
                .captures_inputs
                .unwrap_or(bound_hooks.captures_content),
            record_outputs: captures_outputs,
        };
        let _ = record;
        // The terminal's `type` follows its outcome (`channel.delivery.${outcome}`).
        let terminal = match outcome {
            InstrumentationChannelDeliveryOutcome::Cancelled => {
                InstrumentationEvent::ChannelDeliveryCancelled
            }
            InstrumentationChannelDeliveryOutcome::Completed => {
                InstrumentationEvent::ChannelDeliveryCompleted
            }
            InstrumentationChannelDeliveryOutcome::Failed => {
                InstrumentationEvent::ChannelDeliveryFailed
            }
        };
        bound_hooks
            .publish(terminal(InstrumentationChannelDeliveryTerminalEvent {
                agent_name: item.agent_name.clone(),
                delivery: item.delivery.clone(),
                idempotency_key: channel_delivery_idempotency_key(
                    &item.session_id,
                    &item.delivery.delivery_id,
                ),
                root_session_id: item.root_session_id.clone(),
                sequence: include_turn.then_some(item.sequence),
                session_id: item.session_id.clone(),
                trace_seed: None,
                turn_id: include_turn.then(|| item.turn_id.clone()),
                error: if captures_outputs {
                    error.clone()
                } else {
                    None
                },
                error_code: error_code.clone(),
                outcome,
            }))
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ChannelAudience;
    use adam_protocol::conversation::ConversationEnvironment;
    use adam_protocol::instrumentation::InstrumentationDecision;

    fn hooks_recording_everything() -> InstrumentationHooks {
        let providers = vec![crate::lifecycle::InstrumentationProviderDefinition {
            name: "recorder".to_string(),
            trace_policy: Some(std::sync::Arc::new(|_trace| {
                Ok(crate::trace_policy::TracePolicyDecision::Emit {
                    record_inputs: true,
                    record_outputs: true,
                })
            })),
            ..Default::default()
        }];
        let root = crate::dispatch::create_instrumentation_dispatcher(
            providers.into(),
            crate::dispatch::CreateInstrumentationHooksOptions::default(),
        );
        root.for_trace(
            TraceCaptureContext {
                agent_name: "agent".into(),
                audience: ChannelAudience::Public,
                environment: ConversationEnvironment::Production,
                ..Default::default()
            },
            Default::default(),
        )
        .expect("root hooks bind")
    }

    #[tokio::test]
    async fn starting_the_same_delivery_id_twice_is_a_no_op() {
        let hooks = hooks_recording_everything();
        let conversation = TraceCaptureContext {
            agent_name: "agent".into(),
            audience: ChannelAudience::Public,
            environment: ConversationEnvironment::Production,
            ..Default::default()
        };
        let metadata = vec![ChannelDeliveryMetadata {
            delivery_id: "d1".into(),
            channel_kind: "channel:slack".into(),
            channel_name: "slack".into(),
            request_id: None,
            request_trace_context: None,
            payload: None,
        }];
        let started = start_channel_deliveries(
            &hooks,
            &[],
            conversation.clone(),
            "agent",
            None,
            None,
            "root",
            "s1",
            "t1",
            0,
            None,
            None,
            &metadata,
        )
        .await;
        assert_eq!(started.len(), 1);

        let started_again = start_channel_deliveries(
            &hooks,
            &started,
            conversation,
            "agent",
            None,
            None,
            "root",
            "s1",
            "t1",
            0,
            None,
            None,
            &metadata,
        )
        .await;
        assert!(started_again.is_empty());
    }

    #[test]
    fn drop_decision_never_reaches_record_branch() {
        // Sanity check that RecordDecision::try_from rejects Drop, matching content.rs.
        assert!(RecordDecision::try_from(InstrumentationDecision::Drop).is_err());
    }
}
