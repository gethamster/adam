//! Captures one-to-one channel delivery metadata on the activation that consumes it
//! (`tracing/agent-channel-delivery-instrumentation.ts`).

use std::sync::Arc;

use adam_context::keys::ActiveChannelDelivery;
use adam_instrumentation::lifecycle::{
    InstrumentationChannelDeliveryStartedEvent, InstrumentationChannelDeliveryTerminalEvent,
    InstrumentationHandlerContext,
};
use serde::{Deserialize, Serialize};

use crate::agent_otel_content::content_attribute;
use crate::agent_trace_state::{AgentTraceStateStore, AgentTurnChannelDeliveryTraceState};
use crate::sampled_trace::is_sampled_trace;
use crate::span_context::{span_context_from_json, span_context_to_json};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ChannelDeliveryState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_attribute: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request_trace_context: Option<serde_json::Value>,
}

pub struct AgentChannelDeliveryInstrumentationInput {
    pub record_inputs: bool,
    pub state_store: Arc<dyn AgentTraceStateStore>,
}

/// `channel.delivery.*` handlers (`createAgentChannelDeliveryInstrumentation`).
///
/// eve's `isOnlyActiveDelivery` reads the runtime's live `ActiveChannelDeliveriesKey` context
/// value directly off `contextStorage`; this port takes the caller's current snapshot of that
/// list as a parameter instead; since `adam-tracing` must not depend on `adam-runtime`/
/// `adam-session` (see the crate's module docs), the harness/channel layer that owns that
/// ambient context passes its own already-read snapshot in in place of reading it here.
pub struct AgentChannelDeliveryInstrumentation {
    input: AgentChannelDeliveryInstrumentationInput,
}

impl AgentChannelDeliveryInstrumentation {
    pub fn new(input: AgentChannelDeliveryInstrumentationInput) -> Self {
        Self { input }
    }

    pub async fn on_started(
        &self,
        event: &InstrumentationChannelDeliveryStartedEvent,
        ctx: &InstrumentationHandlerContext,
    ) {
        let session = self.input.state_store.get_session(&event.session_id).await;
        let turn = match (&event.turn_id, event.sequence) {
            (Some(turn_id), Some(_)) => {
                self.input
                    .state_store
                    .get_turn(&event.session_id, turn_id)
                    .await
            }
            _ => None,
        };
        let trace_context = turn
            .map(|t| t.context)
            .or_else(|| session.map(|s| s.context));
        let Some(trace_context) = trace_context else {
            return;
        };
        if !is_sampled_trace(trace_context.trace_flags().to_u8() as u32) {
            return;
        }
        let input_attribute = if self.input.record_inputs {
            event
                .input
                .as_ref()
                .and_then(|i| content_attribute(&serde_json::to_value(i).unwrap_or_default()))
        } else {
            None
        };
        let state = ChannelDeliveryState {
            input_attribute,
            request_trace_context: event.delivery.request_trace_context.clone(),
        };
        ctx.state.set(serde_json::to_value(state).ok());
    }

    /// `active` is the caller's already-read snapshot of the live channel deliveries for this
    /// session/turn (see this type's own doc comment for why the read happens outside this
    /// crate). eve's `isOnlyActiveDelivery` check becomes: `active` has exactly one entry, and it
    /// is this delivery.
    pub async fn on_terminal(
        &self,
        event: &InstrumentationChannelDeliveryTerminalEvent,
        ctx: &InstrumentationHandlerContext,
        active: &[ActiveChannelDelivery],
    ) {
        let Some(state) = ctx
            .state
            .get()
            .and_then(|v| serde_json::from_value::<ChannelDeliveryState>(v).ok())
        else {
            return;
        };
        let Some(turn_id) = &event.turn_id else {
            return;
        };
        let Some(turn) = self
            .input
            .state_store
            .get_turn(&event.session_id, turn_id)
            .await
        else {
            return;
        };
        if !is_sampled_trace(turn.context.trace_flags().to_u8() as u32) {
            return;
        }
        let only_active = active.len() == 1
            && active[0].session_id == event.session_id
            && active[0].turn_id == *turn_id
            && active[0].delivery.delivery_id == event.delivery.delivery_id;
        if !only_active {
            return;
        }
        let request_trace_context = state
            .request_trace_context
            .as_ref()
            .and_then(span_context_from_json)
            .map(|c| span_context_to_json(&c));
        self.input
            .state_store
            .update_turn(
                &event.session_id,
                turn_id,
                Box::new(move |mut current| {
                    current.channel_delivery = Some(AgentTurnChannelDeliveryTraceState {
                        channel_kind: event.delivery.channel_kind.clone(),
                        channel_name: event.delivery.channel_name.clone(),
                        delivery_id: event.delivery.delivery_id.clone(),
                        input_attribute: state.input_attribute.clone(),
                        request_id: event.delivery.request_id.clone(),
                        request_trace_context: request_trace_context
                            .as_ref()
                            .and_then(span_context_from_json),
                    });
                    current
                }),
            )
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::keys::InstrumentationChannelDeliveryRef;
    use adam_instrumentation::state::{InstrumentationStateOwner, instrumentation_state_slot};
    use adam_protocol::ChannelAudience;
    use opentelemetry::trace::{SpanContext, TraceFlags, TraceState};

    async fn in_scope<F: std::future::Future>(f: F) -> F::Output {
        use adam_context::container::{ContextContainer, scoped, share};
        scoped(share(ContextContainer::new()), f).await
    }

    fn delivery_ref(delivery_id: &str) -> InstrumentationChannelDeliveryRef {
        InstrumentationChannelDeliveryRef {
            channel_audience: Some(ChannelAudience::Public),
            channel_kind: "channel:slack".to_string(),
            channel_name: "slack".to_string(),
            delivery_id: delivery_id.to_string(),
            request_id: None,
            request_trace_context: None,
        }
    }

    #[tokio::test]
    async fn a_terminal_delivery_updates_the_turn_when_it_is_the_only_active_delivery() {
        in_scope(async {
            let store = Arc::new(crate::agent_trace_state::InMemoryAgentTraceStateStore::new());
            let sampled = SpanContext::new(
                opentelemetry::trace::TraceId::from_hex(&"a".repeat(32)).unwrap(),
                opentelemetry::trace::SpanId::from_hex(&"b".repeat(16)).unwrap(),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            );
            store
                .set_turn(
                    "s1",
                    "t1",
                    crate::agent_trace_state::AgentTurnTraceState {
                        caller: None,
                        channel_delivery: None,
                        context: sampled,
                        current_principal: None,
                        initiator_principal: None,
                        parent_lineage: None,
                        model_usage: None,
                        root_session_id: "s1".to_string(),
                        sequence: 0,
                        start_time_ms: 0.0,
                        subagent_name: None,
                        terminal: None,
                    },
                )
                .await;

            let instrumentation = AgentChannelDeliveryInstrumentation::new(AgentChannelDeliveryInstrumentationInput {
                record_inputs: true,
                state_store: store.clone(),
            });
            let ctx = InstrumentationHandlerContext {
                state: instrumentation_state_slot("channel-delivery", "channel-delivery:s1:d1", InstrumentationStateOwner::default()),
            };
            let started = InstrumentationChannelDeliveryStartedEvent {
                agent_name: None,
                delivery: delivery_ref("d1"),
                idempotency_key: "channel-delivery:s1:d1".to_string(),
                parent_trace_context: None,
                root_session_id: "s1".to_string(),
                sequence: Some(1),
                session_id: "s1".to_string(),
                trace_seed: None,
                turn_id: Some("t1".to_string()),
                input: None,
            };
            instrumentation.on_started(&started, &ctx).await;

            let terminal = InstrumentationChannelDeliveryTerminalEvent {
                agent_name: None,
                delivery: delivery_ref("d1"),
                idempotency_key: "channel-delivery:s1:d1".to_string(),
                root_session_id: "s1".to_string(),
                sequence: Some(1),
                session_id: "s1".to_string(),
                trace_seed: None,
                turn_id: Some("t1".to_string()),
                error: None,
                error_code: None,
                outcome: adam_instrumentation::lifecycle::InstrumentationChannelDeliveryOutcome::Completed,
            };
            let active = vec![ActiveChannelDelivery {
                agent_name: None,
                channel_type: None,
                delivery: delivery_ref("d1"),
                policy_agent_name: None,
                root_session_id: "s1".to_string(),
                sequence: 1,
                session_id: "s1".to_string(),
                turn_id: "t1".to_string(),
            }];
            instrumentation.on_terminal(&terminal, &ctx, &active).await;

            let turn = store.get_turn("s1", "t1").await.unwrap();
            assert!(turn.channel_delivery.is_some());
            assert_eq!(turn.channel_delivery.unwrap().delivery_id, "d1");
        })
        .await;
    }
}
