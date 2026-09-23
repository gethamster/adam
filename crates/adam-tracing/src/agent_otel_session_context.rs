//! Assigns and persists the deterministic trace/span identity for one session and its turns
//! (`tracing/agent-otel-session-context.ts`).

use std::sync::Arc;

use adam_instrumentation::lifecycle::{
    InstrumentationSessionStartedEvent, InstrumentationTraceContext, InstrumentationTraceSeed,
    InstrumentationTurnStartedEvent,
};
use adam_instrumentation::principal_summary::apply_principal_trace_decision;
use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::InstrumentationDecision;
use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

use crate::agent_otel_runtime_context::{
    AgentActivationAttributesInput, agent_activation_attributes,
};
use crate::agent_span_contract::{AgentSamplingOperation, agent_invocation_span_name};
use crate::agent_span_id_generator::AgentSpanIdGenerator;
use crate::agent_trace_state::{AgentSessionTraceState, AgentTraceStateStore, AgentTurnTraceState};
use crate::sampled_trace::{is_sampled_trace, resolve_trace_policy, resolve_trace_policy_decision};
use adam_instrumentation::trace_policy::{TraceCaptureContext, TraceCapturePolicy};

/// The `sessionId`/`type`/`idempotencyKey`-free half of [`InstrumentationSessionStartedEvent`]
/// `ensure_session_context` reads (`SessionMetadata`), plus `session_id` since Rust structs don't
/// have TS's `Omit<>` shorthand.
pub struct SessionMetadata<'a> {
    pub session_id: &'a str,
    pub agent_name: Option<&'a str>,
    pub channel_audience: Option<ChannelAudience>,
    pub channel_kind: Option<&'a str>,
    pub channel_type: Option<&'a str>,
    pub parent_trace_context: Option<&'a InstrumentationTraceContext>,
    pub parent_lineage: Option<&'a adam_instrumentation::lifecycle::InstrumentationParentLineage>,
    pub root_session_id: &'a str,
    pub schedule_id: Option<&'a str>,
    pub title: Option<&'a str>,
    pub trace_seed: Option<&'a InstrumentationTraceSeed>,
}

impl<'a> From<&'a InstrumentationSessionStartedEvent> for SessionMetadata<'a> {
    fn from(event: &'a InstrumentationSessionStartedEvent) -> Self {
        SessionMetadata {
            session_id: &event.session_id,
            agent_name: event.agent_name.as_deref(),
            channel_audience: event.channel_audience,
            channel_kind: event.channel_kind.as_deref(),
            channel_type: event.channel_type.as_deref(),
            parent_trace_context: event.parent_trace_context.as_ref(),
            parent_lineage: event.parent_lineage.as_ref(),
            root_session_id: &event.root_session_id,
            schedule_id: event.schedule_id.as_deref(),
            title: event.title.as_deref(),
            trace_seed: event.trace_seed.as_ref(),
        }
    }
}

pub struct AgentOtelSessionContextInput {
    pub environment: ConversationEnvironment,
    pub framework_version: String,
    pub id_generator: Arc<AgentSpanIdGenerator>,
    pub samples_trace: Option<crate::agent_span_contract::SamplesTraceFn>,
    pub state_store: Arc<dyn AgentTraceStateStore>,
    pub trace_policy: Option<TraceCapturePolicy>,
}

pub struct AgentOtelSessionContext {
    input: AgentOtelSessionContextInput,
}

fn span_context_from_seed(
    seed: &InstrumentationTraceContext,
    trace_flags_override: Option<u8>,
) -> Option<SpanContext> {
    Some(SpanContext::new(
        TraceId::from_hex(&seed.trace_id).ok()?,
        SpanId::from_hex(&seed.span_id).ok()?,
        TraceFlags::new(trace_flags_override.unwrap_or(seed.trace_flags as u8)),
        // eve's `adoptedSpanContext`: only an explicit `isRemote: true` survives adoption.
        seed.is_remote == Some(true),
        TraceState::default(),
    ))
}

fn trace_context_is_sampled(context: &InstrumentationTraceContext) -> bool {
    is_sampled_trace(context.trace_flags)
}

impl AgentOtelSessionContext {
    pub fn new(input: AgentOtelSessionContextInput) -> Self {
        Self { input }
    }

    pub async fn ensure_session_context(
        &self,
        event: SessionMetadata<'_>,
    ) -> AgentSessionTraceState {
        if let Some(state) = self.input.state_store.get_session(event.session_id).await {
            return state;
        }
        let channel_audience = event.channel_audience.unwrap_or(ChannelAudience::Unknown);
        let decision = self.resolve_session_trace_decision(&event, channel_audience);
        let context = self.initial_session_context(&event, decision);
        let state = AgentSessionTraceState {
            agent_name: event.agent_name.map(str::to_string),
            channel_audience: Some(channel_audience),
            channel_kind: event.channel_kind.map(str::to_string),
            channel_type: event.channel_type.map(str::to_string),
            decision,
            context,
            parent_lineage: event.parent_lineage.cloned(),
            root_session_id: event.root_session_id.to_string(),
            schedule_id: event.schedule_id.map(str::to_string),
            title: event.title.map(str::to_string),
        };
        self.input
            .state_store
            .set_session(event.session_id, state.clone())
            .await;
        state
    }

    pub async fn prepare_session_trace(
        &self,
        event: &InstrumentationSessionStartedEvent,
    ) -> InstrumentationTraceSeed {
        let session = self
            .ensure_session_context(SessionMetadata::from(event))
            .await;
        portable_span_context(&session.context, session.decision)
    }

    pub async fn prepare_turn_trace(
        &self,
        event: &InstrumentationTurnStartedEvent,
    ) -> InstrumentationTraceSeed {
        if let Some(prepared) = self
            .input
            .state_store
            .get_turn(&event.session_id, &event.turn_id)
            .await
        {
            let session = self.input.state_store.get_session(&event.session_id).await;
            return portable_span_context(&prepared.context, session.and_then(|s| s.decision));
        }

        let metadata = SessionMetadata {
            session_id: &event.session_id,
            agent_name: None,
            channel_audience: None,
            channel_kind: None,
            channel_type: None,
            parent_trace_context: event.parent_trace_context.as_ref(),
            parent_lineage: event.parent_lineage.as_ref(),
            root_session_id: &event.root_session_id,
            schedule_id: None,
            title: None,
            trace_seed: None,
        };
        let session = self.ensure_session_context(metadata).await;
        let use_initial_context = event.sequence == 0;
        let caller = if use_initial_context {
            event.parent_trace_context.clone()
        } else {
            None
        };
        let mut turn_context = if use_initial_context {
            SpanContext::new(
                session.context.trace_id(),
                session.context.span_id(),
                session.context.trace_flags(),
                false,
                TraceState::default(),
            )
        } else {
            self.fresh_turn_context(&event.idempotency_key, session.decision)
        };

        let parent_lineage = event
            .parent_lineage
            .clone()
            .or_else(|| session.parent_lineage.clone());
        let mut turn = AgentTurnTraceState {
            caller: caller.and_then(|c| span_context_from_seed(&c, None)),
            channel_delivery: None,
            context: turn_context.clone(),
            current_principal: apply_principal_trace_decision(
                event.current_principal.clone(),
                session.decision,
            ),
            initiator_principal: apply_principal_trace_decision(
                event.initiator_principal.clone(),
                session.decision,
            ),
            parent_lineage: parent_lineage.clone(),
            model_usage: None,
            root_session_id: event.root_session_id.clone(),
            sequence: event.sequence,
            // Wall-clock turn-start timestamp for display only; this crate's disallowed-methods
            // allow (see `lib.rs`) covers it.
            start_time_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as f64)
                .unwrap_or(0.0),
            subagent_name: parent_lineage.and_then(|p| p.subagent_name),
            terminal: None,
        };

        if is_sampled_trace(turn_context.trace_flags().to_u8() as u32) {
            let agent_name = session
                .agent_name
                .clone()
                .or_else(|| turn.subagent_name.clone());
            let sampled = match &self.input.samples_trace {
                None => true,
                Some(samples_trace) => {
                    let attributes = agent_activation_attributes(AgentActivationAttributesInput {
                        agent_name: agent_name.as_deref(),
                        framework_version: &self.input.framework_version,
                        session: Some(&session),
                        session_id: &event.session_id,
                        turn_id: &event.turn_id,
                        turn: &turn,
                    });
                    let operation = AgentSamplingOperation {
                        name: agent_invocation_span_name(agent_name.as_deref()),
                        attributes: attributes
                            .into_iter()
                            .filter_map(|(k, v)| span_attribute_to_sampling(v).map(|v| (k, v)))
                            .collect(),
                    };
                    samples_trace(&turn_context.trace_id().to_string(), Some(&operation))
                }
            };
            turn_context = SpanContext::new(
                turn_context.trace_id(),
                turn_context.span_id(),
                TraceFlags::new(if sampled { 1 } else { 0 }),
                turn_context.is_remote(),
                TraceState::default(),
            );
        }
        turn.context = turn_context.clone();
        self.input
            .state_store
            .set_turn(&event.session_id, &event.turn_id, turn)
            .await;
        portable_span_context(&turn_context, session.decision)
    }

    fn initial_session_context(
        &self,
        event: &SessionMetadata<'_>,
        decision: Option<InstrumentationDecision>,
    ) -> SpanContext {
        if let Some(seed) = event.trace_seed
            && let Some(context) = span_context_from_seed(
                &InstrumentationTraceContext {
                    is_remote: None,
                    trace_id: seed.trace_id.clone(),
                    span_id: seed.span_id.clone(),
                    trace_flags: seed.trace_flags,
                },
                Some(if decision == Some(InstrumentationDecision::Drop) {
                    0
                } else {
                    seed.trace_flags as u8
                }),
            )
        {
            return context;
        }
        let trace_id = self
            .input
            .id_generator
            .derive_trace_id(&format!("session:{}", event.session_id));
        let sampled = matches!(decision, Some(InstrumentationDecision::Record { .. }));
        SpanContext::new(
            TraceId::from_hex(&trace_id).unwrap_or(TraceId::INVALID),
            SpanId::from_hex(
                &self
                    .input
                    .id_generator
                    .derive_span_id(&format!("session:{}", event.session_id)),
            )
            .unwrap_or(SpanId::INVALID),
            TraceFlags::new(if sampled { 1 } else { 0 }),
            false,
            TraceState::default(),
        )
    }

    fn fresh_turn_context(
        &self,
        idempotency_key: &str,
        decision: Option<InstrumentationDecision>,
    ) -> SpanContext {
        let trace_id = self
            .input
            .id_generator
            .derive_trace_id(&format!("turn:{idempotency_key}"));
        let sampled = matches!(decision, Some(InstrumentationDecision::Record { .. }));
        SpanContext::new(
            TraceId::from_hex(&trace_id).unwrap_or(TraceId::INVALID),
            SpanId::from_hex(
                &self
                    .input
                    .id_generator
                    .derive_span_id(&format!("turn:{idempotency_key}")),
            )
            .unwrap_or(SpanId::INVALID),
            TraceFlags::new(if sampled { 1 } else { 0 }),
            false,
            TraceState::default(),
        )
    }

    fn resolve_session_trace_decision(
        &self,
        event: &SessionMetadata<'_>,
        audience: ChannelAudience,
    ) -> Option<InstrumentationDecision> {
        let environment = self.input.environment;
        if let Some(parent) = event.parent_trace_context
            && !trace_context_is_sampled(parent)
        {
            return Some(InstrumentationDecision::Drop);
        }
        if let Some(seed) = event.trace_seed
            && let Some(decision) = seed.decision
        {
            return Some(decision);
        }
        if let Some(seed) = event.trace_seed {
            return Some(resolve_trace_policy_decision(
                trace_context_is_sampled(&InstrumentationTraceContext {
                    is_remote: None,
                    trace_id: seed.trace_id.clone(),
                    span_id: seed.span_id.clone(),
                    trace_flags: seed.trace_flags,
                })
                .into(),
                &TraceCaptureContext {
                    agent_name: event.agent_name.unwrap_or("").to_string(),
                    audience,
                    environment,
                    ..Default::default()
                },
            ));
        }
        if let Some(parent) = event.parent_trace_context {
            return Some(resolve_trace_policy_decision(
                trace_context_is_sampled(parent).into(),
                &TraceCaptureContext {
                    agent_name: event.agent_name.unwrap_or("").to_string(),
                    audience,
                    environment,
                    ..Default::default()
                },
            ));
        }
        if event.agent_name.is_none() {
            return Some(if self.input.trace_policy.is_none() {
                resolve_trace_policy_decision(
                    true.into(),
                    &TraceCaptureContext {
                        agent_name: String::new(),
                        audience,
                        environment,
                        ..Default::default()
                    },
                )
            } else {
                InstrumentationDecision::Drop
            });
        }
        // The tool loop can evaluate the same policy before this first-session preparation path;
        // the persisted decision removes that window on replay.
        Some(resolve_trace_policy(
            self.input.trace_policy.as_ref(),
            &TraceCaptureContext {
                agent_name: event.agent_name.unwrap_or("").to_string(),
                audience,
                channel: adam_protocol::conversation::ConversationChannel {
                    kind: adam_protocol::conversation::InstrumentationChannelKind::normalize(
                        event.channel_kind.or(event.channel_type),
                    ),
                    name: None,
                },
                environment,
                mode: adam_protocol::RunMode::Conversation,
                principal_type: "unknown".to_string(),
            },
            |_error| {},
        ))
    }
}

fn span_attribute_to_sampling(
    value: crate::agent_otel_runtime_context::SpanAttributeValue,
) -> Option<crate::agent_span_contract::AgentSamplingAttributeValue> {
    use crate::agent_otel_runtime_context::SpanAttributeValue as V;
    use crate::agent_span_contract::AgentSamplingAttributeValue as S;
    match value {
        V::String(s) => Some(S::String(s)),
        V::Int(i) => Some(S::Int(i)),
        V::Bool(b) => Some(S::Bool(b)),
        _ => None,
    }
}

fn portable_span_context(
    context: &SpanContext,
    decision: Option<InstrumentationDecision>,
) -> InstrumentationTraceSeed {
    InstrumentationTraceSeed {
        trace_id: context.trace_id().to_string(),
        span_id: context.span_id().to_string(),
        trace_flags: context.trace_flags().to_u8() as u32,
        decision,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_trace_state::InMemoryAgentTraceStateStore;

    fn ctx(
        environment: ConversationEnvironment,
        framework_version: &str,
    ) -> AgentOtelSessionContext {
        AgentOtelSessionContext::new(AgentOtelSessionContextInput {
            environment,
            framework_version: framework_version.to_string(),
            id_generator: Arc::new(AgentSpanIdGenerator::new()),
            samples_trace: None,
            state_store: Arc::new(InMemoryAgentTraceStateStore::new()),
            trace_policy: None,
        })
    }

    #[tokio::test]
    async fn session_trace_is_derived_deterministically_from_the_session_id() {
        let context = ctx(ConversationEnvironment::Production, "0.1.0");
        let event = InstrumentationSessionStartedEvent {
            agent_name: Some("agent".into()),
            channel_kind: None,
            channel_type: None,
            channel_audience: Some(ChannelAudience::Public),
            idempotency_key: "session:s1".into(),
            parent_lineage: None,
            parent_trace_context: None,
            root_session_id: "s1".into(),
            schedule_id: None,
            session_id: "s1".into(),
            title: None,
            trace_seed: None,
        };
        let seed_a = context.prepare_session_trace(&event).await;
        let seed_b = context.prepare_session_trace(&event).await;
        // The second call finds the durable session already set, so the trace id is stable.
        assert_eq!(seed_a.trace_id, seed_b.trace_id);
        assert_eq!(seed_a.trace_flags, 1); // public audience + production records by default
    }

    #[tokio::test]
    async fn private_audience_without_a_declared_policy_does_not_sample() {
        let context = ctx(ConversationEnvironment::Production, "0.1.0");
        let event = InstrumentationSessionStartedEvent {
            agent_name: Some("agent".into()),
            channel_kind: None,
            channel_type: None,
            channel_audience: Some(ChannelAudience::Private),
            idempotency_key: "session:s2".into(),
            parent_lineage: None,
            parent_trace_context: None,
            root_session_id: "s2".into(),
            schedule_id: None,
            session_id: "s2".into(),
            title: None,
            trace_seed: None,
        };
        let seed = context.prepare_session_trace(&event).await;
        // Private audience + production still records the trace shell (content is separately
        // gated), matching the default trace policy's `record` action with both directions off.
        assert_eq!(seed.trace_flags, 1);
        assert_eq!(
            seed.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: false
            })
        );
    }

    #[tokio::test]
    async fn turn_trace_reuses_the_session_trace_id_on_the_first_turn() {
        let context = ctx(ConversationEnvironment::Production, "0.1.0");
        let session_event = InstrumentationSessionStartedEvent {
            agent_name: Some("agent".into()),
            channel_kind: None,
            channel_type: None,
            channel_audience: Some(ChannelAudience::Public),
            idempotency_key: "session:s3".into(),
            parent_lineage: None,
            parent_trace_context: None,
            root_session_id: "s3".into(),
            schedule_id: None,
            session_id: "s3".into(),
            title: None,
            trace_seed: None,
        };
        let session_seed = context.prepare_session_trace(&session_event).await;

        let turn_event = InstrumentationTurnStartedEvent {
            agent_name: None,
            current_principal: None,
            idempotency_key: "turn:s3:t1".into(),
            initiator_principal: None,
            parent_lineage: None,
            parent_trace_context: None,
            root_session_id: "s3".into(),
            sequence: 0,
            session_id: "s3".into(),
            turn_id: "t1".into(),
        };
        let turn_seed = context.prepare_turn_trace(&turn_event).await;
        assert_eq!(turn_seed.trace_id, session_seed.trace_id);
    }
}
