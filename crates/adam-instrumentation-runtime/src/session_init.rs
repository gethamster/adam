//! Allocating a session's trace seed before the first turn (`instrumentation/session-init.ts`).
//!
//! Called once per session, as the run context is built: it decides whether this session is
//! traced at all, what content ceiling it inherits from a forwarding parent, and which trace and
//! span ids its first spans will carry.

use adam_context::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONVERSATION_CONTEXT_KEY, MODE_KEY,
    OTEL_TRACE_ENABLED_KEY, PARENT_TRACE_CONTEXT_KEY, SESSION_TRACE_SEED_KEY, SessionTraceSeed,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_protocol::conversation::{
    ConversationContext, ConversationContextFallback, resolve_conversation_context,
};
use adam_protocol::instrumentation::{
    ForwardedTraceAssertion, InstrumentationDecision, format_trace_content_ceiling,
    intersect_instrumentation_decisions, read_instrumentation_decision,
    trace_content_ceiling_to_decision,
};
use adam_protocol::session::SessionTraceContext;
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::sampled_trace::{
    is_sampled_trace, resolve_trace_policy, resolve_trace_policy_decision,
};

use crate::dev_environment::resolve_instrumentation_environment;
use crate::runtime::InstrumentationRuntime;
use crate::runtime_global::get_instrumentation_runtime;

/// `initializeSessionInstrumentation`.
pub fn initialize_session_instrumentation(
    agent_name: &str,
    ctx: &mut ContextContainer,
) -> InstrumentationDecision {
    let runtime = get_instrumentation_runtime();
    let parent_trace_context = ctx.get(&PARENT_TRACE_CONTEXT_KEY).cloned();
    let forwarded_trace_policy = parent_trace_context
        .as_ref()
        .and_then(|context| context.forwarded_trace_policy);
    let conversation = resolve_conversation_context(
        ctx.get(&CONVERSATION_CONTEXT_KEY),
        &ConversationContextFallback {
            channel_kind: ctx
                .get(&CHANNEL_INSTRUMENTATION_KEY)
                .map(|projection| projection.kind.clone()),
            environment: Some(resolve_instrumentation_environment()),
            forwarded_trace_policy,
            mode: ctx.get(&MODE_KEY).copied(),
            principal_type: ctx
                .get(&AUTH_KEY)
                .and_then(|auth| auth.as_ref())
                .map(|auth| auth.principal_type.clone()),
        },
        true,
    );
    let trace_seed = allocate_session_trace_seed(
        agent_name,
        &conversation,
        forwarded_trace_policy,
        parent_trace_context.as_ref(),
        runtime.as_deref(),
    );
    let decision = trace_seed
        .as_ref()
        .and_then(|seed| seed.decision)
        .unwrap_or_else(|| {
            resolve_trace_policy(
                runtime
                    .as_ref()
                    .and_then(|runtime| runtime.otel_settings())
                    .and_then(|settings| settings.trace_policy)
                    .as_ref(),
                &adam_instrumentation::trace_policy::TraceCaptureContext::new(
                    agent_name,
                    &conversation,
                ),
                |error| tracing::warn!(%error,"session trace policy failed"),
            )
        });
    if let Some(trace_seed) = trace_seed {
        ctx.set(&SESSION_TRACE_SEED_KEY, trace_seed.clone());
        if let Some(policy) = forwarded_trace_policy {
            tracing::info!(
                ceiling_effective = %match trace_seed.decision {
                    Some(InstrumentationDecision::Record {
                        record_inputs,
                        record_outputs,
                    }) => format_trace_content_ceiling(
                        adam_protocol::instrumentation::TraceContentCeiling {
                            record_inputs,
                            record_outputs,
                        },
                    ),
                    _ => "drop".to_string(),
                },
                ceiling_in = %format_trace_content_ceiling(policy.ceiling),
                origin_audience = %policy.origin_audience.as_str(),
                "resolved forwarded trace policy"
            );
        }
        if let (Some(_), Some(parent)) = (forwarded_trace_policy, parent_trace_context.as_ref()) {
            ctx.set(
                &PARENT_TRACE_CONTEXT_KEY,
                SessionTraceContext {
                    decision: trace_seed.decision,
                    forwarded_trace_policy: None,
                    span_id: parent.span_id.clone(),
                    trace_flags: trace_seed.trace_flags,
                    trace_id: parent.trace_id.clone(),
                },
            );
        }
    }
    ctx.set(
        &OTEL_TRACE_ENABLED_KEY,
        runtime
            .as_ref()
            .is_some_and(|runtime| runtime.prepare_session_trace.is_some()),
    );
    decision
}

fn allocate_session_trace_seed(
    agent_name: &str,
    conversation: &ConversationContext,
    forwarded_trace_policy: Option<ForwardedTraceAssertion>,
    parent_trace_context: Option<&SessionTraceContext>,
    runtime: Option<&InstrumentationRuntime>,
) -> Option<SessionTraceSeed> {
    let trace =
        adam_instrumentation::trace_policy::TraceCaptureContext::new(agent_name, conversation);
    let local_decision = || {
        resolve_trace_policy(
            runtime
                .and_then(|runtime| runtime.otel_settings())
                .and_then(|settings| settings.trace_policy)
                .as_ref(),
            &trace,
            |error| tracing::warn!(%error, "session trace policy failed"),
        )
    };
    if let Some(parent) = parent_trace_context {
        let forwarded_ceiling =
            forwarded_trace_policy.map(|policy| trace_content_ceiling_to_decision(policy.ceiling));
        let inherited_decision = read_instrumentation_decision(
            parent
                .decision
                .map(|decision| serde_json::to_value(decision).expect("decision serializes"))
                .as_ref(),
        );
        let parent_decision = if !is_sampled_trace(parent.trace_flags) {
            InstrumentationDecision::Drop
        } else {
            match (forwarded_ceiling, inherited_decision) {
                (Some(ceiling), None) => ceiling,
                (Some(ceiling), Some(inherited)) => {
                    intersect_instrumentation_decisions(ceiling, inherited)
                }
                (None, Some(inherited)) => inherited,
                (None, None) => resolve_trace_policy_decision(
                    is_sampled_trace(parent.trace_flags).into(),
                    &trace,
                ),
            }
        };
        let decision = match forwarded_trace_policy {
            Some(_) => intersect_instrumentation_decisions(parent_decision, local_decision()),
            None => parent_decision,
        };
        let generator = OwnedGenerator::from(runtime);
        return Some(SessionTraceContext {
            decision: Some(decision),
            forwarded_trace_policy,
            span_id: generator.as_ref().allocate_span_id(),
            trace_flags: if decision == InstrumentationDecision::Drop {
                0
            } else {
                parent.trace_flags
            },
            trace_id: generator.as_ref().generate_trace_id(),
        });
    }
    let runtime = runtime?;
    runtime.prepare_session_trace.as_ref()?;
    let generator = runtime.id_generator.clone()?;
    let decision = local_decision();
    let sampled = matches!(decision, InstrumentationDecision::Record { .. });
    Some(SessionTraceContext {
        decision: Some(decision),
        forwarded_trace_policy: None,
        span_id: generator.allocate_span_id(),
        trace_flags: u32::from(sampled),
        trace_id: generator.generate_trace_id(),
    })
}

/// The runtime's generator when one is installed, otherwise a fresh one (`input.runtime
/// ?.idGenerator ?? new AgentSpanIdGenerator()`).
enum OwnedGenerator {
    Shared(std::sync::Arc<AgentSpanIdGenerator>),
    Fresh(AgentSpanIdGenerator),
}

impl OwnedGenerator {
    fn from(runtime: Option<&InstrumentationRuntime>) -> Self {
        match runtime.and_then(|runtime| runtime.id_generator.clone()) {
            Some(generator) => OwnedGenerator::Shared(generator),
            None => OwnedGenerator::Fresh(AgentSpanIdGenerator::new()),
        }
    }
    fn as_ref(&self) -> &AgentSpanIdGenerator {
        match self {
            OwnedGenerator::Shared(generator) => generator,
            OwnedGenerator::Fresh(generator) => generator,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_runtime_and_no_parent_allocates_no_seed() {
        let mut ctx = ContextContainer::new();
        crate::runtime_global::reset_instrumentation_runtime();
        initialize_session_instrumentation("agent", &mut ctx);
        assert!(ctx.get(&SESSION_TRACE_SEED_KEY).is_none());
        assert_eq!(ctx.get(&OTEL_TRACE_ENABLED_KEY), Some(&false));
    }

    #[test]
    fn an_unsampled_parent_drops_the_child_trace() {
        let mut ctx = ContextContainer::new();
        crate::runtime_global::reset_instrumentation_runtime();
        ctx.set(
            &PARENT_TRACE_CONTEXT_KEY,
            SessionTraceContext {
                decision: None,
                forwarded_trace_policy: None,
                span_id: "0000000000000001".into(),
                trace_flags: 0,
                trace_id: "00000000000000000000000000000001".into(),
            },
        );
        initialize_session_instrumentation("agent", &mut ctx);
        let seed = ctx.get(&SESSION_TRACE_SEED_KEY).expect("seed");
        assert_eq!(seed.decision, Some(InstrumentationDecision::Drop));
        assert_eq!(seed.trace_flags, 0);
    }
}
