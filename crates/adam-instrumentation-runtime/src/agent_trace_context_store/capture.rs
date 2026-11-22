//! Applies the accepted session capture ceiling before retained trace state is reused.

use adam_context::keys::{SESSION_ID_KEY, SESSION_TRACE_SEED_KEY};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_protocol::instrumentation::{
    InstrumentationDecision, intersect_instrumentation_decisions, resolve_forwarded_trace_seed,
};
use adam_tracing::agent_trace_context_codec::AgentTraceContextState;
use adam_tracing::agent_trace_state::AgentTurnTraceTerminal;

pub(super) fn narrow_accepted_capture(
    context: &ContextContainer,
    state: &mut AgentTraceContextState,
) -> bool {
    let Some(session_id) = context.get(&SESSION_ID_KEY) else {
        return false;
    };
    let Some(seed) = context.get(&SESSION_TRACE_SEED_KEY) else {
        return false;
    };
    let Some(incoming) = resolve_forwarded_trace_seed(
        Some(&crate::prepare_trace_context::forwarded_seed_state(seed)),
        None,
    )
    .and_then(|seed| seed.decision) else {
        return false;
    };
    let decision = state.sessions.get(session_id).map_or(incoming, |session| {
        let previous = if session.context.is_sampled() {
            session.decision.unwrap_or(incoming)
        } else {
            InstrumentationDecision::Drop
        };
        intersect_instrumentation_decisions(previous, incoming)
    });
    let (inputs, outputs) = match decision {
        InstrumentationDecision::Drop => (false, false),
        InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        } => (record_inputs, record_outputs),
    };
    let mut changed = false;
    if let Some(session) = state.sessions.get_mut(session_id) {
        if session.decision != Some(decision) {
            session.decision = Some(decision);
            changed = true;
        }
        if !inputs {
            changed |= session.title.take().is_some();
        }
    }
    if !inputs {
        for action in state
            .actions
            .values_mut()
            .chain(state.action_anchors.values_mut())
        {
            if &action.session_id == session_id {
                changed |= action.input_attribute.take().is_some();
            }
        }
    }
    for invocation in state.invocations.values_mut() {
        if &invocation.session_id != session_id {
            continue;
        }
        if !outputs && invocation.record_outputs != Some(false) {
            invocation.record_outputs = Some(false);
            changed = true;
        }
        if !(inputs && outputs)
            && let Some(terminal) = &mut invocation.terminal
        {
            changed |= terminal.error.take().is_some();
        }
    }
    for (key, turn) in &mut state.turns {
        if key
            .split_once('\0')
            .is_none_or(|(owner, _)| owner != session_id)
        {
            continue;
        }
        if !inputs && let Some(delivery) = &mut turn.channel_delivery {
            changed |= delivery.input_attribute.take().is_some();
        }
        if !outputs
            && let Some(AgentTurnTraceTerminal::Failed { error }) = &mut turn.terminal
            && !error.is_null()
        {
            *error = serde_json::Value::Null;
            changed = true;
        }
    }
    changed
}
