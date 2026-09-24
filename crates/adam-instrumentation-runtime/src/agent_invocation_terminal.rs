//! Terminal bookkeeping for nested agent invocations (`tracing/agent-invocation-terminal.ts`).
//!
//! An invocation span is materialized long after its own step ended, so its terminal is recorded
//! straight onto the serialized workflow context that the settlement step is about to commit.

use adam_context::{deserialize_context, scoped, serialize_context, share};
use adam_instrumentation::lifecycle::{InstrumentationActionOutcome, InstrumentationUsage};
use adam_instrumentation::native_events::instrumentation_usage;
use adam_instrumentation::telemetry_budget::truncate_telemetry_text;
use adam_protocol::action_types::SubagentChildResult;
use adam_protocol::agent_turn_outcome::{AgentTurnOutcome, AgentTurnResult};
use adam_protocol::{JsonObject, JsonValue};
use adam_tracing::agent_trace_context_codec::{
    AGENT_TRACE_CONTEXT_KEY, deserialize_agent_trace_context_state,
    serialize_agent_trace_context_state,
};
use adam_tracing::agent_trace_state::AgentActionTraceTerminalState;
use adam_tracing::bounded_error::bounded_trace_error;
use futures::FutureExt as _;

use crate::runtime_global::get_instrumentation_runtime;

/// `recordNestedAgentInvocationTerminal`.
pub fn record_nested_agent_invocation_terminal(
    call_id: &str,
    serialized_context: &JsonObject,
    session_id: &str,
    terminal: AgentActionTraceTerminalState,
    turn_id: Option<&str>,
) -> JsonObject {
    let Some(raw) = serialized_context.get(AGENT_TRACE_CONTEXT_KEY) else {
        return serialized_context.clone();
    };
    let mut state = deserialize_agent_trace_context_state(raw);
    let Some(key) = state
        .invocations
        .iter()
        .find(|(_, invocation)| {
            invocation.session_id == session_id
                && turn_id.is_none_or(|turn_id| invocation.turn_id == turn_id)
                && invocation.call_id == call_id
        })
        .map(|(key, _)| key.clone())
    else {
        return serialized_context.clone();
    };
    let invocation = state.invocations.get_mut(&key).expect("just found");
    if invocation.terminal.is_some() {
        return serialized_context.clone();
    }
    let records_error = invocation.record_outputs == Some(true);
    invocation.terminal = Some(AgentActionTraceTerminalState {
        error: match (&terminal.error, records_error) {
            (Some(error), true) => Some(invocation_error(error)),
            _ => None,
        },
        ..terminal
    });
    let mut next = serialized_context.clone();
    next.insert(
        AGENT_TRACE_CONTEXT_KEY.to_string(),
        serialize_agent_trace_context_state(&state),
    );
    next
}

/// `settleAgentInvocationTrace`.
pub fn settle_agent_invocation_trace(
    accepted_at_ms: f64,
    result: &SubagentChildResult,
    serialized_context: &JsonObject,
    session_id: &str,
) -> JsonObject {
    let (turn_result, usage_delta) = match &result.outcome {
        AgentTurnOutcome::Parked {
            result,
            usage_delta,
        }
        | AgentTurnOutcome::Terminal {
            result,
            usage_delta,
        } => (result, usage_delta),
    };
    let usage = result.usage.as_ref().unwrap_or(usage_delta);
    record_nested_agent_invocation_terminal(
        &result.call_id,
        serialized_context,
        session_id,
        AgentActionTraceTerminalState {
            accepted_at_ms: Some(accepted_at_ms),
            error: match turn_result {
                AgentTurnResult::Failed { error } => Some(invocation_error(error)),
                _ => None,
            },
            outcome: match turn_result {
                AgentTurnResult::Succeeded { .. } => InstrumentationActionOutcome::Completed,
                AgentTurnResult::Cancelled => InstrumentationActionOutcome::Cancelled,
                AgentTurnResult::Failed { .. } => InstrumentationActionOutcome::Failed,
            },
            usage: Some(child_usage(usage)),
        },
        None,
    )
}

fn child_usage(usage: &adam_protocol::TokenUsage) -> InstrumentationUsage {
    instrumentation_usage(
        Some(usage.input_tokens),
        Some(usage.output_tokens),
        Some(usage.cache_read_tokens),
        Some(usage.cache_write_tokens),
    )
}

/// Materializes every settled invocation span parked on a serialized context
/// (`flushAgentInvocationTraces`).
///
/// Called inside dispatch/settlement steps, so replay reuses the flushed context.
pub async fn flush_agent_invocation_traces(serialized_context: &JsonObject) -> JsonObject {
    if !serialized_context.contains_key(AGENT_TRACE_CONTEXT_KEY) {
        return serialized_context.clone();
    }
    let Some(runtime) = get_instrumentation_runtime() else {
        return serialized_context.clone();
    };
    let Some(flush) = runtime.flush_settled_invocations.clone() else {
        return serialized_context.clone();
    };
    match deserialize_context(serialized_context.clone()).await {
        Ok(container) => {
            let ctx = share(container);
            if let Err(panic) = std::panic::AssertUnwindSafe(scoped(ctx.clone(), flush()))
                .catch_unwind()
                .await
            {
                let message = panic_message(&panic);
                tracing::warn!(%message, "settled invocation flush failed");
                return serialized_context.clone();
            }
            let flushed = {
                let guard = ctx.lock();
                serialize_context(&guard)
            };
            match flushed {
                Ok(flushed) => {
                    let mut next = serialized_context.clone();
                    match flushed.get(AGENT_TRACE_CONTEXT_KEY) {
                        Some(value) => {
                            next.insert(AGENT_TRACE_CONTEXT_KEY.to_string(), value.clone());
                        }
                        None => {
                            next.remove(AGENT_TRACE_CONTEXT_KEY);
                        }
                    }
                    next
                }
                Err(error) => {
                    tracing::warn!(%error, "could not materialize settled invocation traces");
                    serialized_context.clone()
                }
            }
        }
        Err(error) => {
            tracing::warn!(%error, "could not materialize settled invocation traces");
            serialized_context.clone()
        }
    }
}

/// A human-readable message from a caught panic payload, for the flush-failure log line.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        message.to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Projects any thrown value onto a telemetry-budgeted error record (`invocationError`).
pub fn invocation_error(value: &JsonValue) -> JsonValue {
    let bounded = match value {
        JsonValue::String(text) => bounded_trace_error("Error", text, None),
        JsonValue::Object(object) => {
            let message = object.get("message").and_then(JsonValue::as_str);
            let name = object
                .get("name")
                .and_then(JsonValue::as_str)
                .unwrap_or("Error");
            match message {
                Some(message) => bounded_trace_error(
                    name,
                    &truncate_telemetry_text(message, 4096),
                    object.get("stack").and_then(JsonValue::as_str),
                ),
                None => bounded_trace_error("Error", "Agent invocation failed.", None),
            }
        }
        _ => bounded_trace_error("Error", "Agent invocation failed.", None),
    };
    let mut out = JsonObject::new();
    out.insert("name".into(), JsonValue::String(bounded.name));
    out.insert("message".into(), JsonValue::String(bounded.message));
    if let Some(stack) = bounded.stack {
        out.insert("stack".into(), JsonValue::String(stack));
    }
    JsonValue::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_string_becomes_a_bounded_message() {
        let error = invocation_error(&json!("boom"));
        assert_eq!(
            error.get("message").and_then(JsonValue::as_str),
            Some("boom")
        );
        assert_eq!(error.get("name").and_then(JsonValue::as_str), Some("Error"));
    }

    #[test]
    fn a_message_bearing_object_keeps_its_name() {
        let error = invocation_error(&json!({"name": "ToolError", "message": "nope"}));
        assert_eq!(
            error.get("name").and_then(JsonValue::as_str),
            Some("ToolError")
        );
        assert_eq!(
            error.get("message").and_then(JsonValue::as_str),
            Some("nope")
        );
    }

    #[test]
    fn anything_else_is_a_generic_failure() {
        let error = invocation_error(&json!(7));
        assert_eq!(
            error.get("message").and_then(JsonValue::as_str),
            Some("Agent invocation failed.")
        );
    }

    #[test]
    fn a_context_without_trace_state_is_returned_untouched() {
        let serialized = JsonObject::new();
        let next = record_nested_agent_invocation_terminal(
            "c1",
            &serialized,
            "s1",
            AgentActionTraceTerminalState {
                accepted_at_ms: Some(1.0),
                error: None,
                outcome: InstrumentationActionOutcome::Completed,
                usage: None,
            },
            None,
        );
        assert!(next.is_empty());
    }
}
