//! Serializes durable agent trace state to and from JSON (`tracing/agent-trace-context-codec.ts`).
//!
//! Parsing is defensive end to end: a malformed entry is dropped rather than failing the whole
//! decode, matching eve's `deserializeRecord` philosophy -- a corrupted or hand-edited durable
//! blob should degrade to "trace state is gone", never to "the session cannot resume".

use std::collections::HashMap;

use adam_instrumentation::lifecycle::{
    InstrumentationActionKind, InstrumentationActionOutcome, InstrumentationParentLineage,
    InstrumentationPrincipalSummary, InstrumentationPrincipalType, InstrumentationTraceContext,
    is_instrumentation_principal_type,
};
use adam_instrumentation::telemetry_budget::bounded_principal_id;
use adam_protocol::channel_audience::normalize_channel_audience;
use adam_protocol::instrumentation::{InstrumentationDecision, read_instrumentation_decision};
use serde_json::{Map, Value, json};

use crate::agent_trace_state::{
    AgentActionTraceState, AgentActionTraceTerminalState, AgentInvocationKind,
    AgentInvocationTraceState, AgentSessionTraceState, AgentTurnChannelDeliveryTraceState,
    AgentTurnModelUsage, AgentTurnTraceState, AgentTurnTraceTerminal, TurnSettledKind,
};
use crate::bounded_error::bounded_trace_error;
use crate::span_context::{span_context_from_json, span_context_to_json};

pub const AGENT_TRACE_CONTEXT_KEY: &str = "eve.harness.agentTrace";

#[derive(Clone, Debug, Default)]
pub struct AgentTraceContextState {
    pub action_anchors: HashMap<String, AgentActionTraceState>,
    pub actions: HashMap<String, AgentActionTraceState>,
    /// Insertion-ordered, as eve's plain-object record is: parallel invocations read back in the
    /// order they were recorded.
    pub invocations: indexmap::IndexMap<String, AgentInvocationTraceState>,
    pub sessions: HashMap<String, AgentSessionTraceState>,
    pub turns: HashMap<String, AgentTurnTraceState>,
}

pub fn empty_agent_trace_context_state() -> AgentTraceContextState {
    AgentTraceContextState::default()
}

// ---------------------------------------------------------------------------------------------
// Serialize
// ---------------------------------------------------------------------------------------------

pub fn serialize_agent_trace_context_state(state: &AgentTraceContextState) -> Value {
    json!({
        "actionAnchors": serialize_map(&state.action_anchors, serialize_action),
        "actions": serialize_map(&state.actions, serialize_action),
        "invocations": serialize_map(&state.invocations, serialize_invocation),
        "sessions": serialize_map(&state.sessions, serialize_session),
        "turns": serialize_map(&state.turns, serialize_turn),
    })
}

fn serialize_map<'a, T: 'a>(
    map: impl IntoIterator<Item = (&'a String, &'a T)>,
    serialize: impl Fn(&T) -> Value,
) -> Value {
    let mut object = Map::new();
    for (key, value) in map {
        object.insert(key.clone(), serialize(value));
    }
    Value::Object(object)
}

fn serialize_error_value(error: &Value) -> Value {
    let Some(message) = error.get("message").and_then(Value::as_str) else {
        return Value::Null;
    };
    let name = error.get("name").and_then(Value::as_str).unwrap_or("Error");
    let stack = error.get("stack").and_then(Value::as_str);
    let bounded = bounded_trace_error(name, message, stack);
    json!({"message": bounded.message, "name": bounded.name, "stack": bounded.stack})
}

fn serialize_action(state: &AgentActionTraceState) -> Value {
    json!({
        "attemptIndex": state.attempt_index,
        "callId": state.call_id,
        "channelAudience": state.channel_audience.map(|a| a.as_str()),
        "inputAttribute": state.input_attribute,
        "isWorkflowTool": state.is_workflow_tool,
        "kind": action_kind_str(state.kind),
        "name": state.name,
        "parent": trace_context_to_json(&state.parent),
        "rootSessionId": state.root_session_id,
        "sessionId": state.session_id,
        "spanId": state.span_id,
        "startTimeMs": state.start_time_ms,
        "stepIndex": state.step_index,
        "turnId": state.turn_id,
        "workflowName": state.workflow_name,
    })
}

fn serialize_invocation(state: &AgentInvocationTraceState) -> Value {
    let terminal = state.terminal.as_ref().map(|terminal| {
        json!({
            "acceptedAtMs": terminal.accepted_at_ms,
            "error": if state.record_outputs == Some(true) {
                terminal.error.as_ref().map(serialize_error_value).unwrap_or(Value::Null)
            } else {
                Value::Null
            },
            "outcome": action_outcome_str(terminal.outcome),
            "usage": terminal.usage,
        })
    });
    json!({
        "attemptIndex": state.attempt_index,
        "callId": state.call_id,
        "channelAudience": state.channel_audience.map(|a| a.as_str()),
        "kind": invocation_kind_str(state.kind),
        "name": state.name,
        "parent": trace_context_to_json(&state.parent),
        "parentActionCallId": state.parent_action_call_id,
        "recordOutputs": state.record_outputs,
        "rootSessionId": state.root_session_id,
        "sessionId": state.session_id,
        "spanId": state.span_id,
        "startTimeMs": state.start_time_ms,
        "stepIndex": state.step_index,
        "terminal": terminal,
        "turnId": state.turn_id,
    })
}

fn serialize_session(state: &AgentSessionTraceState) -> Value {
    json!({
        "agentName": state.agent_name,
        "channelAudience": state.channel_audience.map(|a| a.as_str()),
        "channelKind": state.channel_kind,
        "channelType": state.channel_type,
        "context": span_context_to_json(&state.context),
        "decision": state.decision.map(decision_to_json),
        "parentLineage": state.parent_lineage.as_ref().map(parent_lineage_to_json),
        "rootSessionId": state.root_session_id,
        "scheduleId": state.schedule_id,
        "title": state.title,
    })
}

fn serialize_turn(state: &AgentTurnTraceState) -> Value {
    let terminal = state.terminal.as_ref().map(|terminal| match terminal {
        AgentTurnTraceTerminal::Failed { error } => json!({
            "error": serialize_error_value(error),
            "type": "turn.failed",
        }),
        AgentTurnTraceTerminal::Settled { kind } => json!({
            "type": match kind {
                TurnSettledKind::Cancelled => "turn.cancelled",
                TurnSettledKind::Completed => "turn.completed",
            },
        }),
    });
    json!({
        "caller": state.caller.as_ref().map(span_context_to_json),
        "channelDelivery": state.channel_delivery.as_ref().map(|delivery| json!({
            "channelKind": delivery.channel_kind,
            "channelName": delivery.channel_name,
            "deliveryId": delivery.delivery_id,
            "inputAttribute": delivery.input_attribute,
            "requestId": delivery.request_id,
            "requestTraceContext": delivery.request_trace_context.as_ref().map(span_context_to_json),
        })),
        "context": span_context_to_json(&state.context),
        "currentPrincipal": state.current_principal.as_ref().map(principal_to_json),
        "initiatorPrincipal": state.initiator_principal.as_ref().map(principal_to_json),
        "modelUsage": state.model_usage.map(|usage| json!({
            "inputTokens": usage.input_tokens,
            "outputTokens": usage.output_tokens,
        })),
        "parentLineage": state.parent_lineage.as_ref().map(parent_lineage_to_json),
        "rootSessionId": state.root_session_id,
        "sequence": state.sequence,
        "startTimeMs": state.start_time_ms,
        "subagentName": state.subagent_name,
        "terminal": terminal,
    })
}

fn trace_context_to_json(context: &InstrumentationTraceContext) -> Value {
    json!({"traceId": context.trace_id, "spanId": context.span_id, "traceFlags": context.trace_flags})
}

fn decision_to_json(decision: InstrumentationDecision) -> Value {
    match decision {
        InstrumentationDecision::Drop => json!({"action": "drop"}),
        InstrumentationDecision::Record {
            record_inputs,
            record_outputs,
        } => {
            json!({"action": "record", "recordInputs": record_inputs, "recordOutputs": record_outputs})
        }
    }
}

fn parent_lineage_to_json(lineage: &InstrumentationParentLineage) -> Value {
    json!({
        "callId": lineage.call_id,
        "sessionId": lineage.session_id,
        "subagentName": lineage.subagent_name,
        "turnId": lineage.turn_id,
    })
}

fn principal_to_json(principal: &InstrumentationPrincipalSummary) -> Value {
    json!({"id": principal.id, "type": principal_type_str(principal.kind)})
}

fn action_kind_str(kind: InstrumentationActionKind) -> &'static str {
    match kind {
        InstrumentationActionKind::LoadSkill => "load-skill",
        InstrumentationActionKind::RemoteAgentCall => "remote-agent-call",
        InstrumentationActionKind::SubagentCall => "subagent-call",
        InstrumentationActionKind::ToolCall => "tool-call",
    }
}

fn invocation_kind_str(kind: AgentInvocationKind) -> &'static str {
    match kind {
        AgentInvocationKind::RemoteAgentCall => "remote-agent-call",
        AgentInvocationKind::SubagentCall => "subagent-call",
    }
}

fn action_outcome_str(outcome: InstrumentationActionOutcome) -> &'static str {
    match outcome {
        InstrumentationActionOutcome::Abandoned => "abandoned",
        InstrumentationActionOutcome::Cancelled => "cancelled",
        InstrumentationActionOutcome::Completed => "completed",
        InstrumentationActionOutcome::Failed => "failed",
        InstrumentationActionOutcome::Rejected => "rejected",
    }
}

fn principal_type_str(kind: InstrumentationPrincipalType) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------------------------
// Deserialize
// ---------------------------------------------------------------------------------------------

pub fn deserialize_agent_trace_context_state(data: &Value) -> AgentTraceContextState {
    let Some(object) = data.as_object() else {
        return empty_agent_trace_context_state();
    };
    AgentTraceContextState {
        action_anchors: deserialize_record(object.get("actionAnchors"), deserialize_action),
        actions: deserialize_record(object.get("actions"), deserialize_action),
        invocations: deserialize_record(object.get("invocations"), deserialize_invocation),
        sessions: deserialize_record(object.get("sessions"), deserialize_session),
        turns: deserialize_record(object.get("turns"), deserialize_turn),
    }
}

fn deserialize_record<T, M: Default + Extend<(String, T)>>(
    value: Option<&Value>,
    deserialize: impl Fn(&Value) -> Option<T>,
) -> M {
    let mut result = M::default();
    let Some(object) = value.and_then(Value::as_object) else {
        return result;
    };
    for (key, entry) in object {
        if let Some(parsed) = deserialize(entry) {
            result.extend([(key.clone(), parsed)]);
        }
    }
    result
}

fn deserialize_session(value: &Value) -> Option<AgentSessionTraceState> {
    let object = value.as_object()?;
    let context = span_context_from_json(object.get("context")?)?;
    Some(AgentSessionTraceState {
        agent_name: str_field(object, "agentName"),
        channel_audience: Some(normalize_channel_audience(object.get("channelAudience"))),
        channel_kind: str_field(object, "channelKind"),
        channel_type: str_field(object, "channelType"),
        context,
        decision: read_instrumentation_decision(object.get("decision")),
        parent_lineage: object
            .get("parentLineage")
            .and_then(deserialize_parent_lineage),
        root_session_id: str_field(object, "rootSessionId").unwrap_or_default(),
        schedule_id: str_field(object, "scheduleId"),
        title: str_field(object, "title"),
    })
}

fn deserialize_turn(value: &Value) -> Option<AgentTurnTraceState> {
    let object = value.as_object()?;
    let context = span_context_from_json(object.get("context")?)?;
    let start_time_ms = object.get("startTimeMs")?.as_f64()?;
    Some(AgentTurnTraceState {
        caller: object.get("caller").and_then(span_context_from_json),
        channel_delivery: object
            .get("channelDelivery")
            .and_then(deserialize_turn_channel_delivery),
        context,
        current_principal: object
            .get("currentPrincipal")
            .and_then(deserialize_principal_summary),
        initiator_principal: object
            .get("initiatorPrincipal")
            .and_then(deserialize_principal_summary),
        model_usage: object.get("modelUsage").and_then(deserialize_model_usage),
        parent_lineage: object
            .get("parentLineage")
            .and_then(deserialize_parent_lineage),
        root_session_id: str_field(object, "rootSessionId").unwrap_or_default(),
        sequence: object.get("sequence").and_then(Value::as_u64).unwrap_or(0),
        start_time_ms,
        subagent_name: str_field(object, "subagentName"),
        terminal: object.get("terminal").and_then(deserialize_turn_terminal),
    })
}

fn deserialize_turn_channel_delivery(value: &Value) -> Option<AgentTurnChannelDeliveryTraceState> {
    let object = value.as_object()?;
    Some(AgentTurnChannelDeliveryTraceState {
        channel_kind: str_field(object, "channelKind")?,
        channel_name: str_field(object, "channelName")?,
        delivery_id: str_field(object, "deliveryId")?,
        input_attribute: str_field(object, "inputAttribute"),
        request_id: str_field(object, "requestId"),
        request_trace_context: object
            .get("requestTraceContext")
            .and_then(span_context_from_json),
    })
}

fn deserialize_principal_summary(value: &Value) -> Option<InstrumentationPrincipalSummary> {
    let object = value.as_object()?;
    let kind_str = object.get("type")?.as_str()?;
    if !is_instrumentation_principal_type(kind_str) {
        return None;
    }
    let kind: InstrumentationPrincipalType =
        serde_json::from_value(Value::String(kind_str.to_string())).ok()?;
    let id = if kind_str == "none" {
        None
    } else {
        bounded_principal_id(object.get("id").and_then(Value::as_str))
    };
    Some(InstrumentationPrincipalSummary { id, kind })
}

fn deserialize_action(value: &Value) -> Option<AgentActionTraceState> {
    let object = value.as_object()?;
    let kind = parse_action_kind(object.get("kind")?.as_str()?)?;
    Some(AgentActionTraceState {
        attempt_index: object.get("attemptIndex")?.as_u64()? as u32,
        call_id: str_field(object, "callId")?,
        channel_audience: Some(normalize_channel_audience(object.get("channelAudience"))),
        input_attribute: str_field(object, "inputAttribute"),
        is_workflow_tool: (object.get("isWorkflowTool").and_then(Value::as_bool) == Some(true))
            .then_some(true),
        kind,
        name: str_field(object, "name")?,
        parent: deserialize_trace_context(object.get("parent")?)?,
        root_session_id: str_field(object, "rootSessionId")?,
        session_id: str_field(object, "sessionId")?,
        span_id: str_field(object, "spanId")?,
        start_time_ms: object.get("startTimeMs")?.as_f64()?,
        step_index: object.get("stepIndex")?.as_u64()? as u32,
        turn_id: str_field(object, "turnId")?,
        workflow_name: str_field(object, "workflowName"),
    })
}

fn deserialize_invocation(value: &Value) -> Option<AgentInvocationTraceState> {
    // Reuses the action parser for the fields the two share; a durable blob written before the
    // invocation `name` field existed has none, so it falls back to empty rather than failing.
    let mut shared = value.clone();
    if let Some(object) = shared.as_object_mut() {
        object
            .entry("name")
            .or_insert_with(|| Value::String(String::new()));
    }
    let action = deserialize_action(&shared)?;
    let kind = match action.kind {
        InstrumentationActionKind::RemoteAgentCall => AgentInvocationKind::RemoteAgentCall,
        InstrumentationActionKind::SubagentCall => AgentInvocationKind::SubagentCall,
        _ => return None,
    };
    let object = value.as_object()?;
    let parent_action_call_id = str_field(object, "parentActionCallId")?;
    Some(AgentInvocationTraceState {
        attempt_index: action.attempt_index,
        call_id: action.call_id,
        name: action.name,
        channel_audience: action.channel_audience,
        kind,
        parent: action.parent,
        parent_action_call_id,
        record_outputs: Some(
            object
                .get("recordOutputs")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        ),
        root_session_id: action.root_session_id,
        session_id: action.session_id,
        span_id: action.span_id,
        start_time_ms: action.start_time_ms,
        step_index: action.step_index,
        terminal: object.get("terminal").and_then(deserialize_action_terminal),
        turn_id: action.turn_id,
    })
}

fn deserialize_action_terminal(value: &Value) -> Option<AgentActionTraceTerminalState> {
    let object = value.as_object()?;
    let outcome = parse_action_outcome(object.get("outcome")?.as_str()?)?;
    Some(AgentActionTraceTerminalState {
        accepted_at_ms: object.get("acceptedAtMs").and_then(Value::as_f64),
        error: object.get("error").and_then(deserialize_error_value),
        outcome,
        usage: object
            .get("usage")
            .cloned()
            .filter(Value::is_object)
            .and_then(|v| serde_json::from_value(v).ok()),
    })
}

fn deserialize_error_value(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    object.get("message").and_then(Value::as_str)?;
    Some(value.clone())
}

fn deserialize_model_usage(value: &Value) -> Option<AgentTurnModelUsage> {
    let object = value.as_object()?;
    let input_tokens = object.get("inputTokens").and_then(Value::as_u64);
    let output_tokens = object.get("outputTokens").and_then(Value::as_u64);
    if input_tokens.is_none() && output_tokens.is_none() {
        return None;
    }
    Some(AgentTurnModelUsage {
        input_tokens,
        output_tokens,
    })
}

fn deserialize_parent_lineage(value: &Value) -> Option<InstrumentationParentLineage> {
    let object = value.as_object()?;
    Some(InstrumentationParentLineage {
        call_id: str_field(object, "callId")?,
        session_id: str_field(object, "sessionId")?,
        subagent_name: str_field(object, "subagentName"),
        turn_id: str_field(object, "turnId")?,
    })
}

fn deserialize_turn_terminal(value: &Value) -> Option<AgentTurnTraceTerminal> {
    let object = value.as_object()?;
    let kind_str = object.get("type")?.as_str()?;
    match kind_str {
        "turn.failed" => Some(AgentTurnTraceTerminal::Failed {
            error: object
                .get("error")
                .and_then(deserialize_error_value)
                .unwrap_or(Value::Null),
        }),
        "turn.cancelled" => Some(AgentTurnTraceTerminal::Settled {
            kind: TurnSettledKind::Cancelled,
        }),
        "turn.completed" => Some(AgentTurnTraceTerminal::Settled {
            kind: TurnSettledKind::Completed,
        }),
        _ => None,
    }
}

fn deserialize_trace_context(value: &Value) -> Option<InstrumentationTraceContext> {
    let object = value.as_object()?;
    Some(InstrumentationTraceContext {
        is_remote: object.get("isRemote").and_then(Value::as_bool),
        trace_id: str_field(object, "traceId")?,
        span_id: str_field(object, "spanId")?,
        trace_flags: object.get("traceFlags")?.as_u64()? as u32,
    })
}

fn parse_action_kind(value: &str) -> Option<InstrumentationActionKind> {
    match value {
        "load-skill" => Some(InstrumentationActionKind::LoadSkill),
        "remote-agent-call" => Some(InstrumentationActionKind::RemoteAgentCall),
        "subagent-call" => Some(InstrumentationActionKind::SubagentCall),
        "tool-call" => Some(InstrumentationActionKind::ToolCall),
        _ => None,
    }
}

fn parse_action_outcome(value: &str) -> Option<InstrumentationActionOutcome> {
    match value {
        "abandoned" => Some(InstrumentationActionOutcome::Abandoned),
        "cancelled" => Some(InstrumentationActionOutcome::Cancelled),
        "completed" => Some(InstrumentationActionOutcome::Completed),
        "failed" => Some(InstrumentationActionOutcome::Failed),
        "rejected" => Some(InstrumentationActionOutcome::Rejected),
        _ => None,
    }
}

fn str_field(object: &Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(Value::as_str).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ChannelAudience;
    use opentelemetry::trace::SpanContext;

    #[test]
    fn session_round_trips_through_json() {
        let state = AgentSessionTraceState {
            channel_audience: Some(ChannelAudience::Public),
            agent_name: Some("agent".into()),
            channel_kind: None,
            channel_type: None,
            context: SpanContext::empty_context(),
            decision: Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            }),
            parent_lineage: None,
            root_session_id: "root".into(),
            schedule_id: None,
            title: Some("hi".into()),
        };
        let mut full = AgentTraceContextState::default();
        full.sessions.insert("s1".to_string(), state.clone());
        let json = serialize_agent_trace_context_state(&full);
        let back = deserialize_agent_trace_context_state(&json);
        let restored = back.sessions.get("s1").unwrap();
        assert_eq!(restored.agent_name, state.agent_name);
        assert_eq!(restored.decision, state.decision);
        assert_eq!(restored.title, state.title);
    }

    #[test]
    fn malformed_entries_are_skipped_not_fatal() {
        let json = serde_json::json!({
            "sessions": {"bad": {"missing": "context"}, "also-bad": "not an object"},
            "turns": {},
            "actions": {},
            "actionAnchors": {},
            "invocations": {},
        });
        let state = deserialize_agent_trace_context_state(&json);
        assert!(state.sessions.is_empty());
    }

    /// Ported from eve's `it.each(...)("restores bounded principal summaries from $input", ...)`.
    #[test]
    fn restores_bounded_principal_summaries() {
        use adam_instrumentation::lifecycle::INSTRUMENTATION_PRINCIPAL_TYPES;

        for kind_str in INSTRUMENTATION_PRINCIPAL_TYPES {
            let kind: InstrumentationPrincipalType =
                serde_json::from_value(Value::String(kind_str.to_string())).unwrap();
            let input = serde_json::json!({"type": kind_str, "id": "user-123"});
            let expected = Some(InstrumentationPrincipalSummary {
                id: (kind_str != "none").then(|| "user-123".to_string()),
                kind,
            });
            assert_principal_round_trip(&input, expected);
        }

        // Unrecognized principal type: dropped entirely.
        assert_principal_round_trip(
            &serde_json::json!({"type": "unrecognized", "id": "user-123"}),
            None,
        );

        // Out-of-bounds ids collapse to a bare `{type}` summary.
        let long_id = "x".repeat(1025);
        let long_emoji_id = "\u{1f600}".repeat(257);
        for id in [
            Value::Null,
            Value::String(String::new()),
            Value::String(long_id),
            Value::String(long_emoji_id),
        ] {
            let input = serde_json::json!({"type": "user", "id": id});
            assert_principal_round_trip(
                &input,
                Some(InstrumentationPrincipalSummary {
                    id: None,
                    kind: InstrumentationPrincipalType::User,
                }),
            );
        }
    }

    fn assert_principal_round_trip(
        input: &Value,
        expected: Option<InstrumentationPrincipalSummary>,
    ) {
        let json = serde_json::json!({
            "turns": {
                "turn": {
                    "context": {"spanId": "2".repeat(16), "traceFlags": 1, "traceId": "1".repeat(32)},
                    "currentPrincipal": input,
                    "initiatorPrincipal": input,
                    "startTimeMs": 1,
                },
            },
        });
        let state = deserialize_agent_trace_context_state(&json);
        let turn = state.turns.get("turn").expect("turn present");
        assert_eq!(turn.current_principal, expected);
        assert_eq!(turn.initiator_principal, expected);
    }

    #[test]
    fn invocation_terminal_error_is_dropped_unless_record_outputs() {
        let action = AgentInvocationTraceState {
            attempt_index: 0,
            call_id: "c1".into(),
            channel_audience: None,
            kind: AgentInvocationKind::SubagentCall,
            name: "child".into(),
            parent: InstrumentationTraceContext {
                is_remote: None,
                trace_id: "0".repeat(32),
                span_id: "0".repeat(16),
                trace_flags: 1,
            },
            parent_action_call_id: "parent-c1".into(),
            record_outputs: Some(false),
            root_session_id: "root".into(),
            session_id: "s1".into(),
            span_id: "a".repeat(16),
            start_time_ms: 0.0,
            step_index: 0,
            terminal: Some(AgentActionTraceTerminalState {
                accepted_at_ms: None,
                error: Some(serde_json::json!({"message": "secret failure"})),
                outcome: InstrumentationActionOutcome::Failed,
                usage: None,
            }),
            turn_id: "t1".into(),
        };
        let mut full = AgentTraceContextState::default();
        full.invocations.insert("k".to_string(), action);
        let json = serialize_agent_trace_context_state(&full);
        let serialized_error = &json["invocations"]["k"]["terminal"]["error"];
        assert!(serialized_error.is_null());
    }
}
