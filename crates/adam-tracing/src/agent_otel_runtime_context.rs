//! Span attribute shaping for agent activation and merged runtime context
//! (`tracing/agent-otel-runtime-context.ts`).

use std::collections::BTreeMap;

use adam_protocol::conversation::InstrumentationChannelKind;

use crate::agent_otel_attributes::{AgentTraceIdentityValue, agent_trace_identity_attributes};
use crate::agent_span_contract::agent_invocation_span_name;
use crate::agent_span_naming::agent_span_naming_attributes;
use crate::agent_trace_state::{AgentSessionTraceState, AgentTurnTraceState};

#[derive(Clone, Debug, PartialEq)]
pub enum SpanAttributeValue {
    String(String),
    Int(i64),
    Bool(bool),
    StringArray(Vec<String>),
    IntArray(Vec<i64>),
    BoolArray(Vec<bool>),
}

impl From<AgentTraceIdentityValue> for SpanAttributeValue {
    fn from(value: AgentTraceIdentityValue) -> Self {
        match value {
            AgentTraceIdentityValue::String(s) => SpanAttributeValue::String(s),
            AgentTraceIdentityValue::Int(i) => SpanAttributeValue::Int(i as i64),
        }
    }
}

pub struct AgentActivationAttributesInput<'a> {
    pub agent_name: Option<&'a str>,
    pub framework_version: &'a str,
    pub session: Option<&'a AgentSessionTraceState>,
    pub session_id: &'a str,
    pub turn_id: &'a str,
    pub turn: &'a AgentTurnTraceState,
}

pub fn agent_activation_attributes(
    input: AgentActivationAttributesInput,
) -> BTreeMap<String, SpanAttributeValue> {
    let mut attributes = BTreeMap::new();
    let decision = input.session.and_then(|s| s.decision);
    let records_trace = matches!(
        decision,
        Some(adam_protocol::instrumentation::InstrumentationDecision::Record { .. })
    );
    let records_inputs = records_trace
        && matches!(
            decision,
            Some(
                adam_protocol::instrumentation::InstrumentationDecision::Record {
                    record_inputs: true,
                    ..
                }
            )
        );
    let records_outputs = records_trace
        && matches!(
            decision,
            Some(
                adam_protocol::instrumentation::InstrumentationDecision::Record {
                    record_outputs: true,
                    ..
                }
            )
        );
    let parent_lineage = input
        .turn
        .parent_lineage
        .clone()
        .or_else(|| input.session.and_then(|s| s.parent_lineage.clone()));
    let is_subagent = parent_lineage.is_some();

    let channel_kind = input
        .turn
        .channel_delivery
        .as_ref()
        .map(|c| c.channel_kind.clone())
        .or_else(|| {
            if is_subagent {
                None
            } else {
                input.session.and_then(|s| {
                    s.channel_kind.clone().or_else(|| {
                        s.channel_type.as_deref().map(|t| {
                            InstrumentationChannelKind::normalize(Some(t))
                                .as_str()
                                .to_string()
                        })
                    })
                })
            }
        });
    let schedule_id = if is_subagent {
        None
    } else {
        input.session.and_then(|s| s.schedule_id.clone())
    };
    let origin = if is_subagent || channel_kind.is_none() {
        None
    } else if schedule_id.is_some() {
        Some("schedule")
    } else {
        Some("channel")
    };

    macro_rules! set_str {
        ($key:expr, $value:expr) => {
            if let Some(value) = $value {
                attributes.insert(
                    $key.to_string(),
                    SpanAttributeValue::String(value.to_string()),
                );
            }
        };
    }
    macro_rules! set_bool {
        ($key:expr, $value:expr) => {
            if let Some(value) = $value {
                attributes.insert($key.to_string(), SpanAttributeValue::Bool(value));
            }
        };
    }

    attributes.insert(
        "agent.framework.name".to_string(),
        SpanAttributeValue::String("eve".to_string()),
    );
    set_str!("agent.framework.version", Some(input.framework_version));
    set_str!("agent.name", input.agent_name);
    if let Some(session) = input.session {
        set_str!(
            "agent.channel.audience",
            Some(
                session
                    .channel_audience
                    .map(|a| a.as_str())
                    .unwrap_or("unknown")
            )
        );
    }
    for (key, value) in agent_principal_attributes(input.turn) {
        attributes.insert(key, SpanAttributeValue::String(value));
    }
    if let Some(delivery) = &input.turn.channel_delivery {
        set_str!(
            "agent.channel.delivery.id",
            Some(delivery.delivery_id.as_str())
        );
        set_str!(
            "agent.channel.delivery.input",
            delivery.input_attribute.as_deref()
        );
        set_str!("agent.channel.name", Some(delivery.channel_name.as_str()));
        set_str!("agent.channel.request.id", delivery.request_id.as_deref());
    }
    set_str!("agent.channel.kind", channel_kind.as_deref());
    set_str!(
        "agent.parent_call.id",
        parent_lineage.as_ref().map(|p| p.call_id.as_str())
    );
    set_str!(
        "agent.parent_run.id",
        parent_lineage.as_ref().map(|p| p.session_id.as_str())
    );
    attributes.insert(
        "agent.run.type".to_string(),
        SpanAttributeValue::String(if is_subagent { "subagent" } else { "session" }.to_string()),
    );
    set_str!("agent.schedule.id", schedule_id.as_deref());
    set_str!("agent.session.origin", origin);
    if !is_subagent && records_inputs {
        set_str!(
            "agent.session.title",
            input.session.and_then(|s| s.title.as_deref())
        );
    }
    set_str!("agent.subagent.name", input.turn.subagent_name.as_deref());
    set_bool!("agent.trace.content.input", Some(records_inputs));
    set_bool!("agent.trace.content.output", Some(records_outputs));
    set_str!("agent.turn.id", Some(input.turn_id));
    attributes.insert(
        "agent.turn.sequence".to_string(),
        SpanAttributeValue::Int(input.turn.sequence as i64),
    );
    set_str!("gen_ai.agent.name", input.agent_name);
    attributes.insert(
        "gen_ai.operation.name".to_string(),
        SpanAttributeValue::String("invoke_agent".to_string()),
    );
    for (key, value) in agent_span_naming_attributes(
        &agent_invocation_span_name(input.agent_name),
        Some("invoke_agent"),
    ) {
        attributes.insert(key.to_string(), SpanAttributeValue::String(value));
    }
    for (key, value) in
        agent_trace_identity_attributes(&input.turn.root_session_id, input.session_id)
    {
        attributes.insert(key.to_string(), value.into());
    }
    attributes
}

fn principal_type_str(
    kind: adam_instrumentation::lifecycle::InstrumentationPrincipalType,
) -> String {
    // The wire form is kebab-case (`"local-dev"`, ...), which only the type's `Serialize` impl
    // knows; a `Debug`-based lowercase would collapse `LocalDev` to `"localdev"`.
    serde_json::to_value(kind)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

pub fn agent_principal_attributes(turn: &AgentTurnTraceState) -> BTreeMap<String, String> {
    let mut attributes = BTreeMap::new();
    if let Some(current) = &turn.current_principal {
        if let Some(id) = &current.id {
            attributes.insert("agent.principal.current.id".to_string(), id.clone());
        }
        attributes.insert(
            "agent.principal.current.type".to_string(),
            principal_type_str(current.kind),
        );
    }
    if let Some(initiator) = &turn.initiator_principal {
        if let Some(id) = &initiator.id {
            attributes.insert("agent.principal.initiator.id".to_string(), id.clone());
        }
        attributes.insert(
            "agent.principal.initiator.type".to_string(),
            principal_type_str(initiator.kind),
        );
    }
    attributes
}

/// Flattens merged runtime context into AI SDK-compatible span attributes.
pub fn runtime_context_attributes(
    runtime_context: Option<&serde_json::Map<String, serde_json::Value>>,
) -> BTreeMap<String, SpanAttributeValue> {
    let mut attributes = BTreeMap::new();
    let Some(runtime_context) = runtime_context else {
        return attributes;
    };
    for (key, value) in runtime_context {
        flatten_context_attribute(
            &mut attributes,
            &format!("ai.settings.context.{key}"),
            value,
        );
    }
    attributes
}

fn flatten_context_attribute(
    attributes: &mut BTreeMap<String, SpanAttributeValue>,
    key: &str,
    value: &serde_json::Value,
) {
    use serde_json::Value;
    match value {
        Value::Null => {}
        Value::String(s) => {
            attributes.insert(key.to_string(), SpanAttributeValue::String(s.clone()));
        }
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                attributes.insert(key.to_string(), SpanAttributeValue::Int(i));
            }
        }
        Value::Bool(b) => {
            attributes.insert(key.to_string(), SpanAttributeValue::Bool(*b));
        }
        Value::Array(items) => {
            if items.iter().all(|v| v.is_string()) {
                attributes.insert(
                    key.to_string(),
                    SpanAttributeValue::StringArray(
                        items
                            .iter()
                            .map(|v| v.as_str().unwrap().to_string())
                            .collect(),
                    ),
                );
            } else if items.iter().all(|v| v.is_i64() || v.is_u64()) {
                attributes.insert(
                    key.to_string(),
                    SpanAttributeValue::IntArray(
                        items.iter().map(|v| v.as_i64().unwrap_or(0)).collect(),
                    ),
                );
            } else if items.iter().all(|v| v.is_boolean()) {
                attributes.insert(
                    key.to_string(),
                    SpanAttributeValue::BoolArray(
                        items.iter().map(|v| v.as_bool().unwrap()).collect(),
                    ),
                );
            }
            // A mixed-type array is dropped, matching eve.
        }
        Value::Object(object) => {
            for (nested_key, nested_value) in object {
                flatten_context_attribute(attributes, &format!("{key}.{nested_key}"), nested_value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flattens_nested_objects_with_dotted_keys() {
        let context = serde_json::json!({"user": {"id": "u1", "roles": ["admin", "owner"]}});
        let attrs = runtime_context_attributes(context.as_object());
        assert_eq!(
            attrs.get("ai.settings.context.user.id"),
            Some(&SpanAttributeValue::String("u1".to_string()))
        );
        assert_eq!(
            attrs.get("ai.settings.context.user.roles"),
            Some(&SpanAttributeValue::StringArray(vec![
                "admin".into(),
                "owner".into()
            ]))
        );
    }

    #[test]
    fn drops_mixed_type_arrays() {
        let context = serde_json::json!({"mixed": ["a", 1]});
        let attrs = runtime_context_attributes(context.as_object());
        assert!(!attrs.contains_key("ai.settings.context.mixed"));
    }

    #[test]
    fn no_runtime_context_is_empty() {
        assert!(runtime_context_attributes(None).is_empty());
    }
}

/// 1:1 ports of eve's `tracing/agent-otel-runtime-context.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::agent_trace_state::AgentTurnChannelDeliveryTraceState;
    use adam_instrumentation::lifecycle::InstrumentationParentLineage;
    use adam_protocol::ChannelAudience;
    use adam_protocol::instrumentation::InstrumentationDecision;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

    fn context() -> SpanContext {
        SpanContext::new(
            TraceId::from_hex(&"2".repeat(32)).unwrap(),
            SpanId::from_hex(&"1".repeat(16)).unwrap(),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        )
    }

    fn turn() -> AgentTurnTraceState {
        AgentTurnTraceState {
            caller: None,
            channel_delivery: None,
            context: context(),
            current_principal: None,
            initiator_principal: None,
            parent_lineage: None,
            model_usage: None,
            root_session_id: "root-session".into(),
            sequence: 0,
            start_time_ms: 1.0,
            subagent_name: None,
            terminal: None,
        }
    }

    fn session() -> AgentSessionTraceState {
        AgentSessionTraceState {
            channel_audience: Some(ChannelAudience::Public),
            agent_name: Some("general".into()),
            channel_kind: Some("slack".into()),
            channel_type: None,
            context: context(),
            decision: Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            }),
            parent_lineage: None,
            root_session_id: "root-session".into(),
            schedule_id: None,
            title: Some("Call the general agent".into()),
        }
    }

    fn lineage() -> InstrumentationParentLineage {
        InstrumentationParentLineage {
            call_id: "call-1".into(),
            session_id: "parent-session".into(),
            subagent_name: Some("general".into()),
            turn_id: "turn_0".into(),
        }
    }

    fn attributes(
        session: &AgentSessionTraceState,
        session_id: &str,
        turn: &AgentTurnTraceState,
        turn_id: &str,
    ) -> BTreeMap<String, SpanAttributeValue> {
        agent_activation_attributes(AgentActivationAttributesInput {
            agent_name: Some("general"),
            framework_version: "test",
            session: Some(session),
            session_id,
            turn_id,
            turn,
        })
    }

    fn assert_attr(
        attributes: &BTreeMap<String, SpanAttributeValue>,
        key: &str,
        expected: SpanAttributeValue,
    ) {
        assert_eq!(attributes.get(key), Some(&expected), "{key}");
    }

    fn s(value: &str) -> SpanAttributeValue {
        SpanAttributeValue::String(value.into())
    }

    #[test]
    fn emits_root_session_inventory_and_trace_policy_metadata() {
        let attributes = attributes(&session(), "root-session", &turn(), "turn_0");
        assert_attr(&attributes, "agent.channel.audience", s("public"));
        assert_attr(&attributes, "agent.channel.kind", s("slack"));
        assert_attr(&attributes, "agent.run.type", s("session"));
        assert_attr(&attributes, "agent.session.origin", s("channel"));
        assert_attr(
            &attributes,
            "agent.session.title",
            s("Call the general agent"),
        );
        assert_attr(
            &attributes,
            "agent.trace.content.input",
            SpanAttributeValue::Bool(true),
        );
        assert_attr(
            &attributes,
            "agent.trace.content.output",
            SpanAttributeValue::Bool(true),
        );
    }

    #[test]
    fn keeps_root_only_provenance_and_title_off_delegated_activations() {
        let session = AgentSessionTraceState {
            channel_audience: Some(ChannelAudience::Private),
            decision: Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: true,
            }),
            schedule_id: Some("daily-report".into()),
            ..session()
        };
        let turn = AgentTurnTraceState {
            parent_lineage: Some(lineage()),
            ..turn()
        };
        let attributes = attributes(&session, "child-session", &turn, "turn_0");
        assert_attr(&attributes, "agent.channel.audience", s("private"));
        assert_attr(&attributes, "agent.run.type", s("subagent"));
        assert_attr(
            &attributes,
            "agent.trace.content.input",
            SpanAttributeValue::Bool(false),
        );
        assert_attr(
            &attributes,
            "agent.trace.content.output",
            SpanAttributeValue::Bool(true),
        );
        for key in [
            "agent.channel.kind",
            "agent.schedule.id",
            "agent.session.origin",
            "agent.session.title",
        ] {
            assert_eq!(attributes.get(key), None, "{key}");
        }
    }

    #[test]
    fn normalizes_a_raw_channel_type_when_the_normalized_kind_is_absent() {
        let session = AgentSessionTraceState {
            channel_kind: None,
            channel_type: Some("slack".into()),
            ..session()
        };
        let attributes = attributes(&session, "root-session", &turn(), "turn_0");
        assert_attr(&attributes, "agent.channel.kind", s("unknown"));
    }

    #[test]
    fn keeps_actual_channel_delivery_metadata_on_delegated_activations() {
        let turn = AgentTurnTraceState {
            channel_delivery: Some(AgentTurnChannelDeliveryTraceState {
                channel_kind: "channel:slack".into(),
                channel_name: "slack".into(),
                delivery_id: "delivery-1".into(),
                input_attribute: None,
                request_id: None,
                request_trace_context: None,
            }),
            parent_lineage: Some(lineage()),
            ..turn()
        };
        let attributes = attributes(&session(), "child-session", &turn, "turn_1");
        assert_attr(&attributes, "agent.channel.delivery.id", s("delivery-1"));
        assert_attr(&attributes, "agent.channel.kind", s("channel:slack"));
        assert_attr(&attributes, "agent.channel.name", s("slack"));
        assert_attr(&attributes, "agent.run.type", s("subagent"));
    }
}
