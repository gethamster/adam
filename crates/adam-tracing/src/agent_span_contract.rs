//! Span names and attribute keys, byte-identical to eve's (`tracing/agent-span-contract.ts`).

use std::collections::BTreeMap;

pub const AGENT_TRACE_SCHEMA_VERSION: u32 = 4;

pub mod span_names {
    pub const ACTION: &str = "agent.action";
    pub const APPROVAL: &str = "agent.approval";
    pub const CHANNEL_REQUEST: &str = "agent.channel.request";
    pub const STEP: &str = "agent.step";
}

pub mod usage_attributes {
    pub const INPUT_TOKENS: &str = "agent.usage.input_tokens";
    pub const OUTPUT_TOKENS: &str = "agent.usage.output_tokens";
    pub const CACHE_READ_TOKENS: &str = "agent.usage.cache_read_tokens";
    pub const CACHE_WRITE_TOKENS: &str = "agent.usage.cache_write_tokens";
}

pub fn agent_invocation_span_name(agent_name: Option<&str>) -> String {
    match agent_name {
        None => "invoke_agent".to_string(),
        Some(name) => format!("invoke_agent {name}"),
    }
}

pub fn workflow_invocation_span_name(workflow_name: &str) -> String {
    format!("invoke_workflow {workflow_name}")
}

pub fn model_span_name(model_id: &str) -> String {
    format!("chat {model_id}")
}

/// The subset of a sampling operation's identity eve's runtime-context resolver needs
/// (`AgentSamplingOperation`); attribute values mirror OTel's own scalar attribute type.
#[derive(Clone, Debug, PartialEq)]
pub enum AgentSamplingAttributeValue {
    String(String),
    Int(i64),
    Bool(bool),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AgentSamplingOperation {
    pub name: String,
    pub attributes: BTreeMap<String, AgentSamplingAttributeValue>,
}

/// A destination's head-sampling hook: decides whether one trace id is kept, optionally informed
/// by the operation that opened it (`OtelOptions.sampler`'s custom-function form, as eve's
/// `samplesTrace` callback threads it through the provider).
pub type SamplesTraceFn =
    std::sync::Arc<dyn Fn(&str, Option<&AgentSamplingOperation>) -> bool + Send + Sync>;

/// The span attributes `is_agent_activation_span`/`agent_turn_identity` read
/// (`AgentSpanRecord`, trimmed to what those two functions need).
#[derive(Clone, Debug, Default)]
pub struct AgentSpanRecord {
    pub name: String,
    pub gen_ai_operation_name: Option<String>,
    pub agent_invocation_role: Option<String>,
    pub agent_turn_id: Option<String>,
    pub gen_ai_conversation_id: Option<String>,
}

pub fn is_agent_activation_span(span: &AgentSpanRecord) -> bool {
    span.name == "agent.turn"
        || (span.gen_ai_operation_name.as_deref() == Some("invoke_agent")
            && span.agent_invocation_role.as_deref() != Some("caller")
            && span.agent_turn_id.is_some())
}

pub fn agent_turn_identity(span: &AgentSpanRecord) -> Option<String> {
    let turn_id = span.agent_turn_id.as_deref()?;
    let conversation_id = span.gen_ai_conversation_id.as_deref().unwrap_or("");
    Some(format!("{conversation_id}\0{turn_id}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invocation_span_name_falls_back_without_an_agent_name() {
        assert_eq!(agent_invocation_span_name(None), "invoke_agent");
        assert_eq!(
            agent_invocation_span_name(Some("researcher")),
            "invoke_agent researcher"
        );
    }

    #[test]
    fn model_span_name_prefixes_chat() {
        assert_eq!(model_span_name("gpt-4"), "chat gpt-4");
    }

    #[test]
    fn agent_turn_span_is_always_an_activation_span() {
        let span = AgentSpanRecord {
            name: "agent.turn".to_string(),
            ..Default::default()
        };
        assert!(is_agent_activation_span(&span));
    }

    #[test]
    fn invoke_agent_span_needs_a_non_caller_role_and_a_turn_id() {
        let mut span = AgentSpanRecord {
            name: "invoke_agent researcher".to_string(),
            gen_ai_operation_name: Some("invoke_agent".to_string()),
            agent_invocation_role: Some("caller".to_string()),
            agent_turn_id: Some("t1".to_string()),
            ..Default::default()
        };
        assert!(!is_agent_activation_span(&span));
        span.agent_invocation_role = Some("callee".to_string());
        assert!(is_agent_activation_span(&span));
        span.agent_turn_id = None;
        assert!(!is_agent_activation_span(&span));
    }

    #[test]
    fn turn_identity_combines_conversation_and_turn() {
        let span = AgentSpanRecord {
            gen_ai_conversation_id: Some("conv-1".to_string()),
            agent_turn_id: Some("turn-1".to_string()),
            ..Default::default()
        };
        assert_eq!(
            agent_turn_identity(&span),
            Some("conv-1\0turn-1".to_string())
        );
        assert_eq!(agent_turn_identity(&AgentSpanRecord::default()), None);
    }
}
