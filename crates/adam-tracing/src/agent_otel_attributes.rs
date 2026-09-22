//! Identity attributes stamped on every agent trace (`tracing/agent-otel-attributes.ts`).
//!
//! eve additionally stamps `vercel.session_id` when running on Vercel (`process.env.VERCEL_ENV`).
//! adam's deploy target is a self-hosted binary (see the plan), so that branch has no adam
//! equivalent and is intentionally omitted here.

use std::collections::BTreeMap;

use crate::agent_span_contract::AGENT_TRACE_SCHEMA_VERSION;
use crate::conversation_context::resolve_conversation_id;

#[derive(Clone, Debug, PartialEq)]
pub enum AgentTraceIdentityValue {
    String(String),
    Int(u32),
}

pub fn agent_trace_identity_attributes(
    root_session_id: &str,
    session_id: &str,
) -> BTreeMap<&'static str, AgentTraceIdentityValue> {
    let conversation_id = resolve_conversation_id(root_session_id);
    let mut attributes = BTreeMap::new();
    attributes.insert(
        "agent.run.id",
        AgentTraceIdentityValue::String(session_id.to_string()),
    );
    attributes.insert(
        "agent.trace.schema.version",
        AgentTraceIdentityValue::Int(AGENT_TRACE_SCHEMA_VERSION),
    );
    attributes.insert(
        "gen_ai.conversation.id",
        AgentTraceIdentityValue::String(conversation_id),
    );
    attributes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_run_id_and_schema_version() {
        let attrs = agent_trace_identity_attributes("root-1", "session-1");
        assert_eq!(
            attrs.get("agent.run.id"),
            Some(&AgentTraceIdentityValue::String("session-1".to_string()))
        );
        assert_eq!(
            attrs.get("agent.trace.schema.version"),
            Some(&AgentTraceIdentityValue::Int(4))
        );
        assert_eq!(
            attrs.get("gen_ai.conversation.id"),
            Some(&AgentTraceIdentityValue::String("root-1".to_string()))
        );
    }
}

/// Ports of eve `tracing/agent-otel-attributes.test.ts`. "adds the Vercel session identifier on
/// Vercel" is intentionally not ported: adam has no Vercel deploy target (see the module docs).
#[cfg(test)]
mod eve_ports {
    use super::*;

    #[test]
    fn uses_the_gen_ai_conversation_identifier_outside_vercel() {
        let attributes = agent_trace_identity_attributes("root-session", "session-1");
        let expected: BTreeMap<&'static str, AgentTraceIdentityValue> = [
            (
                "agent.run.id",
                AgentTraceIdentityValue::String("session-1".into()),
            ),
            (
                "agent.trace.schema.version",
                AgentTraceIdentityValue::Int(4),
            ),
            (
                "gen_ai.conversation.id",
                AgentTraceIdentityValue::String("root-session".into()),
            ),
        ]
        .into_iter()
        .collect();
        assert_eq!(attributes, expected);
    }
}
