//! The one output schema in effect for a turn (`execution/effective-output-schema.ts`).

use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, RunMode, StepInput};

/// Resolves the output schema in effect, decoupling schema enforcement from [`RunMode`]:
/// downstream the harness reads `session.output_schema` unconditionally.
///
/// A run-scoped (client-supplied) schema always wins. With none, a task run adopts the agent's
/// declared return schema. A conversation run enforces nothing, and a continuation step (no new
/// input) preserves whatever is already in effect.
pub fn resolve_effective_output_schema(
    agent_output_schema: Option<&JsonObject>,
    input: Option<&StepInput>,
    mode: RunMode,
    session: &HarnessSession,
) -> HarnessSession {
    if let Some(schema) = input.and_then(|input| input.output_schema.as_ref()) {
        return HarnessSession {
            output_schema: Some(schema.clone()),
            ..session.clone()
        };
    }
    if mode == RunMode::Task
        && session.output_schema.is_none()
        && let Some(schema) = agent_output_schema
    {
        return HarnessSession {
            output_schema: Some(schema.clone()),
            ..session.clone()
        };
    }
    session.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(name: &str) -> JsonObject {
        json!({ "type": "object", "title": name })
            .as_object()
            .unwrap()
            .clone()
    }

    #[test]
    fn a_run_scoped_schema_wins() {
        let session = HarnessSession {
            output_schema: Some(schema("session")),
            ..Default::default()
        };
        let input = StepInput {
            output_schema: Some(schema("run")),
            ..Default::default()
        };
        let resolved = resolve_effective_output_schema(
            Some(&schema("agent")),
            Some(&input),
            RunMode::Conversation,
            &session,
        );
        assert_eq!(resolved.output_schema, Some(schema("run")));
    }

    #[test]
    fn a_task_run_adopts_the_agents_declared_schema() {
        let resolved = resolve_effective_output_schema(
            Some(&schema("agent")),
            None,
            RunMode::Task,
            &HarnessSession::default(),
        );
        assert_eq!(resolved.output_schema, Some(schema("agent")));
    }

    #[test]
    fn a_conversation_run_enforces_nothing() {
        let resolved = resolve_effective_output_schema(
            Some(&schema("agent")),
            None,
            RunMode::Conversation,
            &HarnessSession::default(),
        );
        assert_eq!(resolved.output_schema, None);
    }
}
