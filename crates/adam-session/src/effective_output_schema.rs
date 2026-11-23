//! The one output schema in effect for a turn (`execution/effective-output-schema.ts`).

use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, RunMode, StepInput};

/// Resolves the output schema in effect, decoupling schema enforcement from [`RunMode`]:
/// downstream the harness reads `session.output_schema` unconditionally.
///
/// Only an explicit turn input installs a schema. Agent defaults and lifetime mode do not
/// impose structured output. A continuation preserves the schema already admitted for its turn.
pub fn resolve_effective_output_schema(
    _agent_output_schema: Option<&JsonObject>,
    input: Option<&StepInput>,
    _mode: RunMode,
    session: &HarnessSession,
) -> HarnessSession {
    if let Some(schema) = input.and_then(|input| input.output_schema.as_ref()) {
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
    fn a_task_run_does_not_install_the_agents_default_schema() {
        let resolved = resolve_effective_output_schema(
            Some(&schema("agent")),
            None,
            RunMode::Task,
            &HarnessSession::default(),
        );
        assert_eq!(resolved.output_schema, None);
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

    #[test]
    fn a_continuation_keeps_the_explicit_schema_in_either_mode() {
        let session = HarnessSession {
            output_schema: Some(schema("accepted-turn")),
            ..Default::default()
        };
        for mode in [RunMode::Task, RunMode::Conversation] {
            let result =
                resolve_effective_output_schema(Some(&schema("agent")), None, mode, &session);
            assert_eq!(result.output_schema, session.output_schema);
        }
    }

    #[test]
    fn input_without_a_new_schema_does_not_erase_the_current_turn_schema() {
        let session = HarnessSession {
            output_schema: Some(schema("accepted-turn")),
            ..Default::default()
        };
        let input = StepInput::default();
        for mode in [RunMode::Task, RunMode::Conversation] {
            let result = resolve_effective_output_schema(
                Some(&schema("agent")),
                Some(&input),
                mode,
                &session,
            );
            assert_eq!(result.output_schema, session.output_schema);
        }
    }
}
