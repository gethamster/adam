//! Pure projections of a delegated subagent's terminal output into the runtime-action result
//! shape its parent owner expects (`subagents/parent-result.ts`).

use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_protocol::{
    AgentTurnOutcome, AgentTurnResult, JsonObject, JsonValue, SubagentChildResult, TokenUsage,
};

use crate::adapter_state::SUBAGENT_ADAPTER_KIND;
use crate::agent_handle_errors::SUBAGENT_EXECUTION_FAILED;

const ZERO_TOKEN_USAGE: TokenUsage = TokenUsage {
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    cost_usd: None,
    input_tokens: 0,
    output_tokens: 0,
};

/// The delegated child's adapter state, when this session *is* a delegated child.
fn read_subagent_channel_state(serialized_context: &JsonObject) -> Option<JsonObject> {
    let channel = serialized_context
        .get(CHANNEL_CONTEXT_KEY_NAME)?
        .as_object()?;
    if channel.get("kind").and_then(JsonValue::as_str) != Some(SUBAGENT_ADAPTER_KIND) {
        return None;
    }
    Some(
        channel
            .get("state")
            .and_then(JsonValue::as_object)
            .cloned()
            .unwrap_or_default(),
    )
}

/// Builds the success-shaped [`SubagentChildResult`]. Returns `None` for root sessions (no parent
/// to notify).
///
/// A task child ends with its result, so the outcome is always terminal. `usage_delta` starts at
/// zero; the notification step folds in the child's session totals when it has them (task children
/// report exactly once).
pub fn create_delegated_subagent_success_result(
    serialized_context: &JsonObject,
    output: JsonValue,
) -> Option<SubagentChildResult> {
    let state = read_subagent_channel_state(serialized_context)?;
    Some(SubagentChildResult {
        local_allowance_checkpoint: None,
        background_task: None,
        call_id: state
            .get("callId")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string(),
        is_error: None,
        kind: Default::default(),
        origin: Default::default(),
        outcome: AgentTurnOutcome::Terminal {
            result: AgentTurnResult::Succeeded {
                output: output.clone(),
            },
            usage_delta: ZERO_TOKEN_USAGE,
        },
        output,
        subagent_name: state
            .get("subagentName")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string(),
        usage: None,
    })
}

/// Failure-path mirror of [`create_delegated_subagent_success_result`].
pub fn create_delegated_subagent_error_result(
    serialized_context: &JsonObject,
    message: &str,
) -> Option<SubagentChildResult> {
    let success = create_delegated_subagent_success_result(
        serialized_context,
        JsonValue::String(String::new()),
    )?;
    let output = serde_json::json!({
        "code": SUBAGENT_EXECUTION_FAILED,
        "message": message,
    });
    Some(SubagentChildResult {
        is_error: Some(true),
        outcome: AgentTurnOutcome::Terminal {
            result: AgentTurnResult::Failed {
                error: output.clone(),
            },
            usage_delta: ZERO_TOKEN_USAGE,
        },
        output,
        ..success
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn context(kind: &str) -> JsonObject {
        json!({
            CHANNEL_CONTEXT_KEY_NAME: {
                "kind": kind,
                "state": {"callId": "call-1", "subagentName": "writer"},
            }
        })
        .as_object()
        .cloned()
        .expect("object")
    }

    #[test]
    fn a_root_session_has_no_parent_result() {
        assert_eq!(
            create_delegated_subagent_success_result(&context("http"), json!("ok")),
            None
        );
        assert_eq!(
            create_delegated_subagent_error_result(&context("http"), "boom"),
            None
        );
        assert_eq!(
            create_delegated_subagent_success_result(&JsonObject::new(), json!("ok")),
            None
        );
    }

    #[test]
    fn a_delegated_child_reports_a_terminal_success() {
        let result =
            create_delegated_subagent_success_result(&context("subagent"), json!({"a": 1}))
                .expect("result");
        assert_eq!(result.call_id, "call-1");
        assert_eq!(result.subagent_name, "writer");
        assert_eq!(result.output, json!({"a": 1}));
        assert!(matches!(
            result.outcome,
            AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Succeeded { .. },
                ..
            }
        ));
        assert_eq!(result.is_error, None);
    }

    #[test]
    fn a_delegated_child_reports_a_terminal_failure() {
        let result =
            create_delegated_subagent_error_result(&context("subagent"), "boom").expect("result");
        assert_eq!(result.is_error, Some(true));
        assert_eq!(
            result.output,
            json!({"code": SUBAGENT_EXECUTION_FAILED, "message": "boom"})
        );
        assert!(matches!(
            result.outcome,
            AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Failed { .. },
                ..
            }
        ));
    }
}
