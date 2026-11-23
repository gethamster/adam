//! The native task_wait control (`tools/provided/task-wait.ts`).
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, ToolDefinition, ToolExecution,
};
use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

pub const TASK_WAIT_TOOL_NAME: &str = "task_wait";
pub const TASK_WAIT_DEFAULT_TIMEOUT_MS: u64 = 30 * 60 * 1_000;
pub const TASK_WAIT_DESCRIPTION: &str = "Wait silently for the first task result, a new message, or the timeout. Use this sparingly when you want to withhold a reply until a result arrives; otherwise reply now. Tasks continue running and their results arrive automatically without waiting or checking. Waiting never stops a task.";
pub const TASK_WAIT_TIMEOUT_DESCRIPTION: &str = "Optional seconds to wait. Defaults to 1800 seconds (30 minutes); specify a larger value to wait longer. Do not use short waits to poll: task results arrive automatically.";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskWaitInput {
    #[serde(
        default,
        deserialize_with = "optional_timeout",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout_seconds: Option<u64>,
}
fn optional_timeout<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

impl TaskWaitInput {
    pub fn timeout_ms(&self) -> Result<u64, &'static str> {
        match self.timeout_seconds {
            None => Ok(TASK_WAIT_DEFAULT_TIMEOUT_MS),
            Some(0) => Err("timeoutSeconds must be a positive integer."),
            Some(seconds) => seconds
                .checked_mul(1000)
                .ok_or("timeoutSeconds is too large."),
        }
    }
}

pub fn task_wait_input_schema() -> JsonObject {
    serde_json::json!({"type":"object","properties":{"timeoutSeconds":{"type":"integer","minimum":1,"description":TASK_WAIT_TIMEOUT_DESCRIPTION}},"additionalProperties":false})
        .as_object().unwrap().clone()
}

/// Defines the session-owned wait; its timer and inbox are never an inline tool effect.
pub fn task_wait() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        TASK_WAIT_DESCRIPTION,
        task_wait_input_schema(),
        crate::framework::unreachable_execute(TASK_WAIT_TOOL_NAME),
    );
    definition.execution = ToolExecution::Native;
    definition.output_schema = Some(
        serde_json::json!({"type":"string"})
            .as_object()
            .unwrap()
            .clone(),
    );
    definition.behavior = Some(CompiledToolBehavior {
        handling: Some(CompiledToolHandling::Dispatch {
            action: DispatchAction::TaskWait,
        }),
        ..Default::default()
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn defaults_to_thirty_minutes_and_retains_explicit_longer_waits() {
        for (input, expected) in [
            (json!({}), 1_800_000),
            (json!({"timeoutSeconds":90}), 90_000),
            (json!({"timeoutSeconds":86_400}), 86_400_000),
        ] {
            assert_eq!(
                serde_json::from_value::<TaskWaitInput>(input)
                    .unwrap()
                    .timeout_ms(),
                Ok(expected)
            );
        }
    }
    #[test]
    fn rejects_invalid_waits_before_scheduling() {
        for input in [
            json!({"timeoutSeconds":-1}),
            json!({"timeoutSeconds":1.5}),
            json!({"timeoutSeconds":"10"}),
            json!({"timeoutSeconds":true}),
            json!({"timeoutSeconds":null}),
            json!({"other":1}),
        ] {
            assert!(serde_json::from_value::<TaskWaitInput>(input).is_err());
        }
        assert!(
            TaskWaitInput {
                timeout_seconds: Some(0)
            }
            .timeout_ms()
            .is_err()
        );
        assert!(
            TaskWaitInput {
                timeout_seconds: Some(u64::MAX)
            }
            .timeout_ms()
            .is_err()
        );
    }
}
