//! The generated-program wire shapes (`execution/dynamic-workflow/schema.ts`).

use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::error::ProgramError;

/// Default child-agent budget for one generated program.
pub const DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 = 100;
/// Hard ceiling on the child-agent budget.
pub const MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 = 128;
/// Bridge requests one program run may make (`maxBridgeRequests`/`maxInFlightBridgeRequests`).
pub const WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT: usize = 256;
/// Interrupt kind carried by every parked `ctx.agent()` call.
pub const WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND: &str = "eve.workflow-program-agent-call";

/// The payload a parked bridge call carries (`WorkflowProgramCallInterrupt`).
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramCallInterrupt {
    pub kind: String,
    /// Always absent for program calls; eve pins `task: undefined` on the same shape.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<JsonValue>,
    pub tool_input: JsonValue,
    pub tool_name: String,
}

/// Replay-stable signing material for a program's continuations.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramContinuationSecurity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<u64>,
    pub signing_key: String,
}

/// Internal durable input pinned for one generated program run.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramInput {
    pub continuation_security: WorkflowProgramContinuationSecurity,
    pub js: String,
    pub max_subagents: u32,
}

/// The validated `maxSubagents` budget (`WorkflowProgramOptions`).
pub use adam_definitions::tool::WorkflowProgramOptions;

/// One `ctx.agent(target, input)` call read off the bridge.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramAgentCall {
    pub input: WorkflowProgramAgentCallInput,
    pub target: String,
}

/// The `input` half of a `ctx.agent()` call.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowProgramAgentCallInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
}

/// Validates the trusted call budget (`parseWorkflowProgramOptions`).
pub fn parse_workflow_program_options(
    value: &JsonValue,
) -> Result<WorkflowProgramOptions, ProgramError> {
    let max_subagents = value
        .as_object()
        .and_then(|input| input.get("maxSubagents"))
        .and_then(JsonValue::as_u64);
    match max_subagents {
        Some(max_subagents)
            if max_subagents > 0
                && max_subagents <= u64::from(MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS) =>
        {
            Ok(WorkflowProgramOptions {
                max_subagents: max_subagents as u32,
            })
        }
        _ => Err(ProgramError::message(format!(
            "workflow maxSubagents must be an integer between 1 and {MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS}."
        ))),
    }
}

/// Validates the same budget from an already-numeric option.
pub fn parse_workflow_program_max_subagents(
    max_subagents: u32,
) -> Result<WorkflowProgramOptions, ProgramError> {
    parse_workflow_program_options(&serde_json::json!({ "maxSubagents": max_subagents }))
}

/// Reads and validates one parked interrupt's payload (`readWorkflowProgramCallInterrupt`).
pub fn read_workflow_program_call_interrupt(
    payload: &WorkflowProgramCallInterrupt,
) -> Result<WorkflowProgramCallInterrupt, ProgramError> {
    if payload.kind != WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND || payload.tool_name != "agent" {
        return Err(ProgramError::message(format!(
            "Unsupported workflow program interrupt kind \"{}\".",
            payload.kind
        )));
    }
    Ok(WorkflowProgramCallInterrupt {
        kind: WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND.to_string(),
        task: None,
        tool_input: payload.tool_input.clone(),
        tool_name: "agent".to_string(),
    })
}

/// Validates one bridge payload before owner dispatch (`readWorkflowProgramAgentCall`).
pub fn read_workflow_program_agent_call(
    value: &JsonValue,
) -> Result<WorkflowProgramAgentCall, ProgramError> {
    let call = value
        .as_object()
        .ok_or_else(|| ProgramError::message("Expected a JSON object."))?;
    let target = call.get("target").and_then(JsonValue::as_str).unwrap_or("");
    if target.trim().is_empty() {
        return Err(ProgramError::message(
            "Workflow program ctx.agent() requires a non-empty agent name.",
        ));
    }
    let raw_input = call
        .get("input")
        .and_then(JsonValue::as_object)
        .ok_or_else(|| ProgramError::message("Expected a JSON object."))?;
    let Some(message) = raw_input.get("message").and_then(JsonValue::as_str) else {
        return Err(ProgramError::message(
            "Workflow program ctx.agent() requires a \"message\" string.",
        ));
    };
    let agent_id = match raw_input.get("agentId") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(agent_id)) => Some(agent_id.clone()),
        Some(_) => {
            return Err(ProgramError::message(
                "Workflow program ctx.agent() \"agentId\" must be a string.",
            ));
        }
    };
    let output_schema = match raw_input.get("outputSchema") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Object(schema)) => Some(schema.clone()),
        Some(_) => return Err(ProgramError::message("Expected a JSON object.")),
    };
    Ok(WorkflowProgramAgentCall {
        input: WorkflowProgramAgentCallInput {
            agent_id,
            message: message.to_string(),
            output_schema,
        },
        target: target.to_string(),
    })
}

/// Normalizes a program's return value (`parseWorkflowProgramOutput`).
pub fn parse_workflow_program_output(value: Option<JsonValue>) -> JsonValue {
    value.unwrap_or(JsonValue::Null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // eve's `schema.test.ts`: "validates the trusted call budget".
    #[test]
    fn validates_the_trusted_call_budget() {
        assert_eq!(
            parse_workflow_program_options(&json!({ "maxSubagents": 7 })).unwrap(),
            WorkflowProgramOptions { max_subagents: 7 }
        );
        let error = parse_workflow_program_options(&json!({ "maxSubagents": 129 })).unwrap_err();
        assert!(error.to_string().contains("between 1 and 128"), "{error}");
        let error = parse_workflow_program_options(&json!({ "maxSubagents": 0 })).unwrap_err();
        assert!(error.to_string().contains("between 1 and 128"), "{error}");
    }

    // eve's `schema.test.ts`: "validates bridge payloads before owner dispatch".
    #[test]
    fn validates_bridge_payloads_before_owner_dispatch() {
        let call = read_workflow_program_agent_call(&json!({
            "target": "researcher",
            "input": {
                "agentId": "agent-1",
                "message": "continue",
                "outputSchema": { "properties": { "ok": { "type": "boolean" } }, "type": "object" },
            },
        }))
        .unwrap();
        assert_eq!(
            serde_json::to_value(&call).unwrap(),
            json!({
                "target": "researcher",
                "input": {
                    "agentId": "agent-1",
                    "message": "continue",
                    "outputSchema": { "properties": { "ok": { "type": "boolean" } }, "type": "object" },
                },
            })
        );
        let error =
            read_workflow_program_agent_call(&json!({ "target": "researcher", "input": {} }))
                .unwrap_err();
        assert!(
            error.to_string().contains("requires a \"message\" string"),
            "{error}"
        );
    }

    // eve's `program-step.test.ts`: "validates interrupt payloads".
    #[test]
    fn validates_interrupt_payloads() {
        let payload = WorkflowProgramCallInterrupt {
            kind: WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND.to_string(),
            task: None,
            tool_input: json!({ "input": { "message": "x" }, "target": "researcher" }),
            tool_name: "agent".to_string(),
        };
        assert_eq!(
            read_workflow_program_call_interrupt(&payload).unwrap(),
            payload
        );
        let error = read_workflow_program_call_interrupt(&WorkflowProgramCallInterrupt {
            kind: "other".to_string(),
            task: None,
            tool_input: JsonValue::Null,
            tool_name: "agent".to_string(),
        })
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Unsupported workflow program interrupt kind \"other\""),
            "{error}"
        );
    }
}
