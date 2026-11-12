//! The shared execute body behind every delegation tool
//! (`runtime/subagents/workflow.ts` `subagentToolExecuteWorkflow`).
//!
//! Local, remote, dynamic and self-agent tools all run this one durable body: it invokes the
//! agent its tool name selects and returns the child's terminal output. The body owns the
//! invocation id (the tool call id itself), which is what binds the reserved handle, the child's
//! result and the owning task's outcome together.

use std::sync::Arc;

use adam_definitions::tool::{AgentInput, ToolError, ToolOutcome};
use adam_protocol::{JsonValue, UserContent};
use adam_runtime::workflow_reference::subagent_tool_execute_workflow_id;
use adam_session::tools::registry::register_workflow;

/// The agent input a generated subagent tool call sends for its tool input, or `None` when the
/// input has no string `message`. Owner admission rebuilds cohort members through this too.
pub(crate) fn subagent_tool_call_input(input: &JsonValue) -> Option<AgentInput> {
    let Some(JsonValue::String(message)) = input.get("message") else {
        return None;
    };
    Some(AgentInput {
        agent_id: input
            .get("agentId")
            .and_then(JsonValue::as_str)
            .filter(|agent_id| !agent_id.trim().is_empty())
            .map(str::to_string),
        message: UserContent::Text(message.clone()),
        output_schema: input
            .get("outputSchema")
            .and_then(JsonValue::as_object)
            .filter(|schema| !schema.is_empty())
            .cloned(),
    })
}

/// Registers `subagentToolExecuteWorkflow` under its stable workflow id.
pub fn register_subagent_tool_execute_workflow() {
    register_workflow(
        subagent_tool_execute_workflow_id(),
        Arc::new(|input: JsonValue, ctx| {
            Box::pin(async move {
                let agent_input = subagent_tool_call_input(&input).ok_or_else(|| {
                    ToolError::message("A subagent call requires a non-empty `message`.")
                })?;
                let target = ctx.tool_name().to_string();
                ctx.agent(&target, agent_input)
                    .await
                    .map(ToolOutcome::Value)
            })
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_session::tools::registry::{read_registered_workflow, registered_workflow_ids};

    #[test]
    fn the_shared_execute_body_registers_under_its_stable_id() {
        register_subagent_tool_execute_workflow();
        let id = subagent_tool_execute_workflow_id();
        assert_eq!(id, "workflow//eve//subagentToolExecuteWorkflow");
        assert!(read_registered_workflow(&id).is_some());
        assert!(registered_workflow_ids().contains(&id));
    }

    /// Owner admission plans cohort members from this same input, so their request fingerprints
    /// match the real call: an empty `outputSchema` is no schema.
    #[test]
    fn a_tool_call_input_drops_an_empty_output_schema_and_blank_agent_id() {
        let input = subagent_tool_call_input(
            &serde_json::json!({ "message": "draft", "agentId": " ", "outputSchema": {} }),
        )
        .unwrap();
        assert_eq!(input.agent_id, None);
        assert_eq!(input.output_schema, None);
        assert!(subagent_tool_call_input(&serde_json::json!({ "message": 1 })).is_none());
    }
}
