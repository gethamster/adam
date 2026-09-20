//! The framework `agent` tool (`tools/framework/agent.ts`, `agent-contract.ts`).

use std::sync::Arc;

use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, ToolAvailabilityCondition,
    ToolDefinition, ToolError, ToolExecution,
};
use adam_protocol::JsonObject;

use crate::schema::{
    described, loose_object, nullable, optional, required, schema_object, strict_object, string,
};
use crate::tools::task_cancel::subagent_task_receipt_output_schema;

pub const AGENT_TOOL_NAME: &str = "agent";
pub const AGENT_TOOL_DESCRIPTION: &str = "Delegate a focused subtask to a copy of yourself, or continue or steer a previous delegation with `agentId`. Use it to isolate complex work or split a large task into independent pieces. Issue multiple `agent` calls in one response to run a small fixed set in parallel. A new child has fresh history and state but shares your tools and sandbox, so include essential context in `message` and give parallel writers non-overlapping scopes.";

/// Model-facing subagent tool input (`SUBAGENT_TOOL_INPUT_SCHEMA`).
pub fn subagent_tool_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        optional(
            "agentId",
            described(
                nullable(string()),
                "The id of an existing agent from the <agents> list or a task receipt. A message to a busy agent steers it: its previous task is cancelled and the updated work runs in the same child session. Omit this field (or pass null or an empty string) to start a new agent.",
            ),
        ),
        required(
            "message",
            described(
                string(),
                "The message to send to the subagent. Provide all context the subagent needs to complete the task; the subagent does not see the parent's history.",
            ),
        ),
        optional(
            "outputSchema",
            described(
                loose_object(&[]),
                "Only provide a non-empty JSON Schema when the caller explicitly requests structured output; otherwise omit this field. The subagent must match a provided schema, and that structured output becomes the tool result.",
            ),
        ),
    ]))
}

/// The framework `agent` tool: a background dispatch the runtime routes to the shared subagent
/// workflow; executing it directly is an error.
pub fn agent() -> ToolDefinition {
    let description = format!(
        "{AGENT_TOOL_DESCRIPTION} This call starts a background task and returns a task receipt immediately."
    );
    let mut definition = ToolDefinition::new(
        description,
        subagent_tool_input_schema(),
        Arc::new(|_input, _ctx| {
            Box::pin(async {
                Err(ToolError::message(
                    "The framework \"agent\" tool was executed directly. It must be resolved through the runtime tool registry, which dispatches it to the shared subagent workflow.",
                ))
            })
        }),
    );
    if let ToolExecution::Inline(execute) = definition.execution.clone() {
        definition.execution = ToolExecution::BackgroundInline(execute);
    }
    definition.output_schema = Some(subagent_task_receipt_output_schema());
    definition.behavior = Some(CompiledToolBehavior {
        availability: vec![ToolAvailabilityCondition::RootSession],
        handling: Some(CompiledToolHandling::Dispatch {
            action: DispatchAction::SelfAgent,
        }),
        presentation: None,
        shape: None,
    });
    definition
}
