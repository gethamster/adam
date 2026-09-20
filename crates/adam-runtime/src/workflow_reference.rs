//! Stable workflow references owned by the runtime tier (`runtime/subagents/workflow-reference.ts`).

use adam_protocol::stable_workflow_id;

pub const SUBAGENT_TOOL_EXECUTE_WORKFLOW_NAME: &str = "subagentToolExecuteWorkflow";

/// Shared framework-owned execute body for local and remote subagent tools.
pub fn subagent_tool_execute_workflow_id() -> String {
    stable_workflow_id(SUBAGENT_TOOL_EXECUTE_WORKFLOW_NAME)
}
