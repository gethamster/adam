//! The `agent_router` workflow tool run (`execution/tools/agent-router-workflow.ts`).
//!
//! The router picks a target agent with an evaluation model call and then delegates to it: the
//! selection is deterministic inside the run, and the delegation goes through the same workflow
//! tool context as any other `ctx.agent()` call.

use adam_tools::tools::agent_router::{AGENT_ROUTER_WORKFLOW_ID, agent_router};

use crate::tools::registry::register_workflow;

/// Registers the `agent_router` tool body.
pub fn register_agent_router_workflow() {
    if let adam_definitions::tool::ToolExecution::Workflow { execute, .. } =
        &agent_router().execution
    {
        register_workflow(AGENT_ROUTER_WORKFLOW_ID, execute.clone());
    }
}
