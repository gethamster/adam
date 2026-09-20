//! The generated-program workflow tool (`execution/dynamic-workflow/*`).
//!
//! eve compiles the model's `js` program and runs it in an isolate. adam carries no JS engine
//! (plan decision: zero TypeScript, no embedded runtime), so the generated-program tool is
//! registered but declines with a clear error; its schema, limits and durable identity stay
//! intact so a deployment that enables it later keeps the same wire contract.

use adam_tools::tools::workflow::{WORKFLOW_TOOL_WORKFLOW_ID, WorkflowToolOptions, workflow};

use crate::tools::registry::register_workflow;

/// Registers the generated-program tool body.
pub fn register_dynamic_workflow() {
    let Ok(definition) = workflow(WorkflowToolOptions::default()) else {
        return;
    };
    if let adam_definitions::tool::ToolExecution::Workflow { execute, .. } = &definition.execution {
        register_workflow(WORKFLOW_TOOL_WORKFLOW_ID, execute.clone());
    }
}
