//! The generated-program workflow tool (`execution/dynamic-workflow/*`).
//!
//! eve runs the model's `js` program in an isolate (`@ai-sdk/code-mode`). adam runs it in
//! `adam-workflow-program`'s QuickJS sandbox — a Rust dependency, so no JavaScript source ships
//! here; only the model's program text, at runtime. The registered body carries the default
//! budget; a per-agent `maxSubagents` reaches the run through the definition's execute input
//! (`createWorkflowProgramExecuteInput`, wired in `crate::node_step`).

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
