//! The durable `sleep` tool run (`execution/tools/sleep-workflow.ts`).
//!
//! The tool definition lives in `adam-tools`; its body only needs the journaled sleep, so the
//! workflow-tool-run workflow executes it directly. This module registers it under its stable
//! workflow id.

use adam_tools::tools::sleep::{SLEEP_WORKFLOW_ID, sleep};

use crate::tools::registry::register_workflow;

/// Registers the `sleep` tool body.
pub fn register_sleep_workflow() {
    if let adam_definitions::tool::ToolExecution::Workflow { execute, .. } = &sleep().execution {
        register_workflow(SLEEP_WORKFLOW_ID, execute.clone());
    }
}
