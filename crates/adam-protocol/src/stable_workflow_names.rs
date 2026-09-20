//! Workflow ids whose bundled id carries no version stamp (`execution/stable-workflow-names.ts`,
//! `execution/workflow-runtime.ts` references). Dependency-free so every crate can name them.

/// Package segment of stable workflow ids. Kept as `eve` for wire compatibility.
pub const STABLE_ID_BASE: &str = "eve";

pub const TURN_WORKFLOW_NAME: &str = "turnWorkflow";
pub const WORKFLOW_ENTRY_NAME: &str = "workflowEntry";
pub const SESSION_TIMEOUT_WORKFLOW_NAME: &str = "sessionTimeoutWorkflow";
pub const WORKFLOW_TOOL_RUN_WORKFLOW_NAME: &str = "workflowToolRunWorkflow";
pub const ACTIVITY_COLLECTOR_WORKFLOW_NAME: &str = "activityCollectorWorkflow";

pub const STABLE_WORKFLOW_NAMES: [&str; 5] = [
    WORKFLOW_ENTRY_NAME,
    TURN_WORKFLOW_NAME,
    SESSION_TIMEOUT_WORKFLOW_NAME,
    WORKFLOW_TOOL_RUN_WORKFLOW_NAME,
    ACTIVITY_COLLECTOR_WORKFLOW_NAME,
];

/// Formats a stable workflow id (`workflow//<base>//<name>`).
pub fn stable_workflow_id(name: &str) -> String {
    format!("workflow//{STABLE_ID_BASE}//{name}")
}

/// `workflowEntryReference.workflowId`.
pub fn workflow_entry_workflow_id() -> String {
    stable_workflow_id(WORKFLOW_ENTRY_NAME)
}

/// `sessionTimeoutWorkflowReference.workflowId`.
pub fn session_timeout_workflow_id() -> String {
    stable_workflow_id(SESSION_TIMEOUT_WORKFLOW_NAME)
}

/// `activityCollectorWorkflowReference.workflowId`.
pub fn activity_collector_workflow_id() -> String {
    stable_workflow_id(ACTIVITY_COLLECTOR_WORKFLOW_NAME)
}
