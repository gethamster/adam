//! Messages between a workflow tool run and its owning session
//! (`execution/tools/workflow/messages.ts`).
//!
//! The wire types live in `adam-protocol` so the harness and the tasks kernel can speak the same
//! protocol without depending on the execution tier; this module re-exports them under their eve
//! file name.

pub use adam_protocol::workflow_tool::{
    InternalAgentInput, RequestCoordinates, ToolInputRequest, ToolInputResponse,
    WorkflowToolAgentRequest, WorkflowToolExecution, WorkflowToolRequest,
    WorkflowToolRunControlMessage, WorkflowToolRunMessage, WorkflowToolRunOutcome,
    WorkflowToolRunOutcomeMessage, WorkflowToolRunOwner, WorkflowToolRunRef, WorkflowToolRunReport,
    WorkflowToolRunRequestMessage, is_workflow_tool_run_control_message,
};
