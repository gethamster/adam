//! Applying one workflow-tool-run message on the owning session
//! (`execution/session-workflow-tool-run.ts`).
//!
//! A run reports progress, asks for human input, or settles. Reports are streamed as partial
//! action output; a settlement binds to the recorded blocking run and becomes the tool result the
//! turn resumes with; a request for input is proxied onto the session's stream exactly the way a
//! delegated child's is.

use adam_protocol::{
    ActionPartialData, RuntimeActionResult, StreamEventBody, WorkflowToolRequest,
    WorkflowToolRunMessage, WorkflowToolRunOutcomeMessage, WorkflowToolRunRequestMessage,
    encode_message_stream_event, stamp_message_stream_event,
};
use adam_tasks::workflow_tool_runs::{
    find_blocking_workflow_tool_run, is_inbox_tool_result_from_recorded_workflow_tool_run,
};

use crate::child_session_runtime::ChildSessionRuntime;
use crate::error::SessionResult;
use crate::session::state_cursor::SessionStateCursor;
use crate::tools::workflow::owner_inbox::{
    workflow_tool_run_outcome_to_tool_result, workflow_tool_run_request_to_input_request_payload,
};

/// Applies one message from a workflow tool run, returning the runtime action result the turn
/// should accept when the run settled.
pub async fn handle_workflow_tool_run_message(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunMessage,
) -> SessionResult<Option<RuntimeActionResult>> {
    match message {
        WorkflowToolRunMessage::Report(report) => {
            let event = StreamEventBody::ActionPartial(ActionPartialData {
                presentation: None,
                result: adam_protocol::ToolResultActionResult {
                    call_id: report.from.call_id.clone(),
                    is_error: None,
                    kind: Default::default(),
                    output: report.update.clone(),
                    tool_name: report.from.tool_name.clone(),
                },
                sequence: report.from.sequence,
                step_index: report.from.step_index,
                turn_id: report.from.turn_id.clone(),
            });
            let stamped = stamp_message_stream_event(event, None);
            cursor
                .session_writable()
                .write(encode_message_stream_event(&stamped))
                .await?;
            Ok(None)
        }
        WorkflowToolRunMessage::Outcome(outcome) => {
            handle_workflow_tool_run_outcome(cursor, children, outcome).await
        }
        WorkflowToolRunMessage::Request(request) => {
            handle_workflow_tool_run_request(cursor, children, request).await?;
            Ok(None)
        }
    }
}

async fn handle_workflow_tool_run_outcome(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunOutcomeMessage,
) -> SessionResult<Option<RuntimeActionResult>> {
    let recorded = find_blocking_workflow_tool_run(
        cursor.session_state().session_state(),
        &message.from.call_id,
        Some(&message.from.turn_id),
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    let Some(recorded) = recorded else {
        return Ok(None);
    };
    if recorded.address.run_id != message.from.run_id {
        return Ok(None);
    }
    let result = workflow_tool_run_outcome_to_tool_result(message);

    // A failed or cancelled workflow may leave an agent invocation unfinished; release whatever
    // lease it still owns before the outcome is accepted (`cancelAgentInvocationOwnerStep` +
    // `releaseAgentInvocationOwnerStep`).
    let cancelled = matches!(
        message.result,
        adam_protocol::WorkflowToolRunOutcome::Cancelled { .. }
    );
    let released = children
        .release_workflow_agent_owner(
            cursor.serialized_context(),
            cursor.session_state(),
            &message.from.run_id,
            cancelled,
        )
        .await?;
    cursor.apply(&released).await?;

    let accepted = is_inbox_tool_result_from_recorded_workflow_tool_run(
        cursor.session_state().session_state(),
        &result,
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(accepted.then_some(RuntimeActionResult::ToolResult(result)))
}

async fn handle_workflow_tool_run_request(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<()> {
    match &message.request {
        WorkflowToolRequest::Agent(_) => {
            // `agent-invoke` / `agent-settled` belong to the subagent tier: it owns the handle
            // store the invocation is recorded in. Admission mirrors eve's own check: the run
            // must still be the recorded blocking run for its call id.
            let recorded = find_blocking_workflow_tool_run(
                cursor.session_state().session_state(),
                &message.from.call_id,
                Some(&message.from.turn_id),
            )
            .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
            let admitted =
                recorded.is_some_and(|recorded| recorded.address.run_id == message.from.run_id);
            let transition = children
                .apply_workflow_agent_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    cursor.session_writable(),
                    message,
                    admitted,
                )
                .await?;
            cursor.apply(&transition).await?;
            Ok(())
        }
        WorkflowToolRequest::Authorization { event } => {
            // `deliverWorkflowAuthorization`: proxy the child's authorization event onto the
            // parent stream exactly as a delegated child's would be. adam has no standing
            // acknowledgement channel for this event kind yet, so proxying it is the full
            // delivery.
            let transition = children
                .proxy_subagent_authorization_event(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    event,
                )
                .await?;
            cursor.apply(&transition).await?;
            Ok(())
        }
        WorkflowToolRequest::Ask { .. }
        | WorkflowToolRequest::Input(_)
        | WorkflowToolRequest::InputBatch { .. } => {
            let payload = workflow_tool_run_request_to_input_request_payload(message)?;
            let transition = children
                .proxy_subagent_input_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    &payload,
                )
                .await?;
            cursor.apply(&transition).await?;
            Ok(())
        }
    }
}
