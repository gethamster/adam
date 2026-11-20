//! Projections the owning session applies to messages from a run
//! (`execution/tools/workflow/owner-inbox.ts`).
//!
//! The outcome projection lives in `adam-tasks` (it is executor-neutral); the input-request
//! projection needs the session protocol and lives here.

use adam_protocol::{
    InputRequest, InputRequestKind, SubagentInputRequestEvent, SubagentInputRequestHookPayload,
    ToolCallActionRequest, WorkflowToolRequest, WorkflowToolRunRef, WorkflowToolRunRequestMessage,
};

pub use adam_tasks::outcome::{
    error_message, workflow_tool_run_failure_output, workflow_tool_run_outcome_to_tool_result,
};

use crate::error::{SessionError, SessionResult};

/// Projects one run request into the proxied input-request payload the owner routes to its
/// stream. A workflow tool's `ask()` reaches the human exactly the way a delegated child's does.
pub fn workflow_tool_run_request_to_input_request_payload(
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<SubagentInputRequestHookPayload> {
    let from = &message.from;
    let coordinates = message.request_coordinates.as_ref();
    Ok(SubagentInputRequestHookPayload {
        call_id: from.call_id.clone(),
        child_continuation_token: message.reply_to.clone(),
        child_session_id: from.run_id.clone(),
        child_session_inbox: None,
        event: SubagentInputRequestEvent {
            requests: workflow_tool_run_input_requests(message)?,
            sequence: coordinates.map(|c| c.sequence).unwrap_or(from.sequence),
            step_index: coordinates.map(|c| c.step_index).unwrap_or(from.step_index),
            turn_id: coordinates
                .map(|c| c.turn_id.clone())
                .unwrap_or_else(|| from.turn_id.clone()),
        },
        kind: Default::default(),
        subagent_name: from.tool_name.clone(),
    })
}

/// Normalizes the human-input requests carried by one run request.
pub fn workflow_tool_run_input_requests(
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<Vec<InputRequest>> {
    match &message.request {
        WorkflowToolRequest::InputBatch { requests } => Ok(requests.clone()),
        WorkflowToolRequest::Input(request) => Ok(vec![request.clone()]),
        WorkflowToolRequest::Ask { request } => {
            if request.prompt.is_empty() {
                return Err(SessionError::message(
                    "A workflow tool run request needs a non-empty `prompt`.",
                ));
            }
            Ok(vec![InputRequest {
                action: tool_call_action(&message.from),
                allow_freeform: request.allow_freeform,
                display: request.display,
                kind: InputRequestKind::Question,
                options: request.options.clone(),
                prompt: request.prompt.clone(),
                request_id: message.reply_to.clone(),
            }])
        }
        WorkflowToolRequest::Agent(_) => Err(SessionError::message(
            "A workflow agent request cannot be normalized as human input.",
        )),
        WorkflowToolRequest::Interaction { .. } | WorkflowToolRequest::Authorization { .. } => {
            Err(SessionError::message(
                "A workflow authorization event cannot be normalized as human input.",
            ))
        }
    }
}

fn tool_call_action(from: &WorkflowToolRunRef) -> ToolCallActionRequest {
    ToolCallActionRequest {
        parent_call_id: None,
        call_id: from.call_id.clone(),
        input: from.input.clone(),
        kind: Default::default(),
        tool_name: from.tool_name.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{
        JsonObject, JsonValue, ToolInputRequest, WorkflowToolExecution, WorkflowToolRunOutcome,
        WorkflowToolRunOutcomeMessage,
    };
    use serde_json::json;

    fn from() -> WorkflowToolRunRef {
        WorkflowToolRunRef {
            call_id: "call_1".into(),
            execution: WorkflowToolExecution::Blocking,
            input: JsonObject::new(),
            run_id: "wrun_1".into(),
            sequence: 3,
            step_index: 1,
            tool_name: "deploy".into(),
            turn_id: "turn_0".into(),
            task_id: None,
        }
    }

    fn request(request: WorkflowToolRequest) -> WorkflowToolRunRequestMessage {
        WorkflowToolRunRequestMessage {
            request_owner: None,
            from: from(),
            reply_to: "hk_reply".into(),
            request,
            request_coordinates: None,
        }
    }

    #[test]
    fn an_ask_becomes_a_question_addressed_to_its_reply_hook() {
        let message = request(WorkflowToolRequest::Ask {
            request: ToolInputRequest {
                allow_freeform: Some(true),
                display: None,
                options: None,
                prompt: "Ship it?".into(),
            },
        });
        let payload = workflow_tool_run_request_to_input_request_payload(&message).unwrap();
        assert_eq!(payload.call_id, "call_1");
        assert_eq!(payload.child_continuation_token, "hk_reply");
        assert_eq!(payload.child_session_id, "wrun_1");
        assert_eq!(payload.subagent_name, "deploy");
        assert_eq!(payload.event.sequence, 3);
        assert_eq!(payload.event.turn_id, "turn_0");
        let [request] = payload.event.requests.as_slice() else {
            panic!("expected one request");
        };
        assert_eq!(request.prompt, "Ship it?");
        assert_eq!(request.request_id, "hk_reply");
        assert_eq!(request.action.call_id, "call_1");
        assert_eq!(request.allow_freeform, Some(true));
    }

    #[test]
    fn an_empty_prompt_is_rejected() {
        let message = request(WorkflowToolRequest::Ask {
            request: ToolInputRequest {
                allow_freeform: None,
                display: None,
                options: None,
                prompt: String::new(),
            },
        });
        assert!(workflow_tool_run_request_to_input_request_payload(&message).is_err());
    }

    #[test]
    fn an_agent_request_is_never_human_input() {
        let message = request(WorkflowToolRequest::Agent(
            adam_protocol::WorkflowToolAgentRequest::AgentInvoke {
                input: adam_protocol::InternalAgentInput {
                    model: None,
                    agent_id: None,
                    message: adam_protocol::UserContent::text("go"),
                    output_schema: None,
                    target: "child".into(),
                },
                invocation_id: "inv_1".into(),
            },
        ));
        assert!(workflow_tool_run_input_requests(&message).is_err());
    }

    // `owner-inbox.test.ts`

    fn eve_from() -> JsonValue {
        json!({
            "callId": "call-1",
            "execution": "background",
            "input": { "message": "Find it" },
            "runId": "run-1",
            "sequence": 0,
            "stepIndex": 0,
            "toolName": "research",
            "turnId": "turn-1",
        })
    }

    fn forwarded(
        request: JsonValue,
        coordinates: Option<JsonValue>,
    ) -> WorkflowToolRunRequestMessage {
        let mut message = json!({
            "from": eve_from(),
            "replyTo": "subagent:parent:call-1",
            "request": request,
        });
        if let Some(coordinates) = coordinates {
            message["requestCoordinates"] = coordinates;
        }
        serde_json::from_value(message).expect("request message")
    }

    fn approval(tool_name: &str, input: JsonValue, request_id: &str, prompt: &str) -> JsonValue {
        json!({
            "action": {
                "callId": "child-call",
                "input": input,
                "kind": "tool-call",
                "toolName": tool_name,
            },
            "kind": "tool-approval",
            "prompt": prompt,
            "requestId": request_id,
        })
    }

    #[test]
    fn preserves_a_forwarded_child_request_id_independently_of_its_session_route() {
        let request = approval(
            "get_stock_price",
            json!({ "ticker": "GOOG" }),
            "approval-1",
            "Approve tool call: get_stock_price",
        );
        let payload =
            workflow_tool_run_request_to_input_request_payload(&forwarded(request.clone(), None))
                .unwrap();
        assert_eq!(payload.child_continuation_token, "subagent:parent:call-1");
        let event = serde_json::to_value(&payload.event).unwrap();
        assert_eq!(event["requests"], json!([request]));
        assert_eq!(event["sequence"], 0);
        assert_eq!(event["stepIndex"], 0);
        assert_eq!(event["turnId"], "turn-1");
    }

    #[test]
    fn uses_child_event_coordinates_for_repeated_forwarded_requests() {
        let request = approval("approval_gate", json!({}), "approval-2", "Approve?");
        let payload = workflow_tool_run_request_to_input_request_payload(&forwarded(
            request.clone(),
            Some(json!({ "sequence": 4, "stepIndex": 2, "turnId": "turn-child" })),
        ))
        .unwrap();
        assert_eq!(payload.child_continuation_token, "subagent:parent:call-1");
        let event = serde_json::to_value(&payload.event).unwrap();
        assert_eq!(event["requests"], json!([request]));
        assert_eq!(event["sequence"], 4);
        assert_eq!(event["stepIndex"], 2);
        assert_eq!(event["turnId"], "turn-child");
    }

    #[test]
    fn does_not_normalize_workflow_agent_requests_as_human_input() {
        let message = forwarded(
            json!({
                "input": { "message": "Find it", "target": "research" },
                "invocationId": "call-1",
                "kind": "agent-invoke",
            }),
            None,
        );
        let error = workflow_tool_run_request_to_input_request_payload(&message)
            .expect_err("an agent request is not human input");
        assert_eq!(
            error.to_string(),
            "A workflow agent request cannot be normalized as human input."
        );
    }

    fn failed(error: JsonValue) -> WorkflowToolRunOutcomeMessage {
        serde_json::from_value(json!({
            "from": eve_from(),
            "result": { "error": error, "status": "failed" },
        }))
        .expect("outcome message")
    }

    #[test]
    fn keeps_a_structured_workflow_failure_as_task_failure_data() {
        assert_eq!(
            workflow_tool_run_failure_output(&failed(json!({
                "code": "SUBAGENT_EXECUTION_FAILED",
                "message": "child crashed",
            }))),
            Some(json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "child crashed" }))
        );
    }

    #[test]
    fn keeps_ordinary_workflow_tool_task_failures_as_message_strings() {
        assert_eq!(
            workflow_tool_run_failure_output(&failed(json!({ "message": "export failed" }))),
            Some(json!("export failed"))
        );
    }

    #[test]
    fn a_failed_outcome_keeps_a_coded_error_verbatim() {
        let message = WorkflowToolRunOutcomeMessage {
            from: from(),
            result: WorkflowToolRunOutcome::Failed {
                error: json!({ "code": "DEPLOY_FAILED", "message": "no capacity" }),
            },
        };
        let result = workflow_tool_run_outcome_to_tool_result(&message);
        assert_eq!(result.is_error, Some(true));
        assert_eq!(result.output.get("code").unwrap(), "DEPLOY_FAILED");
        assert_eq!(result.tool_name, "deploy");
    }
}
