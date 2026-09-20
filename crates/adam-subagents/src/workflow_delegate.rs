//! The owner-side implementation of `ctx.agent()` and `ctx.ask()` inside a workflow tool body
//! (`execution/tools/subagent/invoke-agent.ts` as `body.ts` reaches it).
//!
//! `adam-session` declares the seam ([`adam_session::tools::workflow::agent_delegate`]) because
//! the body lives there; the protocol itself is subagent-tier, so it is implemented here and
//! installed process-wide at boot.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::tool::{AgentInput, ToolError, ToolInputRequest, ToolInputResponse};
use adam_protocol::{InternalAgentInput, JsonValue, RequestCoordinates, WorkflowToolRequest};
use adam_session::tools::workflow::agent_delegate::{
    WorkflowAgentDelegate, WorkflowDelegateCall, set_workflow_agent_delegate,
};
use adam_session::tools::workflow::workflow::send_owner_message;

use crate::tools::invoke_agent::invoke_agent;

/// The installed delegate.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubagentWorkflowDelegate;

impl WorkflowAgentDelegate for SubagentWorkflowDelegate {
    fn agent<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        Box::pin(async move {
            let invocation = InternalAgentInput {
                agent_id: input
                    .agent_id
                    .clone()
                    .filter(|agent_id| !agent_id.trim().is_empty()),
                message: input.message.clone(),
                output_schema: input.output_schema.clone(),
                target: target.to_string(),
            };
            // The shared `subagentToolExecuteWorkflow` body delegates to the agent its own tool
            // name selects, and owns the invocation id (the tool call id itself) so the reserved
            // handle, the child's result and the owning task's outcome all bind by it. An
            // authored body calling `ctx.agent("other", ...)` may call many times per tool call,
            // so it keeps eve's `{callId}:{replyHook}` form instead.
            let invocation_id = (target == call.from.tool_name).then(|| call.from.call_id.clone());
            invoke_agent(call, invocation, invocation_id)
                .await
                .map_err(ToolError::message)
        })
    }

    fn ask<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        request: ToolInputRequest,
    ) -> BoxFuture<'a, Result<ToolInputResponse, ToolError>> {
        Box::pin(async move {
            // The run's own reply hook carries the answer; the owner normalizes the question into
            // an `input.requested` batch on the parent stream and routes the response back here.
            let replies = call.ctx.create_hook(adam_workflow::HookOptions::default());
            let message = serde_json::json!({
                "kind": "request",
                "from": call.from,
                "replyTo": replies.token(),
                "request": WorkflowToolRequest::Ask {
                    request: adam_protocol::ToolInputRequest {
                        allow_freeform: request.allow_freeform,
                        display: request.display,
                        options: request.options.clone(),
                        prompt: request.prompt.clone(),
                    },
                },
                "requestCoordinates": RequestCoordinates {
                    sequence: call.from.sequence,
                    step_index: call.from.step_index,
                    turn_id: call.from.turn_id.clone(),
                },
            });
            let result = async {
                send_owner_message(call.ctx, call.owner_inbox, message)
                    .await
                    .map_err(|error| ToolError::message(error.to_string()))?;
                let answer = replies
                    .next()
                    .await
                    .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolInputResponse {
                    option_id: answer
                        .get("optionId")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                    text: answer
                        .get("text")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                })
            }
            .await;
            replies.dispose();
            result
        })
    }
}

/// Installs the delegate process-wide. Called by [`crate::runtime::install_subagent_runtime`].
pub fn install_workflow_agent_delegate() {
    set_workflow_agent_delegate(Arc::new(SubagentWorkflowDelegate));
}
