//! Native ordinary-tool lifecycle observations from the actual request and clearance branches.
use std::sync::Arc;

use adam_protocol::RuntimeActionRequest;
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::model_call::{AttemptUsage, ModelTool};
use crate::step_hooks::StepToolCall;
use crate::usage_handoff::{NativeModelStartSource, SessionDeliveryDecisionSink};

/// Serialized evidence retained privately by the owning session; never execution authority.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum NativeCallTransition {
    Declined {
        request: RuntimeActionRequest,
        settlement: crate::approval_candidates::ApprovalSettlementAuditRecord,
    },
    Requested {
        model: NativeModelStartSource,
        request: RuntimeActionRequest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        background: Option<crate::execute_tool::PreparedRuntimeWorkflowTask>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocking: Option<crate::execute_tool::PreparedRuntimeWorkflowTask>,
    },
    WorkflowCleared {
        request: RuntimeActionRequest,
        workflow: crate::execute_tool::PreparedRuntimeWorkflowTask,
        clearance: NativeCallClearance,
    },
    BackgroundCleared {
        request: RuntimeActionRequest,
        clearance: NativeCallClearance,
    },
    Started {
        request: RuntimeActionRequest,
        clearance: NativeCallClearance,
    },
    Settled {
        request: RuntimeActionRequest,
        outcome: NativeCallOutcome,
    },
}

/// The actual branch that cleared an ordinary native tool to execute.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NativeCallClearance {
    Unrestricted,
    RequestPolicy,
    AcceptedResponse,
}

/// An actual native tool disposition, independent of optional public output projection.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NativeCallOutcome {
    Completed,
    Failed,
    Rejected,
    Interrupted,
    Abandoned,
}

/// Opaque actual-runner observation. Public or private JSON cannot construct this value.
#[doc(hidden)]
pub struct NativeCallObservation(NativeCallTransition);
impl NativeCallObservation {
    pub fn transition(&self) -> &NativeCallTransition {
        &self.0
    }
}

type Sink = Arc<dyn SessionDeliveryDecisionSink>;

fn ordinary(tool: &ModelTool, call: &StepToolCall) -> bool {
    !call.provider_executed
        && tool.execute.is_some()
        && !tool.requires_completed_answer
        && tool.background_task.is_none()
        && tool.blocking_workflow.is_none()
        && call.invalid.is_none()
        && tool.prepare_workflow_call.is_none()
        && !matches!(
            call.tool_name.as_str(),
            "ask_question" | "final_output" | "load_skill" | "task_cancel" | "task_wait" | "agent"
        )
}
fn observed(tool: &ModelTool, call: &StepToolCall) -> bool {
    ordinary(tool, call)
        || (!call.provider_executed
            && call.invalid.is_none()
            && tool.execute.is_some()
            && tool
                .background_task
                .as_ref()
                .is_some_and(|task| task.node_id.is_none()))
        || (!call.provider_executed
            && call.invalid.is_none()
            && tool.prepare_workflow_call.is_some()
            && tool
                .blocking_workflow
                .as_ref()
                .is_some_and(|task| task.node_id.is_none()))
}

fn request(call: &StepToolCall) -> HarnessResult<RuntimeActionRequest> {
    Ok(RuntimeActionRequest::ToolCall {
        parent_call_id: None,
        call_id: call.tool_call_id.clone(),
        input: call.input.as_object().cloned().ok_or_else(|| {
            HarnessError::type_error("The native tool call input is not an object.")
        })?,
        tool_name: call.tool_name.clone(),
    })
}

pub(crate) async fn introduce(
    sink: Option<&Sink>,
    observation: Option<&AttemptUsage>,
    tool: &ModelTool,
    call: &StepToolCall,
) -> HarnessResult<()> {
    let Some(sink) =
        sink.filter(|sink| sink.native_call_publication_enabled() && observed(tool, call))
    else {
        return Ok(());
    };
    let model = observation
        .and_then(AttemptUsage::native_model_start_source)
        .ok_or_else(|| HarnessError::message("The native call has no actual model admission."))?;
    sink.publish_native_call(&NativeCallObservation(NativeCallTransition::Requested {
        model,
        request: request(call)?,
        background: tool.background_task.clone(),
        blocking: tool.blocking_workflow.clone(),
    }))
    .await
}

/// Retained only by the actual cleared executor; no public constructor or serde implementation.
#[derive(Clone)]
pub(crate) struct NativeCallHandle {
    sink: Sink,
    request: RuntimeActionRequest,
}
impl NativeCallHandle {
    pub(crate) async fn settle(&self, outcome: NativeCallOutcome) -> HarnessResult<()> {
        self.sink
            .publish_native_call(&NativeCallObservation(NativeCallTransition::Settled {
                request: self.request.clone(),
                outcome,
            }))
            .await
    }
}

pub(crate) async fn start(
    sink: Option<&Sink>,
    tool: &ModelTool,
    call: &StepToolCall,
    clearance: NativeCallClearance,
) -> HarnessResult<Option<NativeCallHandle>> {
    let Some(sink) =
        sink.filter(|sink| sink.native_call_publication_enabled() && observed(tool, call))
    else {
        return Ok(None);
    };
    let request = request(call)?;
    if tool.background_task.is_some() {
        sink.publish_native_call(&NativeCallObservation(
            NativeCallTransition::BackgroundCleared { request, clearance },
        ))
        .await?;
        return Ok(None);
    }
    sink.publish_native_call(&NativeCallObservation(NativeCallTransition::Started {
        request: request.clone(),
        clearance,
    }))
    .await?;
    Ok(Some(NativeCallHandle {
        sink: sink.clone(),
        request,
    }))
}

pub(crate) async fn reject(
    sink: Option<&Sink>,
    tool: &ModelTool,
    call: &StepToolCall,
) -> HarnessResult<()> {
    if let Some(sink) =
        sink.filter(|sink| sink.native_call_publication_enabled() && observed(tool, call))
    {
        sink.publish_native_call(&NativeCallObservation(NativeCallTransition::Settled {
            request: request(call)?,
            outcome: NativeCallOutcome::Rejected,
        }))
        .await?;
    }
    Ok(())
}

pub(crate) async fn declined(
    request: &adam_protocol::InputRequest,
    settlement: &crate::approval_candidates::ApprovalSettlementAuditRecord,
) -> HarnessResult<()> {
    if settlement.outcome != crate::approval_candidates::ApprovalSettlementOutcome::Cancelled {
        return Ok(());
    }
    let Some(sink) = crate::usage_handoff::current_session_delivery_sink()
        .filter(|s| s.native_call_publication_enabled())
    else {
        return Ok(());
    };
    if settlement.request_id != request.request_id {
        return Err(HarnessError::message(
            "The native declined call lost its request identity.",
        ));
    }
    sink.publish_native_call(&NativeCallObservation(NativeCallTransition::Declined {
        request: RuntimeActionRequest::ToolCall {
            parent_call_id: request.action.parent_call_id.clone(),
            call_id: request.action.call_id.clone(),
            input: request.action.input.clone(),
            tool_name: request.action.tool_name.clone(),
        },
        settlement: settlement.clone(),
    }))
    .await
}

/// Called only after the actual native workflow branch has passed its policy/recheck.
pub(crate) async fn clear_workflow(
    sink: Option<&Sink>,
    task: &adam_protocol::WorkflowTaskRequest,
    clearance: NativeCallClearance,
) -> HarnessResult<()> {
    let Some(sink) = sink.filter(|s| s.native_call_publication_enabled() && task.node_id.is_none())
    else {
        return Ok(());
    };
    sink.publish_native_call(&NativeCallObservation(
        NativeCallTransition::WorkflowCleared {
            request: RuntimeActionRequest::ToolCall {
                parent_call_id: None,
                call_id: task.call_id.clone(),
                input: task.input.clone(),
                tool_name: task.tool_name.clone(),
            },
            workflow: crate::execute_tool::PreparedRuntimeWorkflowTask {
                node_id: task.node_id.clone(),
                workflow_id: task.workflow_id.clone(),
            },
            clearance,
        },
    ))
    .await
}
