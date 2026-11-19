//! Step result types and step-side event emission (`harness/step-hooks.ts`).
//!
//! eve reads the AI SDK `StepResult`; adam's [`HarnessStepResult`] is the equivalent projection
//! produced by [`crate::model_call`].

use std::collections::HashSet;

use adam_model::{FinishReason, ModelUsage};
use adam_protocol::{
    ActionsRequestedData, JsonObject, JsonValue, ModelMessage, StepCompletedData,
    StepCompletedProviderMetadata, StepUsage, StreamEventBody, ToolContentPart,
    ToolResultActionResult, create_action_result_event,
};
use serde::{Deserialize, Serialize};

use crate::action_presentation::{
    collect_action_presentation, create_presented_runtime_action_request_from_tool_call,
};
use crate::action_result_helpers::{
    create_runtime_tool_result_from_message_part, create_runtime_tool_result_from_step_result,
    create_runtime_tool_result_from_tool_error,
};
use crate::emission_state::HarnessEmissionState;
use crate::error::HarnessResult;
use crate::finish_reason::normalize_assistant_step_finish_reason;
use crate::input_extraction::extract_tool_approval_input_requests;
use crate::tool_interrupts::read_ambient_tool_interrupt;
use crate::types::{HarnessEmitFn, HarnessToolMap};

/// One tool call the model produced (the AI SDK `TypedToolCall`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepToolCall {
    pub tool_call_id: String,
    pub tool_name: String,
    pub input: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<String>,
    #[serde(default)]
    pub provider_executed: bool,
    /// Present when the SDK marked the call invalid (unparsable JSON, unknown tool).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalid: Option<String>,
    #[serde(default)]
    pub dynamic: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_metadata: Option<JsonObject>,
}

/// One executed tool result (the AI SDK `TypedToolResult`). `output` is the raw value the
/// executor produced; the model-facing projection lives on the response messages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepToolResult {
    pub tool_call_id: String,
    pub tool_name: String,
    pub input: JsonValue,
    pub output: JsonValue,
    #[serde(default)]
    pub provider_executed: bool,
    #[serde(default)]
    pub preliminary: bool,
}

/// One failed tool execution (the AI SDK `TypedToolError`); `error` is the message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepToolError {
    pub tool_call_id: String,
    pub tool_name: String,
    pub input: JsonValue,
    pub error: String,
    #[serde(default)]
    pub provider_executed: bool,
}

/// One part of a completed step's content.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum StepContentPart {
    Text {
        text: String,
    },
    Reasoning {
        text: String,
    },
    ToolCall(StepToolCall),
    ToolResult(StepToolResult),
    ToolError(StepToolError),
    ToolApprovalRequest {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(
            rename = "isAutomatic",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        is_automatic: Option<bool>,
    },
}

/// The subset of the step result the harness reads after a step completes.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HarnessStepResult {
    pub content: Vec<StepContentPart>,
    pub finish_reason: FinishReason,
    pub provider_metadata: Option<JsonObject>,
    /// Messages this step appended: approval-resume results, the assistant message, and the
    /// inline tool results.
    pub response_messages: Vec<ModelMessage>,
    pub text: String,
    pub tool_calls: Vec<StepToolCall>,
    /// Exact native deferred requests minted only after this call's policy gate allowed them.
    pub admitted_workflow_tasks: Vec<adam_protocol::WorkflowTaskRequest>,
    /// Unsigned pending-call provenance, never model-visible and never start authority.
    pub pending_workflow_calls:
        std::collections::BTreeMap<String, crate::workflow_admission::WorkflowCallDraft>,
    /// Successful, final (non-preliminary) results.
    pub tool_results: Vec<StepToolResult>,
    pub usage: Option<ModelUsage>,
    pub invalid_input_tool_call_ids: HashSet<String>,
    /// Set when the model call failed after its inline tools had run. The step then holds what
    /// the call completed (the tool calls and their results), so the next model call reads the
    /// results and no tool runs a second time.
    pub interrupted: Option<InterruptedModelCall>,
}

/// The failure that cut a model call short after its inline tools ran.
#[derive(Clone, Debug)]
pub struct InterruptedModelCall(pub crate::error::HarnessError);

impl PartialEq for InterruptedModelCall {
    fn eq(&self, other: &Self) -> bool {
        self.0.error_message() == other.0.error_message()
    }
}

/// Emits `actions.requested`, `action.result`, and `step.completed` events from a captured step
/// result.
///
/// Calls that match `excluded_action_tool_names`, belong to tool-approval requests, or are marked
/// invalid are filtered out. `handled_inline_tool_result_call_ids` contains results already
/// emitted by the stream consumer or sent to authorization.
pub async fn emit_step_actions(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    step: &HarnessStepResult,
    emitted_action_call_ids: &HashSet<String>,
    excluded_action_call_ids: &HashSet<String>,
    excluded_action_tool_names: &HashSet<String>,
    handled_inline_tool_result_call_ids: &HashSet<String>,
    tools: &HarnessToolMap,
) -> HarnessResult<()> {
    let mut excluded_call_ids: HashSet<String> = excluded_action_call_ids.clone();
    excluded_call_ids.extend(
        step.tool_calls
            .iter()
            .filter(|call| call.provider_executed)
            .map(|call| call.tool_call_id.clone()),
    );
    excluded_call_ids.extend(
        extract_tool_approval_input_requests(&step.content, Some(excluded_action_call_ids))?
            .into_iter()
            .map(|request| request.action.call_id),
    );
    excluded_call_ids.extend(
        step.tool_calls
            .iter()
            .filter(|call| call.invalid.is_some())
            .map(|call| call.tool_call_id.clone()),
    );
    let is_excluded = |tool_call_id: &str, tool_name: &str| {
        excluded_call_ids.contains(tool_call_id) || excluded_action_tool_names.contains(tool_name)
    };

    // Streamed calls already emitted their request; the loop below emits their result.
    let mut actions = Vec::new();
    for tool_call in &step.tool_calls {
        if is_excluded(&tool_call.tool_call_id, &tool_call.tool_name)
            || emitted_action_call_ids.contains(&tool_call.tool_call_id)
        {
            continue;
        }
        actions.push(create_presented_runtime_action_request_from_tool_call(
            tool_call, tools,
        )?);
    }
    if !actions.is_empty() {
        emit(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: actions.iter().map(|entry| entry.action.clone()).collect(),
                presentation: collect_action_presentation(&actions),
                sequence: state.sequence,
                step_index: state.step_index,
                turn_id: state.turn_id.clone(),
            }),
            None,
        )
        .await?;
    }

    for result in reconcile_tool_results(step) {
        if is_excluded(&result.call_id, &result.tool_name) {
            continue;
        }
        if handled_inline_tool_result_call_ids.contains(&result.call_id) {
            continue;
        }
        if read_ambient_tool_interrupt(&result.call_id).is_some() {
            continue;
        }
        emit(
            create_action_result_event(
                None,
                false,
                adam_protocol::RuntimeActionResult::ToolResult(result),
                state.sequence,
                state.step_index,
                state.turn_id.clone(),
            ),
            None,
        )
        .await?;
    }

    emit(
        StreamEventBody::StepCompleted(StepCompletedData {
            finish_reason: normalize_assistant_step_finish_reason(step.finish_reason),
            sequence: state.sequence,
            step_index: state.step_index,
            turn_id: state.turn_id.clone(),
            usage: extract_step_usage(
                adam_model::extract_gateway_cost_usd(step.provider_metadata.as_ref()),
                step.usage.as_ref(),
            ),
            provider_metadata: extract_step_provider_metadata(step.provider_metadata.as_ref()),
        }),
        None,
    )
    .await
}

/// Every local outcome of one step, deduplicated by call id: results, then tool errors, then
/// tool-result message parts that only surfaced on the response messages.
pub fn reconcile_tool_results(step: &HarnessStepResult) -> Vec<ToolResultActionResult> {
    let mut results: Vec<ToolResultActionResult> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for tool_result in &step.tool_results {
        if tool_result.provider_executed {
            continue;
        }
        if seen.insert(tool_result.tool_call_id.clone()) {
            results.push(create_runtime_tool_result_from_step_result(tool_result));
        }
    }
    for part in &step.content {
        if let StepContentPart::ToolError(error) = part
            && !error.provider_executed
            && seen.insert(error.tool_call_id.clone())
        {
            results.push(create_runtime_tool_result_from_tool_error(error));
        }
    }
    for message in &step.response_messages {
        let ModelMessage::Tool { content, .. } = message else {
            continue;
        };
        for part in content {
            if let ToolContentPart::ToolResult {
                tool_call_id,
                tool_name,
                output,
                ..
            } = part
                && seen.insert(tool_call_id.clone())
            {
                results.push(create_runtime_tool_result_from_message_part(
                    tool_call_id,
                    tool_name,
                    output,
                ));
            }
        }
    }
    results
}

/// Projects the model usage into the flat `step.completed` usage shape.
pub fn extract_step_usage(cost_usd: Option<f64>, usage: Option<&ModelUsage>) -> Option<StepUsage> {
    let mut result = StepUsage {
        cost_usd,
        ..Default::default()
    };
    // adam's `ModelUsage` has no "not reported" state: an all-zero usage is the AI SDK's
    // all-`undefined` usage, which eve omits.
    if let Some(usage) = usage.filter(|usage| **usage != ModelUsage::default()) {
        result.input_tokens = Some(usage.total_input_tokens());
        result.output_tokens = Some(usage.output_tokens);
        result.cache_read_tokens = Some(usage.cache_read_tokens);
        result.cache_write_tokens = Some(usage.cache_write_tokens);
    }
    (result != StepUsage::default()).then_some(result)
}

pub fn extract_step_provider_metadata(
    provider_metadata: Option<&JsonObject>,
) -> Option<StepCompletedProviderMetadata> {
    let generation_id = adam_model::read_gateway_generation_id(provider_metadata)?;
    Some(StepCompletedProviderMetadata {
        gateway: adam_protocol::GatewayMetadata { generation_id },
    })
}
