//! Pending task/control coordination (`harness/coordination.ts`).

use std::collections::HashSet;

use adam_protocol::{
    JsonObject, JsonValue, ModelMessage, RuntimeActionRequest, RuntimeActionResult,
    StreamEventBody, SubagentCompletedData, SubagentResult, ToolCallActionRequest, ToolContentPart,
    ToolResultOutput, WorkflowTaskRequest, create_action_result_event,
};
use serde::{Deserialize, Serialize};

use crate::action_results::resolve_runtime_action_results_for_call_ids;
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{FrameworkAction, HarnessRuntimeActionDefinition, HarnessToolDefinition};
use crate::handles::query::{find_running_agent_handle, is_result_bound_to_running_handle};
use crate::handles::store::AgentHandle;
use crate::handles::transitions::{SettleAgentTurnResult, settle_agent_turn};
use crate::proxy_input_requests::{
    clear_proxy_input_requests_for_child, clear_proxy_input_requests_where,
};
use crate::step_hooks::StepToolCall;
use crate::tool_model_output::normalize_tool_model_output;
use crate::turn_tag_state::{
    TokenUsageDelta, accumulate_session_usage, get_turn_usage_state, set_turn_usage_state,
};
use crate::types::{
    HarnessEmitFn, HarnessSession, HarnessToolMap, SessionStateMap, StepInput, state_entry,
};

pub const PENDING_COORDINATION_BATCH_KEY: &str = "eve.runtime.pendingCoordinationBatch";

/// Event coordinates for one pending coordination batch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingCoordinationEventMetadata {
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Serializable pending coordination batch stored on `session.state`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingCoordinationBatch {
    /// Framework task controls deferred to the turn owner.
    pub runtime_actions: Vec<ToolCallActionRequest>,
    /// Authored-tool and subagent workflow tasks pending coordination.
    pub tasks: Vec<WorkflowTaskRequest>,
    pub event: PendingCoordinationEventMetadata,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_fanout_size: Option<usize>,
    pub response_messages: Vec<ModelMessage>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinationOutcome {
    Continue,
    Resolved,
    Unresolved,
}

pub struct ResolvePendingCoordinationResult {
    pub messages: Vec<ModelMessage>,
    pub outcome: CoordinationOutcome,
    pub session: HarnessSession,
}

pub fn get_pending_coordination_batch(
    state: Option<&SessionStateMap>,
) -> Option<PendingCoordinationBatch> {
    let value = state_entry(state, PENDING_COORDINATION_BATCH_KEY)?;
    let object = value.as_object()?;
    if !object
        .get("runtimeActions")
        .is_some_and(JsonValue::is_array)
        || !object.get("tasks").is_some_and(JsonValue::is_array)
        || !object
            .get("responseMessages")
            .is_some_and(JsonValue::is_array)
        || !object.get("event").is_some_and(JsonValue::is_object)
    {
        return None;
    }
    serde_json::from_value(value.clone()).ok()
}

pub fn has_pending_coordination_batch(state: Option<&SessionStateMap>) -> bool {
    get_pending_coordination_batch(state).is_some()
}

pub fn clear_pending_coordination_batch(session: &HarnessSession) -> HarnessSession {
    session.without_state_entry(PENDING_COORDINATION_BATCH_KEY)
}

/// Stores one pending coordination batch on the session.
pub fn set_pending_coordination_batch(
    runtime_actions: Vec<ToolCallActionRequest>,
    tasks: Vec<WorkflowTaskRequest>,
    event: PendingCoordinationEventMetadata,
    local_fanout_size: Option<usize>,
    response_messages: Vec<ModelMessage>,
    session: &HarnessSession,
) -> HarnessResult<HarnessSession> {
    let call_ids: Vec<&str> = runtime_actions
        .iter()
        .map(|r| r.call_id.as_str())
        .chain(tasks.iter().map(|t| t.call_id.as_str()))
        .collect();
    assert_unique_coordination_call_ids(&call_ids)?;
    let batch = PendingCoordinationBatch {
        runtime_actions,
        tasks,
        event,
        local_fanout_size,
        response_messages,
    };
    Ok(session.with_state_entry(
        PENDING_COORDINATION_BATCH_KEY,
        serde_json::to_value(batch).expect("serializes"),
    ))
}

/// Rejects a batch before any result or side effect can bind ambiguously by call id.
pub fn assert_unique_coordination_call_ids(call_ids: &[&str]) -> HarnessResult<()> {
    let mut seen = HashSet::new();
    for call_id in call_ids {
        if !seen.insert(*call_id) {
            return Err(HarnessError::message(format!(
                "Coordination batch contains duplicate callId \"{call_id}\"."
            )));
        }
    }
    Ok(())
}

fn resolve_results_for_coordination_batch(
    batch: &PendingCoordinationBatch,
    results: &[RuntimeActionResult],
    state: Option<&SessionStateMap>,
) -> Option<Vec<RuntimeActionResult>> {
    let pending_call_ids: Vec<String> = batch
        .runtime_actions
        .iter()
        .map(|r| r.call_id.clone())
        .chain(batch.tasks.iter().map(|t| t.call_id.clone()))
        .collect();
    let bound: Vec<RuntimeActionResult> = results
        .iter()
        .filter(|result| is_result_bound_to_running_handle(state, result))
        .cloned()
        .collect();
    resolve_runtime_action_results_for_call_ids(&pending_call_ids, &bound)
}

fn background_task_receipt(result: &SubagentResult) -> bool {
    matches!(result, SubagentResult::Child(child) if child.background_task.is_some())
}

/// Resolves one pending coordination batch back into model history. When all expected results
/// are present, appends the stored assistant messages plus synthesized tool results, clears the
/// batch, and emits `subagent.completed` and `action.result` events.
pub async fn resolve_pending_coordination(
    emit: Option<&HarnessEmitFn>,
    session: &HarnessSession,
    step_input: Option<&StepInput>,
    tools: Option<&HarnessToolMap>,
) -> HarnessResult<ResolvePendingCoordinationResult> {
    let Some(batch) = get_pending_coordination_batch(session.state.as_ref()) else {
        return Ok(ResolvePendingCoordinationResult {
            messages: session.history.clone(),
            outcome: CoordinationOutcome::Continue,
            session: session.clone(),
        });
    };
    let results: Vec<RuntimeActionResult> = step_input
        .and_then(|input| input.runtime_action_results.clone())
        .unwrap_or_default();
    let Some(ready_results) =
        resolve_results_for_coordination_batch(&batch, &results, session.state.as_ref())
    else {
        return Ok(ResolvePendingCoordinationResult {
            messages: session.history.clone(),
            outcome: CoordinationOutcome::Unresolved,
            session: session.clone(),
        });
    };

    // Settle each bound child result against its running handle.
    let mut next_session = session.clone();
    for result in &ready_results {
        let RuntimeActionResult::SubagentResult(SubagentResult::Child(child)) = result else {
            continue;
        };
        if child.background_task.is_some() {
            continue;
        }
        let Some(handle) = find_running_agent_handle(next_session.state.as_ref(), &child.call_id)
        else {
            continue;
        };
        let AgentHandle::Running {
            operation, address, ..
        } = &handle
        else {
            continue;
        };
        if child.outcome.is_terminal()
            && let Some(continuation_token) = address.continuation_token()
        {
            next_session = clear_proxy_input_requests_for_child(&next_session, continuation_token);
        }
        if let SettleAgentTurnResult::Settled(settled) =
            settle_agent_turn(&next_session, operation.id(), &child.outcome)?
        {
            next_session = settled;
        }
    }

    // Drop a finished run's unanswered requests so a late click cannot reach it.
    for result in &ready_results {
        let RuntimeActionResult::ToolResult(tool_result) = result else {
            continue;
        };
        let Some(record) = adam_tasks::find_blocking_workflow_tool_run(
            next_session.state.as_ref(),
            &tool_result.call_id,
            Some(&batch.event.turn_id),
        )?
        else {
            continue;
        };
        let run_id = record.address.run_id.clone();
        let cleared = clear_proxy_input_requests_where(&next_session, |route| {
            route
                .answer_hook
                .as_ref()
                .is_some_and(|hook| hook.run_id == run_id)
        });
        let state = adam_tasks::remove_blocking_workflow_tool_runs(
            cleared.state.as_ref(),
            &batch.event.turn_id,
            Some(&record.call_id),
        )?;
        next_session = cleared.with_state(state);
    }

    next_session = next_session.without_state_entry(PENDING_COORDINATION_BATCH_KEY);

    // Draw settled child spend down against the parent's session totals.
    for result in &ready_results {
        let RuntimeActionResult::SubagentResult(SubagentResult::Child(child)) = result else {
            continue;
        };
        let previous = get_turn_usage_state(next_session.state.as_ref());
        next_session = set_turn_usage_state(
            &next_session,
            &accumulate_session_usage(
                previous.as_ref(),
                &TokenUsageDelta::from_token_usage(child.outcome.usage_delta()),
            ),
        );
    }

    if let Some(emit) = emit {
        for result in &ready_results {
            if let RuntimeActionResult::SubagentResult(subagent @ SubagentResult::Child(child)) =
                result
                && matches!(
                    child.outcome.result(),
                    adam_protocol::AgentTurnResult::Succeeded { .. }
                )
                && !background_task_receipt(subagent)
            {
                emit(
                    StreamEventBody::SubagentCompleted(SubagentCompletedData {
                        background_task: None,
                        call_id: child.call_id.clone(),
                        output: match &child.output {
                            JsonValue::String(text) => text.clone(),
                            other => serde_json::to_string(other).unwrap_or_default(),
                        },
                        subagent_name: child.subagent_name.clone(),
                    }),
                    None,
                )
                .await?;
            }
            emit(
                create_action_result_event(
                    None,
                    false,
                    result.clone(),
                    batch.event.sequence,
                    batch.event.step_index,
                    batch.event.turn_id.clone(),
                ),
                None,
            )
            .await?;
        }
    }

    let mut tool_results: Vec<ToolContentPart> = Vec::new();
    for result in &ready_results {
        let (call_id, tool_name, output) = match result {
            RuntimeActionResult::LoadSkillResult(skill) => (
                skill.call_id.clone(),
                "load_skill".to_string(),
                to_tool_result_output(&skill.output, skill.is_error == Some(true)),
            ),
            RuntimeActionResult::SubagentResult(subagent) => (
                subagent.call_id().to_string(),
                subagent.subagent_name().to_string(),
                to_tool_result_output(subagent.output(), subagent.is_error()),
            ),
            RuntimeActionResult::ToolResult(tool_result) => (
                tool_result.call_id.clone(),
                tool_result.tool_name.clone(),
                project_tool_result_output(
                    tool_result,
                    tools.and_then(|t| t.get(&tool_result.tool_name)),
                )
                .await?,
            ),
        };
        tool_results.push(ToolContentPart::ToolResult {
            tool_call_id: call_id,
            tool_name,
            output,
            provider_options: None,
        });
    }

    let mut messages = next_session.history.clone();
    messages.extend(batch.response_messages.iter().cloned());
    if !tool_results.is_empty() {
        messages.push(ModelMessage::Tool {
            content: tool_results,
            provider_options: None,
        });
    }
    Ok(ResolvePendingCoordinationResult {
        messages,
        outcome: CoordinationOutcome::Resolved,
        session: next_session,
    })
}

/// Projects one tool call into the eve runtime-action contract.
pub fn create_runtime_action_request_from_tool_call(
    tool_call: &StepToolCall,
    tools: &HarnessToolMap,
) -> HarnessResult<RuntimeActionRequest> {
    let definition = tools.get(&tool_call.tool_name);
    let input = resolve_tool_call_input_object(
        &tool_call.input,
        &tool_call.tool_call_id,
        &tool_call.tool_name,
    )?;
    if definition.and_then(|d| d.framework_action) == Some(FrameworkAction::LoadSkill) {
        return Ok(RuntimeActionRequest::LoadSkill {
            call_id: tool_call.tool_call_id.clone(),
            input,
        });
    }
    match definition.and_then(|d| d.workflow_id.clone()) {
        Some(workflow_id) => Ok(RuntimeActionRequest::WorkflowToolCall {
            call_id: tool_call.tool_call_id.clone(),
            input,
            tool_name: tool_call.tool_name.clone(),
            workflow_id,
        }),
        None => Ok(RuntimeActionRequest::ToolCall {
            call_id: tool_call.tool_call_id.clone(),
            input,
            tool_name: tool_call.tool_name.clone(),
        }),
    }
}

/// One deferred harness tool call projected into task/control coordination.
#[derive(Clone, Debug, PartialEq)]
pub enum CoordinationRequest {
    RuntimeAction(ToolCallActionRequest),
    Task(WorkflowTaskRequest),
}

pub fn create_coordination_request_from_tool_call(
    tool_call: &StepToolCall,
    tools: &HarnessToolMap,
) -> HarnessResult<CoordinationRequest> {
    let definition = tools.get(&tool_call.tool_name);
    let input = resolve_tool_call_input_object(
        &tool_call.input,
        &tool_call.tool_call_id,
        &tool_call.tool_name,
    )?;
    if definition.and_then(|d| d.runtime_action)
        == Some(HarnessRuntimeActionDefinition::TaskControl)
    {
        return Ok(CoordinationRequest::RuntimeAction(ToolCallActionRequest {
            call_id: tool_call.tool_call_id.clone(),
            input,
            kind: Default::default(),
            tool_name: tool_call.tool_name.clone(),
        }));
    }
    if let Some(definition) = definition
        && let Some(workflow_id) = &definition.workflow_id
    {
        return Ok(CoordinationRequest::Task(WorkflowTaskRequest {
            call_id: tool_call.tool_call_id.clone(),
            execute_input: definition
                .execute_input
                .as_ref()
                .map(|f| f(&JsonValue::Object(input.clone()))),
            input,
            kind: Default::default(),
            node_id: definition.node_id.clone(),
            tool_name: tool_call.tool_name.clone(),
            workflow_id: workflow_id.clone(),
        }));
    }
    Err(HarnessError::message(format!(
        "Deferred tool \"{}\" has no task or runtime action.",
        tool_call.tool_name
    )))
}

/// Coerces a tool-call input into the runtime-action JSON-object contract. String inputs are
/// parsed as JSON first; empty strings and nulls become `{}`.
pub fn resolve_tool_call_input_object(
    value: &JsonValue,
    call_id: &str,
    tool_name: &str,
) -> HarnessResult<JsonObject> {
    let parsed = match value {
        JsonValue::Null => return Ok(JsonObject::new()),
        JsonValue::String(text) if text.trim().is_empty() => return Ok(JsonObject::new()),
        JsonValue::String(text) => serde_json::from_str::<JsonValue>(text).map_err(|error| {
            HarnessError::type_error(format!(
                "Failed to parse tool-call arguments for \"{tool_name}\" ({call_id}): {error}"
            ))
        })?,
        other => other.clone(),
    };
    match parsed {
        JsonValue::Object(object) => Ok(object),
        other => Err(HarnessError::type_error(format!(
            "Failed to parse tool-call arguments for \"{tool_name}\" ({call_id}): expected a JSON object, received {}",
            json_type_name(&other)
        ))),
    }
}

fn json_type_name(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

/// Errors bypass `to_model_output`, as they do for local execution.
async fn project_tool_result_output(
    result: &adam_protocol::ToolResultActionResult,
    definition: Option<&HarnessToolDefinition>,
) -> HarnessResult<ToolResultOutput> {
    let is_error = result.is_error == Some(true);
    let Some(to_model_output) = definition.and_then(|d| d.to_model_output.clone()) else {
        return Ok(to_tool_result_output(&result.output, is_error));
    };
    if is_error {
        return Ok(to_tool_result_output(&result.output, true));
    }
    let projected = to_model_output(result.output.clone())
        .await
        .map_err(HarnessError::from_box)?;
    Ok(normalize_tool_model_output(
        &projected,
        Some(&result.call_id),
        &result.tool_name,
    )?)
}

fn to_tool_result_output(output: &JsonValue, is_error: bool) -> ToolResultOutput {
    match (output, is_error) {
        (JsonValue::String(text), true) => ToolResultOutput::ErrorText {
            value: text.clone(),
        },
        (JsonValue::String(text), false) => ToolResultOutput::Text {
            value: text.clone(),
        },
        (other, true) => ToolResultOutput::ErrorJson {
            value: other.clone(),
        },
        (other, false) => ToolResultOutput::Json {
            value: other.clone(),
        },
    }
}
