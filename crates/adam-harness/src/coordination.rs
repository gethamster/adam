//! Pending task/control coordination (`harness/coordination.ts`).

use crate::session_history::SessionHistory;
use std::collections::HashSet;

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonObject, JsonValue, ModelMessage,
    RuntimeActionRequest, RuntimeActionResult, StreamEventBody, SubagentCompletedData,
    SubagentResult, ToolCallActionRequest, ToolContentPart, ToolResultOutput, WorkflowTaskRequest,
    create_action_result_event,
};
use serde::{Deserialize, Serialize};

use crate::action_results::resolve_runtime_action_results_for_call_ids;
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{FrameworkAction, HarnessRuntimeActionDefinition, HarnessToolDefinition};
use crate::handles::query::{find_running_agent_handle, is_result_bound_to_running_handle};
use crate::handles::store::AgentHandle;
use crate::handles::transitions::{SettleAgentTurnResult, settle_agent_turn};
use crate::input_extraction::extract_historical_input_requests;
use crate::messages::validate_harness_model_messages;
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

mod receiving_call;
pub use receiving_call::is_pending_receiving_call;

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
    pub messages: SessionHistory,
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

/// Answers a cancelled batch, including approved local siblings that have not executed.
/// The original calls stay in history, each settled once, before coordination is cleared.
pub fn commit_cancelled_coordination_batch(
    session: &HarnessSession,
) -> HarnessResult<HarnessSession> {
    let Some(batch) = get_pending_coordination_batch(session.state.as_ref()) else {
        return Ok(session.clone());
    };
    let mut settled = HashSet::new();
    for message in &batch.response_messages {
        match message {
            ModelMessage::Tool { content, .. } => {
                settled.extend(content.iter().filter_map(|part| match part {
                    ToolContentPart::ToolResult { tool_call_id, .. } => Some(tool_call_id.clone()),
                    _ => None,
                }));
            }
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => {
                settled.extend(parts.iter().filter_map(|part| match part {
                    AssistantContentPart::ToolResult { tool_call_id, .. } => {
                        Some(tool_call_id.clone())
                    }
                    _ => None,
                }));
            }
            _ => {}
        }
    }
    let approval_ids: Vec<String> = match batch.response_messages.last() {
        Some(ModelMessage::Tool { content, .. }) => content
            .iter()
            .filter_map(|part| match part {
                ToolContentPart::ToolApprovalResponse {
                    approval_id,
                    approved: true,
                    ..
                } => Some(approval_id.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let mut history = session.history.clone();
    history.extend(batch.response_messages.iter().cloned());
    let requests = extract_historical_input_requests(
        &history,
        &approval_ids.iter().cloned().collect(),
        &HarnessToolMap::new(),
    )?;
    let coordinated: HashSet<&str> = batch
        .tasks
        .iter()
        .map(|task| task.call_id.as_str())
        .chain(
            batch
                .runtime_actions
                .iter()
                .map(|action| action.call_id.as_str()),
        )
        .collect();
    let mut calls: Vec<(String, String)> = approval_ids
        .iter()
        .filter_map(|id| requests.get(id))
        .filter(|request| !coordinated.contains(request.action.call_id.as_str()))
        .map(|request| {
            (
                request.action.call_id.clone(),
                request.action.tool_name.clone(),
            )
        })
        .collect();
    calls.extend(
        batch
            .runtime_actions
            .iter()
            .map(|action| (action.call_id.clone(), action.tool_name.clone())),
    );
    calls.extend(
        batch
            .tasks
            .iter()
            .map(|task| (task.call_id.clone(), task.tool_name.clone())),
    );
    let mut seen = HashSet::new();
    let results: Vec<ToolContentPart> = calls
        .into_iter()
        .filter(|(id, _)| !settled.contains(id) && seen.insert(id.clone()))
        .map(|(tool_call_id, tool_name)| ToolContentPart::ToolResult {
            tool_call_id,
            tool_name,
            output: ToolResultOutput::Text {
                value: "The turn was cancelled before this call finished.".into(),
            },
            provider_options: None,
        })
        .collect();
    if !results.is_empty() {
        history.push(ModelMessage::Tool {
            content: results,
            provider_options: None,
        });
    }
    Ok(clear_pending_coordination_batch(
        &session.with_history(validate_harness_model_messages(history)?),
    ))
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

/// Existing native result binding, restricted to one actual task in this exact batch.
pub(crate) fn has_bound_task_result(
    session: &HarnessSession,
    batch: &PendingCoordinationBatch,
    id: &str,
    results: &[RuntimeActionResult],
) -> bool {
    if !batch.tasks.iter().any(|task| task.call_id == id) {
        return false;
    }
    let bound = results
        .iter()
        .filter(|result| is_result_bound_to_running_handle(session.state.as_ref(), result))
        .cloned()
        .collect::<Vec<_>>();
    resolve_runtime_action_results_for_call_ids(&[id.to_string()], &bound).is_some()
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
    let observed = crate::task_prompt_publication::observe_results(session, &batch, &results)?;
    let Some(ready_results) =
        resolve_results_for_coordination_batch(&batch, &results, session.state.as_ref())
    else {
        let published =
            crate::task_prompt_publication::publish_ready(&observed, &batch, emit).await?;
        return Ok(ResolvePendingCoordinationResult {
            messages: session.history.clone(),
            outcome: CoordinationOutcome::Unresolved,
            session: published,
        });
    };

    // Settle each bound child result against its running handle.
    let mut next_session = observed;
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
            || matches!(
                child.outcome.result(),
                adam_protocol::AgentTurnResult::Cancelled
            )
        {
            next_session = crate::proxy_input_requests::clear_remote_interaction_requests_for_call(
                &next_session,
                address.session_id(),
                &child.call_id,
            );
        }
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
        // The model adapter reads approved siblings and already-settled calls from the same
        // tail Tool message. A separate result message would hide the approval responses.
        match (batch.response_messages.last(), messages.last_mut()) {
            (Some(ModelMessage::Tool { .. }), Some(ModelMessage::Tool { content, .. })) => {
                content.extend(tool_results);
            }
            _ => messages.push(ModelMessage::Tool {
                content: tool_results,
                provider_options: None,
            }),
        }
    }
    let next_session =
        crate::task_prompt_publication::publish_ready(&next_session, &batch, emit).await?;
    Ok(ResolvePendingCoordinationResult {
        messages: messages.into(),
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
            parent_call_id: None,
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
            parent_call_id: None,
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
            admission: None,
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
        _ => Err(HarnessError::type_error(format!(
            "Failed to parse tool-call arguments for \"{tool_name}\" ({call_id}): Expected a JSON-serializable object."
        ))),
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

#[cfg(test)]
mod tests {
    //! eve's "does not let the label start callback callback mutate the action input"
    //! (`harness/coordination.test.ts`) is type-level: `project_tool_start_label`
    //! (`action_presentation.rs`) passes the callback only `&JsonValue`, an immutable reference to
    //! an already-cloned input, so the borrow checker forbids the callback from mutating the
    //! original at compile time; there is no runtime behavior left to test.

    use super::*;
    use std::sync::Arc;

    use adam_definitions::tool::{ToolLabel, ToolModelOutput};
    use adam_protocol::{
        AgentTurnOutcome, AgentTurnResult, BackgroundTaskReceipt, InputRequestKind,
        SubagentChildResult, SubagentDispatchFailure, TokenUsage, ToolResultActionResult,
    };
    use adam_tasks::{
        BlockingWorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
        get_blocking_workflow_tool_runs, register_workflow_tool_run,
    };
    use parking_lot::Mutex;
    use serde_json::json;

    use crate::action_presentation::create_presented_runtime_action_request_from_tool_call;
    use crate::handles::operation_id::derive_agent_operation_id;
    use crate::handles::query::is_inbox_subagent_result_from_running_handle;
    use crate::handles::store::{
        AgentAddress, AgentHandleStore, AgentIdentity, AgentOperation, AgentStartTarget,
        derive_agent_id, get_agent_handle_store,
    };
    use crate::handles::transitions::{confirm_agent_started, prepare_agent_start};
    use crate::proxy_input_requests::{ProxyInputRequest, get_proxy_input_requests};
    use crate::turn_tag_state::{TokenUsageTotals, TurnUsageState, get_session_token_usage};
    use crate::types::{CompactionConfig, SessionAgent};

    const CHILD_SESSION_ID: &str = "local-child-123456789012";
    const CHILD_CONTINUATION_TOKEN: &str = "subagent:private-token";

    fn zero_usage() -> TokenUsage {
        TokenUsage {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: None,
            input_tokens: 0,
            output_tokens: 0,
        }
    }

    fn usage(input_tokens: u64, output_tokens: u64) -> TokenUsage {
        TokenUsage {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: None,
            input_tokens,
            output_tokens,
        }
    }

    fn operation_id() -> String {
        derive_agent_operation_id("call-1", "test-session", "turn_0")
    }

    fn tool_call(tool_call_id: &str, tool_name: &str, input: JsonValue) -> StepToolCall {
        StepToolCall {
            tool_call_id: tool_call_id.to_string(),
            tool_name: tool_name.to_string(),
            input,
            raw_input: None,
            provider_executed: false,
            invalid: None,
            dynamic: false,
            provider_metadata: None,
        }
    }

    fn tool_map(definitions: Vec<HarnessToolDefinition>) -> HarnessToolMap {
        definitions
            .into_iter()
            .map(|definition| (definition.name.clone(), definition))
            .collect()
    }

    fn definition(name: &str, description: &str) -> HarnessToolDefinition {
        HarnessToolDefinition::new(name, description, JsonObject::new())
    }

    fn recording_emit() -> (HarnessEmitFn, Arc<Mutex<Vec<StreamEventBody>>>) {
        let events: Arc<Mutex<Vec<StreamEventBody>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _messages| {
            let sink = sink.clone();
            Box::pin(async move {
                sink.lock().push(event);
                Ok(())
            })
        });
        (emit, events)
    }

    fn researcher_task() -> WorkflowTaskRequest {
        WorkflowTaskRequest {
            admission: None,
            call_id: "call-1".into(),
            execute_input: Some(json!({"message": "go", "target": "researcher"})),
            input: json!({"description": "Research the topic", "message": "go"})
                .as_object()
                .cloned()
                .unwrap(),
            kind: Default::default(),
            node_id: None,
            tool_name: "researcher".into(),
            workflow_id: "workflow://subagent-tool".into(),
        }
    }

    fn create_parked_session() -> HarnessSession {
        let base = HarnessSession {
            agent: SessionAgent {
                system: String::new(),
                tools: Vec::new(),
                ..Default::default()
            },
            compaction: CompactionConfig {
                recent_window_size: 10,
                threshold: 100_000,
                ..Default::default()
            },
            continuation_token: "http:test-session".into(),
            history: vec![ModelMessage::user_text("delegate this")].into(),
            session_id: "test-session".into(),
            ..Default::default()
        };
        let own = TokenUsageTotals {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: 0.0,
            input_tokens: 1_000,
            output_tokens: 100,
            saw_cost: false,
        };
        let with_usage = set_turn_usage_state(
            &base,
            &TurnUsageState {
                turn: own,
                session: own,
                turn_id: "turn_0".into(),
                usage_window: None,
            },
        );
        set_pending_coordination_batch(
            Vec::new(),
            vec![researcher_task()],
            PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
            None,
            Vec::new(),
            &with_usage,
        )
        .expect("batch")
    }

    /// Parked session whose call-1 child is owned by a running agent handle.
    fn create_session_with_running_child() -> HarnessSession {
        let prepared = prepare_agent_start(
            &create_parked_session(),
            AgentIdentity {
                id: derive_agent_id("researcher", &operation_id()),
                name: "researcher".into(),
                node_id: "subagents/researcher".into(),
            },
            AgentOperation::Start {
                id: operation_id(),
                call_id: "call-1".into(),
                parent_turn_id: "turn_0".into(),
            },
            AgentStartTarget::Local {
                continuation_token: CHILD_CONTINUATION_TOKEN.into(),
            },
        )
        .expect("prepared");
        confirm_agent_started(
            &prepared,
            &operation_id(),
            AgentAddress::Local {
                session_id: CHILD_SESSION_ID.into(),
                continuation_token: CHILD_CONTINUATION_TOKEN.into(),
            },
        )
        .expect("confirmed")
    }

    fn child_result(outcome: AgentTurnOutcome, output: JsonValue) -> RuntimeActionResult {
        RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
            background_task: None,
            call_id: "call-1".into(),
            is_error: None,
            kind: Default::default(),
            origin: Default::default(),
            outcome,
            output,
            subagent_name: "researcher".into(),
            usage: None,
        }))
    }

    fn step_input(results: Vec<RuntimeActionResult>) -> StepInput {
        StepInput {
            runtime_action_results: Some(results),
            ..Default::default()
        }
    }

    // --- createRuntimeActionRequestFromToolCall ---

    fn load_skill_call() -> StepToolCall {
        tool_call("call-skill", "load_skill", json!({"skill": "research"}))
    }

    #[test]
    fn classifies_the_framework_load_skill_tool_as_a_skill_action() {
        let mut load_skill = definition("load_skill", "Load a skill.");
        load_skill.framework_action = Some(FrameworkAction::LoadSkill);
        let action = create_runtime_action_request_from_tool_call(
            &load_skill_call(),
            &tool_map(vec![load_skill]),
        )
        .expect("action");
        assert_eq!(
            serde_json::to_value(&action).unwrap(),
            json!({"callId": "call-skill", "input": {"skill": "research"}, "kind": "load-skill"})
        );
    }

    #[test]
    fn preserves_workflow_identity_without_changing_observable_action_data() {
        let mut deploy = definition("deploy", "Deploy.");
        deploy.workflow_id = Some("workflow//./agent/tools/deploy//execute".into());
        let action = create_runtime_action_request_from_tool_call(
            &tool_call("call-deploy", "deploy", json!({"service": "api"})),
            &tool_map(vec![deploy]),
        )
        .expect("action");

        assert_eq!(action.call_id(), "call-deploy");
        assert_eq!(
            action.input(),
            json!({"service": "api"}).as_object().unwrap()
        );
        // adam keeps the workflow marker on the wire type instead of eve's in-process symbol.
        assert!(action.is_workflow_tool_action());
    }

    #[test]
    fn uses_the_tool_authored_label_start_callback_without_exposing_it_in_event_data() {
        let mut deploy = definition("deploy", "Deploy.");
        deploy.label = Some(ToolLabel {
            start: Some(Arc::new(|input: &JsonValue| {
                format!(
                    "Deploy to {}",
                    input
                        .get("environment")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default()
                )
            })),
            delta: None,
            complete: None,
        });
        let projection = create_presented_runtime_action_request_from_tool_call(
            &tool_call(
                "call-deploy",
                "deploy",
                json!({"environment": "production", "secret": "hidden"}),
            ),
            &tool_map(vec![deploy]),
        )
        .expect("projection");

        assert_eq!(
            serde_json::to_value(&projection.action).unwrap(),
            json!({
                "callId": "call-deploy",
                "input": {"environment": "production", "secret": "hidden"},
                "kind": "tool-call",
                "toolName": "deploy",
            })
        );
        assert_eq!(
            projection.presentation_label.as_deref(),
            Some("Deploy to production")
        );
    }

    #[test]
    fn ignores_a_label_start_callback_that_fails() {
        let mut deploy = definition("deploy", "Deploy.");
        deploy.label = Some(ToolLabel {
            start: Some(Arc::new(|_input: &JsonValue| {
                panic!("presentation failed");
            })),
            delta: None,
            complete: None,
        });
        let projection = create_presented_runtime_action_request_from_tool_call(
            &tool_call("call-deploy", "deploy", json!({})),
            &tool_map(vec![deploy]),
        )
        .expect("projection");

        assert_eq!(
            serde_json::to_value(&projection.action).unwrap(),
            json!({
                "callId": "call-deploy",
                "input": {},
                "kind": "tool-call",
                "toolName": "deploy",
            })
        );
        assert_eq!(projection.presentation_label, None);
    }

    #[test]
    fn keeps_an_authored_load_skill_override_as_an_ordinary_tool_action() {
        let action = create_runtime_action_request_from_tool_call(
            &load_skill_call(),
            &HarnessToolMap::new(),
        )
        .expect("action");
        assert_eq!(
            serde_json::to_value(&action).unwrap(),
            json!({
                "callId": "call-skill",
                "input": {"skill": "research"},
                "kind": "tool-call",
                "toolName": "load_skill",
            })
        );
    }

    // --- createCoordinationRequestFromToolCall ---

    #[test]
    fn lowers_blocking_workflow_tools_to_workflow_tasks() {
        let mut researcher = definition("researcher", "Delegate research.");
        researcher.workflow_id = Some("workflow://subagent-tool".into());
        let request = create_coordination_request_from_tool_call(
            &tool_call("call-1", "researcher", json!({"message": "research this"})),
            &tool_map(vec![researcher]),
        )
        .expect("request");

        assert_eq!(
            request,
            CoordinationRequest::Task(WorkflowTaskRequest {
                admission: None,
                call_id: "call-1".into(),
                execute_input: None,
                input: json!({"message": "research this"})
                    .as_object()
                    .cloned()
                    .unwrap(),
                kind: Default::default(),
                node_id: None,
                tool_name: "researcher".into(),
                workflow_id: "workflow://subagent-tool".into(),
            })
        );
    }

    #[test]
    fn reserves_runtime_actions_for_task_controls() {
        let mut task_cancel = definition("task_cancel", "Cancel tasks.");
        task_cancel.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
        let request = create_coordination_request_from_tool_call(
            &tool_call("call-1", "task_cancel", json!({"taskIds": ["task-1"]})),
            &tool_map(vec![task_cancel]),
        )
        .expect("request");

        assert_eq!(
            request,
            CoordinationRequest::RuntimeAction(ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call-1".into(),
                input: json!({"taskIds": ["task-1"]}).as_object().cloned().unwrap(),
                kind: Default::default(),
                tool_name: "task_cancel".into(),
            })
        );
    }

    // --- coordination batch identity ---

    #[test]
    fn rejects_duplicate_call_ids_before_persisting_the_batch() {
        let task = WorkflowTaskRequest {
            admission: None,
            call_id: "duplicate-call".into(),
            execute_input: Some(json!({"message": "go", "target": "researcher"})),
            input: json!({"message": "go"}).as_object().cloned().unwrap(),
            kind: Default::default(),
            node_id: None,
            tool_name: "researcher".into(),
            workflow_id: "workflow://subagent-tool".into(),
        };
        let other = WorkflowTaskRequest {
            admission: None,
            tool_name: "other".into(),
            ..task.clone()
        };
        let error = set_pending_coordination_batch(
            Vec::new(),
            vec![task, other],
            PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
            None,
            Vec::new(),
            &create_parked_session(),
        )
        .expect_err("duplicate call ids are rejected");
        assert!(
            error
                .to_string()
                .contains("duplicate callId \"duplicate-call\""),
            "unexpected message: {error}"
        );
    }

    // --- resolvePendingCoordination ---

    #[tokio::test]
    async fn does_not_emit_subagent_completion_for_a_working_task_receipt() {
        let (emit, events) = recording_emit();
        let task_id = "task_0123456789abcdef";
        let result =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: Some(BackgroundTaskReceipt {
                    status: Default::default(),
                    task_id: task_id.into(),
                }),
                call_id: "call-1".into(),
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Succeeded {
                        output: json!("delegated"),
                    },
                    usage_delta: zero_usage(),
                },
                output: json!({
                    "agentId": derive_agent_id("researcher", &operation_id()),
                    "status": "working",
                    "taskId": task_id,
                }),
                subagent_name: "researcher".into(),
                usage: None,
            }));

        let resolved = resolve_pending_coordination(
            Some(&emit),
            &create_parked_session(),
            Some(&step_input(vec![result])),
            None,
        )
        .await
        .expect("resolved");

        let events = events.lock();
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, StreamEventBody::SubagentCompleted(_)))
        );
        assert!(
            events
                .iter()
                .any(|event| matches!(event, StreamEventBody::ActionResult(_)))
        );
        assert_eq!(
            get_agent_handle_store(resolved.session.state.as_ref()).expect("store"),
            None
        );
    }

    #[tokio::test]
    async fn settles_the_running_handle_terminally_and_deletes_it_with_the_batch() {
        let resolved = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![child_result(
                AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: zero_usage(),
                },
                json!("done"),
            )])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_pending_coordination_batch(resolved.session.state.as_ref()),
            None
        );
        assert_eq!(
            get_agent_handle_store(resolved.session.state.as_ref()).expect("store"),
            Some(AgentHandleStore::default())
        );
    }

    #[tokio::test]
    async fn settles_a_failed_child_result_terminally_as_well() {
        let result =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-1".into(),
                is_error: Some(true),
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Failed {
                        error: json!({"code": "SESSION_FAILED", "message": "child failed"}),
                    },
                    usage_delta: zero_usage(),
                },
                output: json!({"code": "SESSION_FAILED", "message": "child failed"}),
                subagent_name: "researcher".into(),
                usage: None,
            }));
        let resolved = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![result])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_agent_handle_store(resolved.session.state.as_ref()).expect("store"),
            Some(AgentHandleStore::default())
        );
    }

    #[tokio::test]
    async fn does_not_report_a_cancelled_child_outcome_as_successful_completion() {
        let (emit, events) = recording_emit();
        resolve_pending_coordination(
            Some(&emit),
            &create_session_with_running_child(),
            Some(&step_input(vec![child_result(
                AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Cancelled,
                    usage_delta: zero_usage(),
                },
                json!("cancelled"),
            )])),
            None,
        )
        .await
        .expect("resolved");

        assert!(
            !events
                .lock()
                .iter()
                .any(|event| matches!(event, StreamEventBody::SubagentCompleted(_)))
        );
    }

    #[tokio::test]
    async fn clears_the_childs_proxy_input_entries_before_settling_its_handle() {
        let session = crate::proxy_input_requests::upsert_proxy_input_requests(
            &create_session_with_running_child(),
            &[(
                "request-1".to_string(),
                ProxyInputRequest {
                    input_source: None,
                    remote_interaction: None,
                    request_owner: None,
                    answer_hook: None,
                    batch: None,
                    child_continuation_token: CHILD_CONTINUATION_TOKEN.into(),
                    child_session_inbox: None,
                    child_request_id: None,
                    child_response_url: None,
                    kind: InputRequestKind::Question,
                    question: None,
                    task_id: None,
                },
            )],
            CHILD_CONTINUATION_TOKEN,
        );

        let resolved = resolve_pending_coordination(
            None,
            &session,
            Some(&step_input(vec![child_result(
                AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: zero_usage(),
                },
                json!("done"),
            )])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_proxy_input_requests(resolved.session.state.as_ref()).len(),
            0
        );
    }

    #[tokio::test]
    async fn forgets_a_finished_workflow_tool_run_and_withdraws_only_its_unanswered_requests() {
        let parked = set_pending_coordination_batch(
            Vec::new(),
            vec![WorkflowTaskRequest {
                admission: None,
                call_id: "call-1".into(),
                execute_input: None,
                input: json!({"service": "api"}).as_object().cloned().unwrap(),
                kind: Default::default(),
                node_id: None,
                tool_name: "deploy".into(),
                workflow_id: "workflow//./agent/tools/deploy//execute".into(),
            }],
            PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
            None,
            Vec::new(),
            &create_parked_session(),
        )
        .expect("batch");
        let with_run = parked.with_state(
            register_workflow_tool_run(
                parked.state.as_ref(),
                BlockingWorkflowToolRun {
                    call_id: "call-1".into(),
                    tool_name: "deploy".into(),
                    origin: WorkflowToolRunOrigin {
                        extra: Default::default(),
                        turn_id: "turn_0".into(),
                        step_index: 0,
                    },
                    address: WorkflowToolRunAddress {
                        extra: Default::default(),
                        run_id: "run-1".into(),
                        hook_token: "eve:workflow-tool-run:op-1".into(),
                    },
                    extra: Default::default(),
                }
                .into(),
            )
            .expect("registered"),
        );
        let answer_token = "eve:workflow-tool-run-answer:run-1:0";
        let with_answer = crate::proxy_input_requests::upsert_proxy_input_requests(
            &with_run,
            &[(
                answer_token.to_string(),
                ProxyInputRequest {
                    input_source: None,
                    remote_interaction: None,
                    request_owner: None,
                    answer_hook: Some(crate::proxy_input_requests::AnswerHookRoute {
                        run_id: "run-1".into(),
                        question: None,
                    }),
                    batch: None,
                    child_continuation_token: answer_token.into(),
                    child_session_inbox: None,
                    child_request_id: None,
                    child_response_url: None,
                    kind: InputRequestKind::Question,
                    question: None,
                    task_id: None,
                },
            )],
            answer_token,
        );
        let session = crate::proxy_input_requests::upsert_proxy_input_requests(
            &with_answer,
            &[(
                "other-request".to_string(),
                ProxyInputRequest {
                    input_source: None,
                    remote_interaction: None,
                    request_owner: None,
                    answer_hook: None,
                    batch: None,
                    child_continuation_token: CHILD_CONTINUATION_TOKEN.into(),
                    child_session_inbox: None,
                    child_request_id: None,
                    child_response_url: None,
                    kind: InputRequestKind::Question,
                    question: None,
                    task_id: None,
                },
            )],
            CHILD_CONTINUATION_TOKEN,
        );

        let resolved = resolve_pending_coordination(
            None,
            &session,
            Some(&step_input(vec![RuntimeActionResult::ToolResult(
                ToolResultActionResult {
                    parent_call_id: None,
                    call_id: "call-1".into(),
                    is_error: None,
                    kind: Default::default(),
                    output: json!({"deployed": true}),
                    tool_name: "deploy".into(),
                },
            )])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_blocking_workflow_tool_runs(resolved.session.state.as_ref(), None).expect("runs"),
            Vec::new()
        );
        assert_eq!(
            get_proxy_input_requests(resolved.session.state.as_ref())
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["other-request".to_string()]
        );
    }

    #[tokio::test]
    async fn projects_a_workflow_tools_result_through_its_to_model_output() {
        let parked = set_pending_coordination_batch(
            Vec::new(),
            vec![WorkflowTaskRequest {
                admission: None,
                call_id: "call-1".into(),
                execute_input: None,
                input: json!({"service": "api"}).as_object().cloned().unwrap(),
                kind: Default::default(),
                node_id: None,
                tool_name: "deploy".into(),
                workflow_id: "workflow//./agent/tools/deploy//execute".into(),
            }],
            PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
            None,
            Vec::new(),
            &create_parked_session(),
        )
        .expect("batch");
        let mut deploy = definition("deploy", "Deploy.");
        deploy.to_model_output = Some(Arc::new(|output: JsonValue| {
            Box::pin(async move {
                let url = output
                    .get("url")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                Ok(
                    serde_json::to_value(ToolModelOutput::text(format!("deployed to {url}")))
                        .expect("serializes"),
                )
            })
        }));

        let resolved = resolve_pending_coordination(
            None,
            &parked,
            Some(&step_input(vec![RuntimeActionResult::ToolResult(
                ToolResultActionResult {
                    parent_call_id: None,
                    call_id: "call-1".into(),
                    is_error: None,
                    kind: Default::default(),
                    output: json!({"deployed": true, "url": "https://api.example"}),
                    tool_name: "deploy".into(),
                },
            )])),
            Some(&tool_map(vec![deploy])),
        )
        .await
        .expect("resolved");

        let tool_message = resolved.messages.last().expect("a message");
        assert_eq!(tool_message.role(), "tool");
        let ModelMessage::Tool { content, .. } = tool_message else {
            panic!("expected a tool message");
        };
        let rendered = serde_json::to_string(content).expect("serializes");
        assert!(rendered.contains("deployed to https://api.example"));
        assert!(!rendered.contains("\"deployed\":true"));
    }

    #[tokio::test]
    async fn accepts_a_dispatch_origin_failure_result_by_call_id() {
        let result = RuntimeActionResult::SubagentResult(SubagentResult::Dispatch(
            SubagentDispatchFailure {
                call_id: "call-1".into(),
                is_error: Default::default(),
                kind: Default::default(),
                origin: Default::default(),
                output: json!({"code": "SUBAGENT_START_FAILED", "message": "boom"}),
                subagent_name: "researcher".into(),
            },
        ));
        let resolved = resolve_pending_coordination(
            None,
            &create_parked_session(),
            Some(&step_input(vec![result])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_pending_coordination_batch(resolved.session.state.as_ref()),
            None
        );
    }

    #[tokio::test]
    async fn draws_completed_child_usage_down_against_the_parents_session_totals() {
        let result =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-1".into(),
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: TokenUsage {
                        cache_read_tokens: 10,
                        cache_write_tokens: 5,
                        cost_usd: None,
                        input_tokens: 4_000,
                        output_tokens: 400,
                    },
                },
                output: json!("done"),
                subagent_name: "researcher".into(),
                usage: Some(TokenUsage {
                    cache_read_tokens: 10,
                    cache_write_tokens: 5,
                    cost_usd: None,
                    input_tokens: 4_000,
                    output_tokens: 400,
                }),
            }));
        let resolved = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![result])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        let totals = get_session_token_usage(&resolved.session);
        assert_eq!(totals.input_tokens, 5_000);
        assert_eq!(totals.output_tokens, 500);
    }

    /// Replaces the handle store with a `running` continue operation over the parked handle.
    fn continue_parked_handle(
        session: &HarnessSession,
        call_id: &str,
        turn_id: &str,
    ) -> HarnessSession {
        let store = get_agent_handle_store(session.state.as_ref())
            .expect("store")
            .expect("a store");
        let AgentHandle::Parked {
            identity,
            address,
            last_status,
        } = store.handles.first().expect("a handle").clone()
        else {
            panic!("expected a parked handle");
        };
        crate::handles::store::write_handles(
            session,
            vec![AgentHandle::Running {
                address,
                identity,
                operation: AgentOperation::Continue {
                    id: derive_agent_operation_id(call_id, "test-session", turn_id),
                    call_id: call_id.into(),
                    parent_turn_id: turn_id.into(),
                    previous_status: last_status,
                },
            }],
        )
        .expect("written")
    }

    fn continue_batch(session: &HarnessSession, agent_id: &str) -> HarnessSession {
        set_pending_coordination_batch(
            Vec::new(),
            vec![WorkflowTaskRequest {
                admission: None,
                call_id: "call-2".into(),
                execute_input: Some(
                    json!({"agentId": agent_id, "message": "continue", "target": "researcher"}),
                ),
                input: json!({"agentId": agent_id, "message": "continue"})
                    .as_object()
                    .cloned()
                    .unwrap(),
                kind: Default::default(),
                node_id: None,
                tool_name: "researcher".into(),
                workflow_id: "workflow://subagent-tool".into(),
            }],
            PendingCoordinationEventMetadata {
                sequence: 1,
                step_index: 0,
                turn_id: "turn_1".into(),
            },
            None,
            Vec::new(),
            session,
        )
        .expect("batch")
    }

    #[tokio::test]
    async fn keeps_a_parked_handle_resumable_even_for_a_failed_turn_and_deletes_a_terminal_one() {
        let agent_id = derive_agent_id("researcher", &operation_id());
        let failed_parked =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-1".into(),
                is_error: Some(true),
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Failed {
                        error: json!({
                            "code": "SUBAGENT_EXECUTION_FAILED",
                            "message": "schema not fulfilled",
                        }),
                    },
                    usage_delta: zero_usage(),
                },
                output: json!({
                    "code": "SUBAGENT_EXECUTION_FAILED",
                    "message": "schema not fulfilled",
                }),
                subagent_name: "researcher".into(),
                usage: None,
            }));
        let parked_resolve = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![failed_parked])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(parked_resolve.outcome, CoordinationOutcome::Resolved);
        let handles = get_agent_handle_store(parked_resolve.session.state.as_ref())
            .expect("store")
            .expect("a store")
            .handles;
        assert_eq!(handles.len(), 1);
        assert_eq!(handles[0].phase(), "parked");

        // The parked handle stays resumable through the owner-scoped store.
        let continued = continue_parked_handle(&parked_resolve.session, "call-2", "turn_1");
        let second_batch = continue_batch(&continued, &agent_id);

        // A terminal failure on the follow-up turn deletes the handle.
        let terminal =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-2".into(),
                is_error: Some(true),
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Failed {
                        error: json!({
                            "code": "SUBAGENT_EXECUTION_FAILED",
                            "message": "child crashed",
                        }),
                    },
                    usage_delta: zero_usage(),
                },
                output: json!({
                    "code": "SUBAGENT_EXECUTION_FAILED",
                    "message": "child crashed",
                }),
                subagent_name: "researcher".into(),
                usage: None,
            }));
        let terminal_resolve = resolve_pending_coordination(
            None,
            &second_batch,
            Some(&step_input(vec![terminal])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(terminal_resolve.outcome, CoordinationOutcome::Resolved);
        assert_eq!(
            get_agent_handle_store(terminal_resolve.session.state.as_ref()).expect("store"),
            Some(AgentHandleStore::default())
        );
    }

    #[tokio::test]
    async fn folds_each_turns_usage_delta_once_so_a_two_turn_child_never_double_counts() {
        // Turn 1: the child spent 4000/400 and parked.
        let agent_id = derive_agent_id("researcher", &operation_id());
        let first =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-1".into(),
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Succeeded {
                        output: json!("first answer"),
                    },
                    usage_delta: usage(4_000, 400),
                },
                output: json!("first answer"),
                subagent_name: "researcher".into(),
                // Cumulative child-session totals: folding these instead of the delta would
                // double-count turn 1 on the next settlement.
                usage: Some(usage(4_000, 400)),
            }));
        let first_resolve = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![first])),
            None,
        )
        .await
        .expect("resolved");
        let totals = get_session_token_usage(&first_resolve.session);
        assert_eq!(totals.input_tokens, 5_000);
        assert_eq!(totals.output_tokens, 500);

        // Turn 2: the child spent another 1000/100 (cumulative 5000/500).
        let continued = continue_parked_handle(&first_resolve.session, "call-2", "turn_1");
        let second_batch = continue_batch(&continued, &agent_id);
        let second =
            RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                background_task: None,
                call_id: "call-2".into(),
                is_error: None,
                kind: Default::default(),
                origin: Default::default(),
                outcome: AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Succeeded {
                        output: json!("second answer"),
                    },
                    usage_delta: usage(1_000, 100),
                },
                output: json!("second answer"),
                subagent_name: "researcher".into(),
                usage: Some(usage(5_000, 500)),
            }));
        let second_resolve = resolve_pending_coordination(
            None,
            &second_batch,
            Some(&step_input(vec![second])),
            None,
        )
        .await
        .expect("resolved");

        // Own 1000/100 + turn deltas (4000+1000)/(400+100) — never the child's cumulative
        // 5000/500 twice.
        let totals = get_session_token_usage(&second_resolve.session);
        assert_eq!(totals.input_tokens, 6_000);
        assert_eq!(totals.output_tokens, 600);
    }

    #[tokio::test]
    async fn leaves_the_parents_totals_untouched_when_the_child_reports_a_zero_usage_delta() {
        let resolved = resolve_pending_coordination(
            None,
            &create_session_with_running_child(),
            Some(&step_input(vec![child_result(
                AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: zero_usage(),
                },
                json!("done"),
            )])),
            None,
        )
        .await
        .expect("resolved");

        assert_eq!(resolved.outcome, CoordinationOutcome::Resolved);
        let totals = get_session_token_usage(&resolved.session);
        assert_eq!(totals.input_tokens, 1_000);
        assert_eq!(totals.output_tokens, 100);
    }

    // --- result-to-handle binding ---

    fn bound_child() -> SubagentChildResult {
        SubagentChildResult {
            background_task: None,
            call_id: "call-1".into(),
            is_error: None,
            kind: Default::default(),
            origin: Default::default(),
            outcome: AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Succeeded {
                    output: json!("done"),
                },
                usage_delta: zero_usage(),
            },
            output: json!("done"),
            subagent_name: "researcher".into(),
            usage: None,
        }
    }

    #[test]
    fn accepts_only_results_a_running_handle_binds_by_call_id() {
        // Possession of the callback token authorizes settlement; binding is by callId alone. A
        // callId with no running handle finds nothing and cannot overwrite the dispatch-produced
        // error result.
        let session = create_session_with_running_child();
        let state = session.state.as_ref();

        assert!(is_result_bound_to_running_handle(
            state,
            &RuntimeActionResult::SubagentResult(SubagentResult::Child(bound_child()))
        ));
        assert!(!is_result_bound_to_running_handle(
            state,
            &RuntimeActionResult::SubagentResult(SubagentResult::Child(SubagentChildResult {
                call_id: "call-other".into(),
                ..bound_child()
            }))
        ));
        assert!(is_inbox_subagent_result_from_running_handle(
            state,
            &bound_child()
        ));
        assert!(!is_inbox_subagent_result_from_running_handle(
            state,
            &SubagentChildResult {
                call_id: "call-other".into(),
                ..bound_child()
            }
        ));
        assert!(is_result_bound_to_running_handle(
            state,
            &RuntimeActionResult::ToolResult(ToolResultActionResult {
                parent_call_id: None,
                call_id: "call-1".into(),
                is_error: None,
                kind: Default::default(),
                output: json!(""),
                tool_name: "x".into(),
            })
        ));
        assert!(!is_inbox_subagent_result_from_running_handle(
            state,
            &SubagentChildResult {
                call_id: "call-unknown".into(),
                ..bound_child()
            }
        ));
    }

    #[test]
    fn trusts_dispatch_origin_results_on_the_parent_step_path() {
        // The subagent-only inbox type cannot represent dispatch failures. These
        // parent-synthesized results enter through the trusted step-result path.
        let session = create_session_with_running_child();
        let dispatch_failure = RuntimeActionResult::SubagentResult(SubagentResult::Dispatch(
            SubagentDispatchFailure {
                call_id: "call-1".into(),
                is_error: Default::default(),
                kind: Default::default(),
                origin: Default::default(),
                output: json!({"code": "SUBAGENT_START_FAILED", "message": "boom"}),
                subagent_name: "researcher".into(),
            },
        ));

        assert!(is_result_bound_to_running_handle(
            session.state.as_ref(),
            &dispatch_failure
        ));
    }

    // --- resolveToolCallInputObject ---

    fn resolve_input(value: JsonValue) -> HarnessResult<JsonObject> {
        resolve_tool_call_input_object(&value, "call-1", "web_search")
    }

    #[test]
    fn passes_plain_objects_through() {
        assert_eq!(
            resolve_input(json!({"query": "eve"})).expect("object"),
            json!({"query": "eve"}).as_object().cloned().unwrap()
        );
    }

    #[test]
    fn treats_undefined_null_and_empty_string_inputs_as_empty_arguments() {
        assert_eq!(
            resolve_input(JsonValue::Null).expect("object"),
            JsonObject::new()
        );
        assert_eq!(resolve_input(json!("")).expect("object"), JsonObject::new());
        assert_eq!(
            resolve_input(json!("  ")).expect("object"),
            JsonObject::new()
        );
    }

    #[test]
    fn parses_raw_json_string_inputs_from_provider_executed_tool_calls() {
        assert_eq!(
            resolve_input(json!("{\"query\":\"eve\"}")).expect("object"),
            json!({"query": "eve"}).as_object().cloned().unwrap()
        );
    }

    #[test]
    fn rejects_strings_that_are_not_json_objects_naming_the_tool_and_call() {
        let error = resolve_input(json!("\"query\"")).expect_err("not an object");
        let message = error.to_string();
        assert!(message.contains("web_search"), "{message}");
        assert!(message.contains("call-1"), "{message}");
        assert!(
            message.contains("Expected a JSON-serializable object"),
            "{message}"
        );

        let error = resolve_input(json!("not json")).expect_err("malformed JSON");
        let message = error.to_string();
        assert!(message.contains("web_search"), "{message}");
        assert!(message.contains("call-1"), "{message}");
        assert!(
            !message.contains("Expected a JSON-serializable object."),
            "{message}"
        );
    }

    #[test]
    fn rejects_non_object_json_values() {
        for value in [json!(42), json!(["a"])] {
            let message = resolve_input(value).expect_err("not an object").to_string();
            assert!(
                message.contains("Expected a JSON-serializable object"),
                "{message}"
            );
        }
    }
}
