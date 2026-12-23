//! Blocking call facts follow native cleared dispatch and exact owner-recorded outcomes.
use super::call_publication::{CallRow, approved, clearance, fact, rows, settled};
use super::task_publication::task_owner;
use super::{DeliveryState, SourceDetail, invalid, publish_with_detail};
use crate::error::{SessionError, SessionResult};
use crate::session::delivery_state::SourceBinding;
use crate::session::state_cursor::SessionStateCursor;
use crate::tools::workflow::types::WorkflowToolRunInput;
use adam_harness::native_call_publication::NativeCallOutcome;
use adam_protocol::{
    JsonValue, RuntimeActionRequest, WorkflowTaskRequest, WorkflowToolRunOutcome,
    WorkflowToolRunOutcomeMessage,
};
use adam_tasks::workflow_tool_runs::{BlockingWorkflowToolRun, WorkflowToolRun};
use adam_workflow::store::{PublicationRecord, SessionCompletedSource, SessionTerminalDelta};
use adam_workflow::{StepCtx, StepStatus};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) fn boundary(error: SessionError) -> SessionError {
    if error.is_execution_ownership_lost() || error.is_boundary_hook() {
        return error;
    }
    adam_harness::HarnessError::boundary_hook(adam_harness::HarnessError::from_box(Box::new(error)))
        .into()
}

fn completed(state: &DeliveryState, id: &str) -> SessionResult<SessionCompletedSource> {
    let step = state
        .steps
        .iter()
        .find(|s| s.step_id == id && s.status == StepStatus::Completed)
        .ok_or_else(|| invalid())?;
    Ok(SessionCompletedSource {
        proof: None,
        step_id: step.step_id.clone(),
        input: step.input.clone(),
        output: step.output.clone().unwrap_or(JsonValue::Null),
    })
}
/// The requester a dispatched blocking call carries, read as the dispatcher read it: an approved
/// call's recorded requester, else the caller in the requesting turn step's resulting context.
/// The step's input context predates the step adopting a later turn's sender, so it cannot stand
/// in for the caller of a call that step made.
fn dispatched_requester(
    source: &SessionCompletedSource,
    snapshot: &crate::durable_session_store::DurableSessionState,
    call_id: &str,
) -> SessionResult<Option<adam_protocol::SessionAuthContext>> {
    if let Some(requester) =
        super::super::turn_step_codec::recorded_requester(&source.output, call_id)?
    {
        return Ok(requester);
    }
    if let Some(requester) = adam_harness::approval_tool_bindings::approved_call_requester(
        snapshot.session_state(),
        &snapshot.session().history,
        call_id,
    )
    .map_err(|error| SessionError::message(error.to_string()))?
    {
        return Ok(requester);
    }
    Ok(source.output["serializedContext"]
        .get(adam_context::keys::AUTH_KEY.name())
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok()))
}
fn verify_start(
    state: &DeliveryState,
    row: &CallRow,
    source: &SessionCompletedSource,
    input: &WorkflowToolRunInput,
) -> SessionResult<()> {
    let owner = row.clearance_owner.as_ref().ok_or_else(|| invalid())?;
    let step = state
        .steps
        .iter()
        .find(|s| s.step_id == source.step_id)
        .ok_or_else(|| invalid())?;
    let snapshot = super::super::turn_step_codec::result_metadata(&source.output)?
        .fields
        .session_state;
    let batch =
        adam_harness::coordination::get_pending_coordination_batch(snapshot.session_state())
            .ok_or_else(|| invalid())?;
    let task = batch
        .tasks
        .iter()
        .find(|t| t.call_id == row.request.call_id())
        .ok_or_else(|| invalid())?;
    let metadata = row.blocking.as_ref().ok_or_else(|| invalid())?;
    let RuntimeActionRequest::ToolCall {
        input: arguments,
        tool_name,
        parent_call_id: None,
        ..
    } = &row.request
    else {
        return Err(invalid());
    };
    if row.started
        || row.outcome.is_some()
        || row.background.is_some()
        || row.task_id.is_some()
        || row.cleared.is_none()
        || owner.run_id != state.terminal.session_run_id
        || owner.step_id != source.step_id
        || step.step_name != "turnStep"
        || step.status != StepStatus::Completed
        || step.attempt != owner.attempt
        || task.node_id.is_some()
        || metadata.node_id.is_some()
        || task.workflow_id != metadata.workflow_id
        || !task.has_valid_admission()
        || task.tool_name != *tool_name
        || task.input != *arguments
        || input.workflow_id != task.workflow_id
        || input.input != task.input
        || input.execute_input != task.execute_input
        || input.call_id != task.call_id
        || input.tool_name != task.tool_name
        || input.session.auth.current != dispatched_requester(source, &snapshot, &task.call_id)?
        || input.session.id != state.terminal.session_run_id
        || input.session.turn.id != row.native_turn
        || input.session.turn.sequence != batch.event.sequence
        || input.step_index != batch.event.step_index
        || (!batch.event.turn_id.is_empty() && batch.event.turn_id != row.native_turn)
        || input.execution != adam_protocol::WorkflowToolExecution::Blocking
        || input.task_id.is_some()
        || input.initial_view.is_some()
        || input.owner.inbox
            != adam_protocol::inbox::session_inbox_hook_token(
                &adam_protocol::inbox::session_command_hook_token(&state.terminal.session_run_id),
            )
    {
        return Err(invalid());
    }
    Ok(())
}
fn start_facts(
    state: &DeliveryState,
    row: &CallRow,
    before: usize,
) -> SessionResult<Vec<JsonValue>> {
    let (kind, decision) = row.cleared.as_ref().ok_or_else(|| invalid())?;
    let proof = clearance(state, row, *kind, decision.as_deref(), before)?;
    let mut facts = Vec::new();
    let mut data = json!({"callId":row.request.call_id()});
    if let Some(proof) = proof {
        if let Some(id) = proof["interactionId"].as_str()
            && !super::call_publication::approval_was_settled(state, id, before)?
        {
            facts.push(approved(row, id)?);
        }
        data["clearedBy"] = proof;
    }
    facts.push(fact("call.started", row, data)?);
    Ok(facts)
}
pub(crate) fn terminal_summary(
    message: &WorkflowToolRunOutcomeMessage,
) -> SessionResult<JsonValue> {
    let outcome = match message.result {
        WorkflowToolRunOutcome::Completed { .. } => "completed",
        WorkflowToolRunOutcome::Failed { .. } => "failed",
        WorkflowToolRunOutcome::Cancelled { .. } => "interrupted",
    };
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(message)?));
    Ok(
        json!({"callId":message.from.call_id,"runId":message.from.run_id,"turnId":message.from.turn_id,"toolName":message.from.tool_name,"outcome":outcome,"digest":digest}),
    )
}
fn outcome(summary: &JsonValue) -> SessionResult<NativeCallOutcome> {
    match summary["outcome"].as_str() {
        Some("completed") => Ok(NativeCallOutcome::Completed),
        Some("failed") => Ok(NativeCallOutcome::Failed),
        Some("interrupted") => Ok(NativeCallOutcome::Interrupted),
        _ => Err(invalid()),
    }
}
pub(super) fn fold(
    state: &DeliveryState,
    binding: &SourceBinding,
    record: &PublicationRecord,
    facts: &[JsonValue],
    calls: &mut BTreeMap<String, CallRow>,
) -> SessionResult<()> {
    match &binding.detail {
        SourceDetail::WorkflowStarted { call_id, input } => {
            task_owner(state, binding, record, "publishNativeWorkflowCallStarted")?;
            let row = calls.get_mut(call_id).ok_or_else(|| invalid())?;
            let [source] = binding.completed.as_slice() else {
                return Err(invalid());
            };
            verify_start(state, row, source, input)?;
            let before = usize::try_from(record.receipt.receipt_index).map_err(|_| invalid())?;
            if (*binding.input()) != json!({"callId":call_id,"input":input})
                || facts != start_facts(state, row, before)?
            {
                return Err(invalid());
            }
            row.started = true;
            row.workflow_input = Some(input.clone());
        }
        SourceDetail::WorkflowEnded { call_id } => {
            task_owner(state, binding, record, "publishNativeWorkflowCallEnded")?;
            let row = calls.get_mut(call_id).ok_or_else(|| invalid())?;
            let [verified, start] = binding.completed.as_slice() else {
                return Err(invalid());
            };
            let step = state
                .steps
                .iter()
                .find(|s| s.step_id == verified.step_id)
                .ok_or_else(|| invalid())?;
            let summary = &verified.output["summary"];
            let input = row.workflow_input.as_ref().ok_or_else(|| invalid())?;
            if step.step_name != "verifyNativeWorkflowTerminal"
                || (*binding.input()) != json!({"callId":call_id,"source":verified,"start":start})
                || summary["callId"] != *call_id
                || summary["turnId"] != row.native_turn
                || summary["toolName"] != input.tool_name
                || summary["runId"] != start.output
                || start.input != serde_json::to_value(input)?
                || verified.output["childSource"]["input"] != *summary
                || verified.output["childSource"]["output"] != *summary
                || state
                    .steps
                    .iter()
                    .find(|s| s.step_id == start.step_id)
                    .is_none_or(|s| s.step_name != "startWorkflowToolRun")
                || row.outcome.is_some()
                || facts != [settled(row, outcome(summary)?)?]
            {
                return Err(invalid());
            }
            row.outcome = Some(outcome(summary)?);
        }
        _ => return Err(invalid()),
    }
    Ok(())
}
pub(crate) async fn publish_started(
    cursor: &SessionStateCursor,
    task: &WorkflowTaskRequest,
    input: &WorkflowToolRunInput,
) -> SessionResult<bool> {
    if !super::enabled(cursor.serialized_context()) {
        return Ok(false);
    }
    let payload = json!({"callId":task.call_id,"input":input});
    let value = cursor
        .workflow_ctx()
        .step(
            "publishNativeWorkflowCallStarted",
            payload,
            |step, payload| async move {
                let result = async {
                    let input: WorkflowToolRunInput =
                        serde_json::from_value(payload["input"].clone())?;
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let calls = rows(&state)?;
                    let Some(row) = calls.get(&input.call_id).filter(|r| r.blocking.is_some())
                    else {
                        return Ok(false);
                    };
                    if row.started {
                        return if row.outcome.is_none()
                            && row.workflow_input.as_deref() == Some(&input)
                        {
                            Ok(true)
                        } else {
                            Err(invalid())
                        };
                    }
                    let source = completed(
                        &state,
                        &row.clearance_owner
                            .as_ref()
                            .ok_or_else(|| invalid())?
                            .step_id,
                    )?;
                    verify_start(&state, row, &source, &input)?;
                    let facts = start_facts(&state, row, state.next_receipt())?;
                    let mut delta = SessionTerminalDelta::default();
                    for fact in &facts {
                        if fact["type"] == "interaction.settled" {
                            let interaction = state
                                .terminal
                                .interactions
                                .iter()
                                .find(|i| {
                                    fact["data"]["interactionId"] == i.interaction_id && !i.settled
                                })
                                .ok_or_else(|| invalid())?;
                            delta.interactions.push(
                                adam_workflow::store::SessionTerminalInteraction {
                                    settled: true,
                                    ..interaction.clone()
                                },
                            );
                        }
                    }
                    publish_with_detail(
                        &step,
                        &payload,
                        0,
                        delta,
                        facts,
                        vec![source],
                        SourceDetail::WorkflowStarted {
                            call_id: input.call_id.clone(),
                            input: Box::new(input),
                        },
                        Vec::new(),
                    )
                    .await?
                    .ok_or_else(|| invalid())?;
                    Ok(true)
                }
                .await;
                result.map(JsonValue::Bool).map_err(super::step_error)
            },
        )
        .await?;
    value.as_bool().ok_or_else(|| invalid())
}
fn encoded_entry(entry: &BlockingWorkflowToolRun) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(WorkflowToolRun::Blocking(
        entry.clone(),
    ))?)
}
fn decoded_entry(input: &JsonValue) -> SessionResult<BlockingWorkflowToolRun> {
    match serde_json::from_value(input.clone())? {
        WorkflowToolRun::Blocking(entry) => Ok(entry),
        _ => Err(invalid()),
    }
}
async fn read_terminal(
    step: &StepCtx,
    state: &DeliveryState,
    row: &CallRow,
    entry: &BlockingWorkflowToolRun,
    summary: &JsonValue,
) -> SessionResult<JsonValue> {
    let expected = row.workflow_input.as_ref().ok_or_else(|| invalid())?;
    let store = step.engine.store();
    let run = store.get_run(&entry.address.run_id).await?;
    if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || run.input != serde_json::to_value(expected)?
        || entry.call_id != row.request.call_id()
        || entry.origin.turn_id != row.native_turn
        || entry.address.hook_token != expected.hook_token
        || summary["runId"] != entry.address.run_id
        || summary["turnId"] != row.native_turn
        || summary["toolName"] != expected.tool_name
    {
        return Ok(json!({"unverified":true}));
    }
    let starts: Vec<_> = state
        .steps
        .iter()
        .filter(|s| {
            s.step_name == "startWorkflowToolRun"
                && s.status == StepStatus::Completed
                && s.output.as_ref() == Some(&json!(entry.address.run_id))
                && s.input == run.input
        })
        .collect();
    let [start] = starts.as_slice() else {
        return Err(invalid());
    };
    let start = completed(state, &start.step_id)?;
    let steps = store.list_steps(&entry.address.run_id).await?;
    let markers: Vec<_> = steps
        .iter()
        .filter(|s| {
            s.step_name == "recordNativeWorkflowTerminal"
                && s.status == StepStatus::Completed
                && s.input == *summary
                && s.output.as_ref() == Some(summary)
        })
        .collect();
    if markers.is_empty() {
        return Ok(json!({"unverified":true}));
    }
    let [marker] = markers.as_slice() else {
        return Err(invalid());
    };
    let source = SessionCompletedSource {
        proof: None,
        step_id: marker.step_id.clone(),
        input: marker.input.clone(),
        output: marker.output.clone().ok_or_else(|| invalid())?,
    };
    let mut events = Vec::new();
    let mut after = 0;
    while after < run.event_count {
        let mut page = store.list_events(&entry.address.run_id, after, 256).await?;
        page.retain(|e| e.slot <= run.event_count);
        if page.is_empty() {
            break;
        }
        after = page.last().ok_or_else(|| invalid())?.slot;
        events.extend(page);
    }
    crate::session::delivery_state::verify_completed(
        &entry.address.run_id,
        &source,
        &steps,
        &events,
    )?;
    Ok(json!({"summary":summary,"childSource":source,"start":start}))
}
pub(crate) async fn publish_ended(
    cursor: &SessionStateCursor,
    entry: &BlockingWorkflowToolRun,
    message: &WorkflowToolRunOutcomeMessage,
) -> SessionResult<bool> {
    if !super::enabled(cursor.serialized_context()) {
        return Ok(true);
    }
    let summary = terminal_summary(message)?;
    let payload = json!({"entry":encoded_entry(entry)?,"summary":summary});
    let pending = cursor.workflow_ctx().step(
        "verifyNativeWorkflowTerminal",
        payload.clone(),
        |step, payload| async move {
            let result = async {
                let entry = decoded_entry(&payload["entry"])?;
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await?
                    .ok_or_else(|| invalid())?;
                let calls = rows(&state)?;
                let Some(row) = calls.get(&entry.call_id).filter(|r| r.blocking.is_some()) else {
                    return Ok(JsonValue::Null);
                };
                read_terminal(&step, &state, row, &entry, &payload["summary"]).await
            }
            .await;
            result.map_err(super::step_error)
        },
    );
    let step_id = pending.step_id().to_owned();
    let output = pending.await?;
    if output.is_null() {
        return Ok(true);
    }
    if output["unverified"] == true {
        return Ok(false);
    }
    let start: SessionCompletedSource = serde_json::from_value(output["start"].clone())?;
    let source = SessionCompletedSource {
        proof: None,
        step_id,
        input: payload,
        output,
    };
    let payload = json!({"callId":entry.call_id,"source":source,"start":start});
    cursor
        .workflow_ctx()
        .step(
            "publishNativeWorkflowCallEnded",
            payload,
            |step, payload| async move {
                let result = async {
                    let source: SessionCompletedSource =
                        serde_json::from_value(payload["source"].clone())?;
                    let start: SessionCompletedSource =
                        serde_json::from_value(payload["start"].clone())?;
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let calls = rows(&state)?;
                    let row = calls
                        .get(payload["callId"].as_str().ok_or_else(|| invalid())?)
                        .ok_or_else(|| invalid())?;
                    if row.outcome.is_some() {
                        return Ok(());
                    }
                    let facts = vec![settled(row, outcome(&source.output["summary"])?)?];
                    publish_with_detail(
                        &step,
                        &payload,
                        0,
                        SessionTerminalDelta::default(),
                        facts,
                        vec![source, start],
                        SourceDetail::WorkflowEnded {
                            call_id: row.request.call_id().into(),
                        },
                        Vec::new(),
                    )
                    .await?
                    .ok_or_else(|| invalid())?;
                    Ok(())
                }
                .await;
                result.map(|()| JsonValue::Null).map_err(super::step_error)
            },
        )
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_terminal_digest_binds_the_exact_result_and_keeps_output_private() {
        let input: WorkflowToolRunInput = serde_json::from_value(json!({"callId":"call","hookToken":"fixture","input":{},"owner":{"inbox":"parent"},"session":{"id":"session","auth":{"current":null,"initiator":null},"turn":{"id":"turn","sequence":0}},"stepIndex":0,"toolName":"worker","workflowId":"workflow","execution":"blocking"})).unwrap();
        let message = WorkflowToolRunOutcomeMessage {
            from: crate::tools::workflow::body::create_workflow_body_ref(&input, "run"),
            result: WorkflowToolRunOutcome::Completed {
                output: json!("private-real-output"),
            },
        };
        let other = WorkflowToolRunOutcomeMessage {
            result: WorkflowToolRunOutcome::Completed {
                output: json!("private-forged-output"),
            },
            ..message.clone()
        };
        let summary = terminal_summary(&message).unwrap();
        assert_ne!(summary, terminal_summary(&other).unwrap());
        assert_eq!(
            summary,
            terminal_summary(
                &serde_json::from_value(serde_json::to_value(&message).unwrap()).unwrap()
            )
            .unwrap()
        );
        assert!(
            !serde_json::to_string(&summary)
                .unwrap()
                .contains("private-real-output")
        );
    }
}
