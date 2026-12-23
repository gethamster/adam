//! Current authored background tasks, introduced before Ready and ended by their native owner.
use super::call_publication::{CallRow, approved, clearance, fact, rows, settled};
use super::model_publication::atomic_model_line;
use super::{DeliveryState, SourceDetail, invalid, publish_with_detail};
use crate::error::SessionResult;
use crate::session::delivery_state::SourceBinding;
use crate::session::state_cursor::SessionStateCursor;
use crate::tools::workflow::types::WorkflowToolRunInput;
use adam_harness::native_call_publication::NativeCallOutcome;
use adam_protocol::{JsonValue, SessionRecord, SessionScope, TaskView, TaskViewState};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, find_background_workflow_tool_run,
};
use adam_workflow::store::{PublicationRecord, SessionCompletedSource, SessionTerminalDelta};
use adam_workflow::{StepCtx, StepStatus};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
fn encoded_entry(entry: &BackgroundWorkflowToolRun) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(
        adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry.clone()),
    )?)
}
fn decoded_entry(value: JsonValue) -> SessionResult<BackgroundWorkflowToolRun> {
    match serde_json::from_value(value)? {
        adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry) => Ok(entry),
        _ => Err(invalid()),
    }
}

fn task_fact(kind: &str, task_id: &str, data: JsonValue) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        data,
        scope: Some(SessionScope {
            task_id: Some(task_id.into()),
            ..Default::default()
        }),
    })?)
}
pub(crate) fn terminal_summary(view: &TaskView) -> SessionResult<JsonValue> {
    let outcome = match view.state {
        TaskViewState::Completed { .. } => "completed",
        TaskViewState::Failed { .. } => "failed",
        TaskViewState::Cancelled => "cancelled",
        _ => return Err(invalid()),
    };
    // The digest binds the full native view, including result/error and usage. It is private
    // drift evidence, never an execution or caller capability.
    let view_digest = format!("{:x}", Sha256::digest(serde_json::to_vec(view)?));
    Ok(
        json!({"taskId":view.task_id,"kind":view.metadata.kind,"name":view.metadata.name,"outcome":outcome,"viewDigest":view_digest}),
    )
}
pub(super) fn task_owner(
    state: &DeliveryState,
    binding: &SourceBinding,
    record: &PublicationRecord,
    name: &str,
) -> SessionResult<()> {
    let step = state
        .steps
        .iter()
        .find(|s| s.step_id == record.key.step_id)
        .ok_or_else(|| invalid())?;
    if binding.run_id != state.terminal.session_run_id
        || step.run_id != binding.run_id
        || binding.publisher_step_id != step.step_id
        || step.step_name != name
        || !binding.input_matches(&step.input)
        || record.receipt.key != record.key
        || record.key.attempt != Some(record.receipt.committed_attempt)
        || record.receipt.committed_attempt == 0
        || record.receipt.committed_attempt > step.attempt
        || !atomic_model_line(record)
    {
        return Err(invalid());
    }
    Ok(())
}
fn verify_start(
    state: &DeliveryState,
    source: &SessionCompletedSource,
    entry: &BackgroundWorkflowToolRun,
    row: &CallRow,
    input: &WorkflowToolRunInput,
) -> SessionResult<()> {
    let source_step = state
        .steps
        .iter()
        .find(|s| s.step_id == source.step_id)
        .ok_or_else(|| invalid())?;
    let result = super::super::turn_step_codec::result_metadata(&source.output)?;
    let snapshot = result
        .fields
        .background_task_state
        .ok_or_else(|| invalid())?;
    let tasks = result.fields.background_tasks.ok_or_else(|| invalid())?;
    let indexed = find_background_workflow_tool_run(snapshot.session_state(), &entry.task.task_id)
        .map_err(|_| invalid())?
        .ok_or_else(|| invalid())?;
    let definition = row.background.as_ref().ok_or_else(|| invalid())?;
    // The common publisher/load validates the exact completed source before accepting facts.
    if source_step.step_name != "turnStep"
        || source_step.status != StepStatus::Completed
        || indexed != *entry
        || row.started
        || row.outcome.is_some()
        || row.cleared.is_none()
        || row.task_id.is_some()
        || definition.node_id.is_some()
        || entry.origin.turn_id != row.native_turn
        || entry.call_id != row.request.call_id()
        || entry.task.metadata.kind != "tool"
        || entry.tool_name != entry.task.metadata.name
        || !tasks.iter().any(|t| {
            !t.reference
                && t.task_id == entry.task.task_id
                && t.task_run_id == entry.address.run_id
                && t.task_inbox_token == entry.address.hook_token
                && t.receipt == entry.task.receipt
        })
    {
        return Err(invalid());
    }
    let adam_protocol::RuntimeActionRequest::ToolCall {
        input: arguments,
        tool_name,
        ..
    } = &row.request
    else {
        return Err(invalid());
    };
    if input.execution != adam_protocol::WorkflowToolExecution::Background
        || input.workflow_id != definition.workflow_id
        || input.call_id != entry.call_id
        || input.tool_name != *tool_name
        || input.tool_name != entry.tool_name
        || input.input != *arguments
        || input.session.auth != entry.task.dispatch_context.auth
        || input.task_id.as_deref() != Some(entry.task.task_id.as_str())
        || input.hook_token != entry.address.hook_token
        || input.session.id != state.terminal.session_run_id
        || input.session.turn.id != entry.origin.turn_id
        || input.step_index != entry.origin.step_index
        || !input.initial_view.as_ref().is_some_and(|v| {
            v.task_id == entry.task.task_id
                && v.metadata == entry.task.metadata
                && matches!(v.state, TaskViewState::Working)
        })
    {
        return Err(invalid());
    }
    Ok(())
}
fn start_facts(
    state: &DeliveryState,
    row: &CallRow,
    entry: &BackgroundWorkflowToolRun,
    before: usize,
) -> SessionResult<Vec<JsonValue>> {
    let (kind, decision) = row.cleared.as_ref().ok_or_else(|| invalid())?;
    let proof = clearance(state, row, *kind, decision.as_deref(), before)?;
    let mut facts = Vec::new();
    if let Some(id) = proof.as_ref().and_then(|p| p["interactionId"].as_str())
        && !super::call_publication::approval_was_settled(state, id, before)?
    {
        facts.push(approved(row, id)?);
    }
    facts.push(task_fact("task.started", &entry.task.task_id, json!({"taskId":entry.task.task_id,"startedBy":{"callId":entry.call_id},"kind":entry.task.metadata.kind,"name":entry.task.metadata.name}))?);
    let mut owned = row.clone();
    owned.task_id = Some(entry.task.task_id.clone());
    let mut data = json!({"callId":entry.call_id,"taskId":entry.task.task_id});
    if let Some(proof) = proof {
        data["clearedBy"] = proof;
    }
    facts.push(fact("call.started", &owned, data)?);
    Ok(facts)
}
fn end_facts(
    state: &DeliveryState,
    before: usize,
    row: &CallRow,
    terminal: &JsonValue,
) -> SessionResult<Vec<JsonValue>> {
    let summary = &terminal["summary"];
    let task = row.task_id.as_deref().ok_or_else(|| invalid())?;
    let outcome = match summary["outcome"].as_str() {
        Some("completed") => NativeCallOutcome::Completed,
        Some("failed") => NativeCallOutcome::Failed,
        Some("cancelled") => NativeCallOutcome::Interrupted,
        _ => return Err(invalid()),
    };
    let mut facts = super::super::task_interactions::withdrawals(state, task, before)?;
    for fact in &mut facts {
        let id = fact["data"]["interactionId"]
            .as_str()
            .ok_or_else(|| invalid())?;
        if let Some(outcome) = super::super::task_authorizations::terminal_outcome(
            state,
            task,
            id,
            &terminal["authorizations"],
        )? {
            fact["data"]["outcome"] = json!(outcome);
        }
    }
    facts.extend([
        settled(row, outcome)?,
        task_fact(
            "task.ended",
            task,
            json!({"taskId":task,"outcome":summary["outcome"]}),
        )?,
    ]);
    Ok(facts)
}
pub(super) fn fold(
    state: &DeliveryState,
    binding: &SourceBinding,
    record: &PublicationRecord,
    facts: &[JsonValue],
    rows: &mut BTreeMap<String, CallRow>,
) -> SessionResult<()> {
    match &binding.detail {
        SourceDetail::TaskStarted { entry, run_input } => {
            let adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry) = entry.as_ref()
            else {
                return Err(invalid());
            };
            task_owner(state, binding, record, "publishNativeTaskStarted")?;
            let row = rows.get_mut(&entry.call_id).ok_or_else(|| invalid())?;
            let source = binding.completed.first().ok_or_else(|| invalid())?;
            verify_start(state, source, entry, row, run_input)?;
            if binding.completed != [source.clone()]
                || (*binding.input())
                    != json!({"sourceStepId":source.step_id,"taskId":entry.task.task_id})
                || facts
                    != start_facts(
                        state,
                        row,
                        entry,
                        usize::try_from(record.receipt.receipt_index).map_err(|_| invalid())?,
                    )?
            {
                return Err(invalid());
            }
            row.started = true;
            row.task_id = Some(entry.task.task_id.clone());
            row.task_run_id = Some(entry.address.run_id.clone());
        }
        SourceDetail::TaskEnded { task_id } => {
            task_owner(state, binding, record, "publishNativeTaskEnded")?;
            let row = rows
                .values_mut()
                .find(|r| r.task_id.as_ref() == Some(task_id))
                .ok_or_else(|| invalid())?;
            let [source] = binding.completed.as_slice() else {
                return Err(invalid());
            };
            let step = state
                .steps
                .iter()
                .find(|s| s.step_id == source.step_id)
                .ok_or_else(|| invalid())?;
            let summary = &source.output["summary"];
            if step.step_name != "verifyNativeTaskTerminal"
                || (*binding.input()) != json!({"source":source,"taskId":task_id})
                || source.input["entry"]["callId"] != row.request.call_id()
                || source.input["entry"]["task"]["taskId"] != *task_id
                || source.input["entry"]["address"]["runId"].as_str() != row.task_run_id.as_deref()
                || source.input["entry"]["origin"]["turnId"] != row.native_turn
                || summary["kind"] != "tool"
                || summary["name"] != source.input["entry"]["toolName"]
                || summary["taskId"] != *task_id
                || source.output["childSource"]["input"] != *summary
                || source.output["childSource"]["output"] != *summary
                || row.outcome.is_some()
                || facts
                    != end_facts(
                        state,
                        usize::try_from(record.receipt.receipt_index).map_err(|_| invalid())?,
                        row,
                        &source.output,
                    )?
            {
                return Err(invalid());
            }
            row.outcome = Some(match summary["outcome"].as_str() {
                Some("completed") => NativeCallOutcome::Completed,
                Some("failed") => NativeCallOutcome::Failed,
                Some("cancelled") => NativeCallOutcome::Interrupted,
                _ => return Err(invalid()),
            });
        }
        _ => return Err(invalid()),
    }
    Ok(())
}
pub(crate) async fn publish_started(
    cursor: &SessionStateCursor,
    source: &SessionCompletedSource,
    entry: &BackgroundWorkflowToolRun,
) -> SessionResult<()> {
    if !super::enabled(cursor.serialized_context()) {
        return Ok(());
    }
    let input = json!({"sourceStepId":source.step_id,"taskId":entry.task.task_id});
    cursor
        .workflow_ctx()
        .step(
            "publishNativeTaskStarted",
            input,
            |step, input| async move {
                let result = async {
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let native = state
                        .steps
                        .iter()
                        .find(|s| input["sourceStepId"] == s.step_id)
                        .ok_or_else(|| invalid())?;
                    let source = SessionCompletedSource {
                        proof: None,
                        step_id: native.step_id.clone(),
                        input: native.input.clone(),
                        output: native.output.clone().ok_or_else(|| invalid())?,
                    };
                    let snapshot = super::super::turn_step_codec::result_metadata(&source.output)?
                        .fields
                        .background_task_state
                        .ok_or_else(|| invalid())?;
                    let task_id = input["taskId"].as_str().ok_or_else(|| invalid())?;
                    let entry =
                        find_background_workflow_tool_run(snapshot.session_state(), task_id)
                            .map_err(|_| invalid())?
                            .ok_or_else(|| invalid())?;
                    let calls = rows(&state)?;
                    let Some(row) = calls.get(&entry.call_id).filter(|r| r.background.is_some())
                    else {
                        return Ok(());
                    };
                    if row.task_id.as_deref() == Some(&entry.task.task_id) {
                        return Ok(());
                    }
                    let run = step.engine.store().get_run(&entry.address.run_id).await?;
                    if run.workflow_name
                        != crate::tools::workflow::start::workflow_tool_run_workflow_id()
                    {
                        return Err(invalid());
                    }
                    let run_input: WorkflowToolRunInput = serde_json::from_value(run.input)?;
                    verify_start(&state, &source, &entry, row, &run_input)?;
                    let facts = start_facts(&state, row, &entry, state.next_receipt())?;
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
                        &input,
                        0,
                        delta,
                        facts,
                        vec![source],
                        SourceDetail::TaskStarted {
                            entry: Box::new(entry.into()),
                            run_input: Box::new(run_input),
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
    Ok(())
}
async fn read_terminal(
    step: &StepCtx,
    entry: &BackgroundWorkflowToolRun,
    summary: &JsonValue,
) -> SessionResult<JsonValue> {
    let store = step.engine.store();
    let run = store.get_run(&entry.address.run_id).await?;
    let event_cut = run.event_count;
    let input: WorkflowToolRunInput = serde_json::from_value(run.input)?;
    if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || input.session.id != step.run_id
        || input.call_id != entry.call_id
        || input.task_id.as_ref() != Some(&entry.task.task_id)
        || input.hook_token != entry.address.hook_token
        || input.session.turn.id != entry.origin.turn_id
        || input.tool_name != entry.tool_name
    {
        return Err(invalid());
    }
    let steps = store.list_steps(&entry.address.run_id).await?;
    let mut markers = steps.iter().filter(|s| {
        s.step_name == "recordNativeTaskTerminal"
            && s.input == *summary
            && s.status == StepStatus::Completed
            && s.output.as_ref() == Some(summary)
    });
    let Some(marker) = markers.next() else {
        return Ok(json!({"unverified":true}));
    };
    if markers.next().is_some() {
        return Err(invalid());
    }
    let source = SessionCompletedSource {
        proof: None,
        step_id: marker.step_id.clone(),
        input: marker.input.clone(),
        output: marker.output.clone().ok_or_else(|| invalid())?,
    };
    let mut events = Vec::new();
    let mut after = 0;
    while after < event_cut {
        let mut page = store.list_events(&entry.address.run_id, after, 256).await?;
        page.retain(|event| event.slot <= event_cut);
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
    let authorizations =
        super::super::task_authorizations::terminal_sources(step, entry, &source, &steps, &events)
            .await?;
    let mut observed = json!({"summary":summary,"childSource":source});
    if !authorizations.is_empty() {
        observed["authorizations"] = serde_json::to_value(authorizations)?;
    }
    Ok(observed)
}
pub(crate) async fn publish_ended(
    cursor: &SessionStateCursor,
    entry: &BackgroundWorkflowToolRun,
    view: &TaskView,
) -> SessionResult<bool> {
    if !super::enabled(cursor.serialized_context()) {
        return Ok(true);
    }
    if view.task_id != entry.task.task_id || view.metadata != entry.task.metadata {
        return Ok(false);
    }
    let summary = terminal_summary(view)?;
    let input = json!({"entry":encoded_entry(entry)?,"summary":summary});
    let pending = cursor.workflow_ctx().step(
        "verifyNativeTaskTerminal",
        input.clone(),
        |step, input| async move {
            let result = async {
                let entry: BackgroundWorkflowToolRun = decoded_entry(input["entry"].clone())?;
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await?
                    .ok_or_else(|| invalid())?;
                if !rows(&state)?
                    .values()
                    .any(|r| r.task_id.as_ref() == Some(&entry.task.task_id) && r.outcome.is_none())
                {
                    return Ok(JsonValue::Null);
                }
                read_terminal(&step, &entry, &input["summary"]).await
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
    let source = SessionCompletedSource {
        proof: None,
        step_id,
        input,
        output,
    };
    let input = json!({"source":source,"taskId":entry.task.task_id});
    cursor
        .workflow_ctx()
        .step("publishNativeTaskEnded", input, |step, input| async move {
            let result = async {
                let source: SessionCompletedSource =
                    serde_json::from_value(input["source"].clone())?;
                let task = input["taskId"].as_str().ok_or_else(|| invalid())?;
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await?
                    .ok_or_else(|| invalid())?;
                let calls = rows(&state)?;
                let row = calls
                    .values()
                    .find(|r| r.task_id.as_deref() == Some(task))
                    .ok_or_else(|| invalid())?;
                if row.outcome.is_some() {
                    return Ok(());
                }
                let facts = end_facts(&state, state.next_receipt(), row, &source.output)?;
                let mut delta = SessionTerminalDelta::default();
                for fact in &facts {
                    if fact["type"] != "interaction.settled" {
                        continue;
                    }
                    let interaction = state
                        .terminal
                        .interactions
                        .iter()
                        .find(|i| fact["data"]["interactionId"] == i.interaction_id && !i.settled)
                        .ok_or_else(|| invalid())?;
                    delta
                        .interactions
                        .push(adam_workflow::store::SessionTerminalInteraction {
                            settled: true,
                            ..interaction.clone()
                        });
                }
                publish_with_detail(
                    &step,
                    &input,
                    0,
                    delta,
                    facts,
                    vec![source],
                    SourceDetail::TaskEnded {
                        task_id: task.into(),
                    },
                    Vec::new(),
                )
                .await?
                .ok_or_else(|| invalid())?;
                Ok(())
            }
            .await;
            result.map(|()| JsonValue::Null).map_err(super::step_error)
        })
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_source_binds_the_exact_view_without_exposing_output() {
        let view = TaskView {
            task_id: "task".into(),
            metadata: adam_protocol::TaskMetadata {
                kind: "tool".into(),
                name: "worker".into(),
                extra: Default::default(),
            },
            usage: None,
            state: TaskViewState::Completed {
                last_output: adam_protocol::TaskResultOutput {
                    output_type: Default::default(),
                    data: json!("real-private-result"),
                },
            },
        };
        let other = TaskView {
            state: TaskViewState::Completed {
                last_output: adam_protocol::TaskResultOutput {
                    output_type: Default::default(),
                    data: json!("forged-private-result"),
                },
            },
            ..view.clone()
        };
        let source = terminal_summary(&view).unwrap();
        assert_ne!(source, terminal_summary(&other).unwrap());
        assert_eq!(
            source,
            terminal_summary(
                &serde_json::from_value(serde_json::to_value(&view).unwrap()).unwrap()
            )
            .unwrap()
        );
        assert!(
            !serde_json::to_string(&source)
                .unwrap()
                .contains("real-private-result")
        );
    }
}
