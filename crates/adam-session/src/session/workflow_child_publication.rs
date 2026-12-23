//! Current facts for actual local children of a blocking workflow invocation.
use super::{DeliveryState, SourceDetail, invalid, publish_with_detail};
use crate::child_turn_observation::ChildTurnResult;
use crate::error::SessionResult;
use crate::session::delivery_state::{SourceBinding, verify_relay_source};
use crate::session::workflow_authorizations::{completed, owned_input};
use adam_harness::handles::{query::read_agent_handles, store::AgentHandle};
use adam_protocol::{
    JsonValue, SessionRecord, SessionScope, SubagentChildResult, WorkflowToolAgentRequest,
    WorkflowToolExecution, WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_workflow::store::{
    PublicationRecord, SessionCompletedSource, SessionJournalRecord, SessionTerminalDelta,
};
use adam_workflow::{StepCtx, StepStatus, WorkflowCtx};
use serde_json::json;

#[path = "workflow_child_closures.rs"]
mod closures;
pub(super) use closures::retired_calls;

pub(super) fn fact(kind: &str, owner: &JsonValue, data: JsonValue) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        scope: Some(SessionScope {
            turn_id: Some(owner["turnId"].as_str().ok_or_else(|| invalid())?.into()),
            run_id: Some(owner["runId"].as_str().ok_or_else(|| invalid())?.into()),
            ..Default::default()
        }),
        data,
    })?)
}

fn introduction(state: &DeliveryState, call: &str) -> SessionResult<Option<JsonValue>> {
    let mut found = None;
    for entry in state.records.iter() {
        let SessionJournalRecord::Publication(record) = entry else {
            continue;
        };
        let binding = state.source_binding(record)?;
        if matches!(binding.detail, SourceDetail::NativeWorkflowChild)
            && (*binding.input())["owner"]["callId"] == call
            && (*binding.input())["kind"] == "opened"
            && found.replace((*binding.input()).clone()).is_some()
        {
            return Err(invalid());
        }
    }
    Ok(found)
}

async fn child_result(
    step: &StepCtx,
    opening: &JsonValue,
    result: &SubagentChildResult,
) -> Result<Option<SessionCompletedSource>, adam_workflow::StepError> {
    let session = opening["owner"]["sessionId"]
        .as_str()
        .ok_or_else(|| super::step_error(invalid()))?;
    let Some(child) = DeliveryState::load(step.engine.store(), session)
        .await
        .map_err(super::step_error)?
    else {
        return Err(super::step_error(invalid()));
    };
    let mut found = None;
    let mut pending = false;
    for native in &child.steps {
        if !matches!(
            native.step_name.as_str(),
            "notifyTurnCaller" | "notifyCancelledTaskCaller"
        ) || native.input["sessionId"] != session
            || native.input["caller"]["callId"] != result.call_id
            || native.input["caller"]["subagentName"] != result.subagent_name
            || native.input["caller"]["replyTo"]
                != json!({"kind":"hook","token":opening["replyTo"]})
        {
            continue;
        }
        if native.status != StepStatus::Completed {
            pending = true;
            continue;
        }
        let source = completed(&child, &native.step_id).map_err(super::step_error)?;
        if source.output["nativeStepId"] != native.step_id || source.output.get("ok").is_none() {
            continue;
        }
        let observations: Vec<ChildTurnResult> =
            serde_json::from_value(source.output["nativeChildTurnResults"].clone())
                .map_err(|e| super::step_error(e.into()))?;
        if observations.iter().any(|o| {
            o.session_id == session
                && o.result == *result
                && serde_json::to_value(&o.caller).ok().as_ref() == Some(&native.input["caller"])
        }) && found.replace(source).is_some()
        {
            return Err(super::step_error(invalid()));
        }
    }
    if found.is_none() && pending {
        return Err(adam_workflow::StepError::retryable(
            "The actual native child result is still completing.",
            None,
        ));
    }
    Ok(found)
}

/// An introduced current child cannot be released by a copied body report.
pub(crate) async fn allows_settlement(
    step: &StepCtx,
    input: &JsonValue,
) -> Result<bool, adam_workflow::StepError> {
    let message: WorkflowToolRunRequestMessage = serde_json::from_value(input["message"].clone())
        .map_err(|e| super::step_error(e.into()))?;
    let WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentSettled { result }) =
        &message.request
    else {
        return Ok(true);
    };
    let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id)
        .await
        .map_err(super::step_error)?
    else {
        return Ok(true);
    };
    let Some(opening) = introduction(&state, &result.call_id).map_err(super::step_error)? else {
        return Ok(true);
    };
    if serde_json::to_value(&message.from).map_err(|e| super::step_error(e.into()))?
        != opening["from"]
        || message.reply_to != opening["replyTo"]
        || result.subagent_name != opening["owner"]["name"]
        || message.input_source.is_some()
        || message.request_owner.is_some()
        || message.request_coordinates.is_some()
    {
        return Ok(false);
    }
    for entry in state.records.iter() {
        if let SessionJournalRecord::Publication(record) = entry
            && super::model_publication::current_facts(record)
                .map_err(super::step_error)?
                .iter()
                .any(|f| f["type"] == "call.settled" && f["data"]["callId"] == result.call_id)
        {
            return Ok(false);
        }
    }
    Ok(child_result(step, &opening, result).await?.is_some())
}

async fn observe(step: &StepCtx, source: SessionCompletedSource) -> SessionResult<JsonValue> {
    verify_relay_source(
        step,
        &source,
        &["dispatchTaskAgentInvocation", "settleTaskAgentInvocation"],
    )
    .await?;
    if source.input["admitted"] != true {
        return Ok(JsonValue::Null);
    }
    let message: WorkflowToolRunRequestMessage =
        serde_json::from_value(source.input["message"].clone())?;
    let state = DeliveryState::load(step.engine.store(), &step.run_id)
        .await?
        .ok_or_else(|| invalid())?;
    let WorkflowToolRequest::Agent(request) = &message.request else {
        return Ok(JsonValue::Null);
    };
    let (owner, kind, reply, child_source) = match request {
        WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } => {
            let Some(input) = owned_input(&state, &message.from.call_id)? else {
                return Ok(JsonValue::Null);
            };
            if input.execution != WorkflowToolExecution::Blocking
                || input.task_id.is_some()
                || input.session.id != step.run_id
                || crate::tools::workflow::body::create_workflow_body_ref(
                    &input,
                    &message.from.run_id,
                ) != message.from
                || message.input_source.is_some()
                || message.request_owner.is_some()
                || message.request_coordinates.is_some()
            {
                return Ok(JsonValue::Null);
            }
            let declared = serde_json::to_value(&input)?;
            let starts: Vec<_> = state
                .steps
                .iter()
                .filter(|s| {
                    s.step_name == "startWorkflowToolRun"
                        && s.status == StepStatus::Completed
                        && s.input == declared
                        && s.output.as_ref() == Some(&json!(message.from.run_id))
                })
                .collect();
            let [start] = starts.as_slice() else {
                return Err(invalid());
            };
            completed(&state, &start.step_id)?;
            let body = step.engine.store().get_run(&message.from.run_id).await?;
            if body.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
                || body.input != declared
            {
                return Err(invalid());
            }
            let transition: crate::child_session_runtime::SessionStateTransition =
                serde_json::from_value(source.output["ok"].clone())?;
            let Some(parent) = transition.session_state else {
                return Ok(JsonValue::Null);
            };
            if parent.session_id != step.run_id {
                return Err(invalid());
            }
            let handles = read_agent_handles(parent.session_state());
            let matching: Vec<_> = handles
                .iter()
                .filter_map(|h| match h {
                    AgentHandle::Claimed {
                        identity,
                        call_id: Some(call),
                        owner_id,
                        address,
                        ..
                    } if call == invocation_id
                        && owner_id == &message.from.run_id
                        && !address.is_remote() =>
                    {
                        Some((identity, address))
                    }
                    _ => None,
                })
                .collect();
            let [(identity, address)] = matching.as_slice() else {
                return Ok(JsonValue::Null);
            };
            if address.session_id() == step.run_id {
                return Err(invalid());
            }
            let child = step.engine.store().get_run(address.session_id()).await?;
            if child.workflow_name
                != adam_protocol::stable_workflow_names::workflow_entry_workflow_id()
            {
                return Err(invalid());
            }
            let row = super::call_publication::rows(&state)?
                .get(&input.call_id)
                .cloned()
                .ok_or_else(|| invalid())?;
            if !row.started
                || row.outcome.is_some()
                || row.workflow_input.as_deref() != Some(&input)
            {
                return Err(invalid());
            }
            (
                json!({"callId":invocation_id,"sessionId":address.session_id(),"name":identity.name,"turnId":row.turn,"runId":row.run}),
                "opened",
                message.reply_to.clone(),
                None,
            )
        }
        WorkflowToolAgentRequest::AgentSettled { result } => {
            let Some(opening) = introduction(&state, &result.call_id)? else {
                return Ok(JsonValue::Null);
            };
            // Admission already required the exact completed child result before any release.
            if serde_json::to_value(&message.from)? != opening["from"] {
                return Err(invalid());
            }
            let child_source = child_result(step, &opening, result)
                .await
                .map_err(|e| crate::error::SessionError::message(e.to_string()))?
                .ok_or_else(|| invalid())?;
            let mut owner = opening["owner"].clone();
            owner["outcome"] = json!(if matches!(
                result.outcome.result(),
                adam_protocol::AgentTurnResult::Cancelled
            ) {
                "interrupted"
            } else if result.is_error == Some(true) {
                "failed"
            } else {
                "completed"
            });
            (
                owner,
                "settled",
                opening["replyTo"].as_str().ok_or_else(|| invalid())?.into(),
                Some(child_source),
            )
        }
    };
    Ok(
        json!({"kind":kind,"owner":owner,"from":message.from,"replyTo":reply,"nativeSource":source,"childSource":child_source}),
    )
}

fn facts(input: &JsonValue, introduce: bool) -> SessionResult<Vec<JsonValue>> {
    let owner = &input["owner"];
    let call = &owner["callId"];
    if input["kind"] == "settled" {
        return Ok(vec![fact(
            "call.settled",
            owner,
            json!({"callId":call,"outcome":owner["outcome"]}),
        )?]);
    }
    let mut output = vec![
        fact(
            "call.requested",
            owner,
            json!({"callId":call,"owner":{"runId":owner["runId"]},"capability":{"kind":"agent","name":owner["name"]}}),
        )?,
        fact("call.started", owner, json!({"callId":call}))?,
    ];
    if introduce {
        output.push(fact("child.opened",owner,json!({"name":owner["name"],"owner":{"callId":call},"sessionId":owner["sessionId"],"stream":adam_protocol::routes::create_eve_session_stream_route_path(owner["sessionId"].as_str().ok_or_else(|| invalid())?)}))?);
    }
    Ok(output)
}

pub(super) fn validate(
    state: &DeliveryState,
    binding: &SourceBinding,
    record: &PublicationRecord,
    actual: &[JsonValue],
) -> SessionResult<()> {
    let [source] = binding.completed.as_slice() else {
        return Err(invalid());
    };
    let native = state
        .steps
        .iter()
        .find(|s| {
            s.step_id == source.step_id
                && s.step_name == "observeNativeWorkflowChild"
                && s.status == StepStatus::Completed
        })
        .ok_or_else(|| invalid())?;
    if native.output.as_ref() != Some(binding.input()) || source.output != (*binding.input()) {
        return Err(invalid());
    }
    let prior = state
        .records
        .iter()
        .take_while(|r| !matches!(r,SessionJournalRecord::Publication(p) if p.key==record.key));
    let mut introduced = false;
    for r in prior {
        if let SessionJournalRecord::Publication(p) = r {
            introduced |= super::model_publication::current_facts(p)?.iter().any(|f| {
                f["type"] == "child.opened"
                    && f["data"]["sessionId"] == (*binding.input())["owner"]["sessionId"]
            });
        }
    }
    if actual != facts(binding.input(), !introduced)? {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) async fn publish(
    workflow: &WorkflowCtx,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    let source = SessionCompletedSource {
        proof: None,
        step_id: recorded["nativeStepId"]
            .as_str()
            .ok_or_else(|| invalid())?
            .into(),
        input: original.clone(),
        output: recorded.clone(),
    };
    let observed = workflow
        .step(
            "observeNativeWorkflowChild",
            serde_json::to_value(source)?,
            |step, input| async move {
                let result = async { observe(&step, serde_json::from_value(input)?).await }.await;
                result.map_err(super::step_error)
            },
        )
        .await?;
    if observed.is_null() {
        return Ok(());
    }
    workflow
        .step(
            "publishNativeWorkflowChild",
            observed,
            |step, input| async move {
                let result = async {
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let sources: Vec<_> = state
                        .steps
                        .iter()
                        .filter(|s| {
                            s.step_name == "observeNativeWorkflowChild"
                                && s.status == StepStatus::Completed
                                && s.output.as_ref() == Some(&input)
                        })
                        .collect();
                    let [source] = sources.as_slice() else {
                        return Err(invalid());
                    };
                    let source = completed(&state, &source.step_id)?;
                    let mut introduced = false;
                    for r in state.records.iter() {
                        if let SessionJournalRecord::Publication(p) = r {
                            introduced |=
                                super::model_publication::current_facts(p)?.iter().any(|f| {
                                    f["type"] == "child.opened"
                                        && f["data"]["sessionId"] == input["owner"]["sessionId"]
                                });
                        }
                    }
                    publish_with_detail(
                        &step,
                        &input,
                        0,
                        SessionTerminalDelta::default(),
                        facts(&input, !introduced)?,
                        vec![source],
                        SourceDetail::NativeWorkflowChild,
                        Vec::new(),
                    )
                    .await?
                    .ok_or_else(|| invalid())?;
                    Ok(JsonValue::Null)
                }
                .await;
                result.map_err(super::step_error)
            },
        )
        .await?;
    Ok(())
}
