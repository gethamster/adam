//! Task-owned questions derive their lifetime from a verified native task introduction.
use super::delivery_state::{DeliveryState, SourceDetail, invalid};
use crate::child_session_runtime::NativeRelayRequest;
use crate::error::SessionResult;
use adam_protocol::{JsonValue, SessionRecord, SessionScope};
use adam_workflow::store::SessionJournalRecord;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Owner {
    pub task_id: String,
    pub turn_id: String,
}

pub(crate) fn request_owner(
    state: &DeliveryState,
    request: &NativeRelayRequest,
    live: bool,
) -> SessionResult<Option<Owner>> {
    let Some(task_id) = request.route.task_id.as_ref() else {
        return Ok(None);
    };
    // Descendant-owned questions retain their separate claimed-child contract.
    if request.route.request_owner.is_some() {
        return Ok(None);
    }
    let mut owner = None;
    let mut ended = false;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        match &binding.detail {
            SourceDetail::TaskEnded { task_id: ended_id } if ended_id == task_id => ended = true,
            SourceDetail::TaskStarted { entry, run_input } => {
                let adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry) =
                    entry.as_ref()
                else {
                    return Err(invalid());
                };
                if &entry.task.task_id != task_id {
                    continue;
                }
                let expected = crate::tools::workflow::body::create_workflow_body_ref(
                    run_input,
                    &entry.address.run_id,
                );
                let source = serde_json::to_string(&(
                    "workflow-tool",
                    &entry.address.run_id,
                    Option::<String>::None,
                ))?;
                let action = &request.request.action;
                let child_id = request
                    .route
                    .child_request_id
                    .as_ref()
                    .ok_or_else(|| invalid())?;
                if owner.is_some()
                    || request.route.input_source.as_ref() != Some(&source)
                    || action.call_id != expected.call_id
                    || action.tool_name != expected.tool_name
                    || action.input != expected.input
                    || action.parent_call_id.is_some()
                    || request.event.turn_id != expected.turn_id
                    || request.event.sequence != expected.sequence
                    || request.event.step_index != expected.step_index
                    || child_id != &request.route.child_continuation_token
                    || child_id.is_empty()
                    || request.request.request_id
                        != adam_harness::proxy_input_requests::create_task_input_request_id(
                            task_id, child_id,
                        )
                    || request.route.remote_interaction.is_some()
                    || request.route.child_response_url.is_some()
                    || request.route.child_session_inbox.is_some()
                    || request.route.answer_hook.is_some()
                {
                    return Err(invalid());
                }
                owner = Some(Owner {
                    task_id: task_id.clone(),
                    turn_id: super::delivery_state::relay_owner_turn(state, &entry.origin.turn_id)?
                        .ok_or_else(|| invalid())?,
                });
            }
            _ => {}
        }
    }
    if live && ended && owner.is_some() {
        return Err(invalid());
    }
    Ok(owner)
}
pub(crate) fn fact(kind: &str, owner: &Owner, data: JsonValue) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        data,
        scope: Some(SessionScope {
            task_id: Some(owner.task_id.clone()),
            ..Default::default()
        }),
    })?)
}
/// Current native scopes are evidence for projection only, never answer or execution grants.
pub(crate) fn interaction_owner(state: &DeliveryState, id: &str) -> SessionResult<Option<Owner>> {
    let mut owner = None;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        for source in &binding.completed {
            let Some(value) = source.output.get("relayAdmission").filter(|v| !v.is_null()) else {
                continue;
            };
            let admission: crate::child_session_runtime::NativeRelayAdmission =
                serde_json::from_value(value.clone())?;
            if admission.session_id != state.terminal.session_run_id {
                return Err(invalid());
            }
            for request in &admission.requests {
                if request.request.request_id != id {
                    continue;
                }
                if let Some(next) = request_owner(state, request, false)? {
                    if owner.as_ref().is_some_and(|prior| prior != &next) {
                        return Err(invalid());
                    }
                    owner = Some(next);
                }
            }
        }
    }
    Ok(owner)
}
pub(crate) fn withdrawals(
    state: &DeliveryState,
    task: &str,
    before: usize,
) -> SessionResult<Vec<JsonValue>> {
    let mut open = BTreeMap::new();
    for record in state.records_before(before) {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        for value in super::delivery_publication::model_publication::current_facts(record)? {
            let Some(id) = value["data"]["interactionId"].as_str() else {
                continue;
            };
            if value["type"] == "interaction.opened" && value["scope"]["taskId"] == task {
                let owner = match interaction_owner(state, id)? {
                    Some(owner) => Some(owner),
                    None => super::task_authorizations::interaction_owner(state, id)?,
                };
                open.insert(id.to_owned(), owner.ok_or_else(|| invalid())?);
            } else if value["type"] == "interaction.settled" {
                open.remove(id);
            }
        }
    }
    open.into_iter()
        .map(|(id, owner)| {
            fact(
                "interaction.settled",
                &owner,
                serde_json::json!({"interactionId":id,"outcome":"withdrawn"}),
            )
        })
        .collect()
}

pub(super) fn retained_request(
    state: &DeliveryState,
    id: &str,
) -> SessionResult<Option<NativeRelayRequest>> {
    let mut found = None;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        for source in &binding.completed {
            let Some(value) = source.output.get("relayAdmission").filter(|v| !v.is_null()) else {
                continue;
            };
            let admission: crate::child_session_runtime::NativeRelayAdmission =
                serde_json::from_value(value.clone())?;
            for request in admission.requests {
                if request.request.request_id != id {
                    continue;
                }
                if found.as_ref().is_some_and(|prior| prior != &request) {
                    return Err(invalid());
                }
                found = Some(request);
            }
        }
    }
    Ok(found)
}

/// Observes the real task owner's one-shot answer ACK; serialized notifications only select it.
pub(crate) async fn publish_answer(
    workflow: &adam_workflow::WorkflowCtx,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    use adam_workflow::store::SessionCompletedSource;
    let source = SessionCompletedSource {
        proof: None,
        step_id: recorded["nativeStepId"]
            .as_str()
            .ok_or_else(|| invalid())?
            .into(),
        input: original.clone(),
        output: recorded.clone(),
    };
    let observed=workflow.step("observeNativeTaskQuestionResolution",serde_json::to_value(source)?,|step,input|async move {
        let result=async {
            let source:SessionCompletedSource=serde_json::from_value(input)?;
            super::delivery_state::verify_relay_source(&step,&source,&["acceptTaskAuthorizationEvent"]).await?;
            let delivery:adam_protocol::TaskAuthorizationEventDelivery=serde_json::from_value(source.input["delivery"].clone())?;
            let adam_protocol::SubagentAuthorizationEvent::InputResolved(resolved)=&delivery.hook_payload.event else{return Ok(JsonValue::Null);};
            let state=DeliveryState::load(step.engine.store(),&step.run_id).await?.ok_or_else(|| invalid())?;
            let marker_input=serde_json::json!({"taskId":delivery.task_id,"event":delivery.hook_payload});
            let mut facts=Vec::new();let mut interactions=Vec::new();
            for resolution in &resolved.resolutions {
                if resolution.kind!=adam_protocol::InputRequestKind::Question || !matches!(resolution.outcome,adam_protocol::InputResolutionOutcome::Answered|adam_protocol::InputResolutionOutcome::Ignored) {continue;}
                let id=adam_harness::proxy_input_requests::create_task_input_request_id(&delivery.task_id,&resolution.request_id);
                let Some(request)=retained_request(&state,&id)? else{continue;};
                let Some(owner)=request_owner(&state,&request,false)? else{continue;};
                let expected_source=serde_json::to_string(&("workflow-tool",&delivery.hook_payload.child_session_id,Option::<String>::None))?;
                if owner.task_id!=delivery.task_id || delivery.hook_payload.input_source.as_ref()!=Some(&expected_source)
                    || request.route.input_source.as_ref()!=Some(&expected_source)
                    || request.request.action.call_id!=delivery.hook_payload.call_id || request.request.action.tool_name!=delivery.hook_payload.subagent_name
                    || request.event.sequence!=resolved.sequence || request.event.step_index!=resolved.step_index || request.event.turn_id!=resolved.turn_id {return Err(invalid());}
                let interaction=state.terminal.interactions.iter().find(|i|i.interaction_id==id&&i.task_id.as_ref()==Some(&owner.task_id)&&i.turn_id==owner.turn_id).ok_or_else(|| invalid())?;
                if interaction.settled {continue;}
                let mut data=serde_json::json!({"interactionId":id,"outcome":if resolution.outcome==adam_protocol::InputResolutionOutcome::Answered{"answered"}else{"withdrawn"}});
                if resolution.outcome==adam_protocol::InputResolutionOutcome::Answered {
                    let response=resolution.response.as_ref().filter(|r|r.request_id==resolution.request_id).ok_or_else(|| invalid())?;
                    let mut response=response.clone();response.request_id=id.clone();data["response"]=serde_json::to_value(response)?;
                }else if resolution.response.is_some(){return Err(invalid());}
                facts.push(fact("interaction.settled",&owner,data)?);
                interactions.push(adam_workflow::store::SessionTerminalInteraction{settled:true,..interaction.clone()});
            }
            if facts.is_empty(){return Ok(JsonValue::Null);}
            let child=&delivery.hook_payload.child_session_id;
            let run=step.engine.store().get_run(child).await?;
            let input:crate::tools::workflow::WorkflowToolRunInput=serde_json::from_value(run.input)?;
            if run.workflow_name!=crate::tools::workflow::start::workflow_tool_run_workflow_id() || input.session.id!=step.run_id || input.task_id.as_ref()!=Some(&delivery.task_id) || input.call_id!=delivery.hook_payload.call_id || input.tool_name!=delivery.hook_payload.subagent_name {return Err(invalid());}
            let steps=step.engine.store().list_steps(child).await?;
            let mut markers=steps.iter().filter(|s|s.step_name=="recordNativeTaskQuestionResolution"&&s.status==adam_workflow::StepStatus::Completed&&s.input==marker_input&&s.output.as_ref()==Some(&marker_input));
            let Some(marker)=markers.next() else{return Ok(JsonValue::Null);};if markers.next().is_some(){return Err(invalid());}
            let ack=SessionCompletedSource{proof:None,step_id:marker.step_id.clone(),input:marker.input.clone(),output:marker.output.clone().ok_or_else(|| invalid())?};
            let mut events=Vec::new();let mut after=0;
            while after<run.event_count {
                let mut page=step.engine.store().list_events(child,after,256).await?;page.retain(|e|e.slot<=run.event_count);
                if page.is_empty(){return Err(invalid());}after=page.last().ok_or_else(|| invalid())?.slot;events.extend(page);
            }
            super::delivery_state::verify_completed(child,&ack,&steps,&events)?;
            Ok(serde_json::json!({"facts":facts,"interactions":interactions,"nativeAck":ack}))
        }.await;
        result.map_err(super::delivery_publication::step_error)
    }).await?;
    if observed.is_null() {
        return Ok(());
    }
    // The second native step retains the exact completed observation before appending facts.
    workflow
        .step(
            "publishNativeTaskQuestionResolution",
            observed,
            |step, input| async move {
                let result =
                    async {
                        let state = DeliveryState::load(step.engine.store(), &step.run_id)
                            .await?
                            .ok_or_else(|| invalid())?;
                        let mut observed = state.steps.iter().filter(|s| {
                            s.step_name == "observeNativeTaskQuestionResolution"
                                && s.status == adam_workflow::StepStatus::Completed
                                && s.output.as_ref() == Some(&input)
                        });
                        let source = observed.next().ok_or_else(|| invalid())?;
                        if observed.next().is_some() {
                            return Err(invalid());
                        }
                        let source = SessionCompletedSource {
                            proof: None,
                            step_id: source.step_id.clone(),
                            input: source.input.clone(),
                            output: input.clone(),
                        };
                        let interactions: Vec<adam_workflow::store::SessionTerminalInteraction> =
                            serde_json::from_value(input["interactions"].clone())?;
                        if interactions.iter().all(|i| {
                            state.terminal.interactions.iter().any(|prior| {
                                prior.interaction_id == i.interaction_id && prior.settled
                            })
                        }) {
                            return Ok(JsonValue::Null);
                        }
                        let facts = serde_json::from_value(input["facts"].clone())?;
                        super::delivery_publication::publish(
                            &step,
                            &input,
                            0,
                            adam_workflow::store::SessionTerminalDelta {
                                interactions,
                                ..Default::default()
                            },
                            facts,
                            vec![source],
                        )
                        .await?
                        .ok_or_else(|| invalid())?;
                        Ok(JsonValue::Null)
                    }
                    .await;
                result.map_err(super::delivery_publication::step_error)
            },
        )
        .await?;
    Ok(())
}

/// A completed parent proxy source is only a selector for the task owner's original question.
pub(crate) async fn observe_questions(
    workflow: &adam_workflow::WorkflowCtx,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<(JsonValue, JsonValue)> {
    use adam_workflow::store::SessionCompletedSource;
    let admission: crate::child_session_runtime::NativeRelayAdmission =
        serde_json::from_value(recorded["relayAdmission"].clone())?;
    if !admission
        .requests
        .iter()
        .any(|r| r.route.request_owner.is_none() && r.route.task_id.is_some())
    {
        return Ok((original.clone(), recorded.clone()));
    }
    let source = SessionCompletedSource {
        proof: None,
        step_id: recorded["nativeStepId"]
            .as_str()
            .ok_or_else(|| invalid())?
            .into(),
        input: original.clone(),
        output: recorded.clone(),
    };
    let original = serde_json::to_value(source)?;
    let observed=workflow.step("observeNativeTaskQuestions",original.clone(),|step,input|async move {
        let result=async {
            let source:SessionCompletedSource=serde_json::from_value(input)?;
            super::delivery_state::verify_relay_source(&step,&source,&["runProxySubagentEvent","emitRecordedTaskInputRequest"]).await?;
            let mut admission:crate::child_session_runtime::NativeRelayAdmission=serde_json::from_value(source.output["relayAdmission"].clone())?;
            let state=DeliveryState::load(step.engine.store(),&step.run_id).await?.ok_or_else(|| invalid())?;
            let mut requests=Vec::new();let mut proofs=Vec::new();
            for request in admission.requests {
                if request.route.request_owner.is_some() || request.route.task_id.is_none() {requests.push(request);continue;}
                let Some(owner)=request_owner(&state,&request,true)? else{continue;};
                let source: (String,String,Option<String>)=serde_json::from_str(request.route.input_source.as_ref().ok_or_else(|| invalid())?)?;
                let child=&source.1;
                let run=step.engine.store().get_run(child).await?;
                let input:crate::tools::workflow::WorkflowToolRunInput=serde_json::from_value(run.input)?;
                if run.workflow_name!=crate::tools::workflow::start::workflow_tool_run_workflow_id() || input.session.id!=step.run_id || input.task_id.as_ref()!=Some(&owner.task_id) || input.call_id!=request.request.action.call_id {return Err(invalid());}
                let mut native_request=request.request.clone();native_request.request_id=request.route.child_request_id.clone().ok_or_else(|| invalid())?;
                let expected=serde_json::json!({"taskId":owner.task_id,"request":native_request});
                let steps=step.engine.store().list_steps(child).await?;
                let mut markers=steps.iter().filter(|s|s.step_name=="recordNativeTaskQuestionOpened"&&s.status==adam_workflow::StepStatus::Completed&&s.input==expected&&s.output.as_ref()==Some(&expected));
                let Some(marker)=markers.next() else{continue;};if markers.next().is_some(){return Err(invalid());}
                let native=SessionCompletedSource{proof:None,step_id:marker.step_id.clone(),input:marker.input.clone(),output:marker.output.clone().ok_or_else(|| invalid())?};
                let mut events=Vec::new();let mut after=0;
                while after<run.event_count {let mut page=step.engine.store().list_events(child,after,256).await?;page.retain(|e|e.slot<=run.event_count);if page.is_empty(){return Err(invalid());}after=page.last().ok_or_else(|| invalid())?.slot;events.extend(page);}
                super::delivery_state::verify_completed(child,&native,&steps,&events)?;
                proofs.push(serde_json::json!({"runId":child,"source":native}));requests.push(request);
            }
            admission.requests=requests;
            Ok(serde_json::json!({"nativeStepId":step.step_id,"relayAdmission":admission,"originalSource":source,"taskSources":proofs}))
        }.await;
        result.map_err(super::delivery_publication::step_error)
    }).await?;
    Ok((original, observed))
}

/// Check the current task owner's immutable ACK before an existing proxy callback can retire
/// its prompt. A copied notification is lookup data, even when every visible ID agrees.
pub(crate) async fn allows_answer(
    step: &adam_workflow::StepCtx,
    delivery: &adam_protocol::TaskAuthorizationEventDelivery,
) -> SessionResult<bool> {
    let adam_protocol::SubagentAuthorizationEvent::InputResolved(resolved) =
        &delivery.hook_payload.event
    else {
        return Ok(true);
    };
    if !resolved
        .resolutions
        .iter()
        .any(|r| r.kind == adam_protocol::InputRequestKind::Question)
    {
        return Ok(true);
    }
    let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await? else {
        return Ok(true);
    };
    let mut owned = false;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        if let SourceDetail::TaskStarted { entry, .. } = &binding.detail
            && let adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry) =
                entry.as_ref()
            && entry.task.task_id == delivery.task_id
            && entry.address.run_id == delivery.hook_payload.child_session_id
        {
            owned = true;
        }
    }
    if !owned {
        return Ok(true);
    }
    let child = &delivery.hook_payload.child_session_id;
    let run = step.engine.store().get_run(child).await?;
    let expected = serde_json::json!({"taskId":delivery.task_id,"event":delivery.hook_payload});
    let steps = step.engine.store().list_steps(child).await?;
    let mut markers = steps.iter().filter(|s| {
        s.step_name == "recordNativeTaskQuestionResolution"
            && s.status == adam_workflow::StepStatus::Completed
            && s.input == expected
            && s.output.as_ref() == Some(&expected)
    });
    let Some(marker) = markers.next() else {
        return Ok(false);
    };
    if markers.next().is_some() {
        return Err(invalid());
    }
    let source = adam_workflow::store::SessionCompletedSource {
        proof: None,
        step_id: marker.step_id.clone(),
        input: marker.input.clone(),
        output: marker.output.clone().ok_or_else(|| invalid())?,
    };
    let mut events = Vec::new();
    let mut after = 0;
    while after < run.event_count {
        let mut page = step.engine.store().list_events(child, after, 256).await?;
        page.retain(|e| e.slot <= run.event_count);
        if page.is_empty() {
            return Err(invalid());
        }
        after = page.last().ok_or_else(|| invalid())?.slot;
        events.extend(page);
    }
    super::delivery_state::verify_completed(child, &source, &steps, &events)?;
    Ok(true)
}
