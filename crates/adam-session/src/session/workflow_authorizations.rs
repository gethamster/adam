//! Own blocking-workflow sign-ins bind their native report to the admitted call before ACK.
use super::delivery_state::{DeliveryState, SourceDetail, invalid, verify_completed};
use crate::error::SessionResult;
use adam_protocol::{
    JsonValue, SubagentAuthorizationEvent, SubagentAuthorizationEventHookPayload,
    WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_workflow::store::{
    SessionCompletedSource, SessionJournalRecord, SessionTerminalDelta, SessionTerminalInteraction,
};
use adam_workflow::{StepCtx, StepStatus, WorkflowCtx};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Owner {
    pub(super) call_id: String,
    pub(super) turn_id: String,
}
pub(super) fn coordinates(event: &SubagentAuthorizationEvent) -> Option<(&str, &str, u64, u64)> {
    let (attempt, turn, sequence, index) = match event {
        SubagentAuthorizationEvent::AuthorizationRequired(data) => (
            data.attempt_id.as_deref()?,
            data.turn_id.as_str(),
            data.sequence,
            data.step_index,
        ),
        SubagentAuthorizationEvent::AuthorizationCompleted(data) => (
            data.attempt_id.as_deref()?,
            data.turn_id.as_str(),
            data.sequence,
            data.step_index,
        ),
        _ => return None,
    };
    (!attempt.is_empty()).then_some((attempt, turn, sequence, index))
}
pub(super) fn owned_input(
    state: &DeliveryState,
    call: &str,
) -> SessionResult<Option<crate::tools::workflow::WorkflowToolRunInput>> {
    let mut found = None;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        if let SourceDetail::WorkflowStarted { call_id, input } =
            &state.source_binding(record)?.detail
        {
            if call_id != call {
                continue;
            }
            if found.replace(input.as_ref().clone()).is_some() {
                return Err(invalid());
            }
        }
    }
    Ok(found)
}
pub(super) fn completed(state: &DeliveryState, id: &str) -> SessionResult<SessionCompletedSource> {
    let s = state
        .steps
        .iter()
        .find(|s| s.step_id == id && s.status == StepStatus::Completed)
        .ok_or_else(|| invalid())?;
    let source = SessionCompletedSource {
        proof: None,
        step_id: s.step_id.clone(),
        input: s.input.clone(),
        output: s.output.clone().ok_or_else(|| invalid())?,
    };
    verify_completed(
        &state.terminal.session_run_id,
        &source,
        &state.steps,
        &state.events,
    )?;
    Ok(source)
}
async fn observe(
    step: &StepCtx,
    message: &WorkflowToolRunRequestMessage,
    state: &DeliveryState,
) -> SessionResult<Option<JsonValue>> {
    let WorkflowToolRequest::Authorization { event } = &message.request else {
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    };
    if !matches!(
        event.event,
        SubagentAuthorizationEvent::AuthorizationRequired(_)
            | SubagentAuthorizationEvent::AuthorizationCompleted(_)
    ) {
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    }
    let Some(input) = owned_input(state, &event.call_id)? else {
        return Ok(Some(serde_json::json!({"kind":"legacy"})));
    };
    let Some((attempt, turn, sequence, index)) = coordinates(&event.event) else {
        return Ok(None);
    };
    let expected =
        crate::tools::workflow::body::create_workflow_body_ref(&input, &event.child_session_id);
    if message.from != expected
        || message.input_source.is_some()
        || message.request_owner.is_some()
        || message.request_coordinates.is_some()
        || event.input_source.is_some()
        || event.call_id != input.call_id
        || event.subagent_name != input.tool_name
        || turn != expected.turn_id
        || sequence != expected.sequence
        || index != expected.step_index
        || input.execution != adam_protocol::WorkflowToolExecution::Blocking
        || input.task_id.is_some()
    {
        return Ok(None);
    }
    let declared = serde_json::to_value(&input)?;
    let starts = state
        .steps
        .iter()
        .filter(|s| {
            s.step_name == "startWorkflowToolRun"
                && s.status == StepStatus::Completed
                && s.input == declared
                && s.output.as_ref() == Some(&serde_json::json!(event.child_session_id))
        })
        .collect::<Vec<_>>();
    let [start] = starts.as_slice() else {
        return if starts.is_empty() {
            Ok(None)
        } else {
            Err(invalid())
        };
    };
    let start = completed(state, &start.step_id)?;
    let run = step.engine.store().get_run(&event.child_session_id).await?;
    let cut = run.event_count;
    if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || run.input != declared
    {
        return Ok(None);
    }
    let native = serde_json::json!({"from":message.from,"replyTo":message.reply_to,"event":event});
    let steps = step
        .engine
        .store()
        .list_steps(&event.child_session_id)
        .await?;
    let markers = steps
        .iter()
        .filter(|s| {
            s.step_name == "recordNativeWorkflowAuthorizationEvent"
                && s.status == StepStatus::Completed
                && s.input == native
                && s.output.as_ref() == Some(&native)
        })
        .collect::<Vec<_>>();
    let [marker] = markers.as_slice() else {
        return if markers.is_empty() {
            Ok(None)
        } else {
            Err(invalid())
        };
    };
    let source = SessionCompletedSource {
        proof: None,
        step_id: marker.step_id.clone(),
        input: marker.input.clone(),
        output: marker.output.clone().ok_or_else(|| invalid())?,
    };
    let mut events = Vec::new();
    let mut after = 0;
    while after < cut {
        let mut page = step
            .engine
            .store()
            .list_events(&event.child_session_id, after, 256)
            .await?;
        page.retain(|e| e.slot <= cut);
        if page.is_empty() {
            return Err(invalid());
        }
        after = page.last().ok_or_else(|| invalid())?.slot;
        events.extend(page);
    }
    verify_completed(&event.child_session_id, &source, &steps, &events)?;
    let turn_id = super::delivery_state::relay_owner_turn(state, &expected.turn_id)?
        .ok_or_else(|| invalid())?;
    let mut ended = false;
    for record in state.records.iter() {
        if let SessionJournalRecord::Publication(record) = record {
            ended |= matches!(&state.source_binding(record)?.detail,SourceDetail::WorkflowEnded{call_id} if call_id==&input.call_id);
        }
    }
    if ended
        && matches!(
            event.event,
            SubagentAuthorizationEvent::AuthorizationRequired(_)
        )
    {
        return Ok(None);
    }
    Ok(Some(
        serde_json::json!({"kind":"admitted","hookPayload":event,"owner":Owner{call_id:input.call_id,turn_id},"nativeSource":source,"startSource":start,"attemptId":attempt}),
    ))
}

/// A public envelope selects a native report, including its original private acknowledgement.
pub(crate) async fn admit(
    workflow: &WorkflowCtx,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<bool> {
    let result = workflow
        .step(
            "admitNativeWorkflowAuthorization",
            serde_json::to_value(message)?,
            |step, input| async move {
                let result = async {
                    let message: WorkflowToolRunRequestMessage = serde_json::from_value(input)?;
                    let Some(state) =
                        DeliveryState::load(step.engine.store(), &step.run_id).await?
                    else {
                        return Ok(serde_json::json!({"kind":"legacy"}));
                    };
                    // A malformed selector is refused without invoking or acknowledging its claimed owner.
                    Ok(match observe(&step, &message, &state).await? {
                        Some(value) => value,
                        None => serde_json::json!({"kind":"refused"}),
                    })
                }
                .await;
                result.map_err(super::delivery_publication::step_error)
            },
        )
        .await?;
    Ok(result["kind"] != "refused")
}

pub(crate) async fn publish(
    workflow: &WorkflowCtx,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    if !matches!(
        original["hookPayload"]["event"]["type"].as_str(),
        Some("authorization.required" | "authorization.completed")
    ) {
        return Ok(());
    }
    let event: SubagentAuthorizationEventHookPayload =
        serde_json::from_value(original["hookPayload"].clone())?;
    if coordinates(&event.event).is_none() {
        return Ok(());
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
    let observed=workflow.step("observeNativeWorkflowAuthorization",serde_json::to_value(source)?,|step,input|async move {
        let result=async {
            let proxy:SessionCompletedSource=serde_json::from_value(input)?;
            super::delivery_state::verify_relay_source(&step,&proxy,&["runProxySubagentEvent"]).await?;
            let event:SubagentAuthorizationEventHookPayload=serde_json::from_value(proxy.input["hookPayload"].clone())?;
            let Some((id,..))=coordinates(&event.event) else{return Ok(JsonValue::Null);};
            let state=DeliveryState::load(step.engine.store(),&step.run_id).await?.ok_or_else(|| invalid())?;
            let admission=state.steps.iter().find(|s|matches!(s.step_name.as_str(),"admitNativeWorkflowAuthorization"|"admitNativeNestedWorkflowAuthorization")&&s.status==StepStatus::Completed&&s.output.as_ref().is_some_and(|o|o["kind"]=="admitted"&&o["hookPayload"]==proxy.input["hookPayload"]));
            let Some(admission)=admission else{return Ok(JsonValue::Null);};
            let admission=completed(&state,&admission.step_id)?;
            let owner:Owner=serde_json::from_value(admission.output["owner"].clone())?;
            let prior=state.terminal.interactions.iter().find(|i|i.interaction_id==id);
            let (data,interaction)=match &event.event {
                SubagentAuthorizationEvent::AuthorizationRequired(data)=>{
                    if prior.is_some(){return Ok(JsonValue::Null);}
                    if !state.terminal.turns.iter().any(|t|t.turn_id==owner.turn_id&&!t.settled){return Err(invalid());}
                    let mut shown=serde_json::json!({"interactionId":id,"subject":{"callId":owner.call_id},"request":{"kind":"sign-in","prompt":data.description,"signIn":{"name":data.name,"attemptId":id}}});
                    if let Some(principal)=data.principal_id.as_ref().filter(|p|!p.is_empty()){shown["audience"]=serde_json::json!({"principalIds":[principal]});}
                    (shown,SessionTerminalInteraction{interaction_id:id.into(),task_id:None,turn_id:owner.turn_id.clone(),settled:false})
                }
                SubagentAuthorizationEvent::AuthorizationCompleted(data)=>{
                    let Some(prior)=prior else{return Ok(JsonValue::Null);};
                    if prior.turn_id!=owner.turn_id||prior.task_id.is_some(){return Err(invalid());}
                    if prior.settled{return Ok(JsonValue::Null);}
                    let outcome=match data.outcome{adam_protocol::AuthorizationOutcome::Authorized=>"accepted",adam_protocol::AuthorizationOutcome::Declined=>"declined",adam_protocol::AuthorizationOutcome::TimedOut=>"expired",adam_protocol::AuthorizationOutcome::Failed=>"failed"};
                    (serde_json::json!({"interactionId":id,"outcome":outcome}),SessionTerminalInteraction{settled:true,..prior.clone()})
                }
                _=>return Ok(JsonValue::Null),
            };
            let kind=if interaction.settled{"interaction.settled"}else{"interaction.opened"};
            let fact=serde_json::to_value(adam_protocol::SessionRecord{record_type:kind.into(),scope:Some(adam_protocol::SessionScope{turn_id:Some(owner.turn_id),..Default::default()}),data})?;
            Ok(serde_json::json!({"fact":fact,"interaction":interaction,"admission":admission,"proxy":proxy}))
        }.await;
        result.map_err(super::delivery_publication::step_error)
    }).await?;
    if observed.is_null() {
        return Ok(());
    }
    workflow
        .step(
            "publishNativeWorkflowAuthorization",
            observed,
            |step, input| async move {
                let result = async {
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let sources = state
                        .steps
                        .iter()
                        .filter(|s| {
                            s.step_name == "observeNativeWorkflowAuthorization"
                                && s.status == StepStatus::Completed
                                && s.output.as_ref() == Some(&input)
                        })
                        .collect::<Vec<_>>();
                    let [source] = sources.as_slice() else {
                        return Err(invalid());
                    };
                    let source = completed(&state, &source.step_id)?;
                    let interaction: SessionTerminalInteraction =
                        serde_json::from_value(input["interaction"].clone())?;
                    let opening = !interaction.settled;
                    let turn_id = interaction.turn_id.clone();
                    let mut delta = SessionTerminalDelta {
                        interactions: vec![interaction],
                        ..Default::default()
                    };
                    let mut facts = vec![input["fact"].clone()];
                    if opening {
                        super::delivery_settlement::pause_relay_intakes(
                            &state, &turn_id, &mut delta, &mut facts,
                        )?;
                    }
                    super::delivery_publication::publish(
                        &step,
                        &input,
                        0,
                        delta,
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
