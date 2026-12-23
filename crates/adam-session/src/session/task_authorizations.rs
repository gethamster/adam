//! Current task sign-ins follow the actual workflow owner's authorization reports.
use super::delivery_state::{DeliveryState, SourceDetail, invalid};
use super::task_interactions::Owner;
use crate::error::SessionResult;
use adam_protocol::{JsonValue, SubagentAuthorizationEvent, TaskAuthorizationEventDelivery};
use adam_workflow::store::{SessionCompletedSource, SessionJournalRecord, SessionTerminalDelta};
use adam_workflow::{StepCtx, StepStatus, WorkflowCtx};

fn coordinates(event: &SubagentAuthorizationEvent) -> Option<(&str, &str, u64, u64)> {
    let (id, turn, sequence, index) = match event {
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
    (!id.is_empty()).then_some((id, turn, sequence, index))
}

fn owner(
    state: &DeliveryState,
    delivery: &TaskAuthorizationEventDelivery,
) -> SessionResult<Option<(Owner, bool)>> {
    if !matches!(
        delivery.hook_payload.event,
        SubagentAuthorizationEvent::AuthorizationRequired(_)
            | SubagentAuthorizationEvent::AuthorizationCompleted(_)
    ) {
        return Ok(None);
    }
    let mut found = None;
    let mut ended = false;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        match &binding.detail {
            SourceDetail::TaskEnded { task_id } if task_id == &delivery.task_id => ended = true,
            SourceDetail::TaskStarted { entry, run_input } => {
                let adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(entry) =
                    entry.as_ref()
                else {
                    return Err(invalid());
                };
                if entry.task.task_id != delivery.task_id
                    || entry.address.run_id != delivery.hook_payload.child_session_id
                {
                    continue;
                }
                let (_, turn, sequence, index) =
                    coordinates(&delivery.hook_payload.event).ok_or_else(|| invalid())?;
                let body = crate::tools::workflow::body::create_workflow_body_ref(
                    run_input,
                    &entry.address.run_id,
                );
                if found.is_some()
                    || delivery.hook_payload.input_source.is_some()
                    || delivery.hook_payload.call_id != body.call_id
                    || delivery.hook_payload.subagent_name != body.tool_name
                    || turn != body.turn_id
                    || sequence != body.sequence
                    || index != body.step_index
                {
                    return Err(invalid());
                }
                found = Some(Owner {
                    task_id: delivery.task_id.clone(),
                    turn_id: super::delivery_state::relay_owner_turn(state, &entry.origin.turn_id)?
                        .ok_or_else(|| invalid())?,
                });
            }
            _ => {}
        }
    }
    Ok(found.map(|owner| (owner, ended)))
}

async fn native_source(
    step: &StepCtx,
    delivery: &TaskAuthorizationEventDelivery,
) -> SessionResult<Option<SessionCompletedSource>> {
    let child = &delivery.hook_payload.child_session_id;
    let run = step.engine.store().get_run(child).await?;
    let cut = run.event_count;
    let input: crate::tools::workflow::WorkflowToolRunInput = serde_json::from_value(run.input)?;
    if run.workflow_name != crate::tools::workflow::start::workflow_tool_run_workflow_id()
        || input.session.id != step.run_id
        || input.task_id.as_ref() != Some(&delivery.task_id)
        || input.call_id != delivery.hook_payload.call_id
        || input.tool_name != delivery.hook_payload.subagent_name
    {
        return Err(invalid());
    }
    let expected = serde_json::json!({"taskId":delivery.task_id,"event":delivery.hook_payload});
    let steps = step.engine.store().list_steps(child).await?;
    let mut markers = steps.iter().filter(|s| {
        s.step_name == "recordNativeTaskAuthorizationEvent"
            && s.status == StepStatus::Completed
            && s.input == expected
            && s.output.as_ref() == Some(&expected)
    });
    let Some(marker) = markers.next() else {
        return Ok(None);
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
    while after < cut {
        let mut page = step.engine.store().list_events(child, after, 256).await?;
        page.retain(|event| event.slot <= cut);
        if page.is_empty() {
            return Err(invalid());
        }
        after = page.last().ok_or_else(|| invalid())?.slot;
        events.extend(page);
    }
    super::delivery_state::verify_completed(child, &source, &steps, &events)?;
    Ok(Some(source))
}

/// Visible IDs select native evidence; they cannot replace the provider's completion report.
pub(crate) async fn allows(
    step: &StepCtx,
    delivery: &TaskAuthorizationEventDelivery,
) -> SessionResult<bool> {
    if !matches!(
        delivery.hook_payload.event,
        SubagentAuthorizationEvent::AuthorizationRequired(_)
            | SubagentAuthorizationEvent::AuthorizationCompleted(_)
    ) {
        return Ok(true);
    }
    let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await? else {
        return Ok(true);
    };
    let ended = match owner(&state, delivery) {
        Ok(Some((_, ended))) => ended,
        Ok(None) => return Ok(true),
        Err(_) => return Ok(false),
    };
    if ended
        && matches!(
            delivery.hook_payload.event,
            SubagentAuthorizationEvent::AuthorizationRequired(_)
        )
    {
        return Ok(false);
    }
    Ok(native_source(step, delivery).await?.is_some())
}

pub(crate) fn interaction_owner(state: &DeliveryState, id: &str) -> SessionResult<Option<Owner>> {
    let mut found = None;
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        for source in &binding.completed {
            let Some(value) = source.output.get("taskAuthorization") else {
                continue;
            };
            let delivery: TaskAuthorizationEventDelivery = serde_json::from_value(value.clone())?;
            if coordinates(&delivery.hook_payload.event).is_none_or(|(attempt, ..)| attempt != id) {
                continue;
            }
            if let Some((next, _)) = owner(state, &delivery)? {
                if found.as_ref().is_some_and(|prior| prior != &next) {
                    return Err(invalid());
                }
                found = Some(next);
            }
        }
    }
    Ok(found)
}

pub(crate) async fn publish(
    workflow: &WorkflowCtx,
    original: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    let delivery: TaskAuthorizationEventDelivery =
        serde_json::from_value(original["delivery"].clone())?;
    if coordinates(&delivery.hook_payload.event).is_none()
        || recorded["nativeTaskResolutionRefused"] == true
    {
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
    let observed = workflow.step("observeNativeTaskAuthorization", serde_json::to_value(source)?, |step, input| async move {
        let result = async {
            let source:SessionCompletedSource = serde_json::from_value(input)?;
            super::delivery_state::verify_relay_source(&step, &source, &["acceptTaskAuthorizationEvent"]).await?;
            let delivery:TaskAuthorizationEventDelivery = serde_json::from_value(source.input["delivery"].clone())?;
            let state = DeliveryState::load(step.engine.store(), &step.run_id).await?.ok_or_else(|| invalid())?;
            let Some((owner, ended)) = owner(&state, &delivery)? else { return Ok(JsonValue::Null); };
            let Some(native) = native_source(&step, &delivery).await? else { return Ok(JsonValue::Null); };
            let (id, ..) = coordinates(&delivery.hook_payload.event).ok_or_else(|| invalid())?;
            let prior = state.terminal.interactions.iter().find(|i| i.interaction_id == id);
            let (fact, interaction) = match &delivery.hook_payload.event {
                SubagentAuthorizationEvent::AuthorizationRequired(data) => {
                    if ended || prior.is_some() { return Ok(JsonValue::Null); }
                    let mut shown = serde_json::json!({"interactionId":id,"subject":{"taskId":owner.task_id},"request":{"kind":"sign-in","prompt":data.description,"signIn":{"name":data.name,"attemptId":id}}});
                    if let Some(principal) = data.principal_id.as_ref().filter(|id| !id.is_empty()) { shown["audience"] = serde_json::json!({"principalIds":[principal]}); }
                    (super::task_interactions::fact("interaction.opened", &owner, shown)?, adam_workflow::store::SessionTerminalInteraction { interaction_id:id.into(), task_id:Some(owner.task_id.clone()), turn_id:owner.turn_id.clone(), settled:false })
                }
                SubagentAuthorizationEvent::AuthorizationCompleted(data) => {
                    let Some(prior) = prior else { return Ok(JsonValue::Null); };
                    if prior.task_id.as_ref() != Some(&owner.task_id) || prior.turn_id != owner.turn_id { return Err(invalid()); }
                    if prior.settled { return Ok(JsonValue::Null); }
                    let outcome = match data.outcome { adam_protocol::AuthorizationOutcome::Authorized => "accepted", adam_protocol::AuthorizationOutcome::Declined => "declined", adam_protocol::AuthorizationOutcome::TimedOut => "expired", adam_protocol::AuthorizationOutcome::Failed => "failed" };
                    (super::task_interactions::fact("interaction.settled", &owner, serde_json::json!({"interactionId":id,"outcome":outcome}))?, adam_workflow::store::SessionTerminalInteraction { settled:true, ..prior.clone() })
                }
                _ => return Ok(JsonValue::Null),
            };
            Ok(serde_json::json!({"fact":fact,"interaction":interaction,"taskAuthorization":delivery,"nativeSource":native}))
        }.await;
        result.map_err(super::delivery_publication::step_error)
    }).await?;
    if observed.is_null() {
        return Ok(());
    }
    workflow
        .step(
            "publishNativeTaskAuthorization",
            observed,
            |step, input| async move {
                let result = async {
                    let state = DeliveryState::load(step.engine.store(), &step.run_id)
                        .await?
                        .ok_or_else(|| invalid())?;
                    let mut observations = state.steps.iter().filter(|s| {
                        s.step_name == "observeNativeTaskAuthorization"
                            && s.status == StepStatus::Completed
                            && s.output.as_ref() == Some(&input)
                    });
                    let observation = observations.next().ok_or_else(|| invalid())?;
                    if observations.next().is_some() {
                        return Err(invalid());
                    }
                    let source = SessionCompletedSource {
                        proof: None,
                        step_id: observation.step_id.clone(),
                        input: observation.input.clone(),
                        output: input.clone(),
                    };
                    let interaction = serde_json::from_value(input["interaction"].clone())?;
                    super::delivery_publication::publish(
                        &step,
                        &input,
                        0,
                        SessionTerminalDelta {
                            interactions: vec![interaction],
                            ..Default::default()
                        },
                        vec![input["fact"].clone()],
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

/// The native terminal observation retains completions committed before its own terminal.
/// This closes the race between owner-view refresh and queued authorization notification.
pub(crate) async fn terminal_sources(
    step: &StepCtx,
    entry: &adam_tasks::workflow_tool_runs::BackgroundWorkflowToolRun,
    terminal: &SessionCompletedSource,
    steps: &[adam_workflow::Step],
    events: &[adam_workflow::Event],
) -> SessionResult<Vec<JsonValue>> {
    if !steps.iter().any(|s| {
        s.step_name == "recordNativeTaskAuthorizationEvent"
            && s.status == StepStatus::Completed
            && s.input["taskId"] == entry.task.task_id
    }) {
        return Ok(Vec::new());
    }
    let state = DeliveryState::load(step.engine.store(), &step.run_id)
        .await?
        .ok_or_else(|| invalid())?;
    let slot = |id: &str| -> SessionResult<Option<u64>> {
        let mut matches = events.iter().filter(|e| {
            e.correlation_id.as_deref() == Some(id)
                && matches!(e.data, adam_workflow::EventData::StepCompleted { .. })
        });
        let Some(event) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some() {
            return Err(invalid());
        }
        Ok(Some(event.slot))
    };
    let terminal_slot = slot(&terminal.step_id)?.ok_or_else(|| invalid())?;
    let mut result = Vec::new();
    for marker in steps.iter().filter(|s| {
        s.step_name == "recordNativeTaskAuthorizationEvent"
            && s.status == StepStatus::Completed
            && s.input["taskId"] == entry.task.task_id
    }) {
        let event: adam_protocol::SubagentAuthorizationEventHookPayload =
            serde_json::from_value(marker.input["event"].clone())?;
        if !matches!(
            event.event,
            SubagentAuthorizationEvent::AuthorizationCompleted(_)
        ) {
            continue;
        }
        // list_steps may already see a later completion outside the captured event cut.
        // That report cannot replace a withdrawal at this terminal boundary.
        let Some(marker_slot) = slot(&marker.step_id)? else {
            continue;
        };
        if marker_slot > terminal_slot {
            continue;
        }
        let delivery = TaskAuthorizationEventDelivery {
            task_id: entry.task.task_id.clone(),
            hook_payload: event,
            answer_receipts: Vec::new(),
        };
        let Some((_, _)) = owner(&state, &delivery)? else {
            return Err(invalid());
        };
        let source = SessionCompletedSource {
            proof: None,
            step_id: marker.step_id.clone(),
            input: marker.input.clone(),
            output: marker.output.clone().ok_or_else(|| invalid())?,
        };
        if source.input != source.output {
            return Err(invalid());
        }
        super::delivery_state::verify_completed(&entry.address.run_id, &source, steps, events)?;
        result.push(serde_json::json!({"delivery":delivery,"source":source}));
    }
    Ok(result)
}

pub(crate) fn terminal_outcome(
    state: &DeliveryState,
    task: &str,
    id: &str,
    sources: &JsonValue,
) -> SessionResult<Option<&'static str>> {
    if sources.is_null() {
        return Ok(None);
    }
    let sources = sources.as_array().ok_or_else(|| invalid())?;
    if sources.is_empty() || interaction_owner(state, id)?.is_none() {
        return Ok(None);
    }
    let mut found = None;
    for value in sources {
        let delivery: TaskAuthorizationEventDelivery =
            serde_json::from_value(value["delivery"].clone())?;
        let source: SessionCompletedSource = serde_json::from_value(value["source"].clone())?;
        if delivery.task_id != task
            || source.input != serde_json::json!({"taskId":task,"event":delivery.hook_payload})
            || source.output != source.input
        {
            return Err(invalid());
        }
        let Some((owner, _)) = owner(state, &delivery)? else {
            return Err(invalid());
        };
        if owner.task_id != task {
            return Err(invalid());
        }
        let SubagentAuthorizationEvent::AuthorizationCompleted(data) = &delivery.hook_payload.event
        else {
            return Err(invalid());
        };
        if data.attempt_id.as_deref() != Some(id) {
            continue;
        }
        if found
            .replace(match data.outcome {
                adam_protocol::AuthorizationOutcome::Authorized => "accepted",
                adam_protocol::AuthorizationOutcome::Declined => "declined",
                adam_protocol::AuthorizationOutcome::TimedOut => "expired",
                adam_protocol::AuthorizationOutcome::Failed => "failed",
            })
            .is_some()
        {
            return Err(invalid());
        }
    }
    Ok(found)
}
