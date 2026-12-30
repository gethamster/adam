//! Settlement is a sibling operation after actual native StepCompleted, never an event ACK.
use super::delivery_publication::{fact, publish, publish_from, settlement_fact, step_error};
use super::delivery_state::{DeliveryState, SourceBinding, SourceDetail, invalid};
use super::turn_step_types::{DurableStepAction, DurableStepResult};
use crate::error::SessionResult;
use adam_protocol::{DeliveryOutcome, JsonValue, StreamEventBody};
use adam_workflow::store::{
    SessionCompletedSource, SessionDeliverySettlement, SessionJournalRecord, SessionReplyPart,
    SessionTerminalDelta, SessionTerminalOutcome, SessionTerminalReady, SessionTerminalTurn,
    SessionTurnOutcome, SessionTurnSettlement,
};
use adam_workflow::{StepStatus, WorkflowCtx};

pub(crate) async fn settle_completed(
    workflow: &WorkflowCtx,
    enabled: bool,
    source: SessionCompletedSource,
) -> SessionResult<()> {
    if !enabled {
        return Ok(());
    }
    let input = serde_json::to_value(&source)?;
    workflow
        .step(
            "settleSessionDeliveries",
            input,
            move |step, input| async move {
                let source: SessionCompletedSource = serde_json::from_value(input.clone())
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                let result = super::turn_step_codec::result_metadata(&source.output).map_err(step_error)?;
                // Continuing work only needs this step's new events. Account steps with no
                // pending user-facing outcome now, rather than retaining every tool step until
                // the turn pauses. Pending reply/decision content remains selected until used.
                if matches!(result.action, DurableStepAction::Done { .. }) { return Ok(JsonValue::Null); }
                let continuing = matches!(result.action,
                    DurableStepAction::Continue | DurableStepAction::Steered)
                    || matches!(&result.action, DurableStepAction::Park { pending, settled: None }
                        if pending.pending_coordination_call_ids.as_ref().is_some_and(|ids| !ids.is_empty()));
                let Some(state) = DeliveryState::load_selected(step.engine.store(), &step.run_id, std::slice::from_ref(&source.step_id), !continuing)
                    .await
                    .map_err(step_error)?
                else {
                    return Err(adam_workflow::StepError::fatal(
                        "Native Session baseline is missing.",
                    ));
                };
                state.verify_completed(&source)
                .map_err(step_error)?;
                if continuing {
                    publish_from(&state, &step, &input, 0, SessionTerminalDelta::default(), Vec::new(), vec![source])
                        .await.map_err(step_error)?;
                    return Ok(JsonValue::Null);
                }
                let sources = completed_turn_sources(&state, &source).map_err(step_error)?;
                let (delta, facts) =
                    live_transition(&state, &source, &sources, &result).map_err(step_error)?;
                if !facts.is_empty() {
                    publish(&step, &input, 0, delta, facts, sources)
                        .await
                        .map_err(step_error)?;
                }
                Ok(JsonValue::Null)
            },
        )
        .await?;
    Ok(())
}

fn completed_turn_sources(
    state: &DeliveryState,
    current: &SessionCompletedSource,
) -> SessionResult<Vec<SessionCompletedSource>> {
    let run_id = &state.terminal.session_run_id;
    let current_step = state
        .steps
        .iter()
        .find(|step| step.step_id == current.step_id)
        .ok_or_else(|| invalid())?;
    let completed_slot = |source: &SessionCompletedSource| {
        state
            .events
            .iter()
            .find_map(|event| {
                (event.run_id == *run_id
                    && event.correlation_id.as_deref() == Some(source.step_id.as_str())
                    && matches!(&event.data, adam_workflow::EventData::StepCompleted { .. }))
                .then_some(event.slot)
            })
            .ok_or_else(|| invalid())
    };
    let current_slot = completed_slot(current)?;
    let mut owners = state.terminal.turns.iter().filter(|turn| !turn.settled);
    let Some(owner) = owners.next() else {
        state.verify_completed(current)?;
        return Ok(vec![
            state
                .sources
                .iter()
                .find(|s| s.step.step_id == current.step_id)
                .map(|s| s.compact())
                .unwrap_or_else(|| current.clone()),
        ]);
    };
    if owners.next().is_some() {
        return Err(invalid());
    }
    let mut accounted = state
        .accounted_sources
        .iter()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    let mut source_owners =
        std::collections::BTreeMap::<String, std::collections::HashSet<Option<String>>>::new();
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        accounted.extend(
            binding
                .completed
                .iter()
                .map(|source| source.step_id.clone()),
        );
        if let SourceDetail::Normalized { owner_turn, .. } = &binding.detail {
            let Some(native) = state.steps.iter().find(|step| {
                step.run_id == *run_id
                    && step.step_id == binding.publisher_step_id
                    && step.status == StepStatus::Completed
                    && step.attempt == record.receipt.committed_attempt
                    && record.key.attempt == Some(step.attempt)
            }) else {
                continue;
            };
            source_owners
                .entry(native.step_id.clone())
                .or_default()
                .insert(owner_turn.clone());
        }
    }
    let mut sources = Vec::new();
    for native in &state.steps {
        if native.step_id == current.step_id
            || accounted.contains(&native.step_id)
            || native.run_id != *run_id
            || native.status != StepStatus::Completed
            || native.step_name != current_step.step_name
        {
            continue;
        }
        let Some(owners) = source_owners.get(&native.step_id) else {
            continue;
        };
        if !owners.contains(&Some(owner.turn_id.clone())) {
            continue;
        }
        if owners.len() != 1 {
            return Err(invalid());
        }
        let source = state
            .sources
            .iter()
            .find(|source| source.step.step_id == native.step_id)
            .map(|source| source.compact())
            .ok_or_else(|| invalid())?;
        let slot = completed_slot(&source)?;
        if slot >= current_slot {
            continue;
        }
        state.verify_completed(&source)?;
        sources.push((slot, source));
    }
    if let Some(owners) = source_owners.get(&current.step_id)
        && (owners.len() != 1 || !owners.contains(&Some(owner.turn_id.clone())))
    {
        return Err(invalid());
    }
    sources.push((
        current_slot,
        state
            .sources
            .iter()
            .find(|source| source.step.step_id == current.step_id)
            .map(|source| source.compact())
            .unwrap_or_else(|| current.clone()),
    ));
    sources.sort_by_key(|(slot, _)| *slot);
    Ok(sources.into_iter().map(|(_, source)| source).collect())
}

pub(super) fn normalized(
    state: &DeliveryState,
    source: &SessionCompletedSource,
    owner: Option<&str>,
) -> SessionResult<(
    Vec<adam_protocol::StreamEvent>,
    Vec<adam_harness::usage_handoff::SessionDeliveryDecision>,
    Vec<super::delivery_state::DeliveryOrigin>,
    Option<adam_harness::usage_handoff::SessionMaintenanceDecision>,
)> {
    if state.accounted_sources.contains(&source.step_id) {
        return Ok((Vec::new(), Vec::new(), Vec::new(), None));
    }
    let attempt = state
        .steps
        .iter()
        .find(|step| step.step_id == source.step_id)
        .ok_or_else(|| invalid())?
        .attempt;
    let mut events = Vec::new();
    let mut decisions = Vec::new();
    let mut skipped = Vec::new();
    let mut maintenance = None;
    for record in state.records.iter() {
        if let SessionJournalRecord::Publication(record) = record {
            if record.key.step_id != source.step_id || record.receipt.committed_attempt != attempt {
                continue;
            }
            let binding = state.source_binding(record)?;
            match &binding.detail {
                SourceDetail::Normalized {
                    event, owner_turn, ..
                } => {
                    if owner.is_none_or(|owner| owner_turn.as_deref() == Some(owner)) {
                        events.push(event.as_ref().clone());
                    }
                }
                SourceDetail::Maintenance { decision } => {
                    if maintenance.replace(decision.clone()).is_some() {
                        return Err(invalid());
                    }
                }
                SourceDetail::SkippedCarriers { origins, .. } => {
                    skipped.extend(origins.iter().cloned())
                }
                SourceDetail::Decisions {
                    decisions: incoming,
                } => decisions.extend(incoming.iter().cloned()),
                SourceDetail::Transition
                | SourceDetail::NativeWorkflowChild
                | SourceDetail::WorkflowStarted { .. }
                | SourceDetail::WorkflowEnded { .. }
                | SourceDetail::TaskStarted { .. }
                | SourceDetail::TaskEnded { .. }
                | SourceDetail::NativeCall { .. }
                | SourceDetail::ModelStarted { .. }
                | SourceDetail::ModelTerminals { .. }
                | SourceDetail::CallSuppressed { .. }
                | SourceDetail::CallAcknowledged { .. }
                | SourceDetail::CallCoverage { .. } => {}
            }
        }
    }
    Ok((events, decisions, skipped, maintenance))
}

fn parts_for(
    events: &[adam_protocol::StreamEvent],
    owner: &str,
) -> SessionResult<Vec<SessionReplyPart>> {
    let mut parts = Vec::new();
    for event in events {
        let id = event
            .meta
            .as_ref()
            .and_then(|meta| meta.id.clone())
            .ok_or_else(|| invalid())?;
        match &event.body {
            StreamEventBody::MessageCompleted(data) => {
                if let Some(text) = &data.message {
                    parts.push(SessionReplyPart::Text {
                        part_id: id,
                        turn_id: owner.into(),
                        text: text.clone(),
                    });
                }
            }
            StreamEventBody::ResultCompleted(data) => parts.push(SessionReplyPart::Result {
                part_id: id,
                turn_id: owner.into(),
                value: data.result.clone(),
            }),
            _ => {}
        }
    }
    Ok(parts)
}

fn part_facts(parts: &[SessionReplyPart]) -> SessionResult<Vec<JsonValue>> {
    parts
        .iter()
        .map(|part| match part {
            SessionReplyPart::Text {
                part_id,
                turn_id,
                text,
            } => fact(
                "content.completed",
                serde_json::json!({"partId":part_id,"kind":"text","phase":"reply","value":text}),
                Some(turn_id),
            ),
            SessionReplyPart::Result {
                part_id,
                turn_id,
                value,
            } => fact(
                "content.completed",
                serde_json::json!({"partId":part_id,"kind":"result","phase":"reply","value":value}),
                Some(turn_id),
            ),
        })
        .collect()
}

fn live_transition(
    state: &DeliveryState,
    source: &SessionCompletedSource,
    sources: &[SessionCompletedSource],
    result: &DurableStepResult,
) -> SessionResult<(SessionTerminalDelta, Vec<JsonValue>)> {
    let mut events = Vec::new();
    let mut gate_decisions = Vec::new();
    let mut skipped = Vec::new();
    let mut maintenance = None;
    for pending in &state.pending_outcomes {
        if !state
            .terminal
            .turns
            .iter()
            .any(|turn| !turn.settled && turn.turn_id == pending.owner)
        {
            return Err(invalid());
        }
        events.extend(pending.events.iter().cloned());
        gate_decisions.extend(pending.decisions.iter().cloned());
        skipped.extend(pending.skipped.iter().cloned());
        if let Some(next) = &pending.maintenance
            && maintenance.replace(next.clone()).is_some()
        {
            return Err(invalid());
        }
    }
    for source in sources {
        let (next_events, decisions, next_skipped, next_maintenance) =
            normalized(state, source, None)?;
        events.extend(next_events);
        gate_decisions.extend(decisions);
        skipped.extend(next_skipped);
        if let Some(next) = next_maintenance
            && maintenance.replace(next).is_some()
        {
            return Err(invalid());
        }
    }
    let paused = matches!(
        result.action,
        DurableStepAction::HeldQuestion { .. }
            | DurableStepAction::HeldApproval { .. }
            | DurableStepAction::HeldAuthorization { .. }
    ) || matches!(&result.action,DurableStepAction::Park{pending,settled:None} if pending.has_pending_input_batch || pending.has_pending_authorization);
    let mut cancelled = matches!(result.action, DurableStepAction::Cancelled);
    let mut delta = SessionTerminalDelta::default();
    let mut facts = Vec::new();
    let control = source
        .input
        .get("input")
        .and_then(|input| input.get("control"))
        .and_then(JsonValue::as_str);
    cancelled |= control == Some("clear");
    let control_origins: Vec<super::delivery_state::DeliveryOrigin> = source
        .input
        .get("input")
        .and_then(|input| input.get("deliveryOrigins"))
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let control_ids = state.origin_ids(&control_origins)?;
    for delivery in &state.terminal.deliveries {
        if !delivery.admitted || delivery.settlement.is_some() {
            continue;
        }
        let dropped = skipped.iter().any(|origin| {
            delivery.sources.iter().any(|source| match source {
                adam_workflow::store::SessionNativeSource::Initial {
                    event_id,
                    payload_ordinal,
                }
                | adam_workflow::store::SessionNativeSource::Inbox {
                    event_id,
                    payload_ordinal,
                    ..
                } => event_id == &origin.event_id && *payload_ordinal == origin.payload_index,
            })
        });
        if let Some(control) = control {
            if !control_ids.contains(&delivery.delivery_id)
                || !matches!(control, "clear" | "compact")
            {
                continue;
            }
        } else if delivery.consumed_turn.is_none() && !dropped {
            continue;
        }
        let selected = gate_decisions
            .iter()
            .filter(|decision| {
                decision.selector.as_ref().is_some_and(|selector| {
                    delivery.sources.iter().any(|source| match source {
                        adam_workflow::store::SessionNativeSource::Initial {
                            event_id,
                            payload_ordinal,
                        }
                        | adam_workflow::store::SessionNativeSource::Inbox {
                            event_id,
                            payload_ordinal,
                            ..
                        } => {
                            event_id == &selector.source_event_id
                                && *payload_ordinal == selector.payload_index
                        }
                    })
                })
            })
            .collect::<Vec<_>>();
        let no_native_response = delivery.kind == adam_workflow::SessionProjectionKind::Respond
            && selected.is_empty()
            && !has_relay_response(state, delivery)?;
        let mut outcome = if dropped || no_native_response {
            DeliveryOutcome::Ignored
        } else if control.is_some() {
            DeliveryOutcome::Applied
        } else if paused {
            DeliveryOutcome::AwaitingInput
        } else {
            DeliveryOutcome::Handled
        };
        let mut reason = None;
        for decision in selected {
            use adam_harness::usage_handoff::SessionDeliveryDecisionOutcome as Outcome;
            match &decision.outcome {
                Outcome::InputResolved {
                    outcome: adam_protocol::InputResolutionOutcome::Ignored,
                } => {
                    outcome = DeliveryOutcome::Ignored;
                    reason = Some("ignored-native-response".into());
                }
                Outcome::InputResolved {
                    outcome: adam_protocol::InputResolutionOutcome::Invalid,
                } => {
                    outcome = DeliveryOutcome::Refused;
                    reason = Some("invalid-native-response".into());
                }
                Outcome::ApprovalAdmitted { .. } => {
                    outcome = DeliveryOutcome::AwaitingInput;
                }
                Outcome::Ignored { reason: why } => {
                    outcome = DeliveryOutcome::Ignored;
                    reason = Some(why.clone());
                }
                Outcome::Refused { reason: why } => {
                    outcome = DeliveryOutcome::Refused;
                    reason = Some(why.clone());
                }
                _ => {
                    outcome = if paused {
                        DeliveryOutcome::AwaitingInput
                    } else {
                        DeliveryOutcome::Handled
                    };
                    reason = None;
                }
            }
        }
        let mut control_error = None;
        if let Some(control) = control {
            let observed = maintenance.as_ref().ok_or_else(|| invalid())?;
            let kind = match observed.kind {
                adam_harness::usage_handoff::SessionMaintenanceKind::Clear => "clear",
                adam_harness::usage_handoff::SessionMaintenanceKind::Compact => "compact",
            };
            if kind != control {
                return Err(invalid());
            }
            match &observed.outcome {
                adam_harness::usage_handoff::SessionMaintenanceOutcome::Applied => {
                    outcome = DeliveryOutcome::Applied
                }
                adam_harness::usage_handoff::SessionMaintenanceOutcome::Failed {
                    code,
                    message,
                } => {
                    outcome = DeliveryOutcome::Failed;
                    reason = Some(message.clone());
                    control_error = Some(adam_protocol::DeliveryErrorInfo::new(code, message));
                }
            }
        }
        let decision = SessionDeliverySettlement {
            delivery_id: delivery.delivery_id.clone(),
            outcome,
            turn_id: delivery.consumed_turn.clone(),
            reason,
            error: control_error,
        };
        facts.push(settlement_fact(&decision)?);
        delta.settled.push(decision);
    }
    for turn in state.terminal.turns.iter().filter(|turn| !turn.settled) {
        let parts = parts_for(&events, &turn.turn_id)?;
        facts.extend(part_facts(&parts)?);
        interaction_facts(
            state,
            result,
            &events,
            &gate_decisions,
            &turn.turn_id,
            &mut delta,
            &mut facts,
        )?;
        if paused {
            let awaiting = state
                .terminal
                .interactions
                .iter()
                .filter(|interaction| {
                    interaction.turn_id == turn.turn_id
                        && interaction.task_id.is_none()
                        && !interaction.settled
                })
                .chain(delta.interactions.iter().filter(|interaction| {
                    interaction.turn_id == turn.turn_id
                        && interaction.task_id.is_none()
                        && !interaction.settled
                }))
                .map(|interaction| serde_json::json!({"interactionId":interaction.interaction_id}))
                .collect::<Vec<_>>();
            facts.push(fact(
                "turn.paused",
                serde_json::json!({"turnId":turn.turn_id,"awaiting":awaiting}),
                Some(&turn.turn_id),
            )?);
        } else {
            let reply = parts
                .iter()
                .map(|part| match part {
                    SessionReplyPart::Text { part_id, .. }
                    | SessionReplyPart::Result { part_id, .. } => part_id.clone(),
                })
                .collect::<Vec<_>>();
            let mut data = serde_json::json!({"turnId":turn.turn_id,"outcome":if cancelled{"cancelled"}else{"completed"},"reply":reply});
            if let Some(error) = events.iter().find_map(|event| match &event.body {
                StreamEventBody::TurnFailed(error) => Some(error),
                _ => None,
            }) {
                data["outcome"] = serde_json::json!("failed");
                data["error"] = serde_json::json!({"code":error.code,"message":error.message});
            }
            facts.push(fact("turn.settled", data, Some(&turn.turn_id))?);
            delta.turns.push(SessionTerminalTurn {
                turn_id: turn.turn_id.clone(),
                settled: true,
            });
        }
    }
    Ok((delta, facts))
}

fn no_turn_finalizer_source(
    state: &DeliveryState,
    entry: &JsonValue,
) -> SessionResult<SessionCompletedSource> {
    if !state.terminal.turns.is_empty()
        || !state.terminal.interactions.is_empty()
        || state
            .terminal
            .deliveries
            .iter()
            .any(|delivery| delivery.consumed_turn.is_some())
        || state.steps.iter().any(|step| step.step_name == "turnStep")
    {
        return Err(invalid());
    }
    let run_id = &state.terminal.session_run_id;
    let entry_context = state
        .events
        .iter()
        .find_map(|event| {
            if event.run_id != *run_id || event.event_id != state.terminal.run_created_event_id {
                return None;
            }
            match &event.data {
                adam_workflow::EventData::RunCreated { input, .. } => {
                    input.get("serializedContext")?.as_object()
                }
                _ => None,
            }
        })
        .ok_or_else(|| invalid())?;
    if !super::delivery_publication::enabled(entry_context) {
        return Err(invalid());
    }
    let failed = entry.get("isError").and_then(JsonValue::as_bool) == Some(true);
    let name = if failed {
        "emitTerminalSessionFailure"
    } else {
        "emitTerminalSessionCompletion"
    };
    let mut found = None;
    for native in state.steps.iter().filter(|step| {
        step.run_id == *run_id && step.status == StepStatus::Completed && step.step_name == name
    }) {
        let context = native
            .input
            .get("serializedContext")
            .and_then(JsonValue::as_object)
            .ok_or_else(|| invalid())?;
        let turn_key = if failed { "turnId" } else { "turn" };
        if !native.input.get(turn_key).is_some_and(JsonValue::is_null)
            || !super::delivery_publication::enabled(context)
            || entry_context
                .iter()
                .any(|(key, value)| context.get(key) != Some(value))
            || context.get("eve.sessionId").and_then(JsonValue::as_str) != Some(run_id.as_str())
        {
            return Err(invalid());
        }
        let inbox: adam_protocol::inbox::SessionInboxAddress = serde_json::from_value(
            context
                .get("eve.sessionInbox")
                .cloned()
                .ok_or_else(|| invalid())?,
        )
        .map_err(|_| invalid())?;
        if inbox.session_id != *run_id {
            return Err(invalid());
        }
        let inbox_token = adam_protocol::inbox::session_inbox_hook_token(
            &adam_protocol::inbox::session_command_hook_token(&inbox.session_id),
        );
        if !state.events.iter().any(|event| event.run_id == *run_id && matches!(&event.data,
            adam_workflow::EventData::HookCreated { token, purpose: Some(adam_workflow::HookPurpose::SessionInbox), metadata: Some(metadata), is_system: true, is_webhook: false, .. }
            if token == &inbox_token && metadata.get("sessionId").and_then(JsonValue::as_str) == Some(run_id.as_str()))) {
            return Err(invalid());
        }
        let output = state
            .events
            .iter()
            .find_map(|event| {
                if event.run_id != *run_id
                    || event.correlation_id.as_deref() != Some(native.step_id.as_str())
                {
                    return None;
                }
                match &event.data {
                    adam_workflow::EventData::StepCompleted { result, .. } if result.is_null() => {
                        Some(result.clone())
                    }
                    _ => None,
                }
            })
            .ok_or_else(|| invalid())?;
        let source = SessionCompletedSource {
            proof: None,
            step_id: native.step_id.clone(),
            input: native.input.clone(),
            output,
        };
        state.verify_completed(&source)?;
        if found.replace(source).is_some() {
            return Err(invalid());
        }
    }
    found.ok_or_else(|| invalid())
}

pub(crate) async fn stage_terminal_ready(
    workflow: &WorkflowCtx,
    enabled: bool,
    entry: &JsonValue,
) -> SessionResult<()> {
    if !enabled {
        return Ok(());
    }
    let input = serde_json::json!({"entry":entry});
    workflow
        .step(
            "stageSessionTerminalReady",
            input,
            move |step, input| async move {
                let Some(state) = DeliveryState::load_selected(step.engine.store(), &step.run_id, &[], true)
                    .await
                    .map_err(step_error)?
                else {
                    return Err(adam_workflow::StepError::fatal(
                        "Native Session baseline is missing.",
                    ));
                };
                if state.terminal.ready.is_some() {
                    return Ok(JsonValue::Null);
                }
                let mut sources = state
                    .steps
                    .iter()
                    .filter(|native| {
                        native.status == StepStatus::Completed && native.step_name == "turnStep" && (!state.accounted_sources.contains(&native.step_id) || state.terminal.turns.iter().any(|turn| turn.turn_id == native.step_id))
                    })
                    .map(|native| state.sources.iter().find(|source| source.step.step_id == native.step_id)
                        .map(|source| source.compact()).ok_or_else(|| invalid()))
                    .collect::<SessionResult<Vec<_>>>().map_err(step_error)?;
                if sources.is_empty() {
                    sources.push(no_turn_finalizer_source(&state, &input["entry"]).map_err(step_error)?);
                }
                let mut parts = Vec::new();
                let mut turns = Vec::new();
                for turn in state.terminal.turns.iter().filter(|turn| !turn.settled) {
                    let mut reply = Vec::new();
                    let mut turn_error=None;
                    for pending in state.pending_outcomes.iter().filter(|pending| pending.owner == turn.turn_id) {
                        if let Some(error) = pending.events.iter().find_map(|event| match &event.body { StreamEventBody::TurnFailed(error) => Some(error), _ => None }) { turn_error = Some(adam_protocol::DeliveryErrorInfo::new(&error.code, &error.message)); }
                        let found = parts_for(&pending.events, &turn.turn_id).map_err(step_error)?;
                        reply.extend(found.iter().map(|part| match part { SessionReplyPart::Text { part_id, .. } | SessionReplyPart::Result { part_id, .. } => part_id.clone() }));
                        parts.extend(found);
                    }

                    for source in &sources {
                        let (events, _, _, _) =
                            normalized(&state, source, Some(&turn.turn_id)).map_err(step_error)?;
                        if let Some(error)=events.iter().find_map(|event|match &event.body{StreamEventBody::TurnFailed(error)=>Some(error),_=>None}){turn_error=Some(adam_protocol::DeliveryErrorInfo::new(&error.code,&error.message));}
                        let found = parts_for(&events, &turn.turn_id).map_err(step_error)?;
                        reply.extend(found.iter().map(|part| match part {
                            SessionReplyPart::Text { part_id, .. }
                            | SessionReplyPart::Result { part_id, .. } => part_id.clone(),
                        }));
                        parts.extend(found);
                    }
                    turns.push(SessionTurnSettlement {
                        turn_id: turn.turn_id.clone(),
                        outcome: if turn_error.is_some() || input["entry"].get("isError").and_then(JsonValue::as_bool)==Some(true){SessionTurnOutcome::Failed}else{SessionTurnOutcome::Completed},
                        reply,
                        error: turn_error,
                    });
                }
                let mut final_decisions=Vec::new();let mut final_skipped=Vec::new();
                for pending in &state.pending_outcomes { final_decisions.extend(pending.decisions.iter().cloned()); final_skipped.extend(pending.skipped.iter().cloned()); }

                for source in &sources {let (_,decisions,skipped,_)=normalized(&state,source,None).map_err(step_error)?;final_decisions.extend(decisions);final_skipped.extend(skipped);}
                let decisions=state.terminal.deliveries.iter().filter(|delivery|delivery.settlement.is_none()).map(|delivery| -> SessionResult<SessionDeliverySettlement> {
                    if let Some(control) = super::delivery_publication::unsupported_control(&state, delivery)? {
                        return Ok(SessionDeliverySettlement { delivery_id: delivery.delivery_id.clone(), outcome: DeliveryOutcome::Failed, turn_id: None, reason: Some(control.reason), error: None });
                    }
                    let matching=|selector:&adam_protocol::SessionDeliveryCarrier|delivery.sources.iter().any(|source|match source{adam_workflow::store::SessionNativeSource::Initial{event_id,payload_ordinal}|adam_workflow::store::SessionNativeSource::Inbox{event_id,payload_ordinal,..}=>event_id==&selector.source_event_id && *payload_ordinal==selector.payload_index});
                    let dropped=final_skipped.iter().any(|origin|delivery.sources.iter().any(|source|match source{adam_workflow::store::SessionNativeSource::Initial{event_id,payload_ordinal}|adam_workflow::store::SessionNativeSource::Inbox{event_id,payload_ordinal,..}=>event_id==&origin.event_id && *payload_ordinal==origin.payload_index}));
                    let mut outcome=if dropped || delivery.consumed_turn.is_none(){if delivery.kind==adam_workflow::SessionProjectionKind::End{DeliveryOutcome::Applied}else{DeliveryOutcome::Ignored}}else if delivery.kind==adam_workflow::SessionProjectionKind::Respond && !final_decisions.iter().any(|decision|decision.selector.as_ref().is_some_and(matching)) && !has_relay_response(&state,delivery)?{DeliveryOutcome::Ignored}else{DeliveryOutcome::Handled};
                    let mut reason=None;
                    for decision in final_decisions.iter().filter(|decision|decision.selector.as_ref().is_some_and(matching)){use adam_harness::usage_handoff::SessionDeliveryDecisionOutcome as Outcome;match &decision.outcome{Outcome::Ignored{reason:why}|Outcome::Refused{reason:why}=>{outcome=if matches!(&decision.outcome,Outcome::Ignored{..}){DeliveryOutcome::Ignored}else{DeliveryOutcome::Refused};reason=Some(why.clone());},Outcome::InputResolved{outcome:adam_protocol::InputResolutionOutcome::Ignored}=>outcome=DeliveryOutcome::Ignored,Outcome::InputResolved{outcome:adam_protocol::InputResolutionOutcome::Invalid}=>outcome=DeliveryOutcome::Refused,_=>{outcome=DeliveryOutcome::Handled;reason=None;}}}
                    Ok(SessionDeliverySettlement{delivery_id:delivery.delivery_id.clone(),outcome,turn_id:delivery.consumed_turn.clone(),reason,error:None})
                }).collect::<SessionResult<Vec<_>>>().map_err(step_error)?;
                let mut published_parts = std::collections::BTreeSet::new();
                for record in state.records.iter() {
                    for append in record
                        .appends()
                        .iter()
                        .filter(|append| append.name == adam_workflow::store::SESSION_LINES_STREAM)
                    {
                        for bytes in &append.chunks {
                            let line: JsonValue =
                                serde_json::from_slice(bytes).map_err(|_| step_error(invalid()))?;
                            for fact in line
                                .get("facts")
                                .and_then(JsonValue::as_array)
                                .into_iter()
                                .flatten()
                            {
                                if fact.get("type").and_then(JsonValue::as_str)
                                    == Some("content.completed")
 && let Some(id) = fact
                                        .get("data")
                                        .and_then(|data| data.get("partId"))
                                        .and_then(JsonValue::as_str)
 {
                                        published_parts.insert(id.to_owned());

                                }
                            }
                        }
                    }
                }
                parts.retain(|part| {
                    !published_parts.contains(match part {
                        SessionReplyPart::Text { part_id, .. }
                        | SessionReplyPart::Result { part_id, .. } => part_id,
                    })
                });
                let terminal_error=turns.iter().find_map(|turn|turn.error.clone());
                let ready = SessionTerminalReady {
                    sources: sources.clone(),
                    expected_entry_result: input["entry"].clone(),
                    outcome: if input["entry"].get("isError").and_then(JsonValue::as_bool)==Some(true){SessionTerminalOutcome::Failed}else{SessionTerminalOutcome::Completed},
                    decisions,
                    turns,
                    parts,
                    error: terminal_error,
                };
                // Ready describes the future native terminal transaction. It does not
                // publish a start or admission before that transaction actually commits.
                let mut delta = SessionTerminalDelta::default();
                let facts = Vec::new();
                delta.ready = Some(ready);
                publish(&step, &input, 0, delta, facts, sources)
                    .await
                    .map_err(step_error)?;
                Ok(JsonValue::Null)
            },
        )
        .await?;
    Ok(())
}

fn interaction_facts(
    state: &DeliveryState,
    result: &DurableStepResult,
    events: &[adam_protocol::StreamEvent],
    decisions: &[adam_harness::usage_handoff::SessionDeliveryDecision],
    owner: &str,
    delta: &mut SessionTerminalDelta,
    facts: &mut Vec<JsonValue>,
) -> SessionResult<()> {
    let durable = crate::durable_session_store::read_durable_session(&result.fields.session_state)?;
    let batches =
        adam_harness::pending_input_batches::try_get_pending_input_batches(durable.state.as_ref())?;
    for event in events {
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    if state
                        .terminal
                        .interactions
                        .iter()
                        .any(|interaction| interaction.interaction_id == request.request_id)
                        || !batches.iter().any(|batch| {
                            batch
                                .requests
                                .iter()
                                .any(|native| native.request_id == request.request_id)
                        })
                    {
                        continue;
                    }
                    delta
                        .interactions
                        .push(adam_workflow::store::SessionTerminalInteraction {
                            interaction_id: request.request_id.clone(),
                            task_id: None,
                            turn_id: owner.into(),
                            settled: false,
                        });
                    facts.push(fact("interaction.opened",serde_json::json!({"interactionId":request.request_id,"subject":{"turnId":owner,"callId":request.action.call_id},"request":request}),Some(owner))?);
                }
            }
            StreamEventBody::AuthorizationRequired(data) => {
                let Some(id) = data.attempt_id.as_ref() else {
                    continue;
                };
                let pending =
                    adam_harness::authorization::get_pending_authorization(durable.state.as_ref());
                if state
                    .terminal
                    .interactions
                    .iter()
                    .any(|interaction| interaction.interaction_id == *id)
                    || !pending.is_some_and(|pending| {
                        pending
                            .challenges
                            .iter()
                            .any(|challenge| challenge.attempt_id.as_ref() == Some(id))
                    })
                {
                    continue;
                }
                delta
                    .interactions
                    .push(adam_workflow::store::SessionTerminalInteraction {
                        interaction_id: id.clone(),
                        task_id: None,
                        turn_id: owner.into(),
                        settled: false,
                    });
                facts.push(fact("interaction.opened",serde_json::json!({"interactionId":id,"subject":{"turnId":owner},"request":{"kind":"sign-in","prompt":data.description,"signIn":{"name":data.name,"attemptId":id}}}),Some(owner))?);
            }
            _ => {}
        }
    }
    let clears = result
        .fields
        .session_state
        .emission_state
        .turn_id
        .is_empty()
        && !matches!(
            result.action,
            DurableStepAction::HeldQuestion { .. }
                | DurableStepAction::HeldApproval { .. }
                | DurableStepAction::HeldAuthorization { .. }
        );
    if clears {
        for interaction in state.terminal.interactions.iter().filter(|interaction| {
            interaction.turn_id == owner && interaction.task_id.is_none() && !interaction.settled
        }) {
            if super::task_interactions::interaction_owner(state, &interaction.interaction_id)?
                .is_some()
            {
                continue;
            }
            let remains = batches.iter().any(|batch| {
                batch
                    .requests
                    .iter()
                    .any(|request| request.request_id == interaction.interaction_id)
            });
            if !remains
                && !decisions
                    .iter()
                    .any(|decision| decision.request_id == interaction.interaction_id)
            {
                delta
                    .interactions
                    .push(adam_workflow::store::SessionTerminalInteraction {
                        settled: true,
                        ..interaction.clone()
                    });
                facts.push(fact("interaction.settled",serde_json::json!({"interactionId":interaction.interaction_id,"outcome":"withdrawn"}),Some(owner))?);
            }
        }
    }
    for decision in decisions {
        let Some(interaction) = state.terminal.interactions.iter().find(|interaction| {
            interaction.interaction_id == decision.request_id
                && interaction.turn_id == owner
                && interaction.task_id.is_none()
                && !interaction.settled
        }) else {
            continue;
        };
        let outcome = match &decision.outcome {
            adam_harness::usage_handoff::SessionDeliveryDecisionOutcome::InputResolved {
                outcome,
            } => match outcome {
                adam_protocol::InputResolutionOutcome::Answered => "answered",
                adam_protocol::InputResolutionOutcome::Approved => "approved",
                adam_protocol::InputResolutionOutcome::Denied => "denied",
                adam_protocol::InputResolutionOutcome::Ignored => "ignored",
                adam_protocol::InputResolutionOutcome::Invalid => "invalid",
            },
            adam_harness::usage_handoff::SessionDeliveryDecisionOutcome::ApprovalSettled {
                outcome,
                ..
            } => match outcome {
                adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed => "approved",
                adam_harness::approval_candidates::ApprovalSettlementOutcome::Cancelled => {
                    "cancelled"
                }
            },
            _ => continue,
        };
        if delta
            .interactions
            .iter()
            .any(|prior| prior.interaction_id == interaction.interaction_id)
        {
            continue;
        }
        delta
            .interactions
            .push(adam_workflow::store::SessionTerminalInteraction {
                settled: true,
                ..interaction.clone()
            });
        let mut data =
            serde_json::json!({"interactionId":interaction.interaction_id,"outcome":outcome});
        if let Some(response) = &decision.response {
            data["response"] = serde_json::to_value(response)?;
        }
        facts.push(fact("interaction.settled", data, Some(owner))?);
    }
    Ok(())
}

fn is_conversational_relay_intake(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> SessionResult<bool> {
    use adam_workflow::store::SessionNativeSource;
    use adam_workflow::{EventData, SessionProjectionKind};
    if delivery.kind != SessionProjectionKind::Send || delivery.sources.is_empty() {
        return Ok(false);
    }
    for source in &delivery.sources {
        let (id, ordinal) = match source {
            SessionNativeSource::Initial {
                event_id,
                payload_ordinal,
            }
            | SessionNativeSource::Inbox {
                event_id,
                payload_ordinal,
                ..
            } => (event_id, *payload_ordinal),
        };
        let event = state
            .events
            .iter()
            .find(|event| event.run_id == state.terminal.session_run_id && &event.event_id == id)
            .ok_or_else(|| invalid())?;
        let body = match (&event.data, source) {
            (EventData::RunCreated { input, .. }, SessionNativeSource::Initial { .. })
                if ordinal == 0 =>
            {
                serde_json::from_value::<adam_protocol::DeliverPayload>(
                    input.get("input").cloned().ok_or_else(|| invalid())?,
                )?
            }
            (
                EventData::HookReceived { payload, .. },
                SessionNativeSource::Inbox { hook_id, .. },
            ) if event.correlation_id.as_ref() == Some(hook_id) => {
                let adam_protocol::DecodedSessionInbox::Deliver(delivery) =
                    adam_protocol::decode_session_inbox_payload(payload).map_err(|_| invalid())?
                else {
                    return Err(invalid());
                };
                delivery
                    .payloads
                    .get(ordinal)
                    .cloned()
                    .ok_or_else(|| invalid())?
            }
            _ => return Err(invalid()),
        };
        if body.message.is_none()
            || body.task.is_some()
            || body
                .input_responses
                .as_ref()
                .is_some_and(|responses| !responses.is_empty())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn pause_relay_intakes(
    state: &DeliveryState,
    owner: &str,
    delta: &mut SessionTerminalDelta,
    facts: &mut Vec<JsonValue>,
) -> SessionResult<()> {
    if !state
        .terminal
        .turns
        .iter()
        .any(|turn| turn.turn_id == owner && !turn.settled)
    {
        return Err(invalid());
    }
    let mut seen = std::collections::BTreeSet::new();
    let awaiting = state
        .terminal
        .interactions
        .iter()
        .chain(delta.interactions.iter())
        .filter(|interaction| {
            interaction.turn_id == owner
                && !interaction.settled
                && !delta.interactions.iter().any(|later| {
                    later.interaction_id == interaction.interaction_id && later.settled
                })
        })
        .filter(|interaction| seen.insert(interaction.interaction_id.clone()))
        .map(|interaction| serde_json::json!({"interactionId":interaction.interaction_id}))
        .collect::<Vec<_>>();
    if awaiting.is_empty() {
        return Err(invalid());
    }
    facts.push(fact(
        "turn.paused",
        serde_json::json!({"turnId":owner,"awaiting":awaiting}),
        Some(owner),
    )?);
    for delivery in &state.terminal.deliveries {
        if delivery.admitted
            && delivery.settlement.is_none()
            && delivery.consumed_turn.as_deref() == Some(owner)
            && is_conversational_relay_intake(state, delivery)?
        {
            let decision = SessionDeliverySettlement {
                delivery_id: delivery.delivery_id.clone(),
                outcome: DeliveryOutcome::AwaitingInput,
                turn_id: Some(owner.into()),
                reason: None,
                error: None,
            };
            facts.push(settlement_fact(&decision)?);
            delta.settled.push(decision);
        }
    }
    Ok(())
}

/// Modern relay admission follows the actual source's StepCompleted. It does not replay the
/// channel callback or recover a prompt from history, an awaiting view, or a source label.
pub(crate) async fn publish_relay_admission(
    workflow: &WorkflowCtx,
    original_input: &JsonValue,
    recorded: &JsonValue,
) -> SessionResult<()> {
    let source = SessionCompletedSource {
        proof: None,
        step_id: recorded
            .get("nativeStepId")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| invalid())?
            .into(),
        input: original_input.clone(),
        output: recorded.clone(),
    };
    let recorded = workflow.step("publishRelayedInput", serde_json::to_value(source)?, |step,input| async move {
        let result = async {
            let source:SessionCompletedSource = serde_json::from_value(input.clone())?;
            super::delivery_state::verify_relay_source(&step,&source,&["runProxySubagentEvent","emitRecordedTaskInputRequest","emitTaskInputRequestReplaced","emitFinishedRunQuestionWithdrawn","acceptTaskAuthorizationEvent","observeNativeTaskQuestions"]).await?;
            let admission:crate::child_session_runtime::NativeRelayAdmission = serde_json::from_value(source.output.get("relayAdmission").cloned().ok_or_else(|| invalid())?)?;
            if admission.session_id != step.run_id {return Err(invalid());}
            let Some(state)=DeliveryState::load(step.engine.store(),&step.run_id).await? else{return Err(invalid());};
            // A re-run of this step after its own publication committed must not rebuild the
            // change from a state that already holds it: the earlier publication is the result.
            if state.records.iter().any(|record| matches!(record, adam_workflow::store::SessionJournalRecord::Publication(publication) if publication.key.step_id == step.step_id)) {
                return Ok(JsonValue::Null);
            }
            let owner=super::delivery_state::relay_owner_turn(&state,&admission.parent_turn_id)?;
            if !admission.parent_turn_id.is_empty() && owner.is_none(){return Err(invalid());}
            let mut delta=SessionTerminalDelta::default();
            let mut facts=Vec::new();
            let mut has_live_question=false;
            for request in &admission.requests {
                super::delivery_state::validate_relay_request(request)?;
                if request.request.kind!=adam_protocol::InputRequestKind::Question{continue;}
                let task_owner=super::task_interactions::request_owner(&state,request,true)?;
                let request_owner=task_owner.as_ref().map(|task|&task.turn_id).or(owner.as_ref());
                let Some(owner)=request_owner else{continue;};
                if task_owner.is_none() {
                    if !state.terminal.turns.iter().any(|turn|turn.turn_id==*owner&&!turn.settled){return Err(invalid());}
                    has_live_question=true;
                }
                if let Some(existing)=state.terminal.interactions.iter().find(|interaction|interaction.interaction_id==request.request.request_id){
                    if existing.turn_id!=*owner||existing.settled{return Err(invalid());}
                    continue;
                }
                delta.interactions.push(adam_workflow::store::SessionTerminalInteraction{interaction_id:request.request.request_id.clone(),turn_id:owner.clone(),task_id:task_owner.as_ref().map(|task|task.task_id.clone()),settled:false});
                let shown_request=if task_owner.is_some(){
                    let mut value=serde_json::to_value(&request.request)?;
                    let object=value.as_object_mut().ok_or_else(|| invalid())?;object.remove("action");object.remove("requestId");value
                }else{serde_json::to_value(&request.request)?};
                let data=serde_json::json!({"interactionId":request.request.request_id,"subject":if let Some(task)=task_owner.as_ref(){serde_json::json!({"taskId":task.task_id})}else{serde_json::json!({"turnId":owner,"callId":request.request.action.call_id})},"request":shown_request});
                facts.push(if let Some(task)=task_owner.as_ref(){super::task_interactions::fact("interaction.opened",task,data)?}else{fact("interaction.opened",data,Some(owner))?});
            }
            for resolution in &admission.resolutions {
                if resolution.request.request.kind!=adam_protocol::InputRequestKind::Question{continue;}
                // A relayed legacy "answered" card can itself describe forwarding. Only a
                // parent-owned ask decision or exact withdrawal may settle modern ownership.
                let task_owner=super::task_interactions::request_owner(&state,&resolution.request,false)?;
                // A task's own answer is observed from its native ACK marker; forwarding and
                // copied authorization data cannot settle its current interaction.
                if task_owner.is_some(){continue;}
                if resolution.outcome!=adam_protocol::InputResolutionOutcome::Ignored
                    && resolution.request.route.answer_hook.is_none() && task_owner.is_none(){continue;}
                let Some(owner)=super::delivery_state::relay_interaction_owner(&state,&resolution.request)? else{continue;};
                delta.interactions.push(adam_workflow::store::SessionTerminalInteraction{interaction_id:resolution.request.request.request_id.clone(),turn_id:owner.clone(),task_id:task_owner.as_ref().map(|task|task.task_id.clone()),settled:true});
                let data=serde_json::json!({"interactionId":resolution.request.request.request_id,"outcome":relay_resolution_outcome(resolution.outcome),"response":resolution.response});
                facts.push(if let Some(task)=task_owner.as_ref(){super::task_interactions::fact("interaction.settled",task,data)?}else{fact("interaction.settled",data,Some(&owner))?});
            }
            if has_live_question {
                pause_relay_intakes(&state,owner.as_deref().ok_or_else(|| invalid())?,&mut delta,&mut facts)?;
            }
            if !facts.is_empty(){ publish_relay_facts(&step,&input,delta,facts,source).await?; }
            Ok::<_,crate::error::SessionError>(JsonValue::Null)
        }.await;
        // A completed error is an honest failed publication; replay never repeats callbacks.
        Ok(match result {Ok(value)=>serde_json::json!({"ok":value}),Err(error)=>serde_json::json!({"error":crate::child_session_steps::encode_error(&error)})})
    }).await?;
    crate::child_session_steps::decode_envelope::<JsonValue>(recorded)?;
    Ok(())
}

/// Retry only the same immutable physical append after the writer proves rollback. Hook
/// callbacks and forwarding have already finished and are never entered by this recovery.
async fn publish_relay_facts(
    step: &adam_workflow::StepCtx,
    input: &JsonValue,
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    source: SessionCompletedSource,
) -> SessionResult<()> {
    let first = publish(
        step,
        input,
        0,
        delta.clone(),
        facts.clone(),
        vec![source.clone()],
    )
    .await;
    match first {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(invalid()),
        // This direct store path may precede the normalized writer's frozen wrapper.
        // Both forms require the explicit confirmed-rollback marker, never Storage.
        Err(error)
            if super::delivery_publication::is_confirmed_publication_rollback(&error)
                || matches!(&error, crate::error::SessionError::Other(inner)
                    if matches!(inner.downcast_ref::<adam_workflow::WorldError>(),
                        Some(adam_workflow::WorldError::PublicationWriteNotCommitted(_)))) =>
        {
            step.writable(Some(adam_workflow::SESSION_LINES_STREAM))?
                .write_many(Vec::new())
                .await?;
            publish(step, input, 0, delta, facts, vec![source])
                .await?
                .ok_or_else(|| invalid())?;
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn relay_resolution_outcome(outcome: adam_protocol::InputResolutionOutcome) -> &'static str {
    match outcome {
        adam_protocol::InputResolutionOutcome::Answered => "answered",
        adam_protocol::InputResolutionOutcome::Approved => "approved",
        adam_protocol::InputResolutionOutcome::Denied => "denied",
        adam_protocol::InputResolutionOutcome::Ignored => "ignored",
        adam_protocol::InputResolutionOutcome::Invalid => "invalid",
    }
}

pub(crate) async fn verified_relay_routing(
    step: &adam_workflow::StepCtx,
    source: &SessionCompletedSource,
) -> SessionResult<Option<crate::child_session_runtime::NativeRelayRouting>> {
    verified_relay_routing_for_run(step.engine.store(), &step.run_id, source).await
}

pub(crate) async fn verified_relay_routing_for_run(
    store: &adam_workflow::SharedStore,
    run_id: &str,
    source: &SessionCompletedSource,
) -> SessionResult<Option<crate::child_session_runtime::NativeRelayRouting>> {
    let events = super::delivery_state::verify_relay_source_for_run(
        store,
        run_id,
        source,
        &["routeProxiedDeliver"],
    )
    .await?;
    let mut routing: crate::child_session_runtime::NativeRelayRouting = serde_json::from_value(
        source
            .output
            .get("relayRouting")
            .cloned()
            .ok_or_else(|| invalid())?,
    )?;
    if routing.session_id != run_id || routing.inherited_auth.len() > 1 {
        return Err(invalid());
    }
    let native_steps = store.list_steps(run_id).await?;
    // This is the original completed publication's parent, not an equal child turn counter
    // or whichever turn happens to be live when a standing prompt is answered.
    for answer in &routing.answers {
        let Some(original) = super::delivery_state::native_relay_parent(
            run_id,
            &answer.request,
            &native_steps,
            &events,
        )?
        else {
            // A historical completed publication did not record this new typed binding.
            // It grants no new boundary/projection; legacy transport behavior is preserved.
            return Ok(None);
        };
        if !routing.parent_turn_id.is_empty() && original != routing.parent_turn_id {
            return Err(invalid());
        }
    }
    let mut remaining = Vec::new();
    for request in &routing.remaining {
        let original =
            super::delivery_state::native_relay_parent(run_id, request, &native_steps, &events)?;
        if request.request.kind == adam_protocol::InputRequestKind::Question
            && !routing.parent_turn_id.is_empty()
            && original.as_ref() == Some(&routing.parent_turn_id)
        {
            remaining.push(request.clone());
        }
    }
    // An older standing source remains untouched, but cannot manufacture this turn's rest.
    routing.remaining = remaining;
    let mut answered = std::collections::BTreeSet::new();
    for answer in &routing.answers {
        super::delivery_state::validate_relay_request(&answer.request)?;
        if answer.disposition
            == crate::child_session_runtime::NativeRelayAnswerDisposition::Answered
            && (answer.request.route.answer_hook.is_none()
                || answer.request.route.task_id.is_some())
        {
            return Err(invalid());
        }
        if answer.request.request.kind != adam_protocol::InputRequestKind::Question
            || answer.response.request_id != answer.request.request.request_id
            || answer.sources.is_empty()
            || !answered.insert(answer.response.request_id.clone())
        {
            return Err(invalid());
        }
        for source in &answer.sources {
            let event = events
                .iter()
                .find(|event| event.event_id == source.receipt().receipt_id)
                .ok_or_else(|| invalid())?;
            source.validate_native_response(
                run_id,
                event,
                routing.inherited_auth.first(),
                &answer.request.request,
                &answer.response,
            )?;
        }
    }
    for request in &routing.remaining {
        super::delivery_state::validate_relay_request(request)?;
        if answered.contains(&request.request.request_id) {
            return Err(invalid());
        }
    }
    Ok(Some(routing))
}

/// Native route sources may settle a receipt while another interaction holds the turn; the
/// final answer is instead retained for the ordinary actual turn/session terminal operation.
pub(crate) async fn publish_relay_answer_facts(
    step: &adam_workflow::StepCtx,
    input: &JsonValue,
    source: &SessionCompletedSource,
    routing: &crate::child_session_runtime::NativeRelayRouting,
) -> SessionResult<()> {
    let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await? else {
        return Err(invalid());
    };
    let owner = super::delivery_state::relay_owner_turn(&state, &routing.parent_turn_id)?;
    if !routing.parent_turn_id.is_empty() && owner.is_none() {
        return Err(invalid());
    }
    let live = owner.as_ref().is_some_and(|owner| {
        state
            .terminal
            .turns
            .iter()
            .any(|turn| turn.turn_id == *owner && !turn.settled)
    });
    if owner.is_some() && !live {
        return Err(invalid());
    }
    let mut delta = SessionTerminalDelta::default();
    let mut facts = Vec::new();
    let mut deliveries = std::collections::BTreeSet::new();
    let mut responses = std::collections::BTreeSet::new();
    for answer in &routing.answers {
        if let Some(owner) = owner.as_ref() {
            let admitted = super::delivery_state::relay_interaction_owner(&state, &answer.request)?
                .ok_or_else(|| invalid())?;
            if &admitted != owner {
                return Err(invalid());
            }
            if answer.disposition
                == crate::child_session_runtime::NativeRelayAnswerDisposition::Answered
                && !delta.interactions.iter().any(|interaction| {
                    interaction.interaction_id == answer.request.request.request_id
                })
            {
                delta
                    .interactions
                    .push(adam_workflow::store::SessionTerminalInteraction {
                        interaction_id: answer.request.request.request_id.clone(),
                        task_id: None,
                        turn_id: owner.clone(),
                        settled: true,
                    });
                facts.push(fact("interaction.settled",serde_json::json!({"interactionId":answer.request.request.request_id,"outcome":"answered","response":answer.response}),Some(owner))?);
            }
        }
        for native in &answer.sources {
            let origins = [super::delivery_state::DeliveryOrigin {
                event_id: native.receipt().receipt_id.clone(),
                payload_index: usize::try_from(native.payload_ordinal()).map_err(|_| invalid())?,
                selected_index: 0,
                response_indices: Vec::new(),
            }];
            for delivery_id in state.origin_ids(&origins)? {
                let delivery = state
                    .terminal
                    .deliveries
                    .iter()
                    .find(|delivery| delivery.delivery_id == delivery_id)
                    .ok_or_else(|| invalid())?;
                if delivery.settlement.is_some() {
                    return Err(invalid());
                }
                if !delivery.admitted && !delta.admitted.contains(&delivery_id) {
                    delta.admitted.push(delivery_id.clone());
                    facts.push(super::delivery_publication::admission_fact(
                        &state, delivery,
                    )?);
                }
                if let Some(owner) = owner.as_ref() {
                    if delivery
                        .consumed_turn
                        .as_ref()
                        .is_some_and(|prior| prior != owner)
                    {
                        return Err(invalid());
                    }
                    if !routing.has_parent_work
                        && delivery.consumed_turn.is_none()
                        && !delta
                            .consumed
                            .iter()
                            .any(|consumption| consumption.delivery_id == delivery_id)
                    {
                        delta
                            .consumed
                            .push(adam_workflow::store::SessionDeliveryConsumption {
                                delivery_id: delivery_id.clone(),
                                turn_id: owner.clone(),
                            });
                        facts.push(fact(
                            "delivery.consumed",
                            serde_json::json!({"deliveryId":delivery_id,"turnId":owner,"parts":[]}),
                            Some(owner),
                        )?);
                    }
                } else if delivery.consumed_turn.is_some() {
                    return Err(invalid());
                }
                let response_id = format!(
                    "relay:{}:{}:{}",
                    native.receipt().receipt_id,
                    native.payload_ordinal(),
                    answer.request.request.request_id
                );
                if responses.insert(response_id.clone()) {
                    let mut value = serde_json::json!({});
                    if let Some(text) = &answer.response.text {
                        value["text"] = serde_json::json!(text);
                    }
                    if let Some(option) = &answer.response.option_id {
                        value["optionId"] = serde_json::json!(option);
                    }
                    facts.push(fact("response.submitted",serde_json::json!({"responseId":response_id,"interactionId":answer.request.request.request_id,"deliveryId":delivery_id,"value":value}),owner.as_deref())?);
                    facts.push(fact(
                        "response.admitted",
                        serde_json::json!({"responseId":response_id}),
                        owner.as_deref(),
                    )?);
                    if answer.disposition
                        == crate::child_session_runtime::NativeRelayAnswerDisposition::Answered
                    {
                        facts.push(fact(
                            "response.settled",
                            serde_json::json!({"responseId":response_id,"outcome":"accepted"}),
                            owner.as_deref(),
                        )?);
                    }
                }
                deliveries.insert(delivery_id);
            }
        }
    }
    // Forwarding proves transport only. The actual child acknowledgment owns response
    // settlement and the resulting pause, including the remaining open interactions. That
    // acknowledgment settles only questions of a live owner turn without a task route; an
    // answer forwarded to anything else (a background task's question, a parent whose turn
    // already ended) settles here, or its delivery would never settle.
    let forwarded = live
        && routing.answers.iter().any(|answer| {
            answer.disposition
                == crate::child_session_runtime::NativeRelayAnswerDisposition::Forwarded
                && answer.request.route.task_id.is_none()
                && answer.request.route.answer_hook.is_none()
        });
    let waiting = live
        && !forwarded
        && !routing.remaining.is_empty()
        && !routing.has_parent_work
        && !routing.cancelled;
    if waiting {
        let owner = owner.as_ref().ok_or_else(|| invalid())?;
        let mut awaiting = Vec::new();
        for request in &routing.remaining {
            let actual = super::delivery_state::relay_interaction_owner(&state, request)?
                .ok_or_else(|| invalid())?;
            if &actual != owner {
                return Err(invalid());
            }
            awaiting.push(serde_json::json!({"interactionId":request.request.request_id}));
        }
        facts.push(fact(
            "turn.paused",
            serde_json::json!({"turnId":owner,"awaiting":awaiting}),
            Some(owner),
        )?);
    }
    if !forwarded
        && !routing.has_parent_work
        && !routing.cancelled
        && (waiting || routing.parent_turn_id.is_empty())
    {
        for delivery_id in deliveries {
            let decision = SessionDeliverySettlement {
                delivery_id,
                outcome: if waiting {
                    DeliveryOutcome::AwaitingInput
                } else {
                    DeliveryOutcome::Applied
                },
                turn_id: owner.clone(),
                reason: None,
                error: None,
            };
            facts.push(settlement_fact(&decision)?);
            delta.settled.push(decision);
        }
    }
    if !facts.is_empty() {
        publish_relay_facts(step, input, delta, facts, source.clone()).await?;
    }
    Ok(())
}

/// Already published native routing proof participates in final ordinary-turn settlement. It
/// cannot be recovered from a response fact, the public transcript, or a missing proxy row.
fn has_relay_response(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> SessionResult<bool> {
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding: SourceBinding =
            serde_json::from_slice(&record.binding).map_err(|_| invalid())?;
        for completed in binding.completed {
            if !state.steps.iter().any(|step| {
                step.step_id == completed.step_id && step.step_name == "routeProxiedDeliver"
            }) || completed
                .output
                .get("nativeStepId")
                .and_then(JsonValue::as_str)
                != Some(completed.step_id.as_str())
            {
                continue;
            }
            let Some(value) = completed
                .output
                .get("relayRouting")
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            let routing: crate::child_session_runtime::NativeRelayRouting =
                serde_json::from_value(value.clone())?;
            if routing.session_id != state.terminal.session_run_id {
                return Err(invalid());
            }
            for answer in routing.answers {
                super::delivery_state::validate_relay_request(&answer.request)?;
                for source in answer.sources {
                    let event = state
                        .events
                        .iter()
                        .find(|event| event.event_id == source.receipt().receipt_id)
                        .ok_or_else(|| invalid())?;
                    source.validate_native_response(
                        &state.terminal.session_run_id,
                        event,
                        routing.inherited_auth.first(),
                        &answer.request.request,
                        &answer.response,
                    )?;
                    if delivery.sources.iter().any(|native|matches!(native,adam_workflow::store::SessionNativeSource::Inbox{event_id,payload_ordinal,..} if event_id==&source.receipt().receipt_id&&*payload_ordinal==source.payload_ordinal() as usize)){return Ok(true);}
                }
            }
        }
    }
    Ok(false)
}
