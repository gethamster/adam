//! Ordinary native calls, bound to real model admission and actual cleared execution.
use super::model_publication::{atomic_model_line, current_facts, owning_turn};
use super::{DeliveryCapture, DeliveryState, SourceDetail, invalid, publish_with_detail};
use crate::error::SessionResult;
use crate::session::delivery_state::publication_owner;
use adam_harness::native_call_publication::{
    NativeCallClearance, NativeCallObservation, NativeCallOutcome, NativeCallTransition,
};
use adam_harness::usage_handoff::{SessionDeliveryDecision, SessionDeliveryDecisionOutcome};
use adam_protocol::{JsonValue, RuntimeActionRequest, SessionRecord, SessionScope};
use adam_workflow::store::{SessionJournalRecord, SessionTerminalDelta};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const REPLAY_MESSAGE: &str =
    "An earlier inline tool operation cannot be executed again from this checkpoint.";

/// A retried turn step asked to start a call that already ran to an outcome. Nothing is
/// published; the call must not run again.
#[derive(Debug, thiserror::Error)]
#[error("{REPLAY_MESSAGE}")]
struct CompletedCallReplay;

impl CompletedCallReplay {
    fn is(error: &crate::error::SessionError) -> bool {
        matches!(error, crate::error::SessionError::Other(inner) if inner.is::<Self>())
    }
}

impl From<CompletedCallReplay> for crate::error::SessionError {
    fn from(error: CompletedCallReplay) -> Self {
        crate::error::SessionError::Other(Box::new(error))
    }
}

#[derive(Clone)]
pub(super) struct CallRow {
    pub(super) request: RuntimeActionRequest,
    pub(super) turn: String,
    pub(super) native_turn: String,
    pub(super) run: String,
    pub(super) started: bool,
    pub(super) background: Option<adam_harness::execute_tool::PreparedRuntimeWorkflowTask>,
    pub(super) blocking: Option<adam_harness::execute_tool::PreparedRuntimeWorkflowTask>,
    pub(super) workflow_input: Option<Box<crate::tools::workflow::types::WorkflowToolRunInput>>,
    pub(super) clearance_owner: Option<adam_harness::usage_handoff::ProviderCallOwner>,
    pub(super) task_id: Option<String>,
    pub(super) task_run_id: Option<String>,
    pub(super) cleared: Option<(NativeCallClearance, Option<Box<SessionDeliveryDecision>>)>,
    pub(super) outcome: Option<NativeCallOutcome>,
    pub(super) order: usize,
}
fn name(request: &RuntimeActionRequest) -> SessionResult<&str> {
    match request {
        RuntimeActionRequest::ToolCall {
            parent_call_id: None,
            call_id,
            tool_name,
            ..
        } if !call_id.is_empty() && !tool_name.is_empty() => Ok(tool_name),
        _ => Err(invalid()),
    }
}
pub(super) fn fact(kind: &str, row: &CallRow, data: JsonValue) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        data,
        scope: Some(SessionScope {
            turn_id: Some(row.turn.clone()),
            run_id: Some(row.run.clone()),
            task_id: row.task_id.clone(),
            ..Default::default()
        }),
    })?)
}
fn requested(row: &CallRow) -> SessionResult<JsonValue> {
    // Public argument/output projection remains with its existing owning adapter path.
    fact(
        "call.requested",
        row,
        json!({"callId":row.request.call_id(),"owner":{"runId":row.run},"capability":{"kind":"tool","name":name(&row.request)?}}),
    )
}
fn outcome(value: NativeCallOutcome) -> &'static str {
    match value {
        NativeCallOutcome::Completed => "completed",
        NativeCallOutcome::Failed => "failed",
        NativeCallOutcome::Rejected => "rejected",
        NativeCallOutcome::Interrupted => "interrupted",
        NativeCallOutcome::Abandoned => "abandoned",
    }
}
pub(super) fn settled(row: &CallRow, disposition: NativeCallOutcome) -> SessionResult<JsonValue> {
    fact(
        "call.settled",
        row,
        json!({"callId":row.request.call_id(),"outcome":outcome(disposition)}),
    )
}
fn interaction(
    state: &DeliveryState,
    call: &str,
    turn: &str,
    before: usize,
) -> SessionResult<String> {
    let mut pending = BTreeMap::new();
    for record in state.records.iter().take(before) {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        for fact in current_facts(record)? {
            if fact["type"] == "interaction.opened"
                && fact["data"]["subject"]["callId"] == call
                && fact["scope"]["turnId"] == turn
            {
                let id = fact["data"]["interactionId"]
                    .as_str()
                    .ok_or_else(invalid)?
                    .to_owned();
                pending.insert(id, ());
            } else if fact["type"] == "interaction.settled"
                && let Some(id) = fact["data"]["interactionId"].as_str()
                && fact["data"]["outcome"] != "approved"
            {
                pending.remove(id);
            }
        }
    }
    if pending.len() != 1 {
        return Err(invalid());
    }
    pending.into_keys().next().ok_or_else(invalid)
}
pub(super) fn approval_was_settled(
    state: &DeliveryState,
    id: &str,
    before: usize,
) -> SessionResult<bool> {
    for record in state.records.iter().take(before) {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        if current_facts(record)?.iter().any(|fact| {
            fact["type"] == "interaction.settled"
                && fact["data"]["interactionId"] == id
                && fact["data"]["outcome"] == "approved"
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}
fn prior_approval_decision(
    state: &DeliveryState,
    id: &str,
    before: usize,
) -> SessionResult<Option<Box<SessionDeliveryDecision>>> {
    let mut found = None;
    for record in state.records.iter().take(before) {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        let decisions: Vec<&SessionDeliveryDecision> = match &binding.detail {
            SourceDetail::Decisions { decisions } => decisions.iter().collect(),
            SourceDetail::NativeCall {
                decision: Some(decision),
                ..
            } => vec![decision.as_ref()],
            _ => continue,
        };
        for decision in decisions {
            if decision.request_id != id
                || !matches!(
                    decision.outcome,
                    SessionDeliveryDecisionOutcome::ApprovalSettled {
                        outcome:
                            adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed,
                        ..
                    }
                )
            {
                continue;
            }
            if decision.selector.is_none()
                || found.as_deref().is_some_and(|prior| prior != decision)
            {
                return Err(invalid());
            }
            found = Some(Box::new(decision.clone()));
        }
    }
    Ok(found)
}
pub(super) fn approved(row: &CallRow, id: &str) -> SessionResult<JsonValue> {
    fact(
        "interaction.settled",
        row,
        json!({"interactionId":id,"outcome":"approved"}),
    )
}
fn closure_outcome(ending: &JsonValue) -> NativeCallOutcome {
    if ending["type"] == "model.settled" && ending["data"]["outcome"] == "abandoned" {
        NativeCallOutcome::Abandoned
    } else {
        NativeCallOutcome::Interrupted
    }
}

pub(super) fn clearance(
    state: &DeliveryState,
    row: &CallRow,
    kind: NativeCallClearance,
    decision: Option<&SessionDeliveryDecision>,
    before: usize,
) -> SessionResult<Option<JsonValue>> {
    match kind {
        NativeCallClearance::Unrestricted => {
            if decision.is_some() {
                return Err(invalid());
            }
            Ok(None)
        }
        NativeCallClearance::RequestPolicy => {
            if decision.is_some() {
                return Err(invalid());
            }
            Ok(Some(json!({"policy":"request"})))
        }
        NativeCallClearance::AcceptedResponse => {
            let id = interaction(state, row.request.call_id(), &row.turn, before)?;
            let decision = decision.ok_or_else(invalid)?;
            if decision.request_id != id
                || decision.selector.is_none()
                || !matches!(
                    decision.outcome,
                    SessionDeliveryDecisionOutcome::ApprovalSettled {
                        outcome:
                            adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed,
                        ..
                    }
                )
            {
                return Err(invalid());
            }
            Ok(Some(json!({"interactionId":id})))
        }
    }
}
fn closures(
    rows: &BTreeMap<String, CallRow>,
    ending: &JsonValue,
    already: &BTreeSet<String>,
) -> Vec<String> {
    let turn = (ending["type"] == "turn.settled")
        .then(|| ending["data"]["turnId"].as_str())
        .flatten();
    let run = (ending["type"] == "model.settled" && ending["data"]["outcome"] != "completed")
        .then(|| ending["data"]["runId"].as_str())
        .flatten();
    let mut selected: Vec<_> = rows
        .iter()
        .filter(|(id, r)| {
            r.outcome.is_none()
                && r.task_id.is_none()
                && !already.contains(*id)
                && (turn == Some(r.turn.as_str()) || run == Some(r.run.as_str()))
        })
        .collect();
    selected.sort_by_key(|(_, r)| std::cmp::Reverse(r.order));
    selected.into_iter().map(|(id, _)| id.clone()).collect()
}
pub(super) fn rows(state: &DeliveryState) -> SessionResult<BTreeMap<String, CallRow>> {
    let mut rows = BTreeMap::<String, CallRow>::new();
    let mut closed = BTreeSet::new();
    for (order, entry) in state.records.iter().enumerate() {
        let SessionJournalRecord::Publication(record) = entry else {
            continue;
        };
        let binding = state.source_binding(record)?;
        let facts = current_facts(record)?;
        let calls: Vec<_> = facts
            .iter()
            .filter(|f| f["type"].as_str().is_some_and(|t| t.starts_with("call.")))
            .cloned()
            .collect();
        if let SourceDetail::NativeCall {
            transition,
            decision,
        } = &binding.detail
        {
            let owner = publication_owner(state, &binding, record)?;
            let mut expected = Vec::new();
            if let NativeCallTransition::BackgroundCleared {
                request,
                clearance: kind,
            }
            | NativeCallTransition::WorkflowCleared {
                request,
                clearance: kind,
                ..
            } = transition.as_ref()
            {
                if let NativeCallTransition::WorkflowCleared { workflow, .. } = transition.as_ref()
                    && rows
                        .get(request.call_id())
                        .and_then(|r| r.blocking.as_ref())
                        != Some(workflow)
                {
                    return Err(invalid());
                }
                let row = rows.get_mut(request.call_id()).ok_or_else(invalid)?;
                if row.request != *request
                    || match transition.as_ref() {
                        NativeCallTransition::BackgroundCleared { .. } => {
                            row.background.is_none() || row.blocking.is_some()
                        }
                        NativeCallTransition::WorkflowCleared { .. } => {
                            row.blocking.is_none() || row.background.is_some()
                        }
                        _ => true,
                    }
                    || row.started
                    || row.outcome.is_some()
                    || row.cleared.is_some()
                    || closed.contains(&row.turn)
                    || !facts.is_empty()
                    || !record.appends.is_empty()
                {
                    return Err(invalid());
                }
                clearance(state, row, *kind, decision.as_deref(), order)?;
                row.cleared = Some((*kind, decision.clone()));
                row.clearance_owner = Some(owner.clone());
                continue;
            }
            if !atomic_model_line(record) {
                return Err(invalid());
            }
            let call_fact = match transition.as_ref() {
                NativeCallTransition::BackgroundCleared { .. }
                | NativeCallTransition::WorkflowCleared { .. } => return Err(invalid()),
                NativeCallTransition::Requested {
                    model,
                    request,
                    background,
                    blocking,
                } => {
                    name(request)?;
                    if background.is_some() && blocking.is_some() {
                        return Err(invalid());
                    }
                    let turn = owning_turn(state, model, &owner, order)?;
                    if rows.contains_key(request.call_id())
                        || closed.contains(&turn)
                        || decision.is_some()
                    {
                        return Err(invalid());
                    }
                    let row = CallRow {
                        request: request.clone(),
                        turn,
                        native_turn: model.turn_id.clone(),
                        run: model.attempt_id.clone(),
                        started: false,
                        background: background.clone(),
                        blocking: blocking.clone(),
                        workflow_input: None,
                        clearance_owner: None,
                        task_id: None,
                        task_run_id: None,
                        cleared: None,
                        outcome: None,
                        order,
                    };
                    let fact = requested(&row)?;
                    rows.insert(request.call_id().into(), row);
                    fact
                }
                NativeCallTransition::Started {
                    request,
                    clearance: kind,
                } => {
                    let row = rows.get_mut(request.call_id()).ok_or_else(invalid)?;
                    if row.request != *request
                        || row.started
                        || row.background.is_some()
                        || row.blocking.is_some()
                        || row.task_id.is_some()
                        || row.outcome.is_some()
                        || closed.contains(&row.turn)
                    {
                        return Err(invalid());
                    }
                    let proof = clearance(state, row, *kind, decision.as_deref(), order)?;
                    let mut data = json!({"callId":request.call_id()});
                    if let Some(proof) = proof {
                        if let Some(id) = proof["interactionId"].as_str()
                            && !approval_was_settled(state, id, order)?
                        {
                            expected.push(approved(row, id)?);
                        }
                        data["clearedBy"] = proof;
                    }
                    row.started = true;
                    fact("call.started", row, data)?
                }
                NativeCallTransition::Declined {
                    request,
                    settlement,
                } => {
                    let row = rows.get_mut(request.call_id()).ok_or_else(invalid)?;
                    let id = interaction(state, request.call_id(), &row.turn, order)?;
                    if row.request != *request || row.outcome.is_some() || closed.contains(&row.turn)
                        || settlement.request_id != id || settlement.outcome != adam_harness::approval_candidates::ApprovalSettlementOutcome::Cancelled || decision.is_some() { return Err(invalid()); }
                    expected.push(fact(
                        "interaction.settled",
                        row,
                        json!({"interactionId":id,"outcome":"cancelled"}),
                    )?);
                    row.outcome = Some(NativeCallOutcome::Rejected);
                    settled(row, NativeCallOutcome::Rejected)?
                }
                NativeCallTransition::Settled { request, outcome } => {
                    let row = rows.get_mut(request.call_id()).ok_or_else(invalid)?;
                    if row.request != *request
                        || row.outcome.is_some()
                        || closed.contains(&row.turn)
                        || decision.is_some()
                        || (!row.started && *outcome != NativeCallOutcome::Rejected)
                    {
                        return Err(invalid());
                    }
                    row.outcome = Some(*outcome);
                    settled(row, *outcome)?
                }
            };
            expected.push(call_fact);
            if facts != expected {
                return Err(invalid());
            }
        } else if matches!(
            &binding.detail,
            SourceDetail::WorkflowStarted { .. } | SourceDetail::WorkflowEnded { .. }
        ) {
            super::workflow_call_publication::fold(state, &binding, record, &facts, &mut rows)?;
        } else if matches!(
            binding.detail,
            SourceDetail::TaskStarted { .. } | SourceDetail::TaskEnded { .. }
        ) {
            super::task_publication::fold(state, &binding, record, &facts, &mut rows)?;
        } else if matches!(binding.detail, SourceDetail::NativeWorkflowChild) {
            super::workflow_child_publication::validate(state, &binding, record, &facts)?;
        } else {
            let mut expected = Vec::new();
            for ending in &facts {
                for id in closures(&rows, ending, &BTreeSet::new()) {
                    let row = rows.get_mut(&id).ok_or_else(invalid)?;
                    let disposition = closure_outcome(ending);
                    expected.push(settled(row, disposition)?);
                    row.outcome = Some(disposition);
                }
                expected.extend(super::workflow_child_publication::retired_calls(
                    state, ending, order,
                )?);
            }
            if calls != expected {
                return Err(invalid());
            }
        }
        for f in facts {
            if f["type"] == "turn.settled"
                && let Some(turn) = f["data"]["turnId"].as_str()
            {
                closed.insert(turn.to_owned());
            }
        }
    }
    Ok(rows)
}
pub(super) fn validate(state: &DeliveryState) -> SessionResult<()> {
    rows(state).map(|_| ())
}
pub(super) fn with_closures(
    state: &DeliveryState,
    facts: Vec<JsonValue>,
) -> SessionResult<Vec<JsonValue>> {
    if !facts
        .iter()
        .any(|f| matches!(f["type"].as_str(), Some("turn.settled" | "model.settled")))
    {
        return Ok(facts);
    }
    let rows = rows(state)?;
    let mut output = Vec::new();
    let mut ended: BTreeSet<_> = facts
        .iter()
        .filter(|f| f["type"] == "call.settled")
        .filter_map(|f| f["data"]["callId"].as_str().map(str::to_owned))
        .collect();
    for ending in facts {
        for id in closures(&rows, &ending, &ended) {
            output.push(settled(
                rows.get(&id).ok_or_else(invalid)?,
                closure_outcome(&ending),
            )?);
            ended.insert(id);
        }
        output.extend(super::workflow_child_publication::retired_calls(
            state,
            &ending,
            state.records.len(),
        )?);
        output.push(ending);
    }
    Ok(output)
}
impl DeliveryCapture {
    pub(crate) fn native_publish_ordinary_call<'a>(
        &'a self,
        observation: &'a NativeCallObservation,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            let error = self.harness_failure(invalid());
            return Box::pin(async move { Err(error) });
        }
        Box::pin(async move {
            self.ensure_live().map_err(|e| self.harness_failure(e))?;
            let transition = observation.transition().clone();
            let capture = self.clone();
            let published = self
                .observe_provider_task(
                    tokio::spawn(async move {
                        match capture.publish_ordinary_call(transition).await {
                            Err(error) if CompletedCallReplay::is(&error) => Ok(false),
                            result => result.map(|()| true),
                        }
                    }),
                    true,
                )
                .await?;
            // Nothing was written: refuse the replay the way the inline completion journal
            // does, so the model call fails and the turn parks instead of the step failing.
            if published {
                Ok(())
            } else {
                Err(adam_harness::HarnessError::boundary_hook(
                    adam_harness::HarnessError::message(REPLAY_MESSAGE),
                ))
            }
        })
    }
    async fn publish_ordinary_call(&self, transition: NativeCallTransition) -> SessionResult<()> {
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        let rows = rows(&state)?;
        let owner = self.native_provider_owner();
        let mut decision = None;
        let mut delta = SessionTerminalDelta::default();
        let mut prefix = Vec::new();
        if let NativeCallTransition::BackgroundCleared {
            request,
            clearance: kind,
        }
        | NativeCallTransition::WorkflowCleared {
            request,
            clearance: kind,
            ..
        } = &transition
        {
            if let NativeCallTransition::WorkflowCleared { workflow, .. } = &transition {
                let Some(row) = rows.get(request.call_id()) else {
                    return Ok(());
                };
                if row.blocking.as_ref() != Some(workflow) {
                    return Err(invalid());
                }
            }
            let row = rows.get(request.call_id()).ok_or_else(invalid)?;
            if row.request != *request
                || (row.background.is_none() && row.blocking.is_none())
                || row.started
                || row.outcome.is_some()
                || self.0.owner_turn.lock().as_deref() != Some(row.turn.as_str())
            {
                return Err(invalid());
            }
            if let Some((saved, _)) = &row.cleared {
                return if saved == kind {
                    Ok(())
                } else {
                    Err(invalid())
                };
            }
            if *kind == NativeCallClearance::AcceptedResponse {
                let id = interaction(&state, request.call_id(), &row.turn, state.records.len())?;
                decision = self.0.decisions.lock().iter().rev().find(|d| d.request_id == id && matches!(d.outcome, SessionDeliveryDecisionOutcome::ApprovalSettled { outcome: adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed, .. })).cloned().map(Box::new);
                if decision.is_none() {
                    decision = prior_approval_decision(&state, &id, state.records.len())?;
                }
            }
            clearance(&state, row, *kind, decision.as_deref(), state.records.len())?;
            publish_with_detail(
                &self.0.step,
                &self.0.input,
                *ordinal,
                delta,
                Vec::new(),
                Vec::new(),
                SourceDetail::NativeCall {
                    transition: Box::new(transition),
                    decision,
                },
                Vec::new(),
            )
            .await?
            .ok_or_else(invalid)?;
            *ordinal += 1;
            return Ok(());
        }
        let call_fact = match &transition {
            NativeCallTransition::BackgroundCleared { .. }
            | NativeCallTransition::WorkflowCleared { .. } => return Err(invalid()),
            NativeCallTransition::Requested {
                model,
                request,
                background,
                blocking,
            } => {
                let turn = owning_turn(&state, model, &owner, state.records.len())?;
                if rows.contains_key(request.call_id()) {
                    return Err(invalid());
                }
                if self.0.owner_turn.lock().as_deref() != Some(turn.as_str())
                    || !state
                        .terminal
                        .turns
                        .iter()
                        .any(|t| t.turn_id == turn && !t.settled)
                {
                    return Err(invalid());
                }
                requested(&CallRow {
                    request: request.clone(),
                    turn,
                    native_turn: model.turn_id.clone(),
                    run: model.attempt_id.clone(),
                    started: false,
                    background: background.clone(),
                    blocking: blocking.clone(),
                    workflow_input: None,
                    clearance_owner: None,
                    task_id: None,
                    task_run_id: None,
                    cleared: None,
                    outcome: None,
                    order: state.records.len(),
                })?
            }
            NativeCallTransition::Started {
                request,
                clearance: kind,
            } => {
                let row = rows.get(request.call_id()).ok_or_else(invalid)?;
                if row.request != *request
                    || row.background.is_some()
                    || row.blocking.is_some()
                    || row.task_id.is_some()
                    || self.0.owner_turn.lock().as_deref() != Some(row.turn.as_str())
                {
                    return Err(invalid());
                }
                if row.outcome.is_some() {
                    // A retried step reaches a call this turn already ran to an outcome.
                    return Err(if row.started {
                        CompletedCallReplay.into()
                    } else {
                        invalid()
                    });
                }
                if row.started {
                    return Ok(());
                }
                if *kind == NativeCallClearance::AcceptedResponse {
                    let id =
                        interaction(&state, request.call_id(), &row.turn, state.records.len())?;
                    decision = self.0.decisions.lock().iter().rev().find(|d| d.request_id == id && matches!(d.outcome, SessionDeliveryDecisionOutcome::ApprovalSettled { outcome: adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed, .. })).cloned().map(Box::new);
                    if decision.is_none() {
                        decision = prior_approval_decision(&state, &id, state.records.len())?;
                    }
                }
                let proof =
                    clearance(&state, row, *kind, decision.as_deref(), state.records.len())?;
                let mut data = json!({"callId":request.call_id()});
                if let Some(proof) = proof {
                    if let Some(id) = proof["interactionId"].as_str()
                        && !approval_was_settled(&state, id, state.records.len())?
                    {
                        let interaction = state
                            .terminal
                            .interactions
                            .iter()
                            .find(|i| i.interaction_id == id && i.turn_id == row.turn && !i.settled)
                            .ok_or_else(invalid)?;
                        delta
                            .interactions
                            .push(adam_workflow::store::SessionTerminalInteraction {
                                settled: true,
                                ..interaction.clone()
                            });
                        prefix.push(approved(row, id)?);
                    }
                    data["clearedBy"] = proof;
                }
                fact("call.started", row, data)?
            }
            NativeCallTransition::Declined {
                request,
                settlement,
            } => {
                // Unsupported call families have no ordinary-call row; no introduction is synthesized.
                let Some(row) = rows.get(request.call_id()) else {
                    return Ok(());
                };
                if row.request != *request
                    || self.0.owner_turn.lock().as_deref() != Some(row.turn.as_str())
                    || settlement.outcome
                        != adam_harness::approval_candidates::ApprovalSettlementOutcome::Cancelled
                {
                    return Err(invalid());
                }
                if let Some(outcome) = row.outcome {
                    return if outcome == NativeCallOutcome::Rejected {
                        Ok(())
                    } else {
                        Err(invalid())
                    };
                }
                let id = interaction(&state, request.call_id(), &row.turn, state.records.len())?;
                if settlement.request_id != id {
                    return Err(invalid());
                }
                let interaction = state
                    .terminal
                    .interactions
                    .iter()
                    .find(|i| i.interaction_id == id && i.turn_id == row.turn && !i.settled)
                    .ok_or_else(invalid)?;
                delta
                    .interactions
                    .push(adam_workflow::store::SessionTerminalInteraction {
                        settled: true,
                        ..interaction.clone()
                    });
                prefix.push(fact(
                    "interaction.settled",
                    row,
                    json!({"interactionId":id,"outcome":"cancelled"}),
                )?);
                settled(row, NativeCallOutcome::Rejected)?
            }
            NativeCallTransition::Settled { request, outcome } => {
                let row = rows.get(request.call_id()).ok_or_else(invalid)?;
                if row.request != *request
                    || self.0.owner_turn.lock().as_deref() != Some(row.turn.as_str())
                {
                    return Err(invalid());
                }
                if let Some(ended) = row.outcome {
                    return if ended == *outcome {
                        Ok(())
                    } else {
                        Err(invalid())
                    };
                }
                if !row.started && *outcome != NativeCallOutcome::Rejected {
                    return Err(invalid());
                }
                settled(row, *outcome)?
            }
        };
        prefix.push(call_fact);
        publish_with_detail(
            &self.0.step,
            &self.0.input,
            *ordinal,
            delta,
            prefix,
            Vec::new(),
            SourceDetail::NativeCall {
                transition: Box::new(transition),
                decision,
            },
            Vec::new(),
        )
        .await?
        .ok_or_else(invalid)?;
        *ordinal += 1;
        Ok(())
    }
}
