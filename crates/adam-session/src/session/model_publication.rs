//! Current model lifecycle from the actual native admission and sealed attempt collector.

use super::{DeliveryCapture, DeliveryState, SourceDetail, invalid, publish_with_detail};
use crate::error::SessionResult;
use crate::session::delivery_state::publication_owner;
use adam_harness::usage_handoff::{
    ModelAttemptFact, ModelAttemptOutcome, NativeModelStartSource, ProviderCallOwner,
};
use adam_protocol::{JsonValue, SessionRecord, SessionScope, StoredSessionLine};
use adam_workflow::store::{
    PublicationRecord, SESSION_LINES_STREAM, SessionJournalRecord, SessionTerminalDelta,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelRow {
    source: NativeModelStartSource,
    owner_turn: String,
    owner: ProviderCallOwner,
    settled: bool,
    outcome: Option<String>,
    order: usize,
}

fn model_fact(
    kind: &str,
    data: JsonValue,
    source: &NativeModelStartSource,
    owner_turn: &str,
) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        data,
        scope: Some(SessionScope {
            turn_id: Some(owner_turn.into()),
            run_id: Some(source.attempt_id.clone()),
            ..Default::default()
        }),
    })?)
}
fn started(source: &NativeModelStartSource, owner_turn: &str) -> SessionResult<Vec<JsonValue>> {
    Ok(vec![
        model_fact(
            "model.requested",
            json!({"runId":source.attempt_id,"owner":{"turnId":owner_turn}}),
            source,
            owner_turn,
        )?,
        model_fact(
            "model.started",
            json!({"runId":source.attempt_id,"modelId":source.model_id,"attempt":source.attempt_index}),
            source,
            owner_turn,
        )?,
    ])
}
fn settled(
    source: &NativeModelStartSource,
    owner_turn: &str,
    outcome: &str,
) -> SessionResult<JsonValue> {
    model_fact(
        "model.settled",
        json!({"runId":source.attempt_id,"outcome":outcome}),
        source,
        owner_turn,
    )
}
fn outcome(value: ModelAttemptOutcome) -> &'static str {
    match value {
        ModelAttemptOutcome::Completed => "completed",
        ModelAttemptOutcome::Failed => "failed",
        ModelAttemptOutcome::Abandoned => "abandoned",
    }
}

pub(crate) fn current_facts(record: &PublicationRecord) -> SessionResult<Vec<JsonValue>> {
    let mut facts = Vec::new();
    for append in &record.appends {
        if append.name != SESSION_LINES_STREAM {
            continue;
        }
        for bytes in &append.chunks {
            match serde_json::from_slice::<StoredSessionLine>(bytes).map_err(|_| invalid())? {
                StoredSessionLine::Commit(line) => facts.extend(line.facts),
                StoredSessionLine::Progress(_) => return Err(invalid()),
            }
        }
    }
    Ok(facts)
}
pub(super) fn atomic_model_line(record: &PublicationRecord) -> bool {
    let mut lines = record
        .appends
        .iter()
        .filter(|a| a.name == SESSION_LINES_STREAM);
    lines.next().is_some_and(|a| a.chunks.len() == 1) && lines.next().is_none()
}
fn replaced(
    rows: &BTreeMap<String, ModelRow>,
    owner: &ProviderCallOwner,
    source: &NativeModelStartSource,
) -> Vec<String> {
    let mut selected: Vec<_> = rows
        .iter()
        .filter(|(_, row)| {
            !row.settled
                && row.owner.step_id == owner.step_id
                && row.source.turn_id == source.turn_id
                && (row.owner.attempt < owner.attempt
                    || (row.owner.attempt == owner.attempt
                        && row.source.step_index == source.step_index
                        && row.source.attempt_index < source.attempt_index))
        })
        .collect();
    selected.sort_by_key(|(_, row)| std::cmp::Reverse(row.order));
    selected.into_iter().map(|(id, _)| id.clone()).collect()
}

fn rows(state: &DeliveryState) -> SessionResult<std::sync::Arc<BTreeMap<String, ModelRow>>> {
    match &state.model_rows {
        Some(rows) => Ok(rows.clone()),
        None => fold_rows(state).map(std::sync::Arc::new),
    }
}

fn fold_rows(state: &DeliveryState) -> SessionResult<BTreeMap<String, ModelRow>> {
    let mut rows = BTreeMap::<String, ModelRow>::new();
    let mut turns = BTreeSet::new();
    let mut closed_turns = BTreeSet::new();
    for record in state.records.iter() {
        let order = crate::session::delivery_state::journal_position(record);
        apply_record(
            state,
            &mut rows,
            &mut turns,
            &mut closed_turns,
            order,
            record,
        )?;
    }
    Ok(rows)
}

fn apply_record(
    state: &DeliveryState,
    rows: &mut BTreeMap<String, ModelRow>,
    turns: &mut BTreeSet<String>,
    closed_turns: &mut BTreeSet<String>,
    order: usize,
    record: &SessionJournalRecord,
) -> SessionResult<()> {
    let SessionJournalRecord::Publication(record) = record else {
        return Ok(());
    };
    let binding = state.source_binding(record)?;
    let facts = current_facts(record)?;
    for fact in &facts {
        if fact["type"] == "turn.started"
            && let Some(id) = fact["data"]["turnId"].as_str()
        {
            turns.insert(id.to_owned());
        }
    }
    match &binding.detail {
        SourceDetail::ModelStarted { model, owner_turn } => {
            let owner = publication_owner(state, &binding, record)?;
            if model.ordinal >= adam_harness::usage_handoff::MAX_CONTRIBUTIONS as u32
                || model.model_id.is_empty()
                || !turns.contains(owner_turn)
                || closed_turns.contains(owner_turn)
                || model.attempt_id
                    != adam_harness::usage_handoff::model_attempt_id(
                        &owner.run_id,
                        &owner.step_id,
                        owner.attempt,
                        &model.turn_id,
                        model.step_index,
                        model.attempt_index,
                    )
                || rows.contains_key(&model.attempt_id)
                || !atomic_model_line(record)
            {
                return Err(invalid());
            }
            let mut expected = Vec::new();
            for id in replaced(rows, &owner, model) {
                let old = rows.get_mut(&id).ok_or_else(|| invalid())?;
                expected.push(settled(&old.source, &old.owner_turn, "abandoned")?);
                old.settled = true;
                old.outcome = Some("abandoned".into());
            }
            expected.extend(started(model, owner_turn)?);
            if facts
                .iter()
                .filter(|f| !f["type"].as_str().is_some_and(|t| t.starts_with("call.")))
                .cloned()
                .collect::<Vec<_>>()
                != expected
            {
                return Err(invalid());
            }
            rows.insert(
                model.attempt_id.clone(),
                ModelRow {
                    source: model.clone(),
                    owner_turn: owner_turn.clone(),
                    owner,
                    settled: false,
                    outcome: None,
                    order,
                },
            );
        }
        SourceDetail::ModelTerminals { models } => {
            let owner = publication_owner(state, &binding, record)?;
            if models.is_empty() || !atomic_model_line(record) {
                return Err(invalid());
            }
            let mut expected = Vec::new();
            let mut ids = BTreeSet::new();
            for model in models {
                let row = rows.get_mut(&model.attempt_id).ok_or_else(|| invalid())?;
                if !ids.insert(&model.attempt_id)
                    || row.settled
                    || row.owner.step_id != owner.step_id
                    || row.owner.attempt > owner.attempt
                    || row.source.turn_id != model.turn_id
                    || row.source.step_index != model.step_index
                    || row.source.attempt_index != model.attempt_index
                    || row.source.ordinal != model.ordinal
                {
                    return Err(invalid());
                }
                expected.push(settled(
                    &row.source,
                    &row.owner_turn,
                    outcome(model.outcome),
                )?);
                row.settled = true;
                row.outcome = Some(outcome(model.outcome).into());
            }
            if facts
                .iter()
                .filter(|f| !f["type"].as_str().is_some_and(|t| t.starts_with("call.")))
                .cloned()
                .collect::<Vec<_>>()
                != expected
            {
                return Err(invalid());
            }
        }
        _ => {
            let ended: BTreeSet<_> = facts
                .iter()
                .filter(|f| f["type"] == "turn.settled")
                .filter_map(|f| f["data"]["turnId"].as_str())
                .collect();
            for fact in &facts {
                if !matches!(
                    fact["type"].as_str(),
                    Some("model.requested" | "model.started" | "model.settled")
                ) {
                    continue;
                }
                let row = rows
                    .get_mut(fact["data"]["runId"].as_str().ok_or_else(|| invalid())?)
                    .ok_or_else(|| invalid())?;
                if row.settled
                    || !ended.contains(row.owner_turn.as_str())
                    || *fact != settled(&row.source, &row.owner_turn, "interrupted")?
                {
                    return Err(invalid());
                }
                row.settled = true;
                row.outcome = Some("interrupted".into());
            }
        }
    }
    for fact in &facts {
        if fact["type"] == "turn.settled"
            && let Some(id) = fact["data"]["turnId"].as_str()
        {
            closed_turns.insert(id.to_owned());
        }
    }
    Ok(())
}

pub(super) fn owning_turn(
    state: &DeliveryState,
    source: &NativeModelStartSource,
    owner: &ProviderCallOwner,
    before: usize,
) -> SessionResult<String> {
    // The validated introduction is indexed by its native attempt identity. A call must
    // point backwards to that exact source and owner; it never scans prior call/model rows.
    let rows = rows(state)?;
    let row = rows.get(&source.attempt_id).ok_or_else(|| invalid())?;
    if row.source != *source || row.owner != *owner || row.order >= before {
        return Err(invalid());
    }
    Ok(row.owner_turn.clone())
}

pub(super) fn validate(state: &mut DeliveryState) -> SessionResult<()> {
    state.model_rows = Some(std::sync::Arc::new(fold_rows(state)?));
    let mut turns = BTreeMap::new();
    for record in state.records.iter() {
        if let SessionJournalRecord::Publication(record) = record {
            for fact in current_facts(record)? {
                if matches!(fact["type"].as_str(), Some("turn.started" | "turn.settled"))
                    && let Some(id) = fact["data"]["turnId"].as_str()
                {
                    turns.insert(id.to_owned(), fact["type"] == "turn.settled");
                }
            }
        }
    }
    state.model_turns = Some(std::sync::Arc::new(turns));
    Ok(())
}

pub(super) fn with_turn_closures(
    state: &DeliveryState,
    facts: Vec<JsonValue>,
) -> SessionResult<Vec<JsonValue>> {
    if !facts.iter().any(|f| f["type"] == "turn.settled") {
        return Ok(facts);
    }
    let rows = rows(state)?;
    let explicit: BTreeSet<_> = facts
        .iter()
        .filter(|f| f["type"] == "model.settled")
        .filter_map(|f| f["data"]["runId"].as_str().map(str::to_owned))
        .collect();
    let mut output = Vec::new();
    for fact in facts {
        if fact["type"] == "turn.settled"
            && let Some(turn) = fact["data"]["turnId"].as_str()
        {
            let mut open: Vec<_> = rows
                .values()
                .filter(|r| {
                    !r.settled && r.owner_turn == turn && !explicit.contains(&r.source.attempt_id)
                })
                .collect();
            open.sort_by_key(|r| std::cmp::Reverse(r.order));
            for row in open {
                output.push(settled(&row.source, &row.owner_turn, "interrupted")?);
            }
        }
        output.push(fact);
    }
    Ok(output)
}

impl DeliveryCapture {
    pub(crate) fn native_begin_model<'a>(
        &'a self,
        observation: &'a adam_harness::model_call::AttemptUsage,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            let error = self.harness_failure(invalid());
            return Box::pin(async move { Err(error) });
        }
        Box::pin(async move {
            self.ensure_live().map_err(|e| self.harness_failure(e))?;
            let model = observation
                .native_model_start_source()
                .ok_or_else(|| self.harness_failure(invalid()))?;
            let capture = self.clone();
            self.observe_provider_task(
                tokio::spawn(async move { capture.publish_model_start(model).await }),
                true,
            )
            .await
        })
    }
    pub(crate) fn native_end_model<'a>(
        &'a self,
        observation: &'a adam_harness::model_call::AttemptUsage,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            let error = self.harness_failure(invalid());
            return Box::pin(async move { Err(error) });
        }
        Box::pin(async move {
            self.ensure_live().map_err(|e| self.harness_failure(e))?;
            let model = observation
                .native_model_terminal_source()
                .ok_or_else(|| self.harness_failure(invalid()))?;
            let capture = self.clone();
            self.observe_provider_task(
                tokio::spawn(async move { capture.publish_model_end(model).await }),
                true,
            )
            .await
        })
    }

    async fn publish_model_end(&self, model: ModelAttemptFact) -> SessionResult<()> {
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        let rows = rows(&state)?;
        let row = rows.get(&model.attempt_id).ok_or_else(|| invalid())?;
        if row.owner != self.native_provider_owner()
            || row.source.ordinal != model.ordinal
            || row.source.turn_id != model.turn_id
            || row.source.step_index != model.step_index
            || row.source.attempt_index != model.attempt_index
        {
            return Err(invalid());
        }
        if row.settled {
            return if row.outcome.as_deref() == Some(outcome(model.outcome)) {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        publish_with_detail(
            &self.0.step,
            &self.0.input,
            *ordinal,
            SessionTerminalDelta::default(),
            vec![settled(
                &row.source,
                &row.owner_turn,
                outcome(model.outcome),
            )?],
            Vec::new(),
            SourceDetail::ModelTerminals {
                models: vec![model],
            },
            Vec::new(),
        )
        .await?
        .ok_or_else(|| invalid())?;
        *ordinal += 1;
        Ok(())
    }

    async fn publish_model_start(&self, model: NativeModelStartSource) -> SessionResult<()> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            return Err(invalid());
        }
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        let owner = self.native_provider_owner();
        let owner_turn = self.0.owner_turn.lock().clone().ok_or_else(|| invalid())?;
        if model.attempt_id
            != adam_harness::usage_handoff::model_attempt_id(
                &owner.run_id,
                &owner.step_id,
                owner.attempt,
                &model.turn_id,
                model.step_index,
                model.attempt_index,
            )
            || model.model_id.is_empty()
            || model.ordinal >= adam_harness::usage_handoff::MAX_CONTRIBUTIONS as u32
            || !state
                .terminal
                .turns
                .iter()
                .any(|t| !t.settled && t.turn_id == owner_turn)
        {
            return Err(invalid());
        }
        let rows = rows(&state)?;
        if let Some(row) = rows.get(&model.attempt_id) {
            return if row.source == model && row.owner == owner && !row.settled {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let mut facts = Vec::new();
        for id in replaced(&rows, &owner, &model) {
            facts.push(settled(
                &rows.get(&id).ok_or_else(|| invalid())?.source,
                &rows.get(&id).ok_or_else(|| invalid())?.owner_turn,
                "abandoned",
            )?);
        }
        facts.extend(started(&model, &owner_turn)?);
        publish_with_detail(
            &self.0.step,
            &self.0.input,
            *ordinal,
            SessionTerminalDelta::default(),
            facts,
            Vec::new(),
            SourceDetail::ModelStarted { model, owner_turn },
            Vec::new(),
        )
        .await?
        .ok_or_else(|| invalid())?;
        *ordinal += 1;
        Ok(())
    }

    pub(crate) async fn finish_models(
        &self,
        handoff: &crate::usage_handoff::UsageHandoff,
    ) -> SessionResult<()> {
        self.ensure_live()?;
        let (reserved, observed) = handoff.model_publication_source(&self.0.step).await?;
        let mut observed_by_id = BTreeMap::new();
        for model in observed {
            if observed_by_id
                .insert(model.attempt_id.clone(), model)
                .is_some()
            {
                return Err(invalid());
            }
        }
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        let rows = rows(&state)?;
        let owner = self.native_provider_owner();
        let mut pending: Vec<_> = rows
            .values()
            .filter(|r| {
                !r.settled
                    && r.owner.step_id == owner.step_id
                    && r.owner.attempt <= owner.attempt
                    && reserved.contains_key(&r.owner.attempt)
            })
            .collect();
        pending.sort_by_key(|r| r.order);
        let mut models = Vec::new();
        let mut facts = Vec::new();
        for row in pending {
            if row.source.ordinal >= *reserved.get(&row.owner.attempt).ok_or_else(|| invalid())? {
                return Err(invalid());
            }
            let model = observed_by_id
                .remove(&row.source.attempt_id)
                .unwrap_or_else(|| ModelAttemptFact {
                    ordinal: row.source.ordinal,
                    attempt_id: row.source.attempt_id.clone(),
                    turn_id: row.source.turn_id.clone(),
                    step_index: row.source.step_index,
                    attempt_index: row.source.attempt_index,
                    outcome: ModelAttemptOutcome::Abandoned,
                });
            if model.ordinal != row.source.ordinal
                || model.turn_id != row.source.turn_id
                || model.step_index != row.source.step_index
                || model.attempt_index != row.source.attempt_index
            {
                return Err(invalid());
            }
            facts.push(settled(
                &row.source,
                &row.owner_turn,
                outcome(model.outcome),
            )?);
            models.push(model);
        }
        if models.is_empty() {
            return Ok(());
        }
        publish_with_detail(
            &self.0.step,
            &self.0.input,
            *ordinal,
            SessionTerminalDelta::default(),
            facts,
            Vec::new(),
            SourceDetail::ModelTerminals { models },
            Vec::new(),
        )
        .await?
        .ok_or_else(|| invalid())?;
        *ordinal += 1;
        Ok(())
    }
}

/// Read the transactionally maintained model view. A legacy/stale position uses the verified
/// importer; entries from a concurrent publication are never mixed into an older snapshot.
pub(crate) async fn load_current(
    state: &mut DeliveryState,
    store: &adam_workflow::SharedStore,
) -> SessionResult<bool> {
    let run = &state.terminal.session_run_id;
    let tail = state.terminal.private_tail;
    if store.session_projection_tail(run).await? != Some(tail) {
        return Ok(false);
    }
    let mut models = BTreeMap::new();
    let mut turns = BTreeMap::new();
    let owners = state
        .steps
        .iter()
        .filter(|step| step.status == adam_workflow::StepStatus::Running)
        .map(|step| step.step_id.clone())
        .collect::<Vec<_>>();
    for group in ["model", "model-turn"] {
        let partitions = if group == "model" {
            owners.as_slice()
        } else {
            &[]
        };
        for (entry, value) in crate::session::delivery_state::current_working_set::entries(
            store, run, group, partitions,
        )
        .await?
        {
            if group == "model" {
                let row: ModelRow = serde_json::from_value(value)?;
                if row.source.attempt_id != entry.key
                    || row.owner.run_id != *run
                    || row.owner.step_id != entry.partition
                    || entry.active == row.settled
                {
                    return Err(invalid());
                }
                models.insert(entry.key, row);
            } else {
                let closed: bool = serde_json::from_value(value)?;
                if entry.active == closed || !entry.partition.is_empty() {
                    return Err(invalid());
                }
                turns.insert(entry.key, closed);
            }
        }
    }
    if store.session_projection_tail(run).await? != Some(tail) {
        return Ok(false);
    }
    state.model_rows = Some(std::sync::Arc::new(models));
    state.model_turns = Some(std::sync::Arc::new(turns));
    state.current_models = true;
    Ok(true)
}

/// Advance just the model identities and turn lifecycle entries touched by this publication.
/// Import is the only path that writes the pre-existing view; subsequent commits write deltas.
pub(super) async fn current_updates(
    state: &DeliveryState,
    step: &adam_workflow::StepCtx,
    record: &PublicationRecord,
) -> SessionResult<adam_workflow::store::SessionProjectionBatch> {
    use adam_workflow::store::{SessionProjectionBatch, SessionProjectionEntry};
    let mut prior = (*rows(state)?).clone();
    let mut prior_turns = (**state.model_turns.as_ref().ok_or_else(|| invalid())?).clone();
    let import = !state.current_models;
    let mut selected = BTreeSet::new();
    let mut selected_turns = BTreeSet::new();
    let binding = state.source_binding(record)?;
    let facts = current_facts(record)?;
    match &binding.detail {
        SourceDetail::ModelStarted { model, owner_turn } => {
            selected.insert(model.attempt_id.clone());
            selected_turns.insert(owner_turn.clone());
            let owner = publication_owner(state, &binding, record)?;
            selected.extend(replaced(&prior, &owner, model));
        }
        SourceDetail::ModelTerminals { models } => {
            selected.extend(models.iter().map(|m| m.attempt_id.clone()));
        }
        _ => {}
    }
    for fact in &facts {
        if fact["type"]
            .as_str()
            .is_some_and(|kind| kind.starts_with("model."))
            && let Some(id) = fact["data"]["runId"].as_str()
        {
            selected.insert(id.to_owned());
        }
        if matches!(fact["type"].as_str(), Some("turn.started" | "turn.settled"))
            && let Some(id) = fact["data"]["turnId"].as_str()
        {
            selected_turns.insert(id.to_owned());
        }
    }
    if !import {
        for id in &selected {
            if !prior.contains_key(id)
                && let Some((entry, value)) =
                    crate::session::delivery_state::current_working_set::entry(
                        step.engine().store(),
                        &step.run_id,
                        "model",
                        id,
                    )
                    .await?
            {
                let row: ModelRow = serde_json::from_value(value)?;
                if row.source.attempt_id != *id
                    || row.owner.run_id != step.run_id
                    || row.owner.step_id != entry.partition
                    || entry.active == row.settled
                {
                    return Err(invalid());
                }
                prior.insert(id.clone(), row);
            }
        }
        for id in &selected_turns {
            if !prior_turns.contains_key(id)
                && let Some((entry, value)) =
                    crate::session::delivery_state::current_working_set::entry(
                        step.engine().store(),
                        &step.run_id,
                        "model-turn",
                        id,
                    )
                    .await?
            {
                let closed: bool = serde_json::from_value(value)?;
                if entry.active == closed || !entry.partition.is_empty() {
                    return Err(invalid());
                }
                prior_turns.insert(id.clone(), closed);
            }
        }
    }
    let mut models: BTreeMap<_, _> = if import {
        prior.clone()
    } else {
        selected
            .iter()
            .filter_map(|id| prior.get(id).map(|row| (id.clone(), row.clone())))
            .collect()
    };
    let mut turns: BTreeSet<_> = if import {
        prior_turns.keys().cloned().collect()
    } else {
        selected_turns
            .iter()
            .filter(|id| prior_turns.contains_key(*id))
            .cloned()
            .collect()
    };
    let mut closed: BTreeSet<_> = turns
        .iter()
        .filter(|id| prior_turns.get(*id) == Some(&true))
        .cloned()
        .collect();
    apply_record(
        state,
        &mut models,
        &mut turns,
        &mut closed,
        record.receipt.receipt_index as usize,
        &SessionJournalRecord::Publication(record.clone()),
    )?;
    let owner = step.owner.as_ref().ok_or_else(|| invalid())?;
    let store = step.engine().store();
    let mut entries = Vec::new();
    for (id, row) in models {
        if import || prior.get(&id) != Some(&row) {
            let value = store
                .put_journal_value_owned(&step.run_id, serde_json::to_value(&row)?, owner)
                .await?;
            entries.push(SessionProjectionEntry {
                group: "model".into(),
                key: id,
                partition: row.owner.step_id.clone(),
                active: !row.settled,
                value,
            });
        }
    }
    for id in turns {
        let ended = closed.contains(&id);
        if import || prior_turns.get(&id) != Some(&ended) {
            let value = store
                .put_journal_value_owned(&step.run_id, serde_json::to_value(ended)?, owner)
                .await?;
            entries.push(SessionProjectionEntry {
                group: "model-turn".into(),
                key: id,
                partition: String::new(),
                active: !ended,
                value,
            });
        }
    }
    Ok(SessionProjectionBatch {
        version: 2,
        import,
        entries,
    })
}
