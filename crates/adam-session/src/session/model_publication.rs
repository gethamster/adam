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

struct ModelRow {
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

fn rows(state: &DeliveryState) -> SessionResult<BTreeMap<String, ModelRow>> {
    let mut rows = BTreeMap::<String, ModelRow>::new();
    let mut turns = BTreeSet::new();
    let mut closed_turns = BTreeSet::new();
    for (order, record) in state.records.iter().enumerate() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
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
                for id in replaced(&rows, &owner, model) {
                    let old = rows.get_mut(&id).ok_or_else(invalid)?;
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
                    let row = rows.get_mut(&model.attempt_id).ok_or_else(invalid)?;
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
                        .get_mut(fact["data"]["runId"].as_str().ok_or_else(invalid)?)
                        .ok_or_else(invalid)?;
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
    }
    Ok(rows)
}

pub(super) fn owning_turn(
    state: &DeliveryState,
    source: &NativeModelStartSource,
    owner: &ProviderCallOwner,
    before: usize,
) -> SessionResult<String> {
    // DeliveryState validates the model fold before any call fold. Join the exact private
    // introduction here instead of replaying every model for each call in that same read.
    let mut found = None;
    for record in state.records.iter().take(before) {
        let adam_workflow::store::SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding = state.source_binding(record)?;
        if let SourceDetail::ModelStarted { model, owner_turn } = &binding.detail
            && model.attempt_id == source.attempt_id
        {
            if found.is_some()
                || model != source
                || publication_owner(state, &binding, record)? != *owner
            {
                return Err(invalid());
            }
            found = Some(owner_turn.clone());
        }
    }
    found.ok_or_else(invalid)
}

pub(super) fn validate(state: &DeliveryState) -> SessionResult<()> {
    rows(state).map(|_| ())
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
        let row = rows.get(&model.attempt_id).ok_or_else(invalid)?;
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
        .ok_or_else(invalid)?;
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
        let owner_turn = self.0.owner_turn.lock().clone().ok_or_else(invalid)?;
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
                &rows.get(&id).ok_or_else(invalid)?.source,
                &rows.get(&id).ok_or_else(invalid)?.owner_turn,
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
        .ok_or_else(invalid)?;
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
            if row.source.ordinal >= *reserved.get(&row.owner.attempt).ok_or_else(invalid)? {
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
        .ok_or_else(invalid)?;
        *ordinal += 1;
        Ok(())
    }
}
