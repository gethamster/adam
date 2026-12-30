//! Current source accounting. A settled source remains addressable by its immutable key,
//! but its publications leave the execution working set in the same settlement transaction.
use super::{DeliveryState, SourceBinding, SourceDetail, invalid};
use crate::error::SessionResult;
use crate::session::delivery_state::current_working_set::{self, APPROVED_CALL_SOURCE};
use adam_protocol::JsonValue;
use adam_workflow::{
    JournalValueRef, SharedStore, StepCtx, StepStatus,
    store::{PublicationRecord, SessionJournalRecord, SessionProjectionEntry},
};
use std::collections::{BTreeMap, BTreeSet};

/// Keeps the proof of an approval current from its settlement until its call starts or its turn
/// ends. Each entry names its approval, and its partition names the turn.
async fn approved_calls(
    store: &SharedStore,
    run: &str,
    facts: &[JsonValue],
    value: &JournalValueRef,
    entries: &mut BTreeMap<(String, String), SessionProjectionEntry>,
) -> SessionResult<()> {
    for fact in facts {
        // An approval that a task asked for clears no call of this session.
        if fact["type"] != "interaction.settled"
            || fact["data"]["outcome"] != "approved"
            || !fact["scope"]["taskId"].is_null()
        {
            continue;
        }
        let id = fact["data"]["interactionId"]
            .as_str()
            .ok_or_else(|| invalid())?;
        let Some(turn) = fact["scope"]["turnId"].as_str() else {
            continue;
        };
        let entry = SessionProjectionEntry {
            group: APPROVED_CALL_SOURCE.into(),
            key: id.into(),
            partition: turn.into(),
            active: true,
            value: value.clone(),
        };
        entries.insert((entry.group.clone(), entry.key.clone()), entry);
    }
    let started = facts
        .iter()
        .filter(|fact| fact["type"] == "call.started")
        .filter_map(|fact| fact["data"]["clearedBy"]["interactionId"].as_str())
        .collect::<BTreeSet<_>>();
    let ended = facts
        .iter()
        .filter(|fact| fact["type"] == "turn.settled")
        .filter_map(|fact| fact["data"]["turnId"].as_str())
        .collect::<BTreeSet<_>>();
    if started.is_empty() && ended.is_empty() {
        return Ok(());
    }
    let done = |entry: &SessionProjectionEntry| {
        entry.group == APPROVED_CALL_SOURCE
            && (started.contains(entry.key.as_str()) || ended.contains(entry.partition.as_str()))
    };
    for (entry, _) in current_working_set::entries(store, run, APPROVED_CALL_SOURCE, &[]).await? {
        if done(&entry) {
            entries
                .entry((entry.group.clone(), entry.key.clone()))
                .or_insert(entry);
        }
    }
    for entry in entries.values_mut().filter(|entry| done(entry)) {
        entry.active = false;
    }
    Ok(())
}

pub(super) async fn updates(
    state: &DeliveryState,
    step: &StepCtx,
    record: &PublicationRecord,
) -> SessionResult<Vec<SessionProjectionEntry>> {
    let store = step.engine().store();
    let owner = step.owner.as_ref().ok_or_else(|| invalid())?;
    let marker = store
        .session_projection_entry(&step.run_id, "view", "sources-v2")
        .await?;
    let import = marker.is_none();
    if let Some(marker) = marker
        && (marker.group != "view"
            || marker.key != "sources-v2"
            || marker.active
            || !marker.partition.is_empty()
            || store.get_journal_value(&step.run_id, &marker.value).await? != serde_json::json!(2))
    {
        return Err(invalid());
    }
    let binding: SourceBinding = serde_json::from_slice(&record.binding)?;
    let mut accounted = binding
        .completed
        .iter()
        .map(|source| source.step_id.clone())
        .collect::<BTreeSet<_>>();
    if import {
        for entry in state.records.iter() {
            if let SessionJournalRecord::Publication(publication) = entry {
                accounted.extend(
                    state
                        .source_binding(publication)?
                        .completed
                        .iter()
                        .map(|source| source.step_id.clone()),
                );
            }
        }
    }
    let mut entries = BTreeMap::new();
    let truth = if import || !accounted.is_empty() {
        Some(
            store
                .put_journal_value_owned(&step.run_id, serde_json::json!(true), owner)
                .await?,
        )
    } else {
        None
    };
    for id in &accounted {
        let entry = SessionProjectionEntry {
            group: "source-accounted".into(),
            key: id.clone(),
            partition: id.clone(),
            active: false,
            value: truth.clone().ok_or_else(|| invalid())?,
        };
        entries.insert((entry.group.clone(), entry.key.clone()), entry);
        if !import {
            let mut after = None;
            loop {
                let page = store
                    .session_projection_entries(
                        &step.run_id,
                        "source-record",
                        Some(id),
                        true,
                        after.as_deref(),
                        128,
                    )
                    .await?;
                if page.is_empty() {
                    break;
                }
                for mut entry in page {
                    if entry.group != "source-record"
                        || entry.partition != *id
                        || !entry.active
                        || after.as_ref().is_some_and(|key| key >= &entry.key)
                    {
                        return Err(invalid());
                    }
                    after = Some(entry.key.clone());
                    entry.active = false;
                    entries.insert((entry.group.clone(), entry.key.clone()), entry);
                }
            }
        }
    }
    if import {
        for source in &state.sources {
            if source.step.step_name == "turnStep"
                && source.step.status == StepStatus::Completed
                && !accounted.contains(&source.step.step_id)
            {
                let entry = SessionProjectionEntry {
                    group: "source-pending".into(),
                    key: source.step.step_id.clone(),
                    partition: source.step.step_id.clone(),
                    active: true,
                    value: truth.clone().ok_or_else(|| invalid())?,
                };
                entries.insert((entry.group.clone(), entry.key.clone()), entry);
            }
        }
    }
    if import {
        for record in state.records.iter() {
            let native = match record {
                SessionJournalRecord::NativeStart(native)
                | SessionJournalRecord::NativeIngress(native)
                | SessionJournalRecord::NativeTerminal(native) => native,
                SessionJournalRecord::Publication(_) => continue,
            };
            let value = store
                .put_journal_value_owned(
                    &step.run_id,
                    serde_json::json!(native.receipt_index),
                    owner,
                )
                .await?;
            let entry = SessionProjectionEntry {
                group: "native-source".into(),
                key: native.event_id.clone(),
                partition: native.receipt_index.to_string(),
                active: false,
                value,
            };
            entries.insert((entry.group.clone(), entry.key.clone()), entry);
        }
    }
    let previous = state.records.iter().filter_map(|entry| match entry {
        SessionJournalRecord::Publication(record) => Some(record),
        _ => None,
    });
    let selected: Box<dyn Iterator<Item = &PublicationRecord> + Send + '_> = if import {
        Box::new(previous.chain(std::iter::once(record)))
    } else {
        Box::new(std::iter::once(record))
    };
    for publication in selected {
        let native = state
            .steps
            .iter()
            .find(|native| native.step_id == publication.key.step_id)
            .ok_or_else(|| invalid())?;
        let active = native.step_name == "turnStep" && !accounted.contains(&native.step_id);
        let value = store
            .put_journal_value_owned(&step.run_id, serde_json::to_value(&publication.key)?, owner)
            .await?;
        // Candidate admission remains current until that candidate or its interaction
        // settles. The source is immutable; this index only selects its proof by key.
        let binding: SourceBinding = serde_json::from_slice(&publication.binding)?;
        if let SourceDetail::Decisions { decisions } = &binding.detail {
            use adam_harness::usage_handoff::SessionDeliveryDecisionOutcome;
            for decision in decisions {
                if matches!(
                    decision.outcome,
                    SessionDeliveryDecisionOutcome::ApprovalSettled {
                        outcome:
                            adam_harness::approval_candidates::ApprovalSettlementOutcome::Allowed,
                        ..
                    }
                ) {
                    let entry = SessionProjectionEntry {
                        group: "approval-decision-source".into(),
                        key: decision.request_id.clone(),
                        partition: decision.request_id.clone(),
                        active: false,
                        value: value.clone(),
                    };
                    entries.insert((entry.group.clone(), entry.key.clone()), entry);
                }
                match &decision.outcome {
                    SessionDeliveryDecisionOutcome::ApprovalAdmitted {
                        candidate_id: Some(id),
                    } => {
                        let entry = SessionProjectionEntry {
                            group: "approval-admission-source".into(),
                            key: id.clone(),
                            partition: decision.request_id.clone(),
                            active: true,
                            value: value.clone(),
                        };
                        entries.insert((entry.group.clone(), entry.key.clone()), entry);
                    }
                    SessionDeliveryDecisionOutcome::ApprovalSettled {
                        candidate_id: Some(id),
                        ..
                    } => {
                        let key = ("approval-admission-source".to_owned(), id.clone());
                        let prior = match entries.get(&key) {
                            Some(entry) => Some(entry.clone()),
                            None => {
                                store
                                    .session_projection_entry(&step.run_id, &key.0, &key.1)
                                    .await?
                            }
                        };
                        if let Some(mut entry) = prior {
                            if entry.partition != decision.request_id {
                                return Err(invalid());
                            }
                            entry.active = false;
                            entries.insert(key, entry);
                        }
                    }
                    _ => {}
                }
            }
        }
        // A question keeps its native introducing source addressable after that turn step
        // completes. Selecting the pending question must not require a session-wide scan.
        let facts = super::model_publication::current_facts(publication)?;
        approved_calls(store, &step.run_id, &facts, &value, &mut entries).await?;
        for fact in facts {
            if fact["type"] == "interaction.settled" {
                let id = fact["data"]["interactionId"]
                    .as_str()
                    .ok_or_else(|| invalid())?;
                let mut after = None;
                loop {
                    let page = store
                        .session_projection_entries(
                            &step.run_id,
                            "approval-admission-source",
                            Some(id),
                            true,
                            after.as_deref(),
                            128,
                        )
                        .await?;
                    if page.is_empty() {
                        break;
                    }
                    for mut entry in page {
                        if entry.partition != id
                            || !entry.active
                            || after.as_ref().is_some_and(|key| key >= &entry.key)
                        {
                            return Err(invalid());
                        }
                        after = Some(entry.key.clone());
                        entry.active = false;
                        entries.insert((entry.group.clone(), entry.key.clone()), entry);
                    }
                }
                for entry in entries.values_mut() {
                    if entry.group == "approval-admission-source" && entry.partition == id {
                        entry.active = false;
                    }
                }
            }
            if fact["type"] == "interaction.opened" {
                let id = fact["data"]["interactionId"]
                    .as_str()
                    .ok_or_else(|| invalid())?;
                let entry = SessionProjectionEntry {
                    group: "interaction-source".into(),
                    key: id.into(),
                    partition: id.into(),
                    active: false,
                    value: value.clone(),
                };
                entries.insert((entry.group.clone(), entry.key.clone()), entry);
            }
        }
        let entry = SessionProjectionEntry {
            group: "source-record".into(),
            key: format!("{:020}", publication.receipt.receipt_index),
            partition: publication.key.step_id.clone(),
            active,
            value,
        };
        entries.insert((entry.group.clone(), entry.key.clone()), entry);
    }
    if import {
        let value = store
            .put_journal_value_owned(&step.run_id, serde_json::json!(2), owner)
            .await?;
        let entry = SessionProjectionEntry {
            group: "view".into(),
            key: "sources-v2".into(),
            partition: String::new(),
            active: false,
            value,
        };
        entries.insert((entry.group.clone(), entry.key.clone()), entry);
    }
    for entry in
        crate::session::turn_outcome_current::updates(state, step, record, &binding.completed)
            .await?
    {
        entries.insert((entry.group.clone(), entry.key.clone()), entry);
    }
    Ok(entries.into_values().collect())
}
