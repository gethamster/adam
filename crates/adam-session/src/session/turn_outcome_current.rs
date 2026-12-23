//! Pending user-facing outcome, folded as each native step completes. Tool bodies and old
//! publications remain audit data; settlement reads only the content it is about to deliver.
use super::delivery_state::{DeliveryOrigin, DeliveryState, invalid};
use crate::error::SessionResult;
use adam_harness::usage_handoff::{SessionDeliveryDecision, SessionMaintenanceDecision};
use adam_protocol::{StreamEvent, StreamEventBody};
use adam_workflow::{
    SharedStore, StepCtx,
    store::{PublicationRecord, SessionCompletedSource, SessionProjectionEntry},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingOutcome {
    pub owner: String,
    pub source_step: String,
    pub events: Vec<StreamEvent>,
    pub decisions: Vec<SessionDeliveryDecision>,
    pub skipped: Vec<DeliveryOrigin>,
    pub maintenance: Option<SessionMaintenanceDecision>,
}

pub(crate) async fn load(store: &SharedStore, run: &str) -> SessionResult<Vec<PendingOutcome>> {
    let entries =
        super::delivery_state::current_working_set::entries(store, run, "turn-outcome", &[])
            .await?;
    entries
        .into_iter()
        .map(|(entry, value)| {
            let value: PendingOutcome = serde_json::from_value(value)?;
            if !entry.active || entry.partition != value.owner || value.source_step.is_empty() {
                return Err(invalid());
            }
            Ok(value)
        })
        .collect()
}

pub(crate) async fn updates(
    state: &DeliveryState,
    step: &StepCtx,
    record: &PublicationRecord,
    completed: &[SessionCompletedSource],
) -> SessionResult<Vec<SessionProjectionEntry>> {
    let store = step.engine().store();
    let facts = super::delivery_publication::model_publication::current_facts(record)?;
    let terminal = serde_json::from_slice::<adam_workflow::store::SessionPublicationTransition>(
        &record.transition,
    )?
    .terminal;
    let mut entries = Vec::new();
    // A continuing step accounts its source and retains only pending delivery content in the
    // same publication. A failed transaction changes neither source accounting nor this fold.
    if step.step_name == "settleSessionDeliveries" && facts.is_empty() && terminal.ready.is_none() {
        let mut owners = state.terminal.turns.iter().filter(|turn| !turn.settled);
        if let Some(owner) = owners.next() {
            if owners.next().is_some() {
                return Err(invalid());
            }
            for source in completed {
                let (mut events, decisions, skipped, maintenance) =
                    super::delivery_settlement::normalized(state, source, Some(&owner.turn_id))?;
                events.retain(|event| match &event.body {
                    StreamEventBody::MessageCompleted(data) => data.message.is_some(),
                    StreamEventBody::ResultCompleted(_)
                    | StreamEventBody::TurnFailed(_)
                    | StreamEventBody::InputRequested(_)
                    | StreamEventBody::AuthorizationRequired(_) => true,
                    _ => false,
                });
                if events.is_empty()
                    && decisions.is_empty()
                    && skipped.is_empty()
                    && maintenance.is_none()
                {
                    continue;
                }
                let pending = PendingOutcome {
                    owner: owner.turn_id.clone(),
                    source_step: source.step_id.clone(),
                    events,
                    decisions,
                    skipped,
                    maintenance,
                };
                let value = store
                    .put_journal_value_owned(
                        &step.run_id,
                        serde_json::to_value(pending)?,
                        step.owner.as_ref().ok_or_else(|| invalid())?,
                    )
                    .await?;
                entries.push(SessionProjectionEntry {
                    group: "turn-outcome".into(),
                    key: format!("{:020}:{}", record.receipt.receipt_index, source.step_id),
                    partition: owner.turn_id.clone(),
                    active: true,
                    value,
                });
            }
        }
    }
    let settled = facts
        .iter()
        .filter(|fact| matches!(fact["type"].as_str(), Some("turn.paused" | "turn.settled")))
        .filter_map(|fact| fact["data"]["turnId"].as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if terminal.ready.is_some() || !settled.is_empty() {
        let mut after = None;
        loop {
            let page = store
                .session_projection_entries(
                    &step.run_id,
                    "turn-outcome",
                    None,
                    true,
                    after.as_deref(),
                    128,
                )
                .await?;
            if page.is_empty() {
                break;
            }
            for mut entry in page {
                after = Some(entry.key.clone());
                if terminal.ready.is_some() || settled.contains(entry.partition.as_str()) {
                    entry.active = false;
                    entries.push(entry);
                }
            }
        }
    }
    Ok(entries)
}
