//! The best-effort activity reducer (`execution/session-activity.ts`).
//!
//! Folds activity batches into one [`ActivitySnapshotV1`]: events deduplicate by id, a
//! settlement that arrives before its start is retained and applied when the start lands, a
//! settled work item never reopens, and settling a work item cancels its still-running subtree
//! (actions, blockers and descendant work) except background task work, which outlives the turn
//! that started it. The revision only advances when the presented entities change.
//!
//! eve's entity records are insertion-ordered objects, so its bounded eviction drops the oldest
//! entry; adam's snapshot maps are `BTreeMap`s (the wire type in `adam-protocol`), so eviction
//! drops the lexicographically smallest key instead. Both only matter past
//! [`MAX_ACTIVITY_ENTITIES`] live entities.

use std::collections::{BTreeMap, BTreeSet};

use adam_harness::presentation_text::normalize_presentation_text;
use adam_protocol::activity::{
    ActivityActionPhase, ActivityActionStateV1, ActivityBatchV1, ActivityBlockerPhase,
    ActivityBlockerStateV1, ActivityEntityKind, ActivityEventV1, ActivitySnapshotV1,
    ActivityWorkIdentityV1, ActivityWorkKind, ActivityWorkPhase, ActivityWorkStateV1,
    PendingActivitySettlementV1,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// eve's `MAX_ACTIVITY_EVENT_IDS`.
pub const MAX_ACTIVITY_EVENT_IDS: usize = 1_000;
/// eve's `MAX_ACTIVITY_PENDING_SETTLEMENTS`.
pub const MAX_ACTIVITY_PENDING_SETTLEMENTS: usize = 500;
/// eve's `MAX_ACTIVITY_ENTITIES`.
pub const MAX_ACTIVITY_ENTITIES: usize = 500;

/// `createActivitySnapshot`.
pub fn create_activity_snapshot() -> ActivitySnapshotV1 {
    ActivitySnapshotV1::default()
}

/// `reduceActivityBatch`: applies every not-yet-seen event of `batch` to `snapshot`.
pub fn reduce_activity_batch(
    snapshot: &ActivitySnapshotV1,
    batch: &ActivityBatchV1,
) -> ActivitySnapshotV1 {
    let mut state = snapshot.clone();
    let mut accepted = false;
    let mut presentation_changed = false;
    for event in &batch.events {
        let event_id = event_id(event);
        if state.seen_event_ids.iter().any(|seen| seen == event_id) {
            continue;
        }
        let Some(next) = reduce_event(&state, event) else {
            continue;
        };
        accepted = true;
        presentation_changed |= presentation_differs(&state, &next);
        state = next;
        state.seen_event_ids.push(event_id.to_string());
        let overflow = state
            .seen_event_ids
            .len()
            .saturating_sub(MAX_ACTIVITY_EVENT_IDS);
        state.seen_event_ids.drain(..overflow);
    }
    if !accepted {
        return snapshot.clone();
    }
    state.revision = if presentation_changed {
        snapshot.revision + 1
    } else {
        snapshot.revision
    };
    state
}

fn event_id(event: &ActivityEventV1) -> &str {
    match event {
        ActivityEventV1::WorkStarted { event_id, .. }
        | ActivityEventV1::WorkSettled { event_id, .. }
        | ActivityEventV1::ActionStarted { event_id, .. }
        | ActivityEventV1::ActionSettled { event_id, .. }
        | ActivityEventV1::ActionLabelUpdated { event_id, .. }
        | ActivityEventV1::BlockerStarted { event_id, .. }
        | ActivityEventV1::BlockerSettled { event_id, .. } => event_id,
    }
}

fn presentation_differs(left: &ActivitySnapshotV1, right: &ActivitySnapshotV1) -> bool {
    left.actions != right.actions || left.blockers != right.blockers || left.work != right.work
}

/// One event; `None` when it changes nothing (eve's `next === state`).
fn reduce_event(
    snapshot: &ActivitySnapshotV1,
    event: &ActivityEventV1,
) -> Option<ActivitySnapshotV1> {
    match event {
        ActivityEventV1::WorkStarted {
            started_at, work, ..
        } => start_work(snapshot, work, started_at),
        ActivityEventV1::WorkSettled {
            event_id,
            outcome,
            settled_at,
            work_id,
        } => {
            let Some(current) = snapshot.work.get(work_id) else {
                return retain_pending(
                    snapshot,
                    ActivityEntityKind::Work,
                    work_id,
                    event_id,
                    wire(outcome),
                    settled_at,
                );
            };
            if current.phase != ActivityWorkPhase::Running {
                return None;
            }
            Some(settle_work_tree(snapshot, *outcome, settled_at, work_id))
        }
        ActivityEventV1::ActionStarted {
            action, started_at, ..
        } => {
            if snapshot.actions.contains_key(&action.id) {
                return None;
            }
            let pending = pending_for(snapshot, ActivityEntityKind::Action, &action.id);
            let parent = snapshot.work.get(&action.parent_work_id);
            let phase = match pending.and_then(|pending| parse_phase(&pending.outcome)) {
                Some(phase) => phase,
                None if parent.is_some_and(|parent| parent.phase != ActivityWorkPhase::Running) => {
                    ActivityActionPhase::Cancelled
                }
                None => ActivityActionPhase::Running,
            };
            let settled_at = pending
                .map(|pending| pending.settled_at.clone())
                .or_else(|| {
                    (phase == ActivityActionPhase::Cancelled)
                        .then(|| parent.and_then(|parent| parent.settled_at.clone()))
                        .flatten()
                });
            let mut identity = action.clone();
            identity.name = normalize_presentation_text(&identity.name);
            let mut next = snapshot.clone();
            next.pending_settlements
                .remove(&pending_key(ActivityEntityKind::Action, &action.id));
            replace_bounded(
                &mut next.actions,
                action.id.clone(),
                ActivityActionStateV1 {
                    identity,
                    label: None,
                    phase,
                    settled_at,
                    started_at: started_at.clone(),
                },
                MAX_ACTIVITY_ENTITIES,
            );
            Some(next)
        }
        ActivityEventV1::ActionLabelUpdated {
            action_id, label, ..
        } => {
            let current = snapshot.actions.get(action_id)?;
            let label = normalize_presentation_text(label);
            if current.label.as_deref() == Some(label.as_str()) {
                return None;
            }
            let mut next = snapshot.clone();
            if let Some(action) = next.actions.get_mut(action_id) {
                action.label = Some(label);
            }
            Some(next)
        }
        ActivityEventV1::ActionSettled {
            action_id,
            event_id,
            outcome,
            settled_at,
        } => {
            let Some(current) = snapshot.actions.get(action_id) else {
                return retain_pending(
                    snapshot,
                    ActivityEntityKind::Action,
                    action_id,
                    event_id,
                    wire(outcome),
                    settled_at,
                );
            };
            if current.phase != ActivityActionPhase::Running {
                return None;
            }
            let mut next = snapshot.clone();
            if let Some(action) = next.actions.get_mut(action_id) {
                action.phase = *outcome;
                action.settled_at = Some(settled_at.clone());
            }
            Some(next)
        }
        ActivityEventV1::BlockerStarted {
            blocker,
            started_at,
            ..
        } => {
            if snapshot.blockers.contains_key(&blocker.id) {
                return None;
            }
            let pending = pending_for(snapshot, ActivityEntityKind::Blocker, &blocker.id);
            let parent = snapshot.work.get(&blocker.parent_work_id);
            let phase = match pending.and_then(|pending| parse_phase(&pending.outcome)) {
                Some(phase) => phase,
                None if parent.is_some_and(|parent| parent.phase != ActivityWorkPhase::Running) => {
                    ActivityBlockerPhase::Cancelled
                }
                None => ActivityBlockerPhase::Blocked,
            };
            let settled_at = pending
                .map(|pending| pending.settled_at.clone())
                .or_else(|| {
                    (phase == ActivityBlockerPhase::Cancelled)
                        .then(|| parent.and_then(|parent| parent.settled_at.clone()))
                        .flatten()
                });
            let mut identity = blocker.clone();
            identity.label = identity.label.as_deref().map(normalize_presentation_text);
            let mut next = snapshot.clone();
            next.pending_settlements
                .remove(&pending_key(ActivityEntityKind::Blocker, &blocker.id));
            replace_bounded(
                &mut next.blockers,
                blocker.id.clone(),
                ActivityBlockerStateV1 {
                    identity,
                    phase,
                    settled_at,
                    started_at: started_at.clone(),
                },
                MAX_ACTIVITY_ENTITIES,
            );
            Some(next)
        }
        ActivityEventV1::BlockerSettled {
            blocker_id,
            event_id,
            outcome,
            settled_at,
        } => {
            let Some(current) = snapshot.blockers.get(blocker_id) else {
                return retain_pending(
                    snapshot,
                    ActivityEntityKind::Blocker,
                    blocker_id,
                    event_id,
                    wire(outcome),
                    settled_at,
                );
            };
            if current.phase != ActivityBlockerPhase::Blocked {
                return None;
            }
            let mut next = snapshot.clone();
            if let Some(blocker) = next.blockers.get_mut(blocker_id) {
                blocker.phase = *outcome;
                blocker.settled_at = Some(settled_at.clone());
            }
            Some(next)
        }
    }
}

/// `startWork`.
fn start_work(
    snapshot: &ActivitySnapshotV1,
    work: &ActivityWorkIdentityV1,
    started_at: &str,
) -> Option<ActivitySnapshotV1> {
    if snapshot.work.contains_key(&work.id) {
        return None;
    }
    let pending = pending_for(snapshot, ActivityEntityKind::Work, &work.id);
    let parent = work
        .parent_id
        .as_ref()
        .and_then(|parent_id| snapshot.work.get(parent_id));
    let phase = match pending.and_then(|pending| parse_phase(&pending.outcome)) {
        Some(phase) => phase,
        None if !is_background_work_boundary(snapshot, work)
            && parent.is_some_and(|parent| parent.phase != ActivityWorkPhase::Running) =>
        {
            ActivityWorkPhase::Cancelled
        }
        None => ActivityWorkPhase::Running,
    };
    let settled_at = pending
        .map(|pending| pending.settled_at.clone())
        .or_else(|| {
            (phase == ActivityWorkPhase::Cancelled)
                .then(|| parent.and_then(|parent| parent.settled_at.clone()))
                .flatten()
        });
    let mut identity = work.clone();
    identity.label = identity.label.as_deref().map(normalize_presentation_text);
    identity.name = identity.name.as_deref().map(normalize_presentation_text);
    let state = ActivityWorkStateV1 {
        identity,
        phase,
        settled_at: settled_at.clone(),
        started_at: started_at.to_string(),
    };
    let mut next = snapshot.clone();
    next.pending_settlements
        .remove(&pending_key(ActivityEntityKind::Work, &work.id));
    replace_bounded(
        &mut next.work,
        work.id.clone(),
        state,
        MAX_ACTIVITY_ENTITIES,
    );
    if phase == ActivityWorkPhase::Running {
        return Some(next);
    }
    let settled_at = settled_at.unwrap_or_else(|| started_at.to_string());
    Some(settle_work_tree(&next, phase, &settled_at, &work.id))
}

/// `retainPending`: remembers a settlement whose entity has not started yet.
fn retain_pending(
    snapshot: &ActivitySnapshotV1,
    entity_kind: ActivityEntityKind,
    entity_id: &str,
    event_id: &str,
    outcome: String,
    settled_at: &str,
) -> Option<ActivitySnapshotV1> {
    let key = pending_key(entity_kind, entity_id);
    if snapshot.pending_settlements.contains_key(&key) {
        return None;
    }
    let mut next = snapshot.clone();
    replace_bounded(
        &mut next.pending_settlements,
        key,
        PendingActivitySettlementV1 {
            entity_kind,
            event_id: event_id.to_string(),
            outcome,
            settled_at: settled_at.to_string(),
        },
        MAX_ACTIVITY_PENDING_SETTLEMENTS,
    );
    Some(next)
}

fn pending_for<'a>(
    snapshot: &'a ActivitySnapshotV1,
    kind: ActivityEntityKind,
    id: &str,
) -> Option<&'a PendingActivitySettlementV1> {
    snapshot.pending_settlements.get(&pending_key(kind, id))
}

fn pending_key(kind: ActivityEntityKind, id: &str) -> String {
    format!("{}:{id}", wire(&kind))
}

/// `settleWorkTree`: settles `work_id` and cancels its still-active subtree, stopping at
/// background work boundaries.
fn settle_work_tree(
    snapshot: &ActivitySnapshotV1,
    outcome: ActivityWorkPhase,
    settled_at: &str,
    work_id: &str,
) -> ActivitySnapshotV1 {
    let mut subtree: BTreeSet<String> = BTreeSet::from([work_id.to_string()]);
    let mut discovered = true;
    while discovered {
        discovered = false;
        for work in snapshot.work.values() {
            let Some(parent_id) = &work.identity.parent_id else {
                continue;
            };
            if !subtree.contains(parent_id)
                || subtree.contains(&work.identity.id)
                || is_background_work_boundary(snapshot, &work.identity)
            {
                continue;
            }
            subtree.insert(work.identity.id.clone());
            discovered = true;
        }
    }
    let mut next = snapshot.clone();
    for action in next.actions.values_mut() {
        if subtree.contains(&action.identity.parent_work_id)
            && action.phase == ActivityActionPhase::Running
        {
            action.phase = ActivityActionPhase::Cancelled;
            action.settled_at = Some(settled_at.to_string());
        }
    }
    for blocker in next.blockers.values_mut() {
        if subtree.contains(&blocker.identity.parent_work_id)
            && blocker.phase == ActivityBlockerPhase::Blocked
        {
            blocker.phase = ActivityBlockerPhase::Cancelled;
            blocker.settled_at = Some(settled_at.to_string());
        }
    }
    for work in next.work.values_mut() {
        if work.identity.id == work_id {
            work.phase = outcome;
            work.settled_at = Some(settled_at.to_string());
        } else if subtree.contains(&work.identity.id) && work.phase == ActivityWorkPhase::Running {
            work.phase = ActivityWorkPhase::Cancelled;
            work.settled_at = Some(settled_at.to_string());
        }
    }
    next
}

/// `isBackgroundWorkBoundary`: task work, or work started by a still-known action call.
fn is_background_work_boundary(
    snapshot: &ActivitySnapshotV1,
    work: &ActivityWorkIdentityV1,
) -> bool {
    if work.kind == ActivityWorkKind::Task {
        return true;
    }
    let (Some(call_id), Some(parent_id)) = (&work.call_id, &work.parent_id) else {
        return false;
    };
    snapshot
        .actions
        .contains_key(&format!("action:{parent_id}:{call_id}"))
}

fn replace_bounded<T>(values: &mut BTreeMap<String, T>, key: String, value: T, max: usize) {
    values.insert(key.clone(), value);
    while values.len() > max {
        let Some(oldest) = values.keys().find(|candidate| **candidate != key).cloned() else {
            break;
        };
        values.remove(&oldest);
    }
}

/// The wire string of a serde enum (`"completed"`, `"work"`).
fn wire<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(text)) => text,
        _ => String::new(),
    }
}

fn parse_phase<T: DeserializeOwned>(outcome: &str) -> Option<T> {
    serde_json::from_value(serde_json::Value::String(outcome.to_string())).ok()
}

#[cfg(test)]
#[path = "session_activity_tests.rs"]
mod tests;
