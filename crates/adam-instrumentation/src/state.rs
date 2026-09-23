//! Durable per-provider, per-operation state (`instrumentation/state.ts`).
//!
//! Provider state lives in the durable execution context, not in the harness, so a value staged
//! by `action.started` in one process is still there when `action.completed` runs in another. All
//! reads and writes go through [`current_context`]; outside an active scope every read returns
//! `None` and every write is a no-op, matching eve's `contextStorage.getStore()` guard.

use std::collections::HashMap;

use adam_context::container::current_context;
use adam_context::context_key;
use adam_context::key::ContextReaderExt;
use adam_protocol::json::JsonValue;
use serde::{Deserialize, Serialize};

/// What every provider has staged, flattened into one durable slot.
///
/// Flat rather than nested by provider, because every read and write is already scoped to a
/// single `(provider, operation)` pair -- nesting would buy a grouping nothing asks for and make
/// releasing one operation a two-level rewrite.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct InstrumentationStateRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    abandoned: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value: Option<JsonValue>,
}

#[derive(Clone, Debug, Default)]
pub struct InstrumentationStateOwner {
    pub attempt_id: Option<String>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
}

type InstrumentationStateMap = HashMap<String, InstrumentationStateRecord>;

context_key!(
    /// Provider state lives in serialized context, seeded under this key
    /// (`SERIALIZED_INSTRUMENTATION_STATE_KEYS.providerState`).
    static INSTRUMENTATION_STATE_KEY: InstrumentationStateMap = "eve.harness.instrumentationState"
);

/// One provider's view of its own state for one operation (`InstrumentationStateSlot`).
pub struct InstrumentationStateSlot {
    key: String,
    owner: InstrumentationStateOwner,
    active: bool,
}

impl InstrumentationStateSlot {
    /// Stages a value; `None` releases the slot.
    pub fn get(&self) -> Option<JsonValue> {
        if !self.active {
            return None;
        }
        current_context()?
            .lock()
            .get(&INSTRUMENTATION_STATE_KEY)
            .and_then(|state| state.get(&self.key))
            .and_then(|record| record.value.clone())
    }

    /// Makes later reads empty and writes no-ops.
    pub fn revoke(&mut self) {
        self.active = false;
    }

    pub fn set(&self, value: Option<JsonValue>) {
        if !self.active {
            return;
        }
        let key = self.key.clone();
        let owner = self.owner.clone();
        write_instrumentation_state(move |state| {
            let Some(value) = value else {
                let mut next = state;
                next.remove(&key);
                return next;
            };
            let mut next = state;
            let abandoned = next.get(&key).and_then(|r| r.abandoned);
            let mut record = InstrumentationStateRecord {
                value: Some(value),
                abandoned,
                ..Default::default()
            };
            assign_owner(&mut record, &owner);
            next.insert(key.clone(), record);
            next
        });
    }
}

/// Scopes state to one provider and one operation.
///
/// Two providers handling the same event get separate slots, and the same provider gets a
/// separate slot per operation, so neither can read or clobber the other's.
pub fn instrumentation_state_slot(
    provider: &str,
    idempotency_key: &str,
    owner: InstrumentationStateOwner,
) -> InstrumentationStateSlot {
    InstrumentationStateSlot {
        key: state_key(provider, idempotency_key),
        owner,
        active: true,
    }
}

/// Persists that a provider's start handler timed out for this operation.
pub fn abandon_instrumentation_state(
    provider: &str,
    idempotency_key: &str,
    owner: InstrumentationStateOwner,
) {
    let key = state_key(provider, idempotency_key);
    write_instrumentation_state(move |state| {
        let mut next = state;
        let current = next.get(&key);
        let resolved_owner = InstrumentationStateOwner {
            attempt_id: owner
                .attempt_id
                .or_else(|| current.and_then(|c| c.attempt_id.clone())),
            session_id: owner
                .session_id
                .or_else(|| current.and_then(|c| c.session_id.clone())),
            turn_id: owner
                .turn_id
                .or_else(|| current.and_then(|c| c.turn_id.clone())),
        };
        let mut record = InstrumentationStateRecord {
            abandoned: Some(true),
            value: current.and_then(|c| c.value.clone()),
            ..Default::default()
        };
        assign_owner(&mut record, &resolved_owner);
        next.insert(key.clone(), record);
        next
    });
}

pub fn is_instrumentation_state_abandoned(provider: &str, idempotency_key: &str) -> bool {
    let key = state_key(provider, idempotency_key);
    current_context()
        .and_then(|ctx| {
            ctx.lock()
                .get(&INSTRUMENTATION_STATE_KEY)
                .and_then(|state| state.get(&key))
                .map(|record| record.abandoned == Some(true))
        })
        .unwrap_or(false)
}

/// Releases one operation across namespaces, including providers no longer registered.
pub fn release_all_instrumentation_state(idempotency_key: &str) {
    let suffix = format!("\0{idempotency_key}");
    release_matching_instrumentation_state(move |key, _| key.ends_with(&suffix));
}

/// Releases attempt-owned children across namespaces when their terminals are omitted.
pub fn release_all_instrumentation_attempt_state(attempt_id: &str) {
    let attempt_id = attempt_id.to_string();
    release_matching_instrumentation_state(move |_, record| {
        record.attempt_id.as_deref() == Some(attempt_id.as_str())
    });
}

/// Releases every slot owned by one session or turn. A turn's cleanup keeps the state of any
/// action an admitted background task still owns, so that task's terminal can read and release it
/// later (eve's `backgroundActionKeys`).
pub fn release_all_instrumentation_turn_state(session_id: &str, turn_id: Option<&str>) {
    let protected_actions = match turn_id {
        None => std::collections::HashSet::new(),
        Some(turn_id) => background_action_keys(session_id, turn_id),
    };
    let session_id = session_id.to_string();
    let turn_id = turn_id.map(str::to_string);
    release_matching_instrumentation_state(move |key, record| {
        record.session_id.as_deref() == Some(session_id.as_str())
            && (turn_id.is_none() || record.turn_id.as_deref() == turn_id.as_deref())
            && !protected_actions.contains(instrumentation_state_operation_id(key))
    });
}

fn instrumentation_state_operation_id(key: &str) -> &str {
    key.split_once('\0').map_or(key, |(_, operation)| operation)
}

fn background_action_keys(session_id: &str, turn_id: &str) -> std::collections::HashSet<String> {
    let Some(ctx) = current_context() else {
        return std::collections::HashSet::new();
    };
    let guard = ctx.lock();
    let Some(actions) = guard.get(&INSTRUMENTATION_ACTION_STATE_KEY) else {
        return std::collections::HashSet::new();
    };
    actions
        .iter()
        .filter(|(_, action)| {
            action.task_id.is_some()
                && action.scope.session_id == session_id
                && action.scope.turn_id == turn_id
        })
        .map(|(key, _)| key.clone())
        .collect()
}

fn release_matching_instrumentation_state(
    matches: impl Fn(&str, &InstrumentationStateRecord) -> bool + Send + 'static,
) {
    let Some(ctx) = current_context() else {
        return;
    };
    let has_match = {
        let guard = ctx.lock();
        guard
            .get(&INSTRUMENTATION_STATE_KEY)
            .is_some_and(|state| state.iter().any(|(k, v)| matches(k, v)))
    };
    if !has_match {
        return;
    }
    write_instrumentation_state(move |state| {
        state.into_iter().filter(|(k, v)| !matches(k, v)).collect()
    });
}

fn write_instrumentation_state(
    update: impl FnOnce(InstrumentationStateMap) -> InstrumentationStateMap,
) {
    let Some(ctx) = current_context() else {
        return;
    };
    ctx.lock().update(&INSTRUMENTATION_STATE_KEY, |state| {
        update(state.cloned().unwrap_or_default())
    });
}

fn assign_owner(record: &mut InstrumentationStateRecord, owner: &InstrumentationStateOwner) {
    if owner.attempt_id.is_some() {
        record.attempt_id = owner.attempt_id.clone();
    }
    if owner.session_id.is_some() {
        record.session_id = owner.session_id.clone();
    }
    if owner.turn_id.is_some() {
        record.turn_id = owner.turn_id.clone();
    }
}

/// A provider name cannot contain NUL, so the pair cannot be ambiguous.
fn state_key(provider: &str, idempotency_key: &str) -> String {
    format!("{provider}\0{idempotency_key}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::container::{ContextContainer, scoped, share};

    async fn in_scope<F: std::future::Future>(f: F) -> F::Output {
        scoped(share(ContextContainer::new()), f).await
    }

    #[tokio::test]
    async fn slot_set_and_get_round_trips() {
        in_scope(async {
            let slot = instrumentation_state_slot(
                "provider-a",
                "op-1",
                InstrumentationStateOwner::default(),
            );
            assert_eq!(slot.get(), None);
            slot.set(Some(JsonValue::String("hi".into())));
            assert_eq!(slot.get(), Some(JsonValue::String("hi".into())));
        })
        .await;
    }

    #[tokio::test]
    async fn separate_providers_do_not_clobber_each_other() {
        in_scope(async {
            let a = instrumentation_state_slot("a", "op-1", InstrumentationStateOwner::default());
            let b = instrumentation_state_slot("b", "op-1", InstrumentationStateOwner::default());
            a.set(Some(JsonValue::String("a-value".into())));
            b.set(Some(JsonValue::String("b-value".into())));
            assert_eq!(a.get(), Some(JsonValue::String("a-value".into())));
            assert_eq!(b.get(), Some(JsonValue::String("b-value".into())));
        })
        .await;
    }

    #[tokio::test]
    async fn revoke_makes_reads_empty_and_writes_no_ops() {
        in_scope(async {
            let mut slot =
                instrumentation_state_slot("a", "op-1", InstrumentationStateOwner::default());
            slot.set(Some(JsonValue::String("v".into())));
            slot.revoke();
            assert_eq!(slot.get(), None);
            slot.set(Some(JsonValue::String("v2".into())));
            let fresh =
                instrumentation_state_slot("a", "op-1", InstrumentationStateOwner::default());
            assert_eq!(fresh.get(), Some(JsonValue::String("v".into())));
        })
        .await;
    }

    #[tokio::test]
    async fn abandon_marks_state_and_release_clears_it() {
        in_scope(async {
            let owner = InstrumentationStateOwner {
                session_id: Some("s1".into()),
                turn_id: Some("t1".into()),
                ..Default::default()
            };
            abandon_instrumentation_state("a", "op-1", owner);
            assert!(is_instrumentation_state_abandoned("a", "op-1"));
            release_all_instrumentation_state("op-1");
            assert!(!is_instrumentation_state_abandoned("a", "op-1"));
        })
        .await;
    }

    #[tokio::test]
    async fn release_turn_state_scopes_by_session_and_turn() {
        in_scope(async {
            let owner_t1 = InstrumentationStateOwner {
                session_id: Some("s1".into()),
                turn_id: Some("t1".into()),
                ..Default::default()
            };
            let owner_t2 = InstrumentationStateOwner {
                session_id: Some("s1".into()),
                turn_id: Some("t2".into()),
                ..Default::default()
            };
            let a = instrumentation_state_slot("p", "op-t1", owner_t1);
            let b = instrumentation_state_slot("p", "op-t2", owner_t2);
            a.set(Some(JsonValue::Bool(true)));
            b.set(Some(JsonValue::Bool(true)));
            release_all_instrumentation_turn_state("s1", Some("t1"));
            assert_eq!(a.get(), None);
            assert_eq!(b.get(), Some(JsonValue::Bool(true)));
        })
        .await;
    }

    #[tokio::test]
    async fn outside_a_scope_reads_and_writes_are_inert() {
        let slot = instrumentation_state_slot("a", "op-1", InstrumentationStateOwner::default());
        assert_eq!(slot.get(), None);
        slot.set(Some(JsonValue::Bool(true)));
        assert_eq!(slot.get(), None);
    }
}

// ---------------------------------------------------------------------------------------------
// Action and input scope correlation (also `instrumentation/state.ts`)
// ---------------------------------------------------------------------------------------------

use crate::lifecycle::InstrumentationAttemptScope;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "InstrumentationActionStateWire")]
struct InstrumentationActionState {
    scope: InstrumentationAttemptScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_id: Option<String>,
}

/// The durable form, plus the previous scope-only record eve still reads
/// (`deserializeActionStates`).
#[derive(Deserialize)]
#[serde(untagged)]
enum InstrumentationActionStateWire {
    #[serde(rename_all = "camelCase")]
    Current {
        scope: InstrumentationAttemptScope,
        #[serde(default)]
        task_id: Option<String>,
    },
    ScopeOnly(InstrumentationAttemptScope),
}

impl From<InstrumentationActionStateWire> for InstrumentationActionState {
    fn from(wire: InstrumentationActionStateWire) -> Self {
        match wire {
            InstrumentationActionStateWire::Current { scope, task_id } => {
                InstrumentationActionState { scope, task_id }
            }
            InstrumentationActionStateWire::ScopeOnly(scope) => InstrumentationActionState {
                scope,
                task_id: None,
            },
        }
    }
}

type InstrumentationActionStateMap = HashMap<String, InstrumentationActionState>;
type InstrumentationScopeMap = HashMap<String, InstrumentationAttemptScope>;

context_key!(static INSTRUMENTATION_ACTION_STATE_KEY: InstrumentationActionStateMap = "eve.harness.instrumentationActionScopes");
context_key!(static INSTRUMENTATION_INPUT_SCOPE_KEY: InstrumentationScopeMap = "eve.harness.instrumentationInputScopes");

#[derive(Clone, Debug)]
pub struct InstrumentationActionCorrelation {
    pub idempotency_key: String,
    pub scope: InstrumentationAttemptScope,
}

fn write_action_state(
    update: impl FnOnce(InstrumentationActionStateMap) -> InstrumentationActionStateMap,
) {
    let Some(ctx) = current_context() else {
        return;
    };
    ctx.lock()
        .update(&INSTRUMENTATION_ACTION_STATE_KEY, |state| {
            update(state.cloned().unwrap_or_default())
        });
}

/// Remembers where a durable runtime action originated.
pub fn remember_instrumentation_action_scope(
    idempotency_key: &str,
    scope: InstrumentationAttemptScope,
) {
    let idempotency_key = idempotency_key.to_string();
    write_action_state(move |mut state| {
        let task_id = state.get(&idempotency_key).and_then(|s| s.task_id.clone());
        state.insert(
            idempotency_key,
            InstrumentationActionState { scope, task_id },
        );
        state
    });
}

/// Remembers where a durable input request originated.
pub fn remember_instrumentation_input_scope(
    idempotency_key: &str,
    scope: InstrumentationAttemptScope,
) {
    let idempotency_key = idempotency_key.to_string();
    let Some(ctx) = current_context() else {
        return;
    };
    ctx.lock()
        .update(&INSTRUMENTATION_INPUT_SCOPE_KEY, |state| {
            let mut next = state.cloned().unwrap_or_default();
            next.insert(idempotency_key, scope);
            next
        });
}

/// Reads and releases one durable input request's originating scope.
pub fn take_instrumentation_input_scope(
    idempotency_key: &str,
) -> Option<InstrumentationAttemptScope> {
    let ctx = current_context()?;
    let scope = ctx
        .lock()
        .get(&INSTRUMENTATION_INPUT_SCOPE_KEY)
        .and_then(|state| state.get(idempotency_key))
        .cloned()?;
    let key = idempotency_key.to_string();
    ctx.lock()
        .update(&INSTRUMENTATION_INPUT_SCOPE_KEY, |state| {
            let mut next = state.cloned().unwrap_or_default();
            next.remove(&key);
            next
        });
    Some(scope)
}

/// Binds an admitted background task to the action that started it.
pub fn remember_instrumentation_background_task(
    task_id: &str,
    correlation: InstrumentationActionCorrelation,
) {
    let task_id = task_id.to_string();
    write_action_state(move |mut state| {
        let scope = state
            .get(&correlation.idempotency_key)
            .map(|s| s.scope.clone())
            .unwrap_or(correlation.scope);
        state.insert(
            correlation.idempotency_key,
            InstrumentationActionState {
                scope,
                task_id: Some(task_id),
            },
        );
        state
    });
}

/// Binds a background task when its executor admits the originating call.
pub fn remember_instrumentation_background_task_for_call(
    session_id: &str,
    call_id: &str,
    task_id: &str,
) {
    if let Some(correlation) = find_instrumentation_action_scope_for_call(session_id, call_id) {
        remember_instrumentation_background_task(task_id, correlation);
    }
}

pub fn find_instrumentation_action_scope_for_call(
    session_id: &str,
    call_id: &str,
) -> Option<InstrumentationActionCorrelation> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    let actions = guard.get(&INSTRUMENTATION_ACTION_STATE_KEY)?;
    for candidate in actions.values() {
        let idempotency_key =
            crate::lifecycle::action_idempotency_key(session_id, &candidate.scope.turn_id, call_id);
        if let Some(action) = actions.get(&idempotency_key) {
            return Some(InstrumentationActionCorrelation {
                idempotency_key,
                scope: action.scope.clone(),
            });
        }
    }
    None
}

/// Reads and releases one durable runtime action's originating scope.
pub fn take_instrumentation_action_scope_for_call(
    session_id: &str,
    call_id: &str,
) -> Option<InstrumentationActionCorrelation> {
    let correlation = find_instrumentation_action_scope_for_call(session_id, call_id)?;
    release_instrumentation_action_correlation(&correlation.idempotency_key);
    Some(correlation)
}

/// Reads and releases the action correlation owned by a terminal background task.
pub fn take_instrumentation_action_scope_for_task(
    task_id: &str,
) -> Option<InstrumentationActionCorrelation> {
    let ctx = current_context()?;
    let found = {
        let guard = ctx.lock();
        let actions = guard.get(&INSTRUMENTATION_ACTION_STATE_KEY)?;
        actions.iter().find_map(|(idempotency_key, action)| {
            (action.task_id.as_deref() == Some(task_id))
                .then(|| (idempotency_key.clone(), action.scope.clone()))
        })
    };
    let (idempotency_key, scope) = found?;
    release_instrumentation_action_correlation(&idempotency_key);
    Some(InstrumentationActionCorrelation {
        idempotency_key,
        scope,
    })
}

/// Takes every still-open action owned by one session or turn.
pub fn take_instrumentation_action_scopes(
    session_id: &str,
    turn_id: Option<&str>,
) -> Vec<InstrumentationActionCorrelation> {
    let Some(ctx) = current_context() else {
        return Vec::new();
    };
    let correlations: Vec<InstrumentationActionCorrelation> = {
        let guard = ctx.lock();
        let Some(actions) = guard.get(&INSTRUMENTATION_ACTION_STATE_KEY) else {
            return Vec::new();
        };
        actions
            .iter()
            .filter(|(_, action)| {
                action.scope.session_id == session_id
                    && (turn_id.is_none() || Some(action.scope.turn_id.as_str()) == turn_id)
                    && (turn_id.is_none() || action.task_id.is_none())
            })
            .map(
                |(idempotency_key, action)| InstrumentationActionCorrelation {
                    idempotency_key: idempotency_key.clone(),
                    scope: action.scope.clone(),
                },
            )
            .collect()
    };
    if correlations.is_empty() {
        return correlations;
    }
    let keys: Vec<String> = correlations
        .iter()
        .map(|c| c.idempotency_key.clone())
        .collect();
    write_action_state(move |mut state| {
        for key in &keys {
            state.remove(key);
        }
        state
    });
    correlations
}

fn release_instrumentation_action_correlation(idempotency_key: &str) {
    let idempotency_key = idempotency_key.to_string();
    write_action_state(move |mut state| {
        state.remove(&idempotency_key);
        state
    });
}
