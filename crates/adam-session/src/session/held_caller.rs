//! Private ownership of an unanswered delegated reply across background-task receipt turns.

use std::collections::BTreeSet;

use adam_harness::types::SessionStateMap;
use adam_protocol::{DeliverHookPayload, TurnCaller};
use serde::{Deserialize, Serialize};

use crate::error::{SessionError, SessionResult};

const KEY: &str = "adam.heldDelegatedCaller";

#[cfg(test)]
#[path = "held_caller_tests.rs"]
mod tests;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HeldCaller {
    pub caller: TurnCaller,
    pub opening_turn_id: String,
    pub contributing_turn_ids: BTreeSet<String>,
}

impl HeldCaller {
    pub fn new(caller: TurnCaller, opening_turn_id: String) -> Self {
        Self {
            caller,
            contributing_turn_ids: BTreeSet::from([opening_turn_id.clone()]),
            opening_turn_id,
        }
    }

    pub fn read(state: Option<&SessionStateMap>) -> SessionResult<Option<Self>> {
        let Some(value) = state.and_then(|state| state.get(KEY)) else {
            return Ok(None);
        };
        let held: Self = serde_json::from_value(value.clone())?;
        if held.opening_turn_id.is_empty()
            || !held.contributing_turn_ids.contains(&held.opening_turn_id)
            || held.contributing_turn_ids.iter().any(String::is_empty)
        {
            return Err(SessionError::message(
                "Invalid held delegated caller binding.",
            ));
        }
        Ok(Some(held))
    }

    pub fn write(&self, state: Option<&SessionStateMap>) -> SessionResult<SessionStateMap> {
        let mut next = state.cloned().unwrap_or_default();
        next.insert(KEY.into(), serde_json::to_value(self)?);
        Ok(next)
    }

    pub fn accepts(
        &self,
        delivery: &DeliverHookPayload,
        owned_deliveries: &BTreeSet<String>,
    ) -> bool {
        if let Some(id) = delivery.task_delivery_id.as_deref() {
            return owned_deliveries.contains(id)
                && delivery
                    .caller
                    .as_ref()
                    .is_none_or(|caller| caller == &self.caller)
                && delivery
                    .task_delivery_ids
                    .as_ref()
                    .is_none_or(|ids| ids.iter().all(|id| owned_deliveries.contains(id)));
        }
        if let Some(ids) = &delivery.task_delivery_ids {
            return !ids.is_empty()
                && delivery
                    .caller
                    .as_ref()
                    .is_none_or(|caller| caller == &self.caller)
                && ids.iter().all(|id| owned_deliveries.contains(id));
        }
        if let Some(caller) = &delivery.caller {
            return caller == &self.caller;
        }
        // Human answers still pass the independent held-principal and request admission checks.
        delivery.payloads.iter().any(|payload| {
            payload
                .input_responses
                .as_ref()
                .is_some_and(|answers| !answers.is_empty())
                || payload.extra.contains_key("authorizationCallback")
        })
    }

    pub fn owned_deliveries(
        &self,
        state: Option<&SessionStateMap>,
    ) -> SessionResult<BTreeSet<String>> {
        let mut ids = BTreeSet::new();
        for run in adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(state)
            .map_err(|error| SessionError::message(error.to_string()))?
        {
            if self.contributing_turn_ids.contains(&run.origin.turn_id)
                && let Some(view) =
                    adam_tasks::workflow_tool_runs::read_workflow_task_view(&run.task)
                        .map_err(|error| SessionError::message(error.to_string()))?
            {
                // Use the same whole-ID encoder as the actual terminal notification producer.
                let delivery = crate::session_workflow_tool_run::task_settled_delivery(&view);
                if let Some(id) = delivery.task_delivery_id {
                    ids.insert(id);
                }
            }
        }
        Ok(ids)
    }

    pub fn owned_task_ids(
        &self,
        state: Option<&SessionStateMap>,
    ) -> SessionResult<BTreeSet<String>> {
        let mut ids = BTreeSet::new();
        for run in adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(state)
            .map_err(|error| SessionError::message(error.to_string()))?
        {
            if self.contributing_turn_ids.contains(&run.origin.turn_id) {
                // Keep working siblings in cohort admission; validate terminal records too.
                adam_tasks::workflow_tool_runs::read_workflow_task_view(&run.task)
                    .map_err(|error| SessionError::message(error.to_string()))?;
                ids.insert(run.task.task_id);
            }
        }
        Ok(ids)
    }
}

pub(super) fn clear(state: Option<&SessionStateMap>) -> Option<SessionStateMap> {
    state.map(|state| {
        let mut next = state.clone();
        next.remove(KEY);
        next
    })
}
