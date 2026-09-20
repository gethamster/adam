//! `subagents/handles/query.ts`.

use adam_protocol::{JsonValue, RuntimeActionResult, SubagentChildResult, SubagentResult};

use crate::handles::store::{AGENT_HANDLES_STATE_KEY, AgentHandle};
use crate::types::{SessionStateMap, state_entry};

/// Schema-free read of the agent handles from session state; every source store was validated
/// by a handle transition.
pub fn read_agent_handles(state: Option<&SessionStateMap>) -> Vec<AgentHandle> {
    let Some(raw) = state_entry(state, AGENT_HANDLES_STATE_KEY) else {
        return Vec::new();
    };
    let Some(JsonValue::Array(handles)) = raw.get("handles") else {
        return Vec::new();
    };
    handles
        .iter()
        .filter_map(|handle| serde_json::from_value(handle.clone()).ok())
        .collect()
}

/// Finds the running agent handle a child-produced result must settle: the handle whose
/// recorded operation carries the result's call id.
pub fn find_running_agent_handle(
    state: Option<&SessionStateMap>,
    call_id: &str,
) -> Option<AgentHandle> {
    read_agent_handles(state).into_iter().find(|handle| {
        matches!(handle, AgentHandle::Running { operation, .. } if operation.call_id() == call_id)
    })
}

/// A subagent result may settle a call only when a running handle records its call id.
/// Dispatch-origin failures and background receipts pass unconditionally.
pub fn is_result_bound_to_running_handle(
    state: Option<&SessionStateMap>,
    result: &RuntimeActionResult,
) -> bool {
    let RuntimeActionResult::SubagentResult(subagent) = result else {
        return true;
    };
    match subagent {
        SubagentResult::Dispatch(_) => true,
        SubagentResult::Child(child) if child.background_task.is_some() => true,
        SubagentResult::Child(child) => find_running_agent_handle(state, &child.call_id).is_some(),
    }
}

/// Strict variant for results arriving over the shared turn inbox.
pub fn is_inbox_subagent_result_from_running_handle(
    state: Option<&SessionStateMap>,
    result: &SubagentChildResult,
) -> bool {
    find_running_agent_handle(state, &result.call_id).is_some()
}
