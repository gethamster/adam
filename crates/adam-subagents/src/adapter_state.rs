//! Durable state for the subagent adapter (`subagents/adapter-state.ts`), split from the adapter
//! itself so harness code can identify a delegated child run without reaching the adapter's
//! workflow-coupled behavior.

use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

/// Durable adapter kind used for delegated subagent child runs.
///
/// Framework-owned — authored channel code never constructs a subagent adapter directly. Emitted
/// by [`crate::tool::build_subagent_run_input`] when a parent dispatches a child subagent.
pub const SUBAGENT_ADAPTER_KIND: &str = "subagent";

/// Durable state carried on a subagent adapter instance.
///
/// Populated at dispatch time so the child run retains the parent lineage metadata required to
/// resume its parent when the child finishes and to forward HITL requests up the chain.
///
/// The parent's turn identifier is not duplicated here — it lives on `RunInput.parent.turn.id`,
/// the single source of truth for the child's parent-turn lineage.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentAdapterState {
    pub call_id: String,
    pub parent_continuation_token: String,
    pub parent_session_id: String,
    pub subagent_name: String,
    /// Owning task when this child was started by a background workflow tool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(flatten)]
    pub extra: JsonObject,
}

/// Narrow runtime guard for [`SubagentAdapterState`].
///
/// Framework adapters live through a JSON round-trip at every workflow step boundary, so consumers
/// that want to treat the adapter state as a structured record must validate the shape explicitly.
pub fn is_subagent_adapter_state(value: Option<&JsonObject>) -> bool {
    let Some(state) = value else {
        return false;
    };
    let non_empty_string =
        |key: &str| matches!(state.get(key), Some(JsonValue::String(value)) if !value.is_empty());
    non_empty_string("callId")
        && non_empty_string("parentContinuationToken")
        && matches!(state.get("parentSessionId"), Some(JsonValue::String(_)))
        && non_empty_string("subagentName")
        && match state.get("taskId") {
            None => true,
            Some(JsonValue::String(value)) => !value.is_empty(),
            Some(_) => false,
        }
}

/// Parses a validated [`SubagentAdapterState`] out of an adapter's durable state map.
pub fn read_subagent_adapter_state(value: Option<&JsonObject>) -> Option<SubagentAdapterState> {
    if !is_subagent_adapter_state(value) {
        return None;
    }
    serde_json::from_value(JsonValue::Object(value?.clone())).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    #[test]
    fn accepts_a_complete_state() {
        let state = object(json!({
            "callId": "call-1",
            "parentContinuationToken": "parent-token",
            "parentSessionId": "parent",
            "subagentName": "writer",
        }));
        assert!(is_subagent_adapter_state(Some(&state)));
        assert_eq!(
            read_subagent_adapter_state(Some(&state))
                .expect("state")
                .call_id,
            "call-1"
        );
    }

    #[test]
    fn rejects_incomplete_or_malformed_states() {
        assert!(!is_subagent_adapter_state(None));
        assert!(!is_subagent_adapter_state(Some(&object(json!({})))));
        assert!(!is_subagent_adapter_state(Some(&object(json!({
            "callId": "",
            "parentContinuationToken": "t",
            "parentSessionId": "p",
            "subagentName": "w",
        })))));
        assert!(!is_subagent_adapter_state(Some(&object(json!({
            "callId": "c",
            "parentContinuationToken": "t",
            "parentSessionId": "p",
            "subagentName": "w",
            "taskId": 7,
        })))));
    }

    #[test]
    fn keeps_a_task_id_and_unknown_keys() {
        let state = object(json!({
            "callId": "c",
            "parentContinuationToken": "t",
            "parentSessionId": "p",
            "subagentName": "w",
            "taskId": "task_1",
            "sandboxSessionId": "sandbox",
        }));
        let parsed = read_subagent_adapter_state(Some(&state)).expect("state");
        assert_eq!(parsed.task_id.as_deref(), Some("task_1"));
        assert_eq!(
            parsed
                .extra
                .get("sandboxSessionId")
                .and_then(JsonValue::as_str),
            Some("sandbox")
        );
        assert_eq!(
            serde_json::to_value(&parsed).unwrap(),
            JsonValue::Object(state)
        );
    }
}
