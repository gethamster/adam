//! Carrying observability state across discarded or partially committed steps
//! (`shared/serialized-observability-state.ts`).
//!
//! Both helpers work on serialized workflow contexts (the JSON a step commits), so they live
//! beside the other wire shapes: the session layer applies them to step results, and the
//! instrumentation runtime's tests restore contexts through them.

use std::collections::HashSet;

use crate::{JsonObject, JsonValue};

/// The serialized context slots holding instrumentation state
/// (`SERIALIZED_INSTRUMENTATION_STATE_KEYS`).
pub mod serialized_instrumentation_state_keys {
    /// Channel deliveries still open on the session (`activeChannelDeliveries`).
    pub const ACTIVE_CHANNEL_DELIVERIES: &str = "eve.activeChannelDeliveries";
    /// Durable action scopes, keyed by action idempotency key (`actionScopes`).
    pub const ACTION_SCOPES: &str = "eve.harness.instrumentationActionScopes";
    /// Durable input-request scopes (`inputScopes`).
    pub const INPUT_SCOPES: &str = "eve.harness.instrumentationInputScopes";
    /// Provider state slots, keyed `<provider>\0<operation key>` (`providerState`).
    pub const PROVIDER_STATE: &str = "eve.harness.instrumentationState";

    /// Every key, in eve's declaration order (`Object.values(SERIALIZED_INSTRUMENTATION_STATE_KEYS)`).
    pub const ALL: [&str; 4] = [
        ACTIVE_CHANNEL_DELIVERIES,
        ACTION_SCOPES,
        INPUT_SCOPES,
        PROVIDER_STATE,
    ];
}

use serialized_instrumentation_state_keys as keys;

/// The serialized agent-trace slot (`AgentTraceContextKey`).
pub const SERIALIZED_AGENT_TRACE_STATE_KEY: &str = "eve.harness.agentTrace";

/// Keeps instrumentation state needed to settle operations opened by a discarded step
/// (`preserveSerializedInstrumentationState`).
pub fn preserve_serialized_instrumentation_state(
    original: &JsonObject,
    interrupted: &JsonObject,
) -> JsonObject {
    let mut preserved = original.clone();
    for key in keys::ALL {
        if let Some(state) = interrupted.get(key) {
            preserved.insert(key.to_string(), state.clone());
        }
    }
    preserved
}

/// Keeps only the observability state a retained background task needs before readiness
/// (`preserveSerializedBackgroundTaskObservabilityState`).
///
/// `original` is the context the committed task transition starts from; `completed` is the
/// context the step produced. Only the action scopes owned by `task_ids`, their provider state,
/// and their trace anchors, actions and (transitively) child invocations move across.
pub fn preserve_serialized_background_task_observability_state<'a>(
    original: &JsonObject,
    completed: &JsonObject,
    task_ids: impl IntoIterator<Item = &'a str>,
) -> JsonObject {
    let task_ids: HashSet<&str> = task_ids.into_iter().collect();
    let actions: JsonObject = as_record(completed.get(keys::ACTION_SCOPES))
        .iter()
        .filter(|(_, value)| {
            as_record(Some(value))
                .get("taskId")
                .and_then(JsonValue::as_str)
                .is_some_and(|task_id| task_ids.contains(task_id))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let action_ids: HashSet<String> = actions.keys().cloned().collect();
    if action_ids.is_empty() {
        return original.clone();
    }

    let preserved = merge_serialized_record(original, keys::ACTION_SCOPES, actions);
    let provider_state: JsonObject = as_record(completed.get(keys::PROVIDER_STATE))
        .iter()
        .filter(|(key, _)| {
            key.split_once('\0')
                .is_some_and(|(_, operation)| action_ids.contains(operation))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut preserved = merge_serialized_record(&preserved, keys::PROVIDER_STATE, provider_state);

    let completed_trace = as_record(completed.get(SERIALIZED_AGENT_TRACE_STATE_KEY));
    let trace_action_anchors = select_entries(completed_trace.get("actionAnchors"), &action_ids);
    let trace_actions = select_entries(completed_trace.get("actions"), &action_ids);
    let mut retained_call_ids: HashSet<String> = trace_action_anchors
        .values()
        .chain(trace_actions.values())
        .filter_map(|value| {
            as_record(Some(value))
                .get("callId")?
                .as_str()
                .map(str::to_string)
        })
        .collect();
    let trace_invocations = select_owned_invocations(
        completed_trace.get("invocations"),
        &action_ids,
        &mut retained_call_ids,
    );
    if trace_action_anchors.is_empty() && trace_actions.is_empty() && trace_invocations.is_empty() {
        return preserved;
    }
    let original_trace = as_record(original.get(SERIALIZED_AGENT_TRACE_STATE_KEY));
    let merged = |field: &str, entries: JsonObject| {
        let mut record = as_record(original_trace.get(field));
        record.extend(entries);
        JsonValue::Object(record)
    };
    let mut trace = JsonObject::new();
    trace.insert(
        "actionAnchors".into(),
        merged("actionAnchors", trace_action_anchors),
    );
    trace.insert("actions".into(), merged("actions", trace_actions));
    trace.insert(
        "invocations".into(),
        merged("invocations", trace_invocations),
    );
    trace.insert(
        "sessions".into(),
        JsonValue::Object(as_record(original_trace.get("sessions"))),
    );
    trace.insert(
        "turns".into(),
        JsonValue::Object(as_record(original_trace.get("turns"))),
    );
    preserved.insert(
        SERIALIZED_AGENT_TRACE_STATE_KEY.to_string(),
        JsonValue::Object(trace),
    );
    preserved
}

fn select_entries(value: Option<&JsonValue>, keys: &HashSet<String>) -> JsonObject {
    as_record(value)
        .into_iter()
        .filter(|(key, _)| keys.contains(key))
        .collect()
}

/// The invocations keyed by a retained action, plus every invocation whose parent action call is
/// retained, transitively (`selectOwnedInvocations`).
fn select_owned_invocations(
    value: Option<&JsonValue>,
    action_ids: &HashSet<String>,
    retained_call_ids: &mut HashSet<String>,
) -> JsonObject {
    let mut pending: Vec<(String, JsonValue)> = as_record(value).into_iter().collect();
    let mut selected = JsonObject::new();
    let mut found = true;
    while found {
        found = false;
        let mut index = pending.len();
        while index > 0 {
            index -= 1;
            let (key, candidate) = &pending[index];
            let invocation = as_record(Some(candidate));
            let owned = action_ids.contains(key)
                || invocation
                    .get("parentActionCallId")
                    .and_then(JsonValue::as_str)
                    .is_some_and(|call_id| retained_call_ids.contains(call_id));
            if !owned {
                continue;
            }
            if let Some(call_id) = invocation.get("callId").and_then(JsonValue::as_str) {
                retained_call_ids.insert(call_id.to_string());
            }
            let (key, candidate) = pending.remove(index);
            selected.insert(key, candidate);
            found = true;
        }
    }
    selected
}

fn merge_serialized_record(context: &JsonObject, key: &str, entries: JsonObject) -> JsonObject {
    let mut next = context.clone();
    if entries.is_empty() {
        return next;
    }
    let mut record = as_record(context.get(key));
    record.extend(entries);
    next.insert(key.to_string(), JsonValue::Object(record));
    next
}

fn as_record(value: Option<&JsonValue>) -> JsonObject {
    match value {
        Some(JsonValue::Object(record)) => record.clone(),
        _ => JsonObject::new(),
    }
}

#[cfg(test)]
mod tests {
    //! eve `instrumentation/state.test.ts`, the two `preserveSerialized*` cases.
    use serde_json::json;

    use super::*;

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    #[test]
    fn preserves_state_from_a_discarded_step() {
        assert_eq!(
            preserve_serialized_instrumentation_state(
                &object(json!({ "authored": "original" })),
                &object(json!({ "eve.harness.instrumentationState": { "state": true } })),
            ),
            object(json!({
                "authored": "original",
                "eve.harness.instrumentationState": { "state": true },
            }))
        );
    }

    #[test]
    fn preserves_only_observability_state_owned_by_committed_background_tasks() {
        let existing_action = "action:session-1:turn-0:existing";
        let background_action = "action:session-1:turn-1:background";
        let unrelated_action = "action:session-1:turn-1:unrelated";
        let original = object(json!({
            "authored": "original",
            "eve.activeChannelDeliveries": { "existing": true },
            "eve.harness.agentTrace": {
                "actionAnchors": { existing_action: { "callId": "existing", "trace": "existing" } },
                "actions": { existing_action: { "callId": "existing", "trace": "existing" } },
                "invocations": {
                    "invocation-existing": {
                        "callId": "existing-child",
                        "parentActionCallId": "existing",
                    },
                },
                "sessions": { "session-1": { "trace": "session" } },
                "turns": { "session-1\u{0}turn-0": { "trace": "turn" } },
            },
            "eve.harness.instrumentationActionScopes": {
                existing_action: { "scope": { "turnId": "turn-0" }, "taskId": "task-existing" },
            },
            "eve.harness.instrumentationInputScopes": { "existing": { "turnId": "turn-0" } },
            "eve.harness.instrumentationState": {
                format!("sink\u{0}{existing_action}"): { "value": "existing" },
            },
        }));
        let completed = object(json!({
            "authored": "completed",
            "eve.activeChannelDeliveries": { "unrelated": true },
            "eve.harness.agentTrace": {
                "actionAnchors": {
                    background_action: { "callId": "background", "trace": "background" },
                    unrelated_action: { "callId": "unrelated", "trace": "unrelated" },
                },
                "actions": {
                    background_action: { "callId": "background", "trace": "background" },
                    unrelated_action: { "callId": "unrelated", "trace": "unrelated" },
                },
                "invocations": {
                    "invocation-background": {
                        "callId": "background-child",
                        "parentActionCallId": "background",
                    },
                    "invocation-background-nested": {
                        "callId": "background-grandchild",
                        "parentActionCallId": "background-child",
                    },
                    "invocation-unrelated": {
                        "callId": "unrelated-child",
                        "parentActionCallId": "unrelated",
                    },
                },
                "sessions": { "session-2": { "trace": "unrelated" } },
                "turns": { "session-1\u{0}turn-1": { "trace": "unrelated" } },
            },
            "eve.harness.instrumentationActionScopes": {
                background_action: { "scope": { "turnId": "turn-1" }, "taskId": "task-1" },
                unrelated_action: { "scope": { "turnId": "turn-1" }, "taskId": "task-2" },
            },
            "eve.harness.instrumentationInputScopes": { "unrelated": { "turnId": "turn-1" } },
            "eve.harness.instrumentationState": {
                format!("sink\u{0}{background_action}"): { "value": "background" },
                format!("sink\u{0}{unrelated_action}"): { "value": "unrelated" },
            },
        }));

        let mut expected = original.clone();
        expected.insert(
            "eve.harness.agentTrace".into(),
            json!({
                "actionAnchors": {
                    existing_action: { "callId": "existing", "trace": "existing" },
                    background_action: { "callId": "background", "trace": "background" },
                },
                "actions": {
                    existing_action: { "callId": "existing", "trace": "existing" },
                    background_action: { "callId": "background", "trace": "background" },
                },
                "invocations": {
                    "invocation-existing": {
                        "callId": "existing-child",
                        "parentActionCallId": "existing",
                    },
                    "invocation-background": {
                        "callId": "background-child",
                        "parentActionCallId": "background",
                    },
                    "invocation-background-nested": {
                        "callId": "background-grandchild",
                        "parentActionCallId": "background-child",
                    },
                },
                "sessions": { "session-1": { "trace": "session" } },
                "turns": { "session-1\u{0}turn-0": { "trace": "turn" } },
            }),
        );
        expected.insert(
            "eve.harness.instrumentationActionScopes".into(),
            json!({
                existing_action: { "scope": { "turnId": "turn-0" }, "taskId": "task-existing" },
                background_action: { "scope": { "turnId": "turn-1" }, "taskId": "task-1" },
            }),
        );
        expected.insert(
            "eve.harness.instrumentationState".into(),
            json!({
                format!("sink\u{0}{existing_action}"): { "value": "existing" },
                format!("sink\u{0}{background_action}"): { "value": "background" },
            }),
        );

        assert_eq!(
            preserve_serialized_background_task_observability_state(
                &original,
                &completed,
                ["task-1"],
            ),
            expected
        );
    }

    #[test]
    fn a_step_without_task_owned_actions_keeps_the_original_context() {
        let original = object(json!({ "authored": "original" }));
        let completed = object(json!({
            "authored": "completed",
            "eve.harness.instrumentationActionScopes": {
                "action:s:t:c": { "scope": {}, "taskId": "task-2" },
            },
        }));
        assert_eq!(
            preserve_serialized_background_task_observability_state(
                &original,
                &completed,
                ["task-1"],
            ),
            original
        );
    }
}
