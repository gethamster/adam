//! The activity cohort a turn reports under (`execution/activity-cohort.ts`).
//!
//! A session with an activity observer groups its work by the root turn that started it
//! (`ActivityRootTurnIdKey`) and tracks the input/authorization requests still blocking that
//! work (`ActivityPendingBlockersKey`). A fresh user message starts a new cohort; an answer, an
//! authorization callback or a task wake rejoins the cohort that asked for it.

use std::collections::HashSet;

use adam_context::ContextContainer;
use adam_context::ContextReaderExt;
use adam_context::keys::{
    ACTIVITY_OBSERVER_KEY, ACTIVITY_PENDING_BLOCKERS_KEY, ACTIVITY_ROOT_TURN_ID_KEY,
};
use adam_harness::authorization::PendingAuthorizationState;
use adam_harness::pending_input_batches::{
    activity_request_ids_for_root_turn, activity_root_turn_id_for_input_responses,
};
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue, StreamEventBody};

/// Selects the activity root for one delivery (`updateActivityRootForDelivery`).
pub fn update_activity_root_for_delivery(
    ctx: &mut ContextContainer,
    active_turn_id: &str,
    delivery: Option<&DeliverHookPayload>,
    session_state: Option<&JsonObject>,
    task_root_turn_id: Option<&str>,
) {
    if !ctx.has(&ACTIVITY_OBSERVER_KEY) {
        return;
    }
    if let Some(root) = task_root_turn_id {
        ctx.set(&ACTIVITY_ROOT_TURN_ID_KEY, root.to_string());
        return;
    }
    let Some(delivery) = delivery else {
        return;
    };
    let has_message = delivery
        .payloads
        .iter()
        .any(|payload| payload.message.is_some());
    if has_message && delivery.task_delivery_id.is_none() {
        ctx.set(&ACTIVITY_ROOT_TURN_ID_KEY, active_turn_id.to_string());
        ctx.delete(&ACTIVITY_PENDING_BLOCKERS_KEY);
        return;
    }
    let response_ids: HashSet<String> = delivery
        .payloads
        .iter()
        .flat_map(|payload| payload.input_responses.iter().flatten())
        .map(|response| response.request_id.to_string())
        .collect();
    if response_ids.is_empty() {
        return;
    }
    let root_turn_id = activity_root_turn_id_for_input_responses(session_state, &response_ids)
        .or_else(|| ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).cloned())
        .unwrap_or_else(|| active_turn_id.to_string());
    ctx.set(
        &ACTIVITY_PENDING_BLOCKERS_KEY,
        activity_request_ids_for_root_turn(session_state, &root_turn_id),
    );
    ctx.set(&ACTIVITY_ROOT_TURN_ID_KEY, root_turn_id);
}

/// Rejoins the cohort whose authorization challenges these callbacks answer
/// (`restoreAuthorizationActivity`), and clears the answered attempts from its blockers.
pub fn restore_authorization_activity(
    ctx: &mut ContextContainer,
    attempt_ids: &[String],
    pending: &PendingAuthorizationState,
) {
    let roots = pending.activity_root_turn_ids.as_ref();
    let root_turn_id = attempt_ids
        .iter()
        .find_map(|id| {
            roots
                .and_then(|roots| roots.get(id))
                .filter(|root| !root.is_empty())
        })
        .cloned();
    if let Some(root_turn_id) = root_turn_id {
        let blockers: Vec<String> = roots
            .into_iter()
            .flatten()
            .filter(|(_, candidate)| **candidate == root_turn_id)
            .map(|(id, _)| id.clone())
            .collect();
        ctx.set(&ACTIVITY_ROOT_TURN_ID_KEY, root_turn_id);
        ctx.set(&ACTIVITY_PENDING_BLOCKERS_KEY, blockers);
    }
    clear_activity_blockers(ctx, attempt_ids);
}

/// Tracks the requests blocking the active cohort as their events are emitted
/// (`updateActivityBlockers`).
pub fn update_activity_blockers(ctx: &mut ContextContainer, event: &StreamEventBody) {
    if !ctx.has(&ACTIVITY_OBSERVER_KEY) {
        return;
    }
    let Ok(value) = serde_json::to_value(event) else {
        return;
    };
    let data = &value["data"];
    let ids = |list: &str| -> Vec<String> {
        data[list]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["requestId"].as_str().map(str::to_string))
            .collect()
    };
    match value["type"].as_str() {
        Some("input.requested") => add_activity_blockers(ctx, &ids("requests")),
        Some("input.resolved") => clear_activity_blockers(ctx, &ids("resolutions")),
        Some("authorization.required") => {
            add_activity_blockers(ctx, &[authorization_blocker_id(data)])
        }
        Some("authorization.completed") => {
            clear_activity_blockers(ctx, &[authorization_blocker_id(data)])
        }
        _ => {}
    }
}

/// Removes answered requests from the cohort's blockers (`clearActivityBlockers`).
pub fn clear_activity_blockers(ctx: &mut ContextContainer, ids: &[String]) {
    let remaining: Vec<String> = ctx
        .get(&ACTIVITY_PENDING_BLOCKERS_KEY)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|id| !ids.contains(id))
        .collect();
    if remaining.is_empty() {
        ctx.delete(&ACTIVITY_PENDING_BLOCKERS_KEY);
    } else {
        ctx.set(&ACTIVITY_PENDING_BLOCKERS_KEY, remaining);
    }
}

fn add_activity_blockers(ctx: &mut ContextContainer, ids: &[String]) {
    let mut blockers = ctx
        .get(&ACTIVITY_PENDING_BLOCKERS_KEY)
        .cloned()
        .unwrap_or_default();
    for id in ids {
        if !blockers.contains(id) {
            blockers.push(id.clone());
        }
    }
    ctx.set(&ACTIVITY_PENDING_BLOCKERS_KEY, blockers);
}

fn authorization_blocker_id(data: &JsonValue) -> String {
    data["attemptId"]
        .as_str()
        .or_else(|| data["candidateId"].as_str())
        .map(str::to_string)
        .unwrap_or_else(|| {
            format!(
                "{}:{}:{}",
                data["turnId"].as_str().unwrap_or_default(),
                data["stepIndex"],
                data["name"].as_str().unwrap_or_default()
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn observed() -> ContextContainer {
        let mut ctx = ContextContainer::new();
        ctx.set(
            &ACTIVITY_OBSERVER_KEY,
            serde_json::from_value(json!({
                "sink": { "url": "https://caller.example/eve/v1/activity/abc", "version": 1 },
                "workIdentity": {
                    "callId": "call-1",
                    "id": "work:1",
                    "kind": "remote-agent",
                    "name": "research",
                    "rootSessionId": "root",
                    "rootTurnId": "turn",
                },
            }))
            .expect("observer"),
        );
        ctx
    }

    fn delivery(value: JsonValue) -> DeliverHookPayload {
        let mut value = value;
        value["kind"] = json!("deliver");
        serde_json::from_value(value).expect("delivery")
    }

    /// eve `execution/activity-cohort.test.ts`: "restores authorization activity by attempt ID".
    #[test]
    fn restores_authorization_activity_by_attempt_id() {
        let mut ctx = ContextContainer::new();
        let pending: PendingAuthorizationState = serde_json::from_value(json!({
            "activityRootTurnIds": { "attempt-1": "turn-origin" },
            "challenges": [{
                "attemptId": "attempt-1",
                "candidateId": "candidate-1",
                "challenge": { "url": "https://auth.example.com" },
                "hookUrl": "https://app.example.com/callback",
                "name": "github",
                "principal": { "type": "app" },
            }],
        }))
        .expect("pending authorization");
        let payloads = vec![
            serde_json::from_value(json!({
                "authorizationCallback": {
                    "attemptId": "attempt-1",
                    // eve's fixture omits `method`; adam's typed callback requires it (the
                    // callback route always records one).
                    "callback": { "method": "GET", "params": { "code": "callback-code" } },
                    "connectionName": "github",
                },
            }))
            .expect("payload"),
        ];
        let (matches, _) =
            crate::authorization_callback_match::match_authorization_callbacks(&pending, &payloads);
        let ids: Vec<String> = matches
            .iter()
            .map(|matched| matched.attempt_id.clone())
            .collect();
        restore_authorization_activity(&mut ctx, &ids, &pending);
        assert_eq!(ids, vec!["attempt-1".to_string()]);
        assert_eq!(
            ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).map(String::as_str),
            Some("turn-origin")
        );
        assert!(!ctx.has(&ACTIVITY_PENDING_BLOCKERS_KEY));
    }

    #[test]
    fn a_fresh_message_starts_a_new_cohort_and_clears_its_blockers() {
        let mut ctx = observed();
        ctx.set(&ACTIVITY_PENDING_BLOCKERS_KEY, vec!["old".to_string()]);
        let delivery = delivery(json!({ "payloads": [{ "message": "hi" }] }));
        update_activity_root_for_delivery(&mut ctx, "turn_4", Some(&delivery), None, None);
        assert_eq!(
            ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).map(String::as_str),
            Some("turn_4")
        );
        assert!(!ctx.has(&ACTIVITY_PENDING_BLOCKERS_KEY));
    }

    #[test]
    fn a_task_wake_rejoins_its_task_root_and_nothing_happens_without_an_observer() {
        let mut ctx = observed();
        let delivery = delivery(json!({
            "payloads": [{ "message": "done" }],
            "taskDeliveryId": "task-delivery-1",
        }));
        update_activity_root_for_delivery(
            &mut ctx,
            "turn_4",
            Some(&delivery),
            None,
            Some("turn_1"),
        );
        assert_eq!(
            ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).map(String::as_str),
            Some("turn_1")
        );

        let mut bare = ContextContainer::new();
        update_activity_root_for_delivery(&mut bare, "turn_4", Some(&delivery), None, Some("t"));
        assert!(!bare.has(&ACTIVITY_ROOT_TURN_ID_KEY));
    }

    #[test]
    fn an_answer_falls_back_to_the_current_root_then_the_active_turn() {
        let mut ctx = observed();
        let delivery = delivery(json!({
            "payloads": [{ "inputResponses": [{ "requestId": "req-1", "text": "yes" }] }],
        }));
        update_activity_root_for_delivery(&mut ctx, "turn_4", Some(&delivery), None, None);
        assert_eq!(
            ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).map(String::as_str),
            Some("turn_4")
        );
        ctx.set(&ACTIVITY_ROOT_TURN_ID_KEY, "turn_2".to_string());
        update_activity_root_for_delivery(&mut ctx, "turn_5", Some(&delivery), None, None);
        assert_eq!(
            ctx.get(&ACTIVITY_ROOT_TURN_ID_KEY).map(String::as_str),
            Some("turn_2")
        );
    }

    #[test]
    fn blockers_follow_requested_and_resolved_events() {
        let mut ctx = observed();
        let requested: StreamEventBody = serde_json::from_value(json!({
            "type": "input.requested",
            "data": {
                "requests": [{
                    "action": { "callId": "c", "input": {}, "kind": "tool-call", "toolName": "t" },
                    "kind": "question",
                    "prompt": "?",
                    "requestId": "req-1",
                }],
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_0",
            },
        }))
        .expect("event");
        update_activity_blockers(&mut ctx, &requested);
        assert_eq!(
            ctx.get(&ACTIVITY_PENDING_BLOCKERS_KEY).cloned(),
            Some(vec!["req-1".to_string()])
        );
        clear_activity_blockers(&mut ctx, &["req-1".to_string()]);
        assert!(!ctx.has(&ACTIVITY_PENDING_BLOCKERS_KEY));
    }
}
