//! Port of `execution/session-activity.test.ts` (`describe("activity protocol and reducer")`).

use adam_protocol::activity::{
    ActivityActionPhase, ActivityBatchV1, ActivityBlockerPhase, ActivityEventV1, ActivityVersion1,
    ActivityWorkPhase, parse_activity_batch_v1,
};
use serde_json::{Value, json};

use super::*;

fn work() -> Value {
    json!({
        "id": "root:session:turn",
        "kind": "root-turn",
        "rootSessionId": "session",
        "rootTurnId": "turn",
    })
}

const WORK_ID: &str = "root:session:turn";

fn events(values: Vec<Value>) -> Vec<ActivityEventV1> {
    values
        .into_iter()
        .map(|value| serde_json::from_value(value).expect("a valid activity event"))
        .collect()
}

fn batch(values: Vec<Value>) -> ActivityBatchV1 {
    ActivityBatchV1 {
        events: events(values),
        version: ActivityVersion1,
    }
}

fn reduce(values: Vec<Value>) -> ActivitySnapshotV1 {
    reduce_activity_batch(&create_activity_snapshot(), &batch(values))
}

fn started(event_id: &str, started_at: &str, work: Value) -> Value {
    json!({ "eventId": event_id, "kind": "work.started", "startedAt": started_at, "work": work })
}

fn settled(event_id: &str, outcome: &str, settled_at: &str, work_id: &str) -> Value {
    json!({
        "eventId": event_id,
        "kind": "work.settled",
        "outcome": outcome,
        "settledAt": settled_at,
        "workId": work_id,
    })
}

fn action_started(id: &str, parent_work_id: &str, event_id: &str, started_at: &str) -> Value {
    json!({
        "action": {
            "id": id,
            "kind": "tool",
            "name": "search",
            "parentWorkId": parent_work_id,
            "rootTurnId": "turn",
            "stepIndex": 0,
        },
        "eventId": event_id,
        "kind": "action.started",
        "startedAt": started_at,
    })
}

fn input_blocker(id: &str, parent_work_id: &str, event_id: &str, started_at: &str) -> Value {
    json!({
        "blocker": { "id": id, "kind": "input", "parentWorkId": parent_work_id, "rootTurnId": "turn" },
        "eventId": event_id,
        "kind": "blocker.started",
        "startedAt": started_at,
    })
}

fn child(id: &str, parent_id: &str, call_id: Option<&str>) -> Value {
    let mut value = json!({
        "id": id,
        "kind": "subagent",
        "parentId": parent_id,
        "rootSessionId": "session",
        "rootTurnId": "turn",
    });
    if let Some(call_id) = call_id {
        value["callId"] = json!(call_id);
    }
    value
}

#[test]
fn retains_known_siblings_while_ignoring_additive_unknown_events() {
    let parsed = parse_activity_batch_v1(&json!({
        "events": [
            { "eventId": "future", "kind": "detail.updated", "message": "working" },
            started("started", "2026-01-01", work()),
        ],
        "version": 1,
    }));
    assert_eq!(
        parsed,
        Some(batch(vec![started("started", "2026-01-01", work())]))
    );
}

#[test]
fn applies_additive_action_labels_without_changing_the_action_start_shape() {
    let parsed = parse_activity_batch_v1(&json!({
        "events": [
            action_started("action", WORK_ID, "action:start", "now"),
            { "actionId": "action", "eventId": "action:label", "kind": "action.label.updated", "label": "Search issues" },
            { "actionId": "action", "eventId": "action:update", "kind": "action.label.updated", "label": "Found 3 issues" },
        ],
        "version": 1,
    }))
    .expect("parses the batch");
    let snapshot = reduce_activity_batch(&create_activity_snapshot(), &parsed);
    assert_eq!(
        snapshot.actions["action"].label.as_deref(),
        Some("Found 3 issues")
    );
}

#[test]
fn rejects_malformed_known_events() {
    assert_eq!(
        parse_activity_batch_v1(&json!({
            "events": [{ "eventId": "started", "kind": "work.started", "work": work() }],
            "version": 1,
        })),
        None
    );
}

#[test]
fn deduplicates_only_by_event_id() {
    let event = started("started", "now", work());
    let first = reduce(vec![event.clone()]);
    let duplicate = reduce_activity_batch(&first, &batch(vec![event]));
    assert_eq!(duplicate, first);
}

#[test]
fn applies_settlement_before_start_and_never_reopens_terminal_work() {
    let settled_first = reduce(vec![settled("settled", "completed", "later", WORK_ID)]);
    let started_after = reduce_activity_batch(
        &settled_first,
        &batch(vec![started("started", "earlier", work())]),
    );
    let duplicate_start = reduce_activity_batch(
        &started_after,
        &batch(vec![started("started-again", "latest", work())]),
    );
    assert_eq!(
        started_after.work[WORK_ID].phase,
        ActivityWorkPhase::Completed
    );
    assert_eq!(duplicate_start.work[WORK_ID], started_after.work[WORK_ID]);
}

/// `it.each(["child before parent", "parent before child", "ordered"])`.
#[test]
fn converges_work_settlement_for_every_delivery_order() {
    let child_work = child("work:child", WORK_ID, None);
    let event = |key: &str| match key {
        "root" => started("root", "1", work()),
        "child" => started("child", "2", child_work.clone()),
        _ => settled("root-settled", "failed", "3", WORK_ID),
    };
    for order in [
        ["child", "root-settled", "root"],
        ["root-settled", "root", "child"],
        ["root", "child", "root-settled"],
    ] {
        let snapshot = reduce(order.iter().map(|key| event(key)).collect());
        assert_eq!(
            snapshot.work[WORK_ID].phase,
            ActivityWorkPhase::Failed,
            "{order:?}"
        );
        assert_eq!(
            snapshot.work["work:child"].phase,
            ActivityWorkPhase::Cancelled,
            "{order:?}"
        );
        assert!(snapshot.pending_settlements.is_empty(), "{order:?}");
    }
}

#[test]
fn cancels_early_actions_and_blockers_when_their_parent_starts_terminal() {
    let snapshot = reduce(vec![
        action_started("action", WORK_ID, "action", "1"),
        input_blocker("input", WORK_ID, "input", "1"),
        settled("settled", "completed", "2", WORK_ID),
        started("root", "0", work()),
    ]);
    assert_eq!(snapshot.work[WORK_ID].phase, ActivityWorkPhase::Completed);
    assert_eq!(
        snapshot.actions["action"].phase,
        ActivityActionPhase::Cancelled
    );
    assert_eq!(
        snapshot.blockers["input"].phase,
        ActivityBlockerPhase::Cancelled
    );
}

#[test]
fn retains_unmatched_settlement_without_changing_revision() {
    let next = reduce(vec![json!({
        "blockerId": "authorization:work:attempt",
        "eventId": "settled",
        "kind": "blocker.settled",
        "outcome": "completed",
        "settledAt": "now",
    })]);
    assert_eq!(next.revision, 0);
    assert!(
        next.pending_settlements
            .contains_key("blocker:authorization:work:attempt")
    );
}

#[test]
fn recursively_cancels_active_descendant_work_and_its_owned_entities() {
    let snapshot = reduce(vec![
        started("root", "1", work()),
        started("child", "2", child("work:child", WORK_ID, None)),
        started(
            "grandchild",
            "3",
            child("work:grandchild", "work:child", None),
        ),
        action_started(
            "grandchild-action",
            "work:grandchild",
            "grandchild-action",
            "4",
        ),
        input_blocker("child-input", "work:child", "child-input", "5"),
        settled("root-settled", "failed", "6", WORK_ID),
    ]);
    assert_eq!(snapshot.work[WORK_ID].phase, ActivityWorkPhase::Failed);
    assert_eq!(
        snapshot.work["work:child"].phase,
        ActivityWorkPhase::Cancelled
    );
    assert_eq!(
        snapshot.work["work:grandchild"].phase,
        ActivityWorkPhase::Cancelled
    );
    assert_eq!(
        snapshot.actions["grandchild-action"].phase,
        ActivityActionPhase::Cancelled
    );
    assert_eq!(
        snapshot.blockers["child-input"].phase,
        ActivityBlockerPhase::Cancelled
    );
}

fn task_action(started_at: &str) -> Value {
    json!({
        "action": {
            "id": format!("action:{WORK_ID}:call-task"),
            "kind": "tool",
            "name": "researcher",
            "parentWorkId": WORK_ID,
            "rootTurnId": "turn",
            "stepIndex": 0,
        },
        "eventId": "task-action",
        "kind": "action.started",
        "startedAt": started_at,
    })
}

#[test]
fn keeps_background_task_subtrees_active_when_their_initiating_turn_settles() {
    let snapshot = reduce(vec![
        started("root", "1", work()),
        task_action("2"),
        started("task", "2", child("work:task", WORK_ID, Some("call-task"))),
        started(
            "task-child",
            "3",
            child("work:task-child", "work:task", None),
        ),
        settled("root-settled", "completed", "4", WORK_ID),
    ]);
    assert_eq!(snapshot.work[WORK_ID].phase, ActivityWorkPhase::Completed);
    assert_eq!(snapshot.work["work:task"].phase, ActivityWorkPhase::Running);
    assert_eq!(
        snapshot.work["work:task-child"].phase,
        ActivityWorkPhase::Running
    );
}

#[test]
fn starts_background_task_work_even_when_its_parent_turn_already_settled() {
    let snapshot = reduce(vec![
        started("root", "1", work()),
        task_action("1"),
        settled("root-settled", "completed", "2", WORK_ID),
        started("task", "3", child("work:task", WORK_ID, Some("call-task"))),
    ]);
    assert_eq!(snapshot.work["work:task"].phase, ActivityWorkPhase::Running);
}

#[test]
fn cancels_running_owned_actions_and_blockers_when_work_settles() {
    let snapshot = reduce(vec![
        started("work", "1", work()),
        action_started("action", WORK_ID, "action", "2"),
        input_blocker("input", WORK_ID, "input", "3"),
        settled("settled", "failed", "4", WORK_ID),
    ]);
    assert_eq!(
        snapshot.actions["action"].phase,
        ActivityActionPhase::Cancelled
    );
    assert_eq!(
        snapshot.blockers["input"].phase,
        ActivityBlockerPhase::Cancelled
    );
}
