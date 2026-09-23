//! Port of `execution/session-activity-projection.test.ts`.

use std::sync::Arc;

use adam_context::{ContextContainer, SharedContext, share};
use adam_definitions::BoxFuture;
use adam_protocol::activity::{
    ActivityBatchV1, ActivityBlockerPhase, ActivitySnapshotV1, ActivityVersion1, ActivityWorkPhase,
};
use adam_protocol::{ActivityObserverConfig, ActivitySinkV1};
use chrono::{DateTime, TimeZone, Utc};
use parking_lot::Mutex;
use serde_json::{Value, json};

use super::*;
use crate::session_activity::{create_activity_snapshot, reduce_activity_batch};
use crate::tasks::parent::tool_execution::derive_root_turn_activity_work_id;

const AT: &str = "2026-01-01T00:00:00.000Z";

fn stream_event(value: Value) -> StreamEvent {
    serde_json::from_value(value).expect("a valid stream event")
}

fn turn_event(kind: &str, turn_id: &str) -> StreamEvent {
    stream_event(json!({
        "data": { "sequence": 0, "turnId": turn_id },
        "meta": { "at": AT, "id": format!("{kind}:{turn_id}") },
        "type": kind,
    }))
}

fn project(
    event: &StreamEvent,
    session_id: &str,
    root_turn_id: Option<&str>,
    work_identity: Option<&ActivityWorkIdentityV1>,
) -> Vec<Value> {
    project_session_activity(ProjectSessionActivityInput {
        event,
        root_turn_id,
        session_id,
        suppress_root_settlement: false,
        work_identity,
    })
    .into_iter()
    .map(|event| serde_json::to_value(event).expect("serializes"))
    .collect()
}

fn reduce_projection(
    events: &[StreamEvent],
    session_id: &str,
    work_identity: Option<&ActivityWorkIdentityV1>,
) -> ActivitySnapshotV1 {
    events
        .iter()
        .fold(create_activity_snapshot(), |snapshot, event| {
            reduce_activity_batch(
                &snapshot,
                &ActivityBatchV1 {
                    events: project_session_activity(ProjectSessionActivityInput {
                        event,
                        root_turn_id: None,
                        session_id,
                        suppress_root_settlement: false,
                        work_identity,
                    }),
                    version: ActivityVersion1,
                },
            )
        })
}

fn identity(value: Value) -> ActivityWorkIdentityV1 {
    serde_json::from_value(value).expect("a valid work identity")
}

#[test]
fn maps_turn_started_and_turn_completed_to_root_work_lifecycle() {
    let work_id = derive_root_turn_activity_work_id("session-1", "turn-1");
    let projected: Vec<Value> = [
        turn_event("turn.started", "turn-1"),
        turn_event("turn.completed", "turn-1"),
    ]
    .iter()
    .flat_map(|event| project(event, "session-1", None, None))
    .collect();
    assert_eq!(
        projected,
        vec![
            json!({
                "eventId": format!("{work_id}:started"),
                "kind": "work.started",
                "startedAt": AT,
                "work": {
                    "id": work_id,
                    "kind": "root-turn",
                    "rootSessionId": "session-1",
                    "rootTurnId": "turn-1",
                    "sessionId": "session-1",
                    "turnId": "turn-1",
                },
            }),
            json!({
                "eventId": format!("{work_id}:settled:completed"),
                "kind": "work.settled",
                "outcome": "completed",
                "settledAt": AT,
                "workId": work_id,
            }),
        ]
    );
}

#[test]
fn groups_a_resumed_turn_with_its_originating_root_work() {
    let started = project(
        &turn_event("turn.started", "turn-2"),
        "session-1",
        Some("turn-1"),
        None,
    );
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["kind"], "work.started");
    assert_eq!(
        started[0]["work"]["id"],
        json!(derive_root_turn_activity_work_id("session-1", "turn-1"))
    );
    assert_eq!(started[0]["work"]["rootTurnId"], "turn-1");
    assert_eq!(started[0]["work"]["turnId"], "turn-2");
}

#[test]
fn keeps_an_originating_root_open_while_hitl_or_background_work_is_pending() {
    let event = turn_event("turn.completed", "turn-1");
    assert!(
        project_session_activity(ProjectSessionActivityInput {
            event: &event,
            root_turn_id: Some("turn-1"),
            session_id: "session-1",
            suppress_root_settlement: true,
            work_identity: None,
        })
        .is_empty()
    );
}

#[test]
fn reduces_replayed_root_events_to_one_completed_work_summary() {
    let sequence = [
        turn_event("turn.started", "turn-1"),
        turn_event("turn.completed", "turn-1"),
    ];
    let replayed: Vec<StreamEvent> = sequence.iter().chain(sequence.iter()).cloned().collect();
    let snapshot = reduce_projection(&replayed, "session-1", None);
    let work_id = derive_root_turn_activity_work_id("session-1", "turn-1");
    assert_eq!(snapshot.work.len(), 1);
    assert_eq!(snapshot.work[&work_id].identity.id, work_id);
    assert_eq!(snapshot.work[&work_id].phase, ActivityWorkPhase::Completed);
    assert!(snapshot.pending_settlements.is_empty());
}

#[test]
fn uses_the_durable_partial_event_id_for_activity_updates() {
    let event = stream_event(json!({
        "data": {
            "presentation": { "tool-1": { "label": "Collecting sources" } },
            "result": {
                "callId": "tool-1",
                "kind": "tool-result",
                "output": { "phase": "Collecting" },
                "toolName": "build_report",
            },
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn-1",
        },
        "meta": { "at": AT, "id": "partial-1" },
        "type": "action.partial",
    }));
    let projected = project(&event, "session-1", None, None);
    assert_eq!(projected.len(), 1);
    assert!(
        projected[0]["eventId"]
            .as_str()
            .is_some_and(|id| id.contains(":update:partial-1"))
    );
    assert_eq!(projected[0]["kind"], "action.label.updated");
    assert_eq!(projected[0]["label"], "Collecting sources");
}

#[test]
fn maps_session_and_later_turn_starts_to_the_active_delegated_work() {
    let first = identity(json!({
        "callId": "call-1",
        "id": "work:first",
        "kind": "subagent",
        "name": "researcher",
        "rootSessionId": "parent",
        "rootTurnId": "root-turn",
    }));
    let mut second = first.clone();
    second.call_id = Some("call-2".into());
    second.id = "work:second".into();

    let session_started = stream_event(json!({
        "data": {},
        "meta": { "at": AT, "id": "session-started" },
        "type": "session.started",
    }));
    let projected = project(&session_started, "child", None, Some(&first));
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0]["kind"], "work.started");
    assert_eq!(projected[0]["work"]["id"], "work:first");

    let projected = project(
        &turn_event("turn.started", "child-turn-2"),
        "child",
        None,
        Some(&second),
    );
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0]["kind"], "work.started");
    assert_eq!(projected[0]["work"]["id"], "work:second");
}

#[test]
fn maps_session_started_to_delegated_work_start_and_keeps_hitl_active_while_parked() {
    let work_identity = identity(json!({
        "callId": "call-1",
        "id": "work:parent:turn-1:call-1",
        "kind": "subagent",
        "name": "researcher",
        "parentId": "root:parent:turn-1",
        "rootSessionId": "parent",
        "rootTurnId": "turn-1",
    }));
    let snapshot = reduce_projection(
        &[
            stream_event(json!({
                "data": {},
                "meta": { "at": AT, "id": "session-started" },
                "type": "session.started",
            })),
            stream_event(json!({
                "data": {
                    "requests": [{
                        "action": { "callId": "tool-1", "input": {}, "kind": "tool-call", "toolName": "search" },
                        "kind": "question",
                        "prompt": "Which region?",
                        "requestId": "request-1",
                    }],
                    "sequence": 1,
                    "stepIndex": 0,
                    "turnId": "child-turn",
                },
                "meta": { "at": AT, "id": "input-requested" },
                "type": "input.requested",
            })),
            turn_event("turn.completed", "child-turn"),
            stream_event(json!({
                "data": { "continuationToken": "child-token", "wait": "next-user-message" },
                "meta": { "at": AT, "id": "session-waiting" },
                "type": "session.waiting",
            })),
        ],
        "child-session",
        Some(&work_identity),
    );
    assert_eq!(
        snapshot.work[&work_identity.id].phase,
        ActivityWorkPhase::Running
    );
    assert_eq!(
        snapshot.blockers[&format!("input:{}:request-1", work_identity.id)].phase,
        ActivityBlockerPhase::Blocked
    );
}

// describe("observeSessionActivity")

#[derive(Default)]
struct RecordingSubmitter {
    batches: Mutex<Vec<Vec<ActivityEventV1>>>,
}

impl TaskActivitySubmitter for RecordingSubmitter {
    fn now(&self) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
    }

    fn submit<'a>(
        &'a self,
        _sink: &'a ActivitySinkV1,
        events: Vec<ActivityEventV1>,
    ) -> BoxFuture<'a, ()> {
        // A real submitter swallows transport failures; recording is all this one does.
        self.batches.lock().push(events);
        Box::pin(async {})
    }
}

fn context(task_delivery: Option<TaskDeliveryPhase>) -> SharedContext {
    let ctx = share(ContextContainer::new());
    {
        let mut guard = ctx.lock();
        guard.set(
            &ACTIVITY_OBSERVER_KEY,
            ActivityObserverConfig {
                sink: ActivitySinkV1 {
                    url:
                        "https://agent.example.com/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456"
                            .into(),
                    version: ActivityVersion1,
                },
                work_identity: None,
            },
        );
        if let Some(task_delivery) = task_delivery {
            guard.set(&TURN_TASK_DELIVERY_KEY, task_delivery);
        }
    }
    ctx
}

#[tokio::test]
async fn does_not_submit_events_with_no_activity_projection() {
    let submitter = Arc::new(RecordingSubmitter::default());
    let event = stream_event(json!({
        "data": { "messageDelta": "hello", "sequence": 0, "stepIndex": 0, "turnId": "turn-1" },
        "meta": { "at": AT, "id": "message" },
        "type": "message.appended",
    }));
    observe_session_activity(
        &context(None),
        &event,
        "session-1",
        Some(submitter.as_ref()),
    )
    .await;
    assert!(submitter.batches.lock().is_empty());
}

#[tokio::test]
async fn does_not_project_internal_background_task_delivery_turns_as_new_root_work() {
    let submitter = Arc::new(RecordingSubmitter::default());
    for task_delivery in [TaskDeliveryPhase::Pending, TaskDeliveryPhase::Settled] {
        observe_session_activity(
            &context(Some(task_delivery)),
            &turn_event("turn.started", &format!("turn-{task_delivery:?}")),
            "session-1",
            Some(submitter.as_ref()),
        )
        .await;
    }
    assert!(submitter.batches.lock().is_empty());
}

#[tokio::test]
async fn keeps_projecting_the_turn_that_initiates_background_tasks() {
    let submitter = Arc::new(RecordingSubmitter::default());
    observe_session_activity(
        &context(Some(TaskDeliveryPhase::Initiating)),
        &turn_event("turn.started", "turn-1"),
        "session-1",
        Some(submitter.as_ref()),
    )
    .await;
    assert_eq!(submitter.batches.lock().len(), 1);
}

#[tokio::test]
async fn submits_projected_activity_and_swallows_transport_failure() {
    // The transport failure itself is the submitter's contract (`submit_activity`'s tests in
    // adam-subagents); observation resolves and submits exactly once.
    let submitter = Arc::new(RecordingSubmitter::default());
    observe_session_activity(
        &context(None),
        &turn_event("turn.started", "turn-1"),
        "session-1",
        Some(submitter.as_ref()),
    )
    .await;
    assert_eq!(submitter.batches.lock().len(), 1);
}
