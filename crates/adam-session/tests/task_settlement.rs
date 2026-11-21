//! `execution/session/task-settlement.integration.test.ts`.
//!
//! eve drives `nextTurnDelivery` and `routeDeliverToChildren` with a hand-rolled inbox and a
//! mocked `emitSubagentEventStep`. Here both cases run on a real owner run: the session inbox is
//! claimed for real, the second task's notification is resumed onto the session's own hook, and
//! the published `subagent.completed` events are read back from the session stream.

#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;

use adam_harness::proxy_input_requests::{get_proxy_input_requests, upsert_proxy_input_requests};
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session::input_queue::SessionInputQueue;
use adam_session::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_tasks::workflow_tool_runs::find_background_workflow_tool_run;
use adam_workflow::{Engine, WorkflowError};
use serde_json::json;

const TOKEN: &str = "stable";

/// Every child operation is the pass-through default.
struct Children;

impl ChildSessionRuntime for Children {}

fn world() -> support::World {
    let world = support::World::new();
    adam_session::workflow_registry::register_session_workflows(world.engine.registry());
    world
}

fn run(task_id: &str, name: &str) -> JsonValue {
    json!({
        "callId": task_id,
        "toolName": name,
        "lifetime": "session",
        "origin": { "turnId": "turn", "stepIndex": 0 },
        "address": { "runId": task_id, "hookToken": task_id },
        "task": {
            "taskId": task_id,
            "metadata": { "kind": "subagent", "name": name },
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
        },
    })
}

/// Registers each run the way dispatch does (`registerWorkflowToolRun`): a task launched while
/// another is still pending joins that task's cohort.
fn session_with_runs(runs: Vec<JsonValue>) -> HarnessSession {
    let mut state: Option<JsonObject> = None;
    for run in runs {
        let entry: adam_tasks::workflow_tool_runs::WorkflowToolRun =
            serde_json::from_value(run).expect("a workflow tool run");
        if let Some(next) =
            adam_tasks::workflow_tool_runs::register_workflow_tool_run(state.as_ref(), entry)
                .expect("registers")
        {
            state = Some(next);
        }
    }
    HarnessSession {
        session_id: "session-1".into(),
        state,
        ..Default::default()
    }
}

fn view(task_id: &str, name: &str, status: &str, data: JsonValue) -> JsonValue {
    let mut view = json!({
        "taskId": task_id,
        "metadata": { "kind": "subagent", "name": name },
        "status": status,
    });
    match status {
        "completed" => view["lastOutput"] = json!({ "type": "result", "data": data }),
        "failed" => view["lastOutput"] = json!({ "type": "error", "data": data }),
        _ => {}
    }
    view
}

fn outcome_of(view: &JsonValue) -> JsonValue {
    let mut outcome = json!({ "status": view["status"] });
    if let Some(last_output) = view.get("lastOutput") {
        outcome["lastOutput"] = last_output.clone();
    }
    outcome
}

fn recorded_outcome(state: &DurableSessionState, task_id: &str) -> Option<JsonValue> {
    find_background_workflow_tool_run(state.session_state(), task_id)
        .expect("readable task state")
        .and_then(|entry| entry.task.outcome)
        .map(|outcome| serde_json::to_value(outcome).expect("outcome"))
}

/// Every event written to `run_id`'s streams, in write order.
async fn stream_events(engine: &Arc<Engine>, run_id: &str) -> Vec<JsonValue> {
    let store = engine.store();
    let mut events = Vec::new();
    for stream in store.list_streams(run_id).await.expect("streams") {
        let chunks = store
            .stream_chunks(run_id, &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                if let Ok(event) = serde_json::from_str::<JsonValue>(line) {
                    events.push(event);
                }
            }
        }
    }
    events
}

fn completed_events(events: &[JsonValue]) -> Vec<JsonValue> {
    events
        .iter()
        .filter(|event| event["type"] == "subagent.completed")
        .cloned()
        .collect()
}

fn notification(view: &JsonValue) -> JsonValue {
    json!({
        "kind": "deliver",
        "taskDeliveryId": format!("{}:ready:{}", view["taskId"].as_str().unwrap(), view["status"].as_str().unwrap()),
        "payloads": [{ "message": "task outcome", "task": { "views": [view] } }],
    })
}

/// eve: "records a parked parent's %s task and removes its question before reporting the
/// cohort".
async fn records_a_parked_parent_s_task(status: &str) {
    let world = world();
    let session = upsert_proxy_input_requests(
        &session_with_runs(vec![run("A", "worker"), run("B", "worker")]),
        &[(
            "question-A".to_string(),
            serde_json::from_value(json!({
                "childContinuationToken": "answer-A",
                "childRequestId": "question",
                "kind": "question",
                "taskId": "A",
            }))
            .expect("route"),
        )],
        "answer-A",
    );
    let state = create_durable_session_state(&session);
    let a = view(
        "A",
        "worker",
        status,
        json!(if status == "failed" {
            "timeout"
        } else {
            "done"
        }),
    );
    let b = view("B", "worker", "completed", json!("done B"));
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
        let state = state.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            inbox
                .claim_session_hook(TOKEN)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                state,
            );
            let mut queue = SessionInputQueue::new();
            let next = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &Children,
                    "owner-1",
                    &NextTurnOptions::default(),
                ))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let delivery = match next {
                NextTurnInstruction::Turn(selection) => {
                    serde_json::to_value(selection.delivery).unwrap_or_default()
                }
                other => json!({ "unexpected": format!("{other:?}") }),
            };
            let pending = queue.pending_count();
            inbox.dispose();
            Ok(json!({
                "delivery": delivery,
                "pending": pending,
                "sessionState": serde_json::to_value(cursor.session_state()).unwrap_or_default(),
            }))
        }
    })
    .await;

    // Both notifications enter through the claimed native hook, retaining each source.
    world.drive("owner-1", 50).await;
    world
        .engine
        .resume_hook(&session_inbox_hook_token(TOKEN), notification(&a))
        .await
        .expect("A's notification reaches the session");
    // The owner settles A and parks on its inbox waiting for B: no model turn yet.
    world.drive("owner-1", 50).await;
    let before_b = completed_events(&stream_events(&world.engine, "owner-1").await);
    assert_eq!(
        before_b.len(),
        usize::from(status == "completed"),
        "A's success is published before the owner waits for B: {before_b:?}"
    );
    world
        .engine
        .resume_hook(&session_inbox_hook_token(TOKEN), notification(&b))
        .await
        .expect("B's notification reaches the session");
    world.drive("owner-1", 200).await;

    let result = handle.return_value().await.expect("owner run");
    let state: DurableSessionState =
        serde_json::from_value(result["sessionState"].clone()).expect("state");
    assert_eq!(recorded_outcome(&state, "A"), Some(outcome_of(&a)));
    assert!(get_proxy_input_requests(state.session_state()).is_empty());
    assert!(!state.has_proxy_input_requests);
    let messages: Vec<String> = result["delivery"]["payloads"]
        .as_array()
        .unwrap_or_else(|| panic!("a turn: {result}"))
        .iter()
        .filter_map(|payload| payload["message"].as_str().map(str::to_string))
        .collect();
    assert_eq!(messages.len(), 2, "{result}");
    assert!(messages[0].contains("Background task A"), "{messages:?}");
    assert!(messages[1].contains("Background task B"), "{messages:?}");
    assert_eq!(result["pending"], 0);
}

#[tokio::test]
async fn records_a_parked_parent_s_completed_task_and_removes_its_question_before_reporting_the_cohort()
 {
    records_a_parked_parent_s_task("completed").await;
}

#[tokio::test]
async fn records_a_parked_parent_s_failed_task_and_removes_its_question_before_reporting_the_cohort()
 {
    records_a_parked_parent_s_task("failed").await;
}

#[tokio::test]
async fn records_a_parked_parent_s_cancelled_task_and_removes_its_question_before_reporting_the_cohort()
 {
    records_a_parked_parent_s_task("cancelled").await;
}

/// eve: "publishes a background subagent result only for a newly recorded success (%s)".
async fn publishes_a_background_subagent_result_only_for_a_newly_recorded_success(status: &str) {
    let world = world();
    let state = create_durable_session_state(&session_with_runs(vec![{
        let mut run = run("task", "researcher");
        run["callId"] = json!("original-call");
        run["address"] = json!({ "runId": "run", "hookToken": "hook" });
        run
    }]));
    let data = if status == "completed" {
        json!({ "answer": 42 })
    } else {
        json!("failed")
    };
    let first = view("task", "researcher", status, data);
    let late = view("task", "researcher", "completed", json!("late"));
    let deliveries = vec![first.clone(), first.clone(), late];
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
        let state = state.clone();
        let deliveries = deliveries.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            let mut cursor =
                SessionStateCursor::new(inbox, ctx.writable(None), JsonObject::new(), state);
            for view in deliveries {
                let delivery: DeliverHookPayload = serde_json::from_value(json!({
                    "kind": "deliver",
                    "payloads": [{ "task": { "views": [view] } }],
                }))
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
                adam_session::session_workflow_tool_run::route_task_envelope(
                    &mut cursor,
                    &Children,
                    delivery,
                )
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            }
            Ok(serde_json::to_value(cursor.session_state()).unwrap_or_default())
        }
    })
    .await;
    world.drive("owner-1", 200).await;
    let state: DurableSessionState =
        serde_json::from_value(handle.return_value().await.expect("owner run")).expect("state");

    // A late success must not replace a failed or cancelled task, nor republish a success.
    let published = completed_events(&stream_events(&world.engine, "owner-1").await);
    assert_eq!(
        published.len(),
        usize::from(status == "completed"),
        "{published:?}"
    );
    if status == "completed" {
        let data = &published[0]["data"];
        assert_eq!(data["callId"], "original-call");
        assert_eq!(data["subagentName"], "researcher");
        assert_eq!(data["output"], r#"{"answer":42}"#);
    }
    assert_eq!(recorded_outcome(&state, "task"), Some(outcome_of(&first)));
}

#[tokio::test]
async fn publishes_a_background_subagent_result_only_for_a_newly_recorded_success_completed() {
    publishes_a_background_subagent_result_only_for_a_newly_recorded_success("completed").await;
}

#[tokio::test]
async fn publishes_a_background_subagent_result_only_for_a_newly_recorded_success_failed() {
    publishes_a_background_subagent_result_only_for_a_newly_recorded_success("failed").await;
}

#[tokio::test]
async fn publishes_a_background_subagent_result_only_for_a_newly_recorded_success_cancelled() {
    publishes_a_background_subagent_result_only_for_a_newly_recorded_success("cancelled").await;
}

fn native_task_receipt(call: &str, turn: &str) -> adam_protocol::ActionResultData {
    serde_json::from_value(json!({
        "task":{"kind":"tool","sessionId":"session-1","turnId":turn,"callId":call,"taskId":"task","ownerTurnId":"turn","ownerCallId":"task","phase":"receipt"},
        "result":{"kind":"tool-result","toolName":"research","callId":call,"output":{"status":"working","taskId":"task"}},
        "sequence":17,"stepIndex":0,"turnId":turn,"status":"completed"
    })).unwrap()
}

#[tokio::test]
async fn publishes_first_owned_task_outcomes_and_late_committed_references_without_readying_again()
{
    for status in ["completed", "failed", "cancelled"] {
        let world = world();
        let mut registered = run("task", "research");
        registered["task"]["metadata"]["kind"] = json!("tool");
        registered["task"]["receipt"] =
            serde_json::to_value(native_task_receipt("task", "turn")).unwrap();
        let state = create_durable_session_state(&session_with_runs(vec![registered]));
        let mut first = view(
            "task",
            "research",
            status,
            if status == "completed" {
                json!({"answer":42})
            } else {
                json!({"message":"Public failure.","privateDetail":"must-not-be-published"})
            },
        );
        first["metadata"]["kind"] = json!("tool");
        let first: adam_protocol::TaskView = serde_json::from_value(first).unwrap();
        let expected = first.clone();
        let handle = support::start_ctx(&world.engine, "session-1", move |ctx| {
            let state = state.clone();
            let first = first.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "session-1");
                let mut cursor =
                    SessionStateCursor::new(inbox, ctx.writable(None), JsonObject::new(), state);
                use adam_session::session_workflow_tool_run::record_terminal_task_view;
                assert!(
                    record_terminal_task_view(&mut cursor, &Children, first.clone())
                        .await
                        .unwrap()
                        .is_some()
                );
                assert!(
                    record_terminal_task_view(&mut cursor, &Children, first.clone())
                        .await
                        .unwrap()
                        .is_none()
                );
                let mut conflicting = first.clone();
                conflicting.state = adam_protocol::TaskViewState::Completed {
                    last_output: adam_protocol::TaskResultOutput {
                        output_type: Default::default(),
                        data: json!("late conflicting success"),
                    },
                };
                assert!(
                    record_terminal_task_view(&mut cursor, &Children, conflicting)
                        .await
                        .unwrap()
                        .is_none()
                );
                let mut entry = find_background_workflow_tool_run(
                    cursor.session_state().session_state(),
                    "task",
                )
                .unwrap()
                .unwrap();
                let reference = native_task_receipt("message-call", "message-turn");
                entry.task.references.push(reference.clone());
                let next = adam_tasks::workflow_tool_runs::register_workflow_tool_run(
                    cursor.session_state().session_state(),
                    entry.clone().into(),
                )
                .unwrap();
                let mut session = cursor.session_state().session().clone();
                session.state = next;
                let next = adam_session::durable_session_store::replace_durable_session_snapshot(
                    cursor.session_state(),
                    &session,
                );
                cursor
                    .apply(
                        &adam_session::child_session_runtime::SessionStateTransition {
                            session_state: Some(next),
                            serialized_context: None,
                        },
                    )
                    .await
                    .unwrap();
                let handoff = adam_harness::types::StartedBackgroundTask {
                    reference: true,
                    receipt: Some(reference),
                    call_id: Some("message-call".into()),
                    task_inbox_token: entry.address.hook_token,
                    task_run_id: entry.address.run_id,
                    task_id: "task".into(),
                };
                adam_session::tasks::parent::delegate::publish_committed_task_receipts(
                    &mut cursor,
                    &Children,
                    adam_session::session::event_sink::HookTurnCancellation::Ineligible,
                    std::slice::from_ref(&handoff),
                )
                .await
                .unwrap();
                // There is no task-command hook in this fixture: Ready on a reference would wait.
                adam_session::tasks::parent::delegate::acknowledge_delegated_tasks_step(
                    &ctx,
                    &[handoff],
                )
                .await?;
                Ok(serde_json::to_value(cursor.session_state()).unwrap())
            }
        })
        .await;
        world.drive("session-1", 200).await;
        let final_state: DurableSessionState =
            serde_json::from_value(handle.return_value().await.unwrap()).unwrap();
        let entry = find_background_workflow_tool_run(final_state.session_state(), "task")
            .unwrap()
            .unwrap();
        assert_eq!(
            adam_tasks::workflow_tool_runs::read_workflow_task_view(&entry.task).unwrap(),
            Some(expected)
        );
        assert_eq!(entry.origin.turn_id, "turn");
        assert_eq!(entry.call_id, "task");
        let events = stream_events(&world.engine, "session-1").await;
        let outcomes: Vec<_> = events
            .iter()
            .filter(|event| {
                event["type"] == "action.result" && event["data"]["task"]["phase"] == "outcome"
            })
            .collect();
        assert_eq!(
            outcomes.len(),
            2,
            "one first result for the creating call and late reference"
        );
        for outcome in outcomes {
            assert_eq!(outcome["data"]["task"]["taskId"], "task");
            assert_eq!(outcome["data"]["task"]["ownerCallId"], "task");
            assert_eq!(outcome["data"]["sequence"], 17);
            assert_eq!(
                outcome["data"]["status"],
                if status == "completed" {
                    "completed"
                } else {
                    "failed"
                }
            );
            assert!(!outcome.to_string().contains("must-not-be-published"));
        }
        assert_eq!(
            events
                .iter()
                .filter(|event| event["data"]["task"]["phase"] == "receipt")
                .count(),
            1
        );
    }
}
