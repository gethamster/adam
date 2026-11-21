//! `execution/session/next-input.test.ts`: the `"nextTurnDelivery routing"` and `"buffered task
//! completion batching"` describe blocks (the file's second half; the first half, plain
//! `nextTurnDelivery` batching/authorization/control cases, is ported elsewhere).
//!
//! Most of that ground is the *queue's own* selection logic and is ported as direct
//! `SessionInputQueue` unit tests in `session::input_queue::tests` (same citation convention:
//! an `/// eve ...` doc comment naming the exact title). What's here is the handful of cases that
//! assert on `nextTurnDelivery`'s outer loop itself: how many times it calls
//! `ChildSessionRuntime::route_deliver_to_children`, and how it interleaves multiple inbox reads
//! across that loop. eve mocks `routeDeliverToChildren` as one function that both records a task
//! notification's outcome on session state *and* decides what (if anything) still reaches a
//! child; adam splits that in two: `route_task_envelope` (unconditional, not mockable — it always
//! records the outcome and renders the task's notification text) and
//! `ChildSessionRuntime::route_deliver_to_children` (the actual routing seam, mocked here). A call
//! count asserted below therefore counts the seam calls the split-out design still makes, not a
//! literal transcription of eve's combined-function call count.

#![allow(clippy::result_large_err)]

mod support;

use std::collections::VecDeque;
use std::sync::Mutex;

use adam_protocol::{
    AgentTurnOutcome, AgentTurnResult, DeliverHookPayload, DeliverPayload, DeliverTaskEnvelope,
    JsonObject, JsonValue, SubagentChildResult, TaskAgentRequestDelivery, TokenUsage, UserContent,
    WorkflowToolAgentRequest,
};
use adam_session::child_session_runtime::{ChildSessionRuntime, RoutedDelivery};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::input_queue::SessionInputQueue;
use adam_session::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_workflow::WorkflowError;
use serde_json::json;

const TOKEN: &str = "stable";

fn world() -> support::World {
    let world = support::World::new();
    adam_session::workflow_registry::register_session_workflows(world.engine.registry());
    world
}

/// One registered background task, joined to `cohort_id`'s cohort.
fn run(task_id: &str, cohort_id: &str, turn_id: &str) -> JsonValue {
    json!({
        "callId": task_id,
        "toolName": "worker",
        "lifetime": "session",
        "origin": { "turnId": turn_id, "stepIndex": 0 },
        "address": { "runId": task_id, "hookToken": task_id },
        "task": {
            "taskId": task_id,
            "cohortId": cohort_id,
            "metadata": { "kind": "subagent", "name": "worker" },
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
        },
    })
}

/// Registers each run the way dispatch does (`registerWorkflowToolRun`).
fn session_with_runs(runs: Vec<JsonValue>) -> adam_harness::types::HarnessSession {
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
    adam_harness::types::HarnessSession {
        session_id: "session-1".into(),
        state,
        ..Default::default()
    }
}

/// A `"deliver"` completion notification for one background task, as it arrives at the queue
/// (still carrying its `task` envelope; `route_task_envelope` strips that on processing).
fn completion_value(task_id: &str) -> JsonValue {
    json!({
        "kind": "deliver",
        "taskDeliveryId": format!("{task_id}:ready:completed"),
        "payloads": [{
            "message": task_id,
            "task": { "views": [{
                "taskId": task_id,
                "metadata": { "kind": "subagent", "name": "worker" },
                "status": "completed",
                "lastOutput": { "type": "result", "data": task_id },
            }] },
        }],
        "deliveryMetadata": [{
            "payloadIndex": 0,
            "deliveryId": task_id,
            "channelKind": "eve",
            "channelName": "eve",
            "acceptedDeploymentId": "deployment",
        }],
    })
}

fn completion(task_id: &str) -> DeliverHookPayload {
    serde_json::from_value(completion_value(task_id)).expect("a completion delivery")
}

fn message(text: &str) -> DeliverHookPayload {
    DeliverHookPayload {
        payloads: vec![DeliverPayload {
            message: Some(UserContent::text(text)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn send_message_value(text: &str) -> JsonValue {
    json!({ "kind": "send", "payload": { "message": text } })
}

/// eve's `authorizationCallbackPayload`, as it arrives raw off the inbox.
fn authorization_read_value(attempt_id: &str) -> JsonValue {
    json!({
        "kind": "authorization-callback",
        "payloads": [{
            "authorizationCallback": {
                "attemptId": attempt_id,
                "callback": { "method": "GET", "params": { "code": "abc" } },
                "connectionName": "weather",
            },
        }],
    })
}

/// An `agent-settled` envelope a task delivers for a child it owns: no model-visible message, so
/// `route_task_envelope` consumes it entirely (`payload == DeliverPayload::default()` after the
/// `task` field is stripped) without it ever reaching `route_deliver_to_children`.
fn settlement(task_id: &str) -> DeliverHookPayload {
    DeliverHookPayload {
        payloads: vec![DeliverPayload {
            task: Some(DeliverTaskEnvelope {
                agent_requests: Some(vec![TaskAgentRequestDelivery {
                    reply_to: "child-reply".into(),
                    task_id: task_id.into(),
                    request: WorkflowToolAgentRequest::AgentSettled {
                        result: SubagentChildResult {
                            background_task: None,
                            call_id: "child-call".into(),
                            is_error: None,
                            kind: Default::default(),
                            origin: Default::default(),
                            outcome: AgentTurnOutcome::Terminal {
                                result: AgentTurnResult::Succeeded {
                                    output: json!("done"),
                                },
                                usage_delta: TokenUsage {
                                    cache_read_tokens: 0,
                                    cache_write_tokens: 0,
                                    input_tokens: 211,
                                    output_tokens: 37,
                                    cost_usd: None,
                                },
                            },
                            output: json!("done"),
                            subagent_name: "worker".into(),
                            usage: None,
                        },
                    },
                }]),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A [`ChildSessionRuntime`] that either replays scripted `route_deliver_to_children` responses
/// (in order) or, once exhausted, passes the delivery through unchanged — while counting both
/// `route_deliver_to_children` and `apply_task_agent_request` calls, for the tests that assert on
/// call counts the way eve's `toHaveBeenCalledTimes` does.
#[derive(Default)]
struct Children {
    scripted: Mutex<VecDeque<RoutedDelivery>>,
    route_calls: Mutex<usize>,
    agent_request_calls: Mutex<usize>,
    /// The `session_state` argument observed on each `route_deliver_to_children` call, in call
    /// order, so a test can assert later calls see the transition an earlier call's scripted
    /// response applied (eve's `mock.calls[1]?.[0].sessionState`).
    observed_states: Mutex<Vec<adam_session::durable_session_store::DurableSessionState>>,
}

impl Children {
    fn scripted(responses: Vec<RoutedDelivery>) -> Self {
        Self {
            scripted: Mutex::new(responses.into()),
            ..Default::default()
        }
    }

    fn route_call_count(&self) -> usize {
        *self.route_calls.lock().unwrap()
    }

    fn agent_request_call_count(&self) -> usize {
        *self.agent_request_calls.lock().unwrap()
    }

    fn observed_state(
        &self,
        call_index: usize,
    ) -> adam_session::durable_session_store::DurableSessionState {
        self.observed_states.lock().unwrap()[call_index].clone()
    }
}

impl ChildSessionRuntime for Children {
    fn route_deliver_to_children<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a adam_session::durable_session_store::DurableSessionState,
        delivery: DeliverHookPayload,
        _receipt_evidence: &'a [adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
        _publication: adam_session::child_session_runtime::SessionEventPublication,
    ) -> adam_definitions::BoxFuture<'a, adam_session::error::SessionResult<RoutedDelivery>> {
        *self.route_calls.lock().unwrap() += 1;
        self.observed_states
            .lock()
            .unwrap()
            .push(session_state.clone());
        let scripted = self.scripted.lock().unwrap().pop_front();
        Box::pin(
            async move { Ok(scripted.unwrap_or_else(|| RoutedDelivery::passthrough(delivery))) },
        )
    }

    fn apply_task_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a adam_session::durable_session_store::DurableSessionState,
        _session_writable: &'a adam_workflow::RunWritable,
        _delivery: &'a adam_protocol::TaskAgentRequestDelivery,
        _turn_id: &'a str,
        _sequence: u64,
    ) -> adam_definitions::BoxFuture<
        'a,
        adam_session::error::SessionResult<
            adam_session::child_session_runtime::SessionStateTransition,
        >,
    > {
        *self.agent_request_calls.lock().unwrap() += 1;
        Box::pin(async { Ok(Default::default()) })
    }
}

/// eve `execution/session/next-input.test.ts`: "keeps waiting instead of starting a parent turn
/// for a fully routed task response". Two admissions are queued directly (eve's essential point —
/// a fully consumed routing result does not end the wait — does not depend on whether the second
/// admission arrives via a fresh inbox read or was already queued, since both reach
/// `next_turn_delivery` through the identical `take_next` → `route_selected_delivery` path).
#[tokio::test]
async fn keeps_waiting_instead_of_starting_a_parent_turn_for_a_fully_routed_task_response() {
    let world = world();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), "session-1");
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        });
        let mut cursor =
            SessionStateCursor::new(inbox.clone(), ctx.writable(None), JsonObject::new(), state);
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(message("answered task input"));
        queue.enqueue_delivery(message("ordinary"));
        let children = Children::scripted(vec![
            RoutedDelivery::Remainder {
                transition: Default::default(),
                remainder: None,
            },
            RoutedDelivery::Remainder {
                transition: Default::default(),
                remainder: Some(message("ordinary")),
            },
        ]);
        let next = inbox
            .with_pump(next_turn_delivery(
                &ctx,
                &inbox,
                &mut cursor,
                &mut queue,
                &children,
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
        Ok(json!({ "delivery": delivery, "routeCalls": children.route_call_count() }))
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["routeCalls"], 2);
    assert_eq!(result["delivery"]["payloads"][0]["message"], "ordinary");
}

/// eve `execution/session/next-input.test.ts`: "delivers 100 buffered sibling results and their
/// metadata in one parent turn". `route_deliver_to_children` is called once per admission while
/// the per-task envelopes are processed, plus once more for the combined turn: 101 in total.
#[tokio::test]
async fn delivers_100_buffered_sibling_results_and_their_metadata_in_one_parent_turn() {
    let world = world();
    let runs: Vec<JsonValue> = (0..100)
        .map(|index| run(&format!("task_{index}"), "task_0", "turn-1"))
        .collect();
    let state = create_durable_session_state(&session_with_runs(runs));
    let completions: Vec<DeliverHookPayload> = (0..100)
        .map(|index| completion(&format!("task_{index}")))
        .collect();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
        let state = state.clone();
        let completions = completions.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                state,
            );
            let mut queue = SessionInputQueue::new();
            for delivery in completions {
                queue.enqueue_delivery(delivery);
            }
            let children = Children::default();
            let next = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &children,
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
            Ok(json!({
                "delivery": delivery,
                "routeCalls": children.route_call_count(),
                "pending": queue.pending_count(),
            }))
        }
    })
    .await;
    world.drive("owner-1", 400).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["routeCalls"], 101);
    assert_eq!(result["pending"], 0);
    let payloads = result["delivery"]["payloads"].as_array().expect("payloads");
    assert_eq!(payloads.len(), 100);
    for (index, payload) in payloads.iter().enumerate() {
        let message = payload["message"].as_str().expect("message");
        assert!(
            message.contains(&format!("task_{index} (")),
            "payload {index} out of order or content: {message}"
        );
    }
    let metadata = result["delivery"]["deliveryMetadata"]
        .as_array()
        .expect("deliveryMetadata");
    assert_eq!(metadata.len(), 100);
    for (index, entry) in metadata.iter().enumerate() {
        assert_eq!(
            entry["payloadIndex"], index as u64,
            "entry {index}: {entry}"
        );
    }
}

/// eve `execution/session/next-input.test.ts`: "keeps the cohort across a user turn (cross-turn
/// launches: %s)" (`false`, `true`). `crossTurn` only changes each task's recorded `origin.turnId`
/// in eve's fixture; adam's cohort grouping (`get_session_task_cohort_map`) never reads `turnId`,
/// so both parametrizations exercise the identical code path — kept as two cases anyway, so a
/// future dependency on `turnId` would be caught here.
async fn keeps_the_cohort_across_a_user_turn(cross_turn: bool) {
    let world = world();
    let runs: Vec<JsonValue> = (0..3)
        .map(|index| {
            let turn_id = if cross_turn {
                format!("turn-{}", index + 1)
            } else {
                "turn-1".to_string()
            };
            run(&format!("task_{index}"), "task_0", &turn_id)
        })
        .collect();
    let state = create_durable_session_state(&session_with_runs(runs));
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
            queue.enqueue_delivery(completion("task_0"));
            let children = Children::default();
            // This queue-only fixture has no native Session ingress journal. Feed
            // restored JSON rather than fabricating native delivery receipts.
            let feed = ctx.create_hook(adam_workflow::HookOptions {
                token: Some("unit-cohort-delivery".into()), ..Default::default()
            });
            let restored = async {
                loop {
                    let payload = feed.next().await?;
                    inbox.restore(vec![payload]).map_err(|error| WorkflowError::failed(error.to_string()))?;
                }
                #[allow(unreachable_code)]
                Ok::<(), WorkflowError>(())
            };
            let scenario = async {
            let first = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &children,
                    "owner-1",
                    &NextTurnOptions::default(),
                ))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let first_delivery = match first {
                NextTurnInstruction::Turn(selection) => {
                    serde_json::to_value(selection.delivery).unwrap_or_default()
                }
                other => json!({ "unexpected": format!("{other:?}") }),
            };
            let calls_after_first = children.route_call_count();
            let pending_after_first = queue.pending_count();

            let second = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &children,
                    "owner-1",
                    &NextTurnOptions::default(),
                ))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let second_delivery = match second {
                NextTurnInstruction::Turn(selection) => {
                    serde_json::to_value(selection.delivery).unwrap_or_default()
                }
                other => json!({ "unexpected": format!("{other:?}") }),
            };
            let calls_after_second = children.route_call_count();
            let pending_after_second = queue.pending_count();
            Ok::<_, WorkflowError>(json!({
                "firstDelivery": first_delivery,
                "callsAfterFirst": calls_after_first,
                "pendingAfterFirst": pending_after_first,
                "secondDelivery": second_delivery,
                "callsAfterSecond": calls_after_second,
                "pendingAfterSecond": pending_after_second,
            }))
            };
            let result = tokio::select! {
                result = scenario => result,
                result = restored => result.and_then(|()| Err(WorkflowError::failed("unit delivery feed ended"))),
            };
            feed.dispose();
            inbox.dispose();
            result
        }
    })
    .await;

    world.drive("owner-1", 20).await;
    world
        .engine
        .resume_hook("unit-cohort-delivery", completion_value("task_1"))
        .await
        .expect("resume with task_1's completion");
    world.drive("owner-1", 20).await;
    let observed = world.engine.store().get_run("owner-1").await.unwrap();
    assert!(
        !observed.status.is_terminal(),
        "cohort owner stopped before the next user input: {:?}",
        observed.error
    );
    world
        .engine
        .resume_hook("unit-cohort-delivery", send_message_value("user question"))
        .await
        .expect("resume with the user's question");
    world.drive("owner-1", 20).await;
    world
        .engine
        .resume_hook("unit-cohort-delivery", completion_value("task_2"))
        .await
        .expect("resume with task_2's completion");
    world.drive("owner-1", 50).await;

    let result = handle.return_value().await.expect("owner run");
    assert_eq!(
        result["firstDelivery"]["payloads"][0]["message"], "user question",
        "cross_turn={cross_turn}: {result}"
    );
    assert_eq!(result["callsAfterFirst"], 3, "cross_turn={cross_turn}");
    assert_eq!(result["pendingAfterFirst"], 2, "cross_turn={cross_turn}");
    assert_eq!(result["callsAfterSecond"], 5, "cross_turn={cross_turn}");
    assert_eq!(result["pendingAfterSecond"], 0, "cross_turn={cross_turn}");
    let payloads = result["secondDelivery"]["payloads"]
        .as_array()
        .expect("payloads");
    assert_eq!(payloads.len(), 3, "cross_turn={cross_turn}: {result}");
}

#[tokio::test]
async fn keeps_the_cohort_across_a_user_turn_same_turn_launches() {
    keeps_the_cohort_across_a_user_turn(false).await;
}

#[tokio::test]
async fn keeps_the_cohort_across_a_user_turn_cross_turn_launches() {
    keeps_the_cohort_across_a_user_turn(true).await;
}

/// eve `execution/session/next-input.test.ts`: "routes intervening child settlement before
/// releasing the completion cohort". eve's mock decides per-call whether a delivery is fully
/// consumed by inspecting `payload.task.agentRequests` inside `routeDeliverToChildren` itself; in
/// adam that inspection is `route_task_envelope`'s job; it calls
/// `ChildSessionRuntime::apply_task_agent_request` for the settlement's `agent-settled` request
/// and — since that leaves the settlement's one payload equal to `DeliverPayload::default()` —
/// drops it before `route_deliver_to_children` is ever reached for it. So the settlement is
/// consumed through a different, adam-specific seam; both are asserted on below.
#[tokio::test]
async fn routes_intervening_child_settlement_before_releasing_the_completion_cohort() {
    let world = world();
    let runs = vec![
        run("task_0", "task_0", "turn-1"),
        run("task_1", "task_0", "turn-1"),
    ];
    let state = create_durable_session_state(&session_with_runs(runs));
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
        let state = state.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                state,
            );
            let mut queue = SessionInputQueue::new();
            queue.enqueue_delivery(completion("task_0"));
            queue.enqueue_delivery(settlement("task_1"));
            queue.enqueue_delivery(completion("task_1"));
            let children = Children::default();
            let next = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &children,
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
            Ok(json!({
                "delivery": delivery,
                "routeCalls": children.route_call_count(),
                "agentRequestCalls": children.agent_request_call_count(),
                "pending": queue.pending_count(),
            }))
        }
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["pending"], 0);
    assert_eq!(result["agentRequestCalls"], 1, "{result}");
    assert_eq!(result["routeCalls"], 3, "{result}");
    let payloads = result["delivery"]["payloads"].as_array().expect("payloads");
    assert_eq!(payloads.len(), 2, "{result}");
    assert!(
        payloads[0]["message"]
            .as_str()
            .unwrap()
            .contains("task_0 (")
    );
    assert!(
        payloads[1]["message"]
            .as_str()
            .unwrap()
            .contains("task_1 (")
    );
}

/// eve `execution/session/next-input.test.ts`: "cancels indexed tasks and keeps waiting for
/// ordinary parked activity". eve asserts the mocked `cancelAllIndexedSessionTasksStep` was
/// called with the cursor's own serialized context and session state; adam has no such seam
/// (`cancel_all_indexed_session_tasks` is the real function, not mockable), so this drives it for
/// real against a session with no indexed tasks (a no-op — it returns immediately when the task
/// index is empty) and asserts the higher-level, user-observable behavior both versions agree
/// on: the cancellation is consumed and the wait continues to resolve the buffered authorization
/// callback.
#[tokio::test]
async fn cancels_indexed_tasks_and_keeps_waiting_for_ordinary_parked_activity() {
    let world = world();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), "session-1");
        inbox
            .claim_session_hook(TOKEN)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        inbox
            .restore(vec![
                json!({ "kind": "cancel", "tasks": true }),
                authorization_read_value("attempt-1"),
            ])
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        });
        let mut cursor =
            SessionStateCursor::new(inbox.clone(), ctx.writable(None), JsonObject::new(), state);
        let mut queue = SessionInputQueue::new();
        let children = Children::default();
        let options = NextTurnOptions {
            expected_attempt_ids: ["attempt-1".to_string()].into(),
            ..Default::default()
        };
        let next = inbox
            .with_pump(next_turn_delivery(
                &ctx,
                &inbox,
                &mut cursor,
                &mut queue,
                &children,
                "owner-1",
                &options,
            ))
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        Ok(json!({
            "isAuthorizationResume":
                matches!(next, NextTurnInstruction::AuthorizationResume { .. }),
        }))
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["isAuthorizationResume"], true, "{result}");
}

/// eve `execution/session/next-input.test.ts`: "resumes authorization after a consumed no-op
/// cancel". A cancel command with no active turn and no task effect is consumed without
/// producing a parent turn; the wait continues and the buffered authorization callback still
/// resumes.
#[tokio::test]
async fn resumes_authorization_after_a_consumed_no_op_cancel() {
    let world = world();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), "session-1");
        inbox
            .claim_session_hook(TOKEN)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        inbox
            .restore(vec![
                json!({ "kind": "cancel" }),
                authorization_read_value("attempt-1"),
            ])
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        });
        let mut cursor =
            SessionStateCursor::new(inbox.clone(), ctx.writable(None), JsonObject::new(), state);
        let mut queue = SessionInputQueue::new();
        let children = Children::default();
        let options = NextTurnOptions {
            expected_attempt_ids: ["attempt-1".to_string()].into(),
            ..Default::default()
        };
        let next = inbox
            .with_pump(next_turn_delivery(
                &ctx,
                &inbox,
                &mut cursor,
                &mut queue,
                &children,
                "owner-1",
                &options,
            ))
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        Ok(json!({
            "isAuthorizationResume":
                matches!(next, NextTurnInstruction::AuthorizationResume { .. }),
        }))
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["isAuthorizationResume"], true, "{result}");
}

/// eve `execution/session/next-input.test.ts`: "reports session closure while waiting for
/// authorization". No hook is claimed, so the inbox is already closed: the owner's very first
/// read reports closure instead of resolving the open authorization challenge.
#[tokio::test]
async fn reports_session_closure_while_waiting_for_authorization() {
    let world = world();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), "session-1");
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        });
        let mut cursor =
            SessionStateCursor::new(inbox.clone(), ctx.writable(None), JsonObject::new(), state);
        let mut queue = SessionInputQueue::new();
        let children = Children::default();
        let options = NextTurnOptions {
            expected_attempt_ids: ["attempt-1".to_string()].into(),
            ..Default::default()
        };
        let next = inbox
            .with_pump(next_turn_delivery(
                &ctx,
                &inbox,
                &mut cursor,
                &mut queue,
                &children,
                "owner-1",
                &options,
            ))
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        Ok(json!({ "isClosed": matches!(next, NextTurnInstruction::Closed) }))
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["isClosed"], true, "{result}");
}

/// eve `execution/session/next-input.test.ts`: "carries retired proxy state through fully
/// routed parked deliveries". The first delivery is fully consumed by routing and its returned
/// session-state transition (`hasProxyInputRequests: false`) is applied to the cursor before the
/// second delivery is routed; the second routing call must observe that already-retired state,
/// not a stale copy.
#[tokio::test]
async fn carries_retired_proxy_state_through_fully_routed_parked_deliveries() {
    let world = world();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), "session-1");
        inbox
            .claim_session_hook(TOKEN)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        inbox
            .restore(vec![
                send_message_value("child response"),
                send_message_value("parent turn"),
            ])
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let state = create_durable_session_state(&adam_harness::types::HarnessSession {
            session_id: "session".into(),
            ..Default::default()
        });
        let mut retired = state.clone();
        retired.has_proxy_input_requests = false;
        let mut cursor =
            SessionStateCursor::new(inbox.clone(), ctx.writable(None), JsonObject::new(), state);
        let mut queue = SessionInputQueue::new();
        let children = Children::scripted(vec![
            RoutedDelivery::Remainder {
                transition: adam_session::child_session_runtime::SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(retired.clone()),
                },
                remainder: None,
            },
            RoutedDelivery::Remainder {
                transition: Default::default(),
                remainder: Some(message("parent turn")),
            },
        ]);
        let next = inbox
            .with_pump(next_turn_delivery(
                &ctx,
                &inbox,
                &mut cursor,
                &mut queue,
                &children,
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
        let second_call_state = children.observed_state(1);
        Ok(json!({
            "delivery": delivery,
            "routeCalls": children.route_call_count(),
            "secondCallSawRetiredState": second_call_state == retired,
        }))
    })
    .await;
    world.drive("owner-1", 50).await;
    let result = handle.return_value().await.expect("owner run");

    assert_eq!(result["routeCalls"], 2, "{result}");
    assert_eq!(result["secondCallSawRetiredState"], true, "{result}");
    assert_eq!(
        result["delivery"]["payloads"][0]["message"], "parent turn",
        "{result}"
    );
}
