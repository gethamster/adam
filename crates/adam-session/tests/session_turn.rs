//! `execution/session/turn.test.ts` (`describe("SessionExecution background task checkpoints")`).
//!
//! eve mocks `turnStep` and hand-feeds a fake inbox. Here each case is a real owner run: its
//! body claims a real session inbox, runs `SessionExecution::run_turn` under the lifetime pump
//! exactly as `session::program` does, and the scripted `turnStep` (the
//! `TurnStepDependencies::step_runner` seam) resumes the session's own hook through the engine
//! while it "generates", so steering, interrupts and boundary admission all travel the real
//! journal → pump → observer path.
//!
//! Not ported: "keeps a correction pumped during boundary admission attached to the next step"
//! (it injects a payload between the boundary drain and the next step through a microtask; the
//! engine delivers journal events only at body quiescence, so there is no such window to aim
//! at), and the cases whose subject is a mocked collaborator rather than the turn loop
//! (`dispatchCoordinationStep` results, blocking-action waits, descendant routing).

#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::context::CancelToken;
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::{SessionError, SessionResult};
use adam_session::session::input_queue::SessionInputQueue;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn::SessionExecution;
use adam_session::session::turn_step::{TurnStepDependencies, TurnStepRunner};
use adam_session::session::turn_step_types::{DurableStepResult, TurnStepInput, TurnStepPayload};
use adam_session::session_inbox::SessionInbox;
use adam_workflow::{Engine, WorkflowError};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::json;

const TOKEN: &str = "stable";

fn world() -> support::World {
    let world = support::World::new();
    adam_session::workflow_registry::register_session_workflows(world.engine.registry());
    world
}

fn state() -> DurableSessionState {
    state_with("")
}

/// eve's `state(continuationToken)`: a started session whose active turn is `turn_0`.
fn state_with(continuation_token: &str) -> DurableSessionState {
    let state = create_durable_session_state(&HarnessSession {
        session_id: "session-1".into(),
        continuation_token: continuation_token.into(),
        ..Default::default()
    });
    let mut value = serde_json::to_value(&state).expect("state");
    value["emissionState"] = json!({
        "sequence": 0,
        "sessionStarted": true,
        "stepIndex": 0,
        "turnId": "turn_0",
    });
    serde_json::from_value(value).expect("state with an active turn")
}

/// Records `cancel_descendant_turns` calls; every other child operation is the passthrough.
#[derive(Default)]
struct Children {
    cancelled_descendants: AtomicUsize,
}

impl ChildSessionRuntime for Children {
    fn cancel_descendant_turns<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.cancelled_descendants.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

/// One scripted `turnStep` call: its index, its input, and the live session under test.
struct Call {
    index: usize,
    input: TurnStepInput,
    session: Session,
}

/// What a scripted step can reach: the engine (to resume the session's hook) and the inbox.
#[derive(Clone)]
struct Session {
    engine: Arc<Engine>,
    inbox: SessionInbox,
}

impl Session {
    /// A channel command accepted by the session's own hook while the step runs.
    async fn accept(&self, payload: JsonValue) {
        self.engine
            .resume_hook(&session_inbox_hook_token(TOKEN), payload)
            .await
            .expect("resume the session hook");
    }
}

/// Yields until `condition` holds: the executor delivers the hook event and runs the observers
/// on its own task while this step is still in flight.
async fn eventually(condition: impl Fn() -> bool) {
    for _ in 0..100_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

fn step_result(input: &TurnStepInput, action: JsonValue) -> SessionResult<DurableStepResult> {
    let mut value = action;
    let object = value.as_object_mut().expect("action object");
    object.insert(
        "serializedContext".into(),
        JsonValue::Object(input.serialized_context.clone()),
    );
    object.insert(
        "sessionState".into(),
        serde_json::to_value(&input.session_state).expect("state"),
    );
    serde_json::from_value(value).map_err(|error| SessionError::message(error.to_string()))
}

type Script =
    Arc<dyn Fn(Call) -> BoxFuture<'static, SessionResult<DurableStepResult>> + Send + Sync>;

struct TurnRun {
    outcome: JsonValue,
    calls: usize,
    cancelled_descendants: usize,
    /// The queue's next selection after the turn, as `{ kind, delivery }`.
    next: JsonValue,
    pending: usize,
    failures: Vec<String>,
    /// The cursor's session state after the turn.
    session_state: JsonValue,
}

/// Runs one turn on a real owner run with `script` standing in for `turnStep`.
async fn run_turn(script: Script, payload: Option<TurnStepPayload>) -> TurnRun {
    let world = world();
    let calls = Arc::new(AtomicUsize::new(0));
    let failures: Arc<Mutex<Vec<String>>> = Arc::default();
    let children = Arc::new(Children::default());
    let engine = world.engine.clone();
    let body_calls = calls.clone();
    let body_failures = failures.clone();
    let body_children = children.clone();
    let handle = support::start_ctx(&world.engine, "owner-1", move |ctx| {
        let script = script.clone();
        let calls = body_calls.clone();
        let failures = body_failures.clone();
        let children = body_children.clone();
        let engine = engine.clone();
        let payload = payload.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            inbox
                .claim_session_hook(TOKEN)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let session = Session {
                engine,
                inbox: inbox.clone(),
            };
            let runner: TurnStepRunner = Arc::new(move |input| {
                let index = calls.fetch_add(1, Ordering::SeqCst);
                let script = script.clone();
                let session = session.clone();
                let failures = failures.clone();
                async move {
                    // A failed expectation inside the step is recorded rather than retried.
                    match std::panic::AssertUnwindSafe(script(Call {
                        index,
                        input,
                        session,
                    }))
                    .catch_unwind()
                    .await
                    {
                        Ok(result) => result,
                        Err(panic) => {
                            let message = panic
                                .downcast_ref::<String>()
                                .cloned()
                                .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                                .unwrap_or_default();
                            failures.lock().push(message.clone());
                            Err(SessionError::message(message))
                        }
                    }
                }
                .boxed()
            });
            let mut deps = TurnStepDependencies::new(ctx.writable(None));
            deps.step_runner = Some(runner);
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                state(),
            );
            let mut queue = SessionInputQueue::new();
            let execution = SessionExecution {
                capabilities: None,
                ctx: ctx.clone(),
                inbox: inbox.clone(),
                mode: adam_protocol::RunMode::Conversation,
                session_id: "session-1".into(),
                children,
                deps,
            };
            let outcome = inbox
                .with_pump(execution.run_turn(&mut cursor, &mut queue, payload))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let pending = queue.pending_count();
            let session_state = serde_json::to_value(cursor.session_state())
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let next = match queue
                .take_next(&Default::default(), &Default::default())
                .map_err(|error| WorkflowError::failed(error.to_string()))?
            {
                Some(adam_session::session::input_queue::SessionInputSelection::Turn(turn)) => {
                    json!({ "kind": "turn", "delivery": turn.delivery })
                }
                Some(_) => json!({ "kind": "other" }),
                None => JsonValue::Null,
            };
            inbox.dispose();
            Ok(json!({
                "outcome": outcome,
                "pending": pending,
                "next": next,
                "sessionState": session_state,
            }))
        }
    })
    .await;
    world.drive("owner-1", 200).await;
    let result = handle.return_value().await;
    let failures = failures.lock().clone();
    let result = result.unwrap_or_else(|error| panic!("owner failed: {error}; {failures:?}"));
    TurnRun {
        outcome: result["outcome"].clone(),
        calls: calls.load(Ordering::SeqCst),
        cancelled_descendants: children.cancelled_descendants.load(Ordering::SeqCst),
        next: result["next"].clone(),
        pending: result["pending"].as_u64().unwrap_or_default() as usize,
        failures,
        session_state: result["sessionState"].clone(),
    }
}

fn delivery(message: &str) -> JsonValue {
    json!({ "kind": "deliver", "payloads": [{ "message": message }] })
}

fn deliver_payload(value: JsonValue) -> TurnStepPayload {
    TurnStepPayload {
        control: None,
        delivery: Some(serde_json::from_value::<DeliverHookPayload>(value).expect("delivery")),
        runtime_results: None,
    }
}

fn steering_of(input: &TurnStepInput) -> CancelToken {
    input.steering.clone().expect("a steering signal")
}

fn abort_of(input: &TurnStepInput) -> CancelToken {
    input.abort.clone().expect("an abort signal")
}

fn delivered_messages(input: &TurnStepInput) -> JsonValue {
    let delivery = input
        .input
        .as_ref()
        .and_then(|input| input.delivery.as_ref())
        .expect("a delivery");
    serde_json::to_value(&delivery.payloads)
        .map(|payloads| {
            JsonValue::Array(
                payloads
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|payload| payload["message"].clone())
                    .collect(),
            )
        })
        .unwrap()
}

#[tokio::test]
async fn retains_the_durable_steering_signal_across_steps_until_a_correction_uses_it() {
    let first: Arc<Mutex<Option<CancelToken>>> = Arc::default();
    let script: Script = Arc::new(move |call| {
        let first = first.clone();
        async move {
            let steering = steering_of(&call.input);
            match call.index {
                0 => {
                    *first.lock() = Some(steering);
                    step_result(&call.input, json!({ "action": "continue" }))
                }
                _ => {
                    // The same signal: cancelling the first step's token is visible here.
                    assert!(!steering.is_cancelled());
                    first.lock().as_ref().unwrap().cancel();
                    assert!(steering.is_cancelled(), "the steering signal was replaced");
                    step_result(&call.input, json!({ "action": "done" }))
                }
            }
        }
        .boxed()
    });
    let run = run_turn(script, None).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 2);
}

async fn gives_precedence_over_generation_steering(kind: &'static str) {
    let script: Script = Arc::new(move |call| {
        async move {
            call.session.accept(delivery("Correction")).await;
            call.session.accept(json!({ "kind": kind })).await;
            let steering = steering_of(&call.input);
            let abort = abort_of(&call.input);
            eventually(|| steering.is_cancelled() && abort.is_cancelled()).await;
            step_result(&call.input, json!({ "action": "steered" }))
        }
        .boxed()
    });
    let run = run_turn(script, None).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome, json!({ "cancelled": true, "kind": "park" }));
    assert_eq!(run.calls, 1);
}

#[tokio::test]
async fn gives_cancel_precedence_over_generation_steering() {
    gives_precedence_over_generation_steering("cancel").await;
}

#[tokio::test]
async fn gives_reset_precedence_over_generation_steering() {
    gives_precedence_over_generation_steering("reset").await;
}

#[tokio::test]
async fn signals_generation_steering_coalesces_corrections_in_order_and_continues_without_cancellation()
 {
    let script: Script = Arc::new(|call| {
        async move {
            match call.index {
                0 => {
                    for message in ["Actually 2025", "Include the MVP"] {
                        call.session.accept(delivery(message)).await;
                    }
                    let steering = steering_of(&call.input);
                    eventually(|| steering.is_cancelled()).await;
                    assert!(!abort_of(&call.input).is_cancelled());
                    step_result(&call.input, json!({ "action": "steered" }))
                }
                _ => {
                    assert!(!steering_of(&call.input).is_cancelled());
                    assert_eq!(
                        delivered_messages(&call.input),
                        json!(["Actually 2025", "Include the MVP"])
                    );
                    step_result(
                        &call.input,
                        json!({ "action": "done", "output": "Corrected" }),
                    )
                }
            }
        }
        .boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("2026?")))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome["kind"], json!("done"));
    assert_eq!(run.outcome["output"], json!("Corrected"));
    assert_eq!(run.cancelled_descendants, 0);
}

async fn does_not_interrupt_generation_for(payload: JsonValue) {
    let script: Script = Arc::new(move |call| {
        let payload = payload.clone();
        async move {
            call.session.accept(payload).await;
            let inbox = call.session.inbox.clone();
            eventually(|| inbox.has_pending().unwrap_or(true)).await;
            assert!(!steering_of(&call.input).is_cancelled());
            step_result(&call.input, json!({ "action": "done" }))
        }
        .boxed()
    });
    let run = run_turn(script, None).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
}

#[tokio::test]
async fn does_not_interrupt_generation_for_non_steering_delivery_deliver_queue() {
    does_not_interrupt_generation_for(json!({
        "kind": "deliver",
        "turnPolicy": "queue",
        "payloads": [{ "message": "Queued" }],
    }))
    .await;
}

#[tokio::test]
async fn does_not_interrupt_generation_for_non_steering_delivery_deliver_task_delivery_id() {
    does_not_interrupt_generation_for(json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:done",
        "payloads": [{ "message": "Notification" }],
    }))
    .await;
}

#[tokio::test]
async fn does_not_interrupt_generation_for_non_steering_delivery_deliver_input_responses() {
    does_not_interrupt_generation_for(json!({
        "kind": "deliver",
        "payloads": [{ "inputResponses": [{ "requestId": "child-request", "text": "Answer" }] }],
    }))
    .await;
}

#[tokio::test]
async fn does_not_interrupt_generation_for_non_steering_delivery_deliver_other_caller() {
    does_not_interrupt_generation_for(json!({
        "kind": "deliver",
        "caller": { "callId": "other-child" },
        "payloads": [{ "message": "Other caller" }],
    }))
    .await;
}

#[tokio::test]
async fn consumes_the_cancelling_command_while_retaining_accepted_follow_ups() {
    let follow_up = json!({
        "kind": "deliver",
        "payloads": [{ "message": "Continue after cancellation." }],
        "turnPolicy": "queue",
    });
    let accepted = follow_up.clone();
    let script: Script = Arc::new(move |call| {
        let follow_up = accepted.clone();
        async move {
            call.session.accept(follow_up).await;
            call.session.accept(json!({ "kind": "cancel" })).await;
            let abort = abort_of(&call.input);
            eventually(|| abort.is_cancelled()).await;
            step_result(&call.input, json!({ "action": "cancelled" }))
        }
        .boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("Start the work.")))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome, json!({ "cancelled": true, "kind": "park" }));
    assert_eq!(run.next["kind"], json!("turn"));
    assert_eq!(
        run.next["delivery"]["payloads"], follow_up["payloads"],
        "{}",
        run.next
    );
}

#[tokio::test]
async fn steers_a_continuing_turn_with_user_input_while_retaining_background_notifications_for_cohort_routing()
 {
    let steering = delivery("Include Alice's update.");
    let script: Script = Arc::new(move |call| {
        let steering = steering.clone();
        async move {
            match call.index {
                0 => {
                    call.session
                        .accept(json!({
                            "kind": "deliver",
                            "taskDeliveryId": "task-1:completed",
                            "payloads": [{ "message": "Background task task-1 is completed." }],
                        }))
                        .await;
                    call.session.accept(steering).await;
                    let inbox = call.session.inbox.clone();
                    let steering = steering_of(&call.input);
                    eventually(|| steering.is_cancelled() && inbox.has_pending().unwrap_or(true))
                        .await;
                    step_result(&call.input, json!({ "action": "continue" }))
                }
                1 => {
                    let delivery = call
                        .input
                        .input
                        .as_ref()
                        .and_then(|input| input.delivery.as_ref())
                        .map(|delivery| serde_json::to_value(delivery).unwrap());
                    assert_eq!(
                        delivery.as_ref().map(|value| value["payloads"].clone()),
                        Some(json!([{ "message": "Include Alice's update." }]))
                    );
                    step_result(
                        &call.input,
                        json!({
                            "action": "park",
                            "hasPendingAuthorization": false,
                            "hasPendingInputBatch": false,
                        }),
                    )
                }
                _ => step_result(
                    &call.input,
                    json!({
                        "action": "park",
                        "hasPendingAuthorization": false,
                        "hasPendingInputBatch": false,
                    }),
                ),
            }
        }
        .boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("Start the work.")))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 2);
    assert_eq!(run.pending, 1);
}

#[tokio::test]
async fn treats_input_that_arrives_after_a_settled_turn_as_the_next_turn() {
    let script: Script = Arc::new(|call| {
        async move {
            call.session.accept(delivery("One more thing.")).await;
            let inbox = call.session.inbox.clone();
            eventually(|| inbox.has_pending().unwrap_or(true)).await;
            step_result(
                &call.input,
                json!({
                    "action": "park",
                    "hasPendingAuthorization": false,
                    "hasPendingInputBatch": false,
                    "settled": { "output": "Done." },
                }),
            )
        }
        .boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("Start the work.")))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome["kind"], json!("park"));
    assert_eq!(run.outcome["settled"]["output"], json!("Done."));
    assert_eq!(run.calls, 1);
    assert_eq!(run.pending, 1);
}

/// `(background tasks: false)`. The `true` row needs `acknowledgeDelegatedTasksStep` to release
/// real task runs, which `tasks_parent_delegate.rs` covers.
#[tokio::test]
async fn keeps_a_settled_turn_when_a_late_cancellation_races_its_checkpoint_background_tasks_false()
{
    let script: Script = Arc::new(|call| {
        async move {
            call.session
                .accept(json!({ "kind": "cancel", "turnId": "turn_0" }))
                .await;
            call.session
                .accept(delivery("Follow up after completion."))
                .await;
            let abort = abort_of(&call.input);
            eventually(|| abort.is_cancelled()).await;
            let mut result = step_result(
                &call.input,
                json!({
                    "action": "park",
                    "hasPendingAuthorization": false,
                    "hasPendingInputBatch": false,
                    "settled": { "output": "Done." },
                }),
            )?;
            result.fields.session_state = state_with("http:completed");
            Ok(result)
        }
        .boxed()
    });
    let run = run_turn(script, None).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome["kind"], json!("park"));
    assert_eq!(run.outcome["settled"]["output"], json!("Done."));
    assert_eq!(
        run.session_state,
        serde_json::to_value(state_with("http:completed")).unwrap()
    );
    assert_eq!(run.cancelled_descendants, 0);
    assert_eq!(run.pending, 1);
}
