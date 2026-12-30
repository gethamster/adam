//! `execution/session/turn.test.ts` (`describe("SessionExecution background task checkpoints")`).
//!
//! eve mocks `turnStep` and hand-feeds a fake inbox. Here each case is a real owner run: its
//! body claims a real session inbox, runs `SessionExecution::run_turn` under the lifetime pump
//! exactly as `session::program` does, and the scripted `turnStep` (the
//! `TurnStepDependencies::step_runner` seam) resumes the session's own hook through the engine
//! while it "generates", so steering, interrupts and boundary admission all travel the real
//! journal → pump → observer path.
//!
//! eve-only: "keeps a correction pumped during boundary admission attached to the next step".
//! eve's fake inbox injects the second correction with a `queueMicrotask` fired from inside
//! `drain()`, so it lands in the gap between the boundary drain and the next `turnStep` call only
//! because a real hook reader (`execution/session-inbox/inbox.ts`'s `pump`) keeps running
//! concurrently with the owner body on the JS event loop and can enqueue at any microtask
//! boundary. Adam's inbox pump documents the opposite guarantee on purpose
//! (`session_inbox/inbox.rs`: "the executor delivers one journal event at a time and polls the
//! body to quiescence in between"): nothing can land between the boundary's `drain()` and the
//! next step's dispatch, because that span has no quiescence point for the executor to deliver
//! into. There is no window in the real engine to aim a second delivery at.

#![allow(clippy::result_large_err)]

mod support;

#[path = "session_turn/recovery_diagnostics.rs"]
mod recovery_diagnostics;

#[path = "session_turn/workflow_steering.rs"]
mod workflow_steering;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::context::CancelToken;
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_inbox_hook_token;
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue};
use adam_session::child_session_runtime::{
    ChildSessionRuntime, RoutedDelivery, SessionStateTransition,
};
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

/// A started session with one pending coordination batch already recorded, so
/// `dispatch_coordination` resolves `call_id` synchronously (as an unsupported-task-control
/// error result, since `tool_name` is not a framework task control) instead of waiting on a real
/// dispatched task run.
fn state_with_coordination_call(call_id: &str, tool_name: &str) -> DurableSessionState {
    let session = adam_harness::coordination::set_pending_coordination_batch(
        vec![adam_protocol::ToolCallActionRequest {
            parent_call_id: None,
            call_id: call_id.to_string(),
            input: JsonObject::new(),
            kind: Default::default(),
            tool_name: tool_name.to_string(),
        }],
        Vec::new(),
        adam_harness::coordination::PendingCoordinationEventMetadata {
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".to_string(),
        },
        None,
        Vec::new(),
        &HarnessSession {
            session_id: "session-1".into(),
            ..Default::default()
        },
    )
    .expect("batch");
    let state = create_durable_session_state(&session);
    let mut value = serde_json::to_value(&state).expect("state");
    value["emissionState"] = json!({
        "sequence": 0,
        "sessionStarted": true,
        "stepIndex": 0,
        "turnId": "turn_0",
    });
    serde_json::from_value(value).expect("state with a pending coordination batch")
}

/// [`state`], with `hasProxyInputRequests` set: every delivery routes to children first instead
/// of steering this session directly (eve's `{ ...state(""), hasProxyInputRequests: true }`).
fn state_with_proxy_input_requests() -> DurableSessionState {
    let mut value = serde_json::to_value(state()).expect("state");
    value["hasProxyInputRequests"] = json!(true);
    serde_json::from_value(value).expect("state with proxy input requests")
}

/// Records `cancel_descendant_turns` and `route_deliver_to_children` calls (fully consuming the
/// routed delivery); every other child operation is the passthrough.
#[derive(Default)]
struct Children {
    cancelled_descendants: AtomicUsize,
    /// Deliveries passed to [`ChildSessionRuntime::route_deliver_to_children`], fully consumed
    /// and reported here (eve's mocked `routeDeliverToChildren`).
    routed_deliveries: Mutex<Vec<DeliverHookPayload>>,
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

    fn route_deliver_to_children<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
        _receipt_evidence: &'a [adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
        publication: adam_session::child_session_runtime::SessionEventPublication,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        // Only a task-owned answer (eve's mocked `routeDeliverToChildren` in this one test) is
        // addressed to a child; every other delivery is this session's own steering, exactly as
        // the trait's default passthrough leaves it, so ordinary steering tests are unaffected.
        if delivery.task_delivery_id.is_none() {
            publication.record_remainder_indices(
                delivery
                    .payloads
                    .iter()
                    .enumerate()
                    .map(|(payload_index, payload)| {
                        adam_session::child_session_runtime::RoutedPayloadIndices {
                            payload_index,
                            response_indices: (0..payload
                                .input_responses
                                .as_ref()
                                .map_or(0, Vec::len))
                                .map(Some)
                                .collect(),
                        }
                    })
                    .collect(),
            );
            return Box::pin(async move { Ok(RoutedDelivery::passthrough(delivery)) });
        }
        publication.record_remainder_indices(Vec::new());
        self.routed_deliveries.lock().push(delivery);
        let mut routed_state = session_state.clone();
        routed_state.has_proxy_input_requests = false;
        Box::pin(async move {
            Ok(RoutedDelivery::Remainder {
                transition: SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(routed_state),
                },
                remainder: None,
            })
        })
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
    store: Arc<support::observed_store::ObservedStore>,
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
    /// Durable retry/failure diagnostics, excluding intentional request-bearing step inputs.
    diagnostics: Vec<adam_workflow::EventData>,
    turn_step_attempts: Vec<u32>,
    outcome: JsonValue,
    calls: usize,
    cancelled_descendants: usize,
    /// Deliveries routed to children (eve's `routeDeliverToChildren` calls).
    routed_deliveries: Vec<DeliverHookPayload>,
    /// The queue's next selection after the turn, as `{ kind, delivery }`.
    next: JsonValue,
    pending: usize,
    failures: Vec<String>,
    /// The cursor's session state after the turn.
    session_state: JsonValue,
    /// The cursor's serialized context after the turn.
    context: JsonValue,
    /// `run_turn`'s error message, when it rejects instead of settling.
    error: Option<String>,
}

/// Runs one turn on a real owner run with `script` standing in for `turnStep`.
async fn run_turn(script: Script, payload: Option<TurnStepPayload>) -> TurnRun {
    run_turn_full(script, payload, None, JsonObject::new(), &[], None).await
}

/// [`run_turn`], with the session's capabilities and initial serialized context under the
/// caller's control (eve's `createExecution({ capabilities, serializedContext, ... })`), a list
/// of task run ids to seed as already-completed before the turn starts (so
/// `acknowledge_delegated_tasks_step`'s readiness handshake can fall back to a real run status
/// instead of needing a live claimed task inbox), and an override for the session's initial
/// state (defaulting to [`state`]).
///
/// Drives the run from outside any workflow body, so it may sleep between drives (a scripted step
/// can hand off to a `tokio::spawn`ed task that delivers a payload after the step itself already
/// returned; `world.drive`'s single pass parks before that task ever runs).
#[allow(clippy::disallowed_methods)]
async fn run_turn_full(
    script: Script,
    payload: Option<TurnStepPayload>,
    capabilities: Option<adam_protocol::SessionCapabilities>,
    serialized_context: JsonObject,
    seed_completed_runs: &[&str],
    initial_state: Option<DurableSessionState>,
) -> TurnRun {
    let world = world();
    for run_id in seed_completed_runs {
        support::seed_completed_run(&world.engine, run_id, JsonValue::Null).await;
    }
    let initial_state = initial_state.unwrap_or_else(state);
    let calls = Arc::new(AtomicUsize::new(0));
    let failures: Arc<Mutex<Vec<String>>> = Arc::default();
    let children = Arc::new(Children::default());
    let engine = world.engine.clone();
    let store = world.store.clone();
    let body_calls = calls.clone();
    let body_failures = failures.clone();
    let body_children = children.clone();
    let handle = support::start_ctx(&world.engine, "session-1", move |ctx| {
        let script = script.clone();
        let calls = body_calls.clone();
        let failures = body_failures.clone();
        let children = body_children.clone();
        let engine = engine.clone();
        let store = store.clone();
        let payload = payload.clone();
        let capabilities = capabilities;
        let serialized_context = serialized_context.clone();
        let initial_state = initial_state.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "session-1");
            inbox
                .claim_session_hook(TOKEN)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let session = Session {
                engine,
                inbox: inbox.clone(),
                store,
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
                serialized_context,
                initial_state,
            );
            let mut queue = SessionInputQueue::new();
            // Keyed input is admitted before the turn subscribes, as in the real owner loop.
            if let Some(delivery) = payload
                .as_ref()
                .and_then(|payload| payload.delivery.as_ref())
                && delivery.idempotency_key.is_some()
            {
                queue.enqueue_delivery(delivery.clone());
                queue
                    .take_next(&Default::default(), &Default::default())
                    .unwrap();
            }
            let execution = SessionExecution {
                capabilities,
                ctx: ctx.clone(),
                inbox: inbox.clone(),
                mode: adam_protocol::RunMode::Conversation,
                session_id: "session-1".into(),
                children,
                deps,
            };
            let outcome = inbox
                .with_pump(execution.run_turn(&mut cursor, &mut queue, payload))
                .await;
            let (outcome, error) = match outcome {
                Ok(outcome) => (
                    serde_json::to_value(outcome)
                        .map_err(|error| WorkflowError::failed(error.to_string()))?,
                    None,
                ),
                Err(error) => (JsonValue::Null, Some(error.to_string())),
            };
            let pending = queue.pending_count();
            let session_state = serde_json::to_value(cursor.session_state())
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let context = JsonValue::Object(cursor.serialized_context().clone());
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
                "error": error,
                "pending": pending,
                "next": next,
                "sessionState": session_state,
                "context": context,
            }))
        }
    })
    .await;
    world.drive("session-1", 200).await;
    // A run that parks waiting for a payload a spawned task delivers later (rather than one the
    // step under test itself accepts inline) leaves the store's event count unchanged for the
    // whole call above, so `drive`'s own "nothing changed" exit returns long before that task
    // ever runs. Re-driving on a real sleep, bounded by `handle`'s own terminal status, gives such
    // a task room to land its event and lets the next sweep pick the parked run back up; every
    // other case already settled in the call above and never enters this loop.
    for _ in 0..500 {
        if handle
            .status()
            .await
            .is_ok_and(|status| status.is_terminal())
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        world.drive("session-1", 200).await;
    }
    let result = handle.return_value().await;
    // A completed owner replay must not reissue its already-settled turn step.
    let settled_calls = calls.load(Ordering::SeqCst);
    world.drive("session-1", 200).await;
    assert_eq!(calls.load(Ordering::SeqCst), settled_calls);
    let events = world
        .engine
        .store()
        .list_events("session-1", 0, 1_000)
        .await
        .expect("durable turn diagnostics");
    let turn_step_attempts = events
        .iter()
        .filter_map(|event| match &event.data {
            adam_workflow::EventData::StepStarted {
                step_name: Some(name),
                attempt: Some(attempt),
                ..
            } if name == "turnStep" => Some(*attempt),
            _ => None,
        })
        .collect();
    let diagnostics = events
        .into_iter()
        .filter_map(|event| match event.data {
            data @ (adam_workflow::EventData::StepRetrying { .. }
            | adam_workflow::EventData::StepFailed { .. }) => Some(data),
            _ => None,
        })
        .collect();
    let failures = failures.lock().clone();
    let result = result.unwrap_or_else(|error| panic!("owner failed: {error}; {failures:?}"));
    TurnRun {
        diagnostics,
        turn_step_attempts,
        outcome: result["outcome"].clone(),
        calls: calls.load(Ordering::SeqCst),
        cancelled_descendants: children.cancelled_descendants.load(Ordering::SeqCst),
        routed_deliveries: children.routed_deliveries.lock().clone(),
        next: result["next"].clone(),
        pending: result["pending"].as_u64().unwrap_or_default() as usize,
        error: result["error"].as_str().map(str::to_string),
        failures,
        session_state: result["sessionState"].clone(),
        context: result["context"].clone(),
    }
}

fn delivery(message: &str) -> JsonValue {
    json!({ "kind": "deliver", "payloads": [{ "message": message }] })
}

fn deliver_payload(value: JsonValue) -> TurnStepPayload {
    TurnStepPayload {
        delivery_origins: Vec::new(),
        receipt_evidence: Vec::new(),
        control: None,
        delivery: Some(serde_json::from_value::<DeliverHookPayload>(value).expect("delivery")),
        runtime_results: None,
        ..Default::default()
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
    assert_eq!(run.calls, 2, "owner error: {:?}", run.error);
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
    assert_eq!(
        run.outcome["kind"],
        json!("done"),
        "owner error: {:?}",
        run.error
    );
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
    assert_eq!(run.calls, 2, "owner error: {:?}", run.error);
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

/// eve: "preserves the completed turn when cancellation races its checkpoint (notify caller:
/// $settled.notifyCaller, background tasks: $backgroundTasks)". `background_tasks: true` seeds
/// its task run as already completed, so `acknowledge_delegated_tasks_step`'s readiness handshake
/// falls back to a real run status instead of needing a live claimed task inbox.
async fn preserves_the_completed_turn_when_cancellation_races_its_checkpoint(
    background_tasks: bool,
    notify_caller: bool,
) {
    let output = if notify_caller {
        "Done."
    } else {
        "Still working."
    };
    let script: Script = Arc::new(move |call| {
        async move {
            call.session
                .accept(json!({ "kind": "cancel", "turnId": "turn_0" }))
                .await;
            call.session
                .accept(delivery("Follow up after completion."))
                .await;
            let abort = abort_of(&call.input);
            eventually(|| abort.is_cancelled()).await;
            let mut action = json!({
                "action": "park",
                "hasPendingAuthorization": false,
                "hasPendingInputBatch": false,
                "settled": { "output": output, "notifyCaller": notify_caller },
            });
            if background_tasks {
                action["backgroundTasks"] = json!([{
                    "callId": "call-1",
                    "taskId": "task-1",
                    "taskInboxToken": "inbox-1",
                    "taskRunId": "run-1",
                }]);
                action["backgroundTaskState"] =
                    serde_json::to_value(state_with("http:background")).unwrap();
            }
            let mut result = step_result(&call.input, action)?;
            result.fields.session_state = state_with("http:completed");
            Ok(result)
        }
        .boxed()
    });
    let run = run_turn_full(
        script,
        None,
        None,
        JsonObject::new(),
        if background_tasks { &["run-1"] } else { &[] },
        None,
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome["kind"], json!("park"));
    assert_eq!(run.outcome["settled"]["output"], json!(output));
    assert_eq!(
        run.session_state,
        serde_json::to_value(state_with("http:completed")).unwrap()
    );
    assert_eq!(run.cancelled_descendants, 0);
    assert_eq!(run.pending, 1);
}

#[tokio::test]
async fn preserves_the_completed_turn_when_cancellation_races_its_checkpoint_background_tasks_false()
 {
    preserves_the_completed_turn_when_cancellation_races_its_checkpoint(false, true).await;
}

#[tokio::test]
async fn preserves_the_completed_turn_when_cancellation_races_its_checkpoint_background_tasks_true()
{
    preserves_the_completed_turn_when_cancellation_races_its_checkpoint(true, true).await;
}

#[tokio::test]
async fn preserves_the_completed_turn_when_cancellation_races_its_checkpoint_not_notified_background_tasks_false()
 {
    preserves_the_completed_turn_when_cancellation_races_its_checkpoint(false, false).await;
}

#[tokio::test]
async fn preserves_the_completed_turn_when_cancellation_races_its_checkpoint_not_notified_background_tasks_true()
 {
    preserves_the_completed_turn_when_cancellation_races_its_checkpoint(true, false).await;
}

/// eve: "cancels an admitted workflow action when cancellation already arrived at the step
/// boundary". `dispatch_coordination` runs for real; with no pending coordination batch recorded
/// in session state it dispatches nothing, matching eve's mocked `{ results: [] }`.
#[tokio::test]
async fn cancels_an_admitted_workflow_action_when_cancellation_already_arrived_at_the_step_boundary()
 {
    let script: Script = Arc::new(|call| {
        async move {
            call.session.accept(json!({ "kind": "cancel" })).await;
            eventually(|| abort_of(&call.input).is_cancelled()).await;
            step_result(
                &call.input,
                json!({
                    "action": "park",
                    "hasPendingAuthorization": false,
                    "hasPendingInputBatch": false,
                    "pendingCoordinationCallIds": ["hold-call"],
                }),
            )
        }
        .boxed()
    });
    let run = run_turn(
        script,
        Some(deliver_payload(delivery("Start Alice's deployment"))),
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome, json!({ "cancelled": true, "kind": "park" }));
    assert_eq!(run.calls, 1);
    assert_eq!(run.cancelled_descendants, 1);
}

/// eve: "applies steering accepted during a blocking action before its result continues the
/// turn". The session state carries a real pending coordination batch for `hold-call`, so
/// `dispatch_coordination` resolves it synchronously (as an unsupported-task-control error,
/// since `deploy` is not a framework task control tool — the content is incidental, only its
/// `callId` matters here); steering accepted before that resolution still rides ahead of the
/// result in the following step, exactly as when the resolution is a real asynchronous wait.
#[tokio::test]
async fn applies_steering_accepted_during_a_blocking_action_before_its_result_continues_the_turn() {
    let script: Script = Arc::new(|call| {
        async move {
            match call.index {
                0 => {
                    call.session
                        .accept(delivery("Include Alice's update."))
                        .await;
                    let steering = steering_of(&call.input);
                    eventually(|| steering.is_cancelled()).await;
                    let mut result = step_result(
                        &call.input,
                        json!({
                            "action": "park",
                            "hasPendingAuthorization": false,
                            "hasPendingInputBatch": false,
                            "pendingCoordinationCallIds": ["hold-call"],
                        }),
                    )?;
                    result.fields.session_state =
                        state_with_coordination_call("hold-call", "deploy");
                    Ok(result)
                }
                _ => {
                    assert_eq!(
                        delivered_messages(&call.input),
                        json!(["Include Alice's update."])
                    );
                    let results = call
                        .input
                        .input
                        .as_ref()
                        .and_then(|input| input.runtime_results.as_ref())
                        .expect("runtime results carried alongside steering");
                    assert_eq!(results.results.len(), 1);
                    assert_eq!(results.results[0].call_id(), "hold-call");
                    step_result(&call.input, json!({ "action": "done", "output": "done" }))
                }
            }
        }
        .boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("Start the work.")))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(
        run.outcome["kind"],
        json!("done"),
        "owner error: {:?}",
        run.error
    );
    assert_eq!(run.outcome["output"], json!("done"));
    assert_eq!(run.calls, 2, "owner error: {:?}", run.error);
}

async fn parks_on_pending_input_only_when_someone_can_answer_it(
    capabilities: Option<adam_protocol::SessionCapabilities>,
    serialized_context: JsonObject,
    parks: bool,
) {
    let script: Script = Arc::new(|call| {
        async move {
            step_result(
                &call.input,
                json!({
                    "action": "park",
                    "hasPendingAuthorization": false,
                    "hasPendingInputBatch": true,
                }),
            )
        }
        .boxed()
    });
    let run = run_turn_full(
        script,
        Some(deliver_payload(delivery("Deploy the release."))),
        capabilities,
        serialized_context,
        &[],
        None,
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    if parks {
        assert_eq!(run.outcome["kind"], json!("park"));
        assert!(run.error.is_none(), "{:?}", run.error);
    } else {
        assert!(
            run.error
                .as_deref()
                .is_some_and(|error| error.contains("cannot request human input")),
            "{:?}",
            run.error
        );
    }
}

/// eve: "parks on pending input only when someone can answer it: { capabilities: undefined,
/// parks: false, serializedContext: {} }". Real parity bug fixed in `turn.rs`: the check gated
/// parking on `self.mode == RunMode::Conversation`, a condition eve's real `runTurn` does not
/// have, instead of eve's exact gate (a pending input batch, no `capabilities.requestInput`, and
/// no delegated caller context).
#[tokio::test]
async fn parks_on_pending_input_only_when_someone_can_answer_it_without_capabilities_or_delegation()
{
    parks_on_pending_input_only_when_someone_can_answer_it(None, JsonObject::new(), false).await;
}

/// eve: "…: { capabilities: { requestInput: true }, parks: true, serializedContext: {} }".
#[tokio::test]
async fn parks_on_pending_input_only_when_someone_can_answer_it_with_request_input_capability() {
    parks_on_pending_input_only_when_someone_can_answer_it(
        Some(adam_protocol::SessionCapabilities {
            request_input: Some(true),
        }),
        JsonObject::new(),
        true,
    )
    .await;
}

/// eve: "…: { capabilities: undefined, parks: true, serializedContext: { 'eve.sessionCallback':
/// { callId: 'call_1', token: 'parent' } } }".
#[tokio::test]
async fn parks_on_pending_input_only_when_someone_can_answer_it_with_a_delegated_caller_context() {
    let mut context = JsonObject::new();
    context.insert(
        adam_context::key_names::SESSION_CALLBACK_CONTEXT_KEY_NAME.to_string(),
        json!({ "callId": "call_1", "token": "parent" }),
    );
    parks_on_pending_input_only_when_someone_can_answer_it(None, context, true).await;
}

/// eve: "routes a task-owned answer to a descendant while waiting for runtime results". The
/// answer and the cancellation arrive from a spawned task after the scripted step returns, so
/// they land inside `dispatch_and_wait`'s real `next_runtime_event` wait (not at the boundary
/// drain that already ran before it), exercising `route_admitted_to_children` for real.
#[tokio::test]
async fn routes_a_task_owned_answer_to_a_descendant_while_waiting_for_runtime_results() {
    let task_answer = json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:child-request",
        "payloads": [{ "inputResponses": [{ "requestId": "child-request", "text": "blue" }] }],
    });
    let script: Script = Arc::new(move |call| {
        let task_answer = task_answer.clone();
        async move {
            let Call { input, session, .. } = call;
            tokio::spawn(async move {
                // Lets the owner body run ahead to its real `inbox.next()` wait inside
                // `dispatch_and_wait` before either payload lands, so both are admitted through
                // `next_runtime_event` (and thus routed to children) rather than raced into the
                // boundary drain that already ran before this step returned.
                for _ in 0..1_000 {
                    tokio::task::yield_now().await;
                }
                session.accept(task_answer).await;
                session.accept(json!({ "kind": "cancel" })).await;
            });
            step_result(
                &input,
                json!({
                    "action": "park",
                    "hasPendingAuthorization": false,
                    "hasPendingInputBatch": false,
                    "pendingCoordinationCallIds": ["child-call"],
                }),
            )
        }
        .boxed()
    });
    let run = run_turn_full(
        script,
        Some(deliver_payload(delivery("Start the work."))),
        None,
        JsonObject::new(),
        &[],
        Some(state_with_proxy_input_requests()),
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome, json!({ "cancelled": true, "kind": "park" }));
    assert_eq!(run.routed_deliveries.len(), 1);
    assert_eq!(
        run.routed_deliveries[0].task_delivery_id.as_deref(),
        Some("task-1:child-request")
    );
    assert_eq!(run.pending, 0);
    assert_eq!(run.cancelled_descendants, 1);
}

async fn retains_task_observability_when_a_step_races_cancellation(action: &'static str) {
    let mut background_context = JsonObject::new();
    background_context.insert("obs.trace".into(), json!({ "actions": { "action-1": {} } }));
    background_context.insert("state".into(), json!("background"));
    let mut completed_context = background_context.clone();
    completed_context.insert("state".into(), json!("completed"));

    let script: Script = Arc::new(move |call| {
        let background_context = background_context.clone();
        let completed_context = completed_context.clone();
        async move {
            call.session.accept(json!({ "kind": "cancel" })).await;
            let abort = abort_of(&call.input);
            eventually(|| abort.is_cancelled()).await;
            let mut result = step_result(
                &call.input,
                json!({
                    "action": action,
                    "backgroundTaskContext": background_context,
                    "backgroundTaskState": serde_json::to_value(state_with("http:background")).unwrap(),
                    "backgroundTasks": [{
                        "callId": "call-1",
                        "taskId": "task-1",
                        "taskInboxToken": "inbox-1",
                        "taskRunId": "run-1",
                    }],
                }),
            )?;
            result.fields.serialized_context = completed_context.clone();
            result.fields.session_state = state_with("http:completed");
            Ok(result)
        }
        .boxed()
    });
    let mut initial_context = JsonObject::new();
    initial_context.insert("state".into(), json!("before"));
    let run = run_turn_full(
        script,
        Some(deliver_payload(delivery("Start the work."))),
        None,
        initial_context,
        &["run-1"],
        None,
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.outcome, json!({ "cancelled": true, "kind": "park" }));
    assert_eq!(run.cancelled_descendants, 1);
    // The turn's abort races the step's own settlement: whichever the step reported (`cancelled`
    // or `done`), an aborted, unsettled step with background tasks still finishes as a cancelled
    // park, retaining the background checkpoint's session state under the step's own completed
    // observability context (`run_turn_steps`'s cancelled-or-unsettled-and-aborted branch).
    assert_eq!(
        run.session_state,
        serde_json::to_value(state_with("http:background")).unwrap()
    );
    assert_eq!(
        run.context,
        json!({ "obs.trace": { "actions": { "action-1": {} } }, "state": "completed" })
    );
}

/// eve: "retains task observability when a cancelled step races cancellation".
#[tokio::test]
async fn retains_task_observability_when_a_cancelled_step_races_cancellation() {
    retains_task_observability_when_a_step_races_cancellation("cancelled").await;
}

/// eve: "retains task observability when a done step races cancellation".
#[tokio::test]
async fn retains_task_observability_when_a_done_step_races_cancellation() {
    retains_task_observability_when_a_step_races_cancellation("done").await;
}

#[tokio::test]
async fn a_keyed_retry_does_not_interrupt_generation_but_a_distinct_key_does() {
    let first =
        json!({"kind":"deliver","idempotencyKey":"same","payloads":[{"message":"initial"}]});
    let duplicate = first.clone();
    let script: Script = Arc::new(move |call| {
        let duplicate = duplicate.clone();
        async move {
            call.session.accept(duplicate).await;
            let inbox=call.session.inbox.clone();
            eventually(||inbox.has_pending().unwrap_or(true)).await;
            assert!(!steering_of(&call.input).is_cancelled(), "retry of admitted key interrupted generation");
            call.session.accept(json!({"kind":"deliver","idempotencyKey":"different","payloads":[{"message":"correction"}]})).await;
            eventually(||steering_of(&call.input).is_cancelled()).await;
            step_result(&call.input,json!({"action":"done"}))
        }.boxed()
    });
    let run = run_turn(script, Some(deliver_payload(first))).await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 1);
}

#[tokio::test]
async fn another_person_cannot_interrupt_or_join_the_owners_turn() {
    let identity = |name: &str| json!({ "attributes": {}, "authenticator": "test", "principalId": name, "principalType": "user" });
    let alice = identity("alice");
    let bob = identity("bob");
    let owner = alice.clone();
    let script: Script = Arc::new(move |call| {
        let (alice, bob) = (alice.clone(), bob.clone());
        async move {
            if call.index == 0 {
                let mut foreign = delivery("Bob later");
                foreign["auth"] = bob;
                call.session.accept(foreign).await;
                let inbox = call.session.inbox.clone();
                eventually(|| inbox.has_pending().unwrap_or(true)).await;
                assert!(
                    !steering_of(&call.input).is_cancelled(),
                    "foreign text interrupted the owner"
                );
                let mut own = delivery("Alice correction");
                own["auth"] = alice;
                call.session.accept(own).await;
                eventually(|| steering_of(&call.input).is_cancelled()).await;
                step_result(&call.input, json!({ "action": "steered" }))
            } else {
                assert_eq!(delivered_messages(&call.input), json!(["Alice correction"]));
                step_result(
                    &call.input,
                    json!({ "action": "done", "output": "Alice done" }),
                )
            }
        }
        .boxed()
    });
    let mut context = JsonObject::new();
    context.insert("eve.auth".into(), owner.clone());
    let mut initial = delivery("Alice initial");
    initial["auth"] = owner;
    let run = run_turn_full(
        script,
        Some(deliver_payload(initial)),
        None,
        context,
        &[],
        None,
    )
    .await;
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 2, "owner error: {:?}", run.error);
    assert_eq!(run.next["delivery"]["payloads"][0]["message"], "Bob later");
}

#[tokio::test]
async fn committed_turn_body_is_not_replayed_when_its_receipt_ack_is_lost() {
    let faulted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = faulted.clone();
    let run = run_turn(
        Arc::new(move |call| {
            let faulted = faulted.clone();
            async move {
                assert_eq!(call.index, 0, "completed body must not run again");
                call.session.store.observe_stream_writes_with_after_fault(
                    "lost receipt ACK request-private",
                    move |write| {
                        write.token.as_deref().is_some_and(|name| {
                            name.starts_with("eve.internal.turn-step-completion.v1.")
                        }) && write.payload.as_ref().is_some_and(|chunks| {
                            chunks.as_array().is_some_and(|chunks| !chunks.is_empty())
                        }) && !faulted.swap(true, Ordering::SeqCst)
                    },
                );
                step_result(
                    &call.input,
                    json!({"action":"done","output":"retained body"}),
                )
            }
            .boxed()
        }),
        None,
    )
    .await;
    assert!(
        observed.load(Ordering::SeqCst),
        "fault must reach a real native append"
    );
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 1);
    assert_eq!(run.error, None);
    assert_eq!(run.outcome["output"], "retained body");
    assert_eq!(run.diagnostics.len(), 0);
    assert!(
        !serde_json::to_string(&run.diagnostics)
            .unwrap()
            .contains("request-private")
    );
}

async fn retained_body_survives_native_completion_fault(after_commit: bool) {
    let faulted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = faulted.clone();
    let run = run_turn(
        Arc::new(move |call| {
            let faulted = faulted.clone();
            async move {
                assert_eq!(
                    call.index, 0,
                    "journal recovery must not repeat completed effects"
                );
                let predicate = move |event: &support::observed_store::Observed| {
                    event.kind == "step_completed" && !faulted.swap(true, Ordering::SeqCst)
                };
                if after_commit {
                    call.session
                        .store
                        .fail_after_when("native completion ACK lost", predicate);
                } else {
                    call.session
                        .store
                        .fail_when("native completion append interrupted", predicate);
                }
                step_result(
                    &call.input,
                    json!({"action":"done","output":"completed effect"}),
                )
            }
            .boxed()
        }),
        None,
    )
    .await;
    assert!(observed.load(Ordering::SeqCst));
    assert!(run.failures.is_empty(), "{:?}", run.failures);
    assert_eq!(run.calls, 1);
    assert_eq!(run.error, None);
    assert_eq!(run.outcome["output"], "completed effect");
    assert_eq!(
        run.turn_step_attempts,
        if after_commit { vec![1] } else { vec![1, 2] }
    );
}

#[tokio::test]
async fn completed_body_survives_native_completion_append_interruption() {
    retained_body_survives_native_completion_fault(false).await;
}

#[tokio::test]
async fn completed_body_survives_native_completion_ack_loss() {
    retained_body_survives_native_completion_fault(true).await;
}

#[tokio::test]
async fn an_unconfirmed_completed_body_receipt_never_authorizes_effect_replay() {
    let faulted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = faulted.clone();
    let run = run_turn(
        Arc::new(move |call| {
            let faulted = faulted.clone();
            async move {
                assert_eq!(call.index, 0);
                call.session.store.observe_stream_writes_with_fault(
                    "private storage failure",
                    move |write| {
                        let matches = write.token.as_deref().is_some_and(|name| {
                            name.starts_with("eve.internal.turn-step-completion.v1.")
                        }) && write
                            .payload
                            .as_ref()
                            .and_then(JsonValue::as_array)
                            .is_some_and(|chunks| !chunks.is_empty());
                        if matches {
                            faulted.store(true, Ordering::SeqCst);
                        }
                        matches
                    },
                );
                step_result(
                    &call.input,
                    json!({"action":"done","output":"effect completed"}),
                )
            }
            .boxed()
        }),
        None,
    )
    .await;
    assert!(observed.load(Ordering::SeqCst));
    assert_eq!(run.calls, 1);
    assert_eq!(run.diagnostics.len(), 1);
    assert!(
        matches!(&run.diagnostics[0], adam_workflow::EventData::StepFailed{error,..} if error.name.as_deref()==Some("FatalError") && error.code.is_none())
    );
    let error = run.error.unwrap();
    assert!(error.contains("retained turn-step result"));
    assert!(!error.contains("private storage failure"));
}
