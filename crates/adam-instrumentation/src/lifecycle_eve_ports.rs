//! 1:1 ports of eve's `instrumentation/lifecycle.test.ts`.
//!
//! Events are built from eve's own wire JSON, so every case reads like its eve counterpart. eve's
//! `Object.isFrozen` checks become ownership: each handler receives its own owned
//! [`InstrumentationEvent`], so a mutation in one handler can never reach another handler or the
//! caller's value. A throwing JS handler is a panicking Rust handler.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::container::{ContextContainer, SharedContext, scoped, share};
use adam_context::serialize::{deserialize_context, serialize_context};
use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use crate::lifecycle::*;
use crate::state::{
    InstrumentationActionCorrelation, InstrumentationStateOwner,
    find_instrumentation_action_scope_for_call, instrumentation_state_slot,
    remember_instrumentation_action_scope, remember_instrumentation_background_task,
    take_instrumentation_action_scope_for_task,
};
use crate::trace_policy::{TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision};

use InstrumentationEventKind as K;

fn trace_context(agent_name: &str, audience: ChannelAudience) -> TraceCaptureContext {
    TraceCaptureContext {
        agent_name: agent_name.to_string(),
        audience,
        environment: ConversationEnvironment::Production,
        ..Default::default()
    }
}

fn unbound(
    input: impl Into<InstrumentationHooksInput>,
    handler_timeout_ms: Option<u64>,
) -> InstrumentationHooks {
    create_instrumentation_hooks(
        input.into(),
        CreateInstrumentationHooksOptions { handler_timeout_ms },
    )
}

/// eve's local `createInstrumentationHooks`: bound to the default `test-agent` trace.
fn hooks(
    input: impl Into<InstrumentationHooksInput>,
    handler_timeout_ms: Option<u64>,
) -> InstrumentationHooks {
    unbound(input, handler_timeout_ms)
        .for_trace(
            trace_context("test-agent", ChannelAudience::Unknown),
            Default::default(),
        )
        .expect("root hooks bind")
}

fn bound(
    input: impl Into<InstrumentationHooksInput>,
    audience: ChannelAudience,
) -> InstrumentationHooks {
    unbound(input, None)
        .for_trace(trace_context("weather", audience), Default::default())
        .expect("root hooks bind")
}

fn provider(
    name: &str,
    events: Vec<(K, InstrumentationEventHandler)>,
) -> InstrumentationProviderDefinition {
    InstrumentationProviderDefinition {
        name: name.to_string(),
        events: events.into_iter().collect::<HashMap<_, _>>(),
        ..Default::default()
    }
}

fn with_policy(
    mut definition: InstrumentationProviderDefinition,
    policy: TraceCapturePolicy,
) -> InstrumentationProviderDefinition {
    definition.trace_policy = Some(policy);
    definition
}

fn emit(record_inputs: bool, record_outputs: bool) -> TraceCapturePolicy {
    Arc::new(move |_| {
        Ok(TracePolicyDecision::Emit {
            record_inputs,
            record_outputs,
        })
    })
}

fn sync(
    f: impl Fn(InstrumentationEvent, InstrumentationHandlerContext) + Send + Sync + 'static,
) -> InstrumentationEventHandler {
    Arc::new(move |event, ctx| {
        f(event, ctx);
        Box::pin(async {})
    })
}

fn hang() -> InstrumentationEventHandler {
    Arc::new(|_, _| Box::pin(std::future::pending()))
}

fn set_state(value: Value) -> InstrumentationEventHandler {
    sync(move |_, ctx| ctx.state.set(Some(value.clone())))
}

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

fn recorder() -> (Recorded, InstrumentationEventHandler) {
    let recorded: Recorded = Arc::default();
    let sink = recorded.clone();
    (recorded, sync(move |event, _| sink.lock().push(event)))
}

fn counter() -> (Arc<AtomicUsize>, InstrumentationEventHandler) {
    let count = Arc::new(AtomicUsize::new(0));
    let sink = count.clone();
    (
        count,
        sync(move |_, _| {
            sink.fetch_add(1, Ordering::SeqCst);
        }),
    )
}

fn order_push(order: &Arc<Mutex<Vec<String>>>, entry: &str) -> InstrumentationEventHandler {
    let order = order.clone();
    let entry = entry.to_string();
    sync(move |_, _| order.lock().push(entry.clone()))
}

/// A handler that records `name:start`, waits for `gate`, then records `name:end`.
fn gated(
    order: &Arc<Mutex<Vec<String>>>,
    name: &str,
    gate: &Arc<Notify>,
) -> InstrumentationEventHandler {
    let order = order.clone();
    let name = name.to_string();
    let gate = gate.clone();
    Arc::new(move |_, _| {
        let order = order.clone();
        let name = name.clone();
        let gate = gate.clone();
        order.lock().push(format!("{name}:start"));
        Box::pin(async move {
            gate.notified().await;
            order.lock().push(format!("{name}:end"));
        })
    })
}

fn event(value: Value) -> InstrumentationEvent {
    serde_json::from_value(value).expect("eve wire event deserializes")
}

fn wire(event: &InstrumentationEvent) -> Value {
    serde_json::to_value(event).expect("event serializes")
}

fn scope_json() -> Value {
    json!({
        "attemptId": "session-1:turn-1:0:0",
        "attemptIndex": 0,
        "sessionId": "session-1",
        "stepIndex": 0,
        "turnId": "turn-1",
    })
}

fn scope() -> InstrumentationAttemptScope {
    serde_json::from_value(scope_json()).expect("scope deserializes")
}

fn turn_started() -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": turn_idempotency_key("session-1", "turn-1"),
        "rootSessionId": "session-1",
        "sequence": 0,
        "sessionId": "session-1",
        "turnId": "turn-1",
        "type": "turn.started",
    }))
}

fn turn_completed() -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": turn_idempotency_key("session-1", "turn-1"),
        "sessionId": "session-1",
        "turnId": "turn-1",
        "type": "turn.completed",
    }))
}

fn turn_cancelled() -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": turn_idempotency_key("session-1", "turn-1"),
        "sessionId": "session-1",
        "turnId": "turn-1",
        "type": "turn.cancelled",
    }))
}

fn attempt_completed() -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": attempt_idempotency_key(&scope()),
        "scope": scope_json(),
        "type": "step.attempt.completed",
    }))
}

fn model_started(key: &str) -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": key,
        "input": { "messages": [] },
        "model": { "modelId": "model", "provider": "test" },
        "scope": scope_json(),
        "type": "model.call.started",
    }))
}

fn action_started(key: &str) -> InstrumentationEvent {
    event(json!({
        "callId": "call-1",
        "idempotencyKey": key,
        "input": {},
        "kind": "tool-call",
        "name": "tool",
        "scope": scope_json(),
        "type": "action.started",
    }))
}

fn input_requested(key: &str) -> InstrumentationEvent {
    event(json!({
        "action": { "callId": "call-1", "name": "weather" },
        "idempotencyKey": key,
        "kind": "tool-approval",
        "request": { "prompt": "Approve weather?" },
        "requestId": "request-1",
        "scope": scope_json(),
        "type": "input.requested",
    }))
}

fn input_resolved(key: &str) -> InstrumentationEvent {
    event(json!({
        "idempotencyKey": key,
        "kind": "tool-approval",
        "outcome": "approved",
        "requestId": "request-1",
        "response": { "optionId": "approve" },
        "scope": scope_json(),
        "type": "input.resolved",
    }))
}

fn state_of(provider: &str, key: &str) -> Option<Value> {
    instrumentation_state_slot(provider, key, InstrumentationStateOwner::default()).get()
}

fn fresh() -> SharedContext {
    share(ContextContainer::new())
}

async fn restore(context: &SharedContext) -> SharedContext {
    let data = serialize_context(&context.lock()).expect("context serializes");
    share(
        deserialize_context(data)
            .await
            .expect("context deserializes"),
    )
}

// ------------------------------------------------------------------------------------------
// instrumentation idempotency keys
// ------------------------------------------------------------------------------------------

#[test]
fn separates_classes_that_share_an_identifier() {
    assert_ne!(
        session_idempotency_key("shared"),
        turn_idempotency_key("shared", "shared")
    );
}

#[test]
fn separates_identical_turn_ids_in_different_sessions() {
    assert_ne!(
        turn_idempotency_key("session-1", "turn_0"),
        turn_idempotency_key("session-2", "turn_0")
    );
}

#[test]
fn scopes_input_requests_to_their_originating_turn() {
    assert_eq!(
        input_idempotency_key("session-1", "turn-1", "request-1"),
        "input:session-1:turn-1:request-1"
    );
    assert_ne!(
        input_idempotency_key("session-1", "turn-1", "request-1"),
        input_idempotency_key("session-1", "turn-2", "request-1")
    );
}

#[test]
fn derives_model_identity_without_an_ai_sdk_call_id() {
    assert_eq!(
        model_call_idempotency_key(&scope(), 2),
        "model:session-1:turn-1:0:0:2"
    );
}

#[test]
fn separates_model_attempts_and_sdk_tool_calls() {
    let retry = InstrumentationAttemptScope {
        attempt_id: "session-1:turn-1:0:1".into(),
        attempt_index: 1,
        ..scope()
    };
    assert_ne!(
        attempt_idempotency_key(&scope()),
        attempt_idempotency_key(&retry)
    );
    assert_ne!(
        model_call_idempotency_key(&scope(), 0),
        tool_call_idempotency_key(&scope(), "call-1", 0)
    );
}

// ------------------------------------------------------------------------------------------
// provider state lifecycle
// ------------------------------------------------------------------------------------------

#[tokio::test]
async fn carries_a_value_from_a_start_to_its_terminal_and_releases_it() {
    let observed: Arc<Mutex<Option<Value>>> = Arc::default();
    let sink = observed.clone();
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![
                (
                    K::TurnCompleted,
                    sync(move |_, ctx| *sink.lock() = ctx.state.get()),
                ),
                (K::TurnStarted, set_state(json!({ "rowId": "row-1" }))),
            ],
        )],
        None,
    );
    let key = turn_idempotency_key("session-1", "turn-1");
    scoped(fresh(), async {
        hooks.publish(turn_started()).await;
        hooks.publish(turn_completed()).await;
        assert_eq!(state_of("sink", &key), None);
    })
    .await;
    assert_eq!(*observed.lock(), Some(json!({ "rowId": "row-1" })));
}

#[tokio::test]
async fn releases_state_when_no_terminal_handler_exists() {
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![(K::TurnStarted, set_state(json!("open")))],
        )],
        None,
    );
    scoped(fresh(), async {
        hooks.publish(turn_started()).await;
        hooks.publish(turn_completed()).await;
        assert_eq!(
            state_of("sink", &turn_idempotency_key("session-1", "turn-1")),
            None
        );
    })
    .await;
}

#[tokio::test]
async fn releases_terminal_state_after_its_provider_is_removed() {
    let starts = hooks(
        vec![provider(
            "removed",
            vec![(K::TurnStarted, set_state(json!("open")))],
        )],
        None,
    );
    let terminals = hooks(Vec::new(), None);
    scoped(fresh(), async {
        starts.publish(turn_started()).await;
        terminals.publish(turn_completed()).await;
        assert_eq!(
            state_of("removed", &turn_idempotency_key("session-1", "turn-1")),
            None
        );
    })
    .await;
}

#[tokio::test]
async fn keeps_input_state_past_its_attempt_and_restores_it_for_resolution() {
    let key = input_idempotency_key("session-1", "turn-1", "request-1");
    let context = fresh();
    let starts = hooks(
        vec![provider(
            "sink",
            vec![(K::InputRequested, set_state(json!({ "rowId": "input-1" })))],
        )],
        None,
    );
    scoped(context.clone(), async {
        starts.publish(input_requested(&key)).await;
        starts.publish(attempt_completed()).await;
    })
    .await;

    let observed: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
    let sink = observed.clone();
    let restored = restore(&context).await;
    let terminals = hooks(
        vec![provider(
            "sink",
            vec![(
                K::InputResolved,
                sync(move |_, ctx| sink.lock().push(ctx.state.get())),
            )],
        )],
        None,
    );
    scoped(restored, async {
        terminals.publish(input_resolved(&key)).await;
        assert_eq!(state_of("sink", &key), None);
    })
    .await;
    assert_eq!(*observed.lock(), vec![Some(json!({ "rowId": "input-1" }))]);
}

#[tokio::test]
async fn releases_unterminated_model_state_when_its_attempt_ends() {
    let model_key = model_call_idempotency_key(&scope(), 0);
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![(K::ModelCallStarted, set_state(json!("open")))],
        )],
        None,
    );
    scoped(fresh(), async {
        hooks.publish(model_started(&model_key)).await;
        hooks.publish(attempt_completed()).await;
        assert_eq!(state_of("sink", &model_key), None);
    })
    .await;
}

#[tokio::test]
async fn releases_attempt_owned_state_after_its_provider_is_removed() {
    let model_key = model_call_idempotency_key(&scope(), 0);
    let starts = hooks(
        vec![provider(
            "removed",
            vec![(K::ModelCallStarted, set_state(json!("open")))],
        )],
        None,
    );
    let terminals = hooks(Vec::new(), None);
    scoped(fresh(), async {
        starts.publish(model_started(&model_key)).await;
        terminals.publish(attempt_completed()).await;
        assert_eq!(state_of("removed", &model_key), None);
    })
    .await;
}

#[tokio::test]
async fn keeps_action_state_past_the_originating_attempt() {
    let action_key = action_idempotency_key("session-1", "turn-1", "call-1");
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![(K::ActionStarted, set_state(json!("open")))],
        )],
        None,
    );
    scoped(fresh(), async {
        hooks.publish(action_started(&action_key)).await;
        hooks.publish(attempt_completed()).await;
        assert_eq!(state_of("sink", &action_key), Some(json!("open")));
    })
    .await;
}

#[tokio::test]
async fn terminalizes_and_releases_pending_actions_when_a_turn_is_cancelled() {
    let action_key = action_idempotency_key("session-1", "turn-1", "call-1");
    let (failed, on_failed) = recorder();
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![
                (K::ActionFailed, on_failed),
                (K::ActionStarted, set_state(json!("open"))),
            ],
        )],
        None,
    );
    scoped(fresh(), async {
        remember_instrumentation_action_scope(&action_key, scope());
        hooks.publish(action_started(&action_key)).await;
        hooks.publish(turn_cancelled()).await;
        assert_eq!(state_of("sink", &action_key), None);
        assert!(find_instrumentation_action_scope_for_call("session-1", "call-1").is_none());
    })
    .await;
    let failed = failed.lock();
    assert_eq!(failed.len(), 1);
    let failure = wire(&failed[0]);
    assert_eq!(failure["errorCode"], "ACTION_CANCELLED");
    assert_eq!(failure["outcome"], "cancelled");
    assert_eq!(failure["type"], "action.failed");
}

#[tokio::test]
async fn keeps_an_admitted_background_action_open_when_its_initiating_turn_is_cancelled() {
    let action_key = action_idempotency_key("session-1", "turn-1", "call-1");
    let (completed, on_completed) = counter();
    let (failed, on_failed) = counter();
    let hooks = hooks(
        vec![provider(
            "sink",
            vec![
                (K::ActionCompleted, on_completed),
                (K::ActionFailed, on_failed),
                (K::ActionStarted, set_state(json!("open"))),
            ],
        )],
        None,
    );
    scoped(fresh(), async {
        remember_instrumentation_action_scope(&action_key, scope());
        hooks.publish(action_started(&action_key)).await;
        remember_instrumentation_background_task(
            "task-1",
            InstrumentationActionCorrelation {
                idempotency_key: action_key.clone(),
                scope: scope(),
            },
        );
        hooks.publish(turn_cancelled()).await;

        assert_eq!(failed.load(Ordering::SeqCst), 0);
        assert_eq!(state_of("sink", &action_key), Some(json!("open")));
        let correlation =
            take_instrumentation_action_scope_for_task("task-1").expect("task correlation");
        assert_eq!(correlation.idempotency_key, action_key);
        assert_eq!(correlation.scope, scope());
        hooks
            .publish(event(json!({
                "idempotencyKey": correlation.idempotency_key,
                "outcome": "completed",
                "output": { "output": "done", "type": "result" },
                "scope": correlation.scope,
                "type": "action.completed",
            })))
            .await;
        assert_eq!(state_of("sink", &action_key), None);
    })
    .await;
    assert_eq!(completed.load(Ordering::SeqCst), 1);
}

// ------------------------------------------------------------------------------------------
// provider handler deadlines
// ------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn lets_providers_behind_a_hanging_handler_run() {
    let (after, on_after) = counter();
    let hooks = hooks(
        vec![
            provider("hangs", vec![(K::TurnStarted, hang())]),
            provider("after", vec![(K::TurnStarted, on_after)]),
        ],
        Some(1),
    );
    scoped(fresh(), hooks.publish(turn_started())).await;
    assert_eq!(after.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn persists_abandonment_across_workers_and_skips_the_terminal() {
    let (terminal, on_terminal) = counter();
    let context = fresh();
    let starts = hooks(
        vec![provider("sink", vec![(K::TurnStarted, hang())])],
        Some(1),
    );
    scoped(context.clone(), starts.publish(turn_started())).await;

    let restored = restore(&context).await;
    let terminals = hooks(
        vec![provider("sink", vec![(K::TurnCompleted, on_terminal)])],
        Some(1),
    );
    scoped(restored, terminals.publish(turn_completed())).await;
    assert_eq!(terminal.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn abandons_a_timed_out_input_request_across_workers() {
    let key = input_idempotency_key("session-1", "turn-1", "request-1");
    let context = fresh();
    let starts = hooks(
        vec![provider("sink", vec![(K::InputRequested, hang())])],
        Some(1),
    );
    scoped(context.clone(), starts.publish(input_requested(&key))).await;

    let (terminal, on_terminal) = counter();
    let restored = restore(&context).await;
    let terminals = hooks(
        vec![provider("sink", vec![(K::InputResolved, on_terminal)])],
        None,
    );
    scoped(restored, terminals.publish(input_resolved(&key))).await;
    assert_eq!(terminal.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn ignores_a_timed_out_handlers_late_state_write() {
    let resume = Arc::new(Notify::new());
    let gate = resume.clone();
    let slow: InstrumentationEventHandler = Arc::new(move |_, ctx| {
        let gate = gate.clone();
        Box::pin(async move {
            gate.notified().await;
            ctx.state.set(Some(json!("late")));
        })
    });
    let hooks = hooks(
        vec![provider("slow", vec![(K::TurnStarted, slow)])],
        Some(1),
    );
    scoped(fresh(), async {
        hooks.publish(turn_started()).await;
        hooks.publish(turn_completed()).await;
        resume.notify_one();
        tokio::task::yield_now().await;
        assert_eq!(
            state_of("slow", &turn_idempotency_key("session-1", "turn-1")),
            None
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn does_not_abandon_an_operation_for_a_point_event_timeout() {
    let (terminal, on_terminal) = counter();
    let hooks = hooks(
        vec![provider(
            "slow-metadata",
            vec![
                (K::StepAttemptCompleted, on_terminal),
                (K::StepAttemptMetadata, hang()),
            ],
        )],
        Some(1),
    );
    scoped(fresh(), async {
        hooks
            .publish(event(json!({
                "idempotencyKey": attempt_idempotency_key(&scope()),
                "providerMetadata": {},
                "scope": scope_json(),
                "type": "step.attempt.metadata",
            })))
            .await;
        hooks.publish(attempt_completed()).await;
    })
    .await;
    // eve also asserts the `instrumentation provider timed out` warning; adam emits it through
    // `tracing::warn!` with the same `boundary`/`provider` fields.
    assert_eq!(terminal.load(Ordering::SeqCst), 1);
}

// ------------------------------------------------------------------------------------------
// provider dispatch groups
// ------------------------------------------------------------------------------------------

#[tokio::test]
async fn starts_every_parallel_handler_before_either_is_released() {
    let first = Arc::new(Notify::new());
    let second = Arc::new(Notify::new());
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider(
                    "first",
                    vec![(K::TurnStarted, gated(&order, "first", &first))],
                ),
                provider(
                    "second",
                    vec![(K::TurnStarted, gated(&order, "second", &second))],
                ),
            ],
            ..Default::default()
        },
        None,
    );
    scoped(fresh(), async {
        let mut publication = hooks.publish(turn_started());
        assert!(futures::poll!(&mut publication).is_pending());
        assert_eq!(*order.lock(), vec!["first:start", "second:start"]);
        first.notify_one();
        second.notify_one();
        publication.await;
    })
    .await;
}

#[tokio::test]
async fn publishes_one_immutable_snapshot_to_every_dispatch_phase() {
    let observed: Arc<Mutex<Vec<String>>> = Arc::default();
    let model_key = model_call_idempotency_key(&scope(), 0);
    let original = event(json!({
        "idempotencyKey": model_key,
        "input": { "messages": [{ "content": "private", "role": "user" }] },
        "model": { "modelId": "model", "provider": "test" },
        "scope": scope_json(),
        "type": "model.call.started",
    }));
    // The mutator owns its copy: rewriting it cannot reach the other phases or the caller.
    let mutator = sync(|mut snapshot, _| {
        if let InstrumentationEvent::ModelCallStarted(e) = &mut snapshot {
            e.idempotency_key = "corrupted".into();
            e.scope.turn_id = "corrupted".into();
        }
    });
    let sink = observed.clone();
    let observer = sync(move |snapshot, _| {
        let InstrumentationEvent::ModelCallStarted(e) = snapshot else {
            panic!("model.call.started");
        };
        sink.lock().extend([
            e.idempotency_key,
            e.scope.turn_id,
            "model.call.started".to_string(),
        ]);
    });
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider("mutator", vec![(K::ModelCallStarted, mutator)]),
                provider("observer", vec![(K::ModelCallStarted, observer.clone())]),
            ],
            serial_after: vec![provider(
                "cleanup",
                vec![(K::ModelCallStarted, observer.clone())],
            )],
            serial_before: vec![provider("framework", vec![(K::ModelCallStarted, observer)])],
        },
        None,
    );
    scoped(fresh(), hooks.publish(original.clone())).await;

    let expected: Vec<String> = (0..3)
        .flat_map(|_| {
            [
                model_key.clone(),
                "turn-1".to_string(),
                "model.call.started".to_string(),
            ]
        })
        .collect();
    assert_eq!(*observed.lock(), expected);
    assert_eq!(original.idempotency_key(), model_key);
}

#[tokio::test]
async fn reuses_the_frozen_scope_snapshot_across_publications() {
    // eve checks reference identity of one frozen scope; in Rust each publication hands out an
    // owned scope, so the port checks the observable half: both publications carry the same
    // scope value, detached from the caller's.
    let (observed, on_event) = recorder();
    let hooks = hooks(
        vec![provider(
            "observer",
            vec![
                (K::ModelCallCompleted, on_event.clone()),
                (K::ModelCallStarted, on_event),
            ],
        )],
        None,
    );
    let key = model_call_idempotency_key(&scope(), 0);
    scoped(fresh(), async {
        hooks.publish(model_started(&key)).await;
        hooks
            .publish(event(json!({
                "content": [],
                "finishReason": "stop",
                "idempotencyKey": key,
                "scope": scope_json(),
                "type": "model.call.completed",
                "usage": {},
            })))
            .await;
    })
    .await;
    let observed = observed.lock();
    assert_eq!(observed.len(), 2);
    assert_eq!(wire(&observed[0])["scope"], wire(&observed[1])["scope"]);
    assert_eq!(wire(&observed[0])["scope"], scope_json());
}

#[tokio::test(start_paused = true)]
async fn uses_one_timeout_window_for_concurrent_handlers() {
    let (fast, on_fast) = counter();
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider("hangs-one", vec![(K::TurnStarted, hang())]),
                provider("fast", vec![(K::TurnStarted, on_fast)]),
                provider("hangs-two", vec![(K::TurnStarted, hang())]),
            ],
            ..Default::default()
        },
        Some(10),
    );
    scoped(fresh(), async {
        let started = tokio::time::Instant::now();
        let mut publication = hooks.publish(turn_started());
        assert!(futures::poll!(&mut publication).is_pending());
        assert_eq!(fast.load(Ordering::SeqCst), 1);
        tokio::time::advance(std::time::Duration::from_millis(9)).await;
        assert!(futures::poll!(&mut publication).is_pending());
        publication.await;
        assert_eq!(started.elapsed(), std::time::Duration::from_millis(10));
    })
    .await;
}

#[tokio::test]
async fn continues_parallel_delivery_when_another_handler_throws() {
    let (received, on_received) = counter();
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider(
                    "throws",
                    vec![(
                        K::TurnStarted,
                        sync(|_, _| panic!("expected provider failure")),
                    )],
                ),
                provider("receives", vec![(K::TurnStarted, on_received)]),
            ],
            ..Default::default()
        },
        None,
    );
    scoped(fresh(), hooks.publish(turn_started())).await;
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn runs_serial_phases_around_the_parallel_publication() {
    let before = Arc::new(Notify::new());
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let parallel_order = order.clone();
    let parallel: InstrumentationEventHandler = Arc::new(move |_, _| {
        parallel_order.lock().push("parallel".into());
        Box::pin(std::future::pending())
    });
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![provider("parallel", vec![(K::TurnStarted, parallel)])],
            serial_after: vec![provider(
                "after",
                vec![(K::TurnStarted, order_push(&order, "after"))],
            )],
            serial_before: vec![provider(
                "before",
                vec![(K::TurnStarted, gated(&order, "before", &before))],
            )],
        },
        Some(10),
    );
    scoped(fresh(), async {
        let mut publication = hooks.publish(turn_started());
        assert!(futures::poll!(&mut publication).is_pending());
        assert_eq!(*order.lock(), vec!["before:start"]);
        before.notify_one();
        assert!(futures::poll!(&mut publication).is_pending());
        assert_eq!(
            *order.lock(),
            vec!["before:start", "before:end", "parallel"]
        );
        publication.await;
    })
    .await;
    assert_eq!(
        *order.lock(),
        vec!["before:start", "before:end", "parallel", "after"]
    );
}

#[tokio::test]
async fn keeps_durable_state_isolated_between_parallel_providers() {
    let observed: Arc<Mutex<HashMap<String, Option<Value>>>> = Arc::default();
    let isolated = |name: &'static str, value: &'static str| {
        let sink = observed.clone();
        provider(
            name,
            vec![
                (
                    K::TurnCompleted,
                    sync(move |_, ctx| {
                        sink.lock().insert(name.to_string(), ctx.state.get());
                    }),
                ),
                (K::TurnStarted, set_state(json!(value))),
            ],
        )
    };
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![isolated("first", "one"), isolated("second", "two")],
            ..Default::default()
        },
        None,
    );
    scoped(fresh(), async {
        hooks.publish(turn_started()).await;
        hooks.publish(turn_completed()).await;
    })
    .await;
    let observed = observed.lock();
    assert_eq!(observed.get("first"), Some(&Some(json!("one"))));
    assert_eq!(observed.get("second"), Some(&Some(json!("two"))));
}

#[tokio::test(start_paused = true)]
async fn suppresses_only_a_timed_out_provider_terminal_and_revokes_its_late_write() {
    let continuation = Arc::new(Notify::new());
    let gate = continuation.clone();
    let late: InstrumentationEventHandler = Arc::new(move |_, ctx| {
        let gate = gate.clone();
        Box::pin(async move {
            gate.notified().await;
            ctx.state.set(Some(json!("late")));
        })
    });
    let (unaffected, on_unaffected) = counter();
    let (timed_out, on_timed_out) = counter();
    let hooks = hooks(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider(
                    "times-out",
                    vec![(K::TurnCompleted, on_timed_out), (K::TurnStarted, late)],
                ),
                provider("unaffected", vec![(K::TurnCompleted, on_unaffected)]),
            ],
            ..Default::default()
        },
        Some(10),
    );
    scoped(fresh(), async {
        hooks.publish(turn_started()).await;
        hooks.publish(turn_completed()).await;
        continuation.notify_one();
        tokio::task::yield_now().await;
        assert_eq!(
            state_of("times-out", &turn_idempotency_key("session-1", "turn-1")),
            None
        );
    })
    .await;
    assert_eq!(timed_out.load(Ordering::SeqCst), 0);
    assert_eq!(unaffected.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn keeps_array_input_sequential() {
    let first = Arc::new(Notify::new());
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let hooks = hooks(
        vec![
            provider(
                "first",
                vec![(K::TurnStarted, gated(&order, "first", &first))],
            ),
            provider(
                "second",
                vec![(K::TurnStarted, order_push(&order, "second"))],
            ),
        ],
        None,
    );
    scoped(fresh(), async {
        let mut publication = hooks.publish(turn_started());
        assert!(futures::poll!(&mut publication).is_pending());
        assert_eq!(*order.lock(), vec!["first:start"]);
        first.notify_one();
        publication.await;
    })
    .await;
    assert_eq!(*order.lock(), vec!["first:start", "first:end", "second"]);
}

// ------------------------------------------------------------------------------------------
// trace policies
// ------------------------------------------------------------------------------------------

#[test]
fn defaults_provider_content_to_the_audience_aware_policy() {
    let root = unbound(vec![provider("provider", Vec::new())], None);
    let public = root
        .for_trace(
            trace_context("weather", ChannelAudience::Public),
            Default::default(),
        )
        .expect("binds");
    let private = root
        .for_trace(
            trace_context("weather", ChannelAudience::Private),
            Default::default(),
        )
        .expect("binds");
    assert!(public.captures_content);
    assert!(!private.captures_content);
}

#[test]
fn passes_trace_context_to_each_provider_policy() {
    let seen: Arc<Mutex<Vec<TraceCaptureContext>>> = Arc::default();
    let sink = seen.clone();
    let policy: TraceCapturePolicy = Arc::new(move |trace| {
        sink.lock().push(trace.clone());
        Ok(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: false,
        })
    });
    let root = unbound(
        vec![with_policy(provider("provider", Vec::new()), policy)],
        None,
    );
    let trace = trace_context("weather", ChannelAudience::Private);
    assert!(
        root.for_trace(trace.clone(), Default::default())
            .expect("binds")
            .captures_content
    );
    assert_eq!(*seen.lock(), vec![trace]);
}

#[tokio::test]
async fn does_not_dispatch_providers_before_trace_binding() {
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let calls = policy_calls.clone();
    let policy: TraceCapturePolicy = Arc::new(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(TracePolicyDecision::AudienceAware)
    });
    let (policy_observed, on_policy) = counter();
    let (default_observed, on_default) = counter();
    let hooks = unbound(
        vec![
            with_policy(
                provider("policy", vec![(K::TurnStarted, on_policy)]),
                policy,
            ),
            provider("default", vec![(K::TurnStarted, on_default)]),
        ],
        None,
    );
    hooks.publish(turn_started()).await;
    assert_eq!(policy_calls.load(Ordering::SeqCst), 0);
    assert_eq!(policy_observed.load(Ordering::SeqCst), 0);
    assert_eq!(default_observed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lets_an_explicit_provider_policy_authorize_private_content() {
    let (observed, on_event) = recorder();
    let hooks = bound(
        vec![with_policy(
            provider("private-audit", vec![(K::ActionStarted, on_event)]),
            emit(true, false),
        )],
        ChannelAudience::Private,
    );
    hooks
        .publish(event(json!({
            "callId": "call-1",
            "idempotencyKey": action_idempotency_key("session-1", "turn-1", "call-1"),
            "input": { "secret": "private" },
            "kind": "tool-call",
            "name": "weather",
            "scope": scope_json(),
            "type": "action.started",
        })))
        .await;
    assert_eq!(
        wire(&observed.lock()[0])["input"],
        json!({ "secret": "private" })
    );
}

#[tokio::test]
async fn projects_input_and_output_content_independently_per_provider() {
    let (inputs, on_inputs) = recorder();
    let (outputs, on_outputs) = recorder();
    let hooks = bound(
        vec![
            with_policy(
                provider(
                    "inputs",
                    vec![
                        (K::ModelCallCompleted, on_inputs.clone()),
                        (K::ModelCallStarted, on_inputs),
                    ],
                ),
                emit(true, false),
            ),
            with_policy(
                provider(
                    "outputs",
                    vec![
                        (K::ModelCallCompleted, on_outputs.clone()),
                        (K::ModelCallStarted, on_outputs),
                    ],
                ),
                emit(false, true),
            ),
        ],
        ChannelAudience::Public,
    );
    hooks
        .publish(event(json!({
            "idempotencyKey": "model-1",
            "input": { "instructions": "private prompt", "messages": [] },
            "model": { "modelId": "test", "provider": "test" },
            "scope": scope_json(),
            "type": "model.call.started",
        })))
        .await;
    hooks
        .publish(event(json!({
            "content": [{ "text": "private answer", "type": "text" }],
            "finishReason": "stop",
            "idempotencyKey": "model-1",
            "scope": scope_json(),
            "type": "model.call.completed",
            "usage": {},
        })))
        .await;

    let inputs = inputs.lock();
    assert_eq!(
        wire(&inputs[0])["input"]["instructions"],
        json!("private prompt")
    );
    assert!(wire(&inputs[1]).get("content").is_none_or(Value::is_null));
    let outputs = outputs.lock();
    assert!(wire(&outputs[0]).get("input").is_none_or(Value::is_null));
    assert_eq!(
        wire(&outputs[1])["content"],
        json!([{ "text": "private answer", "type": "text" }])
    );
}

#[tokio::test]
async fn does_not_snapshot_denied_error_content() {
    // eve's error is a throwing getter proving the value is never read; a `serde_json::Value`
    // cannot throw, so the port checks the half that is observable: the denied error is absent.
    let (observed, on_event) = recorder();
    let hooks = bound(
        vec![with_policy(
            provider("inputs-only", vec![(K::TurnFailed, on_event)]),
            emit(true, false),
        )],
        ChannelAudience::Public,
    );
    hooks
        .publish(event(json!({
            "error": { "secret": "private" },
            "idempotencyKey": turn_idempotency_key("session-1", "turn-1"),
            "sessionId": "session-1",
            "turnId": "turn-1",
            "type": "turn.failed",
        })))
        .await;
    assert!(
        wire(&observed.lock()[0])
            .get("error")
            .is_none_or(Value::is_null)
    );
}

#[test]
fn reports_content_capture_only_when_an_admitted_provider_requests_it() {
    let public = || trace_context("weather", ChannelAudience::Public);
    assert!(
        !unbound(
            vec![with_policy(
                provider("unbound", Vec::new()),
                emit(true, true)
            )],
            None,
        )
        .captures_content
    );
    assert!(
        !unbound(vec![provider("quiet", Vec::new())], None)
            .for_trace(
                trace_context("weather", ChannelAudience::Private),
                Default::default()
            )
            .expect("binds")
            .captures_content
    );
    assert!(
        !unbound(
            vec![
                with_policy(provider("quiet", Vec::new()), emit(false, false)),
                with_policy(provider("also-quiet", Vec::new()), emit(false, false)),
            ],
            None,
        )
        .for_trace(public(), Default::default())
        .expect("binds")
        .captures_content
    );
    assert!(
        unbound(
            vec![
                provider("quiet", Vec::new()),
                with_policy(provider("loud", Vec::new()), emit(true, true)),
            ],
            None,
        )
        .for_trace(public(), Default::default())
        .expect("binds")
        .captures_content
    );
    assert!(
        unbound(
            InstrumentationDispatchGroups {
                parallel: vec![with_policy(provider("loud", Vec::new()), emit(true, true))],
                ..Default::default()
            },
            None,
        )
        .for_trace(public(), Default::default())
        .expect("binds")
        .captures_content
    );
}

#[tokio::test]
async fn does_not_invoke_a_provider_whose_policy_drops_the_trace() {
    let (observed, on_event) = counter();
    let hooks = bound(
        vec![with_policy(
            provider("dropped", vec![(K::TurnStarted, on_event)]),
            Arc::new(|_| Ok(TracePolicyDecision::Drop)),
        )],
        ChannelAudience::Public,
    );
    hooks.publish(turn_started()).await;
    assert_eq!(observed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn isolates_a_throwing_policy_to_its_provider() {
    let (rejected, on_rejected) = counter();
    let (observed, on_observed) = counter();
    let root = unbound(
        vec![
            with_policy(
                provider("rejected", vec![(K::TurnStarted, on_rejected)]),
                Arc::new(|_| Err("policy failed".to_string())),
            ),
            with_policy(
                provider("observed", vec![(K::TurnStarted, on_observed)]),
                emit(false, false),
            ),
        ],
        None,
    );
    let hooks = root
        .for_trace(
            trace_context("weather", ChannelAudience::Public),
            Default::default(),
        )
        .expect("binds");
    // A second binding re-runs the throwing policy; eve (and adam) warn once per provider.
    root.for_trace(
        trace_context("weather", ChannelAudience::Private),
        Default::default(),
    )
    .expect("binds");
    hooks.publish(turn_started()).await;
    assert_eq!(rejected.load(Ordering::SeqCst), 0);
    assert_eq!(observed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn allows_only_structural_provider_metadata_by_default() {
    let (metadata_only, on_metadata) = recorder();
    let (wants_content, on_content) = recorder();
    let hooks = bound(
        vec![
            provider("metadata", vec![(K::StepAttemptMetadata, on_metadata)]),
            with_policy(
                provider("content", vec![(K::StepAttemptMetadata, on_content)]),
                emit(true, true),
            ),
        ],
        ChannelAudience::Private,
    );
    let provider_metadata = json!({
        "gateway": {
            "cost": "0.01",
            "generationId": "generation-1",
            "groundingSegments": ["private result"],
        },
        "google": { "searchQueries": ["private query"], "thoughtSignature": "private signature" },
    });
    hooks
        .publish(event(json!({
            "idempotencyKey": attempt_idempotency_key(&scope()),
            "providerMetadata": provider_metadata,
            "scope": scope_json(),
            "type": "step.attempt.metadata",
        })))
        .await;
    assert_eq!(
        wire(&metadata_only.lock()[0])["providerMetadata"],
        json!({ "gateway": { "cost": "0.01", "generationId": "generation-1" } })
    );
    assert_eq!(
        wire(&wants_content.lock()[0])["providerMetadata"],
        provider_metadata
    );
}

#[tokio::test]
async fn withholds_failure_details_from_metadata_providers() {
    let (metadata_only, on_metadata) = recorder();
    let (wants_content, on_content) = recorder();
    let hooks = bound(
        vec![
            provider("metadata", vec![(K::ActionFailed, on_metadata)]),
            with_policy(
                provider("content", vec![(K::ActionFailed, on_content)]),
                emit(true, true),
            ),
        ],
        ChannelAudience::Private,
    );
    let error = json!({ "output": "private tool output", "requestBody": "private request" });
    hooks
        .publish(event(json!({
            "error": error,
            "errorCode": "SUBAGENT_EXECUTION_FAILED",
            "idempotencyKey": action_idempotency_key("session-1", "turn-1", "call-1"),
            "outcome": "failed",
            "scope": scope_json(),
            "type": "action.failed",
        })))
        .await;
    let metadata = wire(&metadata_only.lock()[0]);
    assert!(metadata.get("error").is_none_or(Value::is_null));
    assert_eq!(metadata["errorCode"], "SUBAGENT_EXECUTION_FAILED");
    assert_eq!(metadata["outcome"], "failed");
    assert_eq!(metadata["type"], "action.failed");
    assert_eq!(wire(&wants_content.lock()[0])["error"], error);
}

#[tokio::test]
async fn keeps_action_outcome_and_usage_when_output_content_is_withheld() {
    let (metadata_only, on_metadata) = recorder();
    let hooks = hooks(
        vec![provider(
            "metadata",
            vec![(K::ActionCompleted, on_metadata)],
        )],
        None,
    );
    hooks
        .publish(event(json!({
            "acceptedAtMs": 1_234,
            "idempotencyKey": action_idempotency_key("session-1", "turn-1", "call-1"),
            "outcome": "completed",
            "output": { "output": "private result", "type": "result" },
            "scope": scope_json(),
            "type": "action.completed",
            "usage": { "inputTokens": 10, "outputTokens": 5 },
        })))
        .await;
    let visible = wire(&metadata_only.lock()[0]);
    assert_eq!(visible["acceptedAtMs"].as_f64(), Some(1_234.0));
    assert_eq!(visible["outcome"], "completed");
    assert_eq!(visible["output"], json!({ "type": "result" }));
    assert_eq!(visible["usage"]["inputTokens"], 10);
    assert_eq!(visible["usage"]["outputTokens"], 5);
}

#[tokio::test]
async fn withholds_input_request_and_response_content_from_metadata_providers() {
    let (metadata_events, on_metadata) = recorder();
    let (content_events, on_content) = recorder();
    let hooks = bound(
        vec![
            provider(
                "metadata",
                vec![
                    (K::InputRequested, on_metadata.clone()),
                    (K::InputResolved, on_metadata),
                ],
            ),
            with_policy(
                provider(
                    "content",
                    vec![
                        (K::InputRequested, on_content.clone()),
                        (K::InputResolved, on_content),
                    ],
                ),
                emit(true, true),
            ),
        ],
        ChannelAudience::Private,
    );
    let key = input_idempotency_key("session-1", "turn-1", "request-1");
    hooks
        .publish(event(json!({
            "action": { "callId": "call-1", "name": "weather" },
            "idempotencyKey": key,
            "kind": "tool-approval",
            "request": { "prompt": "Approve private input?" },
            "requestId": "request-1",
            "scope": scope_json(),
            "type": "input.requested",
        })))
        .await;
    hooks
        .publish(event(json!({
            "idempotencyKey": key,
            "kind": "tool-approval",
            "outcome": "denied",
            "requestId": "request-1",
            "response": { "optionId": "deny", "text": "private reason" },
            "scope": scope_json(),
            "type": "input.resolved",
        })))
        .await;
    let metadata = metadata_events.lock();
    assert!(wire(&metadata[0]).get("request").is_none_or(Value::is_null));
    assert_eq!(wire(&metadata[0])["type"], "input.requested");
    assert!(
        wire(&metadata[1])
            .get("response")
            .is_none_or(Value::is_null)
    );
    assert_eq!(wire(&metadata[1])["type"], "input.resolved");
    let content = content_events.lock();
    assert_eq!(
        wire(&content[0])["request"],
        json!({ "prompt": "Approve private input?" })
    );
    assert_eq!(
        wire(&content[1])["response"],
        json!({ "optionId": "deny", "text": "private reason" })
    );
}

#[tokio::test]
async fn freezes_one_stripped_projection_shared_by_metadata_providers() {
    let mutator = sync(|mut event, _| {
        if let InstrumentationEvent::ToolCallCompleted(e) = &mut event {
            e.output = InstrumentationActionOutput::Error { error: None };
        }
    });
    let (observed, on_observed) = recorder();
    let (content, on_content) = recorder();
    let hooks = bound(
        InstrumentationDispatchGroups {
            parallel: vec![
                provider("first", vec![(K::ToolCallCompleted, mutator)]),
                provider("second", vec![(K::ToolCallCompleted, on_observed)]),
                with_policy(
                    provider("content", vec![(K::ToolCallCompleted, on_content)]),
                    emit(true, true),
                ),
            ],
            ..Default::default()
        },
        ChannelAudience::Private,
    );
    let original = event(json!({
        "idempotencyKey": tool_call_idempotency_key(&scope(), "call-1", 0),
        "output": { "output": "private", "type": "result" },
        "scope": scope_json(),
        "type": "tool.call.completed",
    }));
    hooks.publish(original.clone()).await;

    assert_eq!(
        wire(&observed.lock()[0])["output"],
        json!({ "type": "result" })
    );
    let content = content.lock();
    assert_eq!(content[0], original);
    assert_eq!(
        wire(&content[0])["output"],
        json!({ "output": "private", "type": "result" })
    );
}

mod forwarded_capture;
