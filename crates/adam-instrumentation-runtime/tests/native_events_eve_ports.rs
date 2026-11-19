//! 1:1 ports of eve's `instrumentation/native-events.test.ts`.
//!
//! Stream events are built from eve's wire JSON (`{ type, data }`). eve's raw
//! `{ capturesContent: true, publish }` hooks are a bound trace whose one provider records every
//! event with content. `Object.isFrozen` checks become ownership: each recorded event is an owned
//! value.

use std::collections::HashMap;
use std::sync::Arc;

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::ACTIVE_CHANNEL_DELIVERIES_KEY;
use adam_context::{ContextReaderExt, SharedContext, deserialize_context, serialize_context};
use adam_harness::input_request_resolution::ResolvedInputBatch;
use adam_harness::runtime_action_settlement_state::RUNTIME_ACTION_SETTLEMENT_TIMES_KEY;
use adam_harness::types::HandleEventFn;
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationAttemptScope, InstrumentationEvent, InstrumentationEventHandler,
    InstrumentationEventKind, InstrumentationParentLineage, InstrumentationProviderDefinition,
    action_idempotency_key, input_idempotency_key, session_idempotency_key, turn_idempotency_key,
};
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision,
};
use adam_instrumentation_runtime::{
    ActiveAttempt, CreateInstrumentationHandleEventInput, create_instrumentation_handle_event,
    publish_input_resolutions,
};
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::message::{create_action_result_event, create_session_waiting_event};
use adam_protocol::{ChannelAudience, StreamEventBody};
use parking_lot::Mutex;
use serde_json::{Value, json};

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

fn recording_hooks(events: &Recorded) -> InstrumentationHooks {
    let captured = events.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _ctx| {
        captured.lock().push(event);
        Box::pin(async {})
    });
    let events: HashMap<InstrumentationEventKind, InstrumentationEventHandler> =
        InstrumentationEventKind::ALL
            .iter()
            .map(|kind| (*kind, handler.clone()))
            .collect();
    let record_everything: TraceCapturePolicy = Arc::new(|_| {
        Ok(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: true,
        })
    });
    create_instrumentation_hooks(
        vec![InstrumentationProviderDefinition {
            name: "recording".into(),
            trace_policy: Some(record_everything),
            events,
            ..Default::default()
        }]
        .into(),
        CreateInstrumentationHooksOptions::default(),
    )
    .for_trace(
        TraceCaptureContext {
            agent_name: "agent".into(),
            audience: ChannelAudience::Private,
            environment: ConversationEnvironment::Production,
            ..Default::default()
        },
        Default::default(),
    )
    .expect("root hooks bind")
}

fn input(
    ctx: &SharedContext,
    hooks: InstrumentationHooks,
) -> CreateInstrumentationHandleEventInput {
    CreateInstrumentationHandleEventInput {
        agent_name: None,
        channel_kind: None,
        channel_audience: None,
        ctx: ctx.clone(),
        environment: ConversationEnvironment::Production,
        get_attempt_scope: None,
        handle_event: Some(noop()),
        hooks: Some(hooks),
        parent_lineage: None,
        parent_trace_context: None,
        root_session_id: None,
        schedule_id: None,
        session_id: "session-1".into(),
        title: None,
        turn_id: None,
    }
}

fn noop() -> HandleEventFn {
    Arc::new(|_event, _messages| Box::pin(async { Ok(()) }))
}

fn stream(kind: &str, data: Value) -> StreamEventBody {
    serde_json::from_value(json!({ "type": kind, "data": data })).expect("eve stream event")
}

fn wire(event: &InstrumentationEvent) -> Value {
    serde_json::to_value(event).expect("event serializes")
}

fn wires(events: &Recorded) -> Vec<Value> {
    events.lock().iter().map(wire).collect()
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

fn attempt_source() -> adam_instrumentation_runtime::AttemptScopeSource {
    let scope: InstrumentationAttemptScope = serde_json::from_value(scope_json()).expect("scope");
    Arc::new(move || {
        Some(ActiveAttempt {
            scope: scope.clone(),
            runtime_context: Default::default(),
        })
    })
}

async fn restore(context: &SharedContext) -> SharedContext {
    let data = serialize_context(&context.lock()).expect("context serializes");
    share(
        deserialize_context(data)
            .await
            .expect("context deserializes"),
    )
}

#[tokio::test]
async fn terminates_active_channel_deliveries_when_a_turn_is_outcome() {
    for (outcome, kind, data) in [
        (
            "completed",
            "turn.completed",
            json!({ "sequence": 0, "turnId": "turn_0" }),
        ),
        (
            "cancelled",
            "turn.cancelled",
            json!({ "sequence": 0, "turnId": "turn_0" }),
        ),
        (
            "failed",
            "turn.failed",
            json!({
                "code": "MODEL_CALL_FAILED",
                "message": "failed",
                "sequence": 0,
                "turnId": "turn_0",
            }),
        ),
    ] {
        let mut container = ContextContainer::new();
        container.set(
            &ACTIVE_CHANNEL_DELIVERIES_KEY,
            serde_json::from_value(json!([{
                "delivery": {
                    "channelKind": "channel:slack",
                    "channelName": "slack",
                    "deliveryId": "delivery-1",
                },
                "policyAgentName": "weather",
                "rootSessionId": "session-1",
                "sequence": 0,
                "sessionId": "session-1",
                "turnId": "turn_0",
            }]))
            .expect("active deliveries"),
        );
        let ctx = share(container);
        let events: Recorded = Arc::default();
        let handle_event =
            create_instrumentation_handle_event(input(&ctx, recording_hooks(&events)))
                .expect("hooks wrap the handler");
        scoped(ctx.clone(), handle_event(stream(kind, data), None))
            .await
            .expect("handled");

        let delivery = wires(&events)
            .into_iter()
            .find(|event| {
                event["type"]
                    .as_str()
                    .is_some_and(|t| t.starts_with("channel.delivery."))
            })
            .unwrap_or_else(|| panic!("channel delivery terminal for {outcome}"));
        assert_eq!(delivery["outcome"], outcome);
        assert_eq!(delivery["type"], format!("channel.delivery.{outcome}"));
        if outcome == "failed" {
            assert_eq!(delivery["errorCode"], "MODEL_CALL_FAILED");
        } else {
            assert!(delivery.get("errorCode").is_none_or(Value::is_null));
        }
        assert!(ctx.lock().get(&ACTIVE_CHANNEL_DELIVERIES_KEY).is_none());
    }
}

#[tokio::test]
async fn publishes_native_lifecycle_transitions_after_durable_handling() {
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let lifecycle = order.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _| {
        lifecycle
            .lock()
            .push(format!("lifecycle:{}", event.kind().as_str()));
        Box::pin(async {})
    });
    let hooks = create_instrumentation_hooks(
        vec![InstrumentationProviderDefinition {
            name: "order".into(),
            events: InstrumentationEventKind::ALL
                .iter()
                .map(|kind| (*kind, handler.clone()))
                .collect(),
            ..Default::default()
        }]
        .into(),
        CreateInstrumentationHooksOptions::default(),
    )
    .for_trace(
        TraceCaptureContext {
            agent_name: "weather".into(),
            audience: ChannelAudience::Unknown,
            environment: ConversationEnvironment::Production,
            ..Default::default()
        },
        Default::default(),
    )
    .expect("binds");
    let durable = order.clone();
    let ctx = share(ContextContainer::new());
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        agent_name: Some("weather".into()),
        handle_event: Some(Arc::new(move |event, _| {
            let durable = durable.clone();
            Box::pin(async move {
                let kind = serde_json::to_value(&event).expect("event")["type"]
                    .as_str()
                    .expect("type")
                    .to_string();
                durable.lock().push(format!("durable:{kind}"));
                Ok(())
            })
        })),
        ..input(&ctx, hooks)
    })
    .expect("hooks wrap the handler");

    scoped(ctx.clone(), async {
        for (kind, data) in [
            ("session.started", json!({})),
            (
                "turn.started",
                json!({ "sequence": 0, "turnId": "turn-1" }),
            ),
            (
                "step.started",
                json!({ "modelId": "openai/gpt-5.5", "sequence": 0, "stepIndex": 0, "turnId": "turn-1" }),
            ),
            (
                "step.completed",
                json!({ "finishReason": "stop", "sequence": 0, "stepIndex": 0, "turnId": "turn-1" }),
            ),
            (
                "turn.completed",
                json!({ "sequence": 0, "turnId": "turn-1" }),
            ),
        ] {
            handle_event(stream(kind, data), None).await.expect("handled");
        }
        handle_event(create_session_waiting_event("session-1"), None)
            .await
            .expect("handled");
    })
    .await;

    assert_eq!(
        *order.lock(),
        vec![
            "durable:session.started",
            "lifecycle:session.started",
            "durable:turn.started",
            "lifecycle:turn.started",
            "durable:step.started",
            "durable:step.completed",
            "durable:turn.completed",
            "lifecycle:turn.completed",
            "durable:session.waiting",
            "lifecycle:session.waiting",
        ]
    );
}

#[tokio::test]
async fn forwards_the_source_event_to_the_durable_handler() {
    let source = stream("session.started", json!({}));
    let forwarded: Arc<Mutex<Option<StreamEventBody>>> = Arc::default();
    let sink = forwarded.clone();
    let ctx = share(ContextContainer::new());
    let events: Recorded = Arc::default();
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        handle_event: Some(Arc::new(move |event, _| {
            *sink.lock() = Some(event);
            Box::pin(async { Ok(()) })
        })),
        ..input(&ctx, recording_hooks(&events))
    })
    .expect("hooks wrap the handler");
    scoped(ctx, handle_event(source.clone(), None))
        .await
        .expect("handled");
    assert_eq!(*forwarded.lock(), Some(source));
}

#[tokio::test]
async fn does_not_change_execution_mode_when_hooks_have_no_durable_handler() {
    let ctx = share(ContextContainer::new());
    let events: Recorded = Arc::default();
    assert!(
        create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
            handle_event: None,
            ..input(&ctx, recording_hooks(&events))
        })
        .is_none()
    );
}

#[tokio::test]
async fn uses_the_restored_turn_id_when_a_continuation_step_emits_a_session_transition() {
    let ctx = share(ContextContainer::new());
    let events: Recorded = Arc::default();
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        turn_id: Some("turn-1".into()),
        ..input(&ctx, recording_hooks(&events))
    })
    .expect("hooks wrap the handler");
    scoped(
        ctx,
        handle_event(create_session_waiting_event("session-1"), None),
    )
    .await
    .expect("handled");
    assert_eq!(
        wires(&events),
        vec![json!({
            "idempotencyKey": session_idempotency_key("session-1"),
            "sessionId": "session-1",
            "turnId": "turn-1",
            "type": "session.waiting",
        })]
    );
}

#[tokio::test]
async fn carries_the_dispatch_lineage_onto_every_turn_a_child_session_starts() {
    let parent_lineage_json = json!({
        "callId": "call-7",
        "sessionId": "session-1",
        "subagentName": "researcher",
        "turnId": "turn-1",
    });
    let parent_lineage: InstrumentationParentLineage =
        serde_json::from_value(parent_lineage_json.clone()).expect("lineage");
    let ctx = share(ContextContainer::new());
    let events: Recorded = Arc::default();
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        parent_lineage: Some(parent_lineage),
        root_session_id: Some("session-1".into()),
        session_id: "child-1".into(),
        ..input(&ctx, recording_hooks(&events))
    })
    .expect("hooks wrap the handler");
    scoped(ctx, async {
        for (sequence, turn_id) in [(0, "child-turn-1"), (1, "child-turn-2")] {
            handle_event(
                stream(
                    "turn.started",
                    json!({ "sequence": sequence, "turnId": turn_id }),
                ),
                None,
            )
            .await
            .expect("handled");
        }
    })
    .await;

    let started: Vec<Value> = wires(&events)
        .into_iter()
        .filter(|event| event["type"] == "turn.started")
        .collect();
    assert_eq!(
        started,
        vec![
            json!({
                "idempotencyKey": turn_idempotency_key("child-1", "child-turn-1"),
                "parentLineage": parent_lineage_json,
                "rootSessionId": "session-1",
                "sequence": 0,
                "sessionId": "child-1",
                "turnId": "child-turn-1",
                "type": "turn.started",
            }),
            json!({
                "idempotencyKey": turn_idempotency_key("child-1", "child-turn-2"),
                "parentLineage": parent_lineage_json,
                "rootSessionId": "session-1",
                "sequence": 1,
                "sessionId": "child-1",
                "turnId": "child-turn-2",
                "type": "turn.started",
            }),
        ]
    );
}

#[tokio::test]
async fn publishes_every_runtime_action_and_settles_it_in_a_replacement_worker() {
    let events: Recorded = Arc::default();
    let requested = stream(
        "actions.requested",
        json!({
            "actions": [
                {
                    "callId": "delegate-1",
                    "description": "Delegate work.",
                    "input": { "task": "research" },
                    "kind": "subagent-call",
                    "name": "delegate",
                    "nodeId": "workers",
                    "subagentName": "worker",
                },
                { "callId": "skill-1", "input": { "name": "research" }, "kind": "load-skill" },
                {
                    "callId": "remote-1",
                    "description": "Call a remote agent.",
                    "input": { "task": "analyze" },
                    "kind": "remote-agent-call",
                    "name": "remote",
                    "nodeId": "remote-agents",
                    "remoteAgentName": "analyst",
                },
                { "callId": "add-1", "input": { "a": 1, "b": 2 }, "kind": "tool-call", "toolName": "add" },
                {
                    "callId": "workflow-1",
                    "input": { "report": "weekly" },
                    "kind": "workflow-tool-call",
                    "toolName": "publish",
                    "workflowId": "publish-workflow",
                },
            ],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn-1",
        }),
    );

    let context = share(ContextContainer::new());
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        get_attempt_scope: Some(attempt_source()),
        ..input(&context, recording_hooks(&events))
    })
    .expect("hooks wrap the handler");
    scoped(context.clone(), async {
        handle_event(requested.clone(), None)
            .await
            .expect("handled");
        handle_event(requested, None).await.expect("handled");
    })
    .await;

    let restored = restore(&context).await;
    restored.lock().set(
        &RUNTIME_ACTION_SETTLEMENT_TIMES_KEY,
        [("remote-1".to_string(), 1_234_u64)].into_iter().collect(),
    );
    let handle_event =
        create_instrumentation_handle_event(input(&restored, recording_hooks(&events)))
            .expect("hooks wrap the handler");
    scoped(restored.clone(), async {
        for result in [
            json!({
                "callId": "delegate-1",
                "kind": "subagent-result",
                "origin": "dispatch",
                "output": "unavailable",
                "isError": true,
                "subagentName": "worker",
            }),
            json!({
                "callId": "remote-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": "done" },
                    "usageDelta": {
                        "cacheReadTokens": 0,
                        "cacheWriteTokens": 0,
                        "inputTokens": 0,
                        "outputTokens": 0,
                    },
                },
                "output": "done",
                "subagentName": "analyst",
                "usage": {
                    "cacheReadTokens": 3,
                    "cacheWriteTokens": 4,
                    "inputTokens": 10,
                    "outputTokens": 5,
                },
            }),
            json!({ "callId": "add-1", "kind": "tool-result", "output": 3, "toolName": "add" }),
        ] {
            handle_event(
                create_action_result_event(
                    None,
                    false,
                    serde_json::from_value(result).expect("runtime action result"),
                    0,
                    0,
                    "turn-2",
                ),
                None,
            )
            .await
            .expect("handled");
        }
    })
    .await;

    let events = wires(&events);
    let key = |call_id: &str| action_idempotency_key("session-1", "turn-1", call_id);
    assert_eq!(
        events[..5],
        [
            json!({
                "callId": "delegate-1",
                "idempotencyKey": key("delegate-1"),
                "input": { "task": "research" },
                "kind": "subagent-call",
                "name": "delegate",
                "scope": scope_json(),
                "type": "action.started",
            }),
            json!({
                "callId": "skill-1",
                "idempotencyKey": key("skill-1"),
                "input": { "name": "research" },
                "kind": "load-skill",
                "name": "load_skill",
                "scope": scope_json(),
                "type": "action.started",
            }),
            json!({
                "callId": "remote-1",
                "idempotencyKey": key("remote-1"),
                "input": { "task": "analyze" },
                "kind": "remote-agent-call",
                "name": "remote",
                "scope": scope_json(),
                "type": "action.started",
            }),
            json!({
                "callId": "add-1",
                "idempotencyKey": key("add-1"),
                "input": { "a": 1, "b": 2 },
                "kind": "tool-call",
                "name": "add",
                "scope": scope_json(),
                "type": "action.started",
            }),
            json!({
                "callId": "workflow-1",
                "idempotencyKey": key("workflow-1"),
                "input": { "report": "weekly" },
                "isWorkflowTool": true,
                "kind": "tool-call",
                "name": "publish",
                "scope": scope_json(),
                "type": "action.started",
            }),
        ]
    );
    assert_eq!(events[5]["errorCode"], "ACTION_RESULT_FAILED");
    assert_eq!(events[5]["idempotencyKey"], key("delegate-1"));
    assert_eq!(events[5]["outcome"], "failed");
    assert_eq!(events[5]["scope"], scope_json());
    assert_eq!(events[5]["type"], "action.failed");
    assert_eq!(
        events[6],
        json!({
            "acceptedAtMs": 1_234.0,
            "idempotencyKey": key("remote-1"),
            "outcome": "completed",
            "output": { "output": "done", "type": "result" },
            "scope": scope_json(),
            "type": "action.completed",
            "usage": {
                "inputTokenDetails": { "cacheReadTokens": 3, "cacheWriteTokens": 4 },
                "inputTokens": 10,
                "outputTokens": 5,
            },
        })
    );
    assert_eq!(
        events[7],
        json!({
            "idempotencyKey": key("add-1"),
            "outcome": "completed",
            "output": { "output": 3, "type": "result" },
            "scope": scope_json(),
            "type": "action.completed",
        })
    );
    assert_eq!(events.len(), 8);
}

#[tokio::test]
async fn publishes_each_input_request_and_resolves_it_in_a_replacement_worker() {
    let events: Recorded = Arc::default();
    let request = json!({
        "action": {
            "callId": "call-1",
            "input": { "city": "SF" },
            "kind": "tool-call",
            "toolName": "weather",
        },
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [
            { "id": "approve", "label": "Approve" },
            { "id": "deny", "label": "Deny", "style": "danger" },
        ],
        "prompt": "Approve weather?",
        "requestId": "request-1",
    });
    let requested = stream(
        "input.requested",
        json!({ "requests": [request], "sequence": 0, "stepIndex": 0, "turnId": "turn-1" }),
    );
    let context = share(ContextContainer::new());
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        get_attempt_scope: Some(attempt_source()),
        ..input(&context, recording_hooks(&events))
    })
    .expect("hooks wrap the handler");
    scoped(context.clone(), async {
        handle_event(requested.clone(), None)
            .await
            .expect("handled");
        handle_event(requested, None).await.expect("handled");
    })
    .await;

    let restored = restore(&context).await;
    let batch: ResolvedInputBatch = serde_json::from_value(json!({
        "event": { "sequence": 0, "stepIndex": 0, "turnId": "turn-1" },
        "inputs": [{
            "outcome": "approved",
            "request": request,
            "response": { "optionId": "approve", "requestId": "request-1" },
        }],
    }))
    .expect("batch");
    let hooks = recording_hooks(&events);
    scoped(
        restored,
        publish_input_resolutions(&hooks, &batch, "session-1"),
    )
    .await;

    let key = input_idempotency_key("session-1", "turn-1", "request-1");
    assert_eq!(
        wires(&events),
        vec![
            json!({
                "action": { "callId": "call-1", "name": "weather" },
                "idempotencyKey": key,
                "kind": "tool-approval",
                "request": {
                    "display": "confirmation",
                    "options": request["options"],
                    "prompt": "Approve weather?",
                },
                "requestId": "request-1",
                "scope": scope_json(),
                "type": "input.requested",
            }),
            json!({
                "idempotencyKey": key,
                "kind": "tool-approval",
                "outcome": "approved",
                "requestId": "request-1",
                "response": { "optionId": "approve" },
                "scope": scope_json(),
                "type": "input.resolved",
            }),
        ]
    );
}
