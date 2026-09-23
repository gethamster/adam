//! 1:1 ports of eve's `instrumentation/channel-delivery.test.ts`.
//!
//! eve drives these through `bindInstrumentationRuntime(...).instrumentChannelDelivery`; adam's
//! channel-agnostic port exposes the two branches as [`start_channel_deliveries`] and
//! [`settle_channel_deliveries`], so each case calls them with the same conversation and
//! delivery inputs. [`ChannelDeliveryPayload`] only has eve's known content fields, so an unknown
//! payload field such as `interaction` is unrepresentable rather than stripped.

use std::collections::HashMap;
use std::sync::Arc;

use adam_context::keys::ActiveChannelDelivery;
use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use parking_lot::Mutex;
use serde_json::json;

use crate::channel_delivery::*;
use crate::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use crate::lifecycle::{
    InstrumentationChannelDeliveryOutcome, InstrumentationEvent, InstrumentationEventHandler,
    InstrumentationEventKind as K, InstrumentationProviderDefinition, InstrumentationTraceContext,
};
use crate::trace_policy::{TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision};

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

fn recorder() -> (Recorded, InstrumentationEventHandler) {
    let recorded: Recorded = Arc::default();
    let sink = recorded.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _| {
        sink.lock().push(event);
        Box::pin(async {})
    });
    (recorded, handler)
}

fn provider(
    name: &str,
    policy: TraceCapturePolicy,
    events: Vec<(K, InstrumentationEventHandler)>,
) -> InstrumentationProviderDefinition {
    InstrumentationProviderDefinition {
        name: name.to_string(),
        trace_policy: Some(policy),
        events: events.into_iter().collect::<HashMap<_, _>>(),
        ..Default::default()
    }
}

fn emit(record_inputs: bool, record_outputs: bool) -> TraceCapturePolicy {
    Arc::new(move |_| {
        Ok(TracePolicyDecision::Emit {
            record_inputs,
            record_outputs,
        })
    })
}

fn hooks(providers: Vec<InstrumentationProviderDefinition>) -> InstrumentationHooks {
    create_instrumentation_hooks(
        providers.into(),
        CreateInstrumentationHooksOptions::default(),
    )
}

fn conversation(audience: ChannelAudience) -> TraceCaptureContext {
    TraceCaptureContext {
        agent_name: "test-agent".into(),
        audience,
        environment: ConversationEnvironment::Production,
        ..Default::default()
    }
}

fn delivery(delivery_id: &str, message: &str) -> ChannelDeliveryMetadata {
    ChannelDeliveryMetadata {
        delivery_id: delivery_id.into(),
        channel_kind: "channel:slack".into(),
        channel_name: "slack".into(),
        request_id: None,
        request_trace_context: None,
        payload: Some(ChannelDeliveryPayload {
            message: Some(json!(message)),
            ..Default::default()
        }),
    }
}

async fn start(
    hooks: &InstrumentationHooks,
    active: &[ActiveChannelDelivery],
    conversation: TraceCaptureContext,
    policy_agent_name: &str,
    agent_name: Option<&str>,
    parent_trace_context: Option<InstrumentationTraceContext>,
    deliveries: &[ChannelDeliveryMetadata],
) -> Vec<ActiveChannelDelivery> {
    start_channel_deliveries(
        hooks,
        active,
        conversation,
        policy_agent_name,
        agent_name,
        None,
        "session-1",
        "session-1",
        "turn_0",
        0,
        parent_trace_context,
        None,
        deliveries,
    )
    .await
}

async fn complete(
    hooks: &InstrumentationHooks,
    active: &[ActiveChannelDelivery],
    conversation: TraceCaptureContext,
) {
    settle_channel_deliveries(
        hooks,
        active,
        conversation,
        InstrumentationChannelDeliveryOutcome::Completed,
        true,
        None,
        None,
    )
    .await;
}

fn wire(event: &InstrumentationEvent) -> serde_json::Value {
    serde_json::to_value(event).expect("event serializes")
}

#[tokio::test]
async fn projects_only_known_content_and_redacts_it_from_metadata_providers() {
    let (content, on_content) = recorder();
    let (metadata, on_metadata) = recorder();
    let hooks = hooks(vec![
        provider(
            "content",
            emit(true, true),
            vec![(K::ChannelDeliveryStarted, on_content)],
        ),
        provider(
            "metadata",
            emit(false, false),
            vec![(K::ChannelDeliveryStarted, on_metadata)],
        ),
    ]);
    let parent_trace_context_json = json!({
        "isRemote": true,
        "spanId": "2222222222222222",
        "traceFlags": 1,
        "traceId": "11111111111111111111111111111111",
    });
    let parent_trace_context: InstrumentationTraceContext =
        serde_json::from_value(parent_trace_context_json.clone()).expect("trace context");
    let active = start(
        &hooks,
        &[],
        conversation(ChannelAudience::Public),
        "test-agent",
        None,
        Some(parent_trace_context),
        &[delivery("delivery-1", "hello")],
    )
    .await;
    complete(&hooks, &active, conversation(ChannelAudience::Public)).await;

    let content = wire(&content.lock()[0]);
    assert_eq!(content["input"], json!({ "message": "hello" }));
    // eve's `InstrumentationTraceContext` is `{ traceId, spanId, traceFlags }`; the extra `isRemote` its
    // fixture carries is not part of the typed contract.
    let mut expected_parent = parent_trace_context_json;
    expected_parent
        .as_object_mut()
        .expect("object")
        .remove("isRemote");
    assert_eq!(content["parentTraceContext"], expected_parent);
    assert!(
        wire(&metadata.lock()[0])
            .get("input")
            .is_none_or(serde_json::Value::is_null)
    );
}

#[tokio::test]
async fn keeps_provider_content_independent_from_the_otel_audience_ceiling() {
    let (events, on_started) = recorder();
    let hooks = hooks(vec![provider(
        "content",
        emit(true, true),
        vec![(K::ChannelDeliveryStarted, on_started)],
    )]);
    start(
        &hooks,
        &[],
        conversation(ChannelAudience::Private),
        "test-agent",
        None,
        None,
        &[delivery("delivery-1", "secret")],
    )
    .await;
    assert_eq!(
        wire(&events.lock()[0])["input"],
        json!({ "message": "secret" })
    );
}

#[tokio::test]
async fn uses_delivery_start_context_when_a_bound_turn_publishes_the_terminal() {
    let (completed, on_completed) = recorder();
    let policy_calls: Arc<Mutex<Vec<TraceCaptureContext>>> = Arc::default();
    let calls = policy_calls.clone();
    let policy: TraceCapturePolicy = Arc::new(move |trace| {
        calls.lock().push(trace.clone());
        Ok(if trace.audience == ChannelAudience::Public {
            TracePolicyDecision::AudienceAware
        } else {
            TracePolicyDecision::Drop
        })
    });
    let hooks = hooks(vec![provider(
        "public-only",
        policy,
        vec![(K::ChannelDeliveryCompleted, on_completed)],
    )]);
    let active = start(
        &hooks,
        &[],
        conversation(ChannelAudience::Public),
        "Weather Display Name",
        Some("weather"),
        None,
        &[delivery("delivery-1", "hello")],
    )
    .await;
    // The conversation turns private before the terminal; the delivery keeps its start audience.
    complete(&hooks, &active, conversation(ChannelAudience::Private)).await;

    let completed = completed.lock();
    assert_eq!(completed.len(), 1);
    assert_eq!(wire(&completed[0])["agentName"], "weather");
    assert_eq!(
        policy_calls.lock()[0],
        TraceCaptureContext {
            agent_name: "Weather Display Name".into(),
            audience: ChannelAudience::Public,
            environment: ConversationEnvironment::Production,
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn terminates_every_distinct_delivery_admitted_before_the_turn_completes() {
    let (started, on_started) = recorder();
    let (completed, on_completed) = recorder();
    let hooks = hooks(vec![provider(
        "delivery-lifecycle",
        Arc::new(|_| Ok(TracePolicyDecision::AudienceAware)),
        vec![
            (K::ChannelDeliveryCompleted, on_completed),
            (K::ChannelDeliveryStarted, on_started),
        ],
    )]);
    let mut active: Vec<ActiveChannelDelivery> = Vec::new();
    for value in [
        delivery("delivery-original", "Read Alice's report."),
        delivery("delivery-steering", "Actually, use the 2025 report."),
        delivery("delivery-steering", "Actually, use the 2025 report."),
    ] {
        let newly = start(
            &hooks,
            &active,
            conversation(ChannelAudience::Private),
            "test-agent",
            None,
            None,
            &[value],
        )
        .await;
        active.extend(newly);
    }
    complete(&hooks, &active, conversation(ChannelAudience::Private)).await;

    assert_eq!(started.lock().len(), 2);
    let mut ids: Vec<String> = completed
        .lock()
        .iter()
        .map(|event| {
            wire(event)["delivery"]["deliveryId"]
                .as_str()
                .expect("delivery id")
                .to_string()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["delivery-original", "delivery-steering"]);
}
