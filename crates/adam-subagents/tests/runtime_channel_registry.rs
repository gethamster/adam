//! Port of eve's `runtime/channels/registry.test.ts` (`createRuntimeAdapterRegistry`,
//! `deserializeRuntimeAdapter`).
//!
//! The runtime's framework adapter set is `http` and `schedule` from `adam-channel` plus the
//! subagent adapter this crate registers (`register_subagent_adapter`), so the cases live here
//! where all three are reachable. eve's `toBe` identity checks compare the adapter's shared
//! behavior by pointer. A JavaScript adapter authored with a behavior key (`deliver`, `fetchFile`,
//! `createAdapterContext`, an `input.requested` handler) is an [`AdapterBehavior`] that declares
//! the same hook. No case is adapted.

use std::sync::Arc;

use adam_channel::activity_renderer::{
    ActivityRenderInput, ChannelActivityPresentation, ChannelActivityRenderer,
    attach_channel_activity_presentation, get_channel_activity_presentation,
};
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter, FetchFileFn};
use adam_channel::http::ChannelResponse;
use adam_channel::http_adapter::{HTTP_ADAPTER_KIND, http_adapter};
use adam_channel::registry::{
    RuntimeAdapterRegistry, RuntimeRegistryError, create_runtime_adapter_registry,
    deserialize_runtime_adapter,
};
use adam_channel::resolved::{ResolvedChannelDefinition, framework_channel_definition};
use adam_channel::routes::route_handler;
use adam_channel::schedule::SCHEDULE_ADAPTER_KIND;
use adam_definitions::channel::ChannelRouteMethod;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue};
use adam_subagents::adapter::register_subagent_adapter;
use adam_subagents::adapter_state::SUBAGENT_ADAPTER_KIND;
use serde_json::json;

/// `ChannelActivityPresentation::destination`.
type Destination = Arc<dyn Fn(Option<&JsonObject>) -> JsonObject + Send + Sync>;

/// eve's `makeChannelDefinition(adapter, overrides)`.
fn channel_definition(
    adapter: ChannelAdapter,
    logical_path: &str,
    source_id: &str,
) -> ResolvedChannelDefinition {
    let mut channel = framework_channel_definition(
        "test",
        ChannelRouteMethod::Post,
        "/eve/test",
        route_handler(|_, _| async { Ok(ChannelResponse::new(http::StatusCode::OK)) }),
        logical_path,
        source_id,
    );
    channel.adapter = Some(adapter);
    channel
}

fn test_channel(adapter: ChannelAdapter) -> ResolvedChannelDefinition {
    channel_definition(adapter, "channels/test.ts", "channels/test")
}

/// eve's `createRuntimeAdapterRegistry({ channels })` over the runtime's framework adapters.
fn create_registry(
    channels: Vec<ResolvedChannelDefinition>,
) -> Result<RuntimeAdapterRegistry, RuntimeRegistryError> {
    register_subagent_adapter();
    create_runtime_adapter_registry(
        &adam_runtime::compiled_agent_cache::framework_adapters(),
        &channels,
    )
}

fn behaves(behavior: impl AdapterBehavior + 'static, kind: &str) -> ChannelAdapter {
    ChannelAdapter::new(kind, None, Arc::new(behavior))
}

struct Deliver;
impl AdapterBehavior for Deliver {
    fn has_deliver(&self) -> bool {
        true
    }
}

struct InputRequested;
impl AdapterBehavior for InputRequested {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
}

struct FetchFile;
impl AdapterBehavior for FetchFile {
    fn fetch_file(&self) -> Option<FetchFileFn> {
        Some(Arc::new(|_url, _ctx| Box::pin(async { Ok(None) })))
    }
}

struct AdapterContextFactory;
impl AdapterBehavior for AdapterContextFactory {
    fn has_adapter_context_factory(&self) -> bool {
        true
    }
}

/// eve: "registers http, subagent, and schedule framework adapters by default".
#[test]
fn registers_http_subagent_and_schedule_framework_adapters_by_default() {
    let registry = create_registry(vec![]).unwrap();
    let http = &registry.adapters_by_kind[HTTP_ADAPTER_KIND];
    assert_eq!(http.kind, "http");
    assert!(!http.carries_behavior());
    let subagent = &registry.adapters_by_kind[SUBAGENT_ADAPTER_KIND];
    assert_eq!(subagent.kind, SUBAGENT_ADAPTER_KIND);
    assert_eq!(
        subagent.behavior.event_types(),
        adam_subagents::adapter::subagent_adapter()
            .behavior
            .event_types()
    );
    assert_eq!(
        registry.adapters_by_kind[SCHEDULE_ADAPTER_KIND].kind,
        SCHEDULE_ADAPTER_KIND
    );
}

/// eve: "locks the HTTP framework adapter kind value at the literal "http"".
#[test]
fn locks_the_http_framework_adapter_kind_value_at_the_literal_http() {
    assert_eq!(HTTP_ADAPTER_KIND, "http");
    let adapter = http_adapter();
    assert_eq!(adapter.kind, "http");
    assert!(adapter.state.is_none());
    assert!(!adapter.carries_behavior());
}

/// eve: "rehydrates a serialized schedule adapter through the framework registry".
#[test]
fn rehydrates_a_serialized_schedule_adapter_through_the_framework_registry() {
    let registry = create_registry(vec![]).unwrap();
    let rehydrated = deserialize_runtime_adapter(
        &registry,
        &json!({ "kind": SCHEDULE_ADAPTER_KIND, "state": {} }),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(rehydrated.serialize()).unwrap(),
        json!({ "kind": SCHEDULE_ADAPTER_KIND, "state": {} })
    );
}

/// eve: "rehydrates a serialized HTTP adapter through the framework registry".
#[test]
fn rehydrates_a_serialized_http_adapter_through_the_framework_registry() {
    let registry = create_registry(vec![]).unwrap();
    let rehydrated = deserialize_runtime_adapter(
        &registry,
        &json!({ "kind": HTTP_ADAPTER_KIND, "state": {} }),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(rehydrated.serialize()).unwrap(),
        json!({ "kind": HTTP_ADAPTER_KIND, "state": {} })
    );
}

struct StatusRenderer;
impl ChannelActivityRenderer for StatusRenderer {
    fn id(&self) -> &str {
        "slack.status.v1"
    }
    fn render(&self, _input: ActivityRenderInput) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        Box::pin(async { Ok(JsonValue::Null) })
    }
}

/// eve: "rehydrates non-enumerable activity renderer behavior".
#[test]
fn rehydrates_non_enumerable_activity_renderer_behavior() {
    let mut state = JsonObject::new();
    state.insert("channelId".into(), JsonValue::Null);
    let mut adapter = ChannelAdapter::bare("slack");
    adapter.state = Some(state);
    let destination: Destination = Arc::new(|_| JsonObject::new());
    let renderer: Arc<dyn ChannelActivityRenderer> = Arc::new(StatusRenderer);
    attach_channel_activity_presentation(
        &mut adapter,
        ChannelActivityPresentation {
            destination: destination.clone(),
            renderers: vec![renderer.clone()],
        },
    );
    let registry = create_registry(vec![test_channel(adapter)]).unwrap();

    let rehydrated = deserialize_runtime_adapter(
        &registry,
        &json!({ "kind": "slack", "state": { "channelId": "C1", "threadTs": "T1" } }),
    )
    .unwrap();

    let presentation = get_channel_activity_presentation(&rehydrated).expect("presentation");
    assert!(Arc::ptr_eq(&presentation.destination, &destination));
    assert_eq!(presentation.renderers.len(), 1);
    assert!(Arc::ptr_eq(&presentation.renderers[0], &renderer));
    assert_eq!(
        JsonValue::Object(rehydrated.state.expect("state")),
        json!({ "channelId": "C1", "threadTs": "T1" })
    );
}

/// eve: "silently merges a bare pass-through that re-declares a framework kind".
#[test]
fn silently_merges_a_bare_pass_through_that_re_declares_a_framework_kind() {
    let registry = create_registry(vec![test_channel(ChannelAdapter::bare("http"))]).unwrap();
    let http = &registry.adapters_by_kind["http"];
    assert_eq!(http.kind, "http");
    assert!(!http.carries_behavior());
}

/// eve: "rejects a route-declared subagent adapter that carries an input.requested handler".
#[test]
fn rejects_a_route_declared_subagent_adapter_that_carries_an_input_requested_handler() {
    let offending = behaves(InputRequested, SUBAGENT_ADAPTER_KIND);
    assert!(
        create_registry(vec![channel_definition(
            offending,
            "channels/sneaky.ts",
            "channels/sneaky",
        )])
        .is_err()
    );
}

/// eve: "surfaces the offending route's source location on the rejection".
#[test]
fn surfaces_the_offending_route_s_source_location_on_the_rejection() {
    let offending = behaves(InputRequested, SUBAGENT_ADAPTER_KIND);
    let error = create_registry(vec![channel_definition(
        offending,
        "channels/sneaky.ts",
        "channels/sneaky",
    )])
    .expect_err("expected createRuntimeAdapterRegistry to throw");
    assert_eq!(error.registry, "adapter");
    assert_eq!(error.entry_name, SUBAGENT_ADAPTER_KIND);
    assert_eq!(error.logical_path.as_deref(), Some("channels/sneaky.ts"));
    assert_eq!(error.source_id.as_deref(), Some("channels/sneaky"));
    assert!(
        ["framework", "reserved", "pass-through"]
            .iter()
            .any(|word| error.message.contains(word)),
        "{}",
        error.message
    );
}

/// eve: "rejects a route-declared http adapter that adds a deliver hook".
#[test]
fn rejects_a_route_declared_http_adapter_that_adds_a_deliver_hook() {
    assert!(create_registry(vec![test_channel(behaves(Deliver, "http"))]).is_err());
}

/// eve: "rejects a route-declared http adapter that adds a fetchFile function".
#[test]
fn rejects_a_route_declared_http_adapter_that_adds_a_fetch_file_function() {
    assert!(create_registry(vec![test_channel(behaves(FetchFile, "http"))]).is_err());
}

/// eve: "rejects a route-declared http adapter that adds a createAdapterContext factory".
#[test]
fn rejects_a_route_declared_http_adapter_that_adds_a_create_adapter_context_factory() {
    assert!(create_registry(vec![test_channel(behaves(AdapterContextFactory, "http"))]).is_err());
}

/// eve: "registers a route-declared adapter with a custom kind".
#[test]
fn registers_a_route_declared_adapter_with_a_custom_kind() {
    let custom = behaves(Deliver, "slack");
    let registry = create_registry(vec![test_channel(custom.clone())]).unwrap();
    assert!(Arc::ptr_eq(
        &registry.adapters_by_kind["slack"].behavior,
        &custom.behavior
    ));
}

/// eve: "rejects a route-declared adapter missing a kind field".
#[test]
fn rejects_a_route_declared_adapter_missing_a_kind_field() {
    assert!(create_registry(vec![test_channel(ChannelAdapter::bare(""))]).is_err());
}

/// Port of `channel/subagent-emitter.test.ts`: "round-trips durable delegation metadata through
/// the ChannelKey codec". adam has no separate `ChannelKey` codec seam — a `ChannelAdapter`
/// serializes and rehydrates through the framework registry directly, the same round-trip this
/// file already exercises for the schedule and http adapter kinds above.
#[test]
fn round_trips_durable_delegation_metadata_through_the_channel_adapter_codec() {
    let registry = create_registry(vec![]).unwrap();
    let state = json!({
        "callId": "call-9",
        "parentContinuationToken": "subagent:parent",
        "parentSessionId": "parent-session",
        "subagentName": "summarizer",
    });
    let serialized = json!({ "kind": SUBAGENT_ADAPTER_KIND, "state": state });

    let rehydrated = deserialize_runtime_adapter(&registry, &serialized).unwrap();

    assert_eq!(
        serde_json::to_value(rehydrated.serialize()).unwrap(),
        serialized
    );
    assert_eq!(JsonValue::Object(rehydrated.state.expect("state")), state);
}
