//! `context/key.test.ts`, `context/serialize.test.ts`, `context/effective-model.test.ts`,
//! `context/dynamic-resolve-context.test.ts`, `context/serialized-dynamic-model-selection.ts`.
//!
//! adapted (`context/key.test.ts`): "does not expose an initial factory" asserts a JS object has
//! no stray `initial` property; adam's `ContextKey` is a static Rust type with no such runtime
//! surface to probe.

use std::sync::Arc;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::*;
use adam_definitions::agent::ModelRouting;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue};
use pretty_assertions::assert_eq;
use serde_json::json;

fn reference(id: &str) -> RuntimeModelReference {
    RuntimeModelReference {
        model: CompiledRuntimeModelReference {
            id: id.into(),
            routing: ModelRouting::Gateway {
                target: "openai".into(),
                byok: None,
            },
            context_window_tokens: None,
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        },
        reasoning: None,
    }
}

context_key!(static REGISTRY_KEY: String = "test.registry");

struct IdentityCodec;
impl ContextKeyCodec<i64> for IdentityCodec {
    fn serialize(&self, value: &i64) -> Result<JsonValue, BoxError> {
        Ok(json!(value))
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<i64, BoxError>> {
        Box::pin(async move { Ok(data.as_i64().unwrap_or_default()) })
    }
}
static IDENTITY_CODEC: IdentityCodec = IdentityCodec;
context_key!(codec static WITH_CODEC_KEY: i64 = "test.withCodec", &IDENTITY_CODEC);

#[test]
fn registers_in_the_global_key_registry() {
    let key = resolve_key("test.registry").expect("registered");
    assert_eq!(key.name(), REGISTRY_KEY.name());
    assert!(!key.has_codec());
}

#[test]
fn returns_none_for_unknown_key_names() {
    assert!(resolve_key("test.nonexistent.key").is_none());
}

#[test]
fn stores_codec_when_provided() {
    assert!(WITH_CODEC_KEY.has_codec());
    let key = resolve_key("test.withCodec").unwrap();
    assert!(key.has_codec());
    assert_eq!(key.serialize_value(&42i64).unwrap(), json!(42));
}

#[test]
fn throws_when_a_name_collides_with_a_differing_codec_presence() {
    ContextKey::<i64>::dynamic_with_codec("test.collision.codec", &IDENTITY_CODEC).unwrap();
    // A codec-less key under the same name would win the registry and silently break
    // serialization for the codec-carrying key.
    let error = ContextKey::<i64>::dynamic("test.collision.codec").unwrap_err();
    assert!(error.message().contains("collision"));
}

#[test]
fn allows_re_registering_the_same_name_with_matching_codec_presence() {
    ContextKey::<String>::dynamic("test.collision.codecless").unwrap();
    ContextKey::<String>::dynamic("test.collision.codecless").unwrap();
    ContextKey::<i64>::dynamic_with_codec("test.collision.bothcodec", &IDENTITY_CODEC).unwrap();
    ContextKey::<i64>::dynamic_with_codec("test.collision.bothcodec", &IDENTITY_CODEC).unwrap();
}

context_key!(static BASE_KEY: String = "test.deserialize.base");
struct DerivedCodec;
impl ContextKeyCodec<String> for DerivedCodec {
    fn serialize(&self, value: &String) -> Result<JsonValue, BoxError> {
        Ok(json!(value))
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<String, BoxError>> {
        Box::pin(async move {
            let base = ctx.require(&BASE_KEY)?;
            Ok(format!("{base}:{}", data.as_str().unwrap_or_default()))
        })
    }
}
static DERIVED_CODEC: DerivedCodec = DerivedCodec;
context_key!(codec static DERIVED_KEY: String = "test.deserialize.derived", &DERIVED_CODEC);

#[test]
fn passes_the_already_hydrated_context_into_key_codecs() {
    let mut data = JsonObject::new();
    data.insert(BASE_KEY.name().into(), json!("left"));
    data.insert(DERIVED_KEY.name().into(), json!("right"));
    let ctx = futures::executor::block_on(deserialize_context(data)).unwrap();
    assert_eq!(ctx.require(&BASE_KEY).unwrap(), "left");
    assert_eq!(ctx.require(&DERIVED_KEY).unwrap(), "left:right");
}

struct ThrowingCodec;
impl ContextKeyCodec<String> for ThrowingCodec {
    fn serialize(&self, _value: &String) -> Result<JsonValue, BoxError> {
        Err("codec exploded".into())
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<String, BoxError>> {
        Box::pin(async move { Ok(data.as_str().unwrap_or_default().to_string()) })
    }
}
static THROWING_CODEC: ThrowingCodec = ThrowingCodec;
context_key!(codec static THROWING_KEY: String = "test.serialize.throwing", &THROWING_CODEC);

/// Minimal thread-local tracing capture (`context/serialize.test.ts` spies on `console.error`/
/// `console.warn`; adam logs through `tracing`), scoped to this file since adam-context cannot
/// depend on adam-harness's shared capture helper.
struct CaptureSubscriber {
    events: std::sync::Arc<parking_lot::Mutex<Vec<std::collections::BTreeMap<String, String>>>>,
}

struct FieldVisitor<'a>(&'a mut std::collections::BTreeMap<String, String>);

impl tracing::field::Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = std::collections::BTreeMap::new();
        event.record(&mut FieldVisitor(&mut fields));
        self.events.lock().push(fields);
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[test]
fn names_the_offending_key_when_a_codec_serialize_throws() {
    let events: std::sync::Arc<
        parking_lot::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    > = Default::default();
    let guard = tracing::subscriber::set_default(CaptureSubscriber {
        events: std::sync::Arc::clone(&events),
    });

    let mut ctx = ContextContainer::new();
    ctx.set(&THROWING_KEY, "value".into());
    let error = serialize_context(&ctx).unwrap_err();
    assert_eq!(error.message(), "codec exploded");

    drop(guard);
    let logged = events.lock().iter().any(|fields| {
        fields
            .get("message")
            .is_some_and(|line| line == "failed to serialize context key")
            && fields
                .get("key")
                .is_some_and(|key| key == "test.serialize.throwing")
    });
    assert!(logged, "{:?}", events.lock());
}

#[test]
fn warns_when_a_deserialized_key_is_not_registered() {
    let events: std::sync::Arc<
        parking_lot::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    > = Default::default();
    let guard = tracing::subscriber::set_default(CaptureSubscriber {
        events: std::sync::Arc::clone(&events),
    });

    let mut data = JsonObject::new();
    data.insert("test.unregistered.key".into(), json!("orphan"));
    futures::executor::block_on(deserialize_context(data)).unwrap();

    drop(guard);
    let logged = events.lock().iter().any(|fields| {
        fields
            .get("message")
            .is_some_and(|line| line == "dropping unknown context key during deserialization")
            && fields
                .get("key")
                .is_some_and(|key| key == "test.unregistered.key")
    });
    assert!(logged, "{:?}", events.lock());
}

#[test]
fn drops_unknown_keys_during_deserialization_and_serializes_plain_keys() {
    let mut data = JsonObject::new();
    data.insert("test.unregistered.key".into(), json!("orphan"));
    data.insert(BASE_KEY.name().into(), json!("kept"));
    let ctx = futures::executor::block_on(deserialize_context(data)).unwrap();
    assert!(!ctx.has_durable("test.unregistered.key"));
    let serialized = serialize_context(&ctx).unwrap();
    assert_eq!(
        serialized,
        json!({"test.deserialize.base": "kept"})
            .as_object()
            .cloned()
            .unwrap()
    );
}

#[test]
fn rejects_a_bundle_slot_without_a_codec() {
    let mut data = JsonObject::new();
    data.insert(BUNDLE_CONTEXT_KEY_NAME.into(), json!({"source": {}}));
    let error = futures::executor::block_on(deserialize_context(data)).unwrap_err();
    assert_eq!(
        error.message(),
        "Context key \"eve.bundle\" is missing a codec."
    );
}

#[test]
fn transient_keys_are_never_serialized() {
    let mut ctx = ContextContainer::new();
    ctx.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: Default::default(),
            parent: None,
            session_id: "s".into(),
            turn: adam_protocol::SessionTurn {
                id: "t".into(),
                sequence: 0,
            },
        },
    );
    ctx.set(&SESSION_ID_KEY, "s".into());
    let serialized = serialize_context(&ctx).unwrap();
    assert_eq!(serialized.keys().collect::<Vec<_>>(), vec!["eve.sessionId"]);
    assert!(ctx.has(&SESSION_KEY));
    ctx.clear_virtual_context();
    assert!(!ctx.has(&SESSION_KEY));
}

#[test]
fn conversation_key_codec_normalizes_legacy_values() {
    let mut data = JsonObject::new();
    data.insert(CONVERSATION_CONTEXT_KEY.name().into(), json!("garbage"));
    let ctx = futures::executor::block_on(deserialize_context(data)).unwrap();
    assert_eq!(
        ctx.require(&CONVERSATION_CONTEXT_KEY).unwrap(),
        &adam_protocol::unknown_conversation_context()
    );
}

#[test]
fn uses_step_turn_session_then_static_precedence() {
    let mut ctx = ContextContainer::new();
    ctx.set_virtual_context(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(reference("openai/static")),
    );
    assert_eq!(
        get_effective_model_selection(&ctx)
            .unwrap()
            .unwrap()
            .reference
            .id(),
        "openai/static"
    );

    ctx.set(
        &SESSION_DYNAMIC_MODEL_REFERENCE_KEY,
        Some(reference("openai/session")),
    );
    assert_eq!(
        get_effective_model_selection(&ctx)
            .unwrap()
            .unwrap()
            .reference
            .id(),
        "openai/session"
    );

    ctx.set(
        &TURN_DYNAMIC_MODEL_REFERENCE_KEY,
        Some(reference("openai/turn")),
    );
    assert_eq!(
        get_effective_model_selection(&ctx)
            .unwrap()
            .unwrap()
            .reference
            .id(),
        "openai/turn"
    );

    ctx.set_virtual_context(
        &LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY,
        Some(LiveDynamicModelSelection {
            model: None,
            reference: reference("openai/step"),
        }),
    );
    assert_eq!(
        get_effective_model_selection(&ctx)
            .unwrap()
            .unwrap()
            .reference
            .id(),
        "openai/step"
    );
}

#[test]
fn returns_none_for_a_dynamic_only_agent_without_a_selection() {
    let mut ctx = ContextContainer::new();
    ctx.set_virtual_context(&STATIC_MODEL_REFERENCE_KEY, None);
    assert_eq!(get_effective_model_selection(&ctx).unwrap(), None);
}

#[test]
fn fails_when_static_model_state_was_not_initialized() {
    assert_eq!(
        get_effective_model_selection(&ContextContainer::new())
            .unwrap_err()
            .message(),
        "Effective model resolution requires initialized static model state."
    );
}

fn resolve_ctx() -> ContextContainer {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(reference("openai/gpt-5.5")),
    );
    ctx.set(&SESSION_ID_KEY, "sess-1".into());
    ctx.set(&AUTH_KEY, None);
    ctx.set(&INITIATOR_AUTH_KEY, None);
    ctx.set(&CONTINUATION_TOKEN_KEY, "token-1".into());
    ctx
}

#[test]
fn includes_the_active_agent_model() {
    let resolve = build_resolve_context(&resolve_ctx(), vec![], None).unwrap();
    assert_eq!(
        resolve.model.as_ref().map(|m| m.id.as_str()),
        Some("openai/gpt-5.5")
    );
    assert_eq!(resolve.session.id, "sess-1");
}

#[test]
fn includes_none_before_a_model_is_selected() {
    let mut ctx = resolve_ctx();
    ctx.set(&STATIC_MODEL_REFERENCE_KEY, None);
    assert!(
        build_resolve_context(&ctx, vec![], None)
            .unwrap()
            .model
            .is_none()
    );
}

#[test]
fn includes_channel_metadata_from_the_instrumentation_key() {
    let mut ctx = resolve_ctx();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            channel_type: None,
            kind: "channel:slack".into(),
            metadata: json!({"threadTs": "1234.5678", "userId": "U123"})
                .as_object()
                .cloned()
                .unwrap(),
        },
    );
    let resolve = build_resolve_context(&ctx, vec![], Some("http".into())).unwrap();
    assert_eq!(resolve.channel.kind.as_deref(), Some("http"));
    assert_eq!(
        resolve.channel.continuation_token.as_deref(),
        Some("token-1")
    );
    assert_eq!(
        resolve.channel.metadata,
        json!({"threadTs": "1234.5678", "userId": "U123"})
            .as_object()
            .cloned()
    );
}

#[test]
fn sets_metadata_to_none_when_the_instrumentation_key_is_absent() {
    let resolve = build_resolve_context(&resolve_ctx(), vec![], Some("http".into())).unwrap();
    assert_eq!(resolve.channel.metadata, None);
}

#[test]
fn omits_continuation_token_for_an_id_only_session() {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &STATIC_MODEL_REFERENCE_KEY,
        Some(reference("openai/gpt-5.5")),
    );
    ctx.set(&SESSION_ID_KEY, "sess-1".into());
    ctx.set(&AUTH_KEY, None);
    ctx.set(&INITIATOR_AUTH_KEY, None);
    assert!(
        build_resolve_context(&ctx, vec![], None)
            .unwrap()
            .channel
            .continuation_token
            .is_none()
    );
}

#[test]
fn sets_metadata_to_empty_object_when_projection_has_no_metadata() {
    let mut ctx = resolve_ctx();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            channel_type: None,
            kind: "http".into(),
            metadata: JsonObject::new(),
        },
    );
    assert_eq!(
        build_resolve_context(&ctx, vec![], None)
            .unwrap()
            .channel
            .metadata,
        Some(JsonObject::new())
    );
}

#[test]
fn preserves_a_completed_session_dynamic_model_selection_when_a_turn_is_interrupted() {
    let original = json!({"eve.sessionId": "s"}).as_object().cloned().unwrap();
    let mut interrupted = original.clone();
    interrupted.insert(
        "eve.sessionDynamicModelReference".into(),
        json!({"id": "openai/session"}),
    );
    let preserved = preserve_serialized_session_dynamic_model_selection(&original, &interrupted);
    assert_eq!(
        preserved["eve.sessionDynamicModelReference"],
        json!({"id": "openai/session"})
    );
    assert_eq!(
        preserve_serialized_session_dynamic_model_selection(&original, &original),
        original
    );
}

#[test]
fn shared_context_values_round_trip_through_arc_types() {
    let mut ctx = ContextContainer::new();
    let value: Arc<str> = Arc::from("shared");
    ctx.set(&SESSION_ID_KEY, value.to_string());
    assert_eq!(ctx.get_cloned(&SESSION_ID_KEY).as_deref(), Some("shared"));
    assert!(ctx.delete(&SESSION_ID_KEY));
    assert!(!ctx.delete(&SESSION_ID_KEY));
}
