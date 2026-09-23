//! 1:1 ports of eve's `instrumentation/runtime-context.test.ts`.
//!
//! eve returns `undefined` where adam returns an empty map (the harness omits the telemetry key
//! either way). The resolver input is an owned [`InstrumentationRuntimeContextInput`], so the
//! snapshot case checks that mutating the live values after the call cannot reach what the
//! resolver captured.

use std::sync::Arc;

use adam_context::ContextContainer;
use adam_context::emission_state::HarnessEmissionState;
use adam_context::keys::{AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, ChannelInstrumentationProjection};
use adam_protocol::session::SessionAuthContext;
use adam_protocol::{JsonObject, JsonValue};
use adam_tracing::otel_declaration::{InstrumentationRuntimeContextInput, RuntimeContextResolver};
use parking_lot::Mutex;
use serde_json::json;

use crate::runtime_context::*;

fn emission_state() -> HarnessEmissionState {
    HarnessEmissionState {
        session_started: true,
        sequence: 2,
        step_index: 1,
        turn_id: "turn_2".into(),
        ..Default::default()
    }
}

fn messages() -> JsonValue {
    json!([{ "content": "hello", "role": "user" }])
}

fn framework_keys() -> JsonObject {
    let JsonValue::Object(keys) = json!({
        "eve.channel.kind": "unknown",
        "eve.environment": "test",
        "eve.session.id": "test-session",
        "eve.step.index": "1",
        "eve.turn.id": "turn_2",
        "eve.turn.sequence": "2",
        "eve.version": "0.0.0-test",
    }) else {
        unreachable!()
    };
    keys
}

fn with(extra: JsonValue) -> JsonObject {
    let mut keys = framework_keys();
    keys.extend(extra.as_object().expect("object").clone());
    keys
}

fn build_in(
    ctx: Option<&ContextContainer>,
    captures_content: bool,
    resolvers: &[RuntimeContextResolver],
) -> JsonObject {
    let snapshot = snapshot_instrumentation_runtime_context(ctx);
    let model_input = json!({ "messages": messages() });
    build_telemetry_runtime_context(BuildTelemetryRuntimeContextInput {
        agent_name: None,
        captures_content,
        context: Some(&snapshot),
        adam_version: "0.0.0-test",
        emission_state: &emission_state(),
        environment: "test",
        model_input: Some(&model_input),
        provider_resolvers: resolvers,
        session_id: "test-session",
    })
}

fn build(resolvers: &[RuntimeContextResolver]) -> JsonObject {
    build_in(None, false, resolvers)
}

fn resolver(
    f: impl Fn(&InstrumentationRuntimeContextInput) -> Option<JsonObject> + Send + Sync + 'static,
) -> RuntimeContextResolver {
    Arc::new(f)
}

fn returns(value: JsonValue) -> RuntimeContextResolver {
    resolver(move |_| value.as_object().cloned())
}

fn capturing() -> (
    Arc<Mutex<Option<InstrumentationRuntimeContextInput>>>,
    RuntimeContextResolver,
) {
    let captured: Arc<Mutex<Option<InstrumentationRuntimeContextInput>>> = Arc::default();
    let sink = captured.clone();
    (
        captured,
        resolver(move |input| {
            *sink.lock() = Some(input.clone());
            Some(JsonObject::new())
        }),
    )
}

fn channel(kind: &str, metadata: JsonValue) -> ChannelInstrumentationProjection {
    ChannelInstrumentationProjection {
        channel_type: None,
        kind: kind.into(),
        metadata: metadata.as_object().expect("object").clone(),
    }
}

#[test]
fn returns_undefined_when_no_instrumentation_is_authored() {
    assert!(build(&[]).is_empty());
}

#[test]
fn emits_framework_identifiers_when_no_resolver_is_configured() {
    assert_eq!(build(&[resolver(|_| None)]), framework_keys());
}

#[test]
fn reflects_the_active_channel_kind_and_exposes_channel_metadata_to_the_resolver() {
    let support = resolver(|input| {
        if input.channel_kind.as_deref() != Some("channel:support") {
            return None;
        }
        let user = input
            .channel_metadata
            .get("triggeringUserId")
            .and_then(JsonValue::as_str)
            .unwrap_or("");
        json!({ "slack.user_id": user }).as_object().cloned()
    });
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        channel("channel:support", json!({ "triggeringUserId": "U999" })),
    );
    let runtime_context = build_in(Some(&ctx), false, &[support]);
    assert_eq!(runtime_context["eve.channel.kind"], "channel:support");
    assert_eq!(runtime_context["slack.user_id"], "U999");
}

#[test]
fn withholds_model_content_from_hosted_unknown_audience_resolvers() {
    let (captured, capture) = capturing();
    build(&[capture]);
    assert_eq!(
        captured.lock().as_ref().expect("resolver ran").model_input,
        json!({ "messages": [] })
    );
}

#[test]
fn exposes_model_content_when_worker_controls_allow_it() {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        channel("channel:public", json!({ "audience": "public" })),
    );
    let (captured, capture) = capturing();
    build_in(Some(&ctx), true, &[capture]);
    assert_eq!(
        captured.lock().as_ref().expect("resolver ran").model_input["messages"],
        messages()
    );
}

#[test]
fn snapshots_resolver_input_so_mutating_live_context_cannot_change_it() {
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        channel(
            "channel:support",
            json!({ "nested": { "value": "original" }, "triggeringUserId": "U999" }),
        ),
    );
    let auth: SessionAuthContext = serde_json::from_value(json!({
        "attributes": { "roles": ["admin"] },
        "authenticator": "jwt",
        "principalId": "user-current",
        "principalType": "user",
    }))
    .expect("auth");
    ctx.set(&AUTH_KEY, Some(auth));
    let (captured, capture) = capturing();
    build_in(Some(&ctx), false, &[capture]);

    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        channel(
            "channel:support",
            json!({ "nested": { "value": "mutated" } }),
        ),
    );
    ctx.set(&AUTH_KEY, None);

    let captured = captured.lock();
    let captured = captured.as_ref().expect("resolver ran");
    assert_eq!(
        captured.current_auth.as_ref().expect("current auth")["attributes"]["roles"],
        json!(["admin"])
    );
    assert_eq!(captured.channel_kind.as_deref(), Some("channel:support"));
    assert_eq!(
        captured.channel_metadata["nested"],
        json!({ "value": "original" })
    );
}

// runtimeContext resolvers

#[test]
fn emits_framework_keys_when_a_resolver_returns_undefined() {
    assert_eq!(build(&[resolver(|_| None)]), framework_keys());
}

#[test]
fn merges_a_single_resolver_beneath_framework_keys() {
    assert_eq!(
        build(&[returns(json!({ "team": "platform" }))]),
        with(json!({ "team": "platform" }))
    );
}

#[test]
fn merges_multiple_resolvers_later_ones_overriding_earlier() {
    assert_eq!(
        build(&[
            returns(json!({ "env": "prod", "team": "a" })),
            returns(json!({ "team": "b" })),
        ]),
        with(json!({ "env": "prod", "team": "b" }))
    );
}

#[test]
fn drops_reserved_eve_keys_from_resolver_results() {
    assert_eq!(
        build(&[returns(
            json!({ "eve.session.id": "override", "team": "platform" })
        )]),
        with(json!({ "team": "platform" }))
    );
}

#[test]
fn continues_when_a_resolver_throws() {
    let failing = resolver(|_| panic!("boom"));
    assert_eq!(
        build(&[failing, returns(json!({ "team": "platform" }))]),
        with(json!({ "team": "platform" }))
    );
}

#[test]
fn returns_undefined_when_no_resolvers_are_configured() {
    assert!(build(&[]).is_empty());
}
