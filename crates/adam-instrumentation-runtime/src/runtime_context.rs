//! Per-model-call runtime context for telemetry spans (`instrumentation/runtime-context.ts`).
//!
//! Runtime context is resolved defensively: an invalid result, a reserved `eve.*` key, or a
//! destination callback that panics is warning-only and never touches the turn.

use adam_context::emission_state::HarnessEmissionState;
use adam_context::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, ChannelInstrumentationProjection, INITIATOR_AUTH_KEY,
    PARENT_SESSION_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_protocol::conversation::InstrumentationChannelKind;
use adam_protocol::session::{SessionAuthContext, SessionParent};
use adam_protocol::{JsonObject, JsonValue};
use adam_tracing::otel_declaration::{InstrumentationRuntimeContextInput, RuntimeContextResolver};

/// The JSON-isolated view of the live context one model call hands to a destination's
/// `runtime_context` callback (`InstrumentationRuntimeContextSnapshot`).
#[derive(Clone, Debug, Default)]
pub struct InstrumentationRuntimeContextSnapshot {
    pub channel: Option<ChannelInstrumentationProjection>,
    pub current_auth: Option<SessionAuthContext>,
    pub initiator_auth: Option<SessionAuthContext>,
    pub parent: Option<SessionParent>,
}

/// Takes a JSON-isolated copy of everything an authored instrumentation callback may read
/// (`snapshotInstrumentationRuntimeContext`).
///
/// The copy shares no references with runtime state, so a callback that mutates it cannot reach
/// back into the turn. Values that are not JSON-serializable are dropped (warning-only) rather
/// than failing the model call.
pub fn snapshot_instrumentation_runtime_context(
    context: Option<&ContextContainer>,
) -> InstrumentationRuntimeContextSnapshot {
    let Some(context) = context else {
        return InstrumentationRuntimeContextSnapshot::default();
    };
    let current_auth = context.get(&AUTH_KEY).and_then(|auth| auth.clone());
    InstrumentationRuntimeContextSnapshot {
        channel: snapshot_for_instrumentation(
            context.get(&CHANNEL_INSTRUMENTATION_KEY),
            "channel.instrumentation",
        ),
        initiator_auth: snapshot_for_instrumentation(
            context
                .get(&INITIATOR_AUTH_KEY)
                .and_then(|auth| auth.as_ref())
                .or(current_auth.as_ref()),
            "session.auth.initiator",
        ),
        current_auth: snapshot_for_instrumentation(current_auth.as_ref(), "session.auth.current"),
        parent: snapshot_for_instrumentation(context.get(&PARENT_SESSION_KEY), "session.parent"),
    }
}

/// `BuildTelemetryRuntimeContextInput`.
pub struct BuildTelemetryRuntimeContextInput<'a> {
    pub agent_name: Option<&'a str>,
    /// Whether the bound trace captures content; `false` withholds `model_input` from resolvers.
    pub captures_content: bool,
    pub context: Option<&'a InstrumentationRuntimeContextSnapshot>,
    pub adam_version: &'a str,
    pub emission_state: &'a HarnessEmissionState,
    pub environment: &'a str,
    /// The model call's `{ instructions, messages }`, shown to resolvers only when
    /// `captures_content` allows it.
    pub model_input: Option<&'a JsonValue>,
    pub provider_resolvers: &'a [RuntimeContextResolver],
    pub session_id: &'a str,
}

/// Builds the `includeRuntimeContext` map one model call's telemetry span carries.
///
/// Returns an empty map when no destination declared a `runtime_context` contributor: eve returns
/// `undefined` there and the harness omits the whole telemetry key, which an empty map reproduces.
pub fn build_telemetry_runtime_context(input: BuildTelemetryRuntimeContextInput<'_>) -> JsonObject {
    if input.provider_resolvers.is_empty() {
        return JsonObject::new();
    }
    let mut runtime_context = resolve_provider_runtime_context(&input);
    runtime_context.insert(
        "eve.channel.kind".into(),
        JsonValue::String(
            InstrumentationChannelKind::normalize(
                input
                    .context
                    .and_then(|c| c.channel.as_ref())
                    .map(|channel| channel.kind.as_str()),
            )
            .as_str()
            .to_string(),
        ),
    );
    runtime_context.insert(
        "eve.environment".into(),
        JsonValue::String(input.environment.to_string()),
    );
    runtime_context.insert(
        "eve.session.id".into(),
        JsonValue::String(input.session_id.to_string()),
    );
    runtime_context.insert(
        "eve.step.index".into(),
        JsonValue::String(input.emission_state.step_index.to_string()),
    );
    runtime_context.insert(
        "eve.turn.id".into(),
        JsonValue::String(input.emission_state.turn_id.clone()),
    );
    runtime_context.insert(
        "eve.turn.sequence".into(),
        JsonValue::String(input.emission_state.sequence.to_string()),
    );
    runtime_context.insert(
        "eve.version".into(),
        JsonValue::String(input.adam_version.to_string()),
    );
    runtime_context
}

/// Collects `runtime_context` contributions from every destination resolver. Failures are
/// warning-only so one destination cannot break the turn; later destinations override earlier
/// ones on key collision.
fn resolve_provider_runtime_context(input: &BuildTelemetryRuntimeContextInput<'_>) -> JsonObject {
    let mut merged = JsonObject::new();
    let channel = input.context.and_then(|c| c.channel.as_ref());
    let as_json =
        |auth: Option<&SessionAuthContext>| auth.and_then(|auth| serde_json::to_value(auth).ok());
    let withheld = serde_json::json!({ "messages": [] });
    let resolver_input = InstrumentationRuntimeContextInput {
        agent_name: input.agent_name.map(str::to_string),
        session_id: Some(input.session_id.to_string()),
        turn_id: Some(input.emission_state.turn_id.clone()),
        turn_sequence: Some(input.emission_state.sequence),
        step_index: Some(input.emission_state.step_index),
        channel_kind: Some(
            InstrumentationChannelKind::normalize(channel.map(|channel| channel.kind.as_str()))
                .as_str()
                .to_string(),
        ),
        channel_metadata: channel
            .map(|channel| channel.metadata.clone())
            .unwrap_or_default(),
        current_auth: as_json(input.context.and_then(|c| c.current_auth.as_ref())),
        initiator_auth: as_json(input.context.and_then(|c| c.initiator_auth.as_ref())),
        model_input: match input.model_input {
            Some(model_input) if input.captures_content => model_input.clone(),
            _ => withheld,
        },
    };
    for resolver in input.provider_resolvers {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| resolver(&resolver_input)));
        let Ok(Some(contributed)) = result else {
            if result.is_err() {
                tracing::warn!(
                    source = "provider.runtimeContext",
                    "instrumentation runtime context resolver failed"
                );
            }
            continue;
        };
        for (key, value) in contributed {
            if key.starts_with("eve.") {
                tracing::warn!(
                    %key,
                    source = "provider.runtimeContext",
                    "ignoring reserved instrumentation runtime context key"
                );
                continue;
            }
            merged.insert(key, value);
        }
    }
    merged
}

/// Returns a JSON-isolated deep copy of a live runtime value for handoff to an authored
/// instrumentation callback (`snapshotForInstrumentation`).
fn snapshot_for_instrumentation<T: serde::Serialize + serde::de::DeserializeOwned>(
    value: Option<&T>,
    source: &str,
) -> Option<T> {
    let value = value?;
    match serde_json::to_value(value).and_then(serde_json::from_value) {
        Ok(snapshot) => Some(snapshot),
        Err(error) => {
            tracing::warn!(%error, %source, "dropping non-serializable instrumentation snapshot");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn emission_state() -> HarnessEmissionState {
        HarnessEmissionState {
            turn_id: "turn-1".into(),
            sequence: 3,
            step_index: 2,
            ..Default::default()
        }
    }

    #[test]
    fn no_resolvers_contributes_nothing() {
        let built = build_telemetry_runtime_context(BuildTelemetryRuntimeContextInput {
            agent_name: Some("agent"),
            captures_content: false,
            model_input: None,
            context: None,
            adam_version: "0.1.0",
            emission_state: &emission_state(),
            environment: "development",
            provider_resolvers: &[],
            session_id: "s1",
        });
        assert!(built.is_empty());
    }

    #[test]
    fn reserved_keys_are_dropped_and_framework_keys_are_stamped() {
        let resolver: RuntimeContextResolver = Arc::new(|_input| {
            let mut map = JsonObject::new();
            map.insert("eve.session.id".into(), JsonValue::String("hijack".into()));
            map.insert("team".into(), JsonValue::String("platform".into()));
            Some(map)
        });
        let built = build_telemetry_runtime_context(BuildTelemetryRuntimeContextInput {
            agent_name: Some("agent"),
            captures_content: false,
            model_input: None,
            context: None,
            adam_version: "0.1.0",
            emission_state: &emission_state(),
            environment: "development",
            provider_resolvers: &[resolver],
            session_id: "s1",
        });
        assert_eq!(
            built.get("team").and_then(JsonValue::as_str),
            Some("platform")
        );
        assert_eq!(
            built.get("eve.session.id").and_then(JsonValue::as_str),
            Some("s1")
        );
        assert_eq!(
            built.get("eve.turn.id").and_then(JsonValue::as_str),
            Some("turn-1")
        );
        assert_eq!(
            built.get("eve.turn.sequence").and_then(JsonValue::as_str),
            Some("3")
        );
        assert_eq!(
            built.get("eve.channel.kind").and_then(JsonValue::as_str),
            Some("unknown")
        );
    }

    #[test]
    fn an_empty_container_snapshots_to_nothing() {
        let container = ContextContainer::new();
        let snapshot = snapshot_instrumentation_runtime_context(Some(&container));
        assert!(snapshot.channel.is_none());
        assert!(snapshot.current_auth.is_none());
        assert!(snapshot.parent.is_none());
    }
}
