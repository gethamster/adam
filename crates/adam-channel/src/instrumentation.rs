//! Channel instrumentation projection (`channel/instrumentation.ts`, `internal/instrumentation.ts`).

pub use adam_context::keys::ChannelInstrumentationProjection;
use adam_protocol::{InstrumentationChannelKind, JsonObject, JsonValue};

use crate::adapter::ChannelAdapter;

/// Inputs for [`build_channel_instrumentation_projection`].
pub struct ChannelInstrumentationInput<'a> {
    pub adapter: &'a ChannelAdapter,
    pub channel_name: Option<&'a str>,
    pub existing_kind: Option<&'a str>,
}

/// Builds the observability projection stored under `eve.channelInstrumentation`.
pub fn build_channel_instrumentation_projection(
    input: ChannelInstrumentationInput<'_>,
) -> ChannelInstrumentationProjection {
    ChannelInstrumentationProjection {
        channel_type: Some(input.adapter.kind.clone()),
        kind: resolve_kind(&input),
        metadata: resolve_metadata(input.adapter),
    }
}

fn resolve_kind(input: &ChannelInstrumentationInput<'_>) -> String {
    if let Some(existing) = input.existing_kind {
        return existing.to_string();
    }
    if let Some(name) = input.channel_name
        && !name.is_empty()
    {
        return format!("channel:{name}");
    }
    let adapter_kind = &input.adapter.kind;
    if InstrumentationChannelKind::is_valid(adapter_kind) {
        adapter_kind.clone()
    } else {
        format!("channel:{adapter_kind}")
    }
}

fn resolve_metadata(adapter: &ChannelAdapter) -> JsonObject {
    let Some(project) = adapter.instrumentation().metadata else {
        return JsonObject::new();
    };
    let projection =
        resolve_instrumentation_projection(|| project(adapter.state.as_ref()), &adapter.kind);
    let mut metadata = projection.unwrap_or_default();
    metadata.remove("audience");
    metadata
}

/// Invokes a user-authored instrumentation projector defensively
/// (`resolveInstrumentationProjection`). Every rejection path is warning-only.
pub fn resolve_instrumentation_projection(
    invoke: impl FnOnce() -> Result<JsonValue, crate::BoxError>,
    source: &str,
) -> Option<JsonObject> {
    let result = match invoke() {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(source, error = %error, "ignoring instrumentation projection after projector failure");
            return None;
        }
    };
    match result {
        JsonValue::Null => None,
        JsonValue::Object(object) => {
            if object.values().any(is_outside_json_contract) {
                tracing::warn!(
                    source,
                    "ignoring instrumentation projection because it is outside the JSON contract"
                );
                return None;
            }
            Some(object)
        }
        _ => {
            tracing::warn!(
                source,
                "ignoring instrumentation projection because it is not a record"
            );
            None
        }
    }
}

fn is_outside_json_contract(value: &JsonValue) -> bool {
    match value {
        JsonValue::Number(number) => number.as_f64().is_some_and(|n| !n.is_finite()),
        JsonValue::Array(items) => items.iter().any(is_outside_json_contract),
        JsonValue::Object(object) => object.values().any(is_outside_json_contract),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn projects_kind_and_metadata() {
        let adapter = ChannelAdapter::bare("http");
        let projection = build_channel_instrumentation_projection(ChannelInstrumentationInput {
            adapter: &adapter,
            channel_name: None,
            existing_kind: None,
        });
        assert_eq!(projection.kind, "http");
        assert_eq!(projection.channel_type.as_deref(), Some("http"));
        assert!(projection.metadata.is_empty());

        let named = build_channel_instrumentation_projection(ChannelInstrumentationInput {
            adapter: &adapter,
            channel_name: Some("slack"),
            existing_kind: None,
        });
        assert_eq!(named.kind, "channel:slack");

        let custom = ChannelAdapter::bare("custom");
        let projection = build_channel_instrumentation_projection(ChannelInstrumentationInput {
            adapter: &custom,
            channel_name: None,
            existing_kind: None,
        });
        assert_eq!(projection.kind, "channel:custom");

        struct Meta;
        impl crate::adapter::AdapterBehavior for Meta {
            fn instrumentation(&self) -> crate::adapter::AdapterInstrumentation {
                crate::adapter::AdapterInstrumentation {
                    metadata: Some(Arc::new(|_| {
                        Ok(serde_json::json!({ "team": "T1", "audience": "public" }))
                    })),
                    audience: None,
                }
            }
        }
        let with_meta = ChannelAdapter::new("slack", Some(JsonObject::new()), Arc::new(Meta));
        let projection = build_channel_instrumentation_projection(ChannelInstrumentationInput {
            adapter: &with_meta,
            channel_name: None,
            existing_kind: Some("channel:slack"),
        });
        assert_eq!(projection.kind, "channel:slack");
        assert_eq!(projection.metadata.get("team").unwrap(), "T1");
        assert!(projection.metadata.get("audience").is_none());
    }
}

#[cfg(test)]
#[path = "instrumentation_tests.rs"]
mod eve_instrumentation_tests;

#[cfg(test)]
#[path = "instrumentation_eve_tests.rs"]
mod eve_tests;
