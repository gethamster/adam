//! Runtime-owned adapter registry (`runtime/channels/registry.ts`).

use std::collections::{HashMap, HashSet};

use adam_protocol::JsonValue;

use crate::BoxError;
use crate::activity_renderer::copy_channel_activity_presentation;
use crate::adapter::ChannelAdapter;
use crate::http_adapter::http_adapter;
use crate::resolved::ResolvedChannelDefinition;
use crate::schedule::schedule_adapter;

/// Registry of adapter configs keyed by adapter kind. Used to rebuild adapter instances (with
/// behavior functions) after workflow step boundaries.
#[derive(Clone, Debug, Default)]
pub struct RuntimeAdapterRegistry {
    pub adapters_by_kind: HashMap<String, ChannelAdapter>,
}

/// Error raised while building a runtime registry (`RuntimeRegistryError`).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct RuntimeRegistryError {
    pub registry: &'static str,
    pub message: String,
    pub entry_name: String,
    pub logical_path: Option<String>,
    pub source_id: Option<String>,
}

/// Framework-provided adapter configs that cannot be shadowed with route-authored behavior:
/// `http` and `schedule`. The subagent adapter is registered by `adam-subagents` through
/// [`create_runtime_adapter_registry`]'s `framework_adapters`.
pub fn default_framework_adapters() -> Vec<ChannelAdapter> {
    vec![http_adapter(), schedule_adapter()]
}

/// Builds the runtime-owned adapter registry from framework adapters plus any custom adapters
/// declared on resolved route definitions. Route-declared adapters may share framework kinds
/// only as pass-throughs.
pub fn create_runtime_adapter_registry(
    framework_adapters: &[ChannelAdapter],
    channels: &[ResolvedChannelDefinition],
) -> Result<RuntimeAdapterRegistry, RuntimeRegistryError> {
    let mut adapters_by_kind = HashMap::new();
    let mut framework_kinds = HashSet::new();

    for adapter in framework_adapters {
        let kind = require_adapter_kind(adapter, None)?;
        framework_kinds.insert(kind.clone());
        adapters_by_kind.insert(kind, adapter.clone());
    }

    for channel in channels {
        let Some(adapter) = &channel.adapter else {
            continue;
        };
        let kind = require_adapter_kind(adapter, Some(channel))?;
        if framework_kinds.contains(&kind) {
            if adapter.carries_behavior() {
                return Err(RuntimeRegistryError {
                    registry: "adapter",
                    message: format!(
                        "Channel adapter kind \"{kind}\" is reserved by the framework. A route-declared adapter may share a framework kind only as a pass-through with no `deliver` hook, event handlers, `attachments` resolver, or `createAdapterContext` factory. Use a custom `kind` to add channel-specific behavior."
                    ),
                    entry_name: kind,
                    logical_path: Some(channel.logical_path.clone()),
                    source_id: Some(channel.source_id.clone()),
                });
            }
            continue;
        }
        adapters_by_kind.insert(kind, adapter.clone());
    }

    Ok(RuntimeAdapterRegistry { adapters_by_kind })
}

/// Rehydrates one serialized adapter (`{ kind, state }`) from the registry: looks up the config
/// by kind and merges the serialized state onto it.
pub fn deserialize_runtime_adapter(
    registry: &RuntimeAdapterRegistry,
    data: &JsonValue,
) -> Result<ChannelAdapter, BoxError> {
    let kind = data
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let Some(config) = registry.adapters_by_kind.get(kind) else {
        return Err(format!(
            "Unknown adapter kind: \"{kind}\". Declare the adapter on the route that starts this session so the runtime can rehydrate it."
        )
        .into());
    };
    let state = match data.get("state") {
        Some(JsonValue::Object(state)) => state.clone(),
        _ => Default::default(),
    };
    let mut rehydrated = config.merge_state(&state);
    copy_channel_activity_presentation(config, &mut rehydrated);
    Ok(rehydrated)
}

fn require_adapter_kind(
    adapter: &ChannelAdapter,
    location: Option<&ResolvedChannelDefinition>,
) -> Result<String, RuntimeRegistryError> {
    if adapter.kind.is_empty() {
        return Err(RuntimeRegistryError {
            registry: "adapter",
            message: "Adapters must declare a non-empty `kind` field.".into(),
            entry_name: "unknown".into(),
            logical_path: location.map(|l| l.logical_path.clone()),
            source_id: location.map(|l| l.source_id.clone()),
        });
    }
    Ok(adapter.kind.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolved::framework_channel_definition;
    use crate::routes::route_handler;
    use adam_definitions::channel::ChannelRouteMethod;

    fn channel_with(adapter: ChannelAdapter) -> ResolvedChannelDefinition {
        let mut channel = framework_channel_definition(
            "slack",
            ChannelRouteMethod::Post,
            "/slack/events",
            route_handler(|_, _| async {
                Ok(crate::http::ChannelResponse::new(http::StatusCode::OK))
            }),
            "channels/slack",
            "src-1",
        );
        channel.adapter = Some(adapter);
        channel
    }

    #[test]
    fn registers_framework_and_authored_adapters() {
        let custom = ChannelAdapter::bare("channel:slack");
        let registry =
            create_runtime_adapter_registry(&default_framework_adapters(), &[channel_with(custom)])
                .unwrap();
        assert!(registry.adapters_by_kind.contains_key("http"));
        assert!(registry.adapters_by_kind.contains_key("schedule"));
        assert!(registry.adapters_by_kind.contains_key("channel:slack"));

        let rehydrated = deserialize_runtime_adapter(
            &registry,
            &serde_json::json!({ "kind": "channel:slack", "state": { "ts": "1" } }),
        )
        .unwrap();
        assert_eq!(rehydrated.state.unwrap()["ts"], "1");
        let error = deserialize_runtime_adapter(&registry, &serde_json::json!({ "kind": "nope" }))
            .unwrap_err()
            .to_string();
        assert!(error.starts_with("Unknown adapter kind: \"nope\"."));
    }

    #[test]
    fn restores_missing_seed_fields_while_stored_values_replace_top_level_defaults() {
        let config = ChannelAdapter::bare("channel:state").with_state(
            serde_json::json!({
                "addedLater": "default", "mode": "seed",
                "nested": {"first": "seed", "second": "seed"},
                "items": ["seed"], "cleared": "seed",
                "flag": true, "count": 7, "label": "seed"
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        let registry =
            create_runtime_adapter_registry(&[], &[channel_with(config.clone())]).unwrap();
        let restored = deserialize_runtime_adapter(
            &registry,
            &serde_json::json!({"kind": "channel:state", "state": {
                "mode": "stored", "nested": {"first": "stored"}, "items": [],
                "cleared": null, "flag": false, "count": 0, "label": "", "extra": null
            }}),
        )
        .unwrap();

        assert_eq!(
            restored.state.as_ref().unwrap(),
            serde_json::json!({
                "addedLater": "default", "mode": "stored", "nested": {"first": "stored"},
                "items": [], "cleared": null, "flag": false, "count": 0, "label": "",
                "extra": null
            })
            .as_object()
            .unwrap()
        );
        assert!(std::sync::Arc::ptr_eq(&restored.behavior, &config.behavior));
    }

    #[test]
    fn restoring_an_adapter_without_a_seed_preserves_its_stored_state() {
        let registry = create_runtime_adapter_registry(
            &[],
            &[channel_with(ChannelAdapter::bare("channel:state"))],
        )
        .unwrap();
        let serialized = serde_json::json!({
            "kind": "channel:state", "state": {"mode": "stored", "cleared": null}
        });
        let restored = deserialize_runtime_adapter(&registry, &serialized).unwrap();

        assert_eq!(
            restored.state.as_ref().unwrap(),
            serialized["state"].as_object().unwrap()
        );
    }

    #[test]
    fn a_json_boundary_restores_deleted_seed_fields_but_preserves_explicit_null() {
        let config = ChannelAdapter::bare("channel:state").with_state(
            serde_json::json!({"cursor": "default", "cleared": "default"})
                .as_object()
                .unwrap()
                .clone(),
        );
        let registry = create_runtime_adapter_registry(&[], &[channel_with(config)]).unwrap();
        let restored = deserialize_runtime_adapter(
            &registry,
            &serde_json::json!({"kind": "channel:state", "state": {}}),
        )
        .unwrap();
        let live = restored.with_state(
            serde_json::json!({"cleared": null})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(!live.state.as_ref().unwrap().contains_key("cursor"));
        let serialized = serde_json::to_string(&live.serialize()).unwrap();
        let next =
            deserialize_runtime_adapter(&registry, &serde_json::from_str(&serialized).unwrap())
                .unwrap();

        assert_eq!(
            next.state.unwrap(),
            serde_json::json!({"cursor": "default", "cleared": null})
                .as_object()
                .unwrap()
                .clone()
        );
    }

    #[test]
    fn restored_nested_defaults_are_independent_of_the_seed_and_other_sessions() {
        let seed = serde_json::json!({"nested": {"items": []}});
        let config =
            ChannelAdapter::bare("channel:state").with_state(seed.as_object().unwrap().clone());
        let registry = create_runtime_adapter_registry(&[], &[channel_with(config)]).unwrap();
        let serialized = serde_json::json!({"kind": "channel:state", "state": {}});
        let mut first = deserialize_runtime_adapter(&registry, &serialized).unwrap();
        first.state.as_mut().unwrap().get_mut("nested").unwrap()["items"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!("changed"));
        let second = deserialize_runtime_adapter(&registry, &serialized).unwrap();

        assert_eq!(second.state.as_ref().unwrap(), seed.as_object().unwrap());
        assert_eq!(
            registry.adapters_by_kind["channel:state"]
                .state
                .as_ref()
                .unwrap(),
            seed.as_object().unwrap()
        );
    }

    #[test]
    fn framework_kinds_cannot_be_shadowed_with_behavior() {
        struct Behaves;
        impl crate::adapter::AdapterBehavior for Behaves {
            fn has_deliver(&self) -> bool {
                true
            }
        }
        let shadow = ChannelAdapter::new("http", None, std::sync::Arc::new(Behaves));
        let error =
            create_runtime_adapter_registry(&default_framework_adapters(), &[channel_with(shadow)])
                .unwrap_err();
        assert!(error.message.contains("reserved by the framework"));
        assert_eq!(error.logical_path.as_deref(), Some("channels/slack"));

        let pass_through = ChannelAdapter::bare("http");
        assert!(
            create_runtime_adapter_registry(
                &default_framework_adapters(),
                &[channel_with(pass_through)]
            )
            .is_ok()
        );

        let empty = ChannelAdapter::bare("");
        let error =
            create_runtime_adapter_registry(&default_framework_adapters(), &[channel_with(empty)])
                .unwrap_err();
        assert_eq!(
            error.message,
            "Adapters must declare a non-empty `kind` field."
        );
    }
}
