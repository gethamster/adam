//! Runtime-tier context keys whose codecs call back into the runtime
//! (`runtime/sessions/runtime-context-keys.ts`, `context/serialize.test.ts`).

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::registry::deserialize_runtime_adapter;
use adam_context::key::{ContextKeyCodec, ContextReader, ContextReaderExt};
use adam_context::key_names::{BUNDLE_CONTEXT_KEY_NAME, CHANNEL_CONTEXT_KEY_NAME};
use adam_context::{ContextKey, context_key};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

use crate::artifacts_source::{
    DurableCompiledArtifactsSource, resolve_durable_compiled_artifacts_source,
    serialize_durable_compiled_artifacts_source,
};
use crate::compiled_agent_cache::{CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle};

/// Compiled bundle on the durable context.
pub type CompiledBundle = Arc<CompiledRuntimeAgentBundle>;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SerializedBundle {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node_id: Option<String>,
    source: DurableCompiledArtifactsSource,
}

struct BundleCodec;

impl ContextKeyCodec<CompiledBundle> for BundleCodec {
    fn state_mounts(
        &self,
        bundle: &CompiledBundle,
    ) -> Result<Vec<adam_context::state_layout::StateMount>, BoxError> {
        let manifest = crate::loaders::load_compiled_manifest(
            &crate::runtime_session::get_active_runtime_session(),
            &bundle.compiled_artifacts_source,
        )?;
        Ok(std::iter::once((
            adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID,
            &manifest.node.resources,
        ))
        .chain(
            manifest
                .subagents
                .iter()
                .map(|node| (node.node_id.as_str(), node.resources())),
        )
        .flat_map(|(node_id, resources)| {
            resources.extension_mounts.iter().map(move |mount| {
                adam_context::state_layout::StateMount {
                    mount_id: adam_context::state::state_mount_id(
                        node_id,
                        &mount.mount_logical_path,
                    ),
                    legacy_namespace: mount.package_namespace.clone(),
                }
            })
        })
        .collect())
    }

    fn serialize(&self, bundle: &CompiledBundle) -> Result<JsonValue, BoxError> {
        Ok(serde_json::to_value(SerializedBundle {
            node_id: bundle.node_id.clone(),
            source: serialize_durable_compiled_artifacts_source(&bundle.compiled_artifacts_source),
        })?)
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<CompiledBundle, BoxError>> {
        Box::pin(async move {
            let serialized: SerializedBundle = serde_json::from_value(data)?;
            let source = resolve_durable_compiled_artifacts_source(&serialized.source)?;
            get_compiled_runtime_agent_bundle(&source, serialized.node_id.as_deref()).await
        })
    }
}

static BUNDLE_CODEC: BundleCodec = BundleCodec;

context_key!(
    codec
    /// The compiled runtime bundle: serialized as its artifact source + node id, rehydrated from
    /// the bundle cache.
    pub static BUNDLE_KEY: CompiledBundle = BUNDLE_CONTEXT_KEY_NAME, &BUNDLE_CODEC
);

struct ChannelCodec;

impl ContextKeyCodec<ChannelAdapter> for ChannelCodec {
    fn serialize(&self, adapter: &ChannelAdapter) -> Result<JsonValue, BoxError> {
        Ok(serde_json::to_value(adapter.serialize())?)
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<ChannelAdapter, BoxError>> {
        Box::pin(async move {
            let Some(bundle) = ctx.get(&BUNDLE_KEY) else {
                return Err("Cannot deserialize \"eve.channel\" before \"eve.bundle\". The runtime bundle must be present in context.".into());
            };
            deserialize_runtime_adapter(&bundle.adapter_registry, &data)
        })
    }
}

static CHANNEL_CODEC: ChannelCodec = ChannelCodec;

context_key!(
    codec
    /// The active channel adapter: `{ kind, state }` on the wire, behavior re-attached from the
    /// bundle's adapter registry.
    pub static CHANNEL_KEY: ChannelAdapter = CHANNEL_CONTEXT_KEY_NAME, &CHANNEL_CODEC
);

/// Typed handle for reading the bundle key without importing the key statics.
pub fn bundle_key() -> &'static ContextKey<CompiledBundle> {
    &BUNDLE_KEY
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::ContextContainer;
    use serde_json::json;

    /// `context/serialize.test.ts` "deserializes adapters when the bundle registry is present in
    /// context": `ChannelKey`'s codec rehydrates an adapter from the bundle's adapter registry.
    #[test]
    fn deserializes_adapters_when_the_bundle_registry_is_present_in_context() {
        let mut ctx = ContextContainer::new();
        ctx.set(
            &BUNDLE_KEY,
            Arc::new(crate::lifecycles::test_support::minimal_compiled_bundle()),
        );

        let adapter = futures::executor::block_on(
            CHANNEL_CODEC.deserialize(json!({"kind": "http", "state": {}}), &ctx),
        )
        .unwrap();

        assert_eq!(adapter.kind, "http");
    }

    #[test]
    fn channel_codec_restores_current_seed_fields_for_sparse_serialized_state() {
        let config = ChannelAdapter::bare("channel:state").with_state(
            json!({"addedLater": "default", "mode": "seed", "cleared": "seed"})
                .as_object()
                .unwrap()
                .clone(),
        );
        let bundle = CompiledRuntimeAgentBundle {
            adapter_registry: Arc::new(adam_channel::registry::RuntimeAdapterRegistry {
                adapters_by_kind: [(config.kind.clone(), config)].into(),
            }),
            ..crate::lifecycles::test_support::minimal_compiled_bundle()
        };
        let mut ctx = ContextContainer::new();
        ctx.set(&BUNDLE_KEY, Arc::new(bundle));
        let serialized = serde_json::to_string(&json!({
            "kind": "channel:state", "state": {"mode": "stored", "cleared": null}
        }))
        .unwrap();
        let adapter = futures::executor::block_on(
            CHANNEL_CODEC.deserialize(serde_json::from_str(&serialized).unwrap(), &ctx),
        )
        .unwrap();
        let channel = adam_channel::adapter_context::build_adapter_context(
            &adapter,
            adam_context::share(ctx),
        );

        assert_eq!(
            channel.state_snapshot(),
            json!({"addedLater": "default", "mode": "stored", "cleared": null})
                .as_object()
                .unwrap()
                .clone()
        );
    }
}
