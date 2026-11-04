//! Port of eve's `runtime/agent/resolve-model.test.ts` ("dynamic runtime model resolution").
//!
//! eve's `vi.fn` catalog is [`CountingCatalog`]; `vi.stubEnv("EVE_MOCK_AUTHORED_MODELS", "1")` is
//! the resolver's [`EnvCredentials::mock_authored_models`] seam (what `EnvCredentials::from_env`
//! reads the variable into). eve's `vi.spyOn(Date, "now")` pins the clock at 2 000 ms; the expired
//! entry here expires at 1 999 ms, which the real clock is always past.
//!
//! Adapted (type-enforced): "rejects invalid reasoning before resolving model metadata" —
//! [`ModelSelection::reasoning`] is the typed [`Reasoning`] enum, so `"maximum"` cannot be
//! returned; and the first two rows of "rejects missing, malformed, and unknown selections" (a
//! `null` selection and an unknown `contextWindowTokens` key) are likewise unrepresentable in
//! [`ModelSelection`]. The third row (an uncatalogued model) is ported.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_compiler::namespace::ModuleNamespace;
use adam_context::keys::{CachedModelMetadata, RUNTIME_MODEL_METADATA_CACHE_KEY};
use adam_context::{ContextContainer, deserialize_context, serialize_context, share};
use adam_definitions::agent::{AgentDefinition, ModelOptions, Reasoning};
use adam_definitions::dynamic::{
    DynamicEvent, DynamicResolveContext, ResolveChannelInfo, ResolveModelRef, ResolveSessionInfo,
};
use adam_model::ModelResult;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_protocol::{JsonObject, ModelMessage};
use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::lifecycles::test_support::{dynamic_definition, model_reference, source};

/// eve's `createCatalog(result)`: every lookup answers `result` and is counted.
struct CountingCatalog {
    result: Option<RuntimeModelMetadata>,
    gateway_calls: AtomicUsize,
    provider_calls: Mutex<Vec<(String, String)>>,
    /// eve's `mockRejectedValueOnce(new Error("catalog unavailable"))`.
    fail_next: AtomicBool,
}

impl CountingCatalog {
    fn new() -> Self {
        Self::answering(Some(RuntimeModelMetadata {
            context_window_tokens: 256_000,
            max_output_tokens: Some(32_000),
            resolved_model_id: "openai/gpt-5.5".into(),
        }))
    }

    fn answering(result: Option<RuntimeModelMetadata>) -> Self {
        Self {
            result,
            gateway_calls: AtomicUsize::new(0),
            provider_calls: Mutex::new(Vec::new()),
            fail_next: AtomicBool::new(false),
        }
    }

    fn gateway_calls(&self) -> usize {
        self.gateway_calls.load(Ordering::SeqCst)
    }
}

impl RuntimeModelCatalog for CountingCatalog {
    fn get_by_gateway_id(
        &self,
        _model_id: &str,
    ) -> adam_definitions::BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        self.gateway_calls.fetch_add(1, Ordering::SeqCst);
        let fail = self.fail_next.swap(false, Ordering::SeqCst);
        let result = self.result.clone();
        Box::pin(async move {
            if fail {
                return Err(ModelError::config("catalog unavailable"));
            }
            Ok(result)
        })
    }

    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> adam_definitions::BoxFuture<'_, ModelResult<Option<RuntimeModelMetadata>>> {
        self.provider_calls
            .lock()
            .push((provider.to_string(), provider_model_id.to_string()));
        let result = self.result.clone();
        Box::pin(async move { Ok(result) })
    }
}

/// eve's `createLanguageModel(provider, modelId)`.
fn language_model(provider: &str, model_id: &str) -> ModelInstance {
    ModelInstance {
        provider: provider.into(),
        model_id: model_id.into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    }
}

fn selection(model: StaticModel) -> ModelSelection {
    ModelSelection::from(model)
}

fn id(model: &str) -> ModelSelection {
    selection(StaticModel::Id(model.into()))
}

fn state() -> SharedContext {
    share(ContextContainer::default())
}

/// eve: "retains reasoning for a %s selection" (`gateway` and `provider`).
#[tokio::test]
async fn retains_reasoning_for_a_s_selection() {
    for kind in ["gateway", "provider"] {
        let model = if kind == "gateway" {
            StaticModel::Id("openai/gpt-5.5".into())
        } else {
            StaticModel::Instance(language_model("openai.responses", "gpt-5.5"))
        };
        let durability = if kind == "gateway" {
            SelectionDurability::Durable
        } else {
            SelectionDurability::Live
        };
        let result = resolve_runtime_model_selection(
            &CountingCatalog::new(),
            durability,
            ModelSelection {
                model: model.clone(),
                reasoning: Some(Reasoning::Low),
                model_context_window_tokens: Some(128_000),
                model_options: None,
            },
            &state(),
        )
        .await
        .unwrap();
        assert_eq!(result.reference.reasoning, Some(Reasoning::Low), "{kind}");
        if let StaticModel::Instance(instance) = model {
            assert_eq!(result.model, Some(instance));
        }
    }
}

/// eve: "does not resolve a source-free eve mock model without the test seam".
#[tokio::test]
async fn does_not_resolve_a_source_free_eve_mock_model_without_the_test_seam() {
    let resolver = DefaultModelResolver::new(EnvCredentials::default());
    let resolved = resolve_runtime_model_reference(
        &resolver,
        &model_reference("eve-mock/dynamic-subagent"),
        None,
    )
    .await;
    if let Ok(model) = resolved {
        assert_ne!(
            model.provider(),
            adam_model::mock_authored::MOCK_RUNTIME_MODEL_PROVIDER
        );
    }
}

/// eve: "resolves a source-free eve mock model through the explicit test seam".
#[tokio::test]
async fn resolves_a_source_free_eve_mock_model_through_the_explicit_test_seam() {
    let resolver = DefaultModelResolver::new(EnvCredentials {
        mock_authored_models: true,
        ..Default::default()
    });
    let model = resolve_runtime_model_reference(
        &resolver,
        &model_reference("eve-mock/dynamic-subagent"),
        None,
    )
    .await
    .expect("a mock model instance");
    assert_eq!(model.provider(), "eve-runtime-mock");
    assert_eq!(model.model_id(), "eve-mock/dynamic-subagent");
}

/// eve: "loads resolver-only definitions and normalizes explicit metadata".
#[tokio::test]
async fn loads_resolver_only_definitions_and_normalizes_explicit_metadata() {
    let agent_source = source("agent.rs");
    let definition = dynamic_definition::<ModelSelection>(
        &[DynamicEvent::SessionStarted],
        |_event, ctx: DynamicResolveContext| {
            let model = if ctx.channel.kind.as_deref() == Some("slack") {
                "openai/gpt-5.5-mini"
            } else {
                "openai/gpt-5.5"
            };
            let mut gateway = JsonObject::new();
            gateway.insert("order".into(), json!(["openai"]));
            Ok(ModelSelection {
                model: StaticModel::Id(model.into()),
                reasoning: None,
                model_context_window_tokens: Some(128_000),
                model_options: Some(ModelOptions {
                    provider_options: Some([("gateway".to_string(), gateway)].into()),
                    prompt_cache_ttl: None,
                }),
            })
        },
    );
    let agent = AgentDefinition::new(AgentModel::Dynamic(definition));
    let mut modules = IndexMap::new();
    modules.insert(
        agent_source.source_id.clone(),
        ModuleNamespace::default_export(Export::Agent(Arc::new(agent))),
    );
    let mut nodes = IndexMap::new();
    nodes.insert(
        ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        CompiledModuleNodeScope { modules },
    );
    let scope = RuntimeModelResolutionScope {
        module_map: Arc::new(CompiledModuleMap { nodes }),
        node_id: None,
    };
    let dynamic_model = RuntimeDynamicModelReference {
        event_names: vec!["session.started".into()],
        source: agent_source,
    };

    let definition = load_dynamic_runtime_model_definition(&dynamic_model, &scope).unwrap();
    let handler = definition
        .handler(DynamicEvent::SessionStarted)
        .expect("session.started handler");
    let result = handler(
        json!({ "type": "session.started" }),
        DynamicResolveContext {
            abort: None,
            model: Some(ResolveModelRef {
                id: "openai/gpt-5.5".into(),
            }),
            session: ResolveSessionInfo {
                id: "session-1".into(),
                auth: Default::default(),
            },
            channel: ResolveChannelInfo {
                kind: Some("slack".into()),
                ..Default::default()
            },
            conversation: None,
            messages: vec![ModelMessage::user_text("Hi")],
        },
    )
    .await
    .unwrap();

    let resolved = resolve_runtime_model_selection(
        &CountingCatalog::new(),
        SelectionDurability::Live,
        result,
        &state(),
    )
    .await
    .unwrap();
    assert_eq!(resolved.model, None);
    assert_eq!(resolved.reference.model.id, "openai/gpt-5.5-mini");
    assert_eq!(
        resolved.reference.model.context_window_tokens,
        Some(128_000)
    );
    assert_eq!(resolved.reference.model.max_output_tokens, None);
    assert_eq!(
        serde_json::to_value(&resolved.reference.model.provider_options).unwrap(),
        json!({ "gateway": { "order": ["openai"] } })
    );
}

/// eve: "resolves omitted metadata from the catalog and caches successful selections".
#[tokio::test]
async fn resolves_omitted_metadata_from_the_catalog_and_caches_successful_selections() {
    let state = state();
    let catalog = CountingCatalog::new();
    let first = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap();
    let second = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap();
    assert_eq!(first.reference.model.context_window_tokens, Some(256_000));
    assert_eq!(first.reference.model.id, "openai/gpt-5.5");
    assert_eq!(first.reference.model.max_output_tokens, Some(32_000));
    assert_eq!(second, first);
    assert_eq!(catalog.gateway_calls(), 1);
}

/// eve: "reuses cached metadata after durable context serialization".
#[tokio::test]
async fn reuses_cached_metadata_after_durable_context_serialization() {
    let state = state();
    resolve_runtime_model_selection(
        &CountingCatalog::new(),
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap();
    let serialized = serialize_context(&state.lock()).unwrap();
    let resumed_state = share(deserialize_context(serialized).await.unwrap());
    let resumed_catalog = CountingCatalog::new();
    let resolved = resolve_runtime_model_selection(
        &resumed_catalog,
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &resumed_state,
    )
    .await
    .unwrap();
    assert_eq!(resolved.reference.model.id, "openai/gpt-5.5");
    assert_eq!(resumed_catalog.gateway_calls(), 0);
}

/// eve: "prunes expired entries during successful cache writes".
#[tokio::test]
async fn prunes_expired_entries_during_successful_cache_writes() {
    let state = state();
    let mut cache = IndexMap::new();
    cache.insert(
        "gateway:expired/model".to_string(),
        CachedModelMetadata {
            context_window_tokens: 1,
            expires_at: 1_999.0,
            max_output_tokens: None,
            resolved_model_id: "expired/model".into(),
        },
    );
    state.lock().set(&RUNTIME_MODEL_METADATA_CACHE_KEY, cache);

    resolve_runtime_model_selection(
        &CountingCatalog::new(),
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap();

    let cache = state
        .lock()
        .get(&RUNTIME_MODEL_METADATA_CACHE_KEY)
        .cloned()
        .expect("cache");
    assert!(!cache.contains_key("gateway:expired/model"));
    assert!(cache.contains_key("gateway:openai/gpt-5.5"));
}

/// eve: "does not cache failed catalog requests".
#[tokio::test]
async fn does_not_cache_failed_catalog_requests() {
    let catalog = CountingCatalog::answering(Some(RuntimeModelMetadata {
        context_window_tokens: 256_000,
        max_output_tokens: None,
        resolved_model_id: "openai/gpt-5.5".into(),
    }));
    catalog.fail_next.store(true, Ordering::SeqCst);
    let state = state();

    let error = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("catalog unavailable"), "{error}");
    let resolved = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Live,
        id("openai/gpt-5.5"),
        &state,
    )
    .await
    .unwrap();
    assert_eq!(resolved.reference.model.id, "openai/gpt-5.5");
    assert_eq!(catalog.gateway_calls(), 2);
}

/// eve: "normalizes live provider objects through the same catalog path".
#[tokio::test]
async fn normalizes_live_provider_objects_through_the_same_catalog_path() {
    let model = language_model("openai.responses", "gpt-5.5");
    let catalog = CountingCatalog::new();
    let resolved = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Live,
        selection(StaticModel::Instance(model.clone())),
        &state(),
    )
    .await
    .unwrap();
    assert_eq!(
        *catalog.provider_calls.lock(),
        [("openai.responses".to_string(), "gpt-5.5".to_string())]
    );
    assert_eq!(resolved.model, Some(model));
    assert_eq!(
        resolved.reference.model.context_window_tokens,
        Some(256_000)
    );
    assert_eq!(resolved.reference.model.id, "openai/gpt-5.5");
    assert_eq!(resolved.reference.model.max_output_tokens, Some(32_000));
}

/// eve: "rejects missing, malformed, and unknown selections" (the uncatalogued-model row; see the
/// module docs for the two type-enforced rows).
#[tokio::test]
async fn rejects_missing_malformed_and_unknown_selections() {
    let error = resolve_runtime_model_selection(
        &CountingCatalog::answering(None),
        SelectionDurability::Live,
        id("custom/unknown"),
        &state(),
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Return modelContextWindowTokens"),
        "{error}"
    );
}

/// eve: "rejects durable provider objects before catalog lookup".
#[tokio::test]
async fn rejects_durable_provider_objects_before_catalog_lookup() {
    let catalog = CountingCatalog::new();
    let error = resolve_runtime_model_selection(
        &catalog,
        SelectionDurability::Durable,
        selection(StaticModel::Instance(language_model(
            "openai.responses",
            "gpt-5.5",
        ))),
        &state(),
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("durable model selections must be serializable"),
        "{error}"
    );
    assert_eq!(catalog.gateway_calls(), 0);
    assert!(catalog.provider_calls.lock().is_empty());
}
