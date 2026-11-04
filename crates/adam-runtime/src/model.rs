//! Runtime model resolution (`runtime/agent/resolve-model.ts`).

use std::sync::Arc;

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_compiler::module_map::CompiledModuleMap;
use adam_context::keys::{RUNTIME_MODEL_METADATA_CACHE_KEY, RuntimeModelReference};
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::Export;
use adam_definitions::agent::{
    AgentModel, DynamicModelResult, ModelInstance, ModelSelection, StaticModel,
};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_model::catalog::{
    RuntimeModelCatalog, RuntimeModelMetadata, read_cached_model_metadata,
    with_cached_model_metadata,
};
use adam_model::resolve::ModelResolver;
use adam_model::{ModelError, SharedModel, format_gateway_id};
use indexmap::IndexMap;

use crate::BoxError;
use crate::resolve_helpers::load_resolved_module_export;
use crate::types::RuntimeDynamicModelReference;

/// Loaded compiled-module scope used to resolve source-backed runtime models.
#[derive(Clone)]
pub struct RuntimeModelResolutionScope {
    pub module_map: Arc<CompiledModuleMap>,
    pub node_id: Option<String>,
}

/// Whether a reference must be loaded from its authored config module.
pub fn is_source_backed_runtime_model_reference(reference: &RuntimeModelReference) -> bool {
    reference.model.source.is_some()
}

fn agent_export(
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    source: &ModuleSourceRef,
    kind_label: &str,
) -> Result<Arc<adam_definitions::agent::AgentDefinition>, BoxError> {
    match load_resolved_module_export(module_map, node_id, source, kind_label)? {
        Export::Agent(agent) => Ok(agent),
        _ => Err(format!(
            "Expected the authored agent config export \"{}\" from \"{}\" to match the public eve shape.",
            source.export_name.as_deref().unwrap_or("default"),
            source.logical_path
        )
        .into()),
    }
}

/// Loads the live provider instance for a source-backed reference.
pub fn load_source_backed_runtime_model_instance(
    reference: &RuntimeModelReference,
    scope: Option<&RuntimeModelResolutionScope>,
) -> Result<ModelInstance, BoxError> {
    let Some(compiled_source) = &reference.model.source else {
        return Err("Expected a source-backed runtime model reference.".into());
    };
    let Some(scope) = scope else {
        return Err(format!(
            "Expected a compiled module-map scope to resolve the authored runtime model \"{}\".",
            reference.model.id
        )
        .into());
    };
    let source = ModuleSourceRef {
        source_kind: compiled_source.source_kind,
        logical_path: compiled_source.logical_path.clone(),
        source_id: compiled_source.source_id.clone(),
        export_name: compiled_source.export_name.clone(),
    };
    let agent = agent_export(
        &scope.module_map,
        scope.node_id.as_deref(),
        &source,
        &format!("runtime model \"{}\"", reference.model.id),
    )?;
    let export_name = source.export_name.as_deref().unwrap_or("default");
    match &agent.model {
        AgentModel::Static(StaticModel::Instance(instance)) => Ok(instance.clone()),
        AgentModel::Static(StaticModel::Id(_)) => Err(format!(
            "Expected the authored agent config export \"{export_name}\" from \"{}\" to provide a runtime model.",
            source.logical_path
        )
        .into()),
        AgentModel::Dynamic(_) => Err(format!(
            "Expected the authored agent config export \"{export_name}\" from \"{}\" to provide a static runtime model.",
            source.logical_path
        )
        .into()),
    }
}

/// Resolves one runtime model reference into the active language model. Bootstrap and mock
/// precedence live inside the resolver.
pub async fn resolve_runtime_model_reference(
    resolver: &dyn ModelResolver,
    reference: &RuntimeModelReference,
    scope: Option<&RuntimeModelResolutionScope>,
) -> Result<SharedModel, BoxError> {
    if is_source_backed_runtime_model_reference(reference) {
        let instance = load_source_backed_runtime_model_instance(reference, scope)?;
        return Ok(resolver.resolve(reference, Some(&instance)).await?);
    }
    Ok(resolver.resolve(reference, None).await?)
}

/// Loads the dynamic model resolver authored in `agent.rs`.
pub fn load_dynamic_runtime_model_definition(
    dynamic_model: &RuntimeDynamicModelReference,
    scope: &RuntimeModelResolutionScope,
) -> Result<Arc<DynamicDefinition<DynamicModelResult>>, BoxError> {
    let agent = agent_export(
        &scope.module_map,
        scope.node_id.as_deref(),
        &dynamic_model.source,
        "dynamic runtime model",
    )?;
    match &agent.model {
        AgentModel::Dynamic(definition) => Ok(definition.clone()),
        AgentModel::Static(_) => Err(format!(
            "Expected the authored agent config export \"{}\" from \"{}\" to provide a dynamic model definition.",
            dynamic_model.source.export_name.as_deref().unwrap_or("default"),
            dynamic_model.source.logical_path
        )
        .into()),
    }
}

/// Whether a selection must survive serialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionDurability {
    Durable,
    Live,
}

/// A resolved dynamic model selection.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedRuntimeModelSelection {
    /// Live provider instance; absent for id selections, which resolve through the reference so
    /// mock/bootstrap adapters keep precedence.
    pub model: Option<ModelInstance>,
    pub reference: RuntimeModelReference,
}

fn validate_dynamic_model_selection(selection: &ModelSelection) -> Result<(), BoxError> {
    if selection.model_context_window_tokens == Some(0) {
        return Err("Dynamic model resolver returned an invalid modelContextWindowTokens value. Expected a positive integer.".into());
    }
    if let StaticModel::Id(id) = &selection.model
        && id.trim().is_empty()
    {
        return Err("Dynamic model resolver returned an empty model id.".into());
    }
    Ok(())
}

fn now_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as f64)
        .unwrap_or(0.0)
}

/// Resolves a dynamic model selection into a runtime reference, consulting the model catalog
/// for context-window metadata and caching successful lookups in durable state.
pub async fn resolve_runtime_model_selection(
    catalog: &dyn RuntimeModelCatalog,
    durability: SelectionDurability,
    selection: ModelSelection,
    state: &SharedContext,
) -> Result<ResolvedRuntimeModelSelection, BoxError> {
    validate_dynamic_model_selection(&selection)?;
    let provider_options: Option<IndexMap<String, adam_protocol::JsonObject>> = selection
        .model_options
        .as_ref()
        .and_then(|options| options.provider_options.as_ref())
        .map(|options| {
            options
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        });
    let prompt_cache_ttl = selection
        .model_options
        .as_ref()
        .and_then(|options| options.prompt_cache_ttl);
    let reasoning = selection.reasoning;
    match &selection.model {
        StaticModel::Id(selected) => {
            let id = format_gateway_id_from_selection(selected);
            let metadata = resolve_selection_metadata(
                &format!("gateway:{id}"),
                catalog,
                selection.model_context_window_tokens,
                &id,
                state,
                SelectionLoad::Gateway(id.clone()),
            )
            .await?;
            Ok(ResolvedRuntimeModelSelection {
                model: None,
                reference: RuntimeModelReference {
                    model: CompiledRuntimeModelReference {
                        id: metadata.resolved_model_id,
                        routing: StaticModel::Id(id).routing(),
                        context_window_tokens: Some(metadata.context_window_tokens),
                        max_output_tokens: metadata.max_output_tokens,
                        provider_options,
                        prompt_cache_ttl,
                        source: None,
                    },
                    reasoning,
                },
            })
        }
        StaticModel::Instance(instance) => {
            // eve rejects live provider objects at durable scopes because they cannot be
            // journaled. adam's deterministic mock is the exception: `adam::models::mock(name)`
            // is pure identity (`eve-mock/<name>`) whose responder lives in the process-global
            // mock registry, so the reference round-trips through the durable context and
            // resolves again through `resolve_instance`. It is what eve's
            // `EVE_MOCK_AUTHORED_MODELS` interception hands a durable resolver in practice.
            if durability == SelectionDurability::Durable
                && instance.provider != adam_model::mock::MOCK_DEFAULT_PROVIDER
            {
                return Err("Dynamic model selection returned a provider object, but durable model selections must be serializable. Return a model id string, or use a \"step.started\" model resolver.".into());
            }
            let formatted_id = format_gateway_id(&instance.provider, &instance.model_id);
            let top_level_provider = instance
                .provider
                .split('.')
                .next()
                .unwrap_or("")
                .to_string();
            let (cache_key, load) = if top_level_provider == "gateway" {
                (
                    format!("gateway:{}", instance.model_id),
                    SelectionLoad::Gateway(instance.model_id.clone()),
                )
            } else {
                (
                    format!("provider:{}:{}", instance.provider, instance.model_id),
                    SelectionLoad::Provider(instance.provider.clone(), instance.model_id.clone()),
                )
            };
            let metadata = resolve_selection_metadata(
                &cache_key,
                catalog,
                selection.model_context_window_tokens,
                &formatted_id,
                state,
                load,
            )
            .await?;
            Ok(ResolvedRuntimeModelSelection {
                model: Some(instance.clone()),
                reference: RuntimeModelReference {
                    model: CompiledRuntimeModelReference {
                        id: metadata.resolved_model_id,
                        routing: StaticModel::Instance(instance.clone()).routing(),
                        context_window_tokens: Some(metadata.context_window_tokens),
                        max_output_tokens: metadata.max_output_tokens,
                        provider_options,
                        prompt_cache_ttl,
                        source: None,
                    },
                    reasoning,
                },
            })
        }
    }
}

fn format_gateway_id_from_selection(selected: &str) -> String {
    match selected.split_once('/') {
        Some((provider, model_id)) => format_gateway_id(provider, model_id),
        None => selected.to_string(),
    }
}

enum SelectionLoad {
    Gateway(String),
    Provider(String, String),
}

async fn resolve_selection_metadata(
    cache_key: &str,
    catalog: &dyn RuntimeModelCatalog,
    context_window_tokens: Option<u64>,
    model_label: &str,
    state: &SharedContext,
    load: SelectionLoad,
) -> Result<RuntimeModelMetadata, BoxError> {
    if let Some(context_window_tokens) = context_window_tokens {
        return Ok(RuntimeModelMetadata {
            context_window_tokens,
            max_output_tokens: None,
            resolved_model_id: model_label.to_string(),
        });
    }
    let now = now_ms();
    if let Some(cached) = read_cached_model_metadata(&*state.lock(), cache_key, now) {
        return Ok(RuntimeModelMetadata {
            context_window_tokens: cached.context_window_tokens,
            max_output_tokens: cached.max_output_tokens,
            resolved_model_id: cached.resolved_model_id,
        });
    }
    let resolved = match load {
        SelectionLoad::Gateway(id) => catalog.get_by_gateway_id(&id).await,
        SelectionLoad::Provider(provider, model_id) => {
            catalog.get_by_provider_model_id(&provider, &model_id).await
        }
    }
    .map_err(|error: ModelError| Box::new(error) as BoxError)?;
    let Some(resolved) = resolved else {
        return Err(format!(
            "Cannot select model \"{model_label}\" because AI Gateway did not provide context window metadata. Return modelContextWindowTokens with this selection for an unlisted or custom model."
        )
        .into());
    };
    let mut guard = state.lock();
    let current = guard.get(&RUNTIME_MODEL_METADATA_CACHE_KEY).cloned();
    let (next, _entry) = with_cached_model_metadata(current.as_ref(), cache_key, &resolved, now);
    guard.set(&RUNTIME_MODEL_METADATA_CACHE_KEY, next);
    Ok(resolved)
}

#[cfg(test)]
#[path = "model_eve_tests.rs"]
mod eve_tests;
