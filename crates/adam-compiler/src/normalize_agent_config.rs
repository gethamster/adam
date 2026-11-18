//! Compiles the agent-level configuration for one node (`compiler/normalize-agent-config.ts`).

use adam_definitions::Export;
use adam_definitions::agent::{AgentDefinition, AgentModel, ModelApi, ModelRouting, StaticModel};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::filesystem::normalize_logical_path;
use adam_discover::manifest::AgentSourceManifest;
use adam_discover::path;
use adam_protocol::JsonObject;
use indexmap::IndexMap;

use crate::error::CompileResult;
use crate::manifest::{
    CompiledAgentBuildDefinition, CompiledAgentCompactionDefinition, CompiledAgentDefinition,
    CompiledAgentExperimentalDefinition, CompiledAgentLimitsDefinition,
    CompiledAgentWorkflowDefinition, CompiledDynamicModelDefinition, CompiledModelSourceRef,
    CompiledRuntimeModelReference,
};
use crate::model_catalog::ModelCatalog;
use crate::normalize_helpers::{
    CompileEnvironment, LoadModuleBackedDefinitionInput, NamespaceLoader, event_names,
    load_module_backed_definition, serialize_schema,
};
use crate::source_graph::{AgentModuleBinding, AgentSourceBacking};

pub struct CompileAgentConfigOptions<'a> {
    pub binding: &'a AgentModuleBinding,
    /// The already-loaded export; when `None` the config module is loaded through `load_namespace`.
    pub definition: Option<Option<Export>>,
    pub load_namespace: Option<&'a dyn NamespaceLoader>,
    pub source: &'a ModuleSourceRef,
}

/// Compiles the agent-level configuration (model, compaction, build, workspace) for one node.
pub fn compile_agent_config(
    manifest: &AgentSourceManifest,
    env: &CompileEnvironment<'_>,
    options: CompileAgentConfigOptions<'_>,
) -> CompileResult<CompiledAgentDefinition> {
    let config_module = options.source;
    let config_module_path =
        format_agent_config_module_path(manifest, config_module, options.binding);
    let message = format!(
        "Expected the agent config export \"{}\" from \"{config_module_path}\" to match the public eve shape.",
        config_module.export_name.as_deref().unwrap_or("default")
    );
    let loaded = match options.definition {
        Some(definition) => definition,
        None => {
            let load_namespace = options.load_namespace.ok_or_else(|| {
                compile_err!("Agent config compilation requires a namespace loader.")
            })?;
            load_module_backed_definition(LoadModuleBackedDefinitionInput {
                binding: options.binding,
                display_path: Some(&config_module_path),
                kind: "agent config",
                load_namespace,
                source: config_module,
            })?
        }
    };
    let definition = normalize_agent_definition(loaded.as_ref(), &message)?;

    let prompt_cache_ttl = definition
        .model_options
        .as_ref()
        .and_then(|options| options.prompt_cache_ttl);
    let model = match &definition.model {
        AgentModel::Static(value) => Some(
            normalize_authored_model_reference(NormalizeModelInput {
                model_catalog: env.model_catalog,
                purpose: "the primary compaction trigger model",
                context_window_tokens: definition.model_context_window_tokens,
                provider_options: definition
                    .model_options
                    .as_ref()
                    .and_then(|options| options.provider_options.as_ref()),
                source: Some(config_module),
                source_path: Some(&config_module_path),
                value,
            })
            .map(|model| CompiledRuntimeModelReference {
                prompt_cache_ttl,
                ..model
            })?,
        ),
        AgentModel::Dynamic(_) => None,
    };

    let mut compaction = CompiledAgentCompactionDefinition::default();
    let mut compiled = CompiledAgentDefinition {
        has_approval: definition.approval.is_some(),
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: definition.default_tools,
        description: definition.description.clone(),
        experimental: None,
        name: manifest.agent_id.clone(),
        output_schema: definition.output_schema.as_ref().map(serialize_schema),
        reasoning: definition.reasoning,
        limits: None,
        source: config_module.clone(),
        tool: definition.tool,
        model: None,
        dynamic_model: None,
    };

    if let AgentModel::Dynamic(dynamic) = &definition.model {
        compiled.dynamic_model = Some(CompiledDynamicModelDefinition {
            event_names: event_names(dynamic),
            export_name: config_module.export_name.clone(),
            source_kind: Default::default(),
            logical_path: config_module.logical_path.clone(),
            source_id: config_module.source_id.clone(),
        });
    }

    if let Some(experimental) = &definition.experimental {
        compiled.experimental = Some(CompiledAgentExperimentalDefinition {
            workflow: experimental.workflow.as_ref().map(|workflow| {
                CompiledAgentWorkflowDefinition {
                    model_calls_per_step: workflow.model_calls_per_step,
                    retention: workflow.retention,
                    world: workflow.world.clone(),
                }
            }),
        });
    }

    if let Some(build) = &definition.build {
        compiled.build = Some(CompiledAgentBuildDefinition {
            external_dependencies: build.external_dependencies.clone(),
        });
    }

    if let Some(limits) = &definition.limits {
        compiled.limits = Some(CompiledAgentLimitsDefinition {
            max_input_tokens_per_session: limits.max_input_tokens_per_session,
            max_output_tokens_per_session: limits.max_output_tokens_per_session,
            max_token_cost_usd_per_session: limits.max_token_cost_usd_per_session,
            session_timeout_ms: limits.session_timeout_ms,
        });
    }

    if let Some(agent_compaction) = &definition.compaction {
        if let Some(model) = &agent_compaction.model {
            compaction.model = Some(normalize_authored_model_reference(NormalizeModelInput {
                model_catalog: env.model_catalog,
                purpose: "the compaction summary model",
                context_window_tokens: agent_compaction.model_context_window_tokens,
                provider_options: definition
                    .model_options
                    .as_ref()
                    .and_then(|options| options.provider_options.as_ref()),
                source: Some(config_module),
                source_path: Some(&config_module_path),
                value: model,
            })?);
        }
        compaction.threshold_percent = agent_compaction.threshold_percent;
    }
    compiled.compaction = compaction;

    if compiled.dynamic_model.is_none() {
        compiled.model = Some(model.ok_or_else(|| {
            compile_err!("Expected a static agent model to compile to a concrete model reference.")
        })?);
    }
    Ok(compiled)
}

/// `normalizeAgentDefinition`: the export must be an agent definition satisfying the authoring
/// constraints.
pub fn normalize_agent_definition(
    value: Option<&Export>,
    message: &str,
) -> CompileResult<AgentDefinition> {
    let Some(Export::Agent(definition)) = value else {
        return Err(compile_err!("{message}"));
    };
    match definition.validate() {
        Ok(()) => Ok((**definition).clone()),
        Err(adam_definitions::agent::AgentDefinitionError::DynamicModelMetadata(_)) => {
            Err(compile_err!(
                "{message} Dynamic model definitions do not support sibling \"modelContextWindowTokens\" or \"modelOptions\" fields. Return those overrides from the resolver selection instead."
            ))
        }
        Err(error) => Err(compile_err!("{message} {error}")),
    }
}

pub struct NormalizeModelInput<'a> {
    pub model_catalog: &'a dyn ModelCatalog,
    pub purpose: &'a str,
    pub context_window_tokens: Option<u64>,
    pub provider_options: Option<&'a std::collections::BTreeMap<String, JsonObject>>,
    pub source: Option<&'a ModuleSourceRef>,
    pub source_path: Option<&'a str>,
    pub value: &'a StaticModel,
}

/// Formats an authored model reference as a gateway model id (`internal/runtime-model.ts`
/// `formatLanguageModelGatewayId`).
pub fn format_language_model_gateway_id(model: &StaticModel) -> String {
    match model {
        StaticModel::Id(id) => id.clone(),
        StaticModel::Instance(instance) => {
            let provider = instance
                .provider
                .split('.')
                .next()
                .unwrap_or(&instance.provider);
            format!("{provider}/{}", rewrite_claude_model_id(&instance.model_id))
        }
    }
}

fn rewrite_claude_model_id(model_id: &str) -> String {
    // `claude-<family>-<major>-<minor>` → `claude-<family>-<major>.<minor>`.
    let parts: Vec<&str> = model_id.split('-').collect();
    if parts.len() == 4
        && parts[0] == "claude"
        && parts[1].chars().all(|c| c.is_ascii_lowercase())
        && !parts[1].is_empty()
        && parts[2].chars().all(|c| c.is_ascii_digit())
        && !parts[2].is_empty()
        && parts[3].chars().all(|c| c.is_ascii_digit())
        && !parts[3].is_empty()
    {
        return format!("{}-{}-{}.{}", parts[0], parts[1], parts[2], parts[3]);
    }
    model_id.to_string()
}

/// Classifies how an authored model value routes at runtime (`internal/classify-model-routing.ts`
/// `classifyModelRouting`).
pub fn classify_model_routing(
    model: &StaticModel,
    provider_options: Option<&std::collections::BTreeMap<String, JsonObject>>,
) -> ModelRouting {
    let gateway = |model_id: &str| ModelRouting::Gateway {
        target: model_id.split('/').next().unwrap_or("").to_string(),
        byok: read_byok_provider(provider_options),
    };
    match model {
        StaticModel::Id(id) => gateway(id),
        StaticModel::Instance(instance) => {
            let top_level_provider = instance.provider.split('.').next().unwrap_or("");
            if top_level_provider == "gateway" {
                gateway(&instance.model_id)
            } else {
                ModelRouting::External {
                    provider: top_level_provider.to_string(),
                }
            }
        }
    }
}

fn read_byok_provider(
    provider_options: Option<&std::collections::BTreeMap<String, JsonObject>>,
) -> Option<String> {
    let gateway = provider_options?.get("gateway")?;
    let byok = gateway.get("byok")?.as_object()?;
    byok.keys().next().cloned()
}

/// The scripted mock provider `adam::models::mock` authors (`adam_model::mock::MOCK_DEFAULT_PROVIDER`,
/// eve's `mockModel` default provider `"eve-mock"`).
pub const MOCK_MODEL_PROVIDER: &str = "eve-mock";

/// The context window a mock model compiles with when the agent does not author one. The mock has
/// no AI Gateway metadata, so without a default every mock agent would have to author
/// `model_context_window_tokens`; this is the value eve's e2e fixtures give every mock model
/// (`e2e/fixtures/e2e-config/src/index.ts` `MOCK_MODEL_CONTEXT_WINDOW_TOKENS`).
pub const MOCK_MODEL_CONTEXT_WINDOW_TOKENS: u64 = 1_000_000;

fn is_chatgpt_model_routing(routing: &ModelRouting) -> bool {
    matches!(routing, ModelRouting::External { provider } if provider == "codex")
}

pub fn normalize_authored_model_reference(
    input: NormalizeModelInput<'_>,
) -> CompileResult<CompiledRuntimeModelReference> {
    let provider_options = input.provider_options.map(|options| {
        options
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<IndexMap<String, JsonObject>>()
    });
    match input.value {
        StaticModel::Id(id) => {
            let model = CompiledRuntimeModelReference {
                id: id.clone(),
                routing: classify_model_routing(input.value, input.provider_options),
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options,
                prompt_cache_ttl: None,
                source: None,
            };
            with_compiled_runtime_model_limits(model, &input)
        }
        StaticModel::Instance(instance) => {
            let Some(source) = input.source else {
                return Err(compile_err!(
                    "Expected {} to provide a valid AI SDK language model reference.",
                    input.purpose
                ));
            };
            // Azure may report an explicit empty underlying model identity while routing
            // through a separate deployment. No other provider gains this exception.
            let azure_deployment = matches!(
                (instance.provider.as_str(), instance.api),
                (
                    "azure",
                    None | Some(
                        ModelApi::Responses | ModelApi::ChatCompletions | ModelApi::Completions
                    )
                ) | ("azure.responses", None | Some(ModelApi::Responses))
                    | ("azure.chat", None | Some(ModelApi::ChatCompletions))
                    | ("azure.completion", None | Some(ModelApi::Completions))
            ) && instance
                .provider_options
                .as_ref()
                .and_then(|options| options.get("azure"))
                .and_then(|options| options.get("deploymentId"))
                .and_then(|value| value.as_str())
                .is_some_and(|deployment| !deployment.is_empty());
            if instance.provider.is_empty() || instance.model_id.is_empty() && !azure_deployment {
                return Err(compile_err!(
                    "Expected the authored agent config export \"{}\" from \"{}\" to provide a valid AI SDK language model.",
                    source.export_name.as_deref().unwrap_or("default"),
                    input.source_path.unwrap_or(&source.logical_path)
                ));
            }
            let routing = classify_model_routing(input.value, input.provider_options);
            let mut model = CompiledRuntimeModelReference {
                id: format_language_model_gateway_id(input.value),
                routing,
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options,
                prompt_cache_ttl: None,
                source: Some(CompiledModelSourceRef {
                    export_name: source.export_name.clone(),
                    source_kind: Default::default(),
                    logical_path: source.logical_path.clone(),
                    source_id: source.source_id.clone(),
                }),
            };
            if input.context_window_tokens.is_none() {
                if is_chatgpt_model_routing(&model.routing) {
                    model.context_window_tokens = Some(200_000);
                    return Ok(model);
                }
                if instance.provider == MOCK_MODEL_PROVIDER {
                    model.context_window_tokens = Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS);
                    return Ok(model);
                }
                if let Ok(Some(matched)) = input
                    .model_catalog
                    .get_by_provider_model_id(&instance.provider, &instance.model_id)
                {
                    model.id = matched.slug;
                    model.context_window_tokens = Some(matched.limits.context_window_tokens);
                    model.max_output_tokens = matched.limits.max_output_tokens;
                    return Ok(model);
                }
            }
            with_compiled_runtime_model_limits(model, &input)
        }
    }
}

fn with_compiled_runtime_model_limits(
    mut model: CompiledRuntimeModelReference,
    input: &NormalizeModelInput<'_>,
) -> CompileResult<CompiledRuntimeModelReference> {
    if let Some(tokens) = input.context_window_tokens {
        model.context_window_tokens = Some(tokens);
        return Ok(model);
    }
    let limits = input
        .model_catalog
        .get_model_limits(&model.id)
        .map_err(|error| {
            compile_err!(
                "Failed to load AI Gateway model metadata for {} \"{}\". {error}",
                input.purpose,
                model.id
            )
        })?;
    let Some(limits) = limits else {
        return Err(compile_err!(
            "Cannot compile agent compaction because {} \"{}\" does not have known AI Gateway context window metadata.",
            input.purpose,
            model.id
        ));
    };
    model.context_window_tokens = Some(limits.context_window_tokens);
    model.max_output_tokens = limits.max_output_tokens;
    Ok(model)
}

fn format_agent_config_module_path(
    manifest: &AgentSourceManifest,
    config_module: &ModuleSourceRef,
    binding: &AgentModuleBinding,
) -> String {
    match &binding.backing {
        AgentSourceBacking::Filesystem { source_path, .. } => normalize_logical_path(
            &path::relative(&resolve_top_level_agent_root(manifest), source_path),
        ),
        _ => config_module.logical_path.clone(),
    }
}

fn resolve_top_level_agent_root(manifest: &AgentSourceManifest) -> String {
    let app_root = path::resolve(&manifest.app_root);
    let nested_agent_root = path::join2(&app_root, "agent");
    let agent_root = path::resolve(&manifest.agent_root);
    if is_path_inside_or_equal(&nested_agent_root, &agent_root) {
        nested_agent_root
    } else {
        app_root
    }
}

fn is_path_inside_or_equal(parent: &str, child: &str) -> bool {
    let relative = path::relative(parent, child);
    relative.is_empty() || (!relative.starts_with("..") && !path::is_absolute(&relative))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use adam_definitions::agent::ModelInstance;

    use super::*;

    fn instance(provider: &str, model_id: &str) -> StaticModel {
        StaticModel::Instance(ModelInstance {
            provider: provider.to_string(),
            model_id: model_id.to_string(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        })
    }

    /// `internal/classify-model-routing.test.ts` "classifies a bare string id as gateway-routed".
    #[test]
    fn classifies_a_bare_string_id_as_gateway_routed() {
        let model = StaticModel::Id("anthropic/claude-sonnet-5".to_string());
        assert_eq!(
            classify_model_routing(&model, None),
            ModelRouting::Gateway {
                target: "anthropic".to_string(),
                byok: None,
            }
        );
    }

    /// `internal/classify-model-routing.test.ts` "classifies a gateway() instance as gateway-routed".
    #[test]
    fn classifies_a_gateway_instance_as_gateway_routed() {
        let model = instance("gateway", "anthropic/claude-sonnet-5");
        assert_eq!(
            classify_model_routing(&model, None),
            ModelRouting::Gateway {
                target: "anthropic".to_string(),
                byok: None,
            }
        );
    }

    /// `internal/classify-model-routing.test.ts` "classifies a direct provider instance as external".
    #[test]
    fn classifies_a_direct_provider_instance_as_external() {
        let model = instance("anthropic", "claude-sonnet-5");
        assert_eq!(
            classify_model_routing(&model, None),
            ModelRouting::External {
                provider: "anthropic".to_string(),
            }
        );
    }

    /// `internal/classify-model-routing.test.ts` "records the byok provider when
    /// providerOptions.gateway.byok is present".
    #[test]
    fn records_the_byok_provider_when_provider_options_gateway_byok_is_present() {
        let model = StaticModel::Id("anthropic/claude-sonnet-5".to_string());
        let mut gateway_options = JsonObject::new();
        gateway_options.insert(
            "byok".to_string(),
            serde_json::json!({ "anthropic": [{ "apiKey": "sk-test" }] }),
        );
        let mut provider_options = BTreeMap::new();
        provider_options.insert("gateway".to_string(), gateway_options);
        assert_eq!(
            classify_model_routing(&model, Some(&provider_options)),
            ModelRouting::Gateway {
                target: "anthropic".to_string(),
                byok: Some("anthropic".to_string()),
            }
        );
    }

    /// `internal/classify-model-routing.test.ts` "does NOT flip to external for non-byok
    /// providerOptions on a string id".
    #[test]
    fn does_not_flip_to_external_for_non_byok_provider_options_on_a_string_id() {
        let model = StaticModel::Id("anthropic/claude-sonnet-5".to_string());
        let mut anthropic_options = JsonObject::new();
        anthropic_options.insert(
            "thinking".to_string(),
            serde_json::json!({ "budget_tokens": 1024 }),
        );
        let mut provider_options = BTreeMap::new();
        provider_options.insert("anthropic".to_string(), anthropic_options);
        assert_eq!(
            classify_model_routing(&model, Some(&provider_options)),
            ModelRouting::Gateway {
                target: "anthropic".to_string(),
                byok: None,
            }
        );
    }

    /// `internal/runtime-model.test.ts` "passes through a string id unchanged".
    #[test]
    fn passes_through_a_string_id_unchanged() {
        let model = StaticModel::Id("anthropic/claude-sonnet-4-5".to_string());
        assert_eq!(
            format_language_model_gateway_id(&model),
            "anthropic/claude-sonnet-4-5"
        );
    }

    /// `internal/runtime-model.test.ts` "formats a LanguageModel instance as
    /// `${provider}/${modelId}`".
    #[test]
    fn formats_a_language_model_instance_as_provider_slash_model_id() {
        let model = instance("anthropic", "claude-opus-4-7");
        assert_eq!(
            format_language_model_gateway_id(&model),
            "anthropic/claude-opus-4.7"
        );
    }

    /// `internal/runtime-model.test.ts` "strips a dot-suffixed provider sub-path to the first
    /// segment".
    #[test]
    fn strips_a_dot_suffixed_provider_sub_path_to_the_first_segment() {
        let anthropic_sub_path = instance("anthropic.messages", "claude-opus-4-7");
        assert_eq!(
            format_language_model_gateway_id(&anthropic_sub_path),
            "anthropic/claude-opus-4.7"
        );

        let openai_sub_path = instance("openai.responses", "gpt-5.4");
        assert_eq!(
            format_language_model_gateway_id(&openai_sub_path),
            "openai/gpt-5.4"
        );
    }

    /// `internal/runtime-model.test.ts` "preserves dots inside the model id".
    #[test]
    fn preserves_dots_inside_the_model_id() {
        let model = instance("openai", "gpt-5.4");
        assert_eq!(format_language_model_gateway_id(&model), "openai/gpt-5.4");
    }

    /// `internal/runtime-model.test.ts` "rewrites the version separator in Anthropic claude model
    /// ids".
    #[test]
    fn rewrites_the_version_separator_in_anthropic_claude_model_ids() {
        let model = instance("anthropic", "claude-sonnet-4-5");
        assert_eq!(
            format_language_model_gateway_id(&model),
            "anthropic/claude-sonnet-4.5"
        );
    }
}
