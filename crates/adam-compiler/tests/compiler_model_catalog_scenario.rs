//! Port of eve's `test/scenarios/compiler-model-catalog.scenario.test.ts`.
//!
//! eve's compiler fetches the AI Gateway model catalog (behind an on-disk cache under
//! `.eve/cache/model-catalog.json`) to hydrate compiled model limits. adam never fetches at
//! compile time: limits come from the [`ModelCatalog`] the build passes in, which is the embedded
//! table plus eve's cache file ([`BuiltInModelCatalog::for_app_root`]) by default. The gateway's
//! answers are therefore served here by a cache snapshot (the same `eve-model-catalog-cache`
//! document eve writes), and a failing gateway by a catalog whose lookups fail. Each case also
//! counts catalog lookups where eve counts `fetch` calls.
//!
//! Adapted (no adam equivalent), by eve title:
//! - "reuses fresh metadata and refreshes early for a missing model": adam never refreshes the
//!   catalog over the network, so there is no early refresh to observe.
//!
//! Within ported cases, the cache-persistence half of "hydrates default compaction limits when the
//! authored config omits compaction" and "hydrates compiled compaction limits from AI Gateway and
//! persists the cache" is dropped: adam reads eve's cache file but never writes it.

#![allow(clippy::result_large_err)]

mod common;

use std::cell::Cell;
use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{CompileAgentResult, compile_agent_in_workspace};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::{
    BuiltInModelCatalog, CompiledRuntimeModelLimits, MODEL_CATALOG_CACHE_KIND,
    MODEL_CATALOG_CACHE_VERSION, ModelCatalog, ModelCatalogCache, ProviderModelMatch,
    resolve_model_catalog_cache_path,
};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::testing::test_framework_registry;
use adam_definitions::Export;
use adam_definitions::agent::{AgentDefinition, Compaction, ModelInstance, StaticModel};
use adam_discover::path;
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use common::{assert_match_object, json};
use serde_json::{Value, json};

/// Counts lookups against an inner catalog, standing in for eve's `fetch` spy.
struct Counting<C> {
    inner: C,
    lookups: Cell<usize>,
}

impl<C> Counting<C> {
    fn new(inner: C) -> Self {
        Self {
            inner,
            lookups: Cell::new(0),
        }
    }
    fn lookups(&self) -> usize {
        self.lookups.get()
    }
}

impl<C: ModelCatalog> ModelCatalog for Counting<C> {
    fn get_model_limits(
        &self,
        model_id: &str,
    ) -> Result<Option<CompiledRuntimeModelLimits>, String> {
        self.lookups.set(self.lookups.get() + 1);
        self.inner.get_model_limits(model_id)
    }
    fn get_by_provider_model_id(
        &self,
        provider: &str,
        provider_model_id: &str,
    ) -> Result<Option<ProviderModelMatch>, String> {
        self.lookups.set(self.lookups.get() + 1);
        self.inner
            .get_by_provider_model_id(provider, provider_model_id)
    }
}

/// A gateway that is unreachable, layered over the built-in table the way eve's loader consults
/// built-in metadata before fetching.
struct Offline {
    message: &'static str,
    built_in: BuiltInModelCatalog,
}

impl Offline {
    fn new(message: &'static str) -> Self {
        Self {
            message,
            built_in: BuiltInModelCatalog::new(),
        }
    }
}

impl ModelCatalog for Offline {
    fn get_model_limits(
        &self,
        model_id: &str,
    ) -> Result<Option<CompiledRuntimeModelLimits>, String> {
        match self.built_in.get_model_limits(model_id)? {
            Some(limits) => Ok(Some(limits)),
            None => Err(self.message.to_string()),
        }
    }
    fn get_by_provider_model_id(
        &self,
        _provider: &str,
        _provider_model_id: &str,
    ) -> Result<Option<ProviderModelMatch>, String> {
        Err(self.message.to_string())
    }
}

/// A catalog that must never be consulted.
struct Unreachable;

impl ModelCatalog for Unreachable {
    fn get_model_limits(&self, _: &str) -> Result<Option<CompiledRuntimeModelLimits>, String> {
        Err("fetch should not be called".into())
    }
    fn get_by_provider_model_id(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ProviderModelMatch>, String> {
        Err("fetch should not be called".into())
    }
}

/// eve's `mockCatalogResponse`: `(slug, providerModelId, contextWindowTokens, maxOutputTokens)`,
/// all served by provider `example`.
fn catalog_cache(fetched_at: &str, models: &[(&str, &str, u64, u64)]) -> ModelCatalogCache {
    serde_json::from_value(json!({
        "fetchedAt": fetched_at,
        "kind": MODEL_CATALOG_CACHE_KIND,
        "models": models.iter().map(|(slug, provider_model_id, context, output)| json!({
            "slug": slug,
            "providers": [{
                "provider": "example",
                "providerModelId": provider_model_id,
                "contextWindowTokens": context,
                "maxOutputTokens": output,
            }],
        })).collect::<Vec<_>>(),
        "providerAliases": {},
        "version": MODEL_CATALOG_CACHE_VERSION,
    }))
    .unwrap()
}

fn gateway(models: &[(&str, &str, u64, u64)]) -> BuiltInModelCatalog {
    BuiltInModelCatalog::new().with_cache(catalog_cache("2026-09-23T00:00:00.000Z", models))
}

fn config(model: StaticModel) -> AgentDefinition {
    AgentDefinition::new(model)
}

fn id(model: &str) -> StaticModel {
    StaticModel::Id(model.into())
}

fn source_model(model_id: &str) -> StaticModel {
    StaticModel::Instance(ModelInstance {
        provider: "openai".into(),
        model_id: model_id.into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    })
}

fn with_compaction(
    mut definition: AgentDefinition,
    model: &str,
    context_window_tokens: Option<u64>,
) -> AgentDefinition {
    definition.compaction = Some(Compaction {
        model: Some(id(model)),
        model_context_window_tokens: context_window_tokens,
        threshold_percent: None,
    });
    definition
}

/// Compiles an app whose `agent.ts` exports `definition`, resolving limits through `catalog`.
fn compile(
    name: &str,
    definition: AgentDefinition,
    catalog: &dyn ModelCatalog,
) -> Result<CompileAgentResult, String> {
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default()
            .package_name("test-agent")
            .agent_files([
                ("agent.ts".to_string(), String::new()),
                (
                    "instructions.md".to_string(),
                    "You are a precise assistant.\n".to_string(),
                ),
            ]),
    );
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        path::join2(&project.agent_root, "agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(definition))),
    );
    let framework = test_framework_registry(&project.grammar);
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let write_root = format!(
        "{}/compiler-model-catalog-scenario/{name}/.adam",
        env!("CARGO_TARGET_TMPDIR")
    );
    let _ = std::fs::remove_dir_all(&write_root);
    compile_agent_in_workspace(
        &env,
        &project.app_root,
        CompilerArtifactLocations {
            published_root: path::join2(&project.app_root, ".adam"),
            write_root,
        },
    )
    .map_err(|error| error.to_string())
}

fn compiled_config(result: Result<CompileAgentResult, String>) -> Value {
    match result {
        Ok(result) => json(&result.manifest)["config"].clone(),
        Err(error) => panic!("compile failed: {error}"),
    }
}

#[test]
fn hydrates_default_compaction_limits_when_the_authored_config_omits_compaction() {
    let catalog = Counting::new(gateway(&[(
        "example/default-compaction-model",
        "default-compaction-model",
        123_456,
        32_000,
    )]));
    let config = compiled_config(compile(
        "default-compaction",
        config(id("example/default-compaction-model")),
        &catalog,
    ));
    assert_match_object(
        &config,
        &json!({
            "compaction": {},
            "model": { "contextWindowTokens": 123_456, "id": "example/default-compaction-model" },
        }),
    );
    assert_eq!(catalog.lookups(), 1);
}

#[test]
fn hydrates_compiled_compaction_limits_from_ai_gateway_and_persists_the_cache() {
    let catalog = Counting::new(gateway(&[
        ("example/primary-model", "primary-model", 123_456, 32_000),
        ("example/summary-model", "summary-model", 65_536, 8_192),
    ]));
    let config = compiled_config(compile(
        "compaction-model",
        with_compaction(
            config(id("example/primary-model")),
            "example/summary-model",
            None,
        ),
        &catalog,
    ));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 123_456, "id": "example/primary-model" }),
    );
    assert_match_object(
        &config["compaction"],
        &json!({ "model": { "contextWindowTokens": 65_536, "id": "example/summary-model" } }),
    );
}

#[test]
fn hydrates_compaction_limits_when_model_ids_end_in_thinking() {
    let catalog = gateway(&[
        ("example/primary-model", "primary-model", 123_456, 32_000),
        ("example/summary-model", "summary-model", 65_536, 8_192),
    ]);
    let config = compiled_config(compile(
        "thinking",
        with_compaction(
            config(id("example/primary-model-thinking")),
            "example/summary-model-thinking",
            None,
        ),
        &catalog,
    ));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 123_456, "id": "example/primary-model-thinking" }),
    );
    assert_match_object(
        &config["compaction"],
        &json!({ "model": { "contextWindowTokens": 65_536, "id": "example/summary-model-thinking" } }),
    );
}

#[test]
fn reuses_stale_cached_ai_gateway_metadata_when_refresh_fails() {
    // A stale cache file on disk, read the way `adam build` reads it.
    let app_root = tempfile::tempdir().unwrap();
    let app_root = app_root.path().to_str().unwrap().to_string();
    let cache_path = resolve_model_catalog_cache_path(&app_root);
    std::fs::create_dir_all(std::path::Path::new(&cache_path).parent().unwrap()).unwrap();
    let cache = catalog_cache(
        "2024-01-01T00:00:00.000Z",
        &[
            (
                "example/stale-primary-model",
                "stale-primary-model",
                111_111,
                16_384,
            ),
            (
                "example/stale-summary-model",
                "stale-summary-model",
                22_222,
                4_096,
            ),
        ],
    );
    std::fs::write(
        &cache_path,
        format!("{}\n", serde_json::to_string_pretty(&cache).unwrap()),
    )
    .unwrap();
    let catalog = BuiltInModelCatalog::for_app_root(&app_root);
    let config = compiled_config(compile(
        "stale-cache",
        with_compaction(
            config(id("example/stale-primary-model")),
            "example/stale-summary-model",
            None,
        ),
        &catalog,
    ));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 111_111, "id": "example/stale-primary-model" }),
    );
    assert_match_object(
        &config["compaction"],
        &json!({ "model": { "contextWindowTokens": 22_222, "id": "example/stale-summary-model" } }),
    );
}

#[test]
fn uses_fresh_cached_metadata_when_a_cache_miss_refresh_fails() {
    let catalog = Counting::new(gateway(&[]));
    let error = compile("cache-miss", config(id("example/missing-model")), &catalog)
        .err()
        .expect("compile fails");
    assert!(
        error.contains(
            "Cannot compile agent compaction because the primary compaction trigger model \"example/missing-model\" does not have known AI Gateway context window metadata."
        ),
        "{error}"
    );
    assert_eq!(catalog.lookups(), 1);
}

#[test]
fn fails_clearly_when_compaction_requires_unresolved_model_limits() {
    let error = compile(
        "missing",
        config(id("example/missing-model")),
        &gateway(&[]),
    )
    .err()
    .expect("compile fails");
    assert!(
        error.contains(
            "Cannot compile agent compaction because the primary compaction trigger model \"example/missing-model\" does not have known AI Gateway context window metadata."
        ),
        "{error}"
    );
}

#[test]
fn preserves_catalog_request_failures_for_models_without_built_in_metadata() {
    let error = compile(
        "unavailable",
        config(id("example/uncached-model")),
        &Offline::new("catalog offline"),
    )
    .err()
    .expect("compile fails");
    assert!(
        error.contains(
            "Failed to load AI Gateway model metadata for the primary compaction trigger model \"example/uncached-model\". catalog offline"
        ),
        "{error}"
    );
}

#[test]
fn compiles_source_backed_models_with_built_in_metadata_when_the_catalog_is_unavailable() {
    let config = compiled_config(compile(
        "built-in-source-model",
        config(source_model("gpt-5.4")),
        &Offline::new("catalog offline"),
    ));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 400_000, "id": "openai/gpt-5.4", "maxOutputTokens": 128_000 }),
    );
}

#[test]
fn uses_authored_model_context_window_tokens_and_skips_the_ai_gateway_lookup() {
    let catalog = Counting::new(Unreachable);
    let mut definition = config(id("example/unlisted-model"));
    definition.model_context_window_tokens = Some(128_000);
    let config = compiled_config(compile("authored-window", definition, &catalog));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 128_000, "id": "example/unlisted-model" }),
    );
    assert_eq!(catalog.lookups(), 0);
}

#[test]
fn uses_authored_model_context_window_tokens_for_source_backed_models_and_skips_the_ai_gateway_lookup()
 {
    let catalog = Counting::new(Unreachable);
    let mut definition = config(source_model("gpt-4o-mini"));
    definition.model_context_window_tokens = Some(128_000);
    let config = compiled_config(compile(
        "authored-window-source-model",
        definition,
        &catalog,
    ));
    assert_match_object(
        &config["model"],
        &json!({
            "contextWindowTokens": 128_000,
            "id": "openai/gpt-4o-mini",
            "source": { "sourceKind": "module", "logicalPath": "agent.ts", "sourceId": "agent.ts" },
        }),
    );
    assert_eq!(catalog.lookups(), 0);
}

#[test]
fn uses_authored_compaction_model_context_window_tokens_and_skips_the_ai_gateway_lookup() {
    let catalog = Counting::new(Unreachable);
    let mut definition = config(id("example/unlisted-primary-model"));
    definition.model_context_window_tokens = Some(128_000);
    let definition = with_compaction(definition, "example/unlisted-summary-model", Some(64_000));
    let config = compiled_config(compile("authored-compaction-window", definition, &catalog));
    assert_match_object(
        &config["model"],
        &json!({ "contextWindowTokens": 128_000, "id": "example/unlisted-primary-model" }),
    );
    assert_match_object(
        &config["compaction"],
        &json!({ "model": { "contextWindowTokens": 64_000, "id": "example/unlisted-summary-model" } }),
    );
    assert_eq!(catalog.lookups(), 0);
}

#[test]
fn compiles_the_authored_prompt_cache_ttl_onto_the_primary_model_only() {
    let catalog = gateway(&[
        ("example/primary-model", "primary-model", 123_456, 32_000),
        ("example/summary-model", "summary-model", 65_536, 8_192),
    ]);
    let mut definition = with_compaction(
        config(id("example/primary-model")),
        "example/summary-model",
        None,
    );
    definition.model_options = Some(adam_definitions::agent::ModelOptions {
        prompt_cache_ttl: Some(adam_definitions::agent::PromptCacheTtl::OneHour),
        ..Default::default()
    });
    let config = compiled_config(compile("prompt-cache-ttl", definition, &catalog));
    assert_eq!(config["model"]["promptCacheTtl"], json!("1h"));
    assert!(
        config["compaction"]["model"]
            .get("promptCacheTtl")
            .is_none()
    );
}

#[test]
fn omits_the_prompt_cache_ttl_when_unset() {
    let catalog = gateway(&[("example/primary-model", "primary-model", 123_456, 32_000)]);
    let config = compiled_config(compile(
        "no-prompt-cache-ttl",
        config(id("example/primary-model")),
        &catalog,
    ));
    assert!(config["model"].get("promptCacheTtl").is_none());
}
