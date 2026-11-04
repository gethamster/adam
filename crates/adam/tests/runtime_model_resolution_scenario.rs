//! Port of eve's `test/scenarios/runtime-model-resolution.scenario.test.ts` ("runtime model
//! resolution").
//!
//! eve writes an app, runs `compileAgent`, loads the compiled bundle and resolves its turn model
//! with `resolveRuntimeModelReference`. Here the app lives in a memory project, each authored
//! `agent.ts` default export is served by a map loader (adam links modules instead of importing
//! them), `compile_agent_in_workspace` writes the artifacts to a temporary app root read back as
//! a disk source, and the runtime session rebuilds the module map from the same linked modules.
//!
//! eve's `vi.stubEnv` of `NODE_ENV` and the provider keys is the resolver's
//! [`EnvCredentials`] seam (`mock_authored_models` is what `NODE_ENV=test` sets). adam's compiler
//! never reads the environment, so "without capturing credentials" is checked by handing the key
//! only to the resolver and asserting neither the compiled manifest nor the turn agent carries it.
//!
//! eve's source-backed model modules are AI SDK objects tagged with a `testMarker`; an adam
//! source-backed model is a [`ModelInstance`], so the root and child modules are told apart by
//! their OpenAI wire API (the resolved model's `provider()` is `openai.responses` vs
//! `openai.chat`), keeping eve's shared `gpt-4o-mini` id. eve's `./lib/model.js` NodeNext import is
//! the Rust `use` of a helper function, which the Rust compiler resolves.

use std::collections::HashMap;
use std::sync::Arc;

use adam::models::{anthropic, openai};
use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::manifest::{CompiledAgentManifest, CompiledRuntimeModelReference};
use adam_compiler::model_catalog::{BuiltInModelCatalog, CompiledRuntimeModelLimits};
use adam_compiler::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::source_graph::AgentSourceRegistry;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::{
    AgentDefinition, ModelApi, ModelInstance, ModelOptions, StaticModel,
};
use adam_definitions::{BoxError, Export};
use adam_discover::path;
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_model::SharedModel;
use adam_model::bootstrap::BOOTSTRAP_RUNTIME_MODEL_ID;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::bootstrap::RuntimeTurnAgentModel;
use adam_runtime::compiled_agent_cache::{
    CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle,
};
use adam_runtime::model::{RuntimeModelResolutionScope, resolve_runtime_model_reference};
use adam_runtime::runtime_session::{ModuleMapLoader, RuntimeSession, with_runtime_session};
use serde_json::json;

/// eve's `TEST_DEFAULT_MODEL_ID`.
const TEST_DEFAULT_MODEL_ID: &str = "openai/gpt-5.4";
const CAPTURED_KEY: &str = "compile-must-not-capture-this-key";

fn framework_registry() -> AgentSourceRegistry {
    adam::tools::framework::framework_registry(".ts", &adam::channels::framework_channel_export)
        .unwrap()
}

/// Builds disk module maps from the linked modules (the dev host's loader).
struct LinkedModuleMapLoader(HashMap<String, ModuleNamespace>);

impl ModuleMapLoader for LinkedModuleMapLoader {
    fn load(
        &self,
        manifest: &CompiledAgentManifest,
        _app_root: &str,
    ) -> Result<CompiledModuleMap, BoxError> {
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in &self.0 {
            loader.insert(source_path.clone(), namespace.clone());
        }
        let framework = framework_registry();
        create_programmatic_compiled_module_map(manifest, &[&framework], &loader)
            .map_err(|error| -> BoxError { error.to_string().into() })
    }
}

/// eve's `createAppRoot(..., { packageName: "runtime-model-resolution-test-agent" })` and the
/// modules it wrote, compiled into a temporary app root.
struct App {
    dir: tempfile::TempDir,
    files: Vec<(String, String)>,
    modules: HashMap<String, ModuleNamespace>,
}

impl App {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            files: Vec::new(),
            modules: HashMap::new(),
        }
    }

    fn file(mut self, logical_path: &str, content: &str) -> Self {
        self.files.push((logical_path.into(), content.into()));
        self
    }

    fn agent(mut self, logical_path: &str, definition: AgentDefinition) -> Self {
        self.files.push((logical_path.into(), String::new()));
        self.modules.insert(
            logical_path.into(),
            ModuleNamespace::default_export(Export::Agent(Arc::new(definition))),
        );
        self
    }

    fn linked(&self, agent_root: &str) -> HashMap<String, ModuleNamespace> {
        self.modules
            .iter()
            .map(|(logical_path, namespace)| {
                (path::join2(agent_root, logical_path), namespace.clone())
            })
            .collect()
    }

    fn compile(&self) -> String {
        let project = build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name("runtime-model-resolution-test-agent")
                .agent_files(self.files.clone()),
        );
        let framework = framework_registry();
        // eve's catalog supplies `gpt-4o-mini`'s limits at compile time.
        let catalog = BuiltInModelCatalog::new().with_limits(
            "openai/gpt-4o-mini",
            CompiledRuntimeModelLimits {
                context_window_tokens: 128_000,
                max_output_tokens: Some(16_384),
            },
        );
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in self.linked(&project.agent_root) {
            loader.insert(source_path, namespace);
        }
        let env = CompileEnvironment {
            framework_registry: &framework,
            source_registries: vec![],
            model_catalog: &catalog,
            authored_loader: &loader,
            project_source: &project.source,
            grammar: &project.grammar,
        };
        adam_compiler::compile_agent::compile_agent_in_workspace(
            &env,
            &project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&project.app_root, ".adam"),
                write_root: format!("{}/.adam", self.app_root()),
            },
        )
        .unwrap_or_else(|error| panic!("compile failed: {error}"));
        std::fs::read_to_string(format!(
            "{}/.adam/compile/compiled-agent-manifest.json",
            self.app_root()
        ))
        .unwrap()
    }

    fn app_root(&self) -> String {
        self.dir.path().to_str().unwrap().to_string()
    }

    async fn bundle(&self, node_id: Option<&str>) -> Arc<CompiledRuntimeAgentBundle> {
        let project = build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name("runtime-model-resolution-test-agent")
                .agent_files(self.files.clone()),
        );
        let session = RuntimeSession::new("runtime-model-resolution-test");
        session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(
            self.linked(&project.agent_root),
        )));
        let source = RuntimeCompiledArtifactsSource::disk(self.app_root());
        let node_id = node_id.map(str::to_string);
        with_runtime_session(session, async move {
            get_compiled_runtime_agent_bundle(&source, node_id.as_deref())
                .await
                .unwrap_or_else(|error| panic!("load failed: {error}"))
        })
        .await
    }
}

fn static_model(bundle: &CompiledRuntimeAgentBundle) -> CompiledRuntimeModelReference {
    match bundle.turn_agent().model {
        RuntimeTurnAgentModel::Static(reference) => reference,
        _ => panic!("Expected a compiled model"),
    }
}

async fn resolve_with(
    resolver: &DefaultModelResolver,
    bundle: &CompiledRuntimeAgentBundle,
) -> SharedModel {
    let reference = RuntimeModelReference {
        model: static_model(bundle),
        reasoning: None,
    };
    let scope = RuntimeModelResolutionScope {
        module_map: bundle.module_map.clone(),
        node_id: bundle.node_id.clone(),
    };
    resolve_runtime_model_reference(resolver, &reference, Some(&scope))
        .await
        .unwrap_or_else(|error| panic!("resolve failed: {error}"))
}

/// `NODE_ENV=development` with an OpenAI key.
fn development_resolver() -> DefaultModelResolver {
    DefaultModelResolver::new(EnvCredentials {
        openai_api_key: Some("sk-test".into()),
        ..Default::default()
    })
}

/// eve's `createModelModuleSource(testMarker)`: a direct `gpt-4o-mini` provider model.
fn weather_model(api: ModelApi) -> StaticModel {
    StaticModel::Instance(ModelInstance {
        provider: "openai".into(),
        model_id: "gpt-4o-mini".into(),
        base_url: None,
        api_key_env: None,
        api: Some(api),
        provider_options: None,
    })
}

async fn rehydrates_the_eve_helper_without_capturing_credentials(
    helper: StaticModel,
    credentials: EnvCredentials,
    id: &str,
) {
    let mut definition = AgentDefinition::new(helper);
    definition.model_context_window_tokens = Some(100_000);
    let app = App::new()
        .agent("agent.ts", definition)
        .file("instructions.md", "Help Alice get started.\n");
    let manifest = app.compile();
    assert!(!manifest.contains(CAPTURED_KEY));

    let bundle = app.bundle(None).await;
    assert!(!format!("{:?}", bundle.turn_agent()).contains(CAPTURED_KEY));
    let model = resolve_with(&DefaultModelResolver::new(credentials), &bundle).await;
    assert_eq!(model.model_id(), id);
}

/// "compiles and rehydrates the eve openai helper without capturing credentials"
#[tokio::test]
async fn compiles_and_rehydrates_the_eve_openai_helper_without_capturing_credentials() {
    rehydrates_the_eve_helper_without_capturing_credentials(
        openai::openai(openai::DEFAULT_MODEL),
        EnvCredentials {
            openai_api_key: Some(CAPTURED_KEY.into()),
            ..Default::default()
        },
        "gpt-5.6-luna-fast",
    )
    .await;
}

/// "compiles and rehydrates the eve anthropic helper without capturing credentials"
#[tokio::test]
async fn compiles_and_rehydrates_the_eve_anthropic_helper_without_capturing_credentials() {
    rehydrates_the_eve_helper_without_capturing_credentials(
        anthropic::default(),
        EnvCredentials {
            anthropic_api_key: Some(CAPTURED_KEY.into()),
            ..Default::default()
        },
        "claude-sonnet-5",
    )
    .await;
}

#[test]
fn keeps_the_bootstrap_sentinel_separate_from_the_default_authored_runtime_model() {
    assert_ne!(BOOTSTRAP_RUNTIME_MODEL_ID, TEST_DEFAULT_MODEL_ID);
    // eve's `resolveBootstrapRuntimeModel({ id: TEST_DEFAULT_MODEL_ID })` is `null`: only the
    // sentinel id resolves to the bootstrap model.
    let resolver = DefaultModelResolver::new(EnvCredentials {
        openai_api_key: Some("sk-test".into()),
        ..Default::default()
    });
    let model = resolver.resolve_gateway_id(TEST_DEFAULT_MODEL_ID).unwrap();
    assert_ne!(model.model_id(), BOOTSTRAP_RUNTIME_MODEL_ID);
    assert_eq!(
        resolver
            .resolve_gateway_id(BOOTSTRAP_RUNTIME_MODEL_ID)
            .unwrap()
            .model_id(),
        BOOTSTRAP_RUNTIME_MODEL_ID
    );
}

fn default_reference() -> RuntimeModelReference {
    serde_json::from_value(json!({
        "id": TEST_DEFAULT_MODEL_ID,
        "routing": { "kind": "gateway", "target": "openai" },
    }))
    .unwrap()
}

#[tokio::test]
async fn forces_authored_runtime_models_onto_the_deterministic_mock_path_in_tests() {
    let resolver = DefaultModelResolver::new(EnvCredentials {
        mock_authored_models: true,
        ..Default::default()
    });
    let model = resolve_runtime_model_reference(&resolver, &default_reference(), None)
        .await
        .unwrap();
    let expected = adam_model::MockAuthoredModel::new(TEST_DEFAULT_MODEL_ID);
    assert!(model.is_mock());
    assert_eq!(
        model.provider(),
        adam_model::LanguageModel::provider(&expected)
    );
    assert_eq!(
        model.model_id(),
        adam_model::LanguageModel::model_id(&expected)
    );
}

#[tokio::test]
async fn resolves_authored_runtime_models_through_the_real_provider_path_outside_tests() {
    let model =
        resolve_runtime_model_reference(&development_resolver(), &default_reference(), None)
            .await
            .unwrap();
    assert!(!model.is_mock());
    assert!(model.provider().starts_with("openai"));
}

#[tokio::test]
async fn rehydrates_a_source_backed_model_whose_module_uses_a_node_next_typescript_import() {
    let mut definition = AgentDefinition::new(weather_model(ModelApi::Responses));
    definition.model_options = Some(ModelOptions {
        provider_options: Some(
            [(
                "testProvider".to_string(),
                json!({ "reasoning": "enabled" })
                    .as_object()
                    .unwrap()
                    .clone(),
            )]
            .into(),
        ),
        prompt_cache_ttl: None,
    });
    let app = App::new()
        .agent("agent.ts", definition)
        .file("instructions.md", "You are a precise weather assistant.\n");
    app.compile();

    let bundle = app.bundle(None).await;
    let reference = serde_json::to_value(static_model(&bundle)).unwrap();
    assert!(reference["contextWindowTokens"].is_number());
    assert_eq!(reference["id"], "openai/gpt-4o-mini");
    assert_eq!(
        reference["providerOptions"],
        json!({ "testProvider": { "reasoning": "enabled" } })
    );
    assert_eq!(
        reference["source"],
        json!({ "sourceKind": "module", "logicalPath": "agent.ts", "sourceId": "agent.ts" })
    );

    let model = resolve_with(&development_resolver(), &bundle).await;
    assert_eq!(model.model_id(), "gpt-4o-mini");
    assert_eq!(model.provider(), "openai.responses");
}

#[tokio::test]
async fn resolves_a_child_model_from_the_active_child_module_map_scope() {
    let root = AgentDefinition::new(weather_model(ModelApi::Responses));
    let mut child = AgentDefinition::new(weather_model(ModelApi::ChatCompletions));
    child.description = Some("Research one topic.".into());
    let app = App::new()
        .agent("agent.ts", root)
        .file("instructions.md", "You are the root agent.\n")
        .agent("subagents/researcher/agent.ts", child)
        .file(
            "subagents/researcher/instructions.md",
            "You are the research agent.\n",
        );
    app.compile();

    let child_bundle = app.bundle(Some("subagents/researcher")).await;
    let model = resolve_with(&development_resolver(), &child_bundle).await;
    assert_eq!(model.model_id(), "gpt-4o-mini");
    assert_eq!(model.provider(), "openai.chat");
}
