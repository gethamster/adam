use super::*;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::create_programmatic_compiled_module_map;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_definitions::{Export, agent::AgentDefinition};
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};

pub(super) async fn install(observations: Observations, remote_origin: Option<&str>) {
    // Install the real framework adapter before resolving and caching this fixture's bundle.
    adam_subagents::adapter::register_subagent_adapter();
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(&format!("/fixture/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::new(
                            http::StatusCode::NOT_FOUND,
                        ))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut files = vec![
        ("agent.ts", ""),
        ("tools/delegate.ts", ""),
        ("tools/worker.ts", ""),
        ("channels/eve.ts", ""),
        ("subagents/local/agent.ts", ""),
        ("subagents/local/tools/worker.ts", ""),
    ];
    if remote_origin.is_some() {
        files.push(("subagents/remote.ts", ""));
    }
    let project = build_memory_agent_project(MemoryAgentProjectInput::default().agent_files(files));
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        adam_discover::path::join2(&project.agent_root, "channels/eve.ts"),
        ModuleNamespace::default_export(Export::Channel(eve_channel())),
    );
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.default_tools = Some(false);
    agent.experimental = Some(
        serde_json::from_value(json!({"workflow":{"retention":"default"}}))
            .expect("fixture retains completed journals for accounting replay assertions"),
    );
    agent.description = Some("Native nested completion child".into());
    for path in ["agent.ts", "subagents/local/agent.ts"] {
        loader.insert(
            adam_discover::path::join2(&project.agent_root, path),
            ModuleNamespace::default_export(Export::Agent(Arc::new(agent.clone()))),
        );
    }
    for (path, tool) in [
        ("tools/delegate.ts", delegate_tool(observations.clone())),
        ("tools/worker.ts", worker_tool(observations.clone())),
        ("subagents/local/tools/worker.ts", worker_tool(observations)),
    ] {
        loader.insert(
            adam_discover::path::join2(&project.agent_root, path),
            ModuleNamespace::default_export(Export::Tool(Arc::new(tool))),
        );
    }
    if let Some(origin) = remote_origin {
        let remote = adam_definitions::subagent::define_remote_agent(
            adam_definitions::subagent::RemoteAgentInput {
                description: "Actual second native SessionRuntime".into(),
                forward_principal: Some(false),
                headers: Some(adam_definitions::subagent::HeadersValue::Static(
                    BTreeMap::from([(
                        "authorization".into(),
                        "Bearer nested-native-fixture".into(),
                    )]),
                )),
                url: Some(adam_definitions::subagent::RemoteAgentUrl::Static(
                    origin.into(),
                )),
                ..Default::default()
            },
        );
        loader.insert(
            adam_discover::path::join2(&project.agent_root, "subagents/remote.ts"),
            ModuleNamespace::default_export(remote.into()),
        );
    }
    let discovered = discover_agent_with(
        project.cx(),
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )
    .unwrap();
    let catalog = BuiltInModelCatalog::new();
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let mut diagnostics = Vec::new();
    let manifest =
        adam_compiler::compile_agent_manifest(&discovered.manifest, &env, &mut diagnostics)
            .unwrap();
    assert!(
        !diagnostics
            .iter()
            .any(|d| d.severity == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error),
        "{diagnostics:?}"
    );
    let module_map =
        create_programmatic_compiled_module_map(&manifest, &[&framework], &loader).unwrap();
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(module_map),
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
}
