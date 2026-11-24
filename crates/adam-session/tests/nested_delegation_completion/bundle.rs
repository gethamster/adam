use super::*;
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::ModelRouting;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
pub async fn install_bundle(gates: Gates) {
    install_bundle_with_probe(gates, None).await;
}
pub async fn install_bundle_with_probe(gates: Gates, probe: Option<CurrentTaskProbe>) {
    install(gates, probe, false, true).await;
}
pub async fn install_approval_bundle(gates: Gates, probe: CurrentTaskProbe) {
    install(gates, Some(probe), true, true).await;
}
pub async fn install_blocking_bundle(
    gates: Gates,
    probe: Option<CurrentTaskProbe>,
    approval: bool,
) {
    install(gates, probe, approval, false).await;
}
async fn install(gates: Gates, probe: Option<CurrentTaskProbe>, approval: bool, background: bool) {
    {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: Some(
                adam_compiler::manifest::CompiledAgentExperimentalDefinition {
                    workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                        retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                        ..Default::default()
                    }),
                },
            ),
            name: "nested-delegation-completion".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: Some(CompiledRuntimeModelReference {
                id: "nested-delegation-mock".into(),
                routing: ModelRouting::Gateway {
                    target: "fixture".into(),
                    byok: None,
                },
                context_window_tokens: Some(200_000),
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            }),
            dynamic_model: None,
        };
        let binding = |logical_path: &str, runtime_entry: bool| {
            adam_compiler::source_graph::CompiledModuleBinding {
                backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                    dependencies: None,
                    module_id: logical_path.into(),
                    parameters: None,
                    registry_id: "tests".into(),
                    revision: "1".into(),
                    semantic_revision: None,
                },
                logical_path: logical_path.into(),
                owner: adam_compiler::source_graph::AgentSourceOwner::Application,
                usage: adam_compiler::source_graph::CompiledModuleUsage {
                    compile: true,
                    runtime_entry,
                },
            }
        };
        let mut bindings = indexmap::IndexMap::new();
        bindings.insert("agent".to_string(), binding("agent.rs", false));
        bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
        let mut tools = Vec::new();
        let mut tool_modules = indexmap::IndexMap::new();
        {
            let name = "worker";
            let logical_path = format!("tools/{name}.rs");
            bindings.insert(name.into(), binding(&logical_path, true));
            tools.push(CompiledToolDefinition {
                available_in_subagents: None,
                behavior: (!background).then(|| adam_definitions::tool::CompiledToolBehavior {
                    handling: Some(adam_definitions::tool::CompiledToolHandling::WorkflowTool {
                        workflow_id: "workflow//nested-completion//worker".into(),
                    }),
                    ..Default::default()
                }),
                description: name.into(),
                execution: if background {
                    Some(serde_json::from_value(json!("background")).expect("background execution"))
                } else {
                    None
                },
                export_name: None,
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(schema()),
                logical_path,
                name: name.into(),
                output_schema: None,
                requires_approval: approval,
                source_id: name.into(),
                workflow_program: None,
                web_search_layout: false,
            });
            tool_modules.insert(
                name.into(),
                adam_compiler::namespace::ModuleNamespace::default_export(
                    adam_definitions::Export::Tool(Arc::new(background_tool_with_probe(
                        gates.clone(),
                        probe.clone(),
                        approval,
                        background,
                    ))),
                ),
            );
        }
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                tools,
                sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                    backend_name: None,
                    description: None,
                    inherits_parent: None,
                    export_name: None,
                    logical_path: "sandbox.rs".into(),
                    revalidation_key: None,
                    source_hash: "test".into(),
                    source_id: "sandbox".into(),
                    source_kind: Default::default(),
                }),
                ..Default::default()
            },
            config,
            Vec::new(),
        )
        .expect("manifest");
        let mut modules = tool_modules;
        modules.insert(
            "sandbox".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Sandbox(Arc::new(
                    adam_definitions::sandbox::SandboxDefinition::Own(
                        adam_definitions::sandbox::OwnSandboxDefinition {
                            backend: None,
                            description: None,
                            on_session: None,
                            bootstrap: None,
                            revalidation_key: None,
                        },
                    ),
                )),
            ),
        );
        let mut nodes = indexmap::IndexMap::new();
        nodes.insert(
            adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
            CompiledModuleNodeScope { modules },
        );
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(
            BundledCompiledArtifacts {
                manifest: Arc::new(manifest),
                metadata: None,
                module_map: Arc::new(CompiledModuleMap { nodes }),
            },
        );
    }
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
}
