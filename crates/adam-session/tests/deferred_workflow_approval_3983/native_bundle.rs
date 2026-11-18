//! One scoped compiled agent, using the existing native bundle and workflow registration APIs.
use super::*;
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledToolDefinition,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, ToolDefinition, ToolExecution,
};
use adam_runtime::runtime_session::BundledCompiledArtifacts;

pub(super) const WORKFLOW: &str = "workflow//3983-native-session//deploy";

pub(super) fn bundle(effects: Arc<Mutex<Vec<String>>>, denied: bool) -> BundledCompiledArtifacts {
    let schema: JsonObject = json!({"type":"object", "properties":{"service":{"type":"string"}},
        "required":["service"],"additionalProperties":false})
    .as_object()
    .unwrap()
    .clone();
    let body: WorkflowToolExecuteFn = Arc::new(move |input, ctx| {
        let effects = effects.clone();
        Box::pin(async move {
            let output = ctx
                .step(
                    "observe-native-body",
                    input,
                    Arc::new(move |input| {
                        let effects = effects.clone();
                        Box::pin(async move {
                            effects.lock().unwrap().push("deploy".into());
                            Ok(input)
                        })
                    }),
                )
                .await?;
            Ok(ToolOutcome::Stream(Box::pin(futures::stream::iter([
                Ok(json!("approved deployment started")),
                Ok(output),
            ]))))
        })
    });
    register_workflow(WORKFLOW, body.clone());
    let behavior = CompiledToolBehavior {
        handling: Some(CompiledToolHandling::WorkflowTool {
            workflow_id: WORKFLOW.into(),
        }),
        ..Default::default()
    };
    let mut tool = ToolDefinition::new(
        "Deploy a service.",
        schema.clone(),
        Arc::new(|_, _| panic!("native workflow must not use an inline fallback")),
    );
    tool.execution = ToolExecution::Workflow {
        workflow_id: WORKFLOW.into(),
        execute: body,
    };
    tool.behavior = Some(behavior.clone());
    tool.approval = Some(if denied {
        Approval::Policy(Arc::new(|_| {
            Box::pin(async {
                Ok(ApprovalStatus::Denied {
                    reason: Some("Deployment is forbidden.".into()),
                })
            })
        }))
    } else {
        Approval::always()
    });
    let config = CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "3983-native-session".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(CompiledRuntimeModelReference {
            id: "3983-mock".into(),
            routing: ModelRouting::External {
                provider: "fixture".into(),
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
        dynamic_model: None,
    };
    let binding =
        |path: &str, runtime_entry: bool| adam_compiler::source_graph::CompiledModuleBinding {
            backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: path.into(),
            owner: adam_compiler::source_graph::AgentSourceOwner::Application,
            usage: adam_compiler::source_graph::CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".into(), binding("agent.rs", false));
    bindings.insert("sandbox".into(), binding("sandbox.rs", true));
    bindings.insert("deploy".into(), binding("tools/deploy.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            tools: vec![CompiledToolDefinition {
                available_in_subagents: None,
                behavior: Some(behavior),
                description: "Deploy a service.".into(),
                execution: None,
                export_name: None,
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(schema),
                logical_path: "tools/deploy.rs".into(),
                name: "deploy".into(),
                output_schema: None,
                requires_approval: true,
                source_id: "deploy".into(),
                workflow_program: None,
                web_search_layout: false,
            }],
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
    .expect("native compiled fixture manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "deploy".into(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Tool(
            Arc::new(tool),
        )),
    );
    modules.insert(
        "sandbox".into(),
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
    BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap {
            nodes: indexmap::IndexMap::from([(
                adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
                CompiledModuleNodeScope { modules },
            )]),
        }),
    }
}
