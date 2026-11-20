use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::manifest::*;
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::{
    AgentSourceBacking, AgentSourceOwner, CompiledModuleBinding, CompiledModuleUsage,
};
use adam_definitions::agent::ModelRouting;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::{HeadersValue, RemoteAgentInput, define_remote_agent};
use adam_runtime::runtime_session::BundledCompiledArtifacts;

pub(super) fn bundle(base_url: &str, resolutions: Arc<AtomicUsize>) -> BundledCompiledArtifacts {
    let binding = |path: &str, runtime_entry| CompiledModuleBinding {
        backing: AgentSourceBacking::Programmatic {
            dependencies: None,
            module_id: path.into(),
            parameters: None,
            registry_id: "workflow-responder-fixture".into(),
            revision: "1".into(),
            semantic_revision: None,
        },
        logical_path: path.into(),
        owner: AgentSourceOwner::Application,
        usage: CompiledModuleUsage {
            compile: true,
            runtime_entry,
        },
    };
    let remote_binding = binding("subagents/child.rs", true);
    let remote = CompiledRemoteAgentNode {
        remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
        backing: ResourceBacking {
            kind: ResourceBackingKind,
            source_path: "subagents/child.rs".into(),
        },
        binding: remote_binding.clone(),
        description: "Remote workflow".into(),
        entry_path: "/app/agent/subagents/child.rs".into(),
        logical_path: "subagents/child.rs".into(),
        name: "child".into(),
        node_id: "child".into(),
        owner: AgentSourceOwner::Application,
        parent_node_id: ROOT_COMPILED_AGENT_NODE_ID.into(),
        path: "/eve/v1/session".into(),
        root_path: "/app/agent".into(),
        source_id: "child".into(),
        source_kind: Default::default(),
        export_name: None,
        output_schema: None,
        tool: Some(true),
        url: Some(base_url.into()),
    };
    let config = CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: Default::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "workflow-responder".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(CompiledRuntimeModelReference {
            id: "mock/test".into(),
            routing: ModelRouting::Gateway {
                target: "mock".into(),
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
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".into(), binding("agent.rs", false));
    bindings.insert("sandbox".into(), binding("sandbox.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            remote_agents: vec![remote],
            sandbox: Some(CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "fixture".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .unwrap();
    let definition = define_remote_agent(RemoteAgentInput {
        description: "Remote workflow".into(),
        url: Some(base_url.into()),
        headers: Some(HeadersValue::Resolver(Arc::new(move || {
            resolutions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(BTreeMap::from([(
                    "authorization".into(),
                    "Bearer fixture-router".into(),
                )]))
            })
        }))),
        ..Default::default()
    });
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "child".into(),
        ModuleNamespace::default_export(definition.into()),
    );
    modules.insert(
        "sandbox".into(),
        ModuleNamespace::default_export(adam_definitions::Export::Sandbox(Arc::new(
            adam_definitions::sandbox::SandboxDefinition::Own(
                adam_definitions::sandbox::OwnSandboxDefinition {
                    backend: None,
                    description: None,
                    on_session: None,
                    bootstrap: None,
                    revalidation_key: None,
                },
            ),
        ))),
    );
    BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap {
            nodes: indexmap::IndexMap::from_iter([(
                ROOT_COMPILED_AGENT_NODE_ID.into(),
                CompiledModuleNodeScope { modules },
            )]),
        }),
    }
}
