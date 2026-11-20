//! One bundled root agent for test binaries that resolve the compiled bundle without running a
//! model: `limits.sessionTimeoutMs` is set so the ingress timeout resolution is observable.
#![allow(dead_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub static INLINE_EFFECTS: AtomicUsize = AtomicUsize::new(0);
pub static INLINE_RETURNED: tokio::sync::Notify = tokio::sync::Notify::const_new();

use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use serde_json::json;

/// Installs one bundled root agent (`limits.sessionTimeoutMs: 86_400_000`) for the whole binary.
pub async fn install_bundle() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(install_bundle_snapshot);
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("the bundled agent resolves");
}

pub const BUNDLED_SESSION_TIMEOUT_MS: i64 = 86_400_000;

pub fn model_reference(id: &str) -> adam_compiler::manifest::CompiledRuntimeModelReference {
    adam_compiler::manifest::CompiledRuntimeModelReference {
        id: id.into(),
        routing: adam_definitions::agent::ModelRouting::Gateway {
            target: id.split('/').next().unwrap_or_default().into(),
            byok: None,
        },
        context_window_tokens: Some(200_000),
        max_output_tokens: None,
        provider_options: None,
        prompt_cache_ttl: None,
        source: None,
    }
}

fn install_bundle_snapshot() {
    use adam_compiler::manifest::{
        CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledToolDefinition,
        CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
    };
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
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: Some(
            serde_json::from_value(json!({ "sessionTimeoutMs": BUNDLED_SESSION_TIMEOUT_MS }))
                .unwrap(),
        ),
        source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(model_reference("openai/gpt-5.5")),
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
    bindings.insert(
        "kept_effect".to_string(),
        binding("tools/kept_effect.rs", true),
    );
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            tools: vec![CompiledToolDefinition {
                available_in_subagents: None,
                behavior: None,
                description: "Count a retained inline effect".into(),
                execution: None,
                export_name: None,
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
                logical_path: "tools/kept_effect.rs".into(),
                name: "kept_effect".into(),
                output_schema: None,
                requires_approval: false,
                source_id: "kept_effect".into(),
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
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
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
    modules.insert(
        "kept_effect".into(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Tool(
            Arc::new(adam_definitions::tool::ToolDefinition::new(
                "Count a retained inline effect",
                json!({"type":"object"}).as_object().unwrap().clone(),
                Arc::new(|_, _| {
                    Box::pin(async {
                        assert_eq!(INLINE_EFFECTS.fetch_add(1, Ordering::SeqCst), 0);
                        INLINE_RETURNED.notify_one();
                        Ok(adam_definitions::tool::ToolOutcome::Value(
                            json!({"kept":"effect-once"}),
                        ))
                    })
                }),
            )),
        )),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        adam_compiler::module_map::CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap { nodes }),
    });
}
