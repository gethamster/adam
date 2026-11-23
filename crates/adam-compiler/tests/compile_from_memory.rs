//! Transliteration of eve's `compiler/compile-from-memory.test.ts`, `manifest.test.ts` and
//! `module-map.test.ts`.

mod common;

use adam_compiler::compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemorySkillInput, CompileFromMemoryToolInput,
    compile_from_memory,
};
use adam_compiler::manifest::{
    COMPILED_AGENT_MANIFEST_KIND, COMPILED_AGENT_MANIFEST_VERSION, CompiledSubagentAgent,
    CompiledSubagentNode, ROOT_COMPILED_AGENT_NODE_ID, ResourceBacking, ResourceBackingKind,
    create_compiled_agent_node_manifest,
};
use adam_compiler::module_map::{
    CompiledModuleMap, CompiledModuleNodeScope, collect_runtime_module_bindings_for_manifest,
    create_compiled_module_map_source,
};
use adam_compiler::normalize_manifest::split_node_manifest;
use adam_compiler::source_graph::{
    AgentSourceBacking, AgentSourceOwner, CompiledModuleBinding, CompiledModuleUsage,
};
use adam_compiler::testing::{TestEnvironment, noop_execute};
use adam_compiler::validate_artifact::{
    validate_compiled_agent_manifest, validate_compiled_module_map,
};
use adam_definitions::agent::{
    AgentDefinition, Experimental, Limits, SessionUsageLimit, WorkflowConfig, WorkflowRetention,
};
use adam_protocol::Limit;
use common::*;
use indexmap::IndexMap;
use pretty_assertions::assert_eq;
use serde_json::json;

fn from_memory(
    test: &TestEnvironment,
    input: CompileFromMemoryInput,
) -> adam_compiler::compile_from_memory::CompileFromMemoryResult {
    compile_from_memory(&test.framework, &test.catalog, input).unwrap()
}

#[test]
fn uses_the_ordinary_source_compiler_for_defaults_and_authored_config() {
    let test = TestEnvironment::eve();
    let result = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4"));
    let manifest = &result.manifest;
    assert_eq!(
        manifest.kind.clone(),
        adam_compiler::manifest::CompiledAgentManifestKind
    );
    assert_eq!(json(&manifest.kind), json!(COMPILED_AGENT_MANIFEST_KIND));
    assert_eq!(manifest.version, COMPILED_AGENT_MANIFEST_VERSION);
    assert_eq!(manifest.config.model.as_ref().unwrap().id, "openai/gpt-5.4");
    assert_eq!(manifest.config.name, "memory-agent");
    assert_eq!(manifest.config.source.logical_path, "agent.ts");
    assert_eq!(manifest.sandbox.logical_path, "sandbox.ts");
    assert_eq!(
        manifest.bindings[&manifest.config.source.source_id].owner,
        AgentSourceOwner::Application
    );
    assert_eq!(
        manifest.bindings[&manifest.config.source.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: false
        }
    );
    assert_eq!(
        manifest.bindings[&manifest.sandbox.source_id].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
    assert!(contains_object(
        json(&manifest.source_composition.entries)
            .as_array()
            .unwrap(),
        &json!({"kind": "shadowed", "source": {"logicalPath": "agent.ts", "owner": {"kind": "framework"}}, "winnerSourceId": manifest.config.source.source_id})
    ));
    assert!(
        result
            .module_map
            .nodes
            .contains_key(ROOT_COMPILED_AGENT_NODE_ID)
    );
    validate_compiled_module_map(manifest, &result.module_map).unwrap();
}

#[test]
fn projects_authored_tools_and_skills_as_selected_programmatic_modules() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.tools.push(CompileFromMemoryToolInput {
        name: "weather".into(),
        description: Some("Gets the weather.".into()),
        input_schema: Some(adam_compiler::testing::object_schema()),
        output_schema: Some(adam_compiler::testing::object_schema()),
        execute: Some(noop_execute()),
        approval: None,
    });
    input.skills.push(CompileFromMemorySkillInput {
        name: "greetings".into(),
        description: "Say hi".into(),
        markdown: Some("# greet\n".into()),
    });
    let result = from_memory(&test, input);
    let manifest = &result.manifest;
    let weather = manifest
        .tools
        .iter()
        .find(|tool| tool.name == "weather")
        .unwrap();
    assert_eq!(weather.description, "Gets the weather.");
    assert!(weather.has_execute);
    assert_eq!(weather.logical_path, "tools/weather.ts");
    assert_eq!(json(&weather.output_schema), json!({"type": "object"}));
    assert_eq!(
        manifest.bindings[&weather.source_id].owner,
        AgentSourceOwner::Application
    );
    assert!(
        result.module_map.nodes[ROOT_COMPILED_AGENT_NODE_ID]
            .modules
            .contains_key(&weather.source_id)
    );
    let skill = manifest
        .skills
        .iter()
        .find(|entry| entry.name == "greetings")
        .unwrap();
    assert_eq!(skill.description, "Say hi");
    assert_eq!(skill.logical_path, "skills/greetings.ts");
    assert_eq!(skill.markdown, "# greet\n");
    assert_eq!(json(&skill.source_kind), json!("module"));
    assert!(skill.owner.is_none());
    assert_eq!(
        manifest.bindings[&skill.source_id].owner,
        AgentSourceOwner::Application
    );
}

#[test]
fn preserves_roots_and_passes_the_serialized_manifest_schema() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.agent_root = Some("/app/agent".into());
    input.app_root = Some("/app".into());
    input.name = Some("custom-agent".into());
    let result = from_memory(&test, input);
    assert_eq!(result.manifest.agent_root, "/app/agent");
    assert_eq!(result.manifest.app_root, "/app");
    assert_eq!(result.manifest.config.name, "custom-agent");
    let round: adam_compiler::CompiledAgentManifest =
        serde_json::from_str(&serde_json::to_string(&result.manifest).unwrap()).unwrap();
    assert_eq!(round, result.manifest);
}

#[test]
fn round_trips_a_real_compiled_graph_through_the_serialized_schema() {
    let test = TestEnvironment::eve();
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.experimental = Some(Experimental {
        workflow: Some(WorkflowConfig {
            model_calls_per_step: Some(4),
            retention: Some(WorkflowRetention::Zero),
            world: None,
        }),
    });
    agent.limits = Some(Limits {
        session_usage: Some(SessionUsageLimit::new(|usage| {
            Ok(usage.window.cost_usd.unwrap_or_default() >= 1.5)
        })),
        ..Default::default()
    });
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.agent = Some(agent);
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    let result = from_memory(&test, input);
    let parsed: adam_compiler::CompiledAgentManifest =
        serde_json::from_str(&serde_json::to_string(&result.manifest).unwrap()).unwrap();
    assert_eq!(parsed.version, COMPILED_AGENT_MANIFEST_VERSION);
    let workflow = parsed
        .config
        .experimental
        .as_ref()
        .unwrap()
        .workflow
        .as_ref()
        .unwrap();
    assert_eq!(workflow.model_calls_per_step, Some(4));
    assert_eq!(workflow.retention, Some(WorkflowRetention::Zero));
    assert_eq!(parsed.config.limits.unwrap().session_usage, Some(true));
    validate_compiled_agent_manifest(&parsed).unwrap();
}

#[test]
fn round_trips_agent_tool_configuration() {
    let test = TestEnvironment::eve();
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.tool = Some(false);
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.agent = Some(agent);
    let result = from_memory(&test, input);
    assert_eq!(result.manifest.config.tool, Some(false));
}

#[test]
fn rejects_a_missing_required_binding() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    let mut manifest = from_memory(&test, input).manifest;
    let weather = manifest
        .tools
        .iter()
        .find(|t| t.name == "weather")
        .unwrap()
        .source_id
        .clone();
    manifest.bindings.shift_remove(&weather);
    assert!(
        validate_compiled_agent_manifest(&manifest)
            .unwrap_err()
            .message()
            .contains("has no compiled binding")
    );
}

#[test]
fn requires_strict_lifecycle_usage_on_every_serialized_binding() {
    let test = TestEnvironment::eve();
    let mut manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let source_id = manifest.config.source.source_id.clone();
    let mut value = json(&manifest);
    value["bindings"][&source_id]
        .as_object_mut()
        .unwrap()
        .remove("usage");
    assert!(serde_json::from_value::<adam_compiler::CompiledAgentManifest>(value).is_err());
    manifest.bindings[&source_id].usage = CompiledModuleUsage {
        compile: false,
        runtime_entry: false,
    };
    assert!(
        validate_compiled_agent_manifest(&manifest)
            .unwrap_err()
            .message()
            .contains(&format!(
                "compiled binding \"{source_id}\" has no compile or runtime usage"
            ))
    );
}

#[test]
fn rejects_unreferenced_bindings_and_invalid_route_provenance() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let config_binding = manifest.bindings[&manifest.config.source.source_id].clone();
    let mut orphaned = manifest.clone();
    orphaned.bindings.insert("orphan".into(), config_binding);
    assert!(
        validate_compiled_agent_manifest(&orphaned)
            .unwrap_err()
            .message()
            .contains("is not referenced")
    );

    let mut dangling = manifest.clone();
    dangling
        .channel_routes
        .shadowed
        .push(adam_compiler::manifest::CompiledShadowedChannelRoute {
            method: adam_definitions::channel::ChannelRouteMethod::Get,
            source: adam_compiler::source_graph::AgentSourceDescriptor {
                backing: AgentSourceBacking::Resource {
                    source_path: "/virtual/channels/loser.ts".into(),
                },
                form: adam_compiler::source_graph::AgentSourceForm::Direct,
                layer: adam_compiler::source_graph::AgentSourceLayer::Application,
                logical_path: "channels/loser.ts".into(),
                owner: AgentSourceOwner::Application,
                source_id: "loser".into(),
            },
            url_path: "/loser".into(),
            winner_source_id: "missing".into(),
        });
    assert!(
        validate_compiled_agent_manifest(&dangling)
            .unwrap_err()
            .message()
            .contains("dangling winner")
    );
}

#[test]
fn rejects_module_maps_whose_keys_diverge_from_runtime_entries() {
    let test = TestEnvironment::eve();
    let result = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4"));
    let mut nodes = result.module_map.nodes.clone();
    let root = nodes.get_mut(ROOT_COMPILED_AGENT_NODE_ID).unwrap();
    root.modules.insert(
        "orphan".into(),
        adam_compiler::namespace::ModuleNamespace::default(),
    );
    let module_map = CompiledModuleMap { nodes };
    assert!(
        validate_compiled_module_map(&result.manifest, &module_map)
            .unwrap_err()
            .message()
            .contains("do not match its bindings")
    );
    let _ = CompiledModuleNodeScope::default();
}

fn subagent_node(
    manifest: &adam_compiler::CompiledAgentManifest,
    name: &str,
    node_id: &str,
    parent_node_id: &str,
    source_id: &str,
) -> CompiledSubagentNode {
    let (input, config) = split_node_manifest(manifest.node.clone());
    CompiledSubagentNode {
        backing: ResourceBacking {
            kind: ResourceBackingKind,
            source_path: format!("/virtual/subagents/{name}"),
        },
        entry_path: format!("/virtual/subagents/{name}"),
        logical_path: format!("subagents/{name}"),
        name: name.into(),
        node_id: node_id.into(),
        owner: AgentSourceOwner::Application,
        parent_node_id: parent_node_id.into(),
        root_path: format!("/virtual/subagents/{name}"),
        source_id: source_id.into(),
        export_name: None,
        agent: CompiledSubagentAgent::Static {
            agent: create_compiled_agent_node_manifest(input, config).unwrap(),
            description: format!("{name} agent."),
        },
    }
}

#[test]
fn rejects_a_compiled_subagent_named_agent() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let mut corrupted = manifest.clone();
    corrupted.subagents = vec![subagent_node(
        &manifest,
        "agent",
        "agent-node",
        "__root__",
        "agent-source",
    )];
    assert!(
        validate_compiled_agent_manifest(&corrupted)
            .unwrap_err()
            .message()
            .contains("subagent name \"agent\" is reserved for the built-in root-copy target")
    );
}

#[test]
fn rejects_a_disconnected_subagent_parent_cycle() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let mut corrupted = manifest.clone();
    corrupted.subagents = vec![
        subagent_node(
            &manifest,
            "parent",
            "parent-node",
            "child-node",
            "parent-source",
        ),
        subagent_node(
            &manifest,
            "child",
            "child-node",
            "parent-node",
            "child-source",
        ),
    ];
    assert!(
        validate_compiled_agent_manifest(&corrupted)
            .unwrap_err()
            .message()
            .contains("subagent graph contains a cycle")
    );
}

#[test]
fn rejects_removed_experimental_fields_in_compiled_manifests() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let mut value = json(&manifest);
    value["config"]["experimental"] = json!({"subagentPersistentSessions": true});
    assert!(serde_json::from_value::<adam_compiler::CompiledAgentManifest>(value.clone()).is_err());
    value["config"]["experimental"] = json!({"tasks": true});
    assert!(serde_json::from_value::<adam_compiler::CompiledAgentManifest>(value).is_err());
}

#[test]
fn renders_every_runtime_binding_and_no_compile_only_or_shadowed_source() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    let manifest = from_memory(&test, input).manifest;
    let source = create_compiled_module_map_source(&manifest).unwrap();
    for (source_id, binding) in &manifest.bindings {
        let quoted = serde_json::to_string(source_id).unwrap();
        assert_eq!(
            source.contains(&format!("{quoted}: ")),
            binding.usage.runtime_entry,
            "{source_id}"
        );
    }
    for entry in &manifest.source_composition.entries {
        if let adam_compiler::source_graph::AgentSourceCompositionEntry::Shadowed {
            source: shadowed,
            ..
        } = entry
        {
            assert!(!source.contains(&format!(
                "{}: ",
                serde_json::to_string(&shadowed.source_id).unwrap()
            )));
        }
    }
    assert!(source.contains("eve:default-sandbox:v1"));
}

#[test]
fn collects_exactly_the_runtime_node_bindings_plus_explicit_remote_bindings() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    input.tools.push(CompileFromMemoryToolInput::named("echo"));
    let manifest = from_memory(&test, input).manifest;
    let collected: Vec<String> =
        collect_runtime_module_bindings_for_manifest(&manifest.node.resources)
            .unwrap()
            .into_iter()
            .map(|entry| entry.source_id)
            .collect();
    let mut expected: Vec<String> = manifest
        .bindings
        .iter()
        .filter(|(_, binding)| binding.usage.runtime_entry)
        .map(|(id, _)| id.clone())
        .collect();
    adam_discover::collate::sort_locale(&mut expected);
    assert_eq!(collected, expected);
}

#[test]
fn uses_the_selected_semantic_revision_in_generated_programmatic_loads() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let sandbox_binding = &manifest.bindings[&manifest.sandbox.source_id];
    assert!(
        matches!(&sandbox_binding.backing, AgentSourceBacking::Programmatic { semantic_revision: Some(r), .. } if r == "eve:default-sandbox:v1")
    );
}

#[test]
fn loads_extension_bindings_with_their_logical_mount_namespace() {
    let test = TestEnvironment::eve();
    let mut manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let mut ids: Vec<String> = manifest.bindings.keys().cloned().collect();
    ids.sort();
    let (extension_source_id, application_source_ids) = ids.split_first().unwrap();
    manifest.bindings[extension_source_id] = CompiledModuleBinding {
        backing: AgentSourceBacking::Filesystem {
            external_dependencies: vec![],
            extension_scope: Some(adam_compiler::source_graph::ExtensionScope {
                namespace: "renamed-mount".into(),
                source_root: "/extension".into(),
            }),
            source_path: "/extension/tool.ts".into(),
        },
        logical_path: "tools/renamed-mount__tool.ts".into(),
        owner: AgentSourceOwner::extension("renamed-mount", "@acme/crm"),
        usage: CompiledModuleUsage {
            compile: true,
            runtime_entry: true,
        },
    };
    for source_id in application_source_ids {
        let existing = manifest.bindings[source_id].clone();
        manifest.bindings[source_id] = CompiledModuleBinding {
            backing: AgentSourceBacking::Filesystem {
                external_dependencies: vec![],
                extension_scope: None,
                source_path: format!("/application/{source_id}.ts"),
            },
            logical_path: existing.logical_path,
            owner: AgentSourceOwner::Application,
            usage: existing.usage,
        };
    }
    let mut loader = adam_compiler::MapAuthoredModuleLoader::new();
    for binding in manifest.bindings.values() {
        if let AgentSourceBacking::Filesystem { source_path, .. } = &binding.backing {
            loader.insert(
                source_path.clone(),
                adam_compiler::namespace::ModuleNamespace::default(),
            );
        }
    }
    adam_compiler::module_map::create_programmatic_compiled_module_map(&manifest, &[], &loader)
        .unwrap();
    let calls = loader.calls();
    assert!(calls.contains(&(
        "/extension/tool.ts".to_string(),
        Some("renamed-mount".to_string())
    )));
    assert!(
        calls
            .iter()
            .filter(|(path, _)| path.starts_with("/application/"))
            .all(|(_, scope)| scope.is_none())
    );
}

#[test]
fn orders_and_renders_programmatic_dependencies_in_generated_maps() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    let mut manifest = from_memory(&test, input).manifest;
    let tool_source_id = manifest
        .tools
        .iter()
        .find(|t| t.name == "weather")
        .unwrap()
        .source_id
        .clone();
    let config_source_id = manifest.config.source.source_id.clone();
    let AgentSourceBacking::Programmatic {
        module_id,
        registry_id,
        revision,
        semantic_revision,
        ..
    } = manifest.bindings[&tool_source_id].backing.clone()
    else {
        panic!("expected a programmatic tool binding");
    };
    let mut parameters = adam_protocol::JsonObject::new();
    parameters.insert("role".into(), "derived".into());
    manifest.bindings[&tool_source_id].backing = AgentSourceBacking::Programmatic {
        dependencies: Some(IndexMap::from([(
            "config".to_string(),
            config_source_id.clone(),
        )])),
        module_id,
        parameters: Some(parameters),
        registry_id,
        revision,
        semantic_revision,
    };
    manifest.bindings[&config_source_id].usage.runtime_entry = true;
    let ordered: Vec<String> =
        collect_runtime_module_bindings_for_manifest(&manifest.node.resources)
            .unwrap()
            .into_iter()
            .map(|entry| entry.source_id)
            .collect();
    assert!(
        ordered.iter().position(|id| *id == config_source_id)
            < ordered.iter().position(|id| *id == tool_source_id)
    );
    let source = create_compiled_module_map_source(&manifest).unwrap();
    assert!(source.contains("\"role\": \"derived\""));
}

#[test]
fn rejects_missing_and_cyclic_programmatic_binding_dependencies() {
    let test = TestEnvironment::eve();
    let manifest = from_memory(&test, CompileFromMemoryInput::model("openai/gpt-5.4")).manifest;
    let source_id = manifest.config.source.source_id.clone();
    let with_dependency = |dependency: &str| {
        let mut corrupted = manifest.clone();
        if let AgentSourceBacking::Programmatic { dependencies, .. } =
            &mut corrupted.bindings[&source_id].backing
        {
            *dependencies = Some(IndexMap::from([(
                "dep".to_string(),
                dependency.to_string(),
            )]));
        }
        corrupted
    };
    assert!(
        validate_compiled_agent_manifest(&with_dependency("missing-source"))
            .unwrap_err()
            .message()
            .contains(&format!(
                "programmatic binding \"{source_id}\" depends on missing binding \"missing-source\""
            ))
    );
    assert!(
        validate_compiled_agent_manifest(&with_dependency(&source_id))
            .unwrap_err()
            .message()
            .contains(&format!(
                "programmatic binding dependency cycle includes \"{source_id}\""
            ))
    );
}

#[test]
fn compiled_manifest_golden() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.revision = Some("memory-generation:test".into());
    input
        .tools
        .push(CompileFromMemoryToolInput::named("weather"));
    input.skills.push(CompileFromMemorySkillInput {
        name: "greetings".into(),
        description: "Say hi".into(),
        markdown: None,
    });
    let manifest = from_memory(&test, input).manifest;
    insta::assert_snapshot!(serde_json::to_string_pretty(&manifest).unwrap());
}

#[test]
fn keeps_agent_approval_as_a_live_runtime_entry_without_serializing_the_policy() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let mut agent = AgentDefinition::new("openai/gpt-5.4");
    agent.approval = Some(
        adam_definitions::approval::Approval::always()
            .request_policy()
            .clone(),
    );
    input.agent = Some(agent);
    let compiled = from_memory(&test, input);
    assert!(compiled.manifest.config.has_approval);
    assert!(
        compiled.manifest.bindings[&compiled.manifest.config.source.source_id]
            .usage
            .runtime_entry
    );
    let serialized = serde_json::to_value(&compiled.manifest).unwrap();
    assert_eq!(serialized["config"]["hasApproval"], true);
    assert!(serialized["config"].get("approval").is_none());
    validate_compiled_module_map(&compiled.manifest, &compiled.module_map).unwrap();
}

#[test]
fn usage_callbacks_require_their_actual_config_runtime_entry() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.limits = Some(Limits {
        session_usage: Some(SessionUsageLimit::new(|usage| {
            Ok(usage.total.output_tokens >= 100)
        })),
        ..Default::default()
    });
    let result = from_memory(&test, input);
    let source = &result.manifest.config.source.source_id;
    assert_eq!(
        result
            .manifest
            .config
            .limits
            .as_ref()
            .unwrap()
            .session_usage,
        Some(true)
    );
    assert!(result.manifest.bindings[source].usage.runtime_entry);
    assert!(
        result.module_map.nodes[ROOT_COMPILED_AGENT_NODE_ID]
            .modules
            .contains_key(source)
    );
    validate_compiled_module_map(&result.manifest, &result.module_map).unwrap();
    let mut missing = result.module_map.clone();
    missing
        .nodes
        .get_mut(ROOT_COMPILED_AGENT_NODE_ID)
        .unwrap()
        .modules
        .shift_remove(source);
    assert!(validate_compiled_module_map(&result.manifest, &missing).is_err());
}

#[test]
fn explicit_false_survives_compilation_and_old_readers_refuse_new_markers() {
    let test = TestEnvironment::eve();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.limits = Some(Limits {
        session_usage: Some(SessionUsageLimit::Off),
        ..Default::default()
    });
    let result = from_memory(&test, input);
    let limits = serde_json::to_value(result.manifest.config.limits).unwrap();
    assert_eq!(limits, json!({"sessionUsage": false}));
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct OldLimits {
        #[serde(default)]
        _session_timeout_ms: Option<Limit<u64>>,
    }
    for value in [false, true] {
        assert!(serde_json::from_value::<OldLimits>(json!({"sessionUsage": value})).is_err());
    }
    assert!(
        !result.manifest.bindings[&result.manifest.config.source.source_id]
            .usage
            .runtime_entry
    );
}

#[test]
fn compiled_usage_markers_refuse_malformed_policies_and_retired_caps() {
    use adam_compiler::manifest::CompiledAgentLimitsDefinition;
    for value in [
        json!({"sessionUsage": null}),
        json!({"sessionUsage": 4}),
        json!({"sessionUsage": "false"}),
        json!({"sessionUsage": {}}),
        json!({"maxInputTokensPerSession": 10}),
        json!({"maxOutputTokensPerSession": false}),
        json!({"maxTokenCostUsdPerSession": 1.5}),
    ] {
        let error = serde_json::from_value::<CompiledAgentLimitsDefinition>(value.clone())
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Rebuild the compiled agent"),
            "{value}: {error}"
        );
        if let Some(field) = value
            .as_object()
            .unwrap()
            .keys()
            .find(|field| field.starts_with("max"))
        {
            assert!(error.contains(field), "{error}");
            assert!(error.contains("unknown field"), "{error}");
        }
    }
    let duplicate = r#"{"sessionUsage":true,"sessionUsage":false}"#;
    let error = serde_json::from_str::<CompiledAgentLimitsDefinition>(duplicate)
        .unwrap_err()
        .to_string();
    assert!(error.contains("duplicate field"), "{error}");
}
