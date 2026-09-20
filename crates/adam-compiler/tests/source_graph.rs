//! Transliteration of eve's `compiler/source-graph.test.ts`.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::*;
use adam_definitions::Export;
use common::*;
use indexmap::IndexMap;
use pretty_assertions::assert_eq;

fn source(id: &str, logical_path: &str) -> ProgrammaticAgentSource {
    ProgrammaticAgentSource {
        id: id.into(),
        modules: vec![ProgrammaticAgentModule::new(
            logical_path,
            Arc::new(|_| Ok(ModuleNamespace::default())),
        )],
        revision: format!("{id}:v1"),
    }
}

fn source_with(
    id: &str,
    logical_path: &str,
    load: ProgrammaticNamespaceLoader,
) -> ProgrammaticAgentSource {
    ProgrammaticAgentSource {
        id: id.into(),
        modules: vec![ProgrammaticAgentModule::new(logical_path, load)],
        revision: format!("{id}:v1"),
    }
}

fn candidate(
    registration: &AgentSourceRegistration,
    layer: AgentSourceLayer,
    owner: AgentSourceOwner,
) -> AgentModuleCandidate {
    create_programmatic_module_candidates(layer, "node", &owner, registration).remove(0)
}

#[test]
fn memoizes_definition_factories_within_one_module_namespace() {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory = {
        let calls = Arc::clone(&calls);
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(agent("openai/gpt-5.4"))
        }
    };
    let factory: adam_compiler::namespace::ExportFactory = Arc::new(factory);
    let first_namespace = ModuleNamespace::default_factory(Arc::clone(&factory));
    let second_namespace = ModuleNamespace::default_factory(Arc::clone(&factory));
    let first = first_namespace.get("default").unwrap();
    first.materialize().unwrap();
    first.materialize().unwrap();
    second_namespace
        .get("default")
        .unwrap()
        .materialize()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn loads_registered_templates_with_selected_dependencies_and_serialized_parameters() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::<(
        Vec<String>,
        adam_protocol::JsonObject,
    )>::new()));
    let dependency_source = source_with(
        "test:connection",
        "connections/github.ts",
        Arc::new(|_| Ok(ModuleNamespace::default_export(agent("x")))),
    );
    let template_source = source_with(
        "test:connection-tool-template",
        "tools/connection-tool-template.ts",
        {
            let seen = Arc::clone(&seen);
            Arc::new(move |context| {
                seen.lock().unwrap().push((
                    context.dependencies.keys().cloned().collect(),
                    context.parameters.clone(),
                ));
                Ok(ModuleNamespace::default_export(agent("template")))
            })
        },
    );
    let registry = create_agent_source_registry(
        vec![(SourceApplyTo::Root, dependency_source)],
        vec![template_source],
    )
    .unwrap();
    let dependency = candidate(
        &registry.registrations[0],
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let template = registry
        .templates
        .get("test:connection-tool-template")
        .unwrap();
    let mut parameters = adam_protocol::JsonObject::new();
    parameters.insert("connection".into(), "github".into());
    let derived = instantiate_programmatic_template(InstantiateTemplateInput {
        anchor: &dependency,
        dependencies: IndexMap::from([("connection".to_string(), &dependency)]),
        logical_path: "tools/github.ts",
        owner: AgentSourceOwner::framework("connection-tools"),
        parameters: Some(parameters),
        template,
    })
    .unwrap();

    assert_eq!(registry.registrations.len(), 1);
    assert_eq!(derived.form, AgentSourceForm::Derived);
    assert_eq!(derived.layer, AgentSourceLayer::Application);
    assert_eq!(derived.node_id, "node");
    assert_eq!(
        derived.source_id,
        "test:connection-tool-template:tools/github.ts:from:test:connection:connections/github.ts"
    );
    let composed = compose_agent_module_candidates(&[dependency.clone(), derived.clone()]).unwrap();
    assert_eq!(
        composed.selected.get("tools/github").unwrap().source_id,
        derived.source_id
    );

    let dependency_namespace = ModuleNamespace::default_export(agent("dep"));
    let namespace = load_programmatic_module_namespace(
        &derived.backing,
        &IndexMap::from([("connection".to_string(), dependency_namespace)]),
        &[&registry],
    )
    .unwrap();
    assert!(namespace.get("default").is_some());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, vec!["connection".to_string()]);
    assert_eq!(seen[0].1.get("connection").unwrap(), "github");
}

#[test]
fn inherits_its_anchor_layer_and_yields_to_a_direct_target_in_that_layer() {
    let template_source = source(
        "test:connection-tool-template",
        "tools/connection-tool-template.ts",
    );
    let registry = create_agent_source_registry(vec![], vec![template_source]).unwrap();
    let template = registry
        .templates
        .get("test:connection-tool-template")
        .unwrap();
    let extension_owner = AgentSourceOwner::extension("github", "@acme/github");
    let reg = |id: &str, path: &str| AgentSourceRegistration {
        apply_to: SourceApplyTo::Root,
        source: Arc::new(source(id, path)),
    };
    let extension_connection = candidate(
        &reg("test:extension-connection", "connections/github.ts"),
        AgentSourceLayer::ExtensionPackage,
        extension_owner,
    );
    let application_connection = candidate(
        &reg("test:application-connection", "connections/github.ts"),
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let direct_application_tool = candidate(
        &reg("test:direct-tool", "tools/github.ts"),
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let derive = |anchor: &AgentModuleCandidate| {
        instantiate_programmatic_template(InstantiateTemplateInput {
            anchor,
            dependencies: IndexMap::from([("connection".to_string(), anchor)]),
            logical_path: "tools/github.ts",
            owner: AgentSourceOwner::framework("connection-tools"),
            parameters: None,
            template,
        })
        .unwrap()
    };
    let extension_derived = derive(&extension_connection);
    let application_derived = derive(&application_connection);
    assert_eq!(extension_derived.layer, AgentSourceLayer::ExtensionPackage);
    assert_eq!(application_derived.layer, AgentSourceLayer::Application);
    let composed = compose_agent_module_candidates(&[
        extension_connection.clone(),
        application_connection.clone(),
        extension_derived.clone(),
        application_derived.clone(),
    ])
    .unwrap();
    assert_eq!(
        composed.selected.get("tools/github").unwrap().source_id,
        application_derived.source_id
    );

    let composed = compose_agent_module_candidates(&[
        extension_connection,
        application_connection,
        extension_derived,
        application_derived.clone(),
        direct_application_tool.clone(),
    ])
    .unwrap();
    assert_eq!(
        composed.selected.get("tools/github").unwrap().source_id,
        direct_application_tool.source_id
    );
    assert!(composed.composition.entries.iter().any(|entry| matches!(
        entry,
        AgentSourceCompositionEntry::Shadowed { source, winner_source_id }
            if source.form == AgentSourceForm::Derived && source.source_id == application_derived.source_id && *winner_source_id == direct_application_tool.source_id
    )));
}

#[test]
fn rejects_a_selected_derived_source_when_its_dependency_was_shadowed() {
    let registry = create_agent_source_registry(
        vec![],
        vec![source("test:derived-template", "tools/template.ts")],
    )
    .unwrap();
    let template = registry.templates.get("test:derived-template").unwrap();
    let reg = |id: &str, path: &str| AgentSourceRegistration {
        apply_to: SourceApplyTo::Root,
        source: Arc::new(source(id, path)),
    };
    let dependency = candidate(
        &reg("test:dependency", "tools/input.ts"),
        AgentSourceLayer::ExtensionPackage,
        AgentSourceOwner::extension("example", "@acme/example"),
    );
    let replacement = candidate(
        &reg("test:dependency-replacement", "tools/input.ts"),
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let derived = instantiate_programmatic_template(InstantiateTemplateInput {
        anchor: &dependency,
        dependencies: IndexMap::from([("input".to_string(), &dependency)]),
        logical_path: "tools/output.ts",
        owner: AgentSourceOwner::framework("example"),
        parameters: None,
        template,
    })
    .unwrap();
    let error =
        compose_agent_module_candidates(&[dependency.clone(), replacement, derived.clone()])
            .unwrap_err();
    assert_eq!(
        error.message(),
        format!(
            "Derived programmatic source \"{}\" depends on unselected source \"{}\".",
            derived.source_id, dependency.source_id
        )
    );
}

#[test]
fn rejects_multi_module_templates_and_invalid_anchor_dependencies() {
    let anchor = candidate(
        &AgentSourceRegistration {
            apply_to: SourceApplyTo::Root,
            source: Arc::new(source("test:anchor", "connections/input.ts")),
        },
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let error = create_agent_source_registry(
        vec![],
        vec![ProgrammaticAgentSource {
            id: "test:multi-module-template".into(),
            modules: vec![
                ProgrammaticAgentModule::new(
                    "tools/first.ts",
                    Arc::new(|_| Ok(ModuleNamespace::default())),
                ),
                ProgrammaticAgentModule::new(
                    "tools/second.ts",
                    Arc::new(|_| Ok(ModuleNamespace::default())),
                ),
            ],
            revision: "test:multi-module-template:v1".into(),
        }],
    )
    .unwrap_err();
    assert_eq!(
        error.message(),
        "Programmatic template source \"test:multi-module-template\" must register exactly one module."
    );

    let registry = create_agent_source_registry(
        vec![],
        vec![source("test:raw-template", "tools/template.ts")],
    )
    .unwrap();
    let template = registry.templates.get("test:raw-template").unwrap();
    let other = candidate(
        &AgentSourceRegistration {
            apply_to: SourceApplyTo::Root,
            source: Arc::new(source("test:other", "connections/other.ts")),
        },
        AgentSourceLayer::Application,
        AgentSourceOwner::Application,
    );
    let error = instantiate_programmatic_template(InstantiateTemplateInput {
        anchor: &anchor,
        dependencies: IndexMap::from([("other".to_string(), &other)]),
        logical_path: "tools/output.ts",
        owner: AgentSourceOwner::framework("example"),
        parameters: None,
        template,
    })
    .unwrap_err();
    assert!(
        error
            .message()
            .contains("must include its anchor source as a dependency")
    );
    let mut other_node = other.clone();
    other_node.node_id = "other-node".into();
    let error = instantiate_programmatic_template(InstantiateTemplateInput {
        anchor: &anchor,
        dependencies: IndexMap::from([
            ("input".to_string(), &anchor),
            ("other".to_string(), &other_node),
        ]),
        logical_path: "tools/output.ts",
        owner: AgentSourceOwner::framework("example"),
        parameters: None,
        template,
    })
    .unwrap_err();
    assert!(error.message().contains(&format!(
        "cannot depend on source \"{}\" from another node",
        other.source_id
    )));
}

#[test]
fn canonical_slots_collapse_folder_forms() {
    assert_eq!(
        canonical_source_slot("connections/linear/connection.ts").unwrap(),
        "connections/linear"
    );
    assert_eq!(
        canonical_source_slot("sandbox/sandbox.ts").unwrap(),
        "sandbox"
    );
    assert_eq!(
        canonical_source_slot("skills/triage/SKILL.md").unwrap(),
        "skills/triage"
    );
    assert_eq!(
        canonical_source_slot("tools/billing/refund.rs").unwrap(),
        "tools/billing/refund"
    );
    assert!(canonical_source_slot("../x.ts").is_err());
    assert!(validate_programmatic_logical_path("lib/x.ts").is_err());
    assert!(validate_programmatic_logical_path("tools/x.rs").is_ok());
    assert!(validate_programmatic_logical_path("/abs/tools/x.ts").is_err());
}

#[test]
fn owners_and_backings_serialize_in_eve_key_order() {
    assert_eq!(
        serde_json::to_string(&AgentSourceOwner::framework("memory")).unwrap(),
        "{\"feature\":\"memory\",\"kind\":\"framework\"}"
    );
    assert_eq!(
        serde_json::to_string(&AgentSourceOwner::extension("crm", "@acme/crm")).unwrap(),
        "{\"kind\":\"extension\",\"namespace\":\"crm\",\"packageName\":\"@acme/crm\"}"
    );
    let backing = AgentSourceBacking::Filesystem {
        external_dependencies: vec![],
        extension_scope: None,
        source_path: "/a/b.ts".into(),
    };
    assert_eq!(
        serde_json::to_string(&backing).unwrap(),
        "{\"externalDependencies\":[],\"kind\":\"filesystem\",\"sourcePath\":\"/a/b.ts\"}"
    );
    let round: AgentSourceBacking =
        serde_json::from_str(&serde_json::to_string(&backing).unwrap()).unwrap();
    assert_eq!(round, backing);
    let _ = Export::DisabledTool;
}
