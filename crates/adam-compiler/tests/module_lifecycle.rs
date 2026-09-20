//! Transliteration of eve's `compiler/module-lifecycle.test.ts` and `load-binding-namespace.test.ts`.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::loader::{BindingNamespaceLoader, MapAuthoredModuleLoader};
use adam_compiler::module_lifecycle::NodeModuleEvaluationContext;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::*;
use common::*;
use indexmap::IndexMap;
use pretty_assertions::assert_eq;

fn programmatic_binding(
    module_id: &str,
    dependencies: Option<IndexMap<String, String>>,
) -> AgentModuleBinding {
    AgentModuleBinding {
        backing: AgentSourceBacking::Programmatic {
            dependencies,
            module_id: module_id.into(),
            parameters: None,
            registry_id: "lifecycle-test".into(),
            revision: "v1".into(),
            semantic_revision: None,
        },
        logical_path: module_id.into(),
        owner: AgentSourceOwner::Application,
    }
}

fn counted(
    calls: &Arc<AtomicUsize>,
    export: adam_definitions::Export,
) -> ProgrammaticNamespaceLoader {
    let calls = Arc::clone(calls);
    Arc::new(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(ModuleNamespace::default_export(export.clone()))
    })
}

#[test]
fn loads_each_namespace_once_across_config_and_resource_compilation() {
    let config_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let source = ProgrammaticAgentSource {
        id: "lifecycle-test".into(),
        modules: vec![
            ProgrammaticAgentModule::new(
                "agent.ts",
                counted(&config_calls, agent("openai/gpt-5.4")),
            ),
            ProgrammaticAgentModule::new(
                "tools/runtime.ts",
                counted(&tool_calls, adam_definitions::Export::DisabledTool),
            ),
        ],
        revision: "v1".into(),
    };
    let registry =
        create_agent_source_registry(vec![(SourceApplyTo::Root, source)], vec![]).unwrap();
    let loader = MapAuthoredModuleLoader::new();
    let context = NodeModuleEvaluationContext::new(vec![&registry], &loader);
    let config = programmatic_binding("agent.ts", None);
    let tool = programmatic_binding("tools/runtime.ts", None);

    context.set_bindings(IndexMap::from([("config".to_string(), config.clone())]));
    let first_config = context.load_namespace("config").unwrap();
    context.set_bindings(IndexMap::from([
        ("config".to_string(), config),
        ("tool".to_string(), tool),
    ]));
    let second_config = context.load_namespace("config").unwrap();
    context.load_namespace("tool").unwrap();
    context.require_runtime_entry("tool");

    assert!(first_config.ptr_eq(&second_config));
    assert_eq!(config_calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    let finalized = context.finalize_bindings().unwrap();
    assert_eq!(
        finalized["config"].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: false
        }
    );
    assert_eq!(
        finalized["tool"].usage,
        CompiledModuleUsage {
            compile: true,
            runtime_entry: true
        }
    );
}

#[test]
fn links_transitive_programmatic_dependencies_into_runtime_entries() {
    let loader = MapAuthoredModuleLoader::new();
    let context = NodeModuleEvaluationContext::new(vec![], &loader);
    context.set_bindings(IndexMap::from([
        (
            "dependency".to_string(),
            programmatic_binding("dependency.ts", None),
        ),
        (
            "root".to_string(),
            programmatic_binding(
                "root.ts",
                Some(IndexMap::from([(
                    "dependency".to_string(),
                    "dependency".to_string(),
                )])),
            ),
        ),
    ]));
    context.require_runtime_entry("root");
    let finalized = context.finalize_bindings().unwrap();
    assert_eq!(
        finalized["dependency"].usage,
        CompiledModuleUsage {
            compile: false,
            runtime_entry: true
        }
    );
    assert_eq!(
        finalized["root"].usage,
        CompiledModuleUsage {
            compile: false,
            runtime_entry: true
        }
    );
}

#[test]
fn rejects_missing_dependencies_cycles_and_unused_selected_bindings() {
    let loader = MapAuthoredModuleLoader::new();
    let missing = NodeModuleEvaluationContext::new(vec![], &loader);
    missing.set_bindings(IndexMap::from([(
        "root".to_string(),
        programmatic_binding(
            "root.ts",
            Some(IndexMap::from([(
                "dependency".to_string(),
                "missing".to_string(),
            )])),
        ),
    )]));
    missing.require_runtime_entry("root");
    assert_eq!(
        missing.finalize_bindings().unwrap_err().message(),
        "Runtime module entry \"missing\" has no selected binding."
    );

    let cyclic = NodeModuleEvaluationContext::new(vec![], &loader);
    cyclic.set_bindings(IndexMap::from([
        (
            "left".to_string(),
            programmatic_binding(
                "left.ts",
                Some(IndexMap::from([("right".to_string(), "right".to_string())])),
            ),
        ),
        (
            "right".to_string(),
            programmatic_binding(
                "right.ts",
                Some(IndexMap::from([("left".to_string(), "left".to_string())])),
            ),
        ),
    ]));
    cyclic.require_runtime_entry("left");
    assert_eq!(
        cyclic.finalize_bindings().unwrap_err().message(),
        "Compiled module dependency cycle includes \"left\"."
    );

    let unused = NodeModuleEvaluationContext::new(vec![], &loader);
    unused.set_bindings(IndexMap::from([(
        "unused".to_string(),
        programmatic_binding("unused.ts", None),
    )]));
    assert_eq!(
        unused.finalize_bindings().unwrap_err().message(),
        "Selected module binding \"unused\" has no compile or runtime usage."
    );
}

#[test]
fn loads_dependencies_once_and_passes_aliases_and_parameters_to_a_template() {
    let template_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(None));
    let template = ProgrammaticAgentSource {
        id: "test:template".into(),
        modules: vec![ProgrammaticAgentModule::new("tools/template.ts", {
            let template_calls = Arc::clone(&template_calls);
            let seen = Arc::clone(&seen);
            Arc::new(move |context| {
                template_calls.fetch_add(1, Ordering::SeqCst);
                *seen.lock().unwrap() = Some((
                    context.dependencies.keys().cloned().collect::<Vec<_>>(),
                    context.parameters.clone(),
                ));
                Ok(ModuleNamespace::default_export(agent("t")))
            })
        })],
        revision: "test:template:v1".into(),
    };
    let registry = create_agent_source_registry(vec![], vec![template]).unwrap();
    let authored = MapAuthoredModuleLoader::new().with(
        "/virtual/dependency.ts",
        ModuleNamespace::default_export(agent("dep")),
    );
    let mut parameters = adam_protocol::JsonObject::new();
    parameters.insert("slot".into(), "derived".into());
    let bindings = IndexMap::from([
        (
            "dependency".to_string(),
            AgentModuleBinding {
                backing: AgentSourceBacking::Filesystem {
                    external_dependencies: vec![],
                    extension_scope: None,
                    source_path: "/virtual/dependency.ts".into(),
                },
                logical_path: "tools/dependency.ts".into(),
                owner: AgentSourceOwner::Application,
            },
        ),
        (
            "derived".to_string(),
            AgentModuleBinding {
                backing: AgentSourceBacking::Programmatic {
                    dependencies: Some(IndexMap::from([(
                        "source".to_string(),
                        "dependency".to_string(),
                    )])),
                    module_id: "tools/template.ts".into(),
                    parameters: Some(parameters),
                    registry_id: "test:template".into(),
                    revision: "test:template:v1".into(),
                    semantic_revision: None,
                },
                logical_path: "tools/derived.ts".into(),
                owner: AgentSourceOwner::framework("test"),
            },
        ),
    ]);
    let loader = BindingNamespaceLoader::from_bindings(bindings, vec![&registry], &authored);
    let first = loader.load("derived").unwrap();
    let second = loader.load("derived").unwrap();
    loader.load("dependency").unwrap();
    assert!(first.ptr_eq(&second));
    assert_eq!(authored.calls().len(), 1);
    assert_eq!(template_calls.load(Ordering::SeqCst), 1);
    let seen = seen.lock().unwrap().clone().unwrap();
    assert_eq!(seen.0, vec!["source".to_string()]);
    assert_eq!(seen.1.get("slot").unwrap(), "derived");
}

#[test]
fn rejects_dependency_cycles_before_evaluating_a_template() {
    let template_calls = Arc::new(AtomicUsize::new(0));
    let template = ProgrammaticAgentSource {
        id: "test:cyclic-template".into(),
        modules: vec![ProgrammaticAgentModule::new(
            "tools/template.ts",
            counted(&template_calls, agent("t")),
        )],
        revision: "test:cyclic-template:v1".into(),
    };
    let registry = create_agent_source_registry(vec![], vec![template]).unwrap();
    let programmatic = |dependency: &str| AgentModuleBinding {
        backing: AgentSourceBacking::Programmatic {
            dependencies: Some(IndexMap::from([(
                "source".to_string(),
                dependency.to_string(),
            )])),
            module_id: "tools/template.ts".into(),
            parameters: None,
            registry_id: "test:cyclic-template".into(),
            revision: "test:cyclic-template:v1".into(),
            semantic_revision: None,
        },
        logical_path: format!("tools/{dependency}.ts"),
        owner: AgentSourceOwner::framework("test"),
    };
    let authored = MapAuthoredModuleLoader::new();
    let loader = BindingNamespaceLoader::from_bindings(
        IndexMap::from([
            ("first".to_string(), programmatic("second")),
            ("second".to_string(), programmatic("first")),
        ]),
        vec![&registry],
        &authored,
    );
    assert_eq!(
        loader.load("first").unwrap_err().message(),
        "Compiled binding dependency cycle includes \"first\"."
    );
    assert_eq!(template_calls.load(Ordering::SeqCst), 0);
}
