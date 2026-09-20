#![allow(dead_code)]

use std::sync::Arc;

use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::source_graph::{
    AgentSourceRegistry, ProgrammaticAgentModule, ProgrammaticAgentSource, SourceApplyTo,
    create_agent_source_registry,
};
use adam_compiler::testing::TestEnvironment;
use adam_definitions::Export;
use adam_discover::manifest::{
    AgentSourceManifest, CreateAgentSourceManifestInput, create_agent_source_manifest,
};
use serde_json::Value;

pub fn manifest() -> AgentSourceManifest {
    create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: Some("source-test".into()),
        agent_root: "/virtual/source-test/agent".into(),
        app_root: "/virtual/source-test".into(),
        ..Default::default()
    })
}

/// A programmatic module whose default export is a fixed value.
pub fn module(logical_path: &str, export: Export) -> ProgrammaticAgentModule {
    ProgrammaticAgentModule::default_export(logical_path, move || Ok(export.clone()))
}

/// A programmatic module whose default export is produced by a factory.
pub fn module_with(
    logical_path: &str,
    factory: impl Fn() -> Export + Send + Sync + 'static,
) -> ProgrammaticAgentModule {
    ProgrammaticAgentModule::default_export(logical_path, move || Ok(factory()))
}

pub fn registry(modules: Vec<ProgrammaticAgentModule>) -> AgentSourceRegistry {
    create_agent_source_registry(
        vec![(
            SourceApplyTo::Root,
            ProgrammaticAgentSource {
                id: "test:application".into(),
                modules,
                revision: "test:application:v1".into(),
            },
        )],
        vec![],
    )
    .expect("registry")
}

pub fn json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("serializes")
}

pub fn compile(
    test: &TestEnvironment,
    registries: Vec<&AgentSourceRegistry>,
    manifest: &AgentSourceManifest,
) -> adam_compiler::CompileResult<adam_compiler::CompiledAgentManifest> {
    let env: CompileEnvironment = test.env(registries);
    let mut diagnostics = Vec::new();
    adam_compiler::compile_agent_manifest(manifest, &env, &mut diagnostics)
}

pub fn agent(model: &str) -> Export {
    Export::Agent(Arc::new(adam_definitions::agent::AgentDefinition::new(
        model,
    )))
}

/// `expect(actual).toMatchObject(expected)`.
pub fn assert_match_object(actual: &Value, expected: &Value) {
    fn matches(actual: &Value, expected: &Value, path: &str, mismatches: &mut Vec<String>) {
        match (actual, expected) {
            (Value::Object(a), Value::Object(e)) => {
                for (key, ev) in e {
                    match a.get(key) {
                        Some(av) => matches(av, ev, &format!("{path}.{key}"), mismatches),
                        None => mismatches.push(format!("{path}.{key}: missing (expected {ev})")),
                    }
                }
            }
            (Value::Array(a), Value::Array(e)) => {
                if a.len() != e.len() {
                    mismatches.push(format!(
                        "{path}: array length {} != expected {}",
                        a.len(),
                        e.len()
                    ));
                    return;
                }
                for (i, (av, ev)) in a.iter().zip(e).enumerate() {
                    matches(av, ev, &format!("{path}[{i}]"), mismatches);
                }
            }
            _ => {
                if actual != expected {
                    mismatches.push(format!("{path}: {actual} != expected {expected}"));
                }
            }
        }
    }
    let mut mismatches = Vec::new();
    matches(actual, expected, "$", &mut mismatches);
    assert!(
        mismatches.is_empty(),
        "toMatchObject failed:\n{}",
        mismatches.join("\n")
    );
}

pub fn object_matches(actual: &Value, expected: &Value) -> bool {
    fn matches(actual: &Value, expected: &Value) -> bool {
        match (actual, expected) {
            (Value::Object(a), Value::Object(e)) => e
                .iter()
                .all(|(k, ev)| a.get(k).is_some_and(|av| matches(av, ev))),
            _ => actual == expected,
        }
    }
    matches(actual, expected)
}

/// `expect(list).toContainEqual(expect.objectContaining(expected))`.
pub fn contains_object(list: &[Value], expected: &Value) -> bool {
    list.iter().any(|item| object_matches(item, expected))
}
