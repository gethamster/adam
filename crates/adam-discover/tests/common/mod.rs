#![allow(dead_code)]

use adam_discover::diagnostics::DiscoverDiagnostic;
use adam_discover::discover_agent::{DiscoverAgentInput, DiscoverAgentResult, discover_agent};
use adam_discover::testing::{
    MemoryAgentProject, MemoryAgentProjectInput, build_memory_agent_project,
};
use serde_json::Value;

pub const EXTENSION_COMPATIBILITY_MANIFEST: &str = r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"0.0.0-test","requires":{"extension":1,"tool":1}}"#;

pub fn project(input: MemoryAgentProjectInput) -> MemoryAgentProject {
    build_memory_agent_project(input)
}

pub fn discover(project: &MemoryAgentProject) -> DiscoverAgentResult {
    discover_agent(
        DiscoverAgentInput::new(&project.agent_root, &project.app_root)
            .source(&project.source)
            .grammar(&project.grammar),
    )
    .expect("discovery succeeds")
}

pub fn codes(diagnostics: &[DiscoverDiagnostic]) -> Vec<&str> {
    diagnostics.iter().map(|d| d.code.as_str()).collect()
}

pub fn json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("serializes")
}

/// `expect(actual).toMatchObject(expected)`: every key in `expected` must match recursively; extra
/// keys in `actual` objects are ignored, arrays must match element-wise (same length).
pub fn assert_match_object(actual: &Value, expected: &Value) {
    fn matches(actual: &Value, expected: &Value, path: &str, mismatches: &mut Vec<String>) {
        match (actual, expected) {
            (Value::Object(actual_map), Value::Object(expected_map)) => {
                for (key, expected_value) in expected_map {
                    match actual_map.get(key) {
                        Some(actual_value) => matches(
                            actual_value,
                            expected_value,
                            &format!("{path}.{key}"),
                            mismatches,
                        ),
                        None => mismatches
                            .push(format!("{path}.{key}: missing (expected {expected_value})")),
                    }
                }
            }
            (Value::Array(actual_items), Value::Array(expected_items)) => {
                if actual_items.len() != expected_items.len() {
                    mismatches.push(format!(
                        "{path}: array length {} != expected {}",
                        actual_items.len(),
                        expected_items.len()
                    ));
                    return;
                }
                for (index, (a, e)) in actual_items.iter().zip(expected_items).enumerate() {
                    matches(a, e, &format!("{path}[{index}]"), mismatches);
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

pub fn contains_object_matching(actual: &[Value], expected: &Value) -> bool {
    actual.iter().any(|item| {
        let mut mismatches = Vec::new();
        fn matches(actual: &Value, expected: &Value, mismatches: &mut Vec<String>) {
            match (actual, expected) {
                (Value::Object(a), Value::Object(e)) => {
                    for (k, ev) in e {
                        match a.get(k) {
                            Some(av) => matches(av, ev, mismatches),
                            None => mismatches.push(k.clone()),
                        }
                    }
                }
                _ => {
                    if actual != expected {
                        mismatches.push("value".into());
                    }
                }
            }
        }
        matches(item, expected, &mut mismatches);
        mismatches.is_empty()
    })
}
