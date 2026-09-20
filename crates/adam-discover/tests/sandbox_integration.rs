//! Transliteration of eve's `discover/sandbox.integration.test.ts`.

mod common;

use adam_discover::grammar::{
    DISCOVER_MODULE_SLOT_COLLISION, DISCOVER_SANDBOX_DIRECTORY_INVALID,
    read_sorted_directory_entries,
};
use adam_discover::sandbox::*;
use adam_discover::testing::{MemoryAgentProject, MemoryAgentProjectInput};
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn discover(project: &MemoryAgentProject) -> DiscoverSandboxSourceResult {
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    discover_sandbox_source(project.cx(), &root_entries, &project.agent_root).unwrap()
}

#[test]
fn returns_no_entries_when_the_agent_has_no_sandbox_folder() {
    let project =
        project(MemoryAgentProjectInput::default().agent_files([("instructions.md", "")]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.sandbox.is_none());
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn discovers_a_sandbox_module_without_a_workspace_folder() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("sandbox/sandbox.ts", "export default {};\n")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.sandbox),
        json!({"sourceKind": "module", "logicalPath": "sandbox/sandbox.ts", "sourceId": "sandbox/sandbox.ts"})
    );
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn discovers_a_workspace_folder_without_a_sandbox_module() {
    let project = project(
        MemoryAgentProjectInput::default().agent_files([("sandbox/workspace/notes.md", "seed")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.sandbox.is_none());
    let workspace = result.sandbox_workspace.unwrap();
    assert_eq!(workspace.logical_path, "sandbox/workspace");
    assert_eq!(workspace.root_entries, ["notes.md"]);
    assert_eq!(workspace.source_id, "sandbox/workspace");
    assert_eq!(workspace.source_path, "/memory/app/agent/sandbox/workspace");
}

#[test]
fn discovers_both_a_sandbox_module_and_a_workspace_folder() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("sandbox/sandbox.ts", "export default {};\n"),
        ("sandbox/workspace/notes.md", "seed"),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.sandbox),
        json!({"sourceKind": "module", "logicalPath": "sandbox/sandbox.ts", "sourceId": "sandbox/sandbox.ts"})
    );
    let workspace = result.sandbox_workspace.unwrap();
    assert_eq!(workspace.logical_path, "sandbox/workspace");
    assert_eq!(workspace.root_entries, ["notes.md"]);
}

#[test]
fn reports_sandbox_folder_empty_when_sandbox_has_no_module_or_workspace() {
    let project =
        project(MemoryAgentProjectInput::default().agent_files([("sandbox/README.md", "ignored")]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_SANDBOX_FOLDER_EMPTY));
    assert!(result.sandbox.is_none());
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn reports_module_slot_collision_when_multiple_sandbox_files_are_present() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("sandbox/sandbox.mjs", "export default {};\n"),
        ("sandbox/sandbox.ts", "export default {};\n"),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_MODULE_SLOT_COLLISION));
    assert_eq!(
        result.diagnostics[0].message,
        "Found multiple sandbox definition modules inside \"sandbox\": \"sandbox.mjs\", \"sandbox.ts\""
    );
    assert!(result.sandbox.is_none());
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn allows_workspace_to_contain_a_skills_subtree() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("sandbox/workspace/skills/shadow.md", "shadowed")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.sandbox_workspace.unwrap().root_entries, ["skills/"]);
}

#[test]
fn discovers_a_top_level_sandbox_module_when_no_sandbox_folder_exists() {
    let project = project(
        MemoryAgentProjectInput::default().agent_files([("sandbox.ts", "export default {};\n")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.sandbox),
        json!({"sourceKind": "module", "logicalPath": "sandbox.ts", "sourceId": "sandbox.ts"})
    );
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn prefers_the_sandbox_folder_when_both_it_and_a_top_level_module_exist() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("sandbox.ts", "export default { ignored: true };\n"),
        ("sandbox/sandbox.ts", "export default {};\n"),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.sandbox),
        json!({"sourceKind": "module", "logicalPath": "sandbox/sandbox.ts", "sourceId": "sandbox/sandbox.ts"})
    );
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn reports_module_slot_collision_when_multiple_top_level_sandbox_files_are_present() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("sandbox.mjs", "export default {};\n"),
        ("sandbox.ts", "export default {};\n"),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_MODULE_SLOT_COLLISION));
    assert_eq!(
        result.diagnostics[0].message,
        "Found multiple top-level sandbox definition modules: \"sandbox.mjs\", \"sandbox.ts\""
    );
    assert!(result.sandbox.is_none());
    assert!(result.sandbox_workspace.is_none());
}

#[test]
fn reports_sandbox_directory_invalid_when_sandbox_is_a_file() {
    let project =
        project(MemoryAgentProjectInput::default().agent_files([("sandbox", "not-a-directory")]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_SANDBOX_DIRECTORY_INVALID));
    assert!(result.sandbox.is_none());
    assert!(result.sandbox_workspace.is_none());
}
