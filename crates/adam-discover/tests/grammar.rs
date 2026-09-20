//! Transliteration of eve's `discover/grammar.test.ts`.

mod common;

use adam_discover::manifest::MarkdownOrModuleSourceRef;
use adam_discover::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
    read_sorted_directory_entries,
};
use adam_discover::testing::MemoryAgentProjectInput;
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

#[test]
fn walks_recursively_and_emits_modules_in_depth_first_alphabetical_order() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("hooks/audit.ts", "export default {};\n"),
        ("hooks/auth/guard.ts", "export default {};\n"),
        ("hooks/auth/prepare.ts", "export default {};\n"),
        ("hooks/zzz/last.ts", "export default {};\n"),
        ("instructions.md", ""),
    ]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let result = discover_named_source_directory(
        project.cx(),
        DiscoverNamedSourceDirectoryInput::<()>::modules(
            "hooks",
            "test/invalid",
            "expected hooks/ to be a directory".into(),
            true,
            &root_entries,
            &project.agent_root,
        ),
    )
    .unwrap();
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result.sources.iter().map(|s| s.logical_path()).collect();
    assert_eq!(
        paths,
        [
            "hooks/auth/guard.ts",
            "hooks/auth/prepare.ts",
            "hooks/zzz/last.ts",
            "hooks/audit.ts"
        ]
    );
}

#[test]
fn returns_an_empty_result_when_the_named_directory_is_missing() {
    let project =
        project(MemoryAgentProjectInput::default().agent_files([("instructions.md", "")]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let result = discover_named_source_directory(
        project.cx(),
        DiscoverNamedSourceDirectoryInput::<()>::modules(
            "hooks",
            "test/invalid",
            "should not appear".into(),
            true,
            &root_entries,
            &project.agent_root,
        ),
    )
    .unwrap();
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.sources.is_empty());
}

#[test]
fn lowers_markdown_leaves_through_markdown_lowerer_when_allowed() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", ""),
        ("schedules/intro.MD", "Always greet the user."),
        (
            "schedules/tools.ts",
            "export default { markdown: () => 'Use tools.' };",
        ),
    ]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let lower = |markdown: &str, _name: &str| Ok(json!({"markdown": markdown}));
    let mut input = DiscoverNamedSourceDirectoryInput::<serde_json::Value>::modules(
        "schedules",
        "test/invalid",
        "expected schedules/ to be a directory".into(),
        true,
        &root_entries,
        &project.agent_root,
    );
    input.markdown_lowerer = Some(&lower);
    let result = discover_named_source_directory(project.cx(), input).unwrap();
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result.sources.iter().map(|s| s.logical_path()).collect();
    assert_eq!(paths, ["schedules/intro.MD", "schedules/tools.ts"]);
    match &result.sources[0] {
        MarkdownOrModuleSourceRef::Markdown(intro) => assert_eq!(
            intro.definition,
            json!({"markdown": "Always greet the user."})
        ),
        other => panic!("expected markdown, got {other:?}"),
    }
}

#[test]
fn emits_slot_collision_when_a_slot_has_both_markdown_and_module_sources() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", ""),
        ("schedules/intro.md", "from md"),
        (
            "schedules/intro.ts",
            "export default { markdown: 'from ts' };",
        ),
    ]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let lower = |markdown: &str, _name: &str| Ok(json!({"markdown": markdown}));
    let mut input = DiscoverNamedSourceDirectoryInput::<serde_json::Value>::modules(
        "schedules",
        "test/invalid",
        "should not appear".into(),
        true,
        &root_entries,
        &project.agent_root,
    );
    input.markdown_lowerer = Some(&lower);
    let result = discover_named_source_directory(project.cx(), input).unwrap();
    assert!(result.sources.is_empty());
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "discover/slot-collision");
}

#[test]
fn emits_the_configured_unsupported_file_diagnostic_when_a_non_module_non_markdown_leaf_appears() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", ""),
        ("lib/helpers.ts", "export const x = 1;"),
        ("lib/notes.txt", "stray file"),
    ]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let message = |source_path: &str, _dir: &str| format!("bad lib leaf: {source_path}");
    let mut input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "lib",
        "test/invalid",
        "should not appear".into(),
        true,
        &root_entries,
        &project.agent_root,
    );
    input.unsupported_file_code = Some("test/lib-file-unsupported");
    input.unsupported_file_message = Some(&message);
    let result = discover_named_source_directory(project.cx(), input).unwrap();
    let paths: Vec<&str> = result.sources.iter().map(|s| s.logical_path()).collect();
    assert_eq!(paths, ["lib/helpers.ts"]);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "test/lib-file-unsupported");
    assert_eq!(
        result.diagnostics[0].message,
        "bad lib leaf: /memory/app/agent/lib/notes.txt"
    );
}

#[test]
fn silently_ignores_unrecognized_leaves_when_no_unsupported_file_code_is_configured() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", ""),
        ("tools/get_weather.ts", "export default {};"),
        ("tools/notes.txt", "stray file"),
    ]));
    let root_entries = read_sorted_directory_entries(&project.source, &project.agent_root).unwrap();
    let result = discover_named_source_directory(
        project.cx(),
        DiscoverNamedSourceDirectoryInput::<()>::modules(
            "tools",
            "test/invalid",
            "should not appear".into(),
            false,
            &root_entries,
            &project.agent_root,
        ),
    )
    .unwrap();
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result.sources.iter().map(|s| s.logical_path()).collect();
    assert_eq!(paths, ["tools/get_weather.ts"]);
}
