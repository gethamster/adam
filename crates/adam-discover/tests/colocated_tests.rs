//! Eve #3733: automatic definitions exclude tests, while workspace resources keep them.
mod common;
use adam_discover::discover_agent::{DiscoverAgentInput, DiscoverRole, discover_agent};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::testing::MemoryAgentProjectInput;
use common::*;

#[test]
fn colocated_tests_do_not_change_agent_or_extension_definitions() {
    for grammar in [ModuleGrammar::eve(), ModuleGrammar::rust()] {
        for role in [DiscoverRole::Agent, DiscoverRole::Extension] {
            let ext = grammar.primary_extension;
            let files = vec![
                (
                    "instructions.md".to_string(),
                    "Weather instructions.".to_string(),
                ),
                (format!("tools/weather{ext}"), "definition".to_string()),
                (
                    format!("tools/nested/weather{ext}"),
                    "definition".to_string(),
                ),
                (
                    format!("subagents/researcher/agent{ext}"),
                    "definition".to_string(),
                ),
                (
                    format!("subagents/researcher/tools/weather{ext}"),
                    "definition".to_string(),
                ),
            ];
            let input = MemoryAgentProjectInput::default()
                .grammar(grammar.clone())
                .agent_files(files);
            let baseline_project = project(input.clone());
            let baseline = discover_agent(
                DiscoverAgentInput::new(&baseline_project.agent_root, &baseline_project.app_root)
                    .source(&baseline_project.source)
                    .grammar(&grammar)
                    .role(role),
            )
            .unwrap();
            assert!(
                baseline.diagnostics.is_empty(),
                "{:?}",
                baseline.diagnostics
            );
            let mut input = input;
            for dir in [
                "",
                "tools",
                "hooks",
                "channels",
                "connections",
                "skills",
                "schedules",
                "instructions",
                "memory",
                "lib",
                "extensions",
                "subagents",
                "tools/nested",
                "subagents/researcher/tools",
            ] {
                let prefix = if dir.is_empty() {
                    String::new()
                } else {
                    format!("{dir}/")
                };
                for ext in grammar.module_extensions {
                    for suffix in ["test", "spec"] {
                        input.agent_files.push((
                            format!("{prefix}weather.{suffix}{ext}"),
                            "must not be discovered".to_string(),
                        ));
                    }
                }
                input
                    .agent_files
                    .push((format!("{prefix}__tests__/fixture.json"), "{}".to_string()));
                input.agent_files.push((
                    format!("{prefix}__tests__/weather{ext}"),
                    "must not be discovered".to_string(),
                ));
            }
            let with_tests = project(input);
            let result = discover_agent(
                DiscoverAgentInput::new(&with_tests.agent_root, &with_tests.app_root)
                    .source(&with_tests.source)
                    .grammar(&grammar)
                    .role(role),
            )
            .unwrap();
            assert_eq!(
                result.diagnostics, baseline.diagnostics,
                "grammar={} role={role:?}",
                grammar.name
            );
            assert_eq!(
                json(&result.manifest),
                json(&baseline.manifest),
                "grammar={} role={role:?}",
                grammar.name
            );
        }
    }
}

#[test]
fn sandbox_workspace_preserves_test_resources() {
    for grammar in [ModuleGrammar::eve(), ModuleGrammar::rust()] {
        let ext = grammar.primary_extension;
        let input = MemoryAgentProjectInput::default()
            .grammar(grammar)
            .agent_files([
                ("instructions.md".to_string(), "Resource test.".to_string()),
                ("sandbox/workspace/notes.md".to_string(), "seed".to_string()),
                (
                    format!("sandbox/workspace/check.test{ext}"),
                    "test resource".to_string(),
                ),
                (
                    format!("sandbox/workspace/__tests__/check{ext}"),
                    "test resource".to_string(),
                ),
            ]);
        let result = discover(&project(input));
        assert!(result.diagnostics.is_empty());
        assert_eq!(
            result.manifest.sandbox_workspaces[0].root_entries,
            [
                "__tests__/".to_string(),
                format!("check.test{ext}"),
                "notes.md".to_string()
            ]
        );
    }
}
