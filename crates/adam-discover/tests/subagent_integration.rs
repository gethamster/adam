//! Transliteration of eve's `discover/subagent.integration.test.ts`.

mod common;

use adam_discover::discover_subagent::*;
use adam_discover::grammar::DISCOVER_SANDBOX_DIRECTORY_INVALID;
use adam_discover::testing::{MemoryAgentProject, MemoryAgentProjectInput};
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn discover_subs(project: &MemoryAgentProject) -> DiscoverSubagentsResult {
    discover_subagents(
        project.cx(),
        &project.agent_root,
        &project.app_root,
        None,
        None,
    )
    .unwrap()
}

#[test]
fn discovers_recursive_local_subagent_packages_through_the_agent_manifest() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("subagents/researcher/agent.mjs", "throw new Error(\"local subagent modules should not execute during discovery\");\n"),
        ("subagents/researcher/lib/client.js", "throw new Error(\"subagent lib modules should not execute during discovery\");\n"),
        ("subagents/researcher/memory/profile.ts", "throw new Error(\"subagent memory modules should not execute during discovery\");\n"),
        ("subagents/researcher/sandbox/sandbox.js", "throw new Error(\"subagent sandboxes should not execute during discovery\");\n"),
        ("subagents/researcher/subagents/reviewer/agent.js", "throw new Error(\"nested local subagent modules should not execute during discovery\");\n"),
        ("subagents/researcher/subagents/reviewer/lib/review.js", "throw new Error(\"nested subagent lib modules should not execute during discovery\");\n"),
        ("subagents/researcher/subagents/reviewer/sandbox/sandbox.mjs", "throw new Error(\"nested subagent sandboxes should not execute during discovery\");\n"),
        ("subagents/researcher/subagents/reviewer/instructions.md", "Review drafts for clarity."),
        ("subagents/researcher/instructions.md", "Research tasks thoroughly."),
        ("subagents/researcher/tools/search.js", "throw new Error(\"subagent tools should not execute during discovery\");\n"),
        ("instructions.md", "You are a routing assistant."),
    ]));
    let app_root = "/memory/app";
    let researcher_root = "/memory/app/agent/subagents/researcher";
    let reviewer_root = "/memory/app/agent/subagents/researcher/subagents/reviewer";

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.manifest.subagents.len(), 1);
    assert_match_object(
        &json(&result.manifest.subagents[0]),
        &json!({
            "entryPath": researcher_root,
            "logicalPath": "subagents/researcher",
            "manifest": {
                "agentId": "researcher",
                "agentRoot": researcher_root,
                "appRoot": app_root,
                "diagnosticsSummary": {"errors": 0, "warnings": 0},
                "lib": [{"sourceKind": "module", "logicalPath": "lib/client.js", "sourceId": "lib/client.js"}],
                "instructions": [{"definition": {"content": "Research tasks thoroughly.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}],
                "memories": [{"logicalPath": "memory/profile.ts", "slot": "profile", "sourceId": "memory/profile.ts", "sourceKind": "module"}],
                "sandbox": {"sourceKind": "module", "logicalPath": "sandbox/sandbox.js", "sourceId": "sandbox/sandbox.js"},
                "configModule": {"sourceKind": "module", "logicalPath": "agent.mjs", "sourceId": "agent.mjs"},
                "tools": [{"sourceKind": "module", "logicalPath": "tools/search.js", "sourceId": "tools/search.js"}],
                "version": 15
            },
            "rootPath": researcher_root,
            "sourceId": "subagents/researcher",
            "subagentId": "researcher"
        }),
    );
    let nested = &result.manifest.subagents[0].manifest.subagents;
    assert_eq!(nested.len(), 1);
    assert_match_object(
        &json(&nested[0]),
        &json!({
            "entryPath": reviewer_root,
            "logicalPath": "subagents/reviewer",
            "manifest": {
                "agentId": "reviewer",
                "agentRoot": reviewer_root,
                "appRoot": app_root,
                "diagnosticsSummary": {"errors": 0, "warnings": 0},
                "lib": [{"sourceKind": "module", "logicalPath": "lib/review.js", "sourceId": "lib/review.js"}],
                "instructions": [{"definition": {"content": "Review drafts for clarity.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}],
                "sandbox": {"sourceKind": "module", "logicalPath": "sandbox/sandbox.mjs", "sourceId": "sandbox/sandbox.mjs"},
                "configModule": {"sourceKind": "module", "logicalPath": "agent.js", "sourceId": "agent.js"},
                "version": 15
            },
            "rootPath": reviewer_root,
            "sourceId": "subagents/reviewer",
            "subagentId": "reviewer"
        }),
    );
}

#[test]
fn discovers_extension_mounts_inside_local_subagent_packages() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                ("node_modules/@acme/research/package.json", r#"{"name":"@acme/research","eve":{"extension":{"dist":"extension"}}}"#),
                (
                    "node_modules/@acme/research/extension/_manifest.json",
                    r#"{"kind":"eve-extension","formatVersion":1,"builtWithEve":"test","requires":{"extension":1,"tool":1}}"#,
                ),
                ("node_modules/@acme/research/extension/tools/search.ts", "export default {};"),
            ])
            .agent_files([
                ("instructions.md", "Route research tasks."),
                ("subagents/researcher/agent.ts", "export default {};"),
                ("subagents/researcher/extensions/research.ts", "export { default } from \"@acme/research\";"),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.manifest.resolved_extensions.is_empty());
    assert_eq!(
        json(&result.manifest.subagents[0].manifest.extensions),
        json!([{"sourceKind": "module", "logicalPath": "extensions/research.ts", "sourceId": "extensions/research.ts"}])
    );
    assert_match_object(
        &json(&result.manifest.subagents[0].manifest.resolved_extensions[0]),
        &json!({
            "namespace": "research",
            "packageName": "@acme/research",
            "specifier": "@acme/research",
            "manifest": {"tools": [{"logicalPath": "tools/search.ts", "sourceId": "tools/search.ts"}]}
        }),
    );
}

#[test]
fn discovers_uppercase_instructions_in_local_subagent_packages() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "You route requests."),
        ("subagents/researcher/agent.ts", "export default {};"),
        (
            "subagents/researcher/INSTRUCTIONS.MD",
            "Research carefully.",
        ),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.subagents[0].manifest.instructions),
        json!([{"definition": {"content": "Research carefully.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}])
    );
}

#[test]
fn discovers_single_file_subagents_as_parent_owned_manifest_entries() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "You route requests."),
        (
            "subagents/weather.ts",
            "throw new Error(\"single-file subagents should not execute during discovery\");\n",
        ),
    ]));
    let agent_root = "/memory/app/agent";
    let result = discover_subs(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.subagents.len(), 1);
    assert_match_object(
        &json(&result.subagents[0]),
        &json!({
            "entryPath": format!("{agent_root}/subagents/weather.ts"),
            "logicalPath": "subagents/weather.ts",
            "manifest": {
                "agentId": "weather",
                "agentRoot": agent_root,
                "configModule": {"logicalPath": "subagents/weather.ts", "sourceId": "subagents/weather.ts", "sourceKind": "module"}
            },
            "rootPath": agent_root,
            "sourceId": "subagents/weather.ts",
            "subagentId": "weather"
        }),
    );
}

#[test]
fn reports_missing_local_subagent_config_modules_without_dropping_the_subagent_manifest() {
    let project =
        project(MemoryAgentProjectInput::default().agent_directories(["subagents/broken"]));
    let result = discover_subs(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_REQUIRED_SUBAGENT_CONFIG_MODULE_MISSING]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Expected one authored subagent config module at \"agent.ts\", \"agent.cts\", \"agent.mts\", \"agent.js\", \"agent.cjs\", or \"agent.mjs\"."
    );
    assert_eq!(result.subagents.len(), 1);
    assert_match_object(
        &json(&result.subagents[0]),
        &json!({
            "logicalPath": "subagents/broken",
            "manifest": {"diagnosticsSummary": {"errors": 1, "warnings": 0}},
            "subagentId": "broken"
        }),
    );
}

#[test]
fn rejects_schedules_inside_local_subagent_packages() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["subagents/scheduled/schedules"])
            .agent_files([
                ("subagents/scheduled/agent.js", "export default {};\n"),
                (
                    "subagents/scheduled/instructions.md",
                    "Run background maintenance.",
                ),
            ]),
    );
    let result = discover_subs(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_LOCAL_SUBAGENT_SCHEDULES_INVALID]
    );
    assert_match_object(
        &json(&result.subagents[0]),
        &json!({
            "manifest": {"diagnosticsSummary": {"errors": 1, "warnings": 0}, "schedules": []},
            "subagentId": "scheduled"
        }),
    );
}

#[test]
fn reports_an_invalid_sandbox_root_inside_local_subagent_packages() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("subagents/researcher/sandbox", "not-a-directory"),
        ("subagents/researcher/agent.js", "export default {};\n"),
        (
            "subagents/researcher/instructions.md",
            "Research tasks thoroughly.",
        ),
    ]));
    let result = discover_subs(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_SANDBOX_DIRECTORY_INVALID]
    );
    assert_match_object(
        &json(&result.subagents[0]),
        &json!({
            "manifest": {"diagnosticsSummary": {"errors": 1, "warnings": 0}, "sandbox": null},
            "subagentId": "researcher"
        }),
    );
}

#[test]
fn discovers_file_entries_directly_under_subagents_as_single_file_subagents() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("subagents/stray.ts", "export default {};\n"),
        ("subagents/researcher/agent.js", "export default {};\n"),
        (
            "subagents/researcher/instructions.md",
            "Research tasks thoroughly.",
        ),
    ]));
    let result = discover_subs(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.subagents.len(), 2);
    let ids: Vec<&str> = result
        .subagents
        .iter()
        .map(|s| s.subagent_id.as_str())
        .collect();
    assert_eq!(ids, ["researcher", "stray"]);
    assert_match_object(
        &json(&result.subagents[1]),
        &json!({
            "logicalPath": "subagents/stray.ts",
            "manifest": {"configModule": {"logicalPath": "subagents/stray.ts", "sourceId": "subagents/stray.ts", "sourceKind": "module"}},
            "rootPath": "/memory/app/agent",
            "subagentId": "stray"
        }),
    );
}
