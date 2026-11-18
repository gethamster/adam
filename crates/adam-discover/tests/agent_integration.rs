//! Transliteration of eve's `discover/agent.integration.test.ts`.
//!
//! Cases that continue into the compiler (`projectAgentSources` / `composeAgentModuleCandidates`)
//! carry only their discovery half here; the compiler half lives with `adam-compiler`.

mod common;

use adam_discover::diagnostics::DiscoverDiagnosticSeverity;
use adam_discover::extension_compatibility::{
    extension_capability_support, extension_capability_versions,
};
use adam_discover::extensions::*;
use adam_discover::grammar::*;
use adam_discover::lib_sources::{DISCOVER_LIB_DIRECTORY_INVALID, DISCOVER_LIB_ENTRY_UNSUPPORTED};
use adam_discover::memory::{DISCOVER_MEMORY_NAME_INVALID, DISCOVER_MEMORY_SLOT_AMBIGUOUS};
use adam_discover::schedules::{
    DISCOVER_SCHEDULE_FILE_UNSUPPORTED, DISCOVER_SCHEDULES_DIRECTORY_INVALID,
};
use adam_discover::testing::MemoryAgentProjectInput;
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn crm_package_files() -> Vec<(&'static str, String)> {
    vec![
        (
            "node_modules/@acme/crm/package.json",
            r#"{"name":"@acme/crm","eve":{"extension":{"source":"source","dist":"extension"}}}"#
                .to_string(),
        ),
        (
            "node_modules/@acme/crm/extension/_manifest.json",
            EXTENSION_COMPATIBILITY_MANIFEST.to_string(),
        ),
    ]
}

#[test]
fn discovers_flat_and_named_memory_slots_with_path_derived_identities() {
    let flat = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "Remember."),
        ("memory.ts", "export default {};"),
    ]));
    let named = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "Remember."),
        ("memory/profile.ts", "export default {};"),
        ("memory/workspace.mjs", "export default {};"),
    ]));

    let flat_result = discover(&flat);
    let named_result = discover(&named);

    assert_eq!(flat_result.diagnostics, vec![]);
    assert_eq!(
        json(&flat_result.manifest.memories),
        json!([{"sourceKind": "module", "logicalPath": "memory.ts", "sourceId": "memory.ts", "slot": "memory"}])
    );
    assert_eq!(named_result.diagnostics, vec![]);
    assert_eq!(
        json(&named_result.manifest.memories),
        json!([
            {"sourceKind": "module", "logicalPath": "memory/profile.ts", "sourceId": "memory/profile.ts", "slot": "profile"},
            {"sourceKind": "module", "logicalPath": "memory/workspace.mjs", "sourceId": "memory/workspace.mjs", "slot": "workspace"}
        ])
    );
}

#[test]
fn rejects_mixed_flat_directory_memory_and_invalid_slot_names() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "Remember."),
        ("memory.ts", "export default {};"),
        ("memory/not.valid.ts", "export default {};"),
    ]));
    let result = discover(&project);
    let codes = codes(&result.diagnostics);
    assert!(codes.contains(&DISCOVER_MEMORY_NAME_INVALID));
    assert!(codes.contains(&DISCOVER_MEMORY_SLOT_AMBIGUOUS));
    assert!(result.manifest.memories.is_empty());
}

#[test]
fn discovers_single_file_schedules_in_module_and_markdown_forms_with_recursive_nesting() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        (
            "agent.mjs",
            "throw new Error(\"agent modules should not execute during discovery\");\n",
        ),
        (
            "channels/slack.mjs",
            "throw new Error(\"channel modules should not execute during discovery\");\n",
        ),
        (
            "lib/weather/client.js",
            "throw new Error(\"lib modules should not execute during discovery\");\n",
        ),
        (
            "sandbox/sandbox.mjs",
            "throw new Error(\"sandbox modules should not execute during discovery\");\n",
        ),
        (
            "schedules/cleanup.js",
            "throw new Error(\"schedule modules should not execute during discovery\");\n",
        ),
        (
            "schedules/daily-digest.md",
            "---\ncron: \"0 9 * * *\"\n---\nSend a morning weather digest.",
        ),
        (
            "schedules/billing/invoice-sweep.mjs",
            "throw new Error(\"schedule modules should not execute during discovery\");\n",
        ),
        (
            "schedules/billing/dunning/retry.md",
            "---\ncron: \"*/15 * * * *\"\n---\nRetry dunning.",
        ),
        ("instructions.md", "You are a precise assistant."),
        (
            "tools/get_weather.mjs",
            "throw new Error(\"tool modules should not execute during discovery\");\n",
        ),
    ]));

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.config_module),
        json!({"sourceKind": "module", "logicalPath": "agent.mjs", "sourceId": "agent.mjs"})
    );
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"definition": {"content": "You are a precise assistant.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}])
    );
    assert_eq!(
        json(&result.manifest.channels),
        json!([{"sourceKind": "module", "logicalPath": "channels/slack.mjs", "sourceId": "channels/slack.mjs"}])
    );
    assert_eq!(
        json(&result.manifest.schedules),
        json!([
            {"definition": {"cron": "*/15 * * * *", "markdown": "Retry dunning."}, "sourceKind": "markdown", "logicalPath": "schedules/billing/dunning/retry.md", "sourceId": "schedules/billing/dunning/retry.md"},
            {"sourceKind": "module", "logicalPath": "schedules/billing/invoice-sweep.mjs", "sourceId": "schedules/billing/invoice-sweep.mjs"},
            {"sourceKind": "module", "logicalPath": "schedules/cleanup.js", "sourceId": "schedules/cleanup.js"},
            {"definition": {"cron": "0 9 * * *", "markdown": "Send a morning weather digest."}, "sourceKind": "markdown", "logicalPath": "schedules/daily-digest.md", "sourceId": "schedules/daily-digest.md"}
        ])
    );
    assert_eq!(
        json(&result.manifest.lib),
        json!([{"sourceKind": "module", "logicalPath": "lib/weather/client.js", "sourceId": "lib/weather/client.js"}])
    );
    assert_eq!(
        json(&result.manifest.sandbox),
        json!({"sourceKind": "module", "logicalPath": "sandbox/sandbox.mjs", "sourceId": "sandbox/sandbox.mjs"})
    );
    assert_eq!(
        json(&result.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/get_weather.mjs", "sourceId": "tools/get_weather.mjs"}])
    );
}

#[test]
fn falls_back_to_the_deprecated_system_md_slot_with_a_deprecation_warning() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("system.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_DEPRECATED_SYSTEM_SLOT]
    );
    assert_eq!(
        result.diagnostics[0].severity,
        DiscoverDiagnosticSeverity::Warning
    );
    assert_eq!(
        result.diagnostics[0].message,
        "The \"system.md\" slot is deprecated. Rename it to \"instructions.md\" — the runtime still loads the legacy slot for now, but support will be removed in a future release."
    );
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"definition": {"content": "You are a precise assistant.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "system.md", "sourceId": "system.md"}])
    );
}

#[test]
fn falls_back_to_the_deprecated_system_ts_module_slot_with_a_deprecation_warning() {
    let project = project(MemoryAgentProjectInput::default().agent_files([(
        "system.ts",
        "export default { markdown: \"From legacy system module.\" };\n",
    )]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_DEPRECATED_SYSTEM_SLOT]
    );
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"sourceKind": "module", "logicalPath": "system.ts", "sourceId": "system.ts"}])
    );
}

#[test]
fn prefers_instructions_md_over_the_deprecated_system_md_without_emitting_a_warning() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "Preferred instructions."),
        ("system.md", "Legacy fallback that should be ignored."),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"definition": {"content": "Preferred instructions.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}])
    );
}

#[test]
fn discovers_the_instructions_slot_case_insensitively() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("INSTRUCTIONS.MD", "Uppercase instructions.")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"definition": {"content": "Uppercase instructions.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}])
    );
}

#[test]
fn reports_the_required_instructions_missing_diagnostic_when_no_slot_is_authored() {
    let project = project(MemoryAgentProjectInput::default().agent_files([(
        "agent.mjs",
        "export default { model: \"openai/gpt-5.4\" };\n",
    )]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_REQUIRED_INSTRUCTIONS_MISSING]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Expected authored instructions at \"instructions.md\", \"instructions.ts\", \"instructions.cts\", \"instructions.mts\", \"instructions.js\", \"instructions.cjs\", \"instructions.mjs\", or \"instructions/\" directory."
    );
    assert!(result.manifest.instructions.is_empty());
}

#[test]
fn emits_a_slot_collision_when_both_ts_and_md_schedules_share_a_name() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        (
            "schedules/cleanup.md",
            "---\ncron: \"* * * * *\"\n---\nfrom md",
        ),
        ("schedules/cleanup.ts", "export default {};"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_SLOT_COLLISION));
    assert!(result.manifest.schedules.is_empty());
}

#[test]
fn emits_an_unsupported_file_diagnostic_for_non_module_non_markdown_leaves_under_schedules() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("schedules/notes.txt", "stray file"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_SCHEDULE_FILE_UNSUPPORTED));
    assert_eq!(
        result.diagnostics[0].message,
        "Expected \"/memory/app/agent/schedules/notes.txt\" to be a TypeScript or markdown schedule file within \"schedules/\"."
    );
}

#[test]
fn reports_slot_collisions_and_module_slot_collisions_together() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("agent.js", "export default {};\n"),
        ("agent.mjs", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
        ("instructions.ts", "export default {};\n"),
        ("tools/get-weather.js", "export default {};\n"),
        ("tools/get-weather.mjs", "export default {};\n"),
    ]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![
            DISCOVER_SLOT_COLLISION,
            DISCOVER_MODULE_SLOT_COLLISION,
            DISCOVER_MODULE_SLOT_COLLISION
        ]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Found conflicting authored sources for \"instructions\": \"instructions.md\", \"instructions.ts\"."
    );
    assert_eq!(
        result.diagnostics[1].message,
        "Found multiple authored module sources for \"agent\": \"agent.js\", \"agent.mjs\"."
    );
    assert_eq!(
        result.diagnostics[2].message,
        "Found multiple authored module sources for \"tools/get-weather\": \"get-weather.js\", \"get-weather.mjs\"."
    );
    assert!(result.manifest.instructions.is_empty());
    assert!(result.manifest.config_module.is_none());
    assert!(result.manifest.tools.is_empty());
}

#[test]
fn accepts_an_empty_connections_directory_without_diagnostics() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["connections"])
            .agent_files([("instructions.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.manifest.connections.is_empty());
}

#[test]
fn reports_an_invalid_schedules_root_that_is_not_a_directory() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("schedules", "not-a-directory"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_SCHEDULES_DIRECTORY_INVALID]
    );
    assert!(result.manifest.schedules.is_empty());
}

#[test]
fn reports_an_invalid_sandbox_root_that_is_not_a_directory() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("sandbox", "not-a-directory"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_SANDBOX_DIRECTORY_INVALID));
    assert!(result.manifest.sandbox.is_none());
}

#[test]
fn reports_an_invalid_lib_root_that_is_not_a_directory() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("lib", "not-a-directory"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_LIB_DIRECTORY_INVALID]
    );
    assert!(result.manifest.lib.is_empty());
}

#[test]
fn discovers_module_only_lib_sources_and_reports_unsupported_lib_entries() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        (
            "lib/generated.d.ts",
            "export declare const generated: true;\n",
        ),
        ("lib/notes.md", "unsupported"),
        ("lib/weather/client.ts", "export const client = {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_LIB_ENTRY_UNSUPPORTED]
    );
    assert_eq!(
        json(&result.manifest.lib),
        json!([{"sourceKind": "module", "logicalPath": "lib/weather/client.ts", "sourceId": "lib/weather/client.ts"}])
    );
}

#[test]
fn ignores_authored_context_and_workspace_directories_as_unsupported_roots() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["context", "workspace"])
            .agent_files([("instructions.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(
        codes(&result.diagnostics),
        vec![
            DISCOVER_UNSUPPORTED_DIRECTORY,
            DISCOVER_UNSUPPORTED_DIRECTORY
        ]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Ignoring unsupported directory \"context/\" in the agent root."
    );
    assert_eq!(
        json(&result.manifest.instructions),
        json!([{"definition": {"content": "You are a precise assistant.", "role": "system"}, "sourceKind": "markdown", "logicalPath": "instructions.md", "sourceId": "instructions.md"}])
    );
}

#[test]
fn silently_ignores_generated_runtime_directories() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories([
                ".devtools",
                ".eve",
                ".next",
                ".output",
                ".vercel",
                "node_modules",
            ])
            .agent_files([("instructions.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.manifest.instructions.len(), 1);
}

#[test]
fn recognizes_the_instrumentation_provider_directory() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["instrumentation"])
            .agent_files([("instructions.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
}

#[test]
fn rejects_authored_tool_filenames_that_violate_the_tool_name_charset() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "You are a precise assistant."),
        (
            "tools/123_invalid.ts",
            "export default { description: 'invalid tool', async execute() { return null; } };\n",
        ),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_TOOL_NAME_INVALID));
    let diagnostic = result
        .diagnostics
        .iter()
        .find(|d| d.code == DISCOVER_TOOL_NAME_INVALID)
        .unwrap();
    assert!(diagnostic.message.contains("\"123_invalid\""));
    assert_eq!(
        diagnostic.source_path,
        "/memory/app/agent/tools/123_invalid.ts"
    );
    assert!(result.manifest.tools.is_empty());
}

#[test]
fn accepts_authored_tool_filenames_with_kebab_case() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "You are a precise assistant."),
        (
            "tools/get-weather.ts",
            "export default { description: 'ok', async execute() { return null; } };\n",
        ),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/get-weather.ts", "sourceId": "tools/get-weather.ts"}])
    );
}

#[test]
fn accepts_authored_tool_filenames_that_satisfy_the_model_tool_name_charset() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "You are a precise assistant."),
        (
            "tools/lookup_customer.ts",
            "export default { description: 'ok', async execute() { return null; } };\n",
        ),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/lookup_customer.ts", "sourceId": "tools/lookup_customer.ts"}])
    );
}

#[test]
fn discovers_nested_hook_files_with_depth_first_ordering() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("hooks/audit.ts", "export default {};\n"),
        ("hooks/auth/guard.ts", "export default {};\n"),
        ("hooks/auth/prepare.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result
        .manifest
        .hooks
        .iter()
        .map(|entry| entry.logical_path.as_str())
        .collect();
    assert_eq!(
        paths,
        [
            "hooks/auth/guard.ts",
            "hooks/auth/prepare.ts",
            "hooks/audit.ts"
        ]
    );
}

#[test]
fn rejects_authored_hook_filenames_that_violate_the_hook_name_charset() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("hooks/123_invalid.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_HOOK_NAME_INVALID));
    assert!(result.manifest.hooks.is_empty());
}

/// `internal/instrumentation-layout.integration.test.ts` "returns an empty directory layout for
/// eve's built-in destinations".
#[test]
fn returns_no_instrumentation_providers_when_the_directory_is_absent() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("instructions.md", "You are a precise assistant.")]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(result.manifest.instrumentation.is_empty());
}

/// `internal/instrumentation-layout.integration.test.ts` "keys files by path-derived slot in
/// stable order".
#[test]
fn discovers_flat_instrumentation_provider_modules_sorted_by_name() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instrumentation/otel.ts", "export default {};\n"),
        ("instrumentation/local.mts", "export default {};\n"),
        ("instrumentation/agent-runs.mjs", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result
        .manifest
        .instrumentation
        .iter()
        .map(|entry| entry.logical_path.as_str())
        .collect();
    assert_eq!(
        paths,
        [
            "instrumentation/agent-runs.mjs",
            "instrumentation/local.mts",
            "instrumentation/otel.ts"
        ]
    );
}

/// `internal/instrumentation-layout.integration.test.ts` "ignores files that are not
/// instrumentation modules".
#[test]
fn ignores_authored_test_files_and_unsupported_extensions_in_the_instrumentation_directory() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instrumentation/otel.ts", "export default {};\n"),
        ("instrumentation/README.md", "notes"),
        ("instrumentation/otel.test.ts", "export default {};\n"),
        ("instrumentation/otel.spec.mts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result
        .manifest
        .instrumentation
        .iter()
        .map(|entry| entry.logical_path.as_str())
        .collect();
    assert_eq!(paths, ["instrumentation/otel.ts"]);
}

/// `internal/instrumentation-layout.integration.test.ts` "rejects two files claiming one slot".
#[test]
fn rejects_two_instrumentation_files_claiming_one_slot() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instrumentation/otel.ts", "export default {};\n"),
        ("instrumentation/otel.js", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_MODULE_SLOT_COLLISION));
    let diagnostic = result
        .diagnostics
        .iter()
        .find(|d| d.code == DISCOVER_MODULE_SLOT_COLLISION)
        .unwrap();
    assert!(diagnostic.message.contains("instrumentation/otel"));
    assert!(result.manifest.instrumentation.is_empty());
}

/// `internal/instrumentation-layout.integration.test.ts` "rejects the removed single-file layout
/// for %s", folded over the 4 extensions eve's `it.each` covers.
#[test]
fn rejects_the_removed_single_file_instrumentation_layout() {
    for extension in [".ts", ".mts", ".js", ".mjs"] {
        let project = project(MemoryAgentProjectInput::default().agent_files([
            (
                format!("instrumentation{extension}"),
                "export default {};\n".to_string(),
            ),
            (
                "instructions.md".to_string(),
                "You are a precise assistant.".to_string(),
            ),
        ]));
        let result = discover(&project);
        assert!(
            codes(&result.diagnostics).contains(&DISCOVER_INSTRUMENTATION_REMOVED_SINGLE_FILE),
            "expected a removed-single-file diagnostic for instrumentation{extension}"
        );
        assert!(result.manifest.instrumentation.is_empty());
    }
}

#[test]
fn instrumentation_provider_discovery_does_not_descend_into_subdirectories() {
    // `internal/instrumentation-layout.ts`'s `collectInstrumentationProviderModules` only reads
    // `readdirSync` non-recursively — a nested file is silently ignored, not an error.
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instrumentation/otel.ts", "export default {};\n"),
        ("instrumentation/nested/ignored.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    let paths: Vec<&str> = result
        .manifest
        .instrumentation
        .iter()
        .map(|entry| entry.logical_path.as_str())
        .collect();
    assert_eq!(paths, ["instrumentation/otel.ts"]);
}

#[test]
fn rejects_authored_instrumentation_filenames_that_violate_the_instrumentation_name_charset() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instrumentation/123_invalid.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_INSTRUMENTATION_NAME_INVALID));
    assert!(result.manifest.instrumentation.is_empty());
}

#[test]
fn discovers_extension_mounts_as_flat_module_sources_keyed_by_the_mount_namespace() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/package.json",
        r#"{"name":"@acme/gizmo","eve":{"extension":{"source":"source","dist":"extension"}}}"#
            .into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/extension/_manifest.json",
        EXTENSION_COMPATIBILITY_MANIFEST.into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                (
                    "extensions/gizmo.ts",
                    "export { default } from \"@acme/gizmo\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.extensions),
        json!([
            {"sourceKind": "module", "logicalPath": "extensions/crm.ts", "sourceId": "extensions/crm.ts"},
            {"sourceKind": "module", "logicalPath": "extensions/gizmo.ts", "sourceId": "extensions/gizmo.ts"}
        ])
    );
    let namespaces: Vec<&str> = result
        .manifest
        .resolved_extensions
        .iter()
        .map(|m| m.namespace.as_str())
        .collect();
    assert_eq!(namespaces, ["crm", "gizmo"]);
}

#[test]
fn scopes_flat_instructions_from_multiple_extensions_by_mount_namespace() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/instructions.md",
        "Use the CRM before guessing.".into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/package.json",
        r#"{"name":"@acme/gizmo","eve":{"extension":{"source":"source","dist":"extension"}}}"#
            .into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/extension/_manifest.json",
        EXTENSION_COMPATIBILITY_MANIFEST.into(),
    ));
    app_files.push((
        "node_modules/@acme/gizmo/extension/instructions.md",
        "Use gizmo data before guessing.".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                (
                    "extensions/gizmo.ts",
                    "export { default } from \"@acme/gizmo\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    // Compiler composition (`instructions/crm`, `instructions/gizmo`) is asserted in adam-compiler.
    let instructions: Vec<Vec<&str>> = result
        .manifest
        .resolved_extensions
        .iter()
        .map(|mount| {
            mount
                .manifest
                .instructions
                .iter()
                .map(|i| i.logical_path())
                .collect()
        })
        .collect();
    assert_eq!(
        instructions,
        vec![vec!["instructions.md"], vec!["instructions.md"]]
    );
}

#[test]
fn rejects_extension_mount_filenames_that_violate_the_namespace_charset() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("extensions/123-invalid.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_NAME_INVALID));
    assert!(result.manifest.extensions.is_empty());
}

#[test]
fn resolves_a_mounted_extension_package_to_its_discovered_source_tree() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "throw new Error(\"extension modules should not execute during discovery\");\n".into(),
    ));
    app_files.push((
        "node_modules/@acme/crm/extension/instructions/policy.md",
        "Use the CRM before guessing.".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.manifest.resolved_extensions.len(), 1);
    let mount = &result.manifest.resolved_extensions[0];
    assert_eq!(mount.namespace, "crm");
    assert_eq!(mount.specifier, "@acme/crm");
    assert_eq!(mount.package_name, "@acme/crm");
    assert_eq!(mount.package_root, "/memory/app/node_modules/@acme/crm");
    assert_eq!(
        mount.source_root,
        "/memory/app/node_modules/@acme/crm/extension"
    );
    assert_eq!(
        json(&mount.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/search.ts", "sourceId": "tools/search.ts"}])
    );
    let paths: Vec<&str> = mount
        .manifest
        .instructions
        .iter()
        .map(|entry| entry.logical_path())
        .collect();
    assert_eq!(paths, ["instructions/policy.md"]);
    assert!(mount.manifest.resolved_extensions.is_empty());
    // The extension tree is rooted at `<package>/extension`, so its derived id is the basename.
    assert_eq!(mount.manifest.agent_id, "extension");
    assert!(mount.overrides.is_none());
}

#[test]
fn resolves_a_published_dist_only_extension_package_that_omits_source() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                (
                    "node_modules/@acme/crm/package.json",
                    r#"{"name":"@acme/crm","eve":{"extension":{"dist":"extension"}}}"#,
                ),
                (
                    "node_modules/@acme/crm/extension/_manifest.json",
                    EXTENSION_COMPATIBILITY_MANIFEST,
                ),
                (
                    "node_modules/@acme/crm/extension/tools/search.ts",
                    "throw new Error(\"extension modules should not execute during discovery\");\n",
                ),
            ])
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.manifest.resolved_extensions.len(), 1);
    assert_eq!(
        result.manifest.resolved_extensions[0].package_name,
        "@acme/crm"
    );
}

#[test]
fn rejects_an_extension_package_that_declares_agent_config() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/agent.ts",
        "export default { model: \"anthropic/claude-sonnet-5\" };\n".into(),
    ));
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&"discover/extension-agent-config-unsupported"));
    let diagnostic = result
        .diagnostics
        .iter()
        .find(|d| d.code == DISCOVER_EXTENSION_AGENT_CONFIG_UNSUPPORTED)
        .unwrap();
    assert_eq!(
        diagnostic.message,
        "An extension may not declare agent config (agent.ts) — model, limits, and sandbox are the consuming agent's to own."
    );
}

#[test]
fn rejects_instrumentation_declared_by_a_mounted_extension() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/instrumentation/audit.ts",
        "export default {};".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_INSTRUMENTATION_UNSUPPORTED));
}

#[test]
fn rejects_memory_declared_by_a_mounted_extension() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/memory.ts",
        "export default {};".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_MEMORY_UNSUPPORTED));
    assert!(
        result.manifest.resolved_extensions[0]
            .manifest
            .memories
            .is_empty()
    );
}

#[test]
fn reports_an_unresolved_mount_when_the_extension_package_is_missing() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        (
            "extensions/crm.ts",
            "export { default } from \"@acme/missing\";\n",
        ),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&"discover/extension-mount-unresolved"));
    assert_eq!(
        result.diagnostics[0].message,
        "Could not resolve extension package \"@acme/missing\" mounted by \"extensions/crm.ts\"."
    );
    assert!(result.manifest.resolved_extensions.is_empty());
}

#[test]
fn resolves_a_directory_form_extension_mount_and_composes_the_extensions_tools() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "throw new Error(\"extension modules should not execute during discovery\");\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm/extension.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.manifest.extensions),
        json!([{"sourceKind": "module", "logicalPath": "extensions/crm/extension.ts", "sourceId": "extensions/crm/extension.ts"}])
    );
    assert_eq!(result.manifest.resolved_extensions.len(), 1);
    let mount = &result.manifest.resolved_extensions[0];
    assert_eq!(mount.namespace, "crm");
    assert_eq!(mount.specifier, "@acme/crm");
    assert_eq!(
        json(&mount.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/search.ts", "sourceId": "tools/search.ts"}])
    );
    let overrides = mount
        .overrides
        .as_ref()
        .expect("directory mounts carry overrides");
    assert_eq!(overrides.agent_root, "/memory/app/agent/extensions/crm");
    assert!(overrides.tools.is_empty());
}

#[test]
fn carries_a_directory_mount_override_slot_that_shadows_the_extensions_contribution() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "throw new Error(\"extension modules should not execute during discovery\");\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm/extension.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                (
                    "extensions/crm/tools/search.ts",
                    "throw new Error(\"override modules should not execute during discovery\");\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );

    let result = discover(&project);

    assert_eq!(result.diagnostics, vec![]);
    let mount = &result.manifest.resolved_extensions[0];
    assert_eq!(
        json(&mount.manifest.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/search.ts", "sourceId": "tools/search.ts"}])
    );
    let overrides = mount.overrides.as_ref().unwrap();
    assert_eq!(
        json(&overrides.tools),
        json!([{"sourceKind": "module", "logicalPath": "tools/search.ts", "sourceId": "tools/search.ts"}])
    );
    assert_eq!(overrides.agent_root, "/memory/app/agent/extensions/crm");
}

#[test]
fn reports_an_ambiguous_mount_when_a_namespace_is_both_a_file_and_a_directory() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                (
                    "extensions/crm/extension.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_MOUNT_AMBIGUOUS));
    assert!(result.manifest.resolved_extensions.is_empty());
    assert!(
        !result
            .manifest
            .extensions
            .iter()
            .any(|entry| entry.logical_path.starts_with("extensions/crm"))
    );
}

#[test]
fn reports_a_directory_mount_missing_its_extension_declaration() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("extensions/crm/tools/search.ts", "export default {};\n"),
        ("instructions.md", "You are a precise assistant."),
    ]));
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_MOUNT_MISSING_DECLARATION));
    assert!(result.manifest.resolved_extensions.is_empty());
}

#[test]
fn allows_agent_root_contributions_to_override_a_mounted_extensions_qualified_slots() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/skills/foo/SKILL.md",
        "---\ndescription: Use CRM context.\n---\nLoad CRM context before replying.".into(),
    ));
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("skills/crm__foo.ts", "export default {};\n"),
                ("tools/crm__search.ts", "export default {};\n"),
                ("subagents/crm__reviewer.ts", "export default {};\n"),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert!(
        result
            .manifest
            .tools
            .iter()
            .any(|t| t.logical_path == "tools/crm__search.ts")
    );
    assert!(
        result
            .manifest
            .subagents
            .iter()
            .any(|s| s.logical_path == "subagents/crm__reviewer.ts")
    );
    // Composition (application layer wins, extension-package shadowed) is asserted in adam-compiler.
}

#[test]
fn rejects_a_mounted_extension_that_requires_an_unsupported_capability_version() {
    let unsupported_tool_version = extension_capability_versions()["tool"] + 1;
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                (
                    "node_modules/@acme/crm/package.json",
                    r#"{"name":"@acme/crm","eve":{"extension":{"source":"source","dist":"extension"}},"peerDependencies":{"eve":"*"}}"#.to_string(),
                ),
                (
                    "node_modules/@acme/crm/extension/_manifest.json",
                    format!(
                        r#"{{"kind":"eve-extension","formatVersion":1,"builtWithEve":"9.0.0","requires":{{"extension":1,"tool":{unsupported_tool_version}}}}}"#
                    ),
                ),
                ("node_modules/@acme/crm/extension/extension.ts", "export default {};\n".to_string()),
                ("node_modules/@acme/crm/extension/tools/search.ts", "export default {};\n".to_string()),
            ])
            .agent_files([
                ("extensions/crm.ts", "export { default } from \"@acme/crm\";\n"),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    let incompatible = result
        .diagnostics
        .iter()
        .find(|d| d.code == DISCOVER_EXTENSION_CAPABILITY_INCOMPATIBLE)
        .expect("incompatible diagnostic");
    assert!(
        incompatible
            .message
            .contains(&format!("tool contract v{unsupported_tool_version}"))
    );
    let supported = extension_capability_support()["tool"]
        .iter()
        .map(|v| format!("v{v}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert!(
        incompatible
            .message
            .contains(&format!("versions: {supported}"))
    );
    assert!(result.manifest.resolved_extensions.is_empty());
}

#[test]
fn does_not_use_the_npm_peer_range_as_the_runtime_compatibility_authority() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                (
                    "node_modules/@acme/crm/package.json",
                    r#"{"name":"@acme/crm","eve":{"extension":{"source":"source","dist":"extension"}},"peerDependencies":{"eve":"^2"}}"#,
                ),
                ("node_modules/@acme/crm/extension/_manifest.json", EXTENSION_COMPATIBILITY_MANIFEST),
                ("node_modules/@acme/crm/extension/extension.ts", "export default {};\n"),
                ("node_modules/@acme/crm/extension/tools/search.ts", "export default {};\n"),
            ])
            .agent_files([
                ("extensions/crm.ts", "export { default } from \"@acme/crm\";\n"),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(
        !result
            .diagnostics
            .iter()
            .any(|d| d.code == DISCOVER_EXTENSION_CAPABILITY_INCOMPATIBLE)
    );
    assert_eq!(result.manifest.resolved_extensions.len(), 1);
}

#[test]
fn discovers_schedules_declared_by_an_extension() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/extension.ts",
        "export default {};\n".into(),
    ));
    app_files.push((
        "node_modules/@acme/crm/extension/schedules/sweep.md",
        "---\ncron: \"0 9 * * *\"\n---\nSweep.".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_match_object(
        &json(&result.manifest.resolved_extensions[0].manifest.schedules),
        &json!([{"logicalPath": "schedules/sweep.md", "sourceId": "schedules/sweep.md", "sourceKind": "markdown"}]),
    );
}

#[test]
fn discovers_nested_extension_mounts() {
    let mut files = crm_package_files();
    files.extend([
        (
            "node_modules/@acme/crm/extension/extensions/inner.ts",
            "export { default } from '@acme/inner';".into(),
        ),
        (
            "node_modules/@acme/inner/package.json",
            r#"{"name":"@acme/inner","eve":{"extension":{"source":"source","dist":"extension"}}}"#
                .into(),
        ),
        (
            "node_modules/@acme/inner/extension/_manifest.json",
            EXTENSION_COMPATIBILITY_MANIFEST.into(),
        ),
        (
            "node_modules/@acme/inner/extension/tools/check.ts",
            "export default {};".into(),
        ),
    ]);
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(files)
            .agent_files([
                ("extensions/crm.ts", "export { default } from '@acme/crm';"),
                ("instructions.md", "Test."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    let inner = &result.manifest.resolved_extensions[0]
        .manifest
        .resolved_extensions[0];
    assert_eq!(inner.namespace, "inner");
    assert_eq!(inner.manifest.tools[0].logical_path, "tools/check.ts");
}

#[test]
fn bounds_nested_extension_depth_without_limiting_sibling_mounts() {
    let mut files = Vec::new();
    for index in 0..65 {
        let root = format!("node_modules/@acme/level{index}");
        files.push((format!("{root}/package.json"), format!(r#"{{"name":"@acme/level{index}","eve":{{"extension":{{"source":"source","dist":"extension"}}}}}}"#)));
        files.push((
            format!("{root}/extension/_manifest.json"),
            EXTENSION_COMPATIBILITY_MANIFEST.to_string(),
        ));
        if index < 64 {
            files.push((
                format!("{root}/extension/extensions/next.ts"),
                format!("export {{ default }} from '@acme/level{}';", index + 1),
            ));
        }
    }
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(files)
            .agent_files([
                (
                    "extensions/first.ts",
                    "export { default } from '@acme/level0';",
                ),
                (
                    "extensions/second.ts",
                    "export { default } from '@acme/level64';",
                ),
                ("instructions.md", "Test."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.manifest.resolved_extensions.len(), 2);
    assert_eq!(
        result
            .diagnostics
            .iter()
            .filter(|d| d.code == DISCOVER_EXTENSION_MOUNT_CYCLE)
            .count(),
        1
    );
    let mut current = &result.manifest.resolved_extensions[0].manifest;
    let mut depth = 1;
    while let Some(child) = current.resolved_extensions.first() {
        depth += 1;
        current = &child.manifest;
    }
    assert_eq!(depth, 64);
}

#[test]
fn rejects_cyclic_extension_mount_ancestry() {
    let mut files = crm_package_files();
    files.push((
        "node_modules/@acme/crm/extension/extensions/self.ts",
        "export { default } from '@acme/crm';".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(files)
            .agent_files([
                ("extensions/crm.ts", "export { default } from '@acme/crm';"),
                ("instructions.md", "Test."),
            ]),
    );
    let result = discover(&project);
    assert!(
        result
            .diagnostics
            .iter()
            .any(|d| d.code == DISCOVER_EXTENSION_MOUNT_CYCLE)
    );
    assert!(
        result.manifest.resolved_extensions[0]
            .manifest
            .resolved_extensions
            .is_empty()
    );
}

#[test]
fn allows_an_agent_root_tool_whose_name_does_not_use_a_mounted_namespace_prefix() {
    let mut app_files = crm_package_files();
    app_files.push((
        "node_modules/@acme/crm/extension/tools/search.ts",
        "export default {};\n".into(),
    ));
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files(app_files)
            .agent_files([
                (
                    "extensions/crm.ts",
                    "export { default } from \"@acme/crm\";\n",
                ),
                ("tools/crm_helper.ts", "export default {};\n"),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
}

#[test]
fn rejects_an_extension_distribution_without_generated_compatibility_metadata() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                (
                    "node_modules/@acme/crm/package.json",
                    r#"{"name":"@acme/crm","eve":{"extension":{"source":"source","dist":"extension"}}}"#,
                ),
                ("node_modules/@acme/crm/extension/tools/search.ts", "export default {};\n"),
            ])
            .agent_files([
                ("extensions/crm.ts", "export { default } from \"@acme/crm\";\n"),
                ("instructions.md", "You are a precise assistant."),
            ]),
    );
    let result = discover(&project);
    assert!(codes(&result.diagnostics).contains(&DISCOVER_EXTENSION_COMPATIBILITY_INVALID));
    assert!(result.manifest.resolved_extensions.is_empty());
}

#[test]
fn emits_the_full_manifest_in_eve_key_order() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("instructions.md", "Hi."),
        ("agent.ts", "export default {};"),
    ]));
    let result = discover(&project);
    let text = serde_json::to_string_pretty(&result.manifest).unwrap();
    insta::assert_snapshot!(text);
}
