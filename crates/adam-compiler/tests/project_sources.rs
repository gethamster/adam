//! Transliteration of eve's `compiler/project-sources.test.ts`.

mod common;

use adam_compiler::project_sources::{
    ProjectAgentSourcesInput, project_agent_sources, qualify_extension_contribution_logical_path,
};
use adam_compiler::source_graph::{AgentSourceLayer, AgentSourceOwner};
use adam_discover::manifest::{
    CreateAgentSourceManifestInput, ResolvedExtensionMount, create_agent_source_manifest,
    create_module_source_ref,
};
use pretty_assertions::assert_eq;

#[test]
fn scopes_extension_contribution_paths() {
    for (logical_path, expected) in [
        ("channels/webhook.ts", "channels/crm__webhook.ts"),
        ("connections/api.ts", "connections/crm__api.ts"),
        ("hooks/audit.ts", "hooks/crm__audit.ts"),
        ("instructions.md", "instructions/crm.md"),
        ("instructions/policy.md", "instructions/crm__policy.md"),
        ("schedules/sync.ts", "schedules/crm__sync.ts"),
        ("skills/triage/SKILL.md", "skills/crm__triage/SKILL.md"),
        (
            "subagents/reviewer/agent.ts",
            "subagents/crm__reviewer/agent.ts",
        ),
        ("tools/search.ts", "tools/crm__search.ts"),
    ] {
        assert_eq!(
            qualify_extension_contribution_logical_path(logical_path, "crm").unwrap(),
            expected
        );
    }
}

#[test]
fn rejects_unscopable_slots() {
    for logical_path in [
        "agent.ts",
        "instrumentation/otel.ts",
        "memory.ts",
        "sandbox.ts",
        "lib/http.ts",
    ] {
        assert_eq!(
            qualify_extension_contribution_logical_path(logical_path, "crm")
                .unwrap_err()
                .message(),
            format!("Extension source slot \"{logical_path}\" cannot be namespace-scoped.")
        );
    }
}

#[test]
fn applies_the_selected_extension_projector_to_canonical_path_overrides() {
    let extension_manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: "/extension".into(),
        app_root: "/package".into(),
        config_module: Some(create_module_source_ref("custom-agent.ts")),
        ..Default::default()
    });
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: "/app/agent".into(),
        app_root: "/app".into(),
        resolved_extensions: vec![ResolvedExtensionMount {
            namespace: "crm".into(),
            specifier: "@acme/crm".into(),
            package_name: "@acme/crm".into(),
            package_root: "/package".into(),
            source_root: "/extension".into(),
            manifest: extension_manifest,
            external_dependencies: vec![],
            overrides: None,
        }],
        ..Default::default()
    });
    let error = project_agent_sources(ProjectAgentSourcesInput {
        external_dependencies: &[],
        extension_scope: None,
        layer: AgentSourceLayer::Application,
        manifest: &manifest,
        node_id: "root",
        owner: AgentSourceOwner::Application,
    })
    .unwrap_err();
    assert_eq!(
        error.message(),
        "Extension source slot \"agent.ts\" cannot be namespace-scoped."
    );
}
