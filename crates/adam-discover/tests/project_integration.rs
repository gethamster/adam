//! Transliteration of eve's `discover/project.integration.test.ts`.

mod common;

use adam_discover::error::DiscoverError;
use adam_discover::project::{
    DiscoveryProjectLayout, ResolvedDiscoveryProject, resolve_discovery_project,
};
use adam_discover::testing::MemoryAgentProjectInput;
use common::*;
use pretty_assertions::assert_eq;

#[test]
fn resolves_a_nested_app_root_and_agent_root_from_the_app_root() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("instructions.md", "")])
            .package_name("weather-agent"),
    );
    assert_eq!(
        resolve_discovery_project(project.cx(), &project.app_root).unwrap(),
        ResolvedDiscoveryProject {
            agent_root: project.agent_root.clone(),
            app_root: project.app_root.clone(),
            layout: DiscoveryProjectLayout::Nested,
        }
    );
}

#[test]
fn resolves_a_nested_app_root_when_starting_from_inside_the_agent_tree() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["context"])
            .package_name("weather-agent"),
    );
    assert_eq!(
        resolve_discovery_project(project.cx(), &format!("{}/context", project.agent_root))
            .unwrap(),
        ResolvedDiscoveryProject {
            agent_root: project.agent_root.clone(),
            app_root: project.app_root.clone(),
            layout: DiscoveryProjectLayout::Nested,
        }
    );
}

#[test]
fn resolves_a_flat_agent_root_when_the_project_root_itself_owns_the_agent_files() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_files([("instructions.md", "You are a weather assistant.")])
            .flat(true)
            .package_name("weather-agent"),
    );
    assert_eq!(
        resolve_discovery_project(project.cx(), &project.app_root).unwrap(),
        ResolvedDiscoveryProject {
            agent_root: project.app_root.clone(),
            app_root: project.app_root.clone(),
            layout: DiscoveryProjectLayout::Flat,
        }
    );
}

#[test]
fn raises_a_structured_resolution_error_when_no_agent_root_can_be_found() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([("README.md", "not an agent")])
            .omit_package_json(true),
    );
    let error = resolve_discovery_project(project.cx(), &project.app_root).unwrap_err();
    match error {
        DiscoverError::ProjectResolution(diagnostic) => {
            assert_eq!(diagnostic.code, "discover/project-not-found");
            assert_eq!(
                diagnostic.severity,
                adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error
            );
            assert_eq!(diagnostic.source_path, project.app_root);
            assert_eq!(
                diagnostic.message,
                "Could not resolve an eve agent root from \"/memory/app\"."
            );
        }
        other => panic!("unexpected error {other:?}"),
    }
}

#[test]
fn does_not_treat_a_standalone_lib_directory_as_a_flat_agent_root() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_directories(["lib"])
            .package_name("not-an-agent"),
    );
    assert!(matches!(
        resolve_discovery_project(project.cx(), &project.app_root),
        Err(DiscoverError::ProjectResolution(_))
    ));
}

#[test]
fn resolves_workspace_members_under_agents_without_their_own_package_manifest() {
    let project = project(
        MemoryAgentProjectInput::default()
            .app_files([
                ("agents/billing/agent/instructions.md", "Billing."),
                ("agents/support/instructions.md", "Support."),
            ])
            .agent_files([("instructions.md", "Root agent.")])
            .flat(true),
    );
    // The flat root wins from the root itself; from inside a member the member's app root is nested.
    let billing =
        resolve_discovery_project(project.cx(), "/memory/app/agents/billing/agent").unwrap();
    assert_eq!(
        billing,
        ResolvedDiscoveryProject {
            agent_root: "/memory/app/agents/billing/agent".into(),
            app_root: "/memory/app/agents/billing".into(),
            layout: DiscoveryProjectLayout::Nested,
        }
    );
    let support = resolve_discovery_project(project.cx(), "/memory/app/agents/support").unwrap();
    assert_eq!(support.layout, DiscoveryProjectLayout::Flat);
    assert_eq!(support.app_root, "/memory/app/agents/support");
}

#[test]
fn resolves_rust_projects_from_cargo_manifests() {
    let project = project(
        MemoryAgentProjectInput::default()
            .grammar(adam_discover::ModuleGrammar::rust())
            .agent_files([("instructions.md", ""), ("tools/get_weather.rs", "")])
            .package_name("weather-agent"),
    );
    let resolved = resolve_discovery_project(project.cx(), &project.agent_root).unwrap();
    assert_eq!(resolved.layout, DiscoveryProjectLayout::Nested);
    assert_eq!(resolved.app_root, "/memory/app");
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(result.manifest.agent_id, "weather-agent");
    assert_eq!(
        result.manifest.tools[0].logical_path,
        "tools/get_weather.rs"
    );
}

/// Eve #3798: a directory named `agent` can itself own either supported project layout.
#[test]
fn a_project_named_agent_uses_its_own_manifest() {
    use adam_discover::context::DiscoverContext;
    use adam_discover::module_grammar::ModuleGrammar;
    use adam_discover::project_source::{MemoryProjectSource, MemoryProjectSourceInput};
    for grammar in [ModuleGrammar::eve(), ModuleGrammar::rust()] {
        for app_root in ["/memory/app/agent", "/memory/app/src/agent"] {
            for layout in [DiscoveryProjectLayout::Flat, DiscoveryProjectLayout::Nested] {
                let agent_root = if layout == DiscoveryProjectLayout::Nested {
                    format!("{app_root}/agent")
                } else {
                    app_root.to_string()
                };
                let instructions = format!("{agent_root}/instructions.md");
                let source = MemoryProjectSource::new(MemoryProjectSourceInput {
                    files: vec![
                        (
                            format!("/memory/app/{}", grammar.package_manifest_file_name),
                            "{}".to_string(),
                        ),
                        (
                            format!("{app_root}/{}", grammar.package_manifest_file_name),
                            "{}".to_string(),
                        ),
                        (
                            instructions.clone(),
                            "You are a weather assistant.".to_string(),
                        ),
                    ],
                    ..Default::default()
                });
                let cx = DiscoverContext::new(&source, &grammar);
                for start in [app_root, instructions.as_str()] {
                    assert_eq!(
                        resolve_discovery_project(cx, start).unwrap(),
                        ResolvedDiscoveryProject {
                            agent_root: agent_root.clone(),
                            app_root: app_root.to_string(),
                            layout
                        }
                    );
                }
            }
        }
    }
}
