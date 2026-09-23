//! Port of eve's `test/discover-manifest.test.ts` ("agent source manifest").

use adam_discover::diagnostics::{
    DiscoverDiagnosticsSummary, create_discover_error_diagnostic,
    create_discover_warning_diagnostic,
};
use adam_discover::manifest::{
    AGENT_SOURCE_MANIFEST_KIND, AGENT_SOURCE_MANIFEST_VERSION, CreateAgentSourceManifestInput,
    create_agent_source_manifest, create_path_derived_source_id, derive_agent_id_from_roots,
};
use serde_json::json;

const APP_ROOT: &str = "/tmp/weather-agent";
const AGENT_ROOT: &str = "/tmp/weather-agent/agent";

#[test]
fn creates_an_empty_manifest_with_stable_defaults_for_nested_agent_roots() {
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: AGENT_ROOT.into(),
        app_root: APP_ROOT.into(),
        ..Default::default()
    });
    // eve's object, plus adam's first-class `instrumentation` sources (see `AgentSourceManifest`).
    assert_eq!(
        serde_json::to_value(&manifest).unwrap(),
        json!({
            "agentId": "weather-agent",
            "agentRoot": AGENT_ROOT,
            "appRoot": APP_ROOT,
            "channels": [],
            "connections": [],
            "diagnosticsSummary": { "errors": 0, "warnings": 0 },
            "extensions": [],
            "resolvedExtensions": [],
            "hooks": [],
            "instrumentation": [],
            "instructions": [],
            "lib": [],
            "memories": [],
            "kind": AGENT_SOURCE_MANIFEST_KIND,
            "sandbox": null,
            "sandboxWorkspaces": [],
            "schedules": [],
            "skills": [],
            "tools": [],
            "version": AGENT_SOURCE_MANIFEST_VERSION,
            "subagents": [],
        })
    );
}

#[test]
fn preserves_diagnostics_summary_for_invalid_fixture_shapes_without_blocking_manifest_construction()
{
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: AGENT_ROOT.into(),
        app_root: APP_ROOT.into(),
        diagnostics: vec![
            create_discover_error_diagnostic(
                "discover/missing-instructions",
                "Expected instructions.md or instructions.ts in the agent root.",
                AGENT_ROOT,
            ),
            create_discover_warning_diagnostic(
                "discover/unsupported-entry",
                "Ignoring unsupported context/ directory.",
                format!("{AGENT_ROOT}/context"),
            ),
        ],
        ..Default::default()
    });
    assert_eq!(
        manifest.diagnostics_summary,
        DiscoverDiagnosticsSummary {
            errors: 1,
            warnings: 1
        }
    );
}

#[test]
fn derives_stable_agent_ids_and_source_ids_from_resolved_paths() {
    assert_eq!(
        derive_agent_id_from_roots("/tmp/weather-agent", "/tmp/weather-agent", None),
        "weather-agent"
    );
    assert_eq!(
        derive_agent_id_from_roots("/tmp/weather-agent", "/tmp/weather-agent/agent", None),
        "weather-agent"
    );
    assert_eq!(
        create_path_derived_source_id("context/my-location.md"),
        "context/my-location.md"
    );
}

#[test]
fn prefers_package_name_over_basename_app_root_for_flat_layouts() {
    assert_eq!(
        derive_agent_id_from_roots("/vercel/path0", "/vercel/path0", Some("my-agent")),
        "my-agent"
    );
}

#[test]
fn prefers_package_name_over_basename_app_root_for_nested_layouts() {
    assert_eq!(
        derive_agent_id_from_roots("/vercel/path0", "/vercel/path0/agent", Some("my-agent")),
        "my-agent"
    );
}

#[test]
fn falls_back_to_basename_app_root_when_package_name_is_undefined() {
    assert_eq!(
        derive_agent_id_from_roots("/vercel/path0", "/vercel/path0", None),
        "path0"
    );
    assert_eq!(
        derive_agent_id_from_roots("/vercel/path0", "/vercel/path0/agent", None),
        "path0"
    );
}

#[test]
fn ignores_package_name_for_non_standard_agent_root_layouts() {
    assert_eq!(
        derive_agent_id_from_roots("/tmp/app", "/tmp/app/agents/reviewer", Some("my-agent")),
        "reviewer"
    );
}
