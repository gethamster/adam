//! Port of eve's `test/discover-diagnostics.test.ts` ("discovery diagnostics").

use adam_discover::diagnostics::{
    DiscoverDiagnosticSeverity, DiscoverDiagnosticsSummary, create_discover_error_diagnostic,
    create_discover_warning_diagnostic, has_discover_errors, summarize_discover_diagnostics,
};

#[test]
fn creates_structured_error_and_warning_diagnostics() {
    let error = create_discover_error_diagnostic(
        "discover/test-error",
        "Missing instructions.md",
        "/tmp/weather-agent/agent",
    );
    let warning = create_discover_warning_diagnostic(
        "discover/test-warning",
        "Ignoring unsupported context/ directory",
        "/tmp/weather-agent/agent/context",
    );
    assert_eq!(error.severity, DiscoverDiagnosticSeverity::Error);
    assert_eq!(warning.severity, DiscoverDiagnosticSeverity::Warning);
    assert_eq!(
        serde_json::to_value(error.severity).unwrap(),
        serde_json::json!("error")
    );
    assert_eq!(
        serde_json::to_value(warning.severity).unwrap(),
        serde_json::json!("warning")
    );
}

#[test]
fn summarizes_discovery_diagnostics_into_manifest_friendly_counts() {
    let diagnostics = [
        create_discover_error_diagnostic(
            "discover/missing-instructions",
            "Missing instructions.md",
            "/tmp/weather-agent/agent",
        ),
        create_discover_warning_diagnostic(
            "discover/unsupported-entry",
            "Ignoring unsupported context/ directory",
            "/tmp/weather-agent/agent/context",
        ),
        create_discover_warning_diagnostic(
            "discover/legacy-entry",
            "Ignoring legacy file",
            "/tmp/weather-agent/agent/legacy.md",
        ),
    ];
    assert_eq!(
        summarize_discover_diagnostics(&diagnostics),
        DiscoverDiagnosticsSummary {
            errors: 1,
            warnings: 2
        }
    );
    assert!(has_discover_errors(&diagnostics));
}
