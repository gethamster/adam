//! Structured discovery diagnostics (`discover/diagnostics.ts`).

use serde::{Deserialize, Serialize};

/// Structured discovery diagnostic severity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscoverDiagnosticSeverity {
    Error,
    Warning,
}

/// Structured discovery diagnostic emitted while classifying authored sources.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DiscoverDiagnostic {
    /// Stable machine-readable diagnostic code.
    pub code: String,
    /// Human-readable diagnostic message.
    pub message: String,
    /// Discovery severity.
    pub severity: DiscoverDiagnosticSeverity,
    /// Absolute source path associated with the diagnostic.
    pub source_path: String,
}

/// Summary counts emitted alongside discovery manifests and CLI output.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverDiagnosticsSummary {
    pub errors: u64,
    pub warnings: u64,
}

/// Root-resolution error code emitted when discovery cannot locate an agent.
pub const DISCOVER_PROJECT_NOT_FOUND: &str = "discover/project-not-found";

/// Creates an error-level discovery diagnostic.
pub fn create_discover_error_diagnostic(
    code: &str,
    message: impl Into<String>,
    source_path: impl Into<String>,
) -> DiscoverDiagnostic {
    DiscoverDiagnostic {
        code: code.to_string(),
        message: message.into(),
        severity: DiscoverDiagnosticSeverity::Error,
        source_path: source_path.into(),
    }
}

/// Creates a warning-level discovery diagnostic.
pub fn create_discover_warning_diagnostic(
    code: &str,
    message: impl Into<String>,
    source_path: impl Into<String>,
) -> DiscoverDiagnostic {
    DiscoverDiagnostic {
        code: code.to_string(),
        message: message.into(),
        severity: DiscoverDiagnosticSeverity::Warning,
        source_path: source_path.into(),
    }
}

/// Summarizes discovery diagnostics into error and warning counts.
pub fn summarize_discover_diagnostics(
    diagnostics: &[DiscoverDiagnostic],
) -> DiscoverDiagnosticsSummary {
    let mut summary = DiscoverDiagnosticsSummary::default();
    for diagnostic in diagnostics {
        match diagnostic.severity {
            DiscoverDiagnosticSeverity::Error => summary.errors += 1,
            DiscoverDiagnosticSeverity::Warning => summary.warnings += 1,
        }
    }
    summary
}

/// Returns whether discovery diagnostics include at least one error.
pub fn has_discover_errors(diagnostics: &[DiscoverDiagnostic]) -> bool {
    diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity == DiscoverDiagnosticSeverity::Error)
}
