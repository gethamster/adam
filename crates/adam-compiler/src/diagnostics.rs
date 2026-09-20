//! Compiler diagnostics (`compiler/diagnostics.ts`).

use adam_discover::diagnostics::{
    DiscoverDiagnostic, DiscoverDiagnosticSeverity, DiscoverDiagnosticsSummary,
};
use serde::{Deserialize, Serialize};

use crate::source_graph::{AgentSourceBacking, AgentSourceDescriptor};

pub type CompilerDiagnosticSeverity = DiscoverDiagnosticSeverity;

/// One source a compiler diagnostic points at; at least one of the optional fields is set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompilerDiagnosticSource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_path: Option<String>,
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_path: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompilerDiagnostic {
    pub code: String,
    pub message: String,
    pub severity: CompilerDiagnosticSeverity,
    pub sources: Vec<CompilerDiagnosticSource>,
}

/// Projects a discovery diagnostic onto one compiled node.
pub fn project_discover_diagnostic(
    diagnostic: &DiscoverDiagnostic,
    node_id: &str,
) -> CompilerDiagnostic {
    CompilerDiagnostic {
        code: diagnostic.code.clone(),
        message: diagnostic.message.clone(),
        severity: diagnostic.severity,
        sources: vec![CompilerDiagnosticSource {
            logical_path: None,
            node_id: node_id.to_string(),
            source_id: None,
            source_path: Some(diagnostic.source_path.clone()),
        }],
    }
}

pub fn create_channel_route_shadowed_diagnostic(
    loser: &AgentSourceDescriptor,
    method: &str,
    node_id: &str,
    url_path: &str,
    winner: &AgentSourceDescriptor,
) -> CompilerDiagnostic {
    CompilerDiagnostic {
        code: "compile/channel-route-shadowed".to_string(),
        message: format!(
            "{method} {url_path} from \"{}\" is shadowed by \"{}\".",
            loser.logical_path, winner.logical_path
        ),
        severity: DiscoverDiagnosticSeverity::Warning,
        sources: vec![
            to_diagnostic_source(node_id, loser),
            to_diagnostic_source(node_id, winner),
        ],
    }
}

pub fn summarize_compiler_diagnostics(
    diagnostics: &[CompilerDiagnostic],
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

fn to_diagnostic_source(node_id: &str, source: &AgentSourceDescriptor) -> CompilerDiagnosticSource {
    CompilerDiagnosticSource {
        logical_path: Some(source.logical_path.clone()),
        node_id: node_id.to_string(),
        source_id: Some(source.source_id.clone()),
        source_path: match &source.backing {
            AgentSourceBacking::Filesystem { source_path, .. }
            | AgentSourceBacking::Resource { source_path } => Some(source_path.clone()),
            AgentSourceBacking::Programmatic { .. } => None,
        },
    }
}
