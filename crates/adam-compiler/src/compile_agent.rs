//! Runs discovery, writes compiler artifacts, and reports diagnostics (`compiler/compile-agent.ts`).

use adam_discover::DiscoverContext;
use adam_discover::diagnostics::DiscoverDiagnosticSeverity;
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::path;
use adam_discover::project::{ResolvedDiscoveryProject, resolve_discovery_project};

use crate::artifacts::{
    ARTIFACTS_DIRECTORY_NAME, CompileMetadata, CompilerArtifactLocations, CompilerArtifactPaths,
    WriteCompilerArtifactsInput, write_compiler_artifacts,
};
use crate::diagnostics::{CompilerDiagnostic, summarize_compiler_diagnostics};
use crate::error::{CompileError, CompileResult};
use crate::manifest::CompiledAgentManifest;
use crate::normalize_helpers::CompileEnvironment;

pub struct CompileAgentResult {
    pub diagnostics: Vec<CompilerDiagnostic>,
    pub manifest: CompiledAgentManifest,
    pub metadata: CompileMetadata,
    pub paths: CompilerArtifactPaths,
    pub project: ResolvedDiscoveryProject,
}

/// Artifacts were written but discovery still contained errors.
#[derive(Debug)]
pub struct CompileAgentError {
    pub message: String,
    pub diagnostics: Vec<CompilerDiagnostic>,
    pub paths: CompilerArtifactPaths,
}

impl std::fmt::Display for CompileAgentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CompileAgentError {}

/// Either a hard compile failure or a completed compile with error diagnostics.
#[derive(Debug, thiserror::Error)]
pub enum CompileAgentFailure {
    #[error(transparent)]
    Compile(#[from] CompileError),
    #[error(transparent)]
    Diagnostics(#[from] CompileAgentError),
}

/// Runs discovery from `start_path`, writes artifacts under `<appRoot>/.adam`, and fails when
/// discovery produced errors.
pub fn compile_agent(
    env: &CompileEnvironment<'_>,
    start_path: &str,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    let (project, manifest, diagnostics) = discover_for_compilation(env, start_path)?;
    let artifacts_root = path::join2(&project.app_root, ARTIFACTS_DIRECTORY_NAME);
    let result = write_compiler_artifacts(
        env,
        WriteCompilerArtifactsInput {
            app_root: &project.app_root,
            artifact_locations: CompilerArtifactLocations {
                published_root: artifacts_root.clone(),
                write_root: artifacts_root,
            },
            diagnostics: &diagnostics,
            manifest: &manifest,
        },
    )?;
    finish(
        CompileAgentResult {
            diagnostics: result.diagnostics_artifact.diagnostics,
            manifest: result.compiled_manifest,
            metadata: result.metadata,
            paths: result.paths,
            project,
        },
        true,
    )
}

/// Compiles into a caller-owned workspace: artifacts land in `write_root`, metadata records paths
/// under `published_root`.
pub fn compile_agent_in_workspace(
    env: &CompileEnvironment<'_>,
    start_path: &str,
    artifact_locations: CompilerArtifactLocations,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    let (project, manifest, diagnostics) = discover_for_compilation(env, start_path)?;
    let result = write_compiler_artifacts(
        env,
        WriteCompilerArtifactsInput {
            app_root: &project.app_root,
            artifact_locations,
            diagnostics: &diagnostics,
            manifest: &manifest,
        },
    )?;
    finish(
        CompileAgentResult {
            diagnostics: result.diagnostics_artifact.diagnostics,
            manifest: result.compiled_manifest,
            metadata: result.metadata,
            paths: result.paths,
            project,
        },
        false,
    )
}

type Discovered = (
    ResolvedDiscoveryProject,
    adam_discover::manifest::AgentSourceManifest,
    Vec<adam_discover::diagnostics::DiscoverDiagnostic>,
);

fn discover_for_compilation(
    env: &CompileEnvironment<'_>,
    start_path: &str,
) -> CompileResult<Discovered> {
    let cx = DiscoverContext::new(env.project_source, env.grammar);
    let project = resolve_discovery_project(cx, start_path)?;
    let result = discover_agent_with(
        cx,
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )?;
    Ok((project, result.manifest, result.diagnostics))
}

fn finish(
    result: CompileAgentResult,
    durable: bool,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    if result
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity == DiscoverDiagnosticSeverity::Error)
    {
        let mut lines = format_compile_agent_error_lines(&result.diagnostics);
        if durable {
            lines.insert(
                1,
                format!("Diagnostics artifact: {}", result.paths.diagnostics_path),
            );
        }
        return Err(CompileAgentFailure::Diagnostics(CompileAgentError {
            message: lines.join("\n"),
            diagnostics: result.diagnostics,
            paths: result.paths,
        }));
    }
    Ok(result)
}

/// Lines a CLI prints for a failed compile.
pub fn format_compile_agent_error_lines(diagnostics: &[CompilerDiagnostic]) -> Vec<String> {
    let summary = summarize_compiler_diagnostics(diagnostics);
    let mut lines = vec![format!(
        "Discovery failed with {} error(s) and {} warning(s).",
        summary.errors, summary.warnings
    )];
    if diagnostics.is_empty() {
        return lines;
    }
    lines.push("Discovery diagnostics:".to_string());
    for diagnostic in diagnostics {
        let severity = match diagnostic.severity {
            DiscoverDiagnosticSeverity::Error => "Error",
            DiscoverDiagnosticSeverity::Warning => "Warning",
        };
        lines.push(format!("- {severity}: {}", diagnostic.message));
        lines.push(format!(
            "  source: {}",
            format_diagnostic_sources(diagnostic)
        ));
    }
    lines
}

/// `Warning [code]: message\n  source: ...` lines for the warnings in a diagnostics list.
pub fn format_discover_warnings(diagnostics: &[CompilerDiagnostic]) -> Vec<String> {
    diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.severity == DiscoverDiagnosticSeverity::Warning)
        .map(|warning| {
            format!(
                "Warning [{}]: {}\n  source: {}",
                warning.code,
                warning.message,
                format_diagnostic_sources(warning)
            )
        })
        .collect()
}

fn format_diagnostic_sources(diagnostic: &CompilerDiagnostic) -> String {
    diagnostic
        .sources
        .iter()
        .map(|source| {
            source
                .source_path
                .clone()
                .or_else(|| source.logical_path.clone())
                .or_else(|| source.source_id.clone())
                .unwrap_or_else(|| source.node_id.clone())
        })
        .collect::<Vec<_>>()
        .join(", ")
}
