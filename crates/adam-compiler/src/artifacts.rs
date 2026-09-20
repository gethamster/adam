//! Compiler-owned artifacts under `.adam/` (`compiler/artifacts.ts`).

use std::fs;
use std::path::Path;

use adam_discover::diagnostics::{DiscoverDiagnostic, DiscoverDiagnosticsSummary};
use adam_discover::filesystem::normalize_logical_path;
use adam_discover::manifest::AgentSourceManifest;
use adam_discover::path;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::diagnostics::{
    CompilerDiagnostic, project_discover_diagnostic, summarize_compiler_diagnostics,
};
use crate::error::{CompileError, CompileResult};
use crate::manifest::{CompiledAgentManifest, ROOT_COMPILED_AGENT_NODE_ID};
use crate::module_map::create_compiled_module_map_source;
use crate::normalize_helpers::CompileEnvironment;
use crate::normalize_manifest::compile_agent_manifest;
use crate::workspace_resources::materialize_workspace_resources;

pub const COMPILER_DIAGNOSTICS_ARTIFACT_KIND: &str = "eve-compiler-diagnostics";
pub const COMPILER_DIAGNOSTICS_ARTIFACT_VERSION: u32 = 2;
pub const COMPILE_METADATA_KIND: &str = "eve-compile-metadata";
pub const COMPILE_METADATA_VERSION: u32 = 6;
/// Directory under the app root that holds compiler-owned artifacts.
pub const ARTIFACTS_DIRECTORY_NAME: &str = ".adam";
/// Name and version recorded as the artifact generator.
pub const GENERATOR_NAME: &str = "adam";
pub const GENERATOR_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilerArtifactPaths {
    pub app_root: String,
    pub compiled_manifest_path: String,
    pub compile_directory_path: String,
    pub compile_metadata_path: String,
    pub diagnostics_path: String,
    pub discovery_manifest_path: String,
    pub discovery_directory_path: String,
    pub module_map_path: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompilerDiagnosticsArtifact {
    pub diagnostics: Vec<CompilerDiagnostic>,
    pub kind: String,
    pub summary: DiscoverDiagnosticsSummary,
    pub version: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompileArtifactDigest {
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompileMetadataCompile {
    pub manifest: CompileArtifactDigest,
    pub module_map: CompileArtifactDigest,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompileMetadataDiscovery {
    pub diagnostics: CompileArtifactDigest,
    pub manifest: CompileArtifactDigest,
    pub source_graph_hash: String,
    pub summary: DiscoverDiagnosticsSummary,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompileMetadataGenerator {
    pub name: String,
    pub version: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompileStatus {
    Failed,
    Ready,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompileMetadata {
    pub compile: CompileMetadataCompile,
    pub discovery: CompileMetadataDiscovery,
    pub generator: CompileMetadataGenerator,
    pub kind: String,
    pub status: CompileStatus,
    pub version: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilerArtifactLocations {
    pub published_root: String,
    pub write_root: String,
}

pub struct WriteCompilerArtifactsInput<'a> {
    pub app_root: &'a str,
    pub artifact_locations: CompilerArtifactLocations,
    pub diagnostics: &'a [DiscoverDiagnostic],
    pub manifest: &'a AgentSourceManifest,
}

pub struct WriteCompilerArtifactsResult {
    pub compiled_manifest: CompiledAgentManifest,
    pub diagnostics_artifact: CompilerDiagnosticsArtifact,
    pub metadata: CompileMetadata,
    pub module_map_source: String,
    pub paths: CompilerArtifactPaths,
}

/// Resolves stable compiler-owned artifact paths for one application root.
pub fn resolve_compiler_artifact_paths(app_root: &str) -> CompilerArtifactPaths {
    let resolved = path::resolve(app_root);
    resolve_compiler_artifact_paths_at(app_root, &path::join2(&resolved, ARTIFACTS_DIRECTORY_NAME))
}

pub fn resolve_compiler_artifact_paths_at(
    app_root: &str,
    artifacts_root: &str,
) -> CompilerArtifactPaths {
    let resolved_app_root = path::resolve(app_root);
    let resolved_artifacts_root = path::resolve(artifacts_root);
    let discovery_directory_path = path::join2(&resolved_artifacts_root, "discovery");
    let compile_directory_path = path::join2(&resolved_artifacts_root, "compile");
    CompilerArtifactPaths {
        app_root: resolved_app_root,
        compiled_manifest_path: path::join2(
            &compile_directory_path,
            "compiled-agent-manifest.json",
        ),
        compile_metadata_path: path::join2(&compile_directory_path, "compile-metadata.json"),
        diagnostics_path: path::join2(&discovery_directory_path, "diagnostics.json"),
        discovery_manifest_path: path::join2(
            &discovery_directory_path,
            "agent-discovery-manifest.json",
        ),
        discovery_directory_path,
        module_map_path: path::join2(&compile_directory_path, "module-map.json"),
        compile_directory_path,
    }
}

pub fn create_compiler_diagnostics_artifact(
    diagnostics: &[CompilerDiagnostic],
) -> CompilerDiagnosticsArtifact {
    CompilerDiagnosticsArtifact {
        diagnostics: diagnostics.to_vec(),
        kind: COMPILER_DIAGNOSTICS_ARTIFACT_KIND.to_string(),
        summary: summarize_compiler_diagnostics(diagnostics),
        version: COMPILER_DIAGNOSTICS_ARTIFACT_VERSION,
    }
}

pub struct CreateCompileMetadataInput<'a> {
    pub app_root: &'a str,
    pub compiled_manifest_json: &'a str,
    pub diagnostics_artifact_json: &'a str,
    pub diagnostics_summary: DiscoverDiagnosticsSummary,
    pub discovery_manifest_json: &'a str,
    pub module_map_source: &'a str,
    pub paths: &'a CompilerArtifactPaths,
}

/// Creates deterministic compile metadata from already-serialized artifact payloads.
pub fn create_compile_metadata(input: CreateCompileMetadataInput<'_>) -> CompileMetadata {
    let compiled_manifest_hash = create_content_hash(input.compiled_manifest_json);
    let discovery_manifest_hash = create_content_hash(input.discovery_manifest_json);
    let diagnostics_hash = create_content_hash(input.diagnostics_artifact_json);
    let module_map_hash = create_content_hash(input.module_map_source);
    CompileMetadata {
        compile: CompileMetadataCompile {
            manifest: CompileArtifactDigest {
                path: to_artifact_relative_path(
                    input.app_root,
                    &input.paths.compiled_manifest_path,
                ),
                sha256: compiled_manifest_hash.clone(),
            },
            module_map: CompileArtifactDigest {
                path: to_artifact_relative_path(input.app_root, &input.paths.module_map_path),
                sha256: module_map_hash.clone(),
            },
        },
        discovery: CompileMetadataDiscovery {
            diagnostics: CompileArtifactDigest {
                path: to_artifact_relative_path(input.app_root, &input.paths.diagnostics_path),
                sha256: diagnostics_hash.clone(),
            },
            manifest: CompileArtifactDigest {
                path: to_artifact_relative_path(
                    input.app_root,
                    &input.paths.discovery_manifest_path,
                ),
                sha256: discovery_manifest_hash.clone(),
            },
            source_graph_hash: create_content_hash(&format!(
                "{compiled_manifest_hash}:{discovery_manifest_hash}:{diagnostics_hash}:{module_map_hash}"
            )),
            summary: input.diagnostics_summary,
        },
        generator: CompileMetadataGenerator {
            name: GENERATOR_NAME.to_string(),
            version: GENERATOR_VERSION.to_string(),
        },
        kind: COMPILE_METADATA_KIND.to_string(),
        status: if input.diagnostics_summary.errors > 0 {
            CompileStatus::Failed
        } else {
            CompileStatus::Ready
        },
        version: COMPILE_METADATA_VERSION,
    }
}

/// Writes compiler-owned artifacts and records their stable published locations.
pub fn write_compiler_artifacts(
    env: &CompileEnvironment<'_>,
    input: WriteCompilerArtifactsInput<'_>,
) -> CompileResult<WriteCompilerArtifactsResult> {
    let paths =
        resolve_compiler_artifact_paths_at(input.app_root, &input.artifact_locations.write_root);
    let published_paths = resolve_compiler_artifact_paths_at(
        input.app_root,
        &input.artifact_locations.published_root,
    );
    let mut diagnostics: Vec<CompilerDiagnostic> = input
        .diagnostics
        .iter()
        .map(|diagnostic| project_discover_diagnostic(diagnostic, ROOT_COMPILED_AGENT_NODE_ID))
        .collect();
    let compiled = compile_agent_manifest(input.manifest, env, &mut diagnostics)?;
    let compiled_manifest =
        materialize_workspace_resources(&paths.compile_directory_path, &compiled)?;
    let diagnostics_artifact = create_compiler_diagnostics_artifact(&diagnostics);
    let compiled_manifest_json = serialize_artifact_json(&compiled_manifest);
    let discovery_manifest_json = serialize_artifact_json(input.manifest);
    let diagnostics_artifact_json = serialize_artifact_json(&diagnostics_artifact);
    let module_map_source = create_compiled_module_map_source(&compiled_manifest)?;
    let metadata = create_compile_metadata(CreateCompileMetadataInput {
        app_root: input.app_root,
        compiled_manifest_json: &compiled_manifest_json,
        diagnostics_artifact_json: &diagnostics_artifact_json,
        diagnostics_summary: diagnostics_artifact.summary,
        discovery_manifest_json: &discovery_manifest_json,
        module_map_source: &module_map_source,
        paths: &published_paths,
    });
    let metadata_json = serialize_artifact_json(&metadata);

    let write = |target: &str, content: &str| -> CompileResult<()> {
        if let Some(parent) = Path::new(target).parent() {
            fs::create_dir_all(parent)
                .map_err(|error| CompileError(format!("creating {}: {error}", parent.display())))?;
        }
        fs::write(target, content)
            .map_err(|error| CompileError(format!("writing {target}: {error}")))
    };
    write(&paths.compiled_manifest_path, &compiled_manifest_json)?;
    write(&paths.diagnostics_path, &diagnostics_artifact_json)?;
    write(&paths.discovery_manifest_path, &discovery_manifest_json)?;
    write(&paths.module_map_path, &module_map_source)?;
    write(&paths.compile_metadata_path, &metadata_json)?;

    Ok(WriteCompilerArtifactsResult {
        compiled_manifest,
        diagnostics_artifact,
        metadata,
        module_map_source,
        paths,
    })
}

pub fn create_content_hash(content: &str) -> String {
    hex::encode(Sha256::digest(content.as_bytes()))
}

/// `JSON.stringify(value, null, 2) + "\n"`.
pub fn serialize_artifact_json<T: Serialize>(value: &T) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(value).expect("artifact serializes")
    )
}

fn to_artifact_relative_path(app_root: &str, target_path: &str) -> String {
    normalize_logical_path(&path::relative(&path::resolve(app_root), target_path))
}
