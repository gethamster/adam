//! Compiled artifact loaders (`runtime/loaders/{artifact-paths,manifest,module-map,compile-metadata}.ts`).

use std::sync::Arc;

use adam_compiler::artifacts::{COMPILE_METADATA_KIND, COMPILE_METADATA_VERSION, CompileMetadata};
use adam_compiler::manifest::{COMPILED_AGENT_MANIFEST_VERSION, CompiledAgentManifest};
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::validate_artifact::validate_compiled_agent_manifest;

use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::runtime_session::RuntimeSession;

/// Runtime-owned compiled artifact paths for one application root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeCompilerArtifactPaths {
    pub app_root: String,
    pub compiled_manifest_path: String,
    pub compile_directory_path: String,
    pub compile_metadata_path: String,
    pub diagnostics_path: String,
    pub discovery_manifest_path: String,
    pub discovery_directory_path: String,
    pub module_map_path: String,
    pub sandbox_prepared_artifacts_path: String,
}

/// Resolves the stable artifact paths for one application root (`.adam/`).
pub fn resolve_runtime_compiler_artifact_paths(app_root: &str) -> RuntimeCompilerArtifactPaths {
    let normalized = normalize_filesystem_path(app_root);
    let discovery = format!("{normalized}/.adam/discovery");
    let compile = format!("{normalized}/.adam/compile");
    RuntimeCompilerArtifactPaths {
        app_root: normalized,
        compiled_manifest_path: format!("{compile}/compiled-agent-manifest.json"),
        compile_metadata_path: format!("{compile}/compile-metadata.json"),
        diagnostics_path: format!("{discovery}/diagnostics.json"),
        discovery_manifest_path: format!("{discovery}/agent-discovery-manifest.json"),
        discovery_directory_path: discovery,
        module_map_path: format!("{compile}/module-map.json"),
        sandbox_prepared_artifacts_path: format!("{compile}/sandbox-prepared-artifacts.json"),
        compile_directory_path: compile,
    }
}

fn normalize_filesystem_path(path: &str) -> String {
    let normalized = path.replace('\\', "/");
    if normalized == "/" {
        return normalized;
    }
    normalized.trim_end_matches('/').to_string()
}

/// Error raised when a compiled artifact cannot be loaded or validated.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct LoadArtifactError {
    pub message: String,
    pub path: Option<String>,
}

pub type LoadCompiledManifestError = LoadArtifactError;
pub type LoadCompiledModuleMapError = LoadArtifactError;
pub type LoadCompileMetadataError = LoadArtifactError;

const BUNDLED_MANIFEST_SOURCE: &str = "bundled compiled manifest";
const BUNDLED_MODULE_MAP_SOURCE: &str = "bundled compiled module map";
const BUNDLED_COMPILE_METADATA_SOURCE: &str = "bundled compile metadata";

/// Loads and validates the compiler-owned manifest.
pub fn load_compiled_manifest(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Arc<CompiledAgentManifest>, LoadArtifactError> {
    if let Some(app_root) = source.app_root() {
        let path = resolve_runtime_compiler_artifact_paths(app_root).compiled_manifest_path;
        let text = std::fs::read_to_string(&path).map_err(|error| LoadArtifactError {
            message: error.to_string(),
            path: Some(path.clone()),
        })?;
        let manifest: CompiledAgentManifest =
            serde_json::from_str(&text).map_err(|error| LoadArtifactError {
                message: format!(
                    "Expected \"{path}\" to contain a valid compiled eve agent manifest. {error}"
                ),
                path: Some(path.clone()),
            })?;
        if manifest.version != COMPILED_AGENT_MANIFEST_VERSION {
            return Err(LoadArtifactError {
                message: format!(
                    "Expected \"{path}\" to contain a valid compiled eve agent manifest. Unsupported version {}.",
                    manifest.version
                ),
                path: Some(path),
            });
        }
        validate_compiled_agent_manifest(&manifest).map_err(|error| LoadArtifactError {
            message: format!("Expected \"{path}\" to contain a semantically valid compiled eve agent manifest. {error}"),
            path: Some(path.clone()),
        })?;
        return Ok(Arc::new(manifest));
    }
    match session.compiled_artifacts() {
        Some(bundled) => {
            validate_compiled_agent_manifest(&bundled.manifest).map_err(|error| LoadArtifactError {
                message: format!("Expected \"{BUNDLED_MANIFEST_SOURCE}\" to contain a semantically valid compiled eve agent manifest. {error}"),
                path: Some(BUNDLED_MANIFEST_SOURCE.into()),
            })?;
            Ok(bundled.manifest)
        }
        None => Err(LoadArtifactError {
            message: "Compiled manifest is unavailable without an app root or bundled compiled artifacts.".into(),
            path: Some(BUNDLED_MANIFEST_SOURCE.into()),
        }),
    }
}

/// Loads the live module map: the bundled map, or one built by the session's module-map loader
/// for a disk manifest.
pub fn load_compiled_module_map(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
    manifest: &CompiledAgentManifest,
) -> Result<Arc<CompiledModuleMap>, LoadArtifactError> {
    if let Some(app_root) = source.app_root() {
        let path = resolve_runtime_compiler_artifact_paths(app_root).module_map_path;
        let Some(loader) = session.module_map_loader() else {
            return Err(LoadArtifactError {
                message: "Compiled module map loading requires a module-map loader installed on the runtime session.".into(),
                path: Some(path),
            });
        };
        return loader
            .load(manifest, app_root)
            .map(Arc::new)
            .map_err(|error| LoadArtifactError {
                message: error.to_string(),
                path: Some(path),
            });
    }
    match session.compiled_artifacts() {
        Some(bundled) => Ok(bundled.module_map),
        None => Err(LoadArtifactError {
            message: "Compiled module map is unavailable without an app root or bundled compiled artifacts.".into(),
            path: Some(BUNDLED_MODULE_MAP_SOURCE.into()),
        }),
    }
}

/// Loads and validates compile metadata when available for the source.
pub fn load_compile_metadata(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Option<Arc<CompileMetadata>>, LoadArtifactError> {
    if let Some(app_root) = source.app_root() {
        let path = resolve_runtime_compiler_artifact_paths(app_root).compile_metadata_path;
        let text = std::fs::read_to_string(&path).map_err(|error| LoadArtifactError {
            message: error.to_string(),
            path: Some(path.clone()),
        })?;
        let metadata: CompileMetadata =
            serde_json::from_str(&text).map_err(|error| LoadArtifactError {
                message: format!(
                    "Expected \"{path}\" to contain valid eve compile metadata. {error}"
                ),
                path: Some(path.clone()),
            })?;
        validate_compile_metadata(&metadata, &path)?;
        return Ok(Some(Arc::new(metadata)));
    }
    match session
        .compiled_artifacts()
        .and_then(|bundled| bundled.metadata)
    {
        Some(metadata) => {
            validate_compile_metadata(&metadata, BUNDLED_COMPILE_METADATA_SOURCE)?;
            Ok(Some(metadata))
        }
        None => Ok(None),
    }
}

fn validate_compile_metadata(
    metadata: &CompileMetadata,
    path: &str,
) -> Result<(), LoadArtifactError> {
    if metadata.kind != COMPILE_METADATA_KIND || metadata.version != COMPILE_METADATA_VERSION {
        return Err(LoadArtifactError {
            message: format!(
                "Expected \"{path}\" to contain valid eve compile metadata. Unsupported kind or version."
            ),
            path: Some(path.to_string()),
        });
    }
    Ok(())
}

/// Cache key fingerprinting the current compiled source graph so long-lived processes keep hits
/// across turns while invalidating after recompilation (`runtime/cache-key.ts`).
pub fn resolve_runtime_compiled_artifacts_versioned_cache_key(
    session: &RuntimeSession,
    source: &RuntimeCompiledArtifactsSource,
) -> String {
    let base_key = source.cache_key();
    let mtime = source.app_root().and_then(|app_root| {
        std::fs::metadata(resolve_runtime_compiler_artifact_paths(app_root).compile_metadata_path)
            .ok()
            .and_then(|metadata| metadata.modified().ok())
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_millis() as u64)
    });
    let mtime_suffix = mtime.map(|value| format!(":mtime-{}", radix36(value)));
    let source_graph_hash = load_compile_metadata(session, source)
        .ok()
        .flatten()
        .map(|metadata| metadata.discovery.source_graph_hash.clone())
        .filter(|hash| !hash.is_empty());
    match (source_graph_hash, mtime_suffix) {
        (None, None) => base_key,
        (None, Some(mtime)) => format!("{base_key}{mtime}"),
        (Some(hash), None) => format!("{base_key}:{hash}"),
        (Some(hash), Some(mtime)) => format!("{base_key}:{hash}{mtime}"),
    }
}

fn radix36(mut value: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if value == 0 {
        return "0".to_string();
    }
    let mut out = Vec::new();
    while value > 0 {
        out.push(DIGITS[(value % 36) as usize]);
        value /= 36;
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::*;

    #[test]
    fn resolves_artifact_paths() {
        let paths = resolve_runtime_compiler_artifact_paths("/app/");
        assert_eq!(paths.app_root, "/app");
        assert_eq!(
            paths.compiled_manifest_path,
            "/app/.adam/compile/compiled-agent-manifest.json"
        );
        assert_eq!(
            paths.discovery_manifest_path,
            "/app/.adam/discovery/agent-discovery-manifest.json"
        );
        assert_eq!(radix36(35), "z");
        assert_eq!(radix36(36), "10");
    }

    /// Mirrors eve's own `writeCompileMetadata` test helper, writing the `CompileMetadata`
    /// shape (`kind`, `version`, `status`, `compile`, `discovery`, `generator`) to the app
    /// root's compile-metadata path.
    fn write_compile_metadata(app_root: &str, source_graph_hash: &str) -> String {
        let path = resolve_runtime_compiler_artifact_paths(app_root).compile_metadata_path;
        std::fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        let metadata = serde_json::json!({
            "compile": {
                "manifest": {
                    "path": ".adam/compile/compiled-agent-manifest.json",
                    "sha256": "compiled-manifest-hash",
                },
                "moduleMap": {
                    "path": ".adam/compile/module-map.json",
                    "sha256": "module-map-hash",
                },
            },
            "discovery": {
                "diagnostics": {
                    "path": ".adam/discovery/diagnostics.json",
                    "sha256": "diagnostics-hash",
                },
                "manifest": {
                    "path": ".adam/discovery/agent-discovery-manifest.json",
                    "sha256": "manifest-hash",
                },
                "sourceGraphHash": source_graph_hash,
                "summary": { "errors": 0, "warnings": 0 },
            },
            "generator": { "name": "adam", "version": "0.0.0-test" },
            "kind": adam_compiler::artifacts::COMPILE_METADATA_KIND,
            "status": "ready",
            "version": adam_compiler::artifacts::COMPILE_METADATA_VERSION,
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&metadata).unwrap()).unwrap();
        path
    }

    fn set_mtime_millis(path: &str, millis: u64) {
        let file = std::fs::File::open(path).unwrap();
        file.set_modified(SystemTime::UNIX_EPOCH + Duration::from_millis(millis))
            .unwrap();
    }

    /// eve `runtime/cache-key.scenario.test.ts`: "invalidates disk keys when compile metadata
    /// mtime changes"
    #[test]
    fn invalidates_disk_keys_when_compile_metadata_mtime_changes() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap().to_string();
        let metadata_path = write_compile_metadata(&app_root, "stable-source-graph-hash");
        set_mtime_millis(&metadata_path, 1_000);

        let session = RuntimeSession::new("cache-key-test");
        let source = RuntimeCompiledArtifactsSource::disk(app_root);
        let key_before = resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &source);

        set_mtime_millis(&metadata_path, 2_000);
        let key_after = resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &source);

        assert!(key_before.contains("stable-source-graph-hash"));
        assert!(key_after.contains("stable-source-graph-hash"));
        assert_ne!(key_before, key_after);
    }

    /// eve `runtime/cache-key.scenario.test.ts`: "falls back to mtime-only invalidation when
    /// sourceGraphHash is empty"
    #[test]
    fn falls_back_to_mtime_only_invalidation_when_source_graph_hash_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap().to_string();
        let metadata_path = write_compile_metadata(&app_root, "");
        set_mtime_millis(&metadata_path, 3_000);

        let session = RuntimeSession::new("cache-key-test");
        let source = RuntimeCompiledArtifactsSource::disk(app_root.clone());
        let key = resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &source);

        assert!(key.contains(&format!("disk:{app_root}:mtime-")), "{key}");
    }

    /// eve `runtime/cache-key.scenario.test.ts`: "returns stable source keys when compile
    /// metadata is unavailable"
    #[test]
    fn returns_stable_source_keys_when_compile_metadata_is_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap().to_string();
        let session = RuntimeSession::new("cache-key-test");

        let disk = RuntimeCompiledArtifactsSource::disk(app_root.clone());
        assert_eq!(
            resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &disk),
            format!("disk:{app_root}")
        );
        let bundled = RuntimeCompiledArtifactsSource::Bundled;
        assert_eq!(
            resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &bundled),
            "bundled"
        );
    }

    /// eve `runtime/cache-key.scenario.test.ts`: "keeps authored-source disk keys separate from
    /// compiled disk keys"
    #[test]
    fn keeps_authored_source_disk_keys_separate_from_compiled_disk_keys() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap().to_string();
        let module_map_loader_path = "/tmp/authored-module-map-loader.mjs";
        let session = RuntimeSession::new("cache-key-test");
        let source = RuntimeCompiledArtifactsSource::Disk {
            app_root: app_root.clone(),
            module_map_loader_path: Some(module_map_loader_path.to_string()),
            sandbox_app_root: None,
            durable_reference: None,
        };
        assert_eq!(
            resolve_runtime_compiled_artifacts_versioned_cache_key(&session, &source),
            format!("disk:{app_root}:authored-source:{module_map_loader_path}")
        );
    }
}
