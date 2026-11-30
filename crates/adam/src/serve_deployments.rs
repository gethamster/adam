//! Production deployment admission and immutable executable identity.

use std::io::Read;
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::serve::BoxError;

/// Operator-reviewed exact prior deployment IDs; omitted means current deployment only.
pub const COMPATIBLE_DEPLOYMENTS_ENV: &str = "ADAM_COMPATIBLE_DEPLOYMENTS_JSON";
/// Seconds a run may wait with no live worker claiming its deployment before it is ended as
/// "deployment retired"; `off` keeps such runs forever. Defaults to a day.
pub const RETIRE_UNCLAIMED_AFTER_ENV: &str = "ADAM_RETIRE_UNCLAIMED_RUNS_AFTER_SECONDS";
/// Serve a packaged compiled snapshot even when its original authored tree still exists.
pub const FROZEN_ARTIFACTS_ENV: &str = "ADAM_FROZEN_ARTIFACTS";
const MAX_DEPLOYMENTS: usize = 32;
const MAX_ID_BYTES: usize = 128;
const MAX_CONFIG_BYTES: usize = 8_192;
const MAX_EXECUTABLE_BYTES: u64 = 1 << 30;

pub(super) fn frozen_artifacts_from_environment() -> Result<bool, BoxError> {
    match std::env::var(FROZEN_ARTIFACTS_ENV) {
        Ok(value) if value == "1" => Ok(true),
        Ok(value) if value == "0" => Ok(false),
        Err(std::env::VarError::NotPresent) => Ok(false),
        _ => Err(format!("{FROZEN_ARTIFACTS_ENV} must be 0 or 1.").into()),
    }
}

pub(super) fn retire_unclaimed_after_from_environment()
-> Result<Option<std::time::Duration>, BoxError> {
    match std::env::var(RETIRE_UNCLAIMED_AFTER_ENV) {
        Ok(value) => parse_retire_unclaimed_after(&value),
        Err(std::env::VarError::NotPresent) => {
            Ok(Some(adam_workflow::DEFAULT_RETIRE_UNCLAIMED_AFTER))
        }
        Err(_) => Err(format!("{RETIRE_UNCLAIMED_AFTER_ENV} must be UTF-8.").into()),
    }
}

fn parse_retire_unclaimed_after(value: &str) -> Result<Option<std::time::Duration>, BoxError> {
    if value == "off" {
        return Ok(None);
    }
    match value.parse::<u64>() {
        Ok(seconds) if seconds > 0 => Ok(Some(std::time::Duration::from_secs(seconds))),
        _ => Err(format!(
            "{RETIRE_UNCLAIMED_AFTER_ENV} must be a positive number of seconds or off."
        )
        .into()),
    }
}

pub(super) fn compatible_deployments_from_environment() -> Result<Vec<String>, BoxError> {
    match std::env::var(COMPATIBLE_DEPLOYMENTS_ENV) {
        Ok(value) => parse_compatible_deployments(&value),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(_) => Err(format!("{COMPATIBLE_DEPLOYMENTS_ENV} must contain UTF-8 JSON.").into()),
    }
}

fn parse_compatible_deployments(value: &str) -> Result<Vec<String>, BoxError> {
    let invalid = || -> BoxError {
        format!("{COMPATIBLE_DEPLOYMENTS_ENV} must be a JSON array of at most {MAX_DEPLOYMENTS} distinct exact deployment IDs, each 1..={MAX_ID_BYTES} ASCII identifier bytes; wildcards and latest are forbidden.").into()
    };
    if value.len() > MAX_CONFIG_BYTES {
        return Err(invalid());
    }
    let ids: Vec<String> = serde_json::from_str(value).map_err(|_| invalid())?;
    if ids.len() > MAX_DEPLOYMENTS {
        return Err(invalid());
    }
    let mut seen = std::collections::BTreeSet::new();
    for id in &ids {
        if id.is_empty()
            || id.len() > MAX_ID_BYTES
            || id == "latest"
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b":._-".contains(&byte))
            || !seen.insert(id)
        {
            return Err(invalid());
        }
    }
    Ok(ids)
}

pub(super) fn binary_identity() -> Result<String, BoxError> {
    let path = std::env::current_exe()?;
    content_digest(&path, MAX_EXECUTABLE_BYTES)
        .map_err(|error| format!("Cannot fingerprint the running executable: {error}").into())
}

pub(super) fn validate_frozen_snapshot(
    app_root: &str,
    manifest: &adam_compiler::manifest::CompiledAgentManifest,
    metadata: &adam_compiler::artifacts::CompileMetadata,
) -> Result<(), BoxError> {
    use adam_compiler::artifacts::{CompileStatus, create_content_hash, serialize_artifact_json};

    if metadata.status != CompileStatus::Ready || metadata.discovery.summary.errors != 0 {
        return Err("Frozen artifacts must be from a successful compile.".into());
    }
    let manifest_hash = create_content_hash(&serialize_artifact_json(manifest));
    let paths = adam_runtime::loaders::resolve_runtime_compiler_artifact_paths(app_root);
    let module_map = std::fs::read_to_string(paths.module_map_path)?;
    let module_map_hash = create_content_hash(&module_map);
    let expected_map = adam_compiler::module_map::create_compiled_module_map_source(manifest)?;
    let graph_hash = create_content_hash(&format!(
        "{}:{}:{}:{}",
        manifest_hash,
        metadata.discovery.manifest.sha256,
        metadata.discovery.diagnostics.sha256,
        module_map_hash,
    ));
    if manifest_hash != metadata.compile.manifest.sha256
        || module_map_hash != metadata.compile.module_map.sha256
        || module_map_hash != create_content_hash(&expected_map)
        || graph_hash != metadata.discovery.source_graph_hash
    {
        return Err(
            "Frozen artifacts and compile metadata must describe the same exact snapshot.".into(),
        );
    }
    Ok(())
}

fn content_digest(path: &Path, limit: u64) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(std::io::Error::other(
            "executable must be a regular file within the 1 GiB fingerprint limit",
        ));
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 65_536];
    let mut total = 0_u64;
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        total += count as u64;
        if total > limit {
            return Err(std::io::Error::other(
                "executable exceeded the fingerprint limit while reading",
            ));
        }
        hasher.update(&buffer[..count]);
    }
    if total != metadata.len() || file.metadata()?.len() != total {
        return Err(std::io::Error::other(
            "executable size changed while fingerprinting",
        ));
    }
    Ok(hex::encode(hasher.finalize()))
}

pub(super) fn build_deployment_id(manifest_hash: &str, binary_digest: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(manifest_hash.as_bytes());
    hasher.update(b":");
    hasher.update(binary_digest.as_bytes());
    format!("build:{}", &hex::encode(hasher.finalize())[..32])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatible_deployment_configuration_is_exact_bounded_and_fail_closed() {
        assert!(parse_compatible_deployments("[]").unwrap().is_empty());
        assert_eq!(parse_retire_unclaimed_after("off").unwrap(), None);
        assert_eq!(
            parse_retire_unclaimed_after("3600").unwrap(),
            Some(std::time::Duration::from_secs(3600))
        );
        for invalid in ["", "0", "-5", "1.5", "1h"] {
            assert!(parse_retire_unclaimed_after(invalid).is_err(), "{invalid}");
        }
        assert_eq!(
            parse_compatible_deployments(r#"["build:old","build:new"]"#).unwrap(),
            vec!["build:old", "build:new"]
        );
        for invalid in [
            "",
            "null",
            "{}",
            "[7]",
            r#"[""]"#,
            r#"["latest"]"#,
            r#"["*"]"#,
            r#"[" build:old"]"#,
            r#"["build:old","build:old"]"#,
            r#"["部署"]"#,
        ] {
            assert!(parse_compatible_deployments(invalid).is_err(), "{invalid}");
        }
        let too_many: Vec<_> = (0..=MAX_DEPLOYMENTS)
            .map(|index| format!("build:{index}"))
            .collect();
        assert!(parse_compatible_deployments(&serde_json::to_string(&too_many).unwrap()).is_err());
        assert!(
            parse_compatible_deployments(
                &serde_json::to_string(&vec!["a".repeat(MAX_ID_BYTES + 1)]).unwrap()
            )
            .is_err()
        );
        assert!(parse_compatible_deployments(&" ".repeat(MAX_CONFIG_BYTES + 1)).is_err());
    }

    #[test]
    fn immutable_executable_moves_preserve_deployment_identity() {
        let directory = tempfile::tempdir().unwrap();
        let original = directory.path().join("original");
        let copy = directory.path().join("copy");
        let moved = directory.path().join("moved");
        let bytes = vec![42; 65_537];
        std::fs::write(&original, &bytes).unwrap();
        std::fs::copy(&original, &copy).unwrap();
        std::fs::rename(&copy, &moved).unwrap();
        let identity = content_digest(&original, MAX_EXECUTABLE_BYTES).unwrap();
        let moved_identity = content_digest(&moved, MAX_EXECUTABLE_BYTES).unwrap();
        assert_eq!(identity, moved_identity);
        assert_eq!(
            build_deployment_id("same-manifest", &identity),
            build_deployment_id("same-manifest", &moved_identity)
        );
        std::fs::write(&moved, vec![43; bytes.len()]).unwrap();
        let changed = content_digest(&moved, MAX_EXECUTABLE_BYTES).unwrap();
        assert_ne!(
            build_deployment_id("same-manifest", &identity),
            build_deployment_id("same-manifest", &changed)
        );
        assert_ne!(
            build_deployment_id("same-manifest", &identity),
            build_deployment_id("changed-manifest", &identity)
        );
        assert!(content_digest(&original, bytes.len() as u64 - 1).is_err());
        assert!(content_digest(directory.path(), MAX_EXECUTABLE_BYTES).is_err());
        assert!(content_digest(&copy, MAX_EXECUTABLE_BYTES).is_err());
    }

    #[test]
    fn frozen_artifacts_ignore_changed_live_sources_and_require_the_packaged_snapshot() {
        use adam_definitions::link::{LinkedManifest, LinkedModule, LinkedNode};

        let directory = tempfile::tempdir().unwrap();
        let app_root = directory.path().to_str().unwrap();
        let agent_root = directory.path().join("agent");
        std::fs::create_dir(&agent_root).unwrap();
        std::fs::write(
            directory.path().join("Cargo.toml"),
            "[package]\nname = \"frozen-test\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        )
        .unwrap();
        std::fs::write(agent_root.join("agent.rs"), "// linked configuration").unwrap();
        std::fs::write(agent_root.join("instructions.md"), "Original instructions.").unwrap();
        let modules = Box::leak(Box::new([LinkedModule {
            logical_path: "agent.rs",
            export: || {
                adam_definitions::agent::AgentDefinition::new(
                    adam_definitions::agent::DEFAULT_AGENT_MODEL_ID,
                )
                .into()
            },
        }]));
        let nodes = Box::leak(Box::new([LinkedNode {
            root: Box::leak(agent_root.to_str().unwrap().to_owned().into_boxed_str()),
            logical_path: "",
            modules,
            resources: &[],
            extensions: &[],
        }]));
        let linked = LinkedManifest {
            generator: ("adam-build", "0.1.12"),
            discovery_json: "{}",
            module_map_source: "",
            packages: &[],
            nodes,
        };
        let original = crate::serve::prepare_artifacts_with_mode(&linked, app_root, false).unwrap();
        let snapshot_path = directory
            .path()
            .join(".adam/compile/compiled-agent-manifest.json");
        let snapshot_bytes = std::fs::read(&snapshot_path).unwrap();
        std::fs::write(
            agent_root.join("instructions.md"),
            "Changed live instructions.",
        )
        .unwrap();
        std::fs::create_dir(agent_root.join("tools")).unwrap();
        std::fs::write(
            agent_root.join("tools/unlinked.rs"),
            "// not linked into this binary",
        )
        .unwrap();
        let frozen = crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).unwrap();
        assert_eq!(frozen.manifest, original.manifest);
        assert_eq!(std::fs::read(&snapshot_path).unwrap(), snapshot_bytes);
        let metadata_path = directory.path().join(".adam/compile/compile-metadata.json");
        let metadata_bytes = std::fs::read(&metadata_path).unwrap();
        std::fs::remove_file(&metadata_path).unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).is_err());
        std::fs::write(&metadata_path, &metadata_bytes).unwrap();
        let mut failed_metadata: serde_json::Value =
            serde_json::from_slice(&metadata_bytes).unwrap();
        failed_metadata["status"] = serde_json::json!("failed");
        std::fs::write(
            &metadata_path,
            serde_json::to_vec(&failed_metadata).unwrap(),
        )
        .unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).is_err());
        std::fs::write(&metadata_path, &metadata_bytes).unwrap();
        let mut mixed_manifest = (*original.manifest).clone();
        mixed_manifest.node.config.description = Some("Another valid compiled snapshot".into());
        std::fs::write(
            &snapshot_path,
            adam_compiler::artifacts::serialize_artifact_json(&mixed_manifest),
        )
        .unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).is_err());
        std::fs::write(&snapshot_path, &snapshot_bytes).unwrap();
        let module_map_path = directory.path().join(".adam/compile/module-map.json");
        let module_map_bytes = std::fs::read(&module_map_path).unwrap();
        std::fs::write(&module_map_path, "{\"nodes\":{}}\n").unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).is_err());
        std::fs::write(module_map_path, module_map_bytes).unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, false).is_err());
        std::fs::remove_file(snapshot_path).unwrap();
        assert!(crate::serve::prepare_artifacts_with_mode(&linked, app_root, true).is_err());
    }
}
