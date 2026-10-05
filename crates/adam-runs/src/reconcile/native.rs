//! Validate the typed native artifact before accepting its matching Releases response.
use super::ReconcileError;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Platform {
    os: String,
    architecture: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    commit: String,
    tree: String,
    recipe_digest: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    kind: String,
    digest: String,
    bytes: u64,
    platform: Platform,
    entrypoint: Vec<String>,
    build_id: String,
    source: Source,
}
fn hex(value: &str, size: usize) -> bool {
    value.len() == size
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn digest(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|hash| hex(hash, 64))
}
pub(super) fn validate(
    payload: &super::CheckpointPayload,
    domain: &Value,
) -> Result<bool, ReconcileError> {
    let has_native = payload.artifact_protocol_version.is_some() || payload.artifact.is_some();
    if !has_native {
        return if domain.is_null() || domain == "horde-run-checkpoint-v1" {
            Ok(false)
        } else {
            Err(ReconcileError::InvalidCheckpoint)
        };
    }
    let artifact: Artifact = serde_json::from_value(
        payload
            .artifact
            .clone()
            .ok_or(ReconcileError::InvalidCheckpoint)?,
    )
    .map_err(|_| ReconcileError::InvalidCheckpoint)?;
    let entrypoint_ok = artifact.entrypoint.first().is_some_and(|path| {
        !path.is_empty()
            && !path.contains('\\')
            && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
    }) && artifact.entrypoint.len() <= 32
        && artifact
            .entrypoint
            .iter()
            .all(|arg| arg.len() <= 4096 && !arg.contains('\0'));
    if payload.artifact_protocol_version != Some(1)
        || domain != "horde-native-checkpoint-v1"
        || artifact.kind != "native-archive"
        || !digest(&artifact.digest)
        || payload.artifact_digest.as_deref() != Some(&artifact.digest)
        || payload.build_id.as_deref() != Some(&artifact.build_id)
        || artifact.build_id.is_empty()
        || artifact.build_id.len() > 256
        || artifact.build_id.chars().any(char::is_control)
        || artifact.bytes == 0
        || artifact.bytes > 256 * 1024 * 1024
        || !["linux", "darwin"].contains(&artifact.platform.os.as_str())
        || !["arm64", "x86_64"].contains(&artifact.platform.architecture.as_str())
        || artifact.source.commit != payload.commit_sha
        || !hex(&artifact.source.commit, 40)
        || payload.tree_sha.as_deref() != Some(&artifact.source.tree)
        || !hex(&artifact.source.tree, 40)
        || !hex(&artifact.source.recipe_digest, 64)
        || !entrypoint_ok
    {
        return Err(ReconcileError::InvalidCheckpoint);
    }
    Ok(true)
}

impl super::ReleasesClient {
    pub(super) async fn require_native_capability(&self) -> Result<(), ReconcileError> {
        let response = self
            .client
            .get(
                self.base
                    .join("v1/capabilities")
                    .map_err(|_| ReconcileError::InvalidReleasesConfig)?,
            )
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| ReconcileError::ReleasesUnavailable)?;
        if !response.status().is_success() {
            return Err(ReconcileError::ReleasesRejected);
        }
        let capability: Value = response
            .json()
            .await
            .map_err(|_| ReconcileError::ReleasesInvalidResponse)?;
        if capability["native_artifact_protocol_version"] != 1
            || capability["native_checkpoint_domain"] != "horde-native-checkpoint-v1"
        {
            return Err(ReconcileError::ReleasesRejected);
        }
        Ok(())
    }
}
