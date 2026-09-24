//! Sandbox prepared-artifacts manifest (`runtime/sandbox/prepared-artifacts.ts`,
//! `shared/sandbox-prepared-artifacts.ts`) and lazy development sandbox preparation
//! (`execution/sandbox/development-lazy-prewarm.ts`'s `ensureDevelopmentSandboxesPrepared`).
//!
//! Ported here rather than in `adam-sandbox` because loading the manifest for a bundled source
//! needs [`RuntimeCompiledArtifactsSource`] and [`resolve_runtime_compiler_artifact_paths`],
//! both of which live in `adam-runtime` (which depends on `adam-sandbox`, not the other way).
//! The generic recovery-lease primitives this module serializes preparation with live in
//! [`adam_sandbox::recovery_lease`].

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use adam_sandbox::recovery_lease::{
    RecoveryLeaseTiming, acquire_recovery_lease, start_publication_journal_heartbeat,
};
use adam_sandbox::template_prewarm_lock::{PrewarmLockClock, TokioPrewarmLockClock};
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::artifacts_source::RuntimeCompiledArtifactsSource;
use crate::loaders::resolve_runtime_compiler_artifact_paths;

const SANDBOX_PREPARED_ARTIFACTS_KIND: &str = "eve-sandbox-prepared-artifacts";
const SANDBOX_PREPARED_ARTIFACTS_VERSION: u32 = 2;
const PREPARATION_WAIT_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const PREPARATION_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// A prepared sandbox artifact: opaque provider-owned JSON (`SandboxPreparedArtifact`).
pub type SandboxPreparedArtifact = JsonValue;

/// One provider's prepared artifact for one graph node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxPreparedArtifactEntry {
    pub artifact: SandboxPreparedArtifact,
    pub node_id: String,
    pub provider_name: String,
}

/// The on-disk prepared-artifacts manifest for one generation's compile directory.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SandboxPreparedArtifactsManifest {
    pub entries: Vec<SandboxPreparedArtifactEntry>,
    kind: String,
    version: u32,
}

fn build_manifest(entries: Vec<SandboxPreparedArtifactEntry>) -> SandboxPreparedArtifactsManifest {
    let mut sorted = entries;
    sorted.sort_by(|left, right| left.node_id.cmp(&right.node_id));
    SandboxPreparedArtifactsManifest {
        entries: sorted,
        kind: SANDBOX_PREPARED_ARTIFACTS_KIND.to_string(),
        version: SANDBOX_PREPARED_ARTIFACTS_VERSION,
    }
}

fn parse_manifest(bytes: &[u8]) -> Result<SandboxPreparedArtifactsManifest, BoxError> {
    let manifest: SandboxPreparedArtifactsManifest = serde_json::from_slice(bytes)?;
    if manifest.kind != SANDBOX_PREPARED_ARTIFACTS_KIND
        || manifest.version != SANDBOX_PREPARED_ARTIFACTS_VERSION
    {
        return Err(format!(
            "Unrecognized sandbox prepared-artifacts manifest (kind={:?}, version={}).",
            manifest.kind, manifest.version
        )
        .into());
    }
    Ok(manifest)
}

/// Merges `entries` into the manifest at `compile_directory_path` by `node_id` and writes it back
/// atomically (`writeSandboxPreparedArtifactsManifest`). A no-op for an empty `entries`.
pub async fn write_sandbox_prepared_artifacts_manifest(
    compile_directory_path: &Path,
    entries: Vec<SandboxPreparedArtifactEntry>,
) -> Result<(), BoxError> {
    if entries.is_empty() {
        return Ok(());
    }
    let path = compile_directory_path.join("sandbox-prepared-artifacts.json");
    let existing = match tokio::fs::read(&path).await {
        Ok(bytes) => Some(parse_manifest(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(Box::new(error)),
    };

    let mut merged: BTreeMap<String, SandboxPreparedArtifactEntry> = BTreeMap::new();
    for entry in existing.into_iter().flat_map(|manifest| manifest.entries) {
        merged.insert(entry.node_id.clone(), entry);
    }
    for entry in entries {
        merged.insert(entry.node_id.clone(), entry);
    }

    let manifest = build_manifest(merged.into_values().collect());
    let body = format!("{}\n", serde_json::to_string_pretty(&manifest)?);
    tokio::fs::create_dir_all(compile_directory_path).await?;
    let temp_path =
        compile_directory_path.join(format!(".sandbox-prepared-artifacts.{}.tmp", ulid()));
    tokio::fs::write(&temp_path, body).await?;
    // Dev workers may read while another worker publishes the prepared generation.
    let rename_result = tokio::fs::rename(&temp_path, &path).await;
    let _ = tokio::fs::remove_file(&temp_path).await;
    rename_result?;
    Ok(())
}

fn ulid() -> String {
    adam_protocol::ulid::create_ulid()
}

/// Loads the prepared-artifacts manifest for one compiled-artifacts source. `Bundled` has no
/// adam counterpart to `readBundledCompiledArtifacts()?.sandboxPreparedArtifacts`: adam's
/// in-process bundled artifacts carry no prepared-artifacts slot, so this is the adapted no-op
/// branch — always `Ok(None)`.
pub async fn load_sandbox_prepared_artifacts_manifest(
    source: &RuntimeCompiledArtifactsSource,
) -> Result<Option<SandboxPreparedArtifactsManifest>, BoxError> {
    let Some(app_root) = source.app_root() else {
        return Ok(None);
    };
    let path = resolve_runtime_compiler_artifact_paths(app_root).sandbox_prepared_artifacts_path;
    match tokio::fs::read(&path).await {
        Ok(bytes) => Ok(Some(parse_manifest(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Box::new(error)),
    }
}

/// Input for [`load_sandbox_prepared_artifact`] and [`ensure_development_sandboxes_prepared`].
pub struct SandboxPreparedArtifactRequest {
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    pub node_id: String,
    pub provider_name: String,
}

/// Looks up one node's prepared artifact, erroring when a differently-owned provider already
/// published one for the same node.
pub async fn load_sandbox_prepared_artifact(
    input: &SandboxPreparedArtifactRequest,
) -> Result<Option<SandboxPreparedArtifact>, BoxError> {
    let Some(manifest) =
        load_sandbox_prepared_artifacts_manifest(&input.compiled_artifacts_source).await?
    else {
        return Ok(None);
    };
    let Some(entry) = manifest
        .entries
        .into_iter()
        .find(|entry| entry.node_id == input.node_id)
    else {
        return Ok(None);
    };
    if entry.provider_name != input.provider_name {
        return Err(format!(
            "Prepared sandbox artifact for node \"{}\" belongs to provider \"{}\", not \"{}\".",
            input.node_id, entry.provider_name, input.provider_name
        )
        .into());
    }
    Ok(Some(entry.artifact))
}

/// Invokes the app-wide sandbox prewarm pass for one compiled-artifacts source
/// (`prewarmAppSandboxes`, injected so callers can substitute a fast fake in tests exactly as
/// eve's `vi.mock("./prewarm.js", ...)` does).
pub type DevelopmentSandboxesPrewarmFn = Arc<
    dyn Fn(RuntimeCompiledArtifactsSource) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Serializes whole-generation preparation across dev workers, rechecking the manifest under the
/// lock (`ensureDevelopmentSandboxesPrepared`). Uses [`RecoveryLeaseTiming::default`] and the
/// real wall clock, matching eve's hardcoded heartbeat/staleness constants; see
/// [`ensure_development_sandboxes_prepared_with_timing`] for a fast-timing override (tests only).
pub async fn ensure_development_sandboxes_prepared(
    input: SandboxPreparedArtifactRequest,
    prewarm: &DevelopmentSandboxesPrewarmFn,
) -> Result<(), BoxError> {
    ensure_development_sandboxes_prepared_with_timing(
        input,
        prewarm,
        RecoveryLeaseTiming::default(),
        Arc::new(TokioPrewarmLockClock),
    )
    .await
}

/// [`ensure_development_sandboxes_prepared`] with an overridable [`RecoveryLeaseTiming`] and
/// clock, so tests can exercise heartbeat-keeps-a-lease-fresh and staleness-recovery scenarios
/// with millisecond real sleeps instead of eve's real 1s/15s windows.
pub async fn ensure_development_sandboxes_prepared_with_timing(
    input: SandboxPreparedArtifactRequest,
    prewarm: &DevelopmentSandboxesPrewarmFn,
    timing: RecoveryLeaseTiming,
    clock: Arc<dyn PrewarmLockClock + Send + Sync>,
) -> Result<(), BoxError> {
    if load_sandbox_prepared_artifact(&input).await?.is_some() {
        return Ok(());
    }
    let Some(app_root) = input.compiled_artifacts_source.app_root() else {
        // A bundled source has no on-disk compile directory to lock or prepare lazily.
        return Ok(());
    };
    let compile_directory_path =
        PathBuf::from(resolve_runtime_compiler_artifact_paths(app_root).compile_directory_path);
    let lock_path = compile_directory_path.join("sandbox-preparation.lock");
    tokio::fs::create_dir_all(&compile_directory_path).await?;

    let token = ulid();
    let deadline = clock.now() + PREPARATION_WAIT_TIMEOUT;
    let lease = loop {
        if let Some(lease) =
            acquire_recovery_lease(&lock_path, &token, &timing, clock.as_ref()).await?
        {
            break lease;
        }
        if clock.now() >= deadline {
            return Err("Timed out waiting for development sandbox preparation.".into());
        }
        clock.sleep(PREPARATION_POLL_INTERVAL).await;
    };
    // Dev workers share the parent's pid: heartbeat expiry, not pid alone, detects a crashed one.
    let heartbeat = start_publication_journal_heartbeat(
        lease.lease_path().to_path_buf(),
        timing.heartbeat_interval,
        clock.clone(),
    );

    let result: Result<(), BoxError> = async {
        if load_sandbox_prepared_artifact(&input).await?.is_some() {
            return Ok(());
        }
        (prewarm)(input.compiled_artifacts_source.clone()).await
    }
    .await;

    heartbeat.stop().await;
    lease.complete().await?;
    result
}
