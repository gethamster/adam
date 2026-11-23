//! Same-host Docker authority. Only the operator's private directory can establish ownership;
//! container labels and workflow captures can validate a binding but cannot create one.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxCredentialRestoreRequirement, SandboxNetworkPolicy};
use bollard::Docker;
use serde::{Deserialize, Serialize};

pub(crate) const EPOCH_LABEL: &str = "adam.sandbox.shared-resource-generation";
const VERSION: u32 = 1;
const MAX_RECORD: u64 = 1024 * 1024;
const WAIT: Duration = Duration::from_secs(5);

tokio::task_local! {
    // Reentrancy is native poll-scoped state established only after the kernel lock is held.
    // It never crosses spawned tasks, processes, captures or public context.
    static HELD_DIRECTORY: PathBuf;
}

pub(crate) struct SharedAuthority {
    directory: PathBuf,
    identity: tokio::sync::OnceCell<Identity>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u32,
    daemon: String,
    host: String,
    owner: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Relay {
    pub owner: String,
    pub network_id: String,
    pub relay_id: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CredentialLease {
    pub worker: String,
    pub worker_epoch: String,
    pub owner_digest: String,
    pub lease_digest: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pause {
    pub worker: String,
    pub generation: String,
    pub started_at: String,
    pub attempted: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ControlGuard {
    pub worker: String,
    pub epoch: String,
    pub lease_digest: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum TerminalPhase {
    Deleting,
    Completed,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TerminalCleanup {
    pub session_id: String,
    pub session_key: String,
    pub phase: TerminalPhase,
}

/// Contains policy/resource identities only. Credential rules, proxy tokens, callbacks and
/// workflow completion capabilities are deliberately absent from this representation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub version: u32,
    pub daemon: String,
    pub owner: String,
    pub container: String,
    pub epoch: String,
    pub workspace: String,
    pub control_volume: Option<String>,
    pub parent: Option<String>,
    pub base: SandboxNetworkPolicy,
    pub resume_base: Option<SandboxNetworkPolicy>,
    pub pending: bool,
    pub revoked: bool,
    pub relay: Option<Relay>,
    pub children: BTreeMap<String, String>,
    pub lease: Option<CredentialLease>,
    pub pause: Option<Pause>,
    pub control_lease_digest: Option<String>,
    pub release_guard: Option<ControlGuard>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_generation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_cleanup: Option<TerminalCleanup>,
}

impl SharedAuthority {
    pub(crate) fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            identity: tokio::sync::OnceCell::new(),
        }
    }

    pub(crate) async fn run<T>(
        &self,
        docker: &Docker,
        body: impl Future<Output = Result<T, BoxError>>,
    ) -> Result<T, BoxError> {
        self.run_inner(docker, true, body).await
    }

    pub(crate) async fn run_existing<T>(
        &self,
        docker: &Docker,
        body: impl Future<Output = Result<T, BoxError>>,
    ) -> Result<T, BoxError> {
        if !self.directory.is_dir() {
            return Err("Shared Docker cleanup authority is missing.".into());
        }
        self.run_inner(docker, false, body).await
    }

    async fn run_inner<T>(
        &self,
        docker: &Docker,
        allow_create: bool,
        body: impl Future<Output = Result<T, BoxError>>,
    ) -> Result<T, BoxError> {
        if HELD_DIRECTORY
            .try_with(|path| path == &self.directory)
            .unwrap_or(false)
        {
            return body.await;
        }
        validate_directory(&self.directory)?;
        let lock = open_private(&self.directory.join("authority.lock"), true)?;
        let deadline = Instant::now() + WAIT;
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(25)).await
                }
                Err(TryLockError::WouldBlock) => {
                    return Err("Shared Docker authority is busy.".into());
                }
                Err(TryLockError::Error(error)) => return Err(error.into()),
            }
        }
        let result = HELD_DIRECTORY
            .scope(self.directory.clone(), async {
                self.initialize(docker, allow_create).await?;
                body.await
            })
            .await;
        // File drop releases the kernel lock even when the outer future is cancelled.
        drop(lock);
        result
    }

    fn ensure_held(&self) -> Result<&Identity, BoxError> {
        if !HELD_DIRECTORY
            .try_with(|path| path == &self.directory)
            .unwrap_or(false)
        {
            return Err(
                "Shared Docker authority was accessed without its native operation lock.".into(),
            );
        }
        self.identity
            .get()
            .ok_or_else(|| "Shared Docker authority is uninitialized.".into())
    }

    async fn initialize(&self, docker: &Docker, allow_create: bool) -> Result<(), BoxError> {
        let observed = docker
            .info()
            .await?
            .id
            .filter(|id| !id.is_empty())
            .ok_or("Docker daemon identity is unknown.")?;
        let host = host_identity()?;
        let path = self.directory.join("identity.json");
        let identity = match read_private::<Identity>(&path)? {
            Some(identity) => identity,
            None if allow_create => {
                let identity = Identity {
                    version: VERSION,
                    daemon: observed.clone(),
                    host: host.clone(),
                    owner: adam_sandbox_egress::random_token()?,
                };
                write_private(&path, &identity)?;
                identity
            }
            None => return Err("Shared Docker cleanup authority identity is missing.".into()),
        };
        if identity.version != VERSION
            || identity.daemon != observed
            || identity.host != host
            || identity.owner.is_empty()
        {
            return Err("Shared Docker authority does not match this daemon.".into());
        }
        if let Some(known) = self.identity.get() {
            if known.daemon != identity.daemon
                || known.host != identity.host
                || known.owner != identity.owner
            {
                return Err("Shared Docker authority generation changed.".into());
            }
        } else {
            let _ = self.identity.set(identity);
        }
        Ok(())
    }

    pub(crate) fn refuse_workspace_path(&self, mountpoint: &str) -> Result<(), BoxError> {
        let mountpoint = Path::new(mountpoint);
        if self.directory.starts_with(mountpoint) {
            return Err("Shared Docker authority cannot live inside the sandbox workspace.".into());
        }
        Ok(())
    }

    pub(crate) fn owner(&self) -> Result<&str, BoxError> {
        Ok(&self.ensure_held()?.owner)
    }

    /// An unused configured directory can establish that no provider lookup was admitted.
    /// Any identity, source record or interrupted write requires normal authority validation.
    pub(crate) fn is_unused(&self) -> Result<bool, BoxError> {
        validate_directory(&self.directory)?;
        for entry in std::fs::read_dir(&self.directory)? {
            let entry = entry?;
            if entry.file_name() != "authority.lock"
                || open_private(&entry.path(), false)?.metadata()?.len() != 0
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Finds only already-recorded terminal proof, never a live binding inferred from labels.
    pub(crate) fn find_terminal(
        &self,
        session_id: &str,
        session_key: &str,
    ) -> Result<Option<Record>, BoxError> {
        self.ensure_held()?;
        let mut found = None;
        let mut inspected = 0;
        for entry in std::fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name
                .to_str()
                .and_then(|name| name.strip_prefix("source-"))
                .and_then(|name| name.strip_suffix(".json"))
            else {
                continue;
            };
            inspected += 1;
            if inspected > 4096 {
                return Err("Terminal sandbox lookup exceeds its private record bound.".into());
            }
            let record = self.read(id)?;
            if let Some(terminal) = &record.terminal_cleanup
                && terminal.session_key == session_key
            {
                if terminal.session_id != session_id || found.is_some() {
                    return Err("Terminal sandbox lookup ownership is ambiguous.".into());
                }
                found = Some(record);
            }
        }
        Ok(found)
    }

    fn path(&self, container: &str) -> Result<PathBuf, BoxError> {
        self.ensure_held()?;
        if container.len() != 64 || !container.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err("Shared Docker authority requires an immutable container identity.".into());
        }
        Ok(self.directory.join(format!("source-{container}.json")))
    }

    pub(crate) fn read(&self, container: &str) -> Result<Record, BoxError> {
        let identity = self.ensure_held()?;
        let record: Record = read_private(&self.path(container)?)?
            .ok_or("This sandbox has no trusted shared Docker authority record.")?;
        if record.version != VERSION
            || record.daemon != identity.daemon
            || record.owner != identity.owner
            || record.container != container
            || record.epoch.is_empty()
            || record.workspace.is_empty()
        {
            return Err("Shared Docker resource binding is invalid.".into());
        }
        SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(&record.base)?;
        if let Some(resume) = &record.resume_base {
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(resume)?;
        }
        Ok(record)
    }

    pub(crate) fn create(
        &self,
        container: &str,
        workspace: String,
        parent: Option<String>,
        epoch: String,
        base: SandboxNetworkPolicy,
    ) -> Result<Record, BoxError> {
        let identity = self.ensure_held()?;
        let path = self.path(container)?;
        if read_private::<Record>(&path)?.is_some() {
            return Err("Shared Docker resource already has an authority record.".into());
        }
        let record = Record {
            version: VERSION,
            daemon: identity.daemon.clone(),
            owner: identity.owner.clone(),
            container: container.into(),
            epoch,
            workspace,
            control_volume: None,
            parent,
            base,
            resume_base: None,
            pending: true,
            revoked: false,
            relay: None,
            children: BTreeMap::new(),
            lease: None,
            pause: None,
            control_lease_digest: None,
            release_guard: None,
            workspace_generation: None,
            control_generation: None,
            terminal_cleanup: None,
        };
        self.write(&record)?;
        Ok(record)
    }

    pub(crate) fn write(&self, record: &Record) -> Result<(), BoxError> {
        SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(&record.base)?;
        if let Some(resume) = &record.resume_base {
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms.ensure_policy(resume)?;
        }
        write_private(&self.path(&record.container)?, record)
    }

    pub(crate) fn remove(&self, container: &str, epoch: &str) -> Result<(), BoxError> {
        let record = self.read(container)?;
        if record.epoch != epoch {
            return Err("Shared Docker resource generation changed before cleanup.".into());
        }
        std::fs::remove_file(self.path(container)?)?;
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }

    /// ACK retirement has no Docker effects; only a completed exact private record may be removed.
    pub(crate) fn retire_terminal(
        &self,
        container: &str,
        epoch: &str,
        session_id: &str,
        session_key: &str,
    ) -> Result<(), BoxError> {
        if read_private::<Record>(&self.path(container)?)?.is_none() {
            return Ok(());
        }
        let record = self.read(container)?;
        let terminal = record
            .terminal_cleanup
            .as_ref()
            .ok_or("Terminal cleanup was not completed.")?;
        if record.epoch != epoch
            || terminal.phase != TerminalPhase::Completed
            || terminal.session_id != session_id
            || terminal.session_key != session_key
        {
            return Err("Terminal cleanup acknowledgement belongs to another owner.".into());
        }
        self.remove(container, epoch)
    }
}

#[cfg(target_os = "linux")]
fn host_identity() -> Result<String, BoxError> {
    let id = std::fs::read_to_string("/etc/machine-id")?;
    let id = id.trim();
    if id.len() != 32 || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("Shared Docker host identity is unknown.".into());
    }
    Ok(format!("linux:{id}"))
}

#[cfg(target_os = "macos")]
fn host_identity() -> Result<String, BoxError> {
    let mut id = [0u8; 16];
    let timeout = libc::timespec {
        tv_sec: 1,
        tv_nsec: 0,
    };
    // SAFETY: id points to a writable sixteen-byte uuid_t; timeout is a live, valid
    // timespec. Darwin gethostuuid writes only that UUID and uses a bounded timeout.
    if unsafe { libc::gethostuuid(id.as_mut_ptr(), &timeout) } != 0
        || id.iter().all(|byte| *byte == 0)
    {
        return Err("Shared Docker host identity is unknown.".into());
    }
    Ok(format!("macos:{}", hex::encode(id)))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn host_identity() -> Result<String, BoxError> {
    Err("Shared Docker credential authority currently requires a Linux or macOS host.".into())
}

#[cfg(unix)]
pub(crate) fn validate_directory(path: &Path) -> Result<(), BoxError> {
    use std::os::unix::fs::MetadataExt;
    if !path.is_absolute() || std::fs::canonicalize(path)? != path {
        return Err(
            "Shared Docker state must use an absolute, canonical private directory.".into(),
        );
    }
    // A private leaf alone is insufficient if another host user can rename it through
    // an unsafe ancestor. Canonical parents must be owned by this user/root, and writable
    // public parents must protect their children with the sticky bit (for example /tmp).
    // SAFETY: geteuid has no arguments or memory effects.
    let uid = unsafe { libc::geteuid() };
    for ancestor in path.ancestors().skip(1) {
        let metadata = std::fs::symlink_metadata(ancestor)?;
        if !metadata.is_dir()
            || (metadata.uid() != uid && metadata.uid() != 0)
            || (metadata.mode() & 0o022 != 0 && metadata.mode() & 0o1000 == 0)
        {
            return Err("Shared Docker authority has an unsafe host directory ancestor.".into());
        }
    }
    let metadata = std::fs::symlink_metadata(path)?;
    // SAFETY: geteuid has no arguments or memory effects.
    if !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(
            "Shared Docker state must be an operator-owned private directory (0700).".into(),
        );
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn validate_directory(_: &Path) -> Result<(), BoxError> {
    Err("Shared Docker credential authority currently requires a Unix host.".into())
}

#[cfg(unix)]
pub(crate) fn open_private(path: &Path, create: bool) -> Result<File, BoxError> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    let metadata = file.metadata()?;
    // SAFETY: geteuid has no arguments or memory effects.
    if !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        return Err("Shared Docker state file ownership is unproven.".into());
    }
    Ok(file)
}

#[cfg(not(unix))]
pub(crate) fn open_private(_: &Path, _: bool) -> Result<File, BoxError> {
    Err("Shared Docker credential authority currently requires a Unix host.".into())
}

fn read_private<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>, BoxError> {
    let mut file = match open_private(path, false) {
        Ok(file) => file,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    if file.metadata()?.len() > MAX_RECORD {
        return Err("Shared Docker authority record exceeds its bound.".into());
    }
    let mut bytes = Vec::new();
    (&mut file).take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_RECORD {
        return Err("Shared Docker authority record exceeds its bound.".into());
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| "Shared Docker authority record is invalid.".into())
}

fn write_private<T: Serialize>(path: &Path, value: &T) -> Result<(), BoxError> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() as u64 > MAX_RECORD {
        return Err("Shared Docker authority record exceeds its bound.".into());
    }
    let temporary = path.with_extension(format!("{}.tmp", adam_sandbox_egress::random_token()?));
    let result = (|| {
        let mut file = open_private(&temporary, true)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        // Validate any destination before atomic replacement. The native lock serializes all writers.
        if path.exists() {
            let _ = open_private(path, false)?;
        }
        std::fs::rename(&temporary, path)?;
        File::open(
            path.parent()
                .ok_or("Shared Docker state parent is missing.")?,
        )?
        .sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn directory() -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        directory
    }

    fn authority(path: &Path) -> SharedAuthority {
        let authority = SharedAuthority::new(path.canonicalize().unwrap());
        authority
            .identity
            .set(Identity {
                version: VERSION,
                daemon: "native-test-daemon".into(),
                host: "native-test-host".into(),
                owner: "native-code-owner".into(),
            })
            .unwrap_or_else(|_| panic!("test identity already set"));
        authority
    }

    #[test]
    fn shared_authority_rejects_exposed_and_redirected_state() {
        let directory = directory();
        let path = directory.path().canonicalize().unwrap();
        validate_directory(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(validate_directory(&path).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        let alias = path.join("alias");
        symlink(&path, &alias).unwrap();
        assert!(validate_directory(&alias).is_err());
        let original = path.join("original");
        open_private(&original, true).unwrap();
        let linked = path.join("linked");
        std::fs::hard_link(&original, &linked).unwrap();
        assert!(open_private(&linked, false).is_err());
    }

    #[test]
    fn shared_authority_refuses_state_under_a_replaceable_directory() {
        let directory = directory();
        let public = directory.path().join("public");
        std::fs::create_dir(&public).unwrap();
        let private = public.join("private");
        std::fs::create_dir(&private).unwrap();
        std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&public, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(validate_directory(&private.canonicalize().unwrap()).is_err());
        std::fs::set_permissions(&public, std::fs::Permissions::from_mode(0o1777)).unwrap();
        validate_directory(&private.canonicalize().unwrap()).unwrap();
    }

    #[test]
    fn shared_authority_kernel_lock_is_exclusive_and_released_by_drop() {
        let directory = directory();
        let path = directory.path().join("lock");
        let first = open_private(&path, true).unwrap();
        let second = open_private(&path, false).unwrap();
        first.try_lock().unwrap();
        assert!(matches!(second.try_lock(), Err(TryLockError::WouldBlock)));
        drop(first);
        second.try_lock().unwrap();
    }

    #[tokio::test]
    async fn shared_authority_never_adopts_missing_records_or_captured_policy() {
        let directory = directory();
        let authority = authority(directory.path());
        let cid = "a".repeat(64);
        assert!(
            authority.read(&cid).is_err(),
            "no native gate, no authority"
        );
        HELD_DIRECTORY.scope(authority.directory.clone(), async {
            assert!(authority.read(&cid).is_err(), "absence is unknown, not clean");
            assert!(authority.path("../another-source").is_err());
            let record = authority.create(&cid, "workspace-volume".into(), None, "immutable-resource-generation".into(), SandboxNetworkPolicy::ALLOW_ALL).unwrap();
            let mut changed = record.clone();
            changed.epoch = "successor".into();
            authority.write(&changed).unwrap();
            assert!(authority.remove(&cid, &record.epoch).is_err());
            assert_eq!(authority.read(&cid).unwrap().epoch, "successor");
            let sensitive: SandboxNetworkPolicy = serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{"transform":[{"headers":{"authorization":"SYNTHETIC_NOT_A_TOKEN"}}]}]}})).unwrap();
            changed.base = sensitive;
            assert!(authority.write(&changed).is_err());
            assert!(!std::fs::read_to_string(authority.path(&cid).unwrap()).unwrap().contains("SYNTHETIC_NOT_A_TOKEN"));
        }).await;
    }

    #[tokio::test]
    async fn shared_authority_corrupt_record_errors_do_not_repeat_private_contents() {
        let directory = directory();
        let authority = authority(directory.path());
        HELD_DIRECTORY
            .scope(authority.directory.clone(), async {
                let path = authority.path(&"b".repeat(64)).unwrap();
                let mut file = open_private(&path, true).unwrap();
                file.write_all(b"{\"private\":\"SYNTHETIC_PRIVATE_VALUE\"")
                    .unwrap();
                let error = authority.read(&"b".repeat(64)).err().unwrap().to_string();
                assert!(!error.contains("SYNTHETIC_PRIVATE_VALUE"));
            })
            .await;
    }
}
