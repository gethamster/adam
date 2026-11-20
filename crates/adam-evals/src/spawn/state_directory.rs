//! Per-target filesystem state. A dead runner alone does not prove its child has stopped.
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;

use super::{SHUTDOWN_GRACE, SpawnedTarget};

pub(super) const STATE_ENV: &str = "ADAM_DEV_STATE_DIR";
const OWNER_FILE: &str = "owner.json";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Owner {
    version: u32,
    run_id: String,
    token: String,
    runner_pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    child_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    group: Option<u32>,
    generation: String,
}

pub(super) struct StateDirectory {
    path: PathBuf,
    owner: Owner,
}

fn invalid() -> String {
    "The eval runtime state owner could not be verified; its directory was retained.".into()
}

impl StateDirectory {
    pub(super) fn create(app_root: &Path, run_id: String) -> Result<Self, String> {
        let root = app_root.canonicalize().map_err(|error| error.to_string())?;
        let parent = root.join(".adam/eval-servers");
        std::fs::create_dir_all(&parent).map_err(|error| error.to_string())?;
        let parent = parent.canonicalize().map_err(|error| error.to_string())?;
        if !parent.starts_with(&root) || !component(&run_id) {
            return Err(invalid());
        }
        remove_abandoned(&parent);
        let path = parent.join(&run_id);
        std::fs::create_dir(&path).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .map_err(|error| error.to_string())?;
        }
        let owner = Owner {
            version: 1,
            generation: format!("eval-{run_id}"),
            run_id,
            token: super::new_run_id(),
            runner_pid: std::process::id(),
            child_pid: None,
            group: None,
        };
        let state = Self { path, owner };
        if let Err(error) = write_owner(&state.path.join(OWNER_FILE), &state.owner) {
            // No child exists yet. Do not recursively remove a directory with unknown contents.
            let _ = std::fs::remove_dir(&state.path);
            return Err(error);
        }
        Ok(state)
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn configure(&self, command: &mut Command) {
        // These values belong to this target, after caller-supplied env. Source appRoot stays real.
        command
            .env(STATE_ENV, &self.path)
            .env("ADAM_DB", self.path.join(".adam/adam.db"))
            .env("ADAM_GENERATION", &self.owner.generation)
            .env(super::ADAM_EVALUATION_RUN_ID_ENV, &self.owner.run_id);
    }

    pub(super) fn started(&mut self, pid: u32) -> Result<(), String> {
        if !valid_pid(pid) || read_owner(&self.path).as_ref() != Some(&self.owner) {
            return Err(invalid());
        }
        let mut owner = self.owner.clone();
        owner.child_pid = Some(pid);
        #[cfg(unix)]
        {
            owner.group = Some(pid);
        }
        let temporary = self.path.join(format!("owner.{}.tmp", self.owner.token));
        write_owner(&temporary, &owner)?;
        std::fs::rename(&temporary, self.path.join(OWNER_FILE))
            .map_err(|error| error.to_string())?;
        self.owner = owner;
        Ok(())
    }

    /// Called only when spawn failed before a child existed, or its handle confirmed termination.
    pub(super) fn remove_stopped(&self) -> Result<(), String> {
        remove_owned(&self.path, &self.owner)
    }
}

fn component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}
fn valid_pid(pid: u32) -> bool {
    pid > 0 && pid <= i32::MAX as u32
}
fn read_owner(path: &Path) -> Option<Owner> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return None;
    }
    let owner_path = path.join(OWNER_FILE);
    let metadata = std::fs::symlink_metadata(&owner_path).ok()?;
    if !metadata.is_file() || metadata.file_type().is_symlink() || metadata.len() > 4096 {
        return None;
    }
    let owner: Owner = serde_json::from_slice(&std::fs::read(owner_path).ok()?).ok()?;
    let child_shape = match owner.child_pid {
        None => owner.group.is_none(), // A real starting record has neither coordinate.
        Some(pid) => {
            #[cfg(unix)]
            {
                valid_pid(pid) && owner.group == Some(pid)
            }
            #[cfg(not(unix))]
            {
                valid_pid(pid) && owner.group.is_none()
            }
        }
    };
    (child_shape
        && owner.version == 1
        && component(&owner.run_id)
        && component(&owner.token)
        && valid_pid(owner.runner_pid)
        && owner.generation == format!("eval-{}", owner.run_id))
    .then_some(owner)
}
fn write_owner(path: &Path, owner: &Owner) -> Result<(), String> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|error| error.to_string())?;
    file.write_all(&serde_json::to_vec(owner).map_err(|error| error.to_string())?)
        .map_err(|error| error.to_string())
}
fn remove_owned(path: &Path, owner: &Owner) -> Result<(), String> {
    if read_owner(path).as_ref() != Some(owner)
        || path.file_name().and_then(|name| name.to_str()) != Some(owner.run_id.as_str())
    {
        return Err(invalid());
    }
    let claim = path.with_file_name(format!(".removing-{}-{}", owner.run_id, owner.token));
    if claim.try_exists().map_err(|error| error.to_string())? {
        return Err(invalid());
    }
    std::fs::rename(path, &claim).map_err(|error| error.to_string())?;
    if read_owner(&claim).as_ref() != Some(owner) {
        return Err(invalid());
    }
    std::fs::remove_dir_all(claim).map_err(|error| error.to_string())
}
fn remove_abandoned(parent: &Path) {
    remove_abandoned_with(parent, process_alive, group_alive);
}
fn remove_abandoned_with(
    parent: &Path,
    alive: impl Fn(u32) -> bool,
    group_alive: impl Fn(u32) -> bool,
) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(owner) = read_owner(&path) else {
            continue;
        };
        // An incomplete record may be between fork and recording the child. Never infer no child.
        let Some(pid) = owner.child_pid.filter(|pid| valid_pid(*pid)) else {
            continue;
        };
        #[cfg(unix)]
        let Some(group) = owner.group.filter(|group| valid_pid(*group)) else {
            continue;
        };
        #[cfg(not(unix))]
        let group = pid;
        if alive(owner.runner_pid) || alive(pid) || group_alive(group) {
            continue;
        }
        let _ = remove_owned(&path, &owner);
    }
}
fn process_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: signal zero probes existence without signalling the process.
        unsafe {
            libc::kill(pid as i32, 0) == 0
                || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}
fn group_alive(group: u32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: a valid positive group becomes the negative process-group probe; no signal sent.
        unsafe {
            libc::kill(-(group as i32), 0) == 0
                || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
        }
    }
    #[cfg(not(unix))]
    {
        let _ = group;
        true
    }
}

pub(super) async fn shutdown(mut target: SpawnedTarget) -> Result<(), String> {
    let Some(mut child) = target.child.take() else {
        return Ok(());
    };
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        super::teardown::terminate(pid as i32);
        let _ = tokio::time::timeout(SHUTDOWN_GRACE, child.wait()).await;
    }
    target.kill_group();
    let killed = child.start_kill().map_err(|error| error.to_string());
    let waited = child.wait().await.map_err(|error| error.to_string());
    // Keep ownership registered until all group members have left. Never delete a live journal.
    #[cfg(unix)]
    if let Some(group) = target.group {
        tokio::time::timeout(SHUTDOWN_GRACE, async {
            while group_alive(group as u32) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| {
            "The eval child group did not stop; its runtime state was retained.".to_string()
        })?;
    }
    target.release_group();
    killed?;
    waited?;
    target.state.remove_stopped()?;
    Ok(())
}

impl SpawnedTarget {
    /// Filesystem root owned by this local target, distinct from the authored application root.
    pub fn state_directory(&self) -> Option<&std::path::Path> {
        Some(self.state.path())
    }
}

pub(super) async fn ready(
    mut target: SpawnedTarget,
    timeout: Duration,
) -> Result<SpawnedTarget, String> {
    let started = target
        .pid()
        .ok_or_else(|| "The eval child exited before its owner was recorded.".to_string())
        .and_then(|pid| target.state.started(pid));
    let health = match started {
        Ok(()) => super::wait_for_health(&target.url, timeout).await,
        Err(error) => Err(error),
    };
    match health {
        Ok(()) => Ok(target),
        Err(error) => {
            let exit = target
                .child
                .as_mut()
                .and_then(|child| child.try_wait().ok().flatten());
            let error = match exit {
                Some(status) => format!("{error} The server exited with {status}."),
                None => error,
            };
            Err(match target.shutdown().await {
                Ok(()) => error,
                Err(cleanup) => format!("{error} Eval cleanup failed: {cleanup}"),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Root(PathBuf);
    impl Root {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("adam-eval-state-{}", super::super::new_run_id()));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Root {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn rewrite(state: &mut StateDirectory, runner: u32, child: Option<u32>, group: Option<u32>) {
        state.owner.runner_pid = runner;
        state.owner.child_pid = child;
        state.owner.group = group;
        std::fs::write(
            state.path.join(OWNER_FILE),
            serde_json::to_vec(&state.owner).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn allocates_distinct_owned_state_and_overrides_only_its_child_storage_env() {
        let root = Root::new();
        std::fs::create_dir_all(root.0.join(".adam/compile")).unwrap();
        std::fs::write(root.0.join(".adam/adam.db"), b"dev-journal").unwrap();
        std::fs::write(root.0.join(".adam/compile/current"), b"dev-generation").unwrap();
        let one = StateDirectory::create(&root.0, "one".into()).unwrap();
        let two = StateDirectory::create(&root.0, "two".into()).unwrap();
        assert_ne!(one.path, two.path);
        assert!(StateDirectory::create(&root.0, "one".into()).is_err());
        assert!(StateDirectory::create(&root.0, "../outside".into()).is_err());
        let mut command = Command::new("not-executed");
        command
            .env("ADAM_DB", "/foreign/dev.db")
            .env("ADAM_GENERATION", "dev")
            .env("MODEL_OPTION", "retained");
        one.configure(&mut command);
        let env = |key: &str| {
            command
                .as_std()
                .get_envs()
                .find(|(name, _)| *name == key)
                .and_then(|(_, value)| value)
        };
        assert_eq!(
            env("ADAM_DB"),
            Some(one.path.join(".adam/adam.db").as_os_str())
        );
        assert_eq!(env(STATE_ENV), Some(one.path.as_os_str()));
        assert_eq!(
            env("ADAM_GENERATION"),
            Some(std::ffi::OsStr::new("eval-one"))
        );
        assert_eq!(env("MODEL_OPTION"), Some(std::ffi::OsStr::new("retained")));
        one.remove_stopped().unwrap(); // This test did not spawn any process.
        assert!(two.path.exists());
        assert_eq!(
            std::fs::read(root.0.join(".adam/adam.db")).unwrap(),
            b"dev-journal"
        );
        assert_eq!(
            std::fs::read(root.0.join(".adam/compile/current")).unwrap(),
            b"dev-generation"
        );
        two.remove_stopped().unwrap();
    }

    #[test]
    fn changed_owner_or_foreign_name_cannot_authorize_owned_removal() {
        let root = Root::new();
        let mut state = StateDirectory::create(&root.0, "ours".into()).unwrap();
        let original = state.owner.clone();
        state.owner.token = "replacement".into();
        std::fs::write(
            state.path.join(OWNER_FILE),
            serde_json::to_vec(&state.owner).unwrap(),
        )
        .unwrap();
        assert!(remove_owned(&state.path, &original).is_err());
        let foreign = state.path.with_file_name("foreign");
        std::fs::rename(&state.path, &foreign).unwrap();
        assert!(remove_owned(&foreign, &state.owner).is_err());
        assert!(foreign.exists());
    }

    #[cfg(unix)]
    #[test]
    fn abandoned_sweep_preserves_live_children_starting_unknown_and_foreign_state() {
        let root = Root::new();
        let mut dead = StateDirectory::create(&root.0, "dead".into()).unwrap();
        let mut live = StateDirectory::create(&root.0, "live".into()).unwrap();
        let mut child = StateDirectory::create(&root.0, "child".into()).unwrap();
        let mut group = StateDirectory::create(&root.0, "group".into()).unwrap();
        let mut starting = StateDirectory::create(&root.0, "starting".into()).unwrap();
        let mut malformed_group =
            StateDirectory::create(&root.0, "malformed-group".into()).unwrap();
        let malformed = StateDirectory::create(&root.0, "malformed".into()).unwrap();
        let parent = dead.path.parent().unwrap().to_path_buf();
        let missing = parent.join("missing");
        std::fs::create_dir(&missing).unwrap();
        rewrite(&mut dead, 10, Some(11), Some(11));
        rewrite(&mut live, 20, Some(21), Some(21));
        rewrite(&mut child, 30, Some(31), Some(31));
        rewrite(&mut group, 40, Some(41), Some(41));
        rewrite(&mut starting, 50, None, None);
        rewrite(&mut malformed_group, 60, Some(61), Some(62));
        assert!(read_owner(&malformed_group.path).is_none());
        std::fs::write(malformed.path.join(OWNER_FILE), b"not-owner-json").unwrap();
        remove_abandoned_with(&parent, |pid| matches!(pid, 20 | 31), |pid| pid == 41);
        assert!(!dead.path.exists());
        for path in [
            &live.path,
            &child.path,
            &group.path,
            &starting.path,
            &malformed.path,
            &malformed_group.path,
            &missing,
        ] {
            assert!(path.exists(), "{}", path.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_state_and_owner_files_are_never_followed_for_cleanup() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = Root::new();
        let state = StateDirectory::create(&root.0, "original".into()).unwrap();
        assert_eq!(
            std::fs::metadata(&state.path).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(state.path.join(OWNER_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let alias = state.path.with_file_name("alias");
        symlink(&state.path, &alias).unwrap();
        assert!(read_owner(&alias).is_none());
        let original_owner = state.path.join("saved-owner.json");
        std::fs::rename(state.path.join(OWNER_FILE), &original_owner).unwrap();
        symlink(&original_owner, state.path.join(OWNER_FILE)).unwrap();
        assert!(read_owner(&state.path).is_none());
        assert!(state.remove_stopped().is_err());
        assert!(original_owner.exists());
    }

    #[cfg(not(unix))]
    #[test]
    fn unsupported_liveness_preserves_started_state() {
        let root = Root::new();
        let mut state = StateDirectory::create(&root.0, "conservative".into()).unwrap();
        state.started(11).unwrap(); // No process was started in this filesystem unit.
        remove_abandoned(state.path.parent().unwrap());
        assert!(state.path.exists());
    }
}
