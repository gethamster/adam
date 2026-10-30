//! Host-side operation fencing. These records never enter the agent filesystem.
//!
//! One exclusive transition advances a monotonic generation. File operations and
//! authored publication hold shared leases; a new owner cannot overtake an admitted
//! effect. A stale handle cannot acquire a lease after a transition. Reconnect still
//! requires the separately persisted provider identity; this does not adopt orphans.
use adam_definitions::{BoxError, sandbox::SandboxOperationLease};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::OnceLock,
};

#[derive(Serialize, Deserialize)]
struct Record {
    sandbox_id: String,
    generation: u64,
    turn_sequence: u64,
    owner: String,
    stopped: bool,
    #[serde(default)]
    uncertain: bool,
}

#[derive(Clone)]
pub(crate) struct Identity {
    directory: PathBuf,
    sandbox_id: String,
    pub(crate) generation: u64,
}

pub(crate) struct Operation {
    _file: File,
    generation: u64,
}
impl SandboxOperationLease for Operation {
    fn generation(&self) -> u64 {
        self.generation
    }
}

pub(crate) struct Transition {
    file: File,
    directory: PathBuf,
}

fn lock_file(directory: &Path) -> Result<File, BoxError> {
    Ok(OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("operation.lock"))?)
}
fn read(directory: &Path) -> Result<Option<Record>, BoxError> {
    match std::fs::read(directory.join("owner.json")) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
fn save(directory: &Path, record: &Record) -> Result<(), BoxError> {
    let mut temporary = tempfile::NamedTempFile::new_in(directory)?;
    temporary.write_all(&serde_json::to_vec(record)?)?;
    temporary.as_file().sync_all()?;
    temporary.persist(directory.join("owner.json"))?;
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "host process identity, outside durable workflow bodies"
)]
fn process_identity() -> Result<&'static str, BoxError> {
    static OWNER: OnceLock<String> = OnceLock::new();
    if let Some(owner) = OWNER.get() {
        return Ok(owner);
    }
    let instant = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let identity = format!("{}-{}", std::process::id(), instant.as_nanos());
    Ok(OWNER.get_or_init(|| identity))
}

impl Transition {
    pub(crate) fn open(root: &Path, name: &str) -> Result<Self, BoxError> {
        let directory = root.join("adam-openshell-ownership").join(name);
        std::fs::create_dir_all(&directory)?;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
        let file = lock_file(&directory)?;
        file.try_lock()
            .map_err(|_| "Workspace has an admitted operation; retry its ownership transition")?;
        Ok(Self { file, directory })
    }
    pub(crate) fn claim(
        self,
        sandbox_id: &str,
        persisted_generation: Option<u64>,
        turn: Option<u64>,
    ) -> Result<(Identity, Operation), BoxError> {
        self.claim_as(sandbox_id, persisted_generation, turn, process_identity()?)
    }
    fn claim_as(
        self,
        sandbox_id: &str,
        persisted_generation: Option<u64>,
        turn: Option<u64>,
        owner: &str,
    ) -> Result<(Identity, Operation), BoxError> {
        let prior = read(&self.directory)?;
        let sequence = turn.unwrap_or_else(|| prior.as_ref().map_or(0, |r| r.turn_sequence));
        let generation = match &prior {
            Some(prior) => {
                if prior.uncertain {
                    return Err(
                        "Workspace termination is uncertain; operator reconciliation is required"
                            .into(),
                    );
                }
                if prior.sandbox_id != sandbox_id {
                    return Err(
                        "Workspace provider identity changed; explicit reconciliation is required"
                            .into(),
                    );
                }
                if prior.stopped && sequence <= prior.turn_sequence && turn.is_some() {
                    return Err("Suspended workspace requires a subsequent authorized turn".into());
                }
                if sequence < prior.turn_sequence {
                    return Err("Stale workspace turn cannot acquire ownership".into());
                }
                let continuing =
                    prior.owner == owner && sequence == prior.turn_sequence && !prior.stopped;
                if !continuing && persisted_generation != Some(prior.generation) {
                    return Err("Stale workspace generation cannot acquire ownership".into());
                }
                if prior.owner == owner && sequence == prior.turn_sequence && !prior.stopped {
                    prior.generation
                } else {
                    prior
                        .generation
                        .checked_add(1)
                        .ok_or("Workspace generation exhausted")?
                }
            }
            None => persisted_generation
                .unwrap_or(0)
                .checked_add(1)
                .ok_or("Workspace generation exhausted")?,
        };
        save(
            &self.directory,
            &Record {
                sandbox_id: sandbox_id.into(),
                generation,
                turn_sequence: sequence,
                owner: owner.into(),
                stopped: false,
                uncertain: false,
            },
        )?;
        // Downgrade while readiness/template initialization runs. Every effect is
        // protected until the constructed handle is returned to the session.
        self.file
            .try_lock_shared()
            .map_err(|_| "Workspace ownership changed during initialization")?;
        let identity = Identity {
            directory: self.directory,
            sandbox_id: sandbox_id.into(),
            generation,
        };
        identity.validate(false)?;
        Ok((
            identity,
            Operation {
                _file: self.file,
                generation,
            },
        ))
    }
}

impl Identity {
    /// Reattach a host owner to the recorded generation, e.g. after its process exited.
    /// It controls only that exact provider identity and generation.
    pub(crate) fn attach(
        root: &Path,
        name: &str,
        sandbox_id: &str,
        generation: u64,
    ) -> Result<Self, BoxError> {
        let identity = Self {
            directory: root.join("adam-openshell-ownership").join(name),
            sandbox_id: sandbox_id.into(),
            generation,
        };
        identity.validate(true)?;
        Ok(identity)
    }
    pub(crate) fn operation(&self) -> Result<Operation, BoxError> {
        let file = lock_file(&self.directory)?;
        file.try_lock_shared()
            .map_err(|_| "Workspace ownership is transitioning")?;
        self.validate(false)?;
        Ok(Operation {
            _file: file,
            generation: self.generation,
        })
    }
    fn validate(&self, allow_stopped: bool) -> Result<Record, BoxError> {
        let record = read(&self.directory)?.ok_or("Workspace ownership record is missing")?;
        if record.sandbox_id != self.sandbox_id || record.generation != self.generation {
            return Err("Stale workspace handle is fenced".into());
        }
        if record.uncertain {
            return Err(
                "Workspace termination is uncertain; operator reconciliation is required".into(),
            );
        }
        if record.stopped && !allow_stopped {
            return Err("Workspace is suspended; only its owning session can resume it".into());
        }
        Ok(record)
    }
    pub(crate) fn transition(&self) -> Result<Transition, BoxError> {
        let file = lock_file(&self.directory)?;
        file.try_lock()
            .map_err(|_| "Workspace has an admitted operation; cannot stop it yet")?;
        self.validate(true)?;
        Ok(Transition {
            file,
            directory: self.directory.clone(),
        })
    }
    pub(crate) fn uncertain_during_operation(&self, operation: &Operation) -> Result<(), BoxError> {
        if operation.generation != self.generation {
            return Err("Workspace operation identity mismatch".into());
        }
        let mut record = self.validate(true)?;
        record.uncertain = true;
        save(&self.directory, &record)
    }
    pub(crate) fn stopped_during_operation(&self, operation: &Operation) -> Result<(), BoxError> {
        if operation.generation != self.generation {
            return Err("Workspace operation identity mismatch".into());
        }
        // The live process lease excludes ownership transitions. Concurrent
        // cancellations can only persist this same generation's stopped flag.
        let mut record = self.validate(true)?;
        record.stopped = true;
        save(&self.directory, &record)
    }
    pub(crate) fn uncertain(&self, transition: &Transition) -> Result<(), BoxError> {
        if transition.directory != self.directory {
            return Err("Workspace transition identity mismatch".into());
        }
        let mut record = self.validate(true)?;
        record.uncertain = true;
        save(&self.directory, &record)
    }
    pub(crate) fn stopped(&self, transition: &Transition) -> Result<(), BoxError> {
        if transition.directory != self.directory {
            return Err("Workspace transition identity mismatch".into());
        }
        let mut record = self.validate(true)?;
        record.stopped = true;
        save(&self.directory, &record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn admitted_effect_blocks_takeover_then_old_writer_is_fenced() {
        let root = tempfile::tempdir().unwrap();
        let (first, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", None, Some(0), "worker-a")
            .unwrap();
        drop(ready);
        let effect = first.operation().unwrap();
        assert!(Transition::open(root.path(), "workspace").is_err());
        drop(effect);
        let (next, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", Some(first.generation), Some(1), "worker-b")
            .unwrap();
        drop(ready);
        assert!(next.generation > first.generation);
        assert!(first.operation().is_err());
        assert!(first.transition().is_err());
        assert!(next.operation().is_ok());
        assert!(
            Transition::open(root.path(), "workspace")
                .unwrap()
                .claim_as("sandbox", Some(first.generation), Some(0), "worker-a")
                .is_err()
        );
    }
    #[test]
    fn suspend_fences_old_handle_and_same_session_resumes_new_generation() {
        let root = tempfile::tempdir().unwrap();
        let (first, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", None, Some(3), "worker-a")
            .unwrap();
        drop(ready);
        let transition = first.transition().unwrap();
        first.stopped(&transition).unwrap();
        drop(transition);
        assert!(first.operation().is_err());
        let (next, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", Some(first.generation), Some(4), "worker-a")
            .unwrap();
        drop(ready);
        assert!(next.operation().is_ok());
        assert!(first.operation().is_err());
    }
    #[test]
    fn reattached_owner_controls_only_the_recorded_generation() {
        let root = tempfile::tempdir().unwrap();
        let (first, ready) = Transition::open(root.path(), "thread")
            .unwrap()
            .claim_as("sandbox", None, Some(0), "owner-a")
            .unwrap();
        drop(ready);
        assert!(Identity::attach(root.path(), "thread", "sandbox", first.generation + 1).is_err());
        assert!(Identity::attach(root.path(), "thread", "replacement", first.generation).is_err());
        let attached =
            Identity::attach(root.path(), "thread", "sandbox", first.generation).unwrap();
        let transition = attached.transition().unwrap();
        attached.stopped(&transition).unwrap();
        drop(transition);
        let (next, ready) = Transition::open(root.path(), "thread")
            .unwrap()
            .claim_as("sandbox", Some(first.generation), Some(1), "owner-b")
            .unwrap();
        drop(ready);
        assert!(
            attached.transition().is_err(),
            "stale owner can no longer stop"
        );
        assert!(Identity::attach(root.path(), "thread", "sandbox", next.generation).is_ok());
    }
    #[test]
    fn uncertain_termination_blocks_reownership() {
        let root = tempfile::tempdir().unwrap();
        let (first, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", None, Some(0), "worker-a")
            .unwrap();
        first.uncertain_during_operation(&ready).unwrap();
        drop(ready);
        assert!(first.operation().is_err());
        assert!(
            Transition::open(root.path(), "workspace")
                .unwrap()
                .claim_as("sandbox", Some(first.generation), Some(1), "worker-b")
                .is_err()
        );
    }
    #[test]
    fn mismatched_sandbox_and_unrecorded_worker_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let (first, ready) = Transition::open(root.path(), "workspace")
            .unwrap()
            .claim_as("sandbox", None, Some(0), "worker-a")
            .unwrap();
        drop(ready);
        assert!(
            Transition::open(root.path(), "workspace")
                .unwrap()
                .claim_as("replacement", Some(first.generation), Some(1), "worker-b")
                .is_err()
        );
        assert!(
            Transition::open(root.path(), "workspace")
                .unwrap()
                .claim_as("sandbox", None, Some(0), "worker-b")
                .is_err()
        );
    }
}
