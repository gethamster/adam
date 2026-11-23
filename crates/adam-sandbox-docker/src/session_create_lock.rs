//! Serializes same-host opens through initialization, including independent SDK processes.
//! This lock schedules creation; it never grants resource or credential authority.

#[cfg(not(unix))]
use std::fs::OpenOptions;
use std::fs::{File, TryLockError};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use adam_definitions::BoxError;
use bollard::Docker;
use sha2::{Digest, Sha256};

pub(crate) async fn acquire(docker: &Docker, session_key: &str) -> Result<File, BoxError> {
    let daemon = docker
        .info()
        .await?
        .id
        .filter(|id| !id.is_empty())
        .ok_or("Sandbox creation requires a stable Docker daemon identity.")?;
    acquire_in(lock_directory()?, &daemon, session_key).await
}

fn lock_directory() -> Result<PathBuf, BoxError> {
    #[cfg(unix)]
    // SAFETY: geteuid has no arguments or memory effects.
    let suffix = unsafe { libc::geteuid() }.to_string();
    #[cfg(not(unix))]
    let suffix = "user";
    let directory = std::env::temp_dir().join(format!("adam-docker-create-{suffix}"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match std::fs::DirBuilder::new().mode(0o700).create(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        if std::fs::symlink_metadata(&directory)?
            .file_type()
            .is_symlink()
        {
            return Err("Sandbox creation lock directory must not be a symlink.".into());
        }
        let directory = std::fs::canonicalize(&directory)?;
        super::shared_authority::validate_directory(&directory)?;
        Ok(directory)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(&directory)?;
        Ok(directory)
    }
}

async fn acquire_in(directory: PathBuf, daemon: &str, session_key: &str) -> Result<File, BoxError> {
    let digest = Sha256::digest(serde_json::to_vec(&(daemon, session_key))?);
    // Fixed stripes bound host lock files to 256; unrelated opens can only wait, never share data.
    let path = directory.join(format!("{:02x}.lock", digest[0]));
    #[cfg(unix)]
    let file = super::shared_authority::open_private(&path, true)?;
    #[cfg(not(unix))]
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(TryLockError::WouldBlock) => {
                return Err("Timed out waiting for sandbox initialization.".into());
            }
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;

    #[tokio::test]
    async fn cancelling_a_waiter_never_unlocks_the_initializer() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_owned();
        let owner = acquire_in(root.clone(), "daemon", "session").await.unwrap();
        let waiting = tokio::spawn(acquire_in(root.clone(), "daemon", "session"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(50),
                acquire_in(root.clone(), "daemon", "session")
            )
            .await
            .is_err()
        );
        drop(owner);
        let next = tokio::time::timeout(
            Duration::from_secs(1),
            acquire_in(root, "daemon", "session"),
        )
        .await
        .unwrap()
        .unwrap();
        drop(next);
    }

    #[tokio::test]
    async fn refuses_nonprivate_and_symlink_lock_files() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_owned();
        drop(acquire_in(root.clone(), "daemon", "session").await.unwrap());
        let lock = std::fs::read_dir(&root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(acquire_in(root.clone(), "daemon", "session").await.is_err());
        std::fs::remove_file(&lock).unwrap();
        let target = root.join("untouched");
        std::fs::write(&target, b"unchanged").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&target, &lock).unwrap();
        assert!(acquire_in(root, "daemon", "session").await.is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"unchanged");
    }
}
