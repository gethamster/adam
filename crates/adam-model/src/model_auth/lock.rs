//! A lock shared across processes, held as a directory (eve's `mkdir` locks in
//! `internal/model-auth/vercel.ts` and `public/models/openai/chatgpt/credential-store.ts`).
//!
//! `mkdir` is atomic on every platform adam supports, so whichever process creates the directory
//! owns the lock; the others poll until it is removed, break it once it is older than a stale
//! threshold, and give up with a fixed message after a deadline. The lock is released on drop,
//! including when the owning future is cancelled.

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{ModelAuthError, ModelAuthResult};

/// A cross-process lock held as a directory (eve's `mkdir` lock), removed on drop.
pub(crate) struct DirectoryLock(PathBuf);

impl DirectoryLock {
    /// Acquires `path`, breaking a lock older than `stale` and giving up after `wait`.
    pub(crate) async fn acquire(
        path: &Path,
        stale: Duration,
        wait: Duration,
        busy: &str,
    ) -> ModelAuthResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|_| ModelAuthError::message(busy.to_string()))?;
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            match std::fs::create_dir(path) {
                Ok(()) => return Ok(Self(path.to_path_buf())),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let age = std::fs::metadata(path)
                        .and_then(|meta| meta.modified())
                        .ok()
                        .and_then(|modified| modified.elapsed().ok());
                    if age.is_some_and(|age| age > stale) {
                        let _ = std::fs::remove_dir_all(path);
                        continue;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ModelAuthError::message(busy.to_string()));
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(_) => return Err(ModelAuthError::message(busy.to_string())),
            }
        }
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
