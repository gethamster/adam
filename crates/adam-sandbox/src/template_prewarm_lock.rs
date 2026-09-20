//! Cross-process advisory lock guarding sandbox template prewarm
//! (`execution/sandbox/template-prewarm-lock.ts`).
//!
//! Uses an atomic `mkdir` as the lock primitive (works identically on every OS `std`/`tokio`
//! support, unlike an flock-based scheme): the first process to create the lock directory owns
//! it, writes an `owner.json` marker, and removes the directory when it releases the lock. A
//! waiter polls until the directory disappears, and reclaims (removes) a lock whose `owner.json`
//! is older than the staleness threshold, in case the owning process crashed.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use adam_definitions::sandbox::SandboxLogFn;
use adam_definitions::{BoxError, BoxFuture};

const LOCK_POLL: Duration = Duration::from_millis(250);
const LOCK_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const STALE_LOCK: Duration = Duration::from_secs(30 * 60);

/// Injected clock/sleep so this module never calls `SystemTime::now()` or `tokio::time::sleep`
/// directly (clippy.toml `disallowed-methods`).
pub trait PrewarmLockClock: Send + Sync {
    fn now(&self) -> SystemTime;
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

/// The real wall clock and `tokio::time::sleep`. The one adapter in this module allowed to call
/// the otherwise-disallowed time methods.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioPrewarmLockClock;

#[allow(clippy::disallowed_methods)]
impl PrewarmLockClock for TokioPrewarmLockClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

pub struct SandboxTemplatePrewarmLockInput<'a> {
    pub app_root: &'a str,
    pub backend_name: &'a str,
    pub template_key: &'a str,
    pub log: Option<SandboxLogFn>,
}

/// The directory under which per-template lock directories live.
pub fn resolve_sandbox_cache_directory(app_root: &str) -> PathBuf {
    Path::new(app_root)
        .join(".adam")
        .join("cache")
        .join("sandbox")
}

fn resolve_lock_path(input: &SandboxTemplatePrewarmLockInput<'_>) -> PathBuf {
    resolve_sandbox_cache_directory(input.app_root)
        .join("template-locks")
        .join(input.backend_name)
        .join(format!("{}.lock", input.template_key))
}

/// Waits until no other process holds the prewarm lock for this template, without acquiring it.
/// Used before opening a session from a template that might still be mid-prewarm.
pub async fn wait_for_sandbox_template_prewarm_lock(
    input: SandboxTemplatePrewarmLockInput<'_>,
    clock: &dyn PrewarmLockClock,
) -> Result<(), BoxError> {
    let lock_path = resolve_lock_path(&input);
    let started_at = clock.now();
    let mut next_log_at = started_at + Duration::from_secs(10);
    loop {
        if tokio::fs::metadata(&lock_path).await.is_err() {
            return Ok(());
        }
        let now = clock.now();
        if let Some(log) = &input.log
            && now >= next_log_at
        {
            let elapsed = now.duration_since(started_at).unwrap_or_default().as_secs();
            log(&if elapsed == 0 {
                "waiting for sandbox template prewarm to finish".to_string()
            } else {
                format!("waiting for sandbox template prewarm to finish ({elapsed}s elapsed)")
            });
            next_log_at = now + Duration::from_secs(10);
        }
        wait_for_existing_lock(&lock_path, started_at, clock, input.log.as_ref()).await?;
    }
}

/// Acquires the prewarm lock, runs `callback`, then releases the lock (even on failure).
pub async fn with_sandbox_template_prewarm_lock<T, F, Fut>(
    input: SandboxTemplatePrewarmLockInput<'_>,
    clock: &dyn PrewarmLockClock,
    callback: F,
) -> Result<T, BoxError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, BoxError>>,
{
    let lock_path = resolve_lock_path(&input);
    acquire_lock(&lock_path, clock, input.log.as_ref()).await?;
    let result = callback().await;
    let _ = tokio::fs::remove_dir_all(&lock_path).await;
    result
}

async fn acquire_lock(
    lock_path: &Path,
    clock: &dyn PrewarmLockClock,
    log: Option<&SandboxLogFn>,
) -> Result<(), BoxError> {
    let started_at = clock.now();
    loop {
        if let Some(parent) = lock_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        match tokio::fs::create_dir(lock_path).await {
            Ok(()) => {
                let owner = serde_json::json!({
                    "pid": std::process::id(),
                    "createdAt": format_system_time(clock.now()),
                });
                tokio::fs::write(lock_path.join("owner.json"), format!("{owner}\n")).await?;
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                wait_for_existing_lock(lock_path, started_at, clock, log).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn wait_for_existing_lock(
    lock_path: &Path,
    started_at: SystemTime,
    clock: &dyn PrewarmLockClock,
    log: Option<&SandboxLogFn>,
) -> Result<(), BoxError> {
    let metadata = match tokio::fs::metadata(lock_path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };

    let modified = metadata.modified().unwrap_or(started_at);
    let lock_age = clock.now().duration_since(modified).unwrap_or_default();
    if lock_age > STALE_LOCK {
        if let Some(log) = log {
            log("removing stale sandbox template prewarm lock");
        }
        let _ = tokio::fs::remove_dir_all(lock_path).await;
        return Ok(());
    }

    let elapsed = clock.now().duration_since(started_at).unwrap_or_default();
    if elapsed > LOCK_TIMEOUT {
        return Err(format!(
            "Timed out waiting for sandbox template prewarm lock \"{}\" after {}ms.",
            lock_path.display(),
            LOCK_TIMEOUT.as_millis()
        )
        .into());
    }

    clock.sleep(LOCK_POLL).await;
    Ok(())
}

fn format_system_time(time: SystemTime) -> String {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(duration) => format!("{}", duration.as_millis()),
        Err(_) => "0".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A clock advanced manually so tests never depend on real wall-clock time.
    struct FakeClock {
        millis: AtomicU64,
    }
    impl PrewarmLockClock for FakeClock {
        fn now(&self) -> SystemTime {
            SystemTime::UNIX_EPOCH + Duration::from_millis(self.millis.load(Ordering::SeqCst))
        }
        fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
            self.millis
                .fetch_add(duration.as_millis() as u64, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn acquires_and_releases_lock() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap();
        let clock = TokioPrewarmLockClock;
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran2 = ran.clone();
        with_sandbox_template_prewarm_lock(
            SandboxTemplatePrewarmLockInput {
                app_root,
                backend_name: "docker",
                template_key: "tpl-1",
                log: None,
            },
            &clock,
            || async move {
                ran2.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(ran.load(Ordering::SeqCst));

        let lock_path = resolve_sandbox_cache_directory(app_root)
            .join("template-locks")
            .join("docker")
            .join("tpl-1.lock");
        assert!(!lock_path.exists());
    }

    #[tokio::test]
    async fn wait_returns_immediately_when_no_lock_exists() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap();
        let clock = TokioPrewarmLockClock;
        wait_for_sandbox_template_prewarm_lock(
            SandboxTemplatePrewarmLockInput {
                app_root,
                backend_name: "docker",
                template_key: "tpl-none",
                log: None,
            },
            &clock,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn reclaims_a_stale_lock() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap();
        let lock_path = resolve_sandbox_cache_directory(app_root)
            .join("template-locks")
            .join("docker")
            .join("tpl-stale.lock");
        tokio::fs::create_dir_all(&lock_path).await.unwrap();
        // Backdate the lock directory's mtime past the staleness threshold. Goes through the
        // injected clock (not `SystemTime::now()` directly), which is the one adapter this
        // module allows to call it.
        let stale_time = filetime::FileTime::from_system_time(
            TokioPrewarmLockClock.now() - Duration::from_secs(31 * 60),
        );
        filetime::set_file_mtime(&lock_path, stale_time).unwrap();

        let clock = TokioPrewarmLockClock;
        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran2 = ran.clone();
        with_sandbox_template_prewarm_lock(
            SandboxTemplatePrewarmLockInput {
                app_root,
                backend_name: "docker",
                template_key: "tpl-stale",
                log: None,
            },
            &clock,
            || async move {
                ran2.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(ran.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn waiter_times_out_on_a_lock_that_never_clears() {
        let dir = tempfile::tempdir().unwrap();
        let app_root = dir.path().to_str().unwrap();
        let lock_path = resolve_sandbox_cache_directory(app_root)
            .join("template-locks")
            .join("docker")
            .join("tpl-busy.lock");
        tokio::fs::create_dir_all(&lock_path).await.unwrap();

        let clock = FakeClock {
            millis: AtomicU64::new(0),
        };
        let result = wait_for_sandbox_template_prewarm_lock(
            SandboxTemplatePrewarmLockInput {
                app_root,
                backend_name: "docker",
                template_key: "tpl-busy",
                log: None,
            },
            &clock,
        )
        .await;
        assert!(result.is_err());
    }
}
