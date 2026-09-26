//! Dev-run sandbox cleanup (`cli/dev/local-server-cleanup.ts`, tested by
//! `cli/dev/local-server-cleanup.test.ts`; the `stopDevelopmentSandboxResources` call in
//! `start-development-server.ts`'s close path). eve's three cases port name-matched below:
//! "records and removes the current run intent" (`records_and_removes_the_current_run_intent`),
//! "reconciles stale run intents" (`reconciles_stale_run_intents`), and "leaves intents owned by
//! live instances untouched" (`leaves_intents_owned_by_live_instances_untouched`).
//!
//! Each `adam dev` run mints a fresh run id ([`DevSandboxRun::mint`], eve's
//! `createDevelopmentSandboxRunId`), hands it to every worker generation through
//! `EVE_DEVELOPMENT_SANDBOX_RUN_ID` (so the Docker backend tags the containers it starts), and
//! records a cleanup intent `<appRoot>/.adam/dev-cleanup-intent.<runId>.json` holding its own pid.
//! On an orderly exit the run stops its containers and removes the intent. If the supervisor
//! crashed instead, the intent survives with a dead owner pid, and the next `adam dev` in the same
//! app ([`reconcile_cleanup_intents`]) stops that run's containers and removes the intent.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use adam_tui::dev_host::CapturedOutputSender;
use adam_tui::terminal_renderer::CapturedOutputSource;
use serde::{Deserialize, Serialize};

const PREFIX: &str = "dev-cleanup-intent.";
const SUFFIX: &str = ".json";

/// The on-disk intent record (`{"ownerPid":…,"runId":…}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CleanupIntent {
    pub owner_pid: u32,
    pub run_id: String,
}

fn intents_directory(app_root: &Path) -> PathBuf {
    app_root.join(".adam")
}

/// The intent file for one run.
pub fn cleanup_intent_path(app_root: &Path, run_id: &str) -> PathBuf {
    intents_directory(app_root).join(format!("{PREFIX}{run_id}{SUFFIX}"))
}

/// Writes the current run's intent (`recordCleanupIntent`); returns its path, which the caller
/// removes with [`remove_cleanup_intent`] once the run's resources are stopped.
pub fn record_cleanup_intent(app_root: &Path, intent: &CleanupIntent) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(intents_directory(app_root))?;
    let path = cleanup_intent_path(app_root, &intent.run_id);
    let mut body = serde_json::to_string(intent).map_err(std::io::Error::other)?;
    body.push('\n');
    std::fs::write(&path, body)?;
    Ok(path)
}

/// Removes an intent file, ignoring one that is already gone (`rm(path, { force: true })`).
pub fn remove_cleanup_intent(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// The future one [`StopRunResources`] call returns.
pub type StopFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Stops one dev run's sandbox resources (the `stopDevelopmentSandboxResources` seam).
pub type StopRunResources<'a> = &'a (dyn Fn(String) -> StopFuture + Send + Sync);

/// Stops the resources of every recorded run whose owner process is gone, then removes its intent
/// (`reconcileCleanupIntents`). Intents owned by a live process, and unreadable or malformed
/// ones, are left untouched. Returns the reconciled run ids.
pub async fn reconcile_cleanup_intents(
    app_root: &Path,
    is_process_alive: &(dyn Fn(u32) -> bool + Send + Sync),
    stop: StopRunResources<'_>,
) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(intents_directory(app_root)) else {
        return Vec::new();
    };
    let mut stale = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with(PREFIX) || !name.ends_with(SUFFIX) {
            continue;
        }
        let path = entry.path();
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(intent) = serde_json::from_str::<CleanupIntent>(&text) else {
            continue;
        };
        if intent.owner_pid == 0 || is_process_alive(intent.owner_pid) {
            continue;
        }
        stale.push((path, intent.run_id));
    }
    let reconciled =
        futures::future::join_all(stale.into_iter().map(|(path, run_id)| async move {
            stop(run_id.clone()).await;
            remove_cleanup_intent(&path).ok().map(|()| run_id)
        }))
        .await;
    reconciled.into_iter().flatten().collect()
}

/// Whether a process with `pid` exists (`process.kill(pid, 0)`; `EPERM` means it exists under
/// another user). Off Unix every owner is treated as alive, so nothing is reconciled.
pub fn is_process_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        // SAFETY: signal 0 performs only the existence/permission check; no signal is sent.
        if unsafe { libc::kill(pid, 0) } == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

/// Where the run's `[dev]` messages go: stderr until the TUI attaches its captured-output feed
/// ([`DevSandboxRun::attach_output`]), then that feed (so a background prune or reconcile failure
/// is painted as captured output instead of tearing through the TUI), and stderr again once the
/// TUI has gone away.
#[derive(Clone, Default)]
pub struct DevLog(Arc<parking_lot::Mutex<Option<CapturedOutputSender>>>);

impl DevLog {
    /// Writes one `[dev]`-prefixed line.
    pub fn line(&self, message: &str) {
        let line = format!("[dev] {message}");
        if let Some(sender) = self.0.lock().as_ref()
            && sender.send(CapturedOutputSource::Stderr, format!("{line}\n"))
        {
            return;
        }
        eprintln!("{line}");
    }

    fn attach(&self, sender: CapturedOutputSender) {
        *self.0.lock() = Some(sender);
    }
}

/// Stops the Docker containers one dev run started, logging failures through `log`.
fn stop_run_resources(app_root: PathBuf, log: DevLog) -> impl Fn(String) -> StopFuture {
    move |run_id: String| {
        let app_root = app_root.to_string_lossy().into_owned();
        let log = log.clone();
        Box::pin(async move {
            let log = |message: &str| log.line(message);
            adam_sandbox_docker::development::stop_development_sandbox_resources(
                adam_sandbox_docker::development::StopDevelopmentSandboxResourcesInput {
                    app_root: &app_root,
                    dev_run_id: &run_id,
                    log: Some(&log),
                },
            )
            .await;
        })
    }
}

/// One `adam dev` run's sandbox bookkeeping.
pub struct DevSandboxRun {
    app_root: PathBuf,
    run_id: String,
    intent_path: Option<PathBuf>,
    log: DevLog,
}

impl DevSandboxRun {
    /// Mints the run id (`createDevelopmentSandboxRunId`) and, in the background, reconciles
    /// crashed runs' intents and prunes stale template images and directories (eve's
    /// `reconcileCleanupIntents` / `pruneLocalSandboxTemplatesInBackground`, neither of which
    /// delays startup).
    pub fn mint(app_root: &Path) -> Self {
        let run = Self {
            app_root: app_root.to_path_buf(),
            run_id: uuid::Uuid::new_v4().to_string(),
            intent_path: None,
            log: DevLog::default(),
        };
        let background_root = run.app_root.clone();
        let log = run.log.clone();
        tokio::spawn(async move {
            let stop = stop_run_resources(background_root.clone(), log.clone());
            reconcile_cleanup_intents(&background_root, &is_process_alive, &stop).await;
            let root = background_root.to_string_lossy().into_owned();
            if let Err(error) =
                adam_sandbox_docker::development::prune_local_sandbox_templates(&root).await
            {
                log.line(&format!(
                    "failed to prune stale local sandbox templates: {error}"
                ));
            }
            // The shell and process backends' template directories (eve's
            // `pruneJustBashSandboxTemplates`).
            if let Err(error) =
                adam_sandbox::local_template_prune::prune_local_template_directories(
                    &root,
                    Default::default(),
                )
                .await
            {
                log.line(&format!(
                    "failed to prune stale local sandbox templates: {error}"
                ));
            }
        });
        run
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// The worker environment entry carrying the run id.
    pub fn worker_env(&self) -> (String, String) {
        (
            adam_sandbox_docker::development::DEVELOPMENT_SANDBOX_RUN_ID_ENV.to_string(),
            self.run_id.clone(),
        )
    }

    /// Records this run's cleanup intent once the dev server is up (`recordCleanupIntent`).
    pub fn record_intent(&mut self) {
        let intent = CleanupIntent {
            owner_pid: std::process::id(),
            run_id: self.run_id.clone(),
        };
        match record_cleanup_intent(&self.app_root, &intent) {
            Ok(path) => self.intent_path = Some(path),
            Err(error) => self
                .log
                .line(&format!("failed to record sandbox cleanup intent: {error}")),
        }
    }

    /// Routes this run's `[dev]` messages into the TUI's captured output from now on.
    pub fn attach_output(&self, sender: CapturedOutputSender) {
        self.log.attach(sender);
    }

    /// Stops this run's sandbox containers, then removes its intent.
    pub async fn finish(self) {
        stop_run_resources(self.app_root.clone(), self.log.clone())(self.run_id.clone()).await;
        if let Some(path) = &self.intent_path {
            remove_cleanup_intent(path).ok();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use std::sync::Arc;

    #[tokio::test]
    async fn dev_log_feeds_the_attached_tui_output_as_stderr() {
        let (sender, feed) = adam_tui::dev_host::CapturedOutputFeed::channel();
        let log = DevLog::default();
        log.attach(sender);
        log.line("failed to prune stale local sandbox templates: boom");
        let mut receiver = feed.take().expect("feed attached");
        let (source, text) = receiver.recv().await.expect("one chunk");
        assert_eq!(source, CapturedOutputSource::Stderr);
        assert_eq!(
            text,
            "[dev] failed to prune stale local sandbox templates: boom\n"
        );
        drop(receiver);
        // Once the TUI is gone the line falls back to stderr instead of being lost.
        log.line("still reported");
    }

    fn recorder() -> (
        Arc<Mutex<Vec<String>>>,
        impl Fn(String) -> StopFuture + Send + Sync,
    ) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let sink = calls.clone();
        (calls, move |run_id: String| {
            let sink = sink.clone();
            Box::pin(async move { sink.lock().push(run_id) }) as Pin<Box<_>>
        })
    }

    #[test]
    fn records_and_removes_the_current_run_intent() {
        let dir = tempfile::tempdir().unwrap();
        let intent = CleanupIntent {
            owner_pid: 123,
            run_id: "run-1".into(),
        };
        let path = record_cleanup_intent(dir.path(), &intent).unwrap();
        assert_eq!(path, dir.path().join(".adam/dev-cleanup-intent.run-1.json"));
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"ownerPid\":123,\"runId\":\"run-1\"}\n"
        );
        remove_cleanup_intent(&path).unwrap();
        assert!(!path.exists());
        remove_cleanup_intent(&path).unwrap();
    }

    #[tokio::test]
    async fn reconciles_stale_run_intents() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_cleanup_intent(
            dir.path(),
            &CleanupIntent {
                owner_pid: 123,
                run_id: "stale-run".into(),
            },
        )
        .unwrap();
        let (calls, stop) = recorder();
        let reconciled = reconcile_cleanup_intents(dir.path(), &|_| false, &stop).await;
        assert_eq!(reconciled, ["stale-run"]);
        assert_eq!(*calls.lock(), ["stale-run"]);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn leaves_intents_owned_by_live_instances_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_cleanup_intent(
            dir.path(),
            &CleanupIntent {
                owner_pid: 123,
                run_id: "live-run".into(),
            },
        )
        .unwrap();
        let (calls, stop) = recorder();
        assert!(
            reconcile_cleanup_intents(dir.path(), &|_| true, &stop)
                .await
                .is_empty()
        );
        assert!(calls.lock().is_empty());
        assert!(path.exists());
    }

    #[tokio::test]
    async fn skips_malformed_and_unrelated_files() {
        let dir = tempfile::tempdir().unwrap();
        let adam = dir.path().join(".adam");
        std::fs::create_dir_all(&adam).unwrap();
        std::fs::write(adam.join("dev-cleanup-intent.bad.json"), "not json").unwrap();
        std::fs::write(
            adam.join("dev-cleanup-intent.zero.json"),
            "{\"ownerPid\":0,\"runId\":\"zero\"}",
        )
        .unwrap();
        std::fs::write(adam.join("other.json"), "{\"ownerPid\":5,\"runId\":\"x\"}").unwrap();
        let (calls, stop) = recorder();
        reconcile_cleanup_intents(dir.path(), &|_| false, &stop).await;
        assert!(calls.lock().is_empty());
        assert!(adam.join("dev-cleanup-intent.bad.json").exists());
    }

    #[tokio::test]
    async fn a_missing_intents_directory_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let (calls, stop) = recorder();
        assert!(
            reconcile_cleanup_intents(dir.path(), &|_| false, &stop)
                .await
                .is_empty()
        );
        assert!(calls.lock().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn detects_live_and_dead_processes() {
        assert!(is_process_alive(std::process::id()));
        // pid_t overflow is never a live process.
        assert!(!is_process_alive(u32::MAX));
    }
}
