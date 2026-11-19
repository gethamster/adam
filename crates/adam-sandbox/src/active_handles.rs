//! Process-level registry of live sandbox backend handles, keyed by backend name and session
//! key so repeated `create` calls for the same session replace rather than accumulate entries
//! (`execution/sandbox/active-handles.ts`).
//!
//! [`ensure_sandbox_access`](crate::ensure::ensure_sandbox_access) registers every handle it
//! opens; the server shutdown path drains the registry so no sandbox compute outlives the adam
//! server process.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::sandbox::SandboxBackendHandle;
use parking_lot::Mutex;

type Registry = Mutex<HashMap<String, Arc<dyn SandboxBackendHandle>>>;
static ACTIVE_SANDBOX_HANDLES: LazyLock<Registry> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn active_sandbox_handle_key(backend_name: &str, session_key: &str) -> String {
    format!("{backend_name}\0{session_key}")
}

/// Registers a live sandbox handle for shutdown tracking. A handle registered later for the
/// same backend and session key replaces the previous entry.
pub fn track_active_sandbox_handle(
    backend_name: &str,
    session_key: &str,
    handle: Arc<dyn SandboxBackendHandle>,
) {
    ACTIVE_SANDBOX_HANDLES
        .lock()
        .insert(active_sandbox_handle_key(backend_name, session_key), handle);
}

/// Releases shutdown responsibility only for the handle whose lifecycle ended. A later
/// registration for the same backend and session must remain tracked.
pub fn untrack_active_sandbox_handle(
    backend_name: &str,
    session_key: &str,
    handle: &Arc<dyn SandboxBackendHandle>,
) {
    let key = active_sandbox_handle_key(backend_name, session_key);
    let mut registry = ACTIVE_SANDBOX_HANDLES.lock();
    if registry
        .get(&key)
        .is_some_and(|tracked| Arc::ptr_eq(tracked, handle))
    {
        registry.remove(&key);
    }
}

/// Snapshots the current registration; callers must verify captured identity before untracking.
pub fn active_sandbox_handle(
    backend_name: &str,
    session_key: &str,
) -> Option<Arc<dyn SandboxBackendHandle>> {
    ACTIVE_SANDBOX_HANDLES
        .lock()
        .get(&active_sandbox_handle_key(backend_name, session_key))
        .cloned()
}

/// Stops every tracked sandbox by calling `shutdown()` on each handle in parallel, then clears
/// the registry. Failures are logged and never propagated so one misbehaving sandbox cannot
/// block server shutdown.
pub async fn shutdown_active_sandbox_handles(log: Option<&(dyn Fn(&str) + Send + Sync)>) {
    let entries: Vec<(String, Arc<dyn SandboxBackendHandle>)> = {
        let mut guard = ACTIVE_SANDBOX_HANDLES.lock();
        guard.drain().collect()
    };

    let results = futures::future::join_all(
        entries
            .iter()
            .map(|(_, handle)| async move { handle.shutdown().await }),
    )
    .await;

    for ((key, _), result) in entries.iter().zip(results) {
        if let Err(error) = result
            && let Some(log) = log
        {
            log(&format!("failed to shut down sandbox \"{key}\": {error}"));
        }
    }
}

/// The number of tracked handles. Exposed for tests and logging.
pub fn count_active_sandbox_handles() -> usize {
    ACTIVE_SANDBOX_HANDLES.lock().len()
}

/// Clears the registry (tests only).
pub fn clear_active_sandbox_handles_for_test() {
    ACTIVE_SANDBOX_HANDLES.lock().clear();
}

/// Serializes every test across this crate that touches the process-wide registry (directly, or
/// indirectly through [`crate::ensure::ensure_sandbox_access`], which tracks every handle it
/// creates) so `cargo test`'s default parallel test threads don't observe each other's entries.
/// An async-aware mutex so the guard can stay held across a test body's `.await` points.
#[cfg(test)]
pub(crate) fn registry_test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    &LOCK
}

/// Ports eve `execution/sandbox/active-handles.test.ts`'s `describe("shutdownActiveSandboxHandles")`:
/// "shuts down every tracked handle and clears the registry", "replaces the tracked handle when
/// the same session is reopened", "tracks the same session key on different providers separately"
/// (adam: backends), and "logs a failed shutdown and still shuts down the remaining handles".
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_definitions::BoxFuture;
    use adam_definitions::sandbox::{SandboxDeleteOptions, SandboxSession};

    use super::*;

    struct FakeHandle {
        shutdown_calls: Arc<AtomicUsize>,
        fail: bool,
    }

    impl SandboxBackendHandle for FakeHandle {
        fn session(&self) -> Arc<dyn SandboxSession> {
            unimplemented!()
        }
        fn use_session(
            &self,
            _options: Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, adam_definitions::BoxError>> {
            unimplemented!()
        }
        fn capture_state(
            &self,
        ) -> BoxFuture<
            '_,
            Result<
                adam_definitions::sandbox::SandboxBackendSessionState,
                adam_definitions::BoxError,
            >,
        > {
            unimplemented!()
        }
        fn delete(
            &self,
            _options: SandboxDeleteOptions,
        ) -> BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
            unimplemented!()
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
            unimplemented!()
        }
        fn shutdown(&self) -> BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
            Box::pin(async move {
                self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
                if self.fail {
                    Err("boom".into())
                } else {
                    Ok(())
                }
            })
        }
    }

    fn handle(calls: &Arc<AtomicUsize>, fail: bool) -> Arc<FakeHandle> {
        Arc::new(FakeHandle {
            shutdown_calls: calls.clone(),
            fail,
        })
    }

    #[tokio::test]
    async fn shuts_down_every_tracked_handle_and_clears_the_registry() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle("docker", "session-1", handle(&first_calls, false));
        track_active_sandbox_handle("docker", "session-2", handle(&second_calls, false));

        shutdown_active_sandbox_handles(None).await;

        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        assert_eq!(count_active_sandbox_handles(), 0);
    }

    #[tokio::test]
    async fn replaces_the_tracked_handle_when_the_same_session_is_reopened() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let stale_calls = Arc::new(AtomicUsize::new(0));
        let fresh_calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle("docker", "session-1", handle(&stale_calls, false));
        track_active_sandbox_handle("docker", "session-1", handle(&fresh_calls, false));

        assert_eq!(count_active_sandbox_handles(), 1);
        shutdown_active_sandbox_handles(None).await;

        assert_eq!(stale_calls.load(Ordering::SeqCst), 0);
        assert_eq!(fresh_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tracks_the_same_session_key_on_different_backends_separately() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let docker_calls = Arc::new(AtomicUsize::new(0));
        let vercel_calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle("docker", "session-1", handle(&docker_calls, false));
        track_active_sandbox_handle("vercel", "session-1", handle(&vercel_calls, false));

        shutdown_active_sandbox_handles(None).await;

        assert_eq!(docker_calls.load(Ordering::SeqCst), 1);
        assert_eq!(vercel_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn untracking_only_removes_the_expected_backend_session_handle() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let ended_calls = Arc::new(AtomicUsize::new(0));
        let peer_calls = Arc::new(AtomicUsize::new(0));
        let other_backend_calls = Arc::new(AtomicUsize::new(0));
        let ended: Arc<dyn SandboxBackendHandle> = handle(&ended_calls, false);
        let peer: Arc<dyn SandboxBackendHandle> = handle(&peer_calls, false);
        track_active_sandbox_handle("docker", "session-1", ended.clone());
        track_active_sandbox_handle("docker", "session-2", peer.clone());
        track_active_sandbox_handle("other", "session-1", handle(&other_backend_calls, false));

        untrack_active_sandbox_handle("docker", "session-1", &peer);
        assert_eq!(count_active_sandbox_handles(), 3);
        untrack_active_sandbox_handle("docker", "session-1", &ended);
        assert_eq!(count_active_sandbox_handles(), 2);
        shutdown_active_sandbox_handles(None).await;

        assert_eq!(ended_calls.load(Ordering::SeqCst), 0);
        assert_eq!(peer_calls.load(Ordering::SeqCst), 1);
        assert_eq!(other_backend_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn logs_a_failed_shutdown_and_still_shuts_down_the_remaining_handles() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let failing_calls = Arc::new(AtomicUsize::new(0));
        let healthy_calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle("docker", "session-1", handle(&failing_calls, true));
        track_active_sandbox_handle("docker", "session-2", handle(&healthy_calls, false));
        let logged = Arc::new(Mutex::new(Vec::<String>::new()));
        let logged_for_closure = logged.clone();
        let log: &(dyn Fn(&str) + Send + Sync) =
            &move |message: &str| logged_for_closure.lock().push(message.to_string());

        shutdown_active_sandbox_handles(Some(log)).await;

        assert_eq!(healthy_calls.load(Ordering::SeqCst), 1);
        assert!(
            logged.lock().iter().any(|message| message.contains("boom")),
            "expected a log message mentioning the shutdown error, got {:?}",
            logged.lock()
        );
    }
}
