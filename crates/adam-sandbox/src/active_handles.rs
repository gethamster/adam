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

    #[tokio::test]
    async fn replaces_entry_for_same_key() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle(
            "docker",
            "s1",
            Arc::new(FakeHandle {
                shutdown_calls: calls.clone(),
                fail: false,
            }),
        );
        track_active_sandbox_handle(
            "docker",
            "s1",
            Arc::new(FakeHandle {
                shutdown_calls: calls.clone(),
                fail: false,
            }),
        );
        assert_eq!(count_active_sandbox_handles(), 1);
        clear_active_sandbox_handles_for_test();
    }

    #[tokio::test]
    async fn shutdown_drains_and_tolerates_failures() {
        let _guard = registry_test_lock().lock().await;
        clear_active_sandbox_handles_for_test();
        let calls = Arc::new(AtomicUsize::new(0));
        track_active_sandbox_handle(
            "docker",
            "s1",
            Arc::new(FakeHandle {
                shutdown_calls: calls.clone(),
                fail: true,
            }),
        );
        track_active_sandbox_handle(
            "process",
            "s2",
            Arc::new(FakeHandle {
                shutdown_calls: calls.clone(),
                fail: false,
            }),
        );
        assert_eq!(count_active_sandbox_handles(), 2);
        shutdown_active_sandbox_handles(None).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(count_active_sandbox_handles(), 0);
    }
}
