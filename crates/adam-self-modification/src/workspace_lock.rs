//! Per-workspace serialization (`self-modification/workspace-lock.ts`).
//!
//! eve chains promises per workspace key. adam keeps a process-global map of fair
//! [`tokio::sync::Mutex`]es held by weak references, so a key's entry disappears once nothing
//! waits on it — the same "delete the tail when it is still ours" bookkeeping eve does by hand.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;

type WorkspaceTails = SyncMutex<HashMap<String, Weak<AsyncMutex<()>>>>;

static WORKSPACE_TAILS: LazyLock<WorkspaceTails> = LazyLock::new(|| SyncMutex::new(HashMap::new()));

fn tail_for(workspace_key: &str) -> Arc<AsyncMutex<()>> {
    let mut tails = WORKSPACE_TAILS.lock();
    if let Some(existing) = tails.get(workspace_key).and_then(Weak::upgrade) {
        return existing;
    }
    let created = Arc::new(AsyncMutex::new(()));
    tails.insert(workspace_key.to_string(), Arc::downgrade(&created));
    created
}

/// Serializes operations that require an exclusive view of one self-modification workspace. The
/// lock is released when `operation` finishes, including when it fails.
pub async fn with_self_modification_workspace_lock<T, F, Fut>(
    workspace_key: &str,
    operation: F,
) -> T
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    let tail = tail_for(workspace_key);
    let guard = tail.lock().await;
    let result = operation().await;
    drop(guard);
    // Drop the strong reference before pruning so a key nobody else holds leaves no entry behind.
    drop(tail);
    let mut tails = WORKSPACE_TAILS.lock();
    if tails
        .get(workspace_key)
        .is_some_and(|weak| weak.strong_count() == 0)
    {
        tails.remove(workspace_key);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc as StdArc;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn serializes_operations_for_the_same_workspace() {
        let events: StdArc<SyncMutex<Vec<&'static str>>> = StdArc::new(SyncMutex::new(Vec::new()));
        let (release_first, first_blocked) = oneshot::channel::<()>();

        let first_events = events.clone();
        let first = tokio::spawn(async move {
            with_self_modification_workspace_lock("sandbox-1", || async {
                first_events.lock().push("first:start");
                let _ = first_blocked.await;
                first_events.lock().push("first:end");
            })
            .await;
        });

        while events.lock().is_empty() {
            tokio::task::yield_now().await;
        }

        let second_events = events.clone();
        let second = tokio::spawn(async move {
            with_self_modification_workspace_lock("sandbox-1", || async {
                second_events.lock().push("second:start");
                second_events.lock().push("second:end");
            })
            .await;
        });

        tokio::task::yield_now().await;
        assert_eq!(events.lock().as_slice(), &["first:start"]);
        release_first.send(()).unwrap();
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(
            events.lock().as_slice(),
            &["first:start", "first:end", "second:start", "second:end"]
        );
    }

    #[tokio::test]
    async fn allows_operations_for_different_workspaces_to_overlap() {
        let started: StdArc<SyncMutex<Vec<&'static str>>> = StdArc::new(SyncMutex::new(Vec::new()));
        let (release, blocked) = oneshot::channel::<()>();

        let first_started = started.clone();
        let first = tokio::spawn(async move {
            with_self_modification_workspace_lock("sandbox-1", || async {
                first_started.lock().push("sandbox-1");
                let _ = blocked.await;
            })
            .await;
        });
        while started.lock().is_empty() {
            tokio::task::yield_now().await;
        }

        let second_started = started.clone();
        with_self_modification_workspace_lock("sandbox-2", || async {
            second_started.lock().push("sandbox-2");
        })
        .await;

        assert_eq!(started.lock().as_slice(), &["sandbox-1", "sandbox-2"]);
        release.send(()).unwrap();
        first.await.unwrap();
    }

    #[tokio::test]
    async fn releases_the_workspace_after_an_operation_fails() {
        let failed: Result<(), &str> =
            with_self_modification_workspace_lock("sandbox-failure", || async { Err("failed") })
                .await;
        assert_eq!(failed, Err("failed"));

        let recovered: Result<&str, &str> =
            with_self_modification_workspace_lock("sandbox-failure", || async { Ok("recovered") })
                .await;
        assert_eq!(recovered, Ok("recovered"));
    }
}
