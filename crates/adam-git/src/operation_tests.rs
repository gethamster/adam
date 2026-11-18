use super::*;
use adam_definitions::{
    BoxFuture,
    sandbox::{
        SandboxBackend, SandboxBackendCreateInput, SandboxBackendRuntimeContext, SandboxSession,
    },
};
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
struct TestLease {
    id: String,
    acks: AtomicUsize,
    fail: AtomicBool,
}
impl ToolCompletionLease for TestLease {
    fn id(&self) -> &str {
        &self.id
    }
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            if self.fail.load(Ordering::SeqCst) {
                return Err("durable acknowledgement unavailable".into());
            }
            self.acks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

struct TestHandle {
    session: Arc<dyn SandboxSession>,
    closes: AtomicUsize,
    fail: AtomicBool,
    closed: tokio::sync::Notify,
}
impl SandboxCredentialCommandSession for TestHandle {
    fn parent_scope_id(&self) -> &str {
        "unit-parent"
    }
    fn control_path(&self) -> &str {
        "/unit-private-control"
    }
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            self.closes.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err("private provider failure that must not escape".into());
            }
            self.closed.notify_one();
            Ok(())
        })
    }
}

async fn fixture(
    session_id: &str,
) -> (
    Arc<Operation>,
    OperationGuard,
    Arc<TestHandle>,
    Arc<TestLease>,
) {
    let backend = adam_test_runtime::MemorySandboxBackend::new();
    let session = backend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: Uuid::new_v4().to_string(),
            existing_metadata: None,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: "/unit".into(),
            },
        })
        .await
        .unwrap()
        .session();
    let handle = Arc::new(TestHandle {
        session,
        closes: AtomicUsize::new(0),
        fail: AtomicBool::new(false),
        closed: Default::default(),
    });
    let lease = Arc::new(TestLease {
        id: Uuid::new_v4().to_string(),
        acks: AtomicUsize::new(0),
        fail: AtomicBool::new(false),
    });
    let (operation, guard) = Operation::register(
        handle.clone(),
        lease.clone(),
        session_id,
        "mount__github__gh",
        CancelToken::new(),
    )
    .unwrap();
    (operation, guard, handle, lease)
}

#[tokio::test]
async fn failed_exact_close_retains_pending_capability_and_guard_retries_without_other_sessions() {
    let session = Uuid::new_v4().to_string();
    let (operation, _guard, handle, lease) = fixture(&session).await;
    let (other, other_guard, other_handle, other_lease) = fixture("different-session").await;
    handle.fail.store(true, Ordering::SeqCst);
    let error = operation.clone().close().await.unwrap_err();
    assert!(crate::credential_boundary::is_cleanup_boundary(
        error.as_ref()
    ));
    assert!(!error.to_string().contains("private provider failure"));
    assert_eq!(lease.acks.load(Ordering::SeqCst), 0);
    assert!(OPERATIONS.lock().contains_key(lease.id()));
    handle.fail.store(false, Ordering::SeqCst);
    recover_session(&session).await.unwrap();
    assert_eq!(lease.acks.load(Ordering::SeqCst), 1);
    assert!(!OPERATIONS.lock().contains_key(lease.id()));
    assert_eq!(other_handle.closes.load(Ordering::SeqCst), 0);
    assert_eq!(other_lease.acks.load(Ordering::SeqCst), 0);
    other.close().await.unwrap();
    drop(other_guard);
}

#[tokio::test]
async fn durable_ack_failure_retries_the_same_capability_after_known_close() {
    let session = Uuid::new_v4().to_string();
    let (operation, _guard, handle, lease) = fixture(&session).await;
    lease.fail.store(true, Ordering::SeqCst);
    assert!(operation.clone().close().await.is_err());
    assert_eq!(handle.closes.load(Ordering::SeqCst), 1);
    assert_eq!(lease.acks.load(Ordering::SeqCst), 0);
    lease.fail.store(false, Ordering::SeqCst);
    recover_session(&session).await.unwrap();
    assert_eq!(lease.acks.load(Ordering::SeqCst), 1);
}

// This unit fixture bounds a live cleanup task, outside workflow replay.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn dropping_pre_command_owner_keeps_an_owned_cleanup_task() {
    let session = Uuid::new_v4().to_string();
    let (_operation, guard, handle, lease) = fixture(&session).await;
    let closed = handle.closed.notified();
    drop(guard);
    tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .unwrap();
    // Await the same exact resource once more so the acknowledgement is observed too.
    recover_session(&session).await.unwrap();
    assert_eq!(lease.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recovery_never_interrupts_a_live_actor_even_after_cancellation() {
    let session = Uuid::new_v4().to_string();
    let (operation, _guard, handle, lease) = fixture(&session).await;
    assert!(recover_session(&session).await.is_err());
    assert_eq!(handle.closes.load(Ordering::SeqCst), 0);
    assert_eq!(lease.acks.load(Ordering::SeqCst), 0);
    operation.abort.cancel();
    assert!(recover_session(&session).await.is_err());
    assert_eq!(handle.closes.load(Ordering::SeqCst), 0);
    assert_eq!(lease.acks.load(Ordering::SeqCst), 0);
    operation.close().await.unwrap();
}
