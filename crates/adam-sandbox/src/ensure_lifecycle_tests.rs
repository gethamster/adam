//! Shutdown tracking through the actual installed access, including concurrent deletion.

use crate::active_handles::{
    clear_active_sandbox_handles_for_test, count_active_sandbox_handles, registry_test_lock,
    shutdown_active_sandbox_handles,
};

use super::*;

#[tokio::test]
async fn successful_owned_deletes_untrack_before_shutdown_even_after_stop() {
    let _guard = registry_test_lock().lock().await;
    for stopped in [false, true] {
        clear_active_sandbox_handles_for_test();
        let backend = Arc::new(MockBackend::default());
        let ended = ensure_sandbox_access(input(backend.clone()));
        let peer = ensure_sandbox_access(EnsureSandboxAccessInput {
            session_key: "live-peer".into(),
            ..input(backend.clone())
        });
        ended.get().await.unwrap();
        peer.get().await.unwrap();
        if stopped {
            ended.stop().await.unwrap();
        }
        assert_eq!(count_active_sandbox_handles(), 2);

        ended.delete(SandboxDeleteOptions::default()).await.unwrap();
        assert_eq!(count_active_sandbox_handles(), 1);
        assert_eq!(ended.snapshot().await, SandboxState::default());
        shutdown_active_sandbox_handles(None).await;

        let calls = backend.handles.lock();
        assert_eq!(backend.create_count(), 2);
        assert_eq!(calls[0].stop.load(Ordering::SeqCst), usize::from(stopped));
        assert_eq!(calls[0].delete.load(Ordering::SeqCst), 1);
        assert_eq!(calls[0].shutdown.load(Ordering::SeqCst), 0);
        assert_eq!(calls[1].shutdown.load(Ordering::SeqCst), 1);
        assert_eq!(count_active_sandbox_handles(), 0);
    }
}

#[tokio::test]
async fn failed_owned_deletion_preserves_state_and_shutdown_responsibility() {
    let _guard = registry_test_lock().lock().await;
    clear_active_sandbox_handles_for_test();
    let backend = Arc::new(MockBackend {
        fail_delete: true,
        ..Default::default()
    });
    let access = ensure_sandbox_access(input(backend.clone()));
    access.get().await.unwrap();
    access.capture_state().await.unwrap();
    let before = access.snapshot().await;

    assert!(
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .is_err()
    );
    assert_eq!(access.snapshot().await, before);
    assert_eq!(count_active_sandbox_handles(), 1);
    access.get().await.unwrap();
    assert_eq!(backend.create_count(), 1);
    shutdown_active_sandbox_handles(None).await;

    let calls = backend.handles.lock();
    assert_eq!(calls[0].delete.load(Ordering::SeqCst), 1);
    assert_eq!(calls[0].shutdown.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn borrowed_deletion_cannot_remove_the_owners_tracked_handle() {
    let _guard = registry_test_lock().lock().await;
    clear_active_sandbox_handles_for_test();
    let backend = Arc::new(MockBackend::default());
    let owner = ensure_sandbox_access(input(backend.clone()));
    owner.get().await.unwrap();
    let borrower = ensure_sandbox_access(EnsureSandboxAccessInput {
        owns_sandbox: false,
        ..input(backend.clone())
    });

    assert!(
        borrower
            .delete(SandboxDeleteOptions::default())
            .await
            .is_err()
    );
    assert_eq!(backend.create_count(), 1);
    assert_eq!(count_active_sandbox_handles(), 1);
    shutdown_active_sandbox_handles(None).await;

    let calls = backend.handles.lock();
    assert_eq!(calls[0].delete.load(Ordering::SeqCst), 0);
    assert_eq!(calls[0].shutdown.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn deleting_an_older_access_does_not_untrack_a_newer_handle_for_the_same_key() {
    let _guard = registry_test_lock().lock().await;
    clear_active_sandbox_handles_for_test();
    let gate = Arc::new(OperationGate {
        started: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let backend = Arc::new(MockBackend::default());
    *backend.delete_gate.lock() = Some(gate.clone());
    let old = ensure_sandbox_access(input(backend.clone()));
    old.get().await.unwrap();
    let deletion = old.delete(SandboxDeleteOptions::default());
    tokio::pin!(deletion);
    tokio::select! {
        biased;
        result = &mut deletion => panic!("delete unexpectedly finished: {result:?}"),
        () = gate.started.notified() => {}
    }
    let fresh = ensure_sandbox_access(input(backend.clone()));
    fresh.get().await.unwrap();
    assert_eq!(backend.create_count(), 2);

    gate.release.notify_one();
    deletion.await.unwrap();
    assert_eq!(count_active_sandbox_handles(), 1);
    shutdown_active_sandbox_handles(None).await;

    let calls = backend.handles.lock();
    assert_eq!(calls[0].shutdown.load(Ordering::SeqCst), 0);
    assert_eq!(calls[1].shutdown.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn access_waits_for_deletion_before_opening_its_next_handle() {
    let _guard = registry_test_lock().lock().await;
    clear_active_sandbox_handles_for_test();
    let gate = Arc::new(OperationGate {
        started: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let backend = Arc::new(MockBackend::default());
    *backend.delete_gate.lock() = Some(gate.clone());
    let access = ensure_sandbox_access(input(backend.clone()));
    access.get().await.unwrap();
    let deletion = access.delete(SandboxDeleteOptions::default());
    tokio::pin!(deletion);
    tokio::select! {
        biased;
        result = &mut deletion => panic!("delete unexpectedly finished: {result:?}"),
        () = gate.started.notified() => {}
    }
    let reopening = access.get();
    tokio::pin!(reopening);
    assert!(futures::poll!(&mut reopening).is_pending());
    assert_eq!(backend.create_count(), 1);

    gate.release.notify_one();
    deletion.await.unwrap();
    assert_eq!(count_active_sandbox_handles(), 0);
    reopening.await.unwrap();
    assert_eq!(backend.create_count(), 2);
    assert_eq!(count_active_sandbox_handles(), 1);
    shutdown_active_sandbox_handles(None).await;

    let calls = backend.handles.lock();
    assert_eq!(calls[0].shutdown.load(Ordering::SeqCst), 0);
    assert_eq!(calls[1].shutdown.load(Ordering::SeqCst), 1);
}
