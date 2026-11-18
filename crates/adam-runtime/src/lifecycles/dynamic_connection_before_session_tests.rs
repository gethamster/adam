// Included only inside the owning existing cfg(test) module; reuses its exact fixtures.
#[tokio::test]
async fn rehydrate_before_session_start_invokes_no_resolver_or_registry() {
    let ctx = test_context();
    let registry = Arc::new(RecordingRegistry::default());
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = count.clone();
    let resolver = connection_resolver("accounts", move |_| {
        observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(DynamicConnectionResult::None)
    });
    let bound = bind_dynamic_connections(vec![resolver], Some(registry.clone()));
    bound.rehydrate(&ctx).await.unwrap();
    bound.rehydrate(&ctx).await.unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(registry.calls.lock().is_empty());
}
