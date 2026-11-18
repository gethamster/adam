use super::*;

#[tokio::test]
#[ignore = "requires task-owned Docker/image; cancellation after actual lease, before network dispatch"]
async fn native_cancelled_channel_waiter_revokes_owned_lease_and_never_replays_fetch() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let state = Arc::new(Observed::default());
    state.mode.store(5, Ordering::SeqCst);
    state.counts.hold_fetch.store(true, Ordering::SeqCst);
    let (runtime, model) = runtime(state.clone(), Arc::new(bundles()), image).await;
    let bundle = runtime.bundle().await;
    let adapter =
        bundle.adapter_registry.adapters_by_kind["channel:checkout"].with_state(channel_state());
    let token = format!("github:native-cancel-{}", uuid::Uuid::new_v4());
    let outcome = std::panic::AssertUnwindSafe(async {
        let entered = state.counts.fetch_entered.notified();
        let mut input = RunInput::new(
            adapter,
            None,
            RunInputMessage {
                message: Some(UserContent::text("verify repository checkout")),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.continuation_token = Some(token.clone());
        input.channel_name = Some("checkout".into());
        let mut session = runtime.create_session(input).await;
        tokio::time::timeout(std::time::Duration::from_secs(15), entered)
            .await
            .expect("actual worker/private setup and overlay before held dispatch");
        assert_eq!(state.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.removals.load(Ordering::SeqCst), 0);
        assert_eq!(model.calls().len(), 0);
        assert!(admission(&state).await.is_err());
        // Cancel the waiter, not the retained owner. This is a real authored callback
        // drop before network dispatch, not a claim about inbox or in-flight HTTP abort.
        state.cancel_waiter.notify_one();
        let cancelled = session.next_turn().await;
        assert!(
            cancelled.iter().any(|event| event["type"] == "turn.failed"),
            "{cancelled:?}"
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while admission(&state).await.is_err() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("positive retained revocation/close/ACK after waiter cancellation");
        assert_eq!(state.counts.removals.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.closes.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.mutation_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(model.calls().len(), 0);
        state.mode.store(9, Ordering::SeqCst);
        state.counts.hold_fetch.store(false, Ordering::SeqCst);
        let next = send(&runtime, &mut session, &token).await;
        assert!(
            next.iter().any(|event| event["type"] == "turn.completed"),
            "{next:?}"
        );
        assert_eq!(model.calls().len(), 1);
        assert_eq!(state.mints.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.production_fetches.load(Ordering::SeqCst), 1);
        session.cancel().await;
    })
    .catch_unwind()
    .await;
    state.counts.hold_fetch.store(false, Ordering::SeqCst);
    let identity = state.session.lock().clone();
    if let Some(identity) = identity {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if operation::recover_session(&identity).await.is_ok()
                    && admission(&state).await.is_ok()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("settle actual cancelled worker before fixture shutdown");
        operation::retire_session(&identity);
    }
    let access = state.access.lock().clone();
    if let Some(access) = access {
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete exact cancellation source");
    }
    runtime.shutdown().await;
    assert!(
        outcome.is_ok(),
        "native cancellation assertions failed; exact resources retired"
    );
}
