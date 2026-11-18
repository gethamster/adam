//! Actual built-in callback qualification; private seed/apply success is a separate proof.
use super::*;

#[tokio::test]
#[ignore = "requires task-owned Docker/image and read-only fixed github.com request with synthetic invalid token"]
async fn native_default_checkout_401_cleans_before_model_and_never_mutates() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let state = Arc::new(Observed::default());
    state.mode.store(6, Ordering::SeqCst);
    let (runtime, model) = runtime(state.clone(), Arc::new(bundles()), image).await;
    let bundle = runtime.bundle().await;
    let mut seed = channel_state();
    seed.insert("headSha".into(), json!("0".repeat(40)));
    seed.insert("defaultBranch".into(), json!("main"));
    let adapter = bundle.adapter_registry.adapters_by_kind["channel:checkout"].with_state(seed);
    let outcome = std::panic::AssertUnwindSafe(async {
        let mut input = RunInput::new(
            adapter,
            None,
            RunInputMessage {
                message: Some(UserContent::text("verify built-in checkout")),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.channel_name = Some("checkout".into());
        let mut session = runtime.create_session(input).await;
        let events = session.next_turn().await;
        assert!(
            events.iter().any(|event| event["type"] == "turn.failed"),
            "{events:?}"
        );
        assert_eq!(model.calls().len(), 0);
        assert_eq!(state.mints.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.production_fetches.load(Ordering::SeqCst), 1);
        assert!(state.counts.http_statuses.lock().contains(&401));
        assert_eq!(state.counts.installs.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.removals.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.closes.load(Ordering::SeqCst), 1);
        assert_eq!(state.counts.mutation_attempts.load(Ordering::SeqCst), 0);
        admission(&state).await.unwrap();
        let access = state
            .access
            .lock()
            .clone()
            .expect("actual configured token resolver context");
        let source = access.get().await.unwrap().unwrap();
        let output = source
            .run(adam_definitions::sandbox::SandboxRunOptions {
                cmd: "/usr/bin/python3".into(),
                args: vec![
                    "-I".into(),
                    "-c".into(),
                    "import os;assert os.listdir('/workspace') == []".into(),
                ],
                timeout_ms: Some(5_000),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(output.exit_code, 0);
        let captured = serde_json::to_string(&access.capture_state().await.unwrap()).unwrap();
        assert!(!captured.contains(TOKEN));
        assert!(!captured.contains("adam-checkout-"));
        let public = serde_json::to_string(&runtime.event_log(&session.session_id).await).unwrap();
        assert!(!public.contains(TOKEN));
        // A settled failure must not automatically repeat its authenticated command.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(state.counts.production_fetches.load(Ordering::SeqCst), 1);
        session.cancel().await;
    })
    .catch_unwind()
    .await;
    let identity = state.session.lock().clone();
    if let Some(identity) = identity {
        operation::recover_session(&identity)
            .await
            .expect("settle exact default operation");
        operation::retire_session(&identity);
    }
    let access = state.access.lock().clone();
    if let Some(access) = access {
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete exact default source");
    }
    runtime.shutdown().await;
    assert!(
        outcome.is_ok(),
        "built-in checkout assertions failed; resources retired"
    );
}
