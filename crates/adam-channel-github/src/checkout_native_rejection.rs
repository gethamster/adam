use super::*;

#[tokio::test]
#[ignore = "requires task-owned Docker/image and read-only github.com fetch with synthetic invalid token"]
async fn native_fixed_github_fetch_401_never_mutates_and_never_replays() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let state = Arc::new(Observed::default());
    state.mode.store(4, Ordering::SeqCst);
    let (runtime, model) = runtime(state.clone(), Arc::new(bundles()), image).await;
    let bundle = runtime.bundle().await;
    let adapter =
        bundle.adapter_registry.adapters_by_kind["channel:checkout"].with_state(channel_state());
    let token = format!("github:native-refused-{}", uuid::Uuid::new_v4());
    let outcome=std::panic::AssertUnwindSafe(async {
        let mut input=RunInput::new(adapter,None,RunInputMessage {message:Some(UserContent::text("verify repository checkout")),..Default::default()},RunMode::Conversation);
        input.continuation_token=Some(token.clone());input.channel_name=Some("checkout".into());
        let mut session=runtime.create_session(input).await;
        let events=session.next_turn().await;
        assert!(events.iter().any(|event|event["type"]=="turn.failed"),"{events:?}");
        assert_eq!(model.calls().len(),0);
        assert_eq!(state.mints.load(Ordering::SeqCst),1);
        assert_eq!(state.counts.production_fetches.load(Ordering::SeqCst),1);
        assert!(state.counts.http_statuses.lock().contains(&401),"actual Git/curl response status must be observed");
        assert_eq!(state.counts.mutation_attempts.load(Ordering::SeqCst),0);
        admission(&state).await.unwrap();
        let source=state.source.lock().clone().unwrap();
        let result=source.run(adam_definitions::sandbox::SandboxRunOptions {
            cmd:"/usr/bin/python3".into(),args:vec!["-I".into(),"-c".into(),"import os;assert not os.path.lexists('/workspace/.git');assert not os.path.lexists('/workspace/README.md')".into()],timeout_ms:Some(5000),..Default::default()
        }).await.unwrap();
        assert_eq!(result.exit_code,0);
        let access=state.access.lock().clone().unwrap();
        let captured=serde_json::to_string(&access.capture_state().await.unwrap()).unwrap();
        assert!(!captured.contains(TOKEN));assert!(!captured.contains("adam-checkout-"));
        assert!(!serde_json::to_string(&runtime.event_log(&session.session_id).await).unwrap().contains(TOKEN));
        state.mode.store(9,Ordering::SeqCst);
        let next=send(&runtime,&mut session,&token).await;
        assert!(next.iter().any(|event|event["type"]=="turn.completed"),"{next:?}");
        assert_eq!(model.calls().len(),1);
        assert_eq!(state.mints.load(Ordering::SeqCst),1);
        assert_eq!(state.counts.production_fetches.load(Ordering::SeqCst),1,"a later admitted turn never reruns the rejected fetch");
        session.cancel().await;
    }).catch_unwind().await;
    let identity = state.session.lock().clone();
    if let Some(identity) = identity {
        operation::recover_session(&identity)
            .await
            .expect("settle exact rejected operation");
        operation::retire_session(&identity);
    }
    let access = state.access.lock().clone();
    if let Some(access) = access {
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete exact synthetic refusal source");
    }
    runtime.shutdown().await;
    assert!(
        outcome.is_ok(),
        "synthetic fixed-GitHub refusal failed; owned resources retired"
    );
}
