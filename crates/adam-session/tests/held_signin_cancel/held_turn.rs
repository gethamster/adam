//! Original-turn callbacks and queued/stop journeys through the actual native SQLite owner.
use super::*;

pub(super) async fn partial_callbacks_and_followup_signin_complete_once_inside_one_turn_after_reopen()
 {
    let audit = Arc::new(Audit::default());
    audit.two_calls.store(true, Ordering::SeqCst);
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    install_bundle(audit.clone()).await;
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone()))));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("same-turn-callbacks.sqlite");
    let fixture = Fixture::open(&path, audit.clone()).await;
    let id = fixture.start().await;
    drive(&fixture, &id).await;
    let initial = events(&fixture, &id).await;
    let request = |name: &str| {
        initial
            .iter()
            .find(|event| {
                event["type"] == "authorization.required" && event["data"]["name"] == name
            })
            .unwrap()["data"]
            .clone()
    };
    let first = request("example");
    let sibling = request("unrelated");
    assert!(
        !initial
            .iter()
            .any(|event| event["type"] == "turn.completed")
    );
    deliver_callback(&fixture, &first).await;
    drive(&fixture, &id).await;
    let partial = events(&fixture, &id).await;
    let followup = partial
        .iter()
        .find(|event| {
            event["type"] == "authorization.required" && event["data"]["name"] == "followup"
        })
        .unwrap()["data"]
        .clone();
    assert_eq!(followup["turnId"], first["turnId"]);
    assert!(
        !partial
            .iter()
            .any(|event| event["type"] == "turn.completed")
    );
    deliver_callback(&fixture, &first).await;
    drive(&fixture, &id).await;
    assert_eq!(
        audit.completions.load(Ordering::SeqCst),
        1,
        "a duplicate accepted callback cannot repeat provider completion"
    );
    assert_eq!(
        audit.models.load(Ordering::SeqCst),
        1,
        "duplicate callback cannot fund model work while sign-ins remain"
    );
    fixture.close().await;
    let reopened = Fixture::open(&path, audit.clone()).await;
    deliver_callback(&reopened, &sibling).await;
    drive(&reopened, &id).await;
    assert_eq!(
        audit.effects.load(Ordering::SeqCst),
        1,
        "only the completed sibling may execute"
    );
    assert_eq!(
        audit.models.load(Ordering::SeqCst),
        1,
        "the other sign-in still holds this turn"
    );
    assert!(
        !events(&reopened, &id)
            .await
            .iter()
            .any(|event| event["type"] == "turn.completed")
    );
    deliver_callback(&reopened, &followup).await;
    drive(&reopened, &id).await;
    assert_eq!(audit.effects.load(Ordering::SeqCst), 2);
    assert_eq!(audit.completions.load(Ordering::SeqCst), 3);
    assert_eq!(audit.models.load(Ordering::SeqCst), 2);
    let final_events = events(&reopened, &id).await;
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event["type"] == "turn.started")
            .count(),
        1
    );
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count(),
        1
    );
    for challenge in [&first, &sibling, &followup] {
        let settled: Vec<_> = final_events
            .iter()
            .filter(|event| {
                event["type"] == "authorization.completed"
                    && event["data"]["attemptId"] == challenge["attemptId"]
            })
            .collect();
        assert_eq!(settled.len(), 1);
        assert_eq!(settled[0]["data"]["turnId"], first["turnId"]);
        deliver_callback(&reopened, challenge).await;
        drive(&reopened, &id).await;
        assert_eq!(audit.effects.load(Ordering::SeqCst), 2);
        assert_eq!(audit.models.load(Ordering::SeqCst), 2);
    }
    reopened.close().await;
}

pub(super) async fn foreign_text_waits_for_signin_owner() {
    let audit = Arc::new(Audit::default());
    install_bundle(audit.clone()).await;
    install_default_model_resolver(Arc::new(MockResolver(model(audit.clone()))));
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::open(&dir.path().join("foreign-signin.sqlite"), audit.clone()).await;
    let id = fixture.start().await;
    drive(&fixture, &id).await;
    let required = events(&fixture, &id)
        .await
        .into_iter()
        .find(|event| event["type"] == "authorization.required")
        .unwrap()["data"]
        .clone();
    fixture
        .runtime
        .dispatch_continuation(
            TOKEN,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor("bob"))),
                payload: DeliverPayload {
                    message: Some(UserContent::text("Foreign queued work")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    drive(&fixture, &id).await;
    assert_eq!(audit.models.load(Ordering::SeqCst), 1);
    assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
    assert!(!events(&fixture, &id).await.iter().any(
        |event| event["type"] == "turn.completed" || event["type"] == "authorization.completed"
    ));
    deliver_callback(&fixture, &required).await;
    drive(&fixture, &id).await;
    assert_eq!(audit.effects.load(Ordering::SeqCst), 1);
    assert_eq!(audit.models.load(Ordering::SeqCst), 3);
    {
        let inputs = audit.model_inputs.lock().unwrap();
        assert!(!inputs[0].join("\n").contains("Foreign queued work"));
        assert!(!inputs[1].join("\n").contains("Foreign queued work"));
        assert_eq!(
            inputs[2].join("\n").matches("Foreign queued work").count(),
            1
        );
    }
    assert_eq!(
        events(&fixture, &id)
            .await
            .iter()
            .filter(|event| event["type"] == "turn.started")
            .count(),
        2
    );
    fixture.close().await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds and polls the native host reset outside a durable workflow body"
)]
pub(super) async fn steering_and_reset_retire_the_signin_and_captured_call() {
    for reset in [false, true] {
        let audit = Arc::new(Audit::default());
        install_bundle(audit.clone()).await;
        install_default_model_resolver(Arc::new(MockResolver(model(audit.clone()))));
        let dir = tempfile::tempdir().unwrap();
        let fixture = Fixture::open(&dir.path().join("stopped-signin.sqlite"), audit.clone()).await;
        let id = fixture.start().await;
        drive(&fixture, &id).await;
        let required = events(&fixture, &id)
            .await
            .into_iter()
            .find(|event| event["type"] == "authorization.required")
            .unwrap()["data"]
            .clone();
        if reset {
            let stop = tokio::spawn({
                let runtime = fixture.runtime.clone();
                async move {
                    runtime
                        .dispatch_continuation(TOKEN, SessionCommand::Reset(Default::default()))
                        .await
                }
            });
            tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
                while !stop.is_finished() {
                    match Box::pin(fixture.engine.drive(&id)).await {
                        Ok(_) => {}
                        Err(adam_workflow::error::WorldError::RunExpired(_)) => break,
                        Err(error) => panic!("reset owner drive failed: {error}"),
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            stop.await.unwrap().unwrap();
        } else {
            fixture
                .runtime
                .dispatch_continuation(
                    TOKEN,
                    SessionCommand::Send(SendCommand {
                        auth: Some(Some(actor("alice"))),
                        payload: DeliverPayload {
                            message: Some(UserContent::text("Change this plan")),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
            drive(&fixture, &id).await;
        }
        // Reset expires the public snapshot. Observe its real native channel deliveries,
        // captured before the owner and its retained snapshot become inaccessible.
        let settled = if reset {
            audit
                .channel_events
                .lock()
                .unwrap()
                .iter()
                .map(|event| serde_json::to_value(event).unwrap())
                .collect()
        } else {
            events(&fixture, &id).await
        };
        let withdrawn: Vec<_> = settled
            .iter()
            .filter(|event| {
                event["type"] == "authorization.completed"
                    && event["data"]["attemptId"] == required["attemptId"]
            })
            .collect();
        assert_eq!(withdrawn.len(), 1);
        assert_eq!(
            withdrawn[0]["data"]["outcome"],
            if reset { "failed" } else { "declined" }
        );
        assert_eq!(withdrawn[0]["data"]["turnId"], required["turnId"]);
        assert_eq!(
            settled
                .iter()
                .filter(|event| event["type"] == "action.result"
                    && event["data"]["result"]["output"]["tool"]["result"] == "not_run")
                .count(),
            1
        );
        assert_eq!(
            audit.models.load(Ordering::SeqCst),
            if reset { 1 } else { 2 }
        );
        assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
        assert_eq!(audit.completions.load(Ordering::SeqCst), 0);
        let models = audit.models.load(Ordering::SeqCst);
        deliver_callback(&fixture, &required).await;
        if !reset {
            drive(&fixture, &id).await;
        }
        assert_eq!(audit.models.load(Ordering::SeqCst), models);
        assert_eq!(audit.effects.load(Ordering::SeqCst), 0);
        fixture.close().await;
    }
}
