use super::*;
use crate::{CreateEvent, CreateEventParams, HookOptions, MemoryStore, SqliteStore, WorldStore};
use serde_json::json;

#[tokio::test]
async fn callback_hook_resume_never_follows_a_disposed_token_to_another_consumer() {
    let directory = tempfile::tempdir().unwrap();
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(
            SqliteStore::open(directory.path().join("hook-race.sqlite"))
                .await
                .unwrap(),
        ),
    ];
    for store in stores {
        let registry = WorkflowRegistry::new();
        for (name, purpose) in [
            ("reply", Some(HookPurpose::RemoteReply)),
            ("ordinary", None),
        ] {
            registry.register_fn(name, move |ctx, _| {
                Box::pin(async move {
                    ctx.create_hook(HookOptions {
                        token: Some("reused-token".into()),
                        purpose,
                        ..Default::default()
                    })
                    .next()
                    .await
                })
            });
        }
        let engine = Engine::new(
            store.clone(),
            registry,
            EngineConfig {
                park_after: Duration::ZERO,
                ..EngineConfig::for_deployment("callback-hook-race")
            },
        );
        let old = engine
            .start("reply", json!(null), Default::default())
            .await
            .unwrap();
        engine.execute_once(old.run_id()).await.unwrap();
        let resolved = engine.get_hook_by_token("reused-token").await.unwrap();
        store
            .create_event(
                Some(old.run_id()),
                CreateEvent::new(
                    Some(&resolved.hook_id),
                    EventData::HookDisposed {
                        token: Some(resolved.token.clone()),
                    },
                ),
                CreateEventParams::default(),
            )
            .await
            .unwrap();
        let replacement = engine
            .start("ordinary", json!(null), Default::default())
            .await
            .unwrap();
        engine.execute_once(replacement.run_id()).await.unwrap();
        let before = store
            .list_events(replacement.run_id(), 0, 100)
            .await
            .unwrap();
        assert!(
            engine
                .resume_resolved_hook(
                    resolved,
                    json!("late-reply"),
                    None,
                    Some(HookPurpose::RemoteReply),
                    None,
                )
                .await
                .is_err()
        );
        assert!(
            engine
                .resume_hook_for_purpose(
                    "reused-token",
                    json!("forged"),
                    &[HookPurpose::RemoteReply]
                )
                .await
                .is_err()
        );
        assert_eq!(
            before,
            store
                .list_events(replacement.run_id(), 0, 100)
                .await
                .unwrap()
        );
        let replacement_hook = engine.get_hook_by_token("reused-token").await.unwrap();
        for (token, expected_purpose) in [
            ("stale-token", None),
            ("reused-token", Some(HookPurpose::RemoteReply)),
        ] {
            assert!(
                store
                    .create_event(
                        Some(replacement.run_id()),
                        CreateEvent::new(
                            Some(&replacement_hook.hook_id),
                            EventData::HookReceived {
                                token: Some(token.into()),
                                expected_purpose,
                                payload: json!("wrong consumer"),
                            }
                        ),
                        CreateEventParams::default()
                    )
                    .await
                    .is_err()
            );
        }
        assert_eq!(
            before,
            store
                .list_events(replacement.run_id(), 0, 100)
                .await
                .unwrap()
        );
        engine
            .resume_hook("reused-token", json!("ordinary-owned-delivery"))
            .await
            .unwrap();
        engine.execute_once(replacement.run_id()).await.unwrap();
        assert_eq!(
            replacement.return_value().await.unwrap(),
            json!("ordinary-owned-delivery")
        );
    }
}

#[tokio::test]
async fn callback_hook_replay_does_not_upgrade_an_untyped_historical_hook() {
    let store: Arc<dyn WorldStore> = Arc::new(MemoryStore::new());
    let make = |purpose| {
        let registry = WorkflowRegistry::new();
        registry.register_fn("replay-purpose", move |ctx, _| {
            Box::pin(async move {
                ctx.create_hook(HookOptions {
                    purpose,
                    ..Default::default()
                })
                .next()
                .await
            })
        });
        Engine::new(
            store.clone(),
            registry,
            EngineConfig {
                park_after: Duration::ZERO,
                ..EngineConfig::for_deployment("callback-hook-history")
            },
        )
    };
    let old = make(None);
    let run = old
        .start("replay-purpose", json!(null), Default::default())
        .await
        .unwrap();
    let run_id = run.run_id().to_string();
    old.execute_once(&run_id).await.unwrap();
    let original = store.list_hooks(&run_id).await.unwrap().remove(0);
    let current = make(Some(HookPurpose::RemoteReply));
    current.execute_once(&run_id).await.unwrap();
    let retained = store.list_hooks(&run_id).await.unwrap().remove(0);
    assert_eq!(retained.token, original.token);
    assert_eq!(retained.purpose, None);
    assert!(
        current
            .resume_hook_for_purpose(
                &retained.token,
                json!("wrong authority"),
                &[HookPurpose::RemoteReply]
            )
            .await
            .is_err()
    );
    current
        .resume_hook(&retained.token, json!("native owner"))
        .await
        .unwrap();
    current.execute_once(&run_id).await.unwrap();
    assert_eq!(
        current.get_run(&run_id).return_value().await.unwrap(),
        json!("native owner")
    );
}
