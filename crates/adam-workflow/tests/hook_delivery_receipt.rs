//! The receipt read by a workflow is the exact committed acknowledgement, including replay.

use std::sync::Arc;
use std::time::Duration;

use adam_workflow::{
    Engine, EngineConfig, HookOptions, MemoryStore, SqliteStore, WorkflowRegistry, WorldStore,
};
use serde_json::json;

fn registry(metadata_session: &'static str) -> WorkflowRegistry {
    let registry = WorkflowRegistry::new();
    registry.register_fn("receipt-owner", move |ctx, _| {
        Box::pin(async move {
            let hook = ctx.create_hook(HookOptions {
                token: Some("receipt-inbox".into()),
                metadata: Some(json!({"sessionId":metadata_session})),
                ..Default::default()
            });
            let first = hook.next_received().await?;
            let second = hook.next().await?;
            Ok(
                json!({"eventId":first.event_id(),"metadata":first.hook_metadata(),
            "payload":first.payload(),"second":second}),
            )
        })
    });
    registry
}

fn engine(store: Arc<dyn WorldStore>, metadata_session: &'static str) -> Arc<Engine> {
    Engine::new(
        store,
        registry(metadata_session),
        EngineConfig {
            park_after: Duration::ZERO,
            ..EngineConfig::for_deployment("receipt-proof")
        },
    )
}

#[tokio::test]
async fn hook_receipt_is_committed_identity_not_payload_and_survives_replay() {
    let directory = tempfile::tempdir().unwrap();
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(
            SqliteStore::open(directory.path().join("receipts.sqlite"))
                .await
                .unwrap(),
        ),
    ];
    for store in stores {
        let first_engine = engine(store.clone(), "actual-child");
        let run = first_engine
            .start("receipt-owner", json!(null), Default::default())
            .await
            .unwrap();
        let run_id = run.run_id().to_string();
        first_engine.execute_once(&run_id).await.unwrap();
        let payload =
            json!({"inputResponses":[],"receiptId":"caller-forged","sessionId":"caller-forged"});
        let first = first_engine
            .resume_hook_with_id(
                "receipt-inbox",
                payload.clone(),
                Some("stable-first".into()),
            )
            .await
            .unwrap();
        let duplicate = first_engine
            .resume_hook_with_id(
                "receipt-inbox",
                payload.clone(),
                Some("stable-first".into()),
            )
            .await
            .unwrap();
        assert_eq!(first.event.event_id, duplicate.event.event_id);
        let second = first_engine
            .resume_hook_with_id(
                "receipt-inbox",
                json!("ordinary projection"),
                Some("stable-second".into()),
            )
            .await
            .unwrap();
        assert_ne!(first.event.event_id, second.event.event_id);
        drop(run);
        drop(first_engine);

        // Changed current code cannot replace the registered historical hook metadata.
        let resumed = engine(store.clone(), "new-body-must-not-confer-identity");
        resumed.execute_once(&run_id).await.unwrap();
        let output = resumed.get_run(&run_id).return_value().await.unwrap();
        assert_eq!(output["eventId"], first.event.event_id);
        assert_eq!(output["metadata"]["sessionId"], "actual-child");
        assert_eq!(output["payload"], payload);
        assert_eq!(output["second"], "ordinary projection");
        let events = store.list_events(&run_id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e.data, adam_workflow::EventData::HookCreated { .. }))
                .count(),
            1
        );
    }
}

fn start_receipt_engine(store: Arc<dyn WorldStore>) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    registry.register_fn("start-receipt", |ctx, _| {
        Box::pin(async move {
            // Stable inbox registration deliberately precedes continuation adoption. The earlier
            // start-hook journal must still be consumable while this ordinary registration waits.
            let ordinary = ctx.create_hook(HookOptions {
                token: Some("ordinary-inbox".into()),
                ..Default::default()
            });
            ordinary.get_conflict().await?;
            let initial =
                ctx.adopt_start_hook("start-address", adam_workflow::HookPurpose::SessionInbox)?;
            let first = initial.next_received().await?;
            let second = ordinary.next().await?;
            Ok(
                json!({"eventId":first.event_id(), "metadata":first.hook_metadata(),
            "payload":first.payload(), "second":second}),
            )
        })
    });
    Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::ZERO,
            ..EngineConfig::for_deployment("receipt-proof")
        },
    )
}

#[tokio::test]
async fn initial_hook_accepts_before_boot_and_replays_its_exact_receipt_and_mint_order() {
    let directory = tempfile::tempdir().unwrap();
    let sqlite_path = directory.path().join("start-receipts.sqlite");
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(SqliteStore::open(&sqlite_path).await.unwrap()),
    ];
    for store in stores {
        let first = start_receipt_engine(store.clone());
        let run = first
            .start(
                "start-receipt",
                json!(null),
                adam_workflow::StartOptions {
                    run_id: Some("wrun_start_receipt".into()),
                    start_hook: Some(adam_workflow::StartHook {
                        token: "start-address".into(),
                        purpose: adam_workflow::HookPurpose::SessionInbox,
                        metadata: Some(json!({"sessionId":"wrun_start_receipt"})),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let run_id = run.run_id().to_string();
        let reserved = adam_workflow::start_hook_id(&run_id);
        let payload = json!({"sessionId":"caller-forged", "receiptId":"caller-forged"});
        let receipt = first
            .resume_hook_by_id_for_purpose(
                &run_id,
                &reserved,
                "start-address",
                payload.clone(),
                adam_workflow::HookPurpose::SessionInbox,
            )
            .await
            .unwrap();
        assert_eq!(
            store.get_run(&run_id).await.unwrap().status,
            adam_workflow::RunStatus::Pending
        );
        first.execute_once(&run_id).await.unwrap();
        // This park is past first consumption; replay rebuilds the same seeded hook/receipt.
        drop(run);
        drop(first);
        let restarted = start_receipt_engine(store.clone());
        restarted
            .resume_hook("ordinary-inbox", json!("finish"))
            .await
            .unwrap();
        restarted.execute_once(&run_id).await.unwrap();
        let output = restarted.get_run(&run_id).return_value().await.unwrap();
        assert_eq!(output["eventId"], receipt.event.event_id);
        assert_eq!(output["metadata"]["sessionId"], run_id);
        assert_eq!(output["payload"], payload);
        assert_eq!(output["second"], "finish");
        let hooks = store.list_hooks(&run_id).await.unwrap();
        assert_eq!(hooks.len(), 2);
        assert!(
            hooks
                .iter()
                .any(|h| h.hook_id == "hook_start_receipt_000001")
        );
        let events = store.list_events(&run_id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e.data, adam_workflow::EventData::HookCreated { .. }))
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn exact_initial_hook_resume_rejects_wrong_identity_and_never_retargets_a_successor() {
    let directory = tempfile::tempdir().unwrap();
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(
            SqliteStore::open(directory.path().join("exact-start.sqlite"))
                .await
                .unwrap(),
        ),
    ];
    for store in stores {
        let engine = start_receipt_engine(store.clone());
        let claim = |id: &str| adam_workflow::StartOptions {
            run_id: Some(id.into()),
            start_hook: Some(adam_workflow::StartHook {
                token: "start-address".into(),
                purpose: adam_workflow::HookPurpose::SessionInbox,
                metadata: Some(json!({"sessionId":id})),
            }),
            ..Default::default()
        };
        engine
            .start("start-receipt", json!(null), claim("old"))
            .await
            .unwrap();
        let reserved = adam_workflow::start_hook_id("old");
        for (owner, token, purpose) in [
            (
                "foreign",
                "start-address",
                adam_workflow::HookPurpose::SessionInbox,
            ),
            (
                "old",
                "wrong-token",
                adam_workflow::HookPurpose::SessionInbox,
            ),
            (
                "old",
                "start-address",
                adam_workflow::HookPurpose::RemoteReply,
            ),
        ] {
            assert!(
                engine
                    .resume_hook_by_id_for_purpose(
                        owner,
                        &reserved,
                        token,
                        json!("forged"),
                        purpose
                    )
                    .await
                    .is_err()
            );
        }
        assert_eq!(store.list_events("old", 0, 100).await.unwrap().len(), 2);
        engine.cancel_run("old", None).await.unwrap();
        engine
            .start("start-receipt", json!(null), claim("successor"))
            .await
            .unwrap();
        assert!(
            engine
                .resume_hook_by_id_for_purpose(
                    "old",
                    &reserved,
                    "start-address",
                    json!("stale"),
                    adam_workflow::HookPurpose::SessionInbox
                )
                .await
                .is_err()
        );
        assert_eq!(
            store.list_events("successor", 0, 100).await.unwrap().len(),
            2
        );
        assert_eq!(
            store
                .get_hook_by_token("start-address")
                .await
                .unwrap()
                .run_id,
            "successor"
        );
    }
}

#[tokio::test]
async fn guarded_resume_rejects_rebinding_and_revalidates_the_actual_hook_before_ack() {
    use adam_workflow::{CreateEvent, EventData, HookPurpose, WorldError};
    let directory = tempfile::tempdir().unwrap();
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(
            SqliteStore::open(directory.path().join("guarded-bindings.sqlite"))
                .await
                .unwrap(),
        ),
    ];
    for store in stores {
        let engine = start_receipt_engine(store.clone());
        let run = engine
            .start(
                "start-receipt",
                json!(null),
                adam_workflow::StartOptions {
                    run_id: Some("guarded-bindings".into()),
                    start_hook: Some(adam_workflow::StartHook {
                        token: "guarded-bindings-address".into(),
                        purpose: HookPurpose::SessionInbox,
                        metadata: Some(json!({"sessionId":"actual-owner"})),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let run_id = run.run_id();
        let hook = adam_workflow::start_hook_id(run_id);
        let payload = json!({"text":"original", "auth":{"principal":{"id":"alice"}}});
        let original = engine
            .resume_hook_by_id_for_purpose_with_id(
                run_id,
                &hook,
                "guarded-bindings-address",
                payload.clone(),
                HookPurpose::SessionInbox,
                Some("guarded-key".into()),
            )
            .await
            .unwrap();
        let stable_count = store.list_events(run_id, 0, 100).await.unwrap().len();
        for changed in [
            json!({"text":"changed", "auth":{"principal":{"id":"alice"}}}),
            json!({"text":"original", "auth":{"principal":{"id":"bob"}}}),
        ] {
            assert!(matches!(
                engine
                    .resume_hook_by_id_for_purpose_with_id(
                        run_id,
                        &hook,
                        "guarded-bindings-address",
                        changed,
                        HookPurpose::SessionInbox,
                        Some("guarded-key".into()),
                    )
                    .await,
                Err(WorldError::InvalidRequest(_))
            ));
        }
        // API preflight must not resolve a different run, token, hook, or callback purpose.
        for (owner, id, token, purpose) in [
            (
                "foreign-run",
                hook.as_str(),
                "guarded-bindings-address",
                HookPurpose::SessionInbox,
            ),
            (
                run_id,
                "foreign-hook",
                "guarded-bindings-address",
                HookPurpose::SessionInbox,
            ),
            (
                run_id,
                hook.as_str(),
                "foreign-token",
                HookPurpose::SessionInbox,
            ),
            (
                run_id,
                hook.as_str(),
                "guarded-bindings-address",
                HookPurpose::RemoteReply,
            ),
        ] {
            assert!(
                engine
                    .resume_hook_by_id_for_purpose_with_id(
                        owner,
                        id,
                        token,
                        payload.clone(),
                        purpose,
                        Some("guarded-key".into()),
                    )
                    .await
                    .is_err()
            );
        }
        // A second valid hook cannot borrow the first hook's key even within the same run.
        store
            .create_event(
                Some(run_id),
                CreateEvent::new(
                    Some("second-guarded-hook"),
                    EventData::HookCreated {
                        token: "second-guarded-address".into(),
                        purpose: Some(HookPurpose::SessionInbox),
                        metadata: None,
                        token_retention_until: None,
                        is_webhook: false,
                        is_system: true,
                    },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            engine
                .resume_hook_by_id_for_purpose_with_id(
                    run_id,
                    "second-guarded-hook",
                    "second-guarded-address",
                    payload.clone(),
                    HookPurpose::SessionInbox,
                    Some("guarded-key".into()),
                )
                .await,
            Err(WorldError::InvalidRequest(_))
        ));
        assert_eq!(
            store.list_events(run_id, 0, 100).await.unwrap().len(),
            stable_count + 1
        );

        // The store's guarded transaction must enforce validity even without Engine preflight.
        for (token, purpose) in [
            ("foreign-token", HookPurpose::SessionInbox),
            ("guarded-bindings-address", HookPurpose::RemoteReply),
        ] {
            assert!(
                store
                    .create_event(
                        Some(run_id),
                        CreateEvent::new(
                            Some(&hook),
                            EventData::HookReceived {
                                token: Some(token.into()),
                                expected_purpose: Some(purpose),
                                payload: payload.clone(),
                            }
                        )
                        .with_resume_id("guarded-key"),
                        Default::default()
                    )
                    .await
                    .is_err()
            );
        }
        // A generic unbound first-write event is never upgraded into a guarded acknowledgement.
        let generic = engine
            .resume_hook_with_id(
                "guarded-bindings-address",
                payload.clone(),
                Some("generic-key".into()),
            )
            .await
            .unwrap();
        assert!(matches!(
            engine
                .resume_hook_by_id_for_purpose_with_id(
                    run_id,
                    &hook,
                    "guarded-bindings-address",
                    payload.clone(),
                    HookPurpose::SessionInbox,
                    Some("generic-key".into()),
                )
                .await,
            Err(WorldError::InvalidRequest(_))
        ));
        for (id, webhook, system) in [
            ("webhook-must-not-ack", true, true),
            ("ordinary-must-not-ack", false, false),
        ] {
            store
                .create_event(
                    Some(run_id),
                    CreateEvent::new(
                        Some(id),
                        EventData::HookCreated {
                            token: id.into(),
                            purpose: Some(HookPurpose::SessionInbox),
                            metadata: None,
                            token_retention_until: None,
                            is_webhook: webhook,
                            is_system: system,
                        },
                    ),
                    Default::default(),
                )
                .await
                .unwrap();
            assert!(matches!(
                engine
                    .resume_hook_by_id_for_purpose_with_id(
                        run_id,
                        id,
                        id,
                        payload.clone(),
                        HookPurpose::SessionInbox,
                        Some("guarded-key".into()),
                    )
                    .await,
                Err(WorldError::HookNotFound(_))
            ));
            assert!(matches!(
                store
                    .create_event(
                        Some(run_id),
                        CreateEvent::new(
                            Some(id),
                            EventData::HookReceived {
                                token: Some(id.into()),
                                expected_purpose: Some(HookPurpose::SessionInbox),
                                payload: payload.clone(),
                            }
                        )
                        .with_resume_id("guarded-key"),
                        Default::default()
                    )
                    .await,
                Err(WorldError::HookNotFound(_))
            ));
        }
        let before_dispose = store.list_events(run_id, 0, 100).await.unwrap();
        assert_eq!(
            before_dispose
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .count(),
            2
        );
        assert_ne!(original.event.event_id, generic.event.event_id);
        store
            .create_event(
                Some(run_id),
                CreateEvent::new(Some(&hook), EventData::HookDisposed { token: None }),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            engine
                .resume_hook_by_id_for_purpose_with_id(
                    run_id,
                    &hook,
                    "guarded-bindings-address",
                    payload.clone(),
                    HookPurpose::SessionInbox,
                    Some("guarded-key".into()),
                )
                .await,
            Err(WorldError::HookNotFound(_))
        ));
        assert_eq!(
            store.list_events(run_id, 0, 100).await.unwrap().len(),
            before_dispose.len() + 1
        );
    }
}

#[tokio::test]
async fn guarded_initial_hook_retry_does_not_ack_after_terminal_or_retarget_successor() {
    use adam_workflow::{HookPurpose, StartHook, StartOptions};
    let directory = tempfile::tempdir().unwrap();
    let stores: Vec<Arc<dyn WorldStore>> = vec![
        Arc::new(MemoryStore::new()),
        Arc::new(
            SqliteStore::open(directory.path().join("guarded-terminal.sqlite"))
                .await
                .unwrap(),
        ),
    ];
    for store in stores {
        let engine = start_receipt_engine(store.clone());
        let options = |id: &str| StartOptions {
            run_id: Some(id.into()),
            start_hook: Some(StartHook {
                token: "guarded-reused-address".into(),
                purpose: HookPurpose::SessionInbox,
                metadata: Some(json!({"sessionId":id})),
            }),
            ..Default::default()
        };
        engine
            .start("start-receipt", json!(null), options("guarded-old"))
            .await
            .unwrap();
        let old_hook = adam_workflow::start_hook_id("guarded-old");
        let original = engine
            .resume_hook_by_id_for_purpose_with_id(
                "guarded-old",
                &old_hook,
                "guarded-reused-address",
                json!("same"),
                HookPurpose::SessionInbox,
                Some("same-id".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            store.get_run("guarded-old").await.unwrap().status,
            adam_workflow::RunStatus::Pending
        );
        engine.cancel_run("guarded-old", None).await.unwrap();
        engine
            .start("start-receipt", json!(null), options("guarded-new"))
            .await
            .unwrap();
        let before = store.list_events("guarded-new", 0, 100).await.unwrap();
        assert!(
            engine
                .resume_hook_by_id_for_purpose_with_id(
                    "guarded-old",
                    &old_hook,
                    "guarded-reused-address",
                    json!("same"),
                    HookPurpose::SessionInbox,
                    Some("same-id".into()),
                )
                .await
                .is_err()
        );
        assert_eq!(
            store.list_events("guarded-new", 0, 100).await.unwrap(),
            before
        );
        let successor = engine
            .resume_hook_by_id_for_purpose_with_id(
                "guarded-new",
                &adam_workflow::start_hook_id("guarded-new"),
                "guarded-reused-address",
                json!("same"),
                HookPurpose::SessionInbox,
                Some("same-id".into()),
            )
            .await
            .unwrap();
        assert_ne!(original.run_id, successor.run_id);
        assert_eq!(successor.metadata, Some(json!({"sessionId":"guarded-new"})));
    }
}
