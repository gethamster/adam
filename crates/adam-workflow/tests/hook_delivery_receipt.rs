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
