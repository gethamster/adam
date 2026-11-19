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
