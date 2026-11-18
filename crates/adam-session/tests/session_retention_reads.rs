//! Authoritative expiry is checked before exposing even a lazy event stream.
use adam_channel::runtime::Runtime;
use adam_protocol::GetEventStreamOptions;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, RunRetention, SharedStore, SqliteStore, StartOptions,
    WorkflowRegistry, WorldError, WorldStore,
};
use bytes::Bytes;
use futures::TryStreamExt;
use serde_json::json;
use std::sync::Arc;

async fn fixtures() -> Vec<(SharedStore, Option<tempfile::TempDir>)> {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(directory.path().join("world.db"))
        .await
        .unwrap();
    vec![
        (Arc::new(MemoryStore::new()), None),
        (Arc::new(sqlite), Some(directory)),
    ]
}

fn engine(store: SharedStore) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    registry.register_fn("history-owner", |_, _| Box::pin(async { Ok(json!(null)) }));
    Engine::new(
        store,
        registry,
        EngineConfig::for_deployment("history-tests"),
    )
}

fn line() -> Bytes {
    let mut bytes=serde_json::to_vec(&json!({"type":"message.appended","meta":{"at":"2026-10-20T00:00:00Z","id":"event-1"},"data":{"messageDelta":"retained history","sequence":0,"stepIndex":0,"turnId":"turn"}})).unwrap();
    bytes.push(b'\n');
    Bytes::from(bytes)
}

async fn assert_expired(runtime: &Arc<SessionRuntime>, id: &str) {
    let stream = runtime
        .get_event_stream(id, GetEventStreamOptions::default())
        .await;
    assert!(
        matches!(stream,Err(ref error) if matches!(error.downcast_ref::<WorldError>(),Some(WorldError::RunExpired(_))))
    );
    let snapshot = runtime.get_event_snapshot(id, Default::default()).await;
    assert!(
        matches!(snapshot,Err(ref error) if matches!(error.downcast_ref::<WorldError>(),Some(WorldError::RunExpired(_))))
    );
    let tail = runtime.get_stream_tail_index(id).await;
    assert!(
        matches!(tail,Err(ref error) if matches!(error.downcast_ref::<WorldError>(),Some(WorldError::RunExpired(_))))
    );
}

#[tokio::test]
async fn active_zero_and_terminal_default_history_remain_readable_but_expired_and_missing_fail_before_stream_setup()
 {
    for (store, _directory) in fixtures().await {
        let engine = engine(store.clone());
        let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
        for retention in [RunRetention::Zero, RunRetention::Default] {
            let run = engine
                .start(
                    "history-owner",
                    json!(null),
                    StartOptions {
                        retention: Some(retention),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            engine
                .writable(run.run_id(), None)
                .write(line())
                .await
                .unwrap();
            assert!(
                runtime
                    .get_event_stream(
                        run.run_id(),
                        GetEventStreamOptions {
                            start_index: Some(0)
                        }
                    )
                    .await
                    .is_ok()
            );
            assert_eq!(
                runtime.get_stream_tail_index(run.run_id()).await.unwrap(),
                0
            );
            assert_eq!(
                runtime
                    .get_event_snapshot(run.run_id(), Default::default())
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
                    .len(),
                1
            );
            engine.execute_once(run.run_id()).await.unwrap();
            if retention == RunRetention::Zero {
                assert_expired(&runtime, run.run_id()).await;
            } else {
                assert!(
                    runtime
                        .get_event_stream(run.run_id(), GetEventStreamOptions::default())
                        .await
                        .is_ok()
                );
                assert_eq!(
                    runtime
                        .get_event_snapshot(run.run_id(), Default::default())
                        .await
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                        .len(),
                    1
                );
            }
        }
        assert!(
            matches!(runtime.get_event_stream("missing",GetEventStreamOptions::default()).await,Err(ref error) if matches!(error.downcast_ref::<WorldError>(),Some(WorldError::RunNotFound(_))))
        );
        assert!(
            runtime
                .get_event_snapshot("missing", Default::default())
                .await
                .is_err()
        );
        assert!(runtime.get_stream_tail_index("missing").await.is_err());
    }
}

#[tokio::test]
async fn expired_run_metadata_refuses_history_even_when_native_chunk_records_remain() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(directory.path().join("world.db"))
            .await
            .unwrap(),
    );
    let engine = engine(store.clone());
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    let run = engine
        .start("history-owner", json!(null), StartOptions::default())
        .await
        .unwrap();
    engine
        .writable(run.run_id(), None)
        .write(line())
        .await
        .unwrap();
    engine.execute_once(run.run_id()).await.unwrap();
    // Retained chunk records never override a tombstone, including a marker from a store
    // whose clock was ahead of the current engine. `retention_expires_at` is the deadline.
    for offset in [-1, 1] {
        let marker = chrono::Utc::now() + chrono::Duration::days(offset);
        sqlx::query("UPDATE runs SET expired_at = ? WHERE run_id = ?")
            .bind(marker.to_rfc3339())
            .bind(run.run_id())
            .execute(store.pool())
            .await
            .unwrap();
        let chunks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stream_chunks WHERE run_id = ?")
            .bind(run.run_id())
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(chunks, 1);
        assert!(
            store
                .get_run_metadata(run.run_id())
                .await
                .unwrap()
                .expired_at
                .is_some()
        );
        assert!(matches!(
            store.get_run(run.run_id()).await,
            Err(WorldError::RunExpired(_))
        ));
        assert_expired(&runtime, run.run_id()).await;
    }
}
