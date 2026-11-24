//! Bounded authoritative event history is a byte-chunk snapshot, not an event-count limit.
#[path = "event_snapshots/current_history.rs"]
mod current_history;
#[path = "event_snapshots/descendant_position.rs"]
mod descendant_position;
#[path = "event_snapshots/pending_authorization.rs"]
mod pending_authorization;
#[path = "support/mod.rs"]
mod support;
use adam_channel::runtime::Runtime;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, SharedStore, SqliteStore, WorkflowRegistry,
};
use bytes::Bytes;
use futures::TryStreamExt;
use serde_json::json;
use std::sync::Arc;

async fn stores() -> Vec<(SharedStore, Option<tempfile::TempDir>)> {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(directory.path().join("snapshots.db"))
        .await
        .unwrap();
    vec![
        (Arc::new(MemoryStore::new()), None),
        (Arc::new(sqlite), Some(directory)),
    ]
}
async fn seed_run(store: &SharedStore, id: &str) {
    store
        .create_event(
            None,
            adam_workflow::CreateEvent::new(
                None,
                adam_workflow::EventData::RunCreated {
                    deployment_id: "build:snapshot-test".into(),
                    workflow_name: "snapshot-owner".into(),
                    input: json!(null),
                    attributes: None,
                    allow_reserved_attributes: false,
                    execution_context: None,
                },
            ),
            adam_workflow::CreateEventParams {
                run_id: Some(id.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

fn runtime(store: SharedStore) -> Arc<SessionRuntime> {
    SessionRuntime::new(
        Engine::new(
            store,
            WorkflowRegistry::new(),
            EngineConfig::for_deployment("build:snapshot-test"),
        ),
        SessionRuntimeConfig::default(),
    )
}
fn line(sequence: u32) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&json!({"type":"message.appended","meta":{"at":"2026-10-20T00:00:00Z","id":format!("event-{sequence}")},"data":{"messageDelta":format!("event-{sequence}"),"messageSoFar":format!("legacy event-{sequence}"),"sequence":sequence,"stepIndex":0,"turnId":"turn"}})).unwrap();
    bytes.push(b'\n');
    bytes
}
#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock watchdog bounds the external snapshot reader, outside durable workflow bodies"
)]
async fn read(snapshot: adam_channel::runtime::EventStream) -> Vec<adam_protocol::StreamEvent> {
    tokio::time::timeout(std::time::Duration::from_secs(2), snapshot.try_collect())
        .await
        .expect("open owner snapshot must terminate")
        .expect("valid persisted events")
}

#[tokio::test]
async fn a_snapshot_includes_all_coalesced_events_and_excludes_later_chunks() {
    for (store, _directory) in stores().await {
        seed_run(&store, "session").await;
        let stream_name = adam_workflow::stream_name(None);
        let mut chunks = Vec::new();
        // Multiple pages and multiple events per physical chunk prevent either index/count
        // shortcut from accidentally passing. The persisted v24 shape must still normalize.
        for sequence in 0..300 {
            let mut chunk = line(sequence * 2);
            chunk.extend_from_slice(&line(sequence * 2 + 1));
            chunks.push(Bytes::from(chunk));
        }
        store
            .stream_write("session", &stream_name, chunks)
            .await
            .unwrap();
        let runtime = runtime(store.clone());
        let snapshot = runtime
            .get_event_snapshot("session", Default::default())
            .await
            .unwrap();
        store
            .stream_write("session", &stream_name, vec![Bytes::from(line(999))])
            .await
            .unwrap();
        let events = read(snapshot).await;
        assert_eq!(events.len(), 600);
        assert_eq!(
            serde_json::to_value(&events[599]).unwrap()["data"]["messageDelta"],
            "event-599"
        );
        assert!(
            serde_json::to_value(&events[0]).unwrap()["data"]
                .get("messageSoFar")
                .is_none()
        );
        assert!(
            !store
                .stream_info("session", &stream_name)
                .await
                .unwrap()
                .done
        );
    }
}

#[tokio::test]
async fn a_snapshot_decodes_split_events_and_empty_open_streams_without_waiting() {
    for (store, _directory) in stores().await {
        seed_run(&store, "empty").await;
        seed_run(&store, "split").await;
        let name = adam_workflow::stream_name(None);
        let runtime = runtime(store.clone());
        let empty = runtime
            .get_event_snapshot("empty", Default::default())
            .await
            .unwrap();
        store
            .stream_write("empty", &name, vec![Bytes::from(line(1))])
            .await
            .unwrap();
        assert!(read(empty).await.is_empty());
        let event = line(7);
        let split = event.len() / 2;
        store
            .stream_write(
                "split",
                &name,
                vec![
                    Bytes::copy_from_slice(&event[..split]),
                    Bytes::copy_from_slice(&event[split..]),
                ],
            )
            .await
            .unwrap();
        let events = read(
            runtime
                .get_event_snapshot("split", Default::default())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(events.len(), 1);
        assert_eq!(
            serde_json::to_value(&events[0]).unwrap()["data"]["messageDelta"],
            "event-7"
        );
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock watchdog bounds the external snapshot reader, outside durable workflow bodies"
)]
async fn a_snapshot_rejects_an_incomplete_tail_without_reading_later_completion() {
    for (store, _directory) in stores().await {
        seed_run(&store, "partial").await;
        seed_run(&store, "legacy").await;
        let name = adam_workflow::stream_name(None);
        let runtime = runtime(store.clone());
        let event = line(8);
        let split = event.len() / 2;
        store
            .stream_write(
                "partial",
                &name,
                vec![Bytes::copy_from_slice(&event[..split])],
            )
            .await
            .unwrap();
        let snapshot = runtime
            .get_event_snapshot("partial", Default::default())
            .await
            .unwrap();
        store
            .stream_write(
                "partial",
                &name,
                vec![Bytes::copy_from_slice(&event[split..])],
            )
            .await
            .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            snapshot.try_collect::<Vec<_>>(),
        )
        .await
        .expect("bounded tail must terminate");
        assert!(
            result.is_err(),
            "incomplete JSON at captured boundary must fail closed"
        );
        assert_eq!(
            read(
                runtime
                    .get_event_snapshot("partial", Default::default())
                    .await
                    .unwrap()
            )
            .await
            .len(),
            1
        );
        let mut without_newline = line(9);
        without_newline.pop();
        store
            .stream_write("legacy", &name, vec![Bytes::from(without_newline)])
            .await
            .unwrap();
        assert_eq!(
            read(
                runtime
                    .get_event_snapshot("legacy", Default::default())
                    .await
                    .unwrap()
            )
            .await
            .len(),
            1
        );
    }
}
