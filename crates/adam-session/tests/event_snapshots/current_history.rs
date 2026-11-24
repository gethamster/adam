//! Current-fact history reads use original decoded slots and never grant receipt publication.
use super::*;
use adam_channel::http::{ChannelRequest, ResponseBody};
use adam_channel::session::create_session;
use futures::StreamExt;

fn records() -> Vec<serde_json::Value> {
    vec![
        json!({"type":"session.started","data":{}}),
        json!({"type":"turn.started","data":{"turnId":"t"},"meta":{"deliveryIds":["d"]}}),
        json!({"type":"message.received","data":{"turnId":"t","message":"hello"}}),
        json!({"type":"unknown.future","data":{}}),
        json!({"type":"step.started","data":{"turnId":"t","stepIndex":0,"modelId":"m"}}),
        json!({"type":"actions.requested","data":{"turnId":"t","stepIndex":0,"actions":[{"callId":"c","toolName":"write"}]}}),
        json!({"type":"input.requested","data":{"turnId":"t","requests":[{"requestId":"approval","kind":"tool-approval","action":{"callId":"c"},"prompt":"Allow?"}]}}),
        json!({"type":"turn.waiting","data":{"turnId":"t","on":"input"}}),
    ]
}
async fn seed_history(store: &SharedStore, id: &str, records: &[serde_json::Value]) {
    seed_run(store, id).await;
    let bytes: Vec<_> = records
        .iter()
        .flat_map(|v| adam_protocol::ndjson::encode_ndjson_line(v).to_vec())
        .collect();
    // Physical chunks intentionally disagree with decoded record positions in both directions.
    let split = bytes.len() / 3;
    store
        .stream_write(
            id,
            &adam_workflow::stream_name(None),
            vec![
                Bytes::copy_from_slice(&bytes[..7]),
                Bytes::copy_from_slice(&bytes[7..split]),
                Bytes::copy_from_slice(&bytes[split..]),
            ],
        )
        .await
        .unwrap();
}
async fn values(lines: adam_channel::delivery::SessionLineStream) -> Vec<serde_json::Value> {
    lines
        .map(|bytes| serde_json::from_slice(&bytes.unwrap()).unwrap())
        .collect()
        .await
}

#[tokio::test]
async fn current_history_snapshot_reconstructs_prefix_on_memory_and_cold_sqlite() {
    for (store, directory) in stores().await {
        let records = records();
        seed_history(&store, "old", &records).await;
        // Reopening SQLite exercises durable data, not a process-local reader or publisher cache.
        let store: SharedStore = if let Some(dir) = &directory {
            Arc::new(
                SqliteStore::open(dir.path().join("snapshots.db"))
                    .await
                    .unwrap(),
            )
        } else {
            store
        };
        let runtime = runtime(store.clone());
        let snapshot = runtime
            .get_current_history_snapshot("old", Some(5))
            .await
            .unwrap();
        assert_eq!(snapshot.tail_index, 7);
        store
            .stream_write(
                "old",
                &adam_workflow::stream_name(None),
                vec![adam_protocol::ndjson::encode_ndjson_line(
                    &json!({"type":"session.completed","data":{}}),
                )],
            )
            .await
            .unwrap();
        assert_eq!(
            values(snapshot.lines).await,
            adam_protocol::current_history::current_history_lines(&records, 5)
        );
        assert!(
            !runtime
                .has_session_publication_baseline("old")
                .await
                .unwrap()
        );
        assert!(
            runtime
                .get_session_lines("old", Default::default())
                .await
                .is_err()
        );
        assert_eq!(
            store
                .stream_info("old", adam_workflow::store::SESSION_LINES_STREAM)
                .await
                .unwrap()
                .tail_index,
            -1
        );
    }
}

#[tokio::test]
async fn current_history_recent_cursor_counts_records_instead_of_byte_chunks() {
    for (store, _dir) in stores().await {
        let records = records();
        seed_history(&store, "old", &records).await;
        let runtime = runtime(store);
        let recent = runtime
            .get_current_history_snapshot("old", Some(-3))
            .await
            .unwrap();
        assert_eq!(recent.tail_index, 7);
        assert_eq!(
            values(recent.lines).await,
            adam_protocol::current_history::current_history_lines(&records, 5)
        );
        let beyond = runtime
            .get_current_history_snapshot("old", Some(99))
            .await
            .unwrap();
        assert_eq!(beyond.tail_index, 7);
        assert!(values(beyond.lines).await.is_empty());
    }
}

#[tokio::test]
async fn finite_http_history_serves_current_facts_and_keeps_live_receipt_guard() {
    for (store, _dir) in stores().await {
        let records = records();
        seed_history(&store, "old", &records).await;
        let runtime = runtime(store);
        let session = create_session("old", runtime.clone(), Default::default());
        let request = ChannelRequest::new(
            http::Method::GET,
            "https://example.com/eve/v1/session/old/stream?includeTailIndex=1&startIndex=3"
                .parse()
                .unwrap(),
        );
        let response =
            adam_channel_eve::request::create_delivery_stream_response(&request, &session).await;
        assert_eq!(response.status, http::StatusCode::OK);
        assert_eq!(response.headers.get("x-eve-stream-version").unwrap(), "27");
        assert_eq!(
            response.headers.get("x-eve-stream-tail-index").unwrap(),
            "7"
        );
        let ResponseBody::Stream(body) = response.body else {
            panic!("expected finite history stream")
        };
        let bytes: Vec<_> = body
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .flatten()
            .collect();
        let text = String::from_utf8(bytes).unwrap();
        let mut actual: Vec<serde_json::Value> = text
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(actual.pop().unwrap(), json!({"$eve":"stream.ended"}));
        assert_eq!(
            actual,
            adam_protocol::current_history::current_history_lines(&records, 3)
        );
        let request = ChannelRequest::new(
            http::Method::GET,
            "https://example.com/eve/v1/session/old/stream"
                .parse()
                .unwrap(),
        );
        let response =
            adam_channel_eve::request::create_delivery_stream_response(&request, &session).await;
        assert_eq!(response.status, http::StatusCode::CONFLICT);
        assert!(
            !runtime
                .has_session_publication_baseline("old")
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn malformed_or_missing_current_history_is_not_a_successful_empty_projection() {
    for (store, _dir) in stores().await {
        seed_run(&store, "broken").await;
        store
            .stream_write(
                "broken",
                &adam_workflow::stream_name(None),
                vec![Bytes::from_static(b"{broken}\n")],
            )
            .await
            .unwrap();
        let runtime = runtime(store);
        assert!(
            runtime
                .get_current_history_snapshot("broken", None)
                .await
                .is_err()
        );
        assert!(
            runtime
                .get_current_history_snapshot("missing", None)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn recent_history_bounds_the_selected_window_without_rejecting_a_large_prefix() {
    for (store, _dir) in stores().await {
        let mut records = records();
        records[2]["data"]["message"] = json!("x".repeat(5 * 1024 * 1024));
        seed_history(&store, "large", &records).await;
        let runtime = runtime(store.clone());
        let recent = runtime
            .get_current_history_snapshot("large", Some(-1))
            .await
            .unwrap();
        assert_eq!(
            values(recent.lines).await,
            adam_protocol::current_history::current_history_lines(&records, 7)
        );
        assert!(
            runtime
                .get_current_history_snapshot("large", Some(-8))
                .await
                .is_err()
        );
        let many = (0..501)
            .map(|_| json!({"type":"unknown"}))
            .collect::<Vec<_>>();
        seed_history(&store, "many", &many).await;
        assert!(
            runtime
                .get_current_history_snapshot("many", Some(-501))
                .await
                .is_err()
        );
    }
}
