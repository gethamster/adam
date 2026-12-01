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
async fn snapshot_during_write() {
    for (store, _dir) in stores().await {
        let id = "writing";
        let mut recorded = records();
        seed_history(&store, id, &recorded).await;
        store
            .create_event(
                Some(id),
                adam_workflow::CreateEvent::new(None, adam_workflow::EventData::RunStarted {}),
                Default::default(),
            )
            .await
            .unwrap();
        let stream = adam_workflow::stream_name(None);
        let later = json!({"type":"message.received","data":{"turnId":"t","message":"later"}});
        let bytes = adam_protocol::ndjson::encode_ndjson_line(&later);
        let split = bytes.len() / 2;
        store
            .stream_write(id, &stream, vec![bytes.slice(..split)])
            .await
            .unwrap();

        let runtime = runtime(store.clone());
        let expected = adam_protocol::current_history::current_history_lines(&recorded, 3);
        for cursor in [3, -5] {
            let snapshot = runtime
                .get_current_history_snapshot(id, Some(cursor))
                .await
                .unwrap();
            assert_eq!(snapshot.tail_index, 7);
            assert_eq!(values(snapshot.lines).await, expected);
        }

        store
            .stream_write(id, &stream, vec![bytes.slice(split..bytes.len() - 1)])
            .await
            .unwrap();
        let metadata = store.get_run_metadata(id).await.unwrap();
        assert_eq!(metadata.status, adam_workflow::RunStatus::Running);
        assert!(!store.stream_info(id, &stream).await.unwrap().done);
        recorded.push(later);
        let snapshot = runtime
            .get_current_history_snapshot(id, Some(8))
            .await
            .unwrap();
        assert_eq!(snapshot.tail_index, 8);
        assert_eq!(
            values(snapshot.lines).await,
            adam_protocol::current_history::current_history_lines(&recorded, 8)
        );

        store
            .create_event(
                Some(id),
                adam_workflow::CreateEvent::new(
                    None,
                    adam_workflow::EventData::RunCompleted { output: None },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let snapshot = runtime
            .get_current_history_snapshot(id, None)
            .await
            .unwrap();
        assert_eq!(snapshot.tail_index, 8);
        assert_eq!(
            values(snapshot.lines).await,
            adam_protocol::current_history::current_history_lines(&recorded, 0)
        );
    }
}

#[tokio::test]
async fn snapshot_rejects_invalid_open_tail() {
    for (store, _dir) in stores().await {
        let id = "invalid-tail";
        seed_history(&store, id, &records()).await;
        store
            .create_event(
                Some(id),
                adam_workflow::CreateEvent::new(None, adam_workflow::EventData::RunStarted {}),
                Default::default(),
            )
            .await
            .unwrap();
        let stream = adam_workflow::stream_name(None);
        store
            .stream_write(id, &stream, vec![Bytes::from_static(b"{bad}")])
            .await
            .unwrap();
        let metadata = store.get_run_metadata(id).await.unwrap();
        assert_eq!(metadata.status, adam_workflow::RunStatus::Running);
        assert!(!store.stream_info(id, &stream).await.unwrap().done);

        let error = runtime(store)
            .get_current_history_snapshot(id, None)
            .await
            .err()
            .expect("invalid JSON must fail the snapshot");
        let error = error.downcast_ref::<serde_json::Error>().unwrap();
        assert!(error.is_syntax());
    }
}

#[tokio::test]
async fn snapshot_after_stream_close() {
    for (store, _dir) in stores().await {
        let id = "closed-stream";
        let mut recorded = records();
        seed_history(&store, id, &recorded).await;
        let stream = adam_workflow::stream_name(None);
        let final_record = json!({
            "type": "message.received",
            "data": {"turnId": "t", "message": "last"}
        });
        let bytes = adam_protocol::ndjson::encode_ndjson_line(&final_record);
        store
            .stream_write(id, &stream, vec![bytes.slice(..bytes.len() - 1)])
            .await
            .unwrap();
        store.stream_close(id, &stream).await.unwrap();
        let metadata = store.get_run_metadata(id).await.unwrap();
        assert!(!metadata.status.is_terminal());

        recorded.push(final_record);
        let snapshot = runtime(store)
            .get_current_history_snapshot(id, Some(-1))
            .await
            .unwrap();
        assert_eq!(snapshot.tail_index, 8);
        assert_eq!(
            values(snapshot.lines).await,
            adam_protocol::current_history::current_history_lines(&recorded, 8)
        );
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
        assert_eq!(response.status, http::StatusCode::OK);
        drop(response);
        assert!(
            runtime
                .get_session_lines("old", Default::default())
                .await
                .is_err()
        );
        assert!(
            !runtime
                .has_session_publication_baseline("old")
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock watchdogs bound external history readers, outside durable workflow bodies"
)]
async fn retained_current_http_follow_keeps_positions_across_live_split_writes_and_terminal_owner()
{
    for (store, directory) in stores().await {
        for cursor in [0_i64, 5, -3] {
            let id = format!("old-follow-{cursor}");
            let mut recorded = records();
            seed_history(&store, &id, &recorded).await;
            let runtime = runtime(store.clone());
            let session = create_session(&id, runtime.clone(), Default::default());
            let request = ChannelRequest::new(
                http::Method::GET,
                format!("https://example.com/eve/v1/session/{id}/stream?startIndex={cursor}")
                    .parse()
                    .unwrap(),
            );
            let response =
                adam_channel_eve::request::create_delivery_stream_response(&request, &session)
                    .await;
            assert_eq!(
                response.status,
                http::StatusCode::OK,
                "retained history live follow is unavailable"
            );
            let ResponseBody::Stream(body) = response.body else {
                panic!("expected current history follow")
            };
            let mut stream =
                adam_protocol::ndjson::parse_ndjson_stream(body, std::convert::identity);
            let from = if cursor < 0 {
                (recorded.len() as i64 + cursor).max(0) as u64
            } else {
                cursor as u64
            };
            for expected in adam_protocol::current_history::current_history_lines(&recorded, from) {
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap(),
                    expected
                );
            }
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(30), stream.next())
                    .await
                    .is_err(),
                "a locally unserved nonterminal owner cannot be declared dead"
            );
            let aborted = ChannelRequest::new(
                http::Method::GET,
                format!("https://example.com/eve/v1/session/{id}/stream")
                    .parse()
                    .unwrap(),
            );
            let abort = aborted.abort.clone();
            let response =
                adam_channel_eve::request::create_delivery_stream_response(&aborted, &session)
                    .await;
            assert_eq!(response.status, http::StatusCode::OK);
            abort.cancel();
            let ResponseBody::Stream(body) = response.body else {
                panic!("expected independent follow")
            };
            let aborted = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                adam_protocol::ndjson::parse_ndjson_stream(body, std::convert::identity)
                    .try_collect::<Vec<_>>(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                aborted.is_empty(),
                "cancelled observation cannot finish or cancel the original owner"
            );
            let unknown = json!({"type":"another.future.record"});
            let cancelled = json!({"type":"turn.cancelled","data":{"turnId":"t"}});
            let bytes = adam_protocol::ndjson::encode_ndjson_line(&cancelled);
            let split = bytes.len() / 2;
            let mut first = adam_protocol::ndjson::encode_ndjson_line(&unknown).to_vec();
            first.extend_from_slice(&bytes[..split]);
            store
                .stream_write(
                    &id,
                    &adam_workflow::stream_name(None),
                    vec![Bytes::from(first)],
                )
                .await
                .unwrap();
            recorded.push(unknown);
            recorded.push(cancelled);
            let appended = adam_protocol::current_history::current_history_lines(&recorded, 8);
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                appended[0]
            );
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(30), stream.next())
                    .await
                    .is_err(),
                "an incomplete physical line must remain buffered"
            );
            store
                .stream_write(
                    &id,
                    &adam_workflow::stream_name(None),
                    vec![Bytes::copy_from_slice(&bytes[split..])],
                )
                .await
                .unwrap();
            for expected in appended.into_iter().skip(1) {
                assert_eq!(
                    tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap(),
                    expected
                );
            }
            store
                .create_event(
                    Some(&id),
                    adam_workflow::CreateEvent::new(
                        None,
                        adam_workflow::EventData::RunCompleted { output: None },
                    ),
                    adam_workflow::CreateEventParams::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                json!({"$eve":"stream.ended"})
            );
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(!runtime.has_session_publication_baseline(&id).await.unwrap());
            assert!(
                runtime
                    .get_session_lines(&id, Default::default())
                    .await
                    .is_err(),
                "history follow cannot establish receipt authority"
            );
            drop(stream);
            drop(session);
            drop(runtime);
            let reopened: SharedStore = if let Some(directory) = &directory {
                Arc::new(
                    SqliteStore::open(directory.path().join("snapshots.db"))
                        .await
                        .unwrap(),
                )
            } else {
                store.clone()
            };
            let runtime = super::runtime(reopened);
            let session = create_session(&id, runtime, Default::default());
            let request = ChannelRequest::new(
                http::Method::GET,
                format!("https://example.com/eve/v1/session/{id}/stream?startIndex=5")
                    .parse()
                    .unwrap(),
            );
            let response =
                adam_channel_eve::request::create_delivery_stream_response(&request, &session)
                    .await;
            assert_eq!(response.status, http::StatusCode::OK);
            let ResponseBody::Stream(body) = response.body else {
                panic!("expected reopened follow")
            };
            let mut actual = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                adam_protocol::ndjson::parse_ndjson_stream(body, std::convert::identity)
                    .try_collect::<Vec<_>>(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(actual.pop().unwrap(), json!({"$eve":"stream.ended"}));
            assert_eq!(
                actual,
                adam_protocol::current_history::current_history_lines(&recorded, 5)
            );
        }
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "wall-clock watchdogs bound external history readers, outside durable workflow bodies"
)]
async fn recent_follow_keeps_an_inflight_tail_and_refuses_a_truncated_terminal_record() {
    for (store, _directory) in stores().await {
        let mut recorded = records();
        seed_history(&store, "partial-follow", &recorded).await;
        let later = json!({"type":"message.received","data":{"turnId":"t","message":"later 😀"}});
        let bytes = adam_protocol::ndjson::encode_ndjson_line(&later);
        let split = bytes.iter().position(|b| *b == 0xf0).unwrap() + 1;
        store
            .stream_write(
                "partial-follow",
                &adam_workflow::stream_name(None),
                vec![Bytes::copy_from_slice(&bytes[..split])],
            )
            .await
            .unwrap();
        let runtime = runtime(store.clone());
        let lines = runtime
            .get_current_history_follow("partial-follow", Some(-2))
            .await
            .unwrap();
        let mut stream = adam_protocol::ndjson::parse_ndjson_stream(lines, std::convert::identity);
        for expected in adam_protocol::current_history::current_history_lines(&recorded, 6) {
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), stream.next())
                .await
                .is_err()
        );
        store
            .stream_write(
                "partial-follow",
                &adam_workflow::stream_name(None),
                vec![Bytes::copy_from_slice(&bytes[split..])],
            )
            .await
            .unwrap();
        recorded.push(later);
        for expected in adam_protocol::current_history::current_history_lines(&recorded, 8) {
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        store
            .stream_write(
                "partial-follow",
                &adam_workflow::stream_name(None),
                vec![Bytes::from_static(b"{broken")],
            )
            .await
            .unwrap();
        store
            .create_event(
                Some("partial-follow"),
                adam_workflow::CreateEvent::new(
                    None,
                    adam_workflow::EventData::RunCompleted { output: None },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .unwrap()
                .is_err(),
            "a terminal partial record cannot become a successful end marker"
        );
        assert!(
            !runtime
                .has_session_publication_baseline("partial-follow")
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn retained_history_follow_preserves_recent_read_record_and_byte_budgets() {
    for (store, _directory) in stores().await {
        let many = vec![json!({"type":"unknown.future"}); 501];
        seed_history(&store, "many-follow", &many).await;
        let runtime = runtime(store.clone());
        assert!(
            runtime
                .get_current_history_follow("many-follow", Some(-501))
                .await
                .is_err()
        );
        let mut large = records();
        large[2]["data"]["message"] = json!("x".repeat(5 * 1024 * 1024));
        seed_history(&store, "large-follow", &large).await;
        assert!(
            runtime
                .get_current_history_follow("large-follow", Some(-8))
                .await
                .is_err()
        );
        assert!(
            runtime
                .get_current_history_follow("large-follow", Some(-1))
                .await
                .is_ok(),
            "an oversized earlier prefix cannot reject a bounded recent window"
        );
        assert!(
            !runtime
                .has_session_publication_baseline("many-follow")
                .await
                .unwrap()
        );
        assert!(
            !runtime
                .has_session_publication_baseline("large-follow")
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
