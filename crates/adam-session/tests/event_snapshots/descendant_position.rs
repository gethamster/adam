//! A requested child proof never scans a later opening or waits on an open owner tail.
use super::*;
use adam_protocol::descendant_observation::recorded_child;
use adam_workflow::WorldStore;

#[tokio::test]
async fn a_selected_legacy_child_slot_stops_before_later_chunks_on_memory_and_sqlite() {
    for (native, _dir) in stores().await {
        let observed = support::observed_store::ObservedStore::new(native);
        let shared: SharedStore = observed.clone();
        seed_run(&shared, "parent").await;
        let first =
            adam_protocol::ndjson::encode_ndjson_line(&json!({"type":"session.started","data":{}}));
        let child = adam_protocol::ndjson::encode_ndjson_line(
            &json!({"type":"agent.started","data":{"sessionId":"child","callId":"call"}}),
        );
        let split = child.len() / 2;
        let mut chunk = first.to_vec();
        chunk.extend_from_slice(&child[..split]);
        observed
            .stream_write(
                "parent",
                &adam_workflow::stream_name(None),
                vec![
                    chunk.into(),
                    Bytes::copy_from_slice(&child[split..]),
                    Bytes::from_static(b"{broken}\n"),
                ],
            )
            .await
            .unwrap();
        observed.observe_stream_reads();
        let runtime = runtime(shared);
        let record = runtime
            .get_session_history_record("parent", 1)
            .await
            .unwrap()
            .unwrap();
        assert!(recorded_child(&record, "child").is_some());
        assert!(recorded_child(&record, "unrelated").is_none());
        assert_eq!(observed.stream_reads(), vec![(0, 1), (1, 1)]);
        observed.observe_stream_reads();
        let first = runtime
            .get_session_history_record("parent", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first["type"], "session.started");
        assert_eq!(observed.stream_reads(), vec![(0, 1)]);
        assert!(
            runtime
                .get_session_history_record("parent", 2)
                .await
                .is_err(),
            "malformed selected slot cannot become a later valid opening"
        );
    }
}

#[tokio::test]
async fn unknown_and_missing_slots_do_not_search_the_tail_for_the_requested_child() {
    for (store, _dir) in stores().await {
        seed_run(&store, "parent").await;
        let values = [
            json!({"type":"unknown"}),
            json!({"type":"agent.started","data":{"sessionId":"child","callId":"call"}}),
        ];
        store
            .stream_write(
                "parent",
                &adam_workflow::stream_name(None),
                vec![Bytes::from(
                    values
                        .iter()
                        .flat_map(|v| adam_protocol::ndjson::encode_ndjson_line(v).to_vec())
                        .collect::<Vec<_>>(),
                )],
            )
            .await
            .unwrap();
        let runtime = runtime(store);
        let first = runtime
            .get_session_history_record("parent", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first["type"], "unknown");
        assert!(recorded_child(&first, "child").is_none());
        assert!(
            runtime
                .get_session_history_record("parent", 2)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            runtime
                .get_session_history_record("missing", 0)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn the_real_descendant_http_route_reads_retained_native_child_history() {
    use adam_channel::channel_address::ChannelAddressInput;
    use adam_channel::channel_operations::create_channel_operations;
    use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
    use adam_channel::http::{ChannelRequest, ResponseBody};
    use adam_channel::route_context::TypeMap;
    use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
    use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
    use adam_protocol::routes::EVE_DESCENDANT_STREAM_ROUTE_PATTERN;
    for (store, _dir) in stores().await {
        seed_run(&store, "parent").await;
        seed_run(&store, "child").await;
        let parent = [
            json!({"type":"session.started","data":{}}),
            json!({"type":"agent.started","data":{"sessionId":"child","callId":"parent-call"}}),
        ];
        let child = [
            json!({"type":"session.started","data":{}}),
            json!({"type":"turn.started","data":{"turnId":"child-turn"}}),
            json!({"type":"message.received","data":{"turnId":"child-turn","message":"retained child message"}}),
        ];
        for (id, records) in [("parent", parent.as_slice()), ("child", child.as_slice())] {
            store
                .stream_write(
                    id,
                    &adam_workflow::stream_name(None),
                    vec![Bytes::from(
                        records
                            .iter()
                            .flat_map(|v| adam_protocol::ndjson::encode_ndjson_line(v).to_vec())
                            .collect::<Vec<_>>(),
                    )],
                )
                .await
                .unwrap();
        }
        let runtime = runtime(store);
        let shared: adam_channel::runtime::SharedRuntime = runtime.clone();
        let channel = adam_channel_eve::eve_channel(adam_channel_eve::EveChannelInput::new(vec![
            adam_channel_auth::none(),
        ]));
        let operations = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: channel.adapter.clone(),
            channel_name: "eve".into(),
            metadata: None,
            runtime: shared.clone(),
            turn_policy: channel.turn_policy,
        });
        let args = RouteHandlerArgs {
            from: operations.from,
            resolve_session: operations.resolve_session,
            attach_session: create_attach_session_fn(
                shared.clone(),
                SessionHandleMetadata::default(),
            ),
            to: create_cross_channel_to_fn(shared, Vec::new()),
            params: std::collections::BTreeMap::from([("sessionId".into(), "parent".into())]),
            wait_until: Arc::new(|_| {}),
            request_ip: None,
            extensions: TypeMap::default(),
        };
        let handler = channel
            .routes
            .iter()
            .find_map(|r| match r {
                RouteDefinition::Http(r) if r.path == EVE_DESCENDANT_STREAM_ROUTE_PATTERN => {
                    Some(r.handler.clone())
                }
                _ => None,
            })
            .unwrap();
        let mut url: url::Url = "https://eve.test/eve/v1/session/parent/descendants/stream"
            .parse()
            .unwrap();
        url.query_pairs_mut()
            .append_pair("children", r#"[{"sessionId":"child","position":1}]"#)
            .append_pair("includeTailIndex", "1");
        let request = ChannelRequest::new(http::Method::GET, url)
            .with_header(adam_protocol::EVE_STREAM_VERSION_HEADER, "27");
        let response = handler(request, args).await.unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
        assert_eq!(
            response.headers.get("x-eve-observation-key").unwrap(),
            r#"["local","child"]"#
        );
        let ResponseBody::Stream(body) = response.body else {
            panic!("expected child history stream")
        };
        let bytes: Vec<_> = body
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .flatten()
            .collect();
        let text = String::from_utf8(bytes).unwrap();
        let mut values: Vec<serde_json::Value> = text
            .lines()
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(values.pop().unwrap(), json!({"$eve":"stream.ended"}));
        assert_eq!(
            values,
            adam_protocol::current_history::current_history_lines(&child, 0)
        );
        assert!(
            !runtime
                .has_session_publication_baseline("parent")
                .await
                .unwrap()
        );
        assert!(
            !runtime
                .has_session_publication_baseline("child")
                .await
                .unwrap()
        );
    }
}
