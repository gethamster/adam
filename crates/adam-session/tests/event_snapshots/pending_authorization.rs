//! Recent private lookups are bounded physical snapshots and fail closed on partial evidence.
use super::*;
use adam_channel::pending_authorization::find_pending_authorization;
use adam_channel::session::create_session;
use adam_protocol::GetEventStreamOptions;
use adam_workflow::WorldStore;

fn required(name: &str, attempt: &str) -> Bytes {
    let mut bytes=serde_json::to_vec(&json!({"type":"authorization.required","data":{
        "name":name,"attemptId":attempt,"description":"connect","sequence":0,"stepIndex":0,"turnId":"turn",
        "authorization":{"url":"https://private.example/sign-in","userCode":"private-code"}
    }})).unwrap();
    bytes.push(b'\n');
    bytes.into()
}
fn completed(name: &str, attempt: &str) -> Bytes {
    let mut bytes=serde_json::to_vec(&json!({"type":"authorization.completed","data":{
        "name":name,"attemptId":attempt,"outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"turn"
    }})).unwrap();
    bytes.push(b'\n');
    bytes.into()
}
fn recent(start: i64) -> GetEventStreamOptions {
    GetEventStreamOptions {
        start_index: Some(start),
    }
}

#[tokio::test]
async fn pending_lookup_reads_only_recent_chunks_and_preserves_interleaved_attempts() {
    for (native, _directory) in stores().await {
        seed_run(&native, "long").await;
        let store = support::observed_store::ObservedStore::new(native);
        let name = adam_workflow::stream_name(None);
        let mut chunks = (0..1200).map(|i| Bytes::from(line(i))).collect::<Vec<_>>();
        chunks.extend([
            required("notion", "first"),
            required("notion", "second"),
            required("other", "first"),
            completed("notion", "second"),
            completed("other", "first"),
        ]);
        store.stream_write("long", &name, chunks).await.unwrap();
        store.observe_stream_reads();
        let runtime = runtime(store.clone());
        let session = create_session("long", runtime.clone(), Default::default());
        let found = find_pending_authorization(&session, |event| event.name == "notion")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.attempt_id.as_deref(), Some("first"));
        let reads = store.stream_reads();
        assert_eq!(
            reads.len(),
            3,
            "one predecessor plus two finite pages: {reads:?}"
        );
        assert_eq!(reads.iter().map(|(_, limit)| limit).sum::<usize>(), 501);
        assert!(
            reads.iter().all(|(start, _)| *start >= 704),
            "no old-history read: {reads:?}"
        );
        store
            .stream_write("long", &name, vec![completed("notion", "first")])
            .await
            .unwrap();
        assert!(
            find_pending_authorization(&session, |_| true)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn recent_snapshots_decode_coalesced_and_split_events_at_valid_boundaries_and_exclude_late_chunks()
 {
    for (store, _directory) in stores().await {
        seed_run(&store, "split-recent").await;
        let name = adam_workflow::stream_name(None);
        let required = required("notion", "first");
        let split = required.len() / 2;
        store
            .stream_write(
                "split-recent",
                &name,
                vec![
                    Bytes::from(line(0)),
                    Bytes::copy_from_slice(&required[..split]),
                    Bytes::copy_from_slice(&required[split..]),
                ],
            )
            .await
            .unwrap();
        let runtime = runtime(store.clone());
        let snapshot = runtime
            .get_event_snapshot("split-recent", recent(-2))
            .await
            .unwrap();
        store
            .stream_write("split-recent", &name, vec![completed("notion", "first")])
            .await
            .unwrap();
        let events = read(snapshot).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type(), "authorization.required");
        let mut coalesced = required.to_vec();
        coalesced.extend_from_slice(&completed("notion", "first"));
        store
            .stream_write("split-recent", &name, vec![coalesced.into()])
            .await
            .unwrap();
        let events = read(
            runtime
                .get_event_snapshot("split-recent", recent(-1))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            events.len(),
            2,
            "one raw chunk contains both terminal authorization facts"
        );
    }
}

#[tokio::test]
async fn private_lookup_rejects_cut_lines_malformed_history_and_decoding_budgets() {
    for (store, _directory) in stores().await {
        let name = adam_workflow::stream_name(None);
        let runtime = runtime(store.clone());
        for id in ["cut", "malformed", "records", "bytes"] {
            seed_run(&store, id).await;
        }
        let event = required("notion", "first");
        let split = event.len() / 2;
        let mut cut = vec![
            Bytes::copy_from_slice(&event[..split]),
            Bytes::copy_from_slice(&event[split..]),
        ];
        cut.extend((0..499).map(|i| Bytes::from(line(i))));
        store.stream_write("cut", &name, cut).await.unwrap();
        store
            .stream_write(
                "malformed",
                &name,
                vec![event.clone(), Bytes::from_static(b"{incomplete\n")],
            )
            .await
            .unwrap();
        let records = (0..501)
            .flat_map(|_| event.iter().copied())
            .collect::<Vec<_>>();
        store
            .stream_write("records", &name, vec![records.into()])
            .await
            .unwrap();
        let mut large = vec![b' '; 4 * 1024 * 1024];
        large.extend_from_slice(&event);
        store
            .stream_write("bytes", &name, vec![large.into()])
            .await
            .unwrap();
        for id in ["cut", "malformed", "records", "bytes"] {
            let session = create_session(id, runtime.clone(), Default::default());
            assert!(
                find_pending_authorization(&session, |_| true)
                    .await
                    .is_err(),
                "{id}: no partial private challenge may escape"
            );
        }
    }
}
