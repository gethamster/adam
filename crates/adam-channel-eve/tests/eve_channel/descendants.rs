//! Descendant coordinates never bypass root ownership or substitute another source slot.
use crate::support::{Harness, SESSION_ID, none_input};
use adam_channel::http::{ChannelRequest, ResponseBody};
use adam_channel::route_context::{
    RemoteAgentStreamHeadersInput, RemoteAgentStreamHeadersResolver,
};
use adam_protocol::routes::EVE_DESCENDANT_STREAM_ROUTE_PATTERN;
use futures::TryStreamExt;
use http::{Method, StatusCode};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn request(path: Value) -> ChannelRequest {
    let mut url: url::Url = "https://eve.test/eve/v1/session/root/descendants/stream"
        .parse()
        .unwrap();
    url.query_pairs_mut()
        .append_pair("children", &path.to_string())
        .append_pair("includeTailIndex", "1");
    ChannelRequest::new(Method::GET, url)
        .with_header(adam_protocol::EVE_STREAM_VERSION_HEADER, "27")
}
fn harness() -> Harness {
    let h = Harness::new(none_input());
    h.runtime.history_support.store(true, Ordering::SeqCst);
    h
}
fn opening(child: &str) -> Value {
    json!({"at":"a","facts":[{"type":"child.opened","data":{"sessionId":child,"owner":{"callId":"call"},"stream":adam_protocol::routes::create_eve_session_stream_route_path(child)}}]})
}
async fn fire(h: &Harness, path: Value) -> adam_channel::http::ChannelResponse {
    h.fire(
        Method::GET,
        EVE_DESCENDANT_STREAM_ROUTE_PATTERN,
        request(path),
    )
    .await
}

#[tokio::test]
async fn a_local_chain_reads_only_each_selected_opening_before_its_final_history() {
    let h = harness();
    h.runtime.history_records.lock().extend([
        (
            (SESSION_ID.into(), 3),
            json!({"type":"agent.started","data":{"sessionId":"child","callId":"parent"}}),
        ),
        (("child".into(), 7), opening("grand")),
    ]);
    let expected = json!({"at":"a","facts":[{"type":"session.started","data":{}}]});
    h.runtime
        .history_snapshots
        .lock()
        .insert("grand".into(), vec![expected.clone()]);
    let response = fire(
        &h,
        json!([{"sessionId":"child","position":3},{"sessionId":"grand","position":7}]),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        response.headers.get("x-eve-observation-key").unwrap(),
        r#"["local","grand"]"#
    );
    assert_eq!(
        *h.runtime.history_reads.lock(),
        vec![(SESSION_ID.into(), 3), ("child".into(), 7)]
    );
    assert_eq!(*h.runtime.history_snapshot_reads.lock(), vec!["grand"]);
    let ResponseBody::Stream(body) = response.body else {
        panic!("stream expected")
    };
    let bytes: Vec<_> = body
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
    let lines: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines, vec![expected, json!({"$eve":"stream.ended"})]);
    assert!(h.runtime.stream_calls.lock().is_empty());
}

#[tokio::test]
async fn forged_or_unrelated_coordinates_cannot_find_an_opening_elsewhere() {
    for selected in [
        None,
        Some(opening("other")),
        Some(json!({"type":"message.received","data":{"sessionId":"child","callId":"call"}})),
        Some(
            json!({"at":"a","facts":[opening("child")["facts"][0].clone(),opening("child")["facts"][0].clone()]}),
        ),
    ] {
        let h = harness();
        if let Some(record) = selected {
            h.runtime
                .history_records
                .lock()
                .insert((SESSION_ID.into(), 3), record);
        }
        h.runtime
            .history_records
            .lock()
            .insert((SESSION_ID.into(), 4), opening("child"));
        let response = fire(&h, json!([{"sessionId":"child","position":3}])).await;
        assert_eq!(response.status, StatusCode::NOT_FOUND);
        assert_eq!(
            *h.runtime.history_reads.lock(),
            vec![(SESSION_ID.into(), 3)]
        );
        assert!(h.runtime.history_snapshot_reads.lock().is_empty());
    }
}

#[tokio::test]
async fn malformed_paths_are_bounded_before_the_first_history_read() {
    let h = harness();
    for path in [
        json!([]),
        json!([{"sessionId":"c","position":-1}]),
        json!([{"sessionId":"c","position":0.5}]),
        json!(vec![json!({"sessionId":"c","position":0}); 9]),
    ] {
        assert_eq!(fire(&h, path).await.status, StatusCode::BAD_REQUEST);
    }
    assert!(h.runtime.history_reads.lock().is_empty());
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
}

#[tokio::test]
async fn remote_openings_refuse_before_secret_resolution_or_network_forwarding() {
    let resolved = Arc::new(AtomicUsize::new(0));
    let h = harness().with_resolve_headers(RemoteAgentStreamHeadersResolver::new({
        let count = resolved.clone();
        move |_: RemoteAgentStreamHeadersInput| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                panic!("remote credentials must not resolve")
            }
        }
    }));
    h.runtime.history_records.lock().insert((SESSION_ID.into(),0),json!({"type":"agent.started","data":{"sessionId":"remote","callId":"call","streamPath":"https://untrusted.invalid/stream"}}));
    assert_eq!(
        fire(&h, json!([{"sessionId":"remote","position":0}]))
            .await
            .status,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(resolved.load(Ordering::SeqCst), 0);
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
}

#[tokio::test]
async fn cycles_and_expired_proofs_never_serve_child_contents() {
    let h = harness();
    h.runtime
        .history_records
        .lock()
        .insert((SESSION_ID.into(), 0), opening(SESSION_ID));
    assert_eq!(
        fire(&h, json!([{"sessionId":SESSION_ID,"position":0}]))
            .await
            .status,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
    h.runtime.history_expired.store(true, Ordering::SeqCst);
    assert_eq!(
        fire(&h, json!([{"sessionId":"child","position":0}]))
            .await
            .status,
        StatusCode::GONE
    );
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_resolution_deadline_drops_an_unfinished_lookup() {
    let h = harness();
    h.runtime.history_wait.store(true, Ordering::SeqCst);
    let start = tokio::time::Instant::now();
    assert_eq!(
        fire(&h, json!([{"sessionId":"child","position":0}]))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(10));
    assert!(h.runtime.history_cancelled.load(Ordering::SeqCst));
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
}

#[tokio::test]
async fn caller_abort_cancels_an_inflight_lookup_without_opening_child_history() {
    let h = harness();
    h.runtime.history_wait.store(true, Ordering::SeqCst);
    let request = request(json!([{"sessionId":"child","position":0}]));
    let abort = request.abort.clone();
    let (response, ()) = tokio::join!(
        h.fire(Method::GET, EVE_DESCENDANT_STREAM_ROUTE_PATTERN, request),
        async {
            while h.runtime.history_reads.lock().is_empty() {
                tokio::task::yield_now().await;
            }
            abort.cancel();
        }
    );
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert!(h.runtime.history_cancelled.load(Ordering::SeqCst));
    assert!(h.runtime.history_snapshot_reads.lock().is_empty());
}
