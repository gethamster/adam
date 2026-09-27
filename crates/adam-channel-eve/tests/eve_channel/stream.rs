//! `describe("eveChannel — stream cursor")`.

// Bounded waits on a test HTTP body (eve races the first chunk against a timer); never workflow code.
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::Ordering;
use std::time::Duration;

use adam_channel::http::{ChannelRequest, ChannelResponse, ResponseBody};
use adam_protocol::{
    EVE_STREAM_CONTROL_VERSION, EVE_STREAM_CONTROL_VERSION_QUERY, StreamEvent,
    create_message_completed_event,
};
use bytes::Bytes;
use futures::StreamExt;
use http::{Method, StatusCode};

use crate::support::{Harness, none_input};

fn event(sequence: u64) -> StreamEvent {
    StreamEvent {
        body: create_message_completed_event(None, Some(format!("m{sequence}")), sequence, 0, "t"),
        meta: None,
    }
}

fn into_stream(
    response: ChannelResponse,
) -> futures::stream::BoxStream<'static, Result<Bytes, adam_channel::BoxError>> {
    match response.body {
        ResponseBody::Stream(stream) => stream,
        ResponseBody::Bytes(_) => panic!("expected a streamed body"),
    }
}

/// Reads the whole body; the durable stream must end on its own.
async fn text(response: ChannelResponse) -> String {
    let chunks: Vec<Bytes> = tokio::time::timeout(
        Duration::from_secs(5),
        into_stream(response).map(|chunk| chunk.unwrap()).collect(),
    )
    .await
    .expect("the replay closes on its own");
    chunks
        .iter()
        .map(|chunk| std::str::from_utf8(chunk).unwrap().to_string())
        .collect()
}

fn leased_query() -> String {
    format!("?{EVE_STREAM_CONTROL_VERSION_QUERY}={EVE_STREAM_CONTROL_VERSION}")
}

const LEASE_ENDED_LINE: &str = "{\"$eve\":\"stream.lease-ended\",\"version\":1}\n";

fn event_line(event: &StreamEvent) -> Bytes {
    let mut line = serde_json::to_vec(event).expect("serializable event");
    line.push(b'\n');
    Bytes::from(line)
}

fn sequences(body: &str) -> Vec<u64> {
    body.lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["data"]["sequence"]
                .as_u64()
                .unwrap()
        })
        .collect()
}

/// "establishes the NDJSON body before the first durable event"
#[tokio::test]
async fn establishes_the_ndjson_body_before_the_first_durable_event() {
    let harness = Harness::new(none_input());
    let response = harness.stream("").await;
    let mut stream = into_stream(response);
    let first = tokio::time::timeout(Duration::from_millis(250), stream.next())
        .await
        .expect("Timed out waiting for the NDJSON response body")
        .unwrap()
        .unwrap();
    assert_eq!(first, Bytes::from_static(b"\n"));
}

/// "cancels the durable stream when the request aborts"
#[tokio::test]
async fn cancels_the_durable_stream_when_the_request_aborts() {
    let harness = Harness::new(none_input());
    let request = ChannelRequest::new(
        Method::GET,
        "https://eve.test/eve/v1/session/test-session-id/stream"
            .parse()
            .unwrap(),
    );
    let abort = request.abort.clone();
    let response = harness.stream_request(request).await;
    let mut stream = into_stream(response);
    stream.next().await;
    abort.cancel();
    let rest = tokio::time::timeout(Duration::from_secs(5), async {
        while stream.next().await.is_some() {}
    })
    .await;
    assert!(rest.is_ok(), "the response ends after the abort");
    drop(stream);
    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
}

/// "forwards start index %i to the durable stream"
#[tokio::test]
async fn forwards_start_index_to_the_durable_stream() {
    for start_index in [-1_i64, 42] {
        let harness = Harness::new(none_input());
        let response = harness.stream(&format!("?startIndex={start_index}")).await;
        assert_eq!(response.status, StatusCode::OK, "{start_index}");
        let calls = harness.runtime.stream_calls.lock().clone();
        assert_eq!(calls.len(), 1, "{start_index}");
        assert_eq!(calls[0].start_index, Some(start_index), "{start_index}");
    }
}

/// "rejects a non-decimal-integer start index %j"
#[tokio::test]
async fn rejects_a_non_decimal_integer_start_index() {
    for start_index in ["1.5", "1junk", "0x10", "1e2", ""] {
        let harness = Harness::new(none_input());
        let response = harness.stream(&format!("?startIndex={start_index}")).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{start_index:?}");
        assert!(harness.runtime.stream_calls.lock().is_empty());
    }
}

/// "omits the tail index by default without paying for the lookup"
#[tokio::test]
async fn omits_the_tail_index_by_default_without_paying_for_the_lookup() {
    let harness = Harness::new(none_input());
    let response = harness.stream("").await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.header("x-eve-stream-tail-index"), None);
    assert_eq!(*harness.runtime.tail_calls.lock(), 0);
}

/// "reports the durable tail index when the request opts in"
#[tokio::test]
async fn reports_the_durable_tail_index_when_the_request_opts_in() {
    let harness = Harness::new(none_input());
    *harness.runtime.tail_index.lock() = 41;
    let response = harness.stream("?includeTailIndex=1").await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.header("x-eve-stream-tail-index"), Some("41"));
}

/// "closes a tail-indexed replay after its durable events"
#[tokio::test]
async fn closes_a_tail_indexed_replay_after_its_durable_events() {
    let harness = Harness::new(none_input());
    *harness.runtime.tail_index.lock() = 1;
    *harness.runtime.stream_events.lock() = vec![event(0), event(1)];
    let response = harness.stream("?includeTailIndex=1").await;
    let body = text(response).await;
    assert!(body.starts_with('\n'));
    assert_eq!(sequences(&body), vec![0, 1]);
    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
}

/// "closes a tail-relative replay after the requested durable event"
#[tokio::test]
async fn closes_a_tail_relative_replay_after_the_requested_durable_event() {
    let harness = Harness::new(none_input());
    *harness.runtime.tail_index.lock() = 41;
    *harness.runtime.stream_events.lock() = vec![event(41)];
    let response = harness.stream("?startIndex=-1&includeTailIndex=1").await;
    let body = text(response).await;
    assert!(body.starts_with('\n'));
    assert_eq!(sequences(&body), vec![41]);
    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
}

/// eve `eve-channel/request.stream.test.ts`: "ends a negotiated response after its lease and
/// cancels the source"
#[tokio::test(start_paused = true)]
async fn ends_a_negotiated_response_after_its_lease_and_cancels_the_source() {
    let harness = Harness::new(none_input());
    let response = harness.stream(&leased_query()).await;
    let mut stream = into_stream(response);

    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        Bytes::from_static(b"\n")
    );
    for _ in 0..5 {
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            Bytes::from_static(b"\n")
        );
    }
    let control = stream.next().await.unwrap().unwrap();
    assert_eq!(std::str::from_utf8(&control).unwrap(), LEASE_ENDED_LINE);
    assert!(stream.next().await.is_none());
    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
}

/// eve `eve-channel/request.stream.test.ts`: "resets heartbeats after events without extending
/// the lease"
#[tokio::test(start_paused = true)]
async fn resets_heartbeats_after_events_without_extending_the_lease() {
    let harness = Harness::new(none_input());
    let sender = harness.live_event_sender();
    let response = harness.stream(&leased_query()).await;
    let mut stream = into_stream(response);

    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        Bytes::from_static(b"\n")
    );

    // Force the generator past its lease/heartbeat setup at t=0 (a poll that finds nothing
    // ready), matching eve's timers, which start as soon as the stream is created rather than
    // lazily on whatever wall-clock moment a later read happens to occur.
    let mut probe = Box::pin(stream.next());
    assert!(futures::poll!(probe.as_mut()).is_pending());
    drop(probe);

    tokio::time::advance(Duration::from_secs(9)).await;
    let pushed = event(0);
    sender.send(pushed.clone()).expect("stream still reading");
    assert_eq!(stream.next().await.unwrap().unwrap(), event_line(&pushed));

    // The heartbeat clock resets on the event without extending the 60s lease: not yet due at
    // +9.999s since the event, due at +10s.
    let mut heartbeat = Box::pin(stream.next());
    assert!(futures::poll!(heartbeat.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(9_999)).await;
    assert!(futures::poll!(heartbeat.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(heartbeat.await.unwrap().unwrap(), Bytes::from_static(b"\n"));

    for _ in 0..4 {
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            Bytes::from_static(b"\n")
        );
    }

    let control = stream.next().await.unwrap().unwrap();
    assert_eq!(std::str::from_utf8(&control).unwrap(), LEASE_ENDED_LINE);
    assert!(stream.next().await.is_none());
}

/// eve `eve-channel/request.stream.test.ts`: "does not lease a response when the client does not
/// negotiate controls"
#[tokio::test(start_paused = true)]
async fn does_not_lease_a_response_when_the_client_does_not_negotiate_controls() {
    let harness = Harness::new(none_input());
    let request = ChannelRequest::new(
        Method::GET,
        "https://eve.test/eve/v1/session/test-session-id/stream"
            .parse()
            .unwrap(),
    );
    let abort = request.abort.clone();
    let response = harness.stream_request(request).await;
    let mut stream = into_stream(response);

    assert_eq!(
        stream.next().await.unwrap().unwrap(),
        Bytes::from_static(b"\n")
    );

    let mut pending = Box::pin(stream.next());
    tokio::time::advance(Duration::from_secs(120)).await;
    assert!(futures::poll!(pending.as_mut()).is_pending());

    abort.cancel();
    assert!(pending.await.is_none());
    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
}
