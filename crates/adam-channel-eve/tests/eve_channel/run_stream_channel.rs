//! Port of eve's `test/eve-run-stream-channel.test.ts` ("eveChannel GET stream"): the stream
//! route forwards `startIndex` into the durable event stream and re-serializes it as NDJSON.
//!
//! eve's mock `attachSession` returns a session whose `getEventStream` yields the scripted events;
//! here the route attaches through the real `create_attach_session_fn` over [`MockRuntime`], which
//! records each `get_event_stream` call (session id and options). eve also asserts the route
//! attached the session before rejecting a bad `startIndex`; adam's attach is a lazy handle that
//! reaches the runtime only when the stream is read, so that case asserts no stream was opened.
//!
//! [`MockRuntime`]: crate::support::MockRuntime

// Bounded waits on a test HTTP body; never workflow code.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::time::Duration;

use adam_channel::http::{ChannelRequest, ChannelResponse, ResponseBody};
use adam_protocol::{StreamEvent, create_message_completed_event, create_session_waiting_event};
use bytes::Bytes;
use futures::StreamExt;
use http::{Method, StatusCode};
use parking_lot::Mutex;
use serde_json::Value;

use crate::support::{Harness, none_input};

const STREAM_ROUTE: &str = "/eve/v1/session/:sessionId/stream";

fn harness(events: Vec<StreamEvent>) -> Harness {
    let harness = Harness::new(none_input());
    *harness.runtime.stream_events.lock() = events;
    *harness.runtime.stream_stays_open.lock() = false;
    harness
}

async fn get(harness: &Harness, url: &str, session_id: Option<&str>) -> ChannelResponse {
    let params: BTreeMap<String, String> = session_id
        .map(|id| [("sessionId".to_string(), id.to_string())].into())
        .unwrap_or_default();
    harness
        .fire_with_params(
            Method::GET,
            STREAM_ROUTE,
            ChannelRequest::new(Method::GET, url.parse().unwrap()),
            params,
        )
        .await
}

fn completed(message: &str) -> StreamEvent {
    StreamEvent {
        body: create_message_completed_event(None, Some(message.into()), 0, 0, "turn-1"),
        meta: None,
    }
}

async fn text(response: ChannelResponse) -> String {
    let ResponseBody::Stream(stream) = response.body else {
        panic!("expected a streamed body");
    };
    let chunks: Vec<Bytes> = tokio::time::timeout(
        Duration::from_secs(5),
        stream.map(|chunk| chunk.unwrap()).collect(),
    )
    .await
    .expect("the replay closes on its own");
    chunks
        .iter()
        .map(|chunk| std::str::from_utf8(chunk).unwrap().to_string())
        .collect()
}

fn start_indexes(calls: &Mutex<Vec<adam_protocol::GetEventStreamOptions>>) -> Vec<Option<i64>> {
    calls.lock().iter().map(|call| call.start_index).collect()
}

#[tokio::test]
async fn forwards_the_start_index_query_parameter_into_attach_session_get_event_stream() {
    let harness = harness(vec![completed("second turn reply")]);
    let response = get(
        &harness,
        "https://example.com/eve/v1/session/session_xyz/stream?startIndex=42",
        Some("session_xyz"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    text(response).await;
    assert_eq!(start_indexes(&harness.runtime.stream_calls), vec![Some(42)]);
    assert_eq!(*harness.runtime.stream_sessions.lock(), vec!["session_xyz"]);
}

#[tokio::test]
async fn passes_start_index_undefined_when_the_query_parameter_is_absent() {
    let harness = harness(vec![]);
    let response = get(
        &harness,
        "https://example.com/eve/v1/session/session_xyz/stream",
        Some("session_xyz"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    text(response).await;
    assert_eq!(start_indexes(&harness.runtime.stream_calls), vec![None]);
}

#[tokio::test]
async fn accepts_negative_tail_relative_start_index_values() {
    let harness = harness(vec![]);
    let response = get(
        &harness,
        "https://example.com/eve/v1/session/session_xyz/stream?startIndex=-3",
        Some("session_xyz"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    text(response).await;
    assert_eq!(start_indexes(&harness.runtime.stream_calls), vec![Some(-3)]);
}

#[tokio::test]
async fn rejects_non_integer_start_index_values_with_400() {
    let harness = harness(vec![]);
    let response = get(
        &harness,
        "https://example.com/eve/v1/session/session_xyz/stream?startIndex=banana",
        Some("session_xyz"),
    )
    .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.runtime.stream_calls.lock().is_empty());
}

#[tokio::test]
async fn returns_400_when_the_session_id_path_parameter_is_missing() {
    let harness = harness(vec![]);
    let response = get(&harness, "https://example.com/eve/v1/session//stream", None).await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.runtime.stream_calls.lock().is_empty());
}

#[tokio::test]
async fn re_serializes_the_parsed_event_stream_as_ndjson_bytes() {
    let harness = harness(vec![
        completed("hello"),
        StreamEvent {
            body: create_session_waiting_event("session-id"),
            meta: None,
        },
    ]);
    let response = get(
        &harness,
        "https://example.com/eve/v1/session/session_xyz/stream",
        Some("session_xyz"),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    let body = text(response).await;
    let lines: Vec<&str> = body.trim().split('\n').collect();
    assert_eq!(lines.len(), 2);
    let first: Value = serde_json::from_str(lines[0]).unwrap();
    let second: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(first["type"], "message.completed");
    assert_eq!(second["type"], "session.waiting");
}
