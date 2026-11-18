//! Port of eve's `public/channels/eve-subagent-stream.test.ts`: `describe("eveChannel remote
//! subagent stream")`.
//!
//! this branch: wiremock buffers a mock response instead of trickling bytes, so "proxies an exact
//! remote binding incrementally with authored credentials and cursors" verifies status, header and
//! full-body passthrough rather than the two-read incremental assertion eve makes; it also checks
//! `init.headers`/`init.cache` more narrowly than eve's exact-object equality (matching the
//! authored `authorization`/`x-authored` values and the absence of the inbound `cookie`, rather
//! than the literal on-the-wire header set, since reqwest and `fetch` do not send an identical
//! header set for otherwise-equivalent requests) and drops the `init.signal.aborted` assertion
//! (adam's `ChannelRequest` has no fetch-`AbortSignal` analog to inspect; the abort wiring itself
//! is already covered by `stream.rs`'s "cancels the durable stream when the request aborts").

use std::sync::Arc;
use std::sync::atomic::Ordering;

use adam_channel::http::ChannelRequest;
use adam_channel::route_context::{
    RemoteAgentStreamHeadersInput, RemoteAgentStreamHeadersResolver,
};
use adam_channel_eve::EveChannelInput;
use adam_protocol::routes::EVE_SUBAGENT_STREAM_ROUTE_PATTERN;
use adam_protocol::{
    StreamEvent, SubagentCalledInput, SubagentRemoteInfo, create_subagent_called_event,
};
use http::{Method, StatusCode};
use parking_lot::Mutex;

use crate::support::{Harness, none_input, skipping};

const PARENT_SESSION_ID: &str = "parent-1";
const CALL_ID: &str = "call-1";
const CHILD_SESSION_ID: &str = "child-1";

fn params() -> std::collections::BTreeMap<String, String> {
    [
        ("parentSessionId", PARENT_SESSION_ID),
        ("callId", CALL_ID),
        ("childSessionId", CHILD_SESSION_ID),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect()
}

fn proxy_request(headers: &[(&'static str, &str)], query: &str) -> ChannelRequest {
    let url = format!(
        "https://parent.example/eve/v1/session/{PARENT_SESSION_ID}/subagents/{CALL_ID}/{CHILD_SESSION_ID}/stream{query}"
    );
    headers.iter().fold(
        ChannelRequest::new(Method::GET, url.parse().unwrap()),
        |r, (n, v)| r.with_header(n, v),
    )
}

fn remote_called_event(call_id: &str, url: &str) -> StreamEvent {
    StreamEvent {
        body: create_subagent_called_event(SubagentCalledInput {
            agent_id: None,
            call_id: call_id.to_string(),
            child_session_id: CHILD_SESSION_ID.to_string(),
            session_id: PARENT_SESSION_ID.to_string(),
            sequence: 1,
            name: "research".to_string(),
            remote: Some(SubagentRemoteInfo {
                resolver_id: Some("subagents/research".to_string()),
                url: url.to_string(),
            }),
            tool_name: "research".to_string(),
            turn_id: "turn-1".to_string(),
            workflow_id: "workflow-1".to_string(),
        }),
        meta: None,
    }
}

fn local_called_event() -> StreamEvent {
    StreamEvent {
        body: create_subagent_called_event(SubagentCalledInput {
            agent_id: None,
            call_id: CALL_ID.to_string(),
            child_session_id: CHILD_SESSION_ID.to_string(),
            session_id: PARENT_SESSION_ID.to_string(),
            sequence: 1,
            name: "research".to_string(),
            remote: None,
            tool_name: "research".to_string(),
            turn_id: "turn-1".to_string(),
            workflow_id: "workflow-1".to_string(),
        }),
        meta: None,
    }
}

fn seed(harness: &Harness, events: Vec<StreamEvent>) {
    *harness.runtime.tail_index.lock() = events.len() as i64 - 1;
    *harness.runtime.stream_events.lock() = events;
}

/// "authenticates before reading the parent or fetching upstream"
#[tokio::test]
async fn authenticates_before_reading_the_parent_or_fetching_upstream() {
    let harness = Harness::new(EveChannelInput::new(vec![skipping()]));
    seed(
        &harness,
        vec![remote_called_event(CALL_ID, "https://remote.example/base")],
    );

    let response = harness
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(&[], ""),
            params(),
        )
        .await;

    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(*harness.runtime.tail_calls.lock(), 0);
}

/// "rejects a forged tuple and a local child without fetching upstream"
#[tokio::test]
async fn rejects_a_forged_tuple_and_a_local_child_without_fetching_upstream() {
    let forged = Harness::new(none_input());
    seed(
        &forged,
        vec![remote_called_event(
            "different-call",
            "https://remote.example/base",
        )],
    );
    let forged_response = forged
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(&[], ""),
            params(),
        )
        .await;
    assert_eq!(forged_response.status, StatusCode::NOT_FOUND);

    let local = Harness::new(none_input());
    seed(&local, vec![local_called_event()]);
    let local_response = local
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(&[], ""),
            params(),
        )
        .await;
    assert_eq!(local_response.status, StatusCode::NOT_FOUND);
}

/// "returns 404 without fetching when the authored remote resolver no longer matches"
#[tokio::test]
async fn returns_404_without_fetching_when_the_authored_remote_resolver_no_longer_matches() {
    let harness = Harness::new(none_input()).with_resolve_headers(
        RemoteAgentStreamHeadersResolver::new(|_input: RemoteAgentStreamHeadersInput| async {
            Err::<std::collections::BTreeMap<String, String>, adam_channel::BoxError>(
                "remote URL mismatch".into(),
            )
        }),
    );
    seed(
        &harness,
        vec![remote_called_event(CALL_ID, "https://remote.example/base")],
    );

    let response = harness
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(&[], ""),
            params(),
        )
        .await;

    assert_eq!(response.status, StatusCode::NOT_FOUND);
}

/// A matcher requiring exactly the authored credentials and no forwarded inbound cookie/auth.
struct AuthoredHeadersOnly;

impl wiremock::Match for AuthoredHeadersOnly {
    fn matches(&self, request: &wiremock::Request) -> bool {
        request
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            == Some("Bearer authored")
            && request
                .headers
                .get("x-authored")
                .and_then(|v| v.to_str().ok())
                == Some("yes")
            && request.headers.get("cookie").is_none()
    }
}

/// "proxies an exact remote binding incrementally with authored credentials and cursors"
#[tokio::test]
async fn proxies_an_exact_remote_binding_incrementally_with_authored_credentials_and_cursors() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/eve/v1/session/child-1/stream"))
        .and(wiremock::matchers::query_param("startIndex", "-3"))
        .and(wiremock::matchers::query_param("includeTailIndex", "1"))
        .and(AuthoredHeadersOnly)
        .respond_with(
            wiremock::ResponseTemplate::new(206)
                .insert_header("x-eve-stream-format", "ndjson")
                .insert_header("x-eve-stream-tail-index", "8")
                .insert_header("x-eve-stream-version", "21")
                .set_body_raw(
                    b"{\"first\":true}\n{\"second\":true}\n".to_vec(),
                    "application/x-ndjson; charset=utf-8",
                ),
        )
        .expect(1)
        .mount(&server)
        .await;

    let resolve_calls = Arc::new(Mutex::new(Vec::<RemoteAgentStreamHeadersInput>::new()));
    let resolver = RemoteAgentStreamHeadersResolver::new({
        let resolve_calls = resolve_calls.clone();
        move |input: RemoteAgentStreamHeadersInput| {
            resolve_calls.lock().push(input);
            async move {
                let mut headers = std::collections::BTreeMap::new();
                headers.insert("authorization".to_string(), "Bearer authored".to_string());
                headers.insert("x-authored".to_string(), "yes".to_string());
                Ok(headers)
            }
        }
    });
    let harness = Harness::new(none_input()).with_resolve_headers(resolver);
    seed(&harness, vec![remote_called_event(CALL_ID, &server.uri())]);

    let response = harness
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(
                &[
                    ("authorization", "Bearer inbound"),
                    ("cookie", "parent=session"),
                ],
                "?startIndex=-3&includeTailIndex=true",
            ),
            params(),
        )
        .await;

    assert!(harness.runtime.stream_cancelled.load(Ordering::SeqCst));
    assert_eq!(
        resolve_calls.lock().clone(),
        vec![RemoteAgentStreamHeadersInput {
            parent_session_id: PARENT_SESSION_ID.into(),
            call_id: CALL_ID.into(),
            child_session_id: CHILD_SESSION_ID.into(),
            name: "research".to_string(),
            resolver_id: Some("subagents/research".to_string()),
            url: server.uri(),
        }]
    );
    assert_eq!(response.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.header("x-eve-stream-format"), Some("ndjson"));
    assert_eq!(response.header("x-eve-stream-tail-index"), Some("8"));
    let body = response.collect_body().await.unwrap();
    assert_eq!(body.as_ref(), b"{\"first\":true}\n{\"second\":true}\n");
}

/// "passes through upstream HTTP error status, headers, and body"
#[tokio::test]
async fn passes_through_upstream_http_error_status_headers_and_body() {
    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .respond_with(
            wiremock::ResponseTemplate::new(403)
                .insert_header("x-eve-stream-version", "21")
                .set_body_raw(b"remote denied".to_vec(), "text/plain"),
        )
        .mount(&server)
        .await;

    let harness = Harness::new(none_input()).with_resolve_headers(
        RemoteAgentStreamHeadersResolver::new(|_input: RemoteAgentStreamHeadersInput| async {
            Ok::<_, adam_channel::BoxError>(std::collections::BTreeMap::new())
        }),
    );
    seed(&harness, vec![remote_called_event(CALL_ID, &server.uri())]);

    let response = harness
        .fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            proxy_request(&[], ""),
            params(),
        )
        .await;

    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(response.header("x-eve-stream-version"), Some("21"));
    let body = response.collect_body().await.unwrap();
    assert_eq!(body.as_ref(), b"remote denied");
}
