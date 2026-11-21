//! Ports of eve `client/stream-follow.integration.test.ts` ("stream following over real
//! sockets"): the production reqwest transport against a local HTTP/1.1 server that ends,
//! drops, or holds each chunked NDJSON response.
//!
//! eve's fixtures carry `data: {}`; adam validates event payloads, so each event here carries
//! the minimal valid data for its type.

// A real-socket harness: the server paces drops with wall-clock sleeps, as eve's `setTimeout`s.
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::Client;
use adam_client::clock::TokioSleeper;
use adam_client::open_stream::{FollowStreamInput, HeaderResolver, follow_stream_iterable};
use adam_client::transport::{RedirectPolicy, ReqwestTransport};
use adam_client::types::{ClientOptions, StreamOptions};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// How the server finishes one response.
enum Ending {
    /// `res.end()` after the given delay.
    End(u64),
    /// `req.socket.destroy()` after the given delay.
    Destroy(u64),
    /// Keep the connection open until the client goes away.
    Hold,
}

struct Plan {
    headers: Vec<(String, String)>,
    lines: Vec<Value>,
    ending: Ending,
}

struct Request {
    connection: usize,
    url: url::Url,
}

impl Request {
    fn start_index(&self) -> usize {
        self.query("startIndex").map_or(0, |v| v.parse().unwrap())
    }

    fn query(&self, name: &str) -> Option<String> {
        self.url
            .query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }
}

type Handler = dyn Fn(Request) -> Plan + Send + Sync;

/// eve's `listen(createServer(...))`: returns the host and the connection counter.
async fn listen(
    handler: impl Fn(Request) -> Plan + Send + Sync + 'static,
) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = connections.clone();
    let handler: Arc<Handler> = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let connection = counter.fetch_add(1, Ordering::SeqCst) + 1;
            let handler = handler.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&head);
                let target = head.split_whitespace().nth(1).unwrap_or("/");
                let url = url::Url::parse(&format!("http://127.0.0.1{target}")).unwrap();
                let plan = handler(Request { connection, url });

                let mut response = String::from(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\nx-eve-stream-version: 25\r\ntransfer-encoding: chunked\r\n",
                );
                for (name, value) in &plan.headers {
                    response.push_str(&format!("{name}: {value}\r\n"));
                }
                response.push_str("\r\n");
                for line in &plan.lines {
                    let line = format!("{line}\n");
                    response.push_str(&format!("{:x}\r\n{line}\r\n", line.len()));
                }
                if socket.write_all(response.as_bytes()).await.is_err() {
                    return;
                }
                match plan.ending {
                    Ending::End(delay) => {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        let _ = socket.write_all(b"0\r\n\r\n").await;
                        let _ = socket.shutdown().await;
                    }
                    Ending::Destroy(delay) => {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        drop(socket);
                    }
                    Ending::Hold => {
                        let _ = socket.read(&mut buf).await;
                    }
                }
            });
        }
    });
    (host, connections)
}

fn event(kind: &str) -> Value {
    let data = match kind {
        "step.started" => {
            json!({ "modelId": "m", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" })
        }
        "step.completed" => {
            json!({ "finishReason": "stop", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" })
        }
        "message.appended" => {
            json!({ "messageDelta": "hello", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" })
        }
        "session.waiting" => {
            json!({ "continuationToken": "session-id", "wait": "next-user-message" })
        }
        "session.completed" => return json!({ "type": kind }),
        other => panic!("no fixture for {other}"),
    };
    json!({ "type": kind, "data": data })
}

fn kind(value: &Value) -> String {
    value["type"].as_str().unwrap().to_string()
}

fn follow(
    host: &str,
    follow: Option<bool>,
    idle_timeout_ms: Option<u64>,
) -> impl futures::Stream<
    Item = Result<adam_protocol::message::StreamEvent, adam_client::open_stream::OpenStreamError>,
> {
    let resolve_headers: HeaderResolver = Arc::new(|| Box::pin(async { Vec::new() }));
    follow_stream_iterable(
        FollowStreamInput {
            host: host.to_string(),
            route_path: "/eve/v1/session/s/stream".into(),
            start_index: 0,
            follow,
            keep_alive: false,
            resolve_headers,
            redirect: RedirectPolicy::default(),
            signal: None,
            stream_reconnect_policy: None,
            resolve_reconnect_policy: None,
            on_caught_up: None,
            stream_read_idle_timeout_ms: idle_timeout_ms,
        },
        Arc::new(ReqwestTransport::default()),
        Arc::new(TokioSleeper),
    )
}

#[tokio::test]
async fn stays_attached_across_abrupt_drops_and_clean_closes_until_the_boundary_event() {
    let log: Vec<Value> = [
        "step.started",
        "step.completed",
        "step.started",
        "step.completed",
        "step.started",
        "session.waiting",
    ]
    .iter()
    .map(|k| event(k))
    .collect();
    let served = log.clone();
    let (host, connections) = listen(move |request| {
        let index = request.start_index();
        Plan {
            headers: Vec::new(),
            lines: vec![served[index].clone()],
            ending: if index % 2 == 0 {
                Ending::Destroy(80)
            } else {
                Ending::End(0)
            },
        }
    })
    .await;

    let session = Client::new(ClientOptions::new(host))
        .sessions
        .attach("s1", None)
        .unwrap();
    let mut received = Vec::new();
    let mut events = session.stream(StreamOptions::default()).unwrap();
    while let Some(event) = events.next().await {
        let event = event.unwrap();
        received.push(event.event_type().to_string());
        if event.event_type() == "session.waiting" {
            break;
        }
    }
    drop(events);

    assert_eq!(received, log.iter().map(kind).collect::<Vec<_>>());
    assert_eq!(connections.load(Ordering::SeqCst), 6);
    assert_eq!(session.state().session_id, "s1");
    assert_eq!(session.state().stream_index, 6);
}

#[tokio::test]
async fn reconnects_an_open_stream_that_goes_idle_and_continues_from_its_cursor() {
    let events: Vec<Value> = ["step.started", "message.appended", "session.completed"]
        .iter()
        .map(|k| event(k))
        .collect();
    let served = events.clone();
    let (host, connections) = listen(move |request| {
        if request.connection == 1 {
            return Plan {
                headers: Vec::new(),
                lines: vec![served[0].clone()],
                ending: Ending::Hold,
            };
        }
        Plan {
            headers: Vec::new(),
            lines: served[request.start_index()..].to_vec(),
            ending: Ending::Hold,
        }
    })
    .await;

    let mut received = Vec::new();
    let stream = follow(&host, None, Some(50));
    futures::pin_mut!(stream);
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        received.push(event.event_type().to_string());
        if event.event_type() == "session.completed" {
            break;
        }
    }

    assert_eq!(received, events.iter().map(kind).collect::<Vec<_>>());
    assert_eq!(connections.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn gives_up_after_the_idle_reconnect_budget_when_a_settled_run_s_stream_ends_boundary_less() {
    let (host, connections) = listen(|_| Plan {
        headers: Vec::new(),
        lines: Vec::new(),
        ending: Ending::End(10),
    })
    .await;

    let received: Vec<_> = follow(&host, None, None).collect().await;

    assert!(received.is_empty(), "{received:?}");
    assert_eq!(connections.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn bounds_a_follow_false_read_at_the_first_connection_s_tail_across_reconnects() {
    let log: Vec<Value> = [
        "step.started",
        "step.completed",
        "step.started",
        "step.completed",
        "step.started",
        "step.completed",
    ]
    .iter()
    .map(|k| event(k))
    .collect();
    let tail_requests = Arc::new(Mutex::new(Vec::new()));
    let (served, requests) = (log.clone(), tail_requests.clone());
    let (host, connections) = listen(move |request| {
        let index = request.start_index();
        let tail_requested = request.query("includeTailIndex");
        requests.lock().unwrap().push(tail_requested.clone());
        let headers = if tail_requested.as_deref() == Some("1") {
            vec![(
                "x-eve-stream-tail-index".to_string(),
                (served.len() - 1).to_string(),
            )]
        } else {
            Vec::new()
        };
        // The first two connections drop after one event; the third serves the rest and holds
        // the connection open — a live follow would keep waiting.
        if index < 2 {
            Plan {
                headers,
                lines: vec![served[index].clone()],
                ending: Ending::Destroy(40),
            }
        } else {
            Plan {
                headers,
                lines: served[index..].to_vec(),
                ending: Ending::Hold,
            }
        }
    })
    .await;

    let session = Client::new(ClientOptions::new(host))
        .sessions
        .attach("s1", None)
        .unwrap();
    let events = session
        .stream(StreamOptions {
            follow: Some(false),
            ..Default::default()
        })
        .unwrap();
    let received: Vec<String> = events
        .map(|event| event.unwrap().event_type().to_string())
        .collect()
        .await;

    assert_eq!(received, log.iter().map(kind).collect::<Vec<_>>());
    assert_eq!(connections.load(Ordering::SeqCst), 3);
    assert_eq!(
        *tail_requests.lock().unwrap(),
        [Some("1".to_string()), None, None]
    );
    assert_eq!(session.state().stream_index, 6);
}

#[tokio::test]
async fn ends_a_follow_false_read_immediately_when_the_cursor_is_already_past_the_tail() {
    let (host, connections) = listen(|_| Plan {
        headers: vec![("x-eve-stream-tail-index".into(), "-1".into())],
        lines: Vec::new(),
        // Headers without any body: a live follow would idle here waiting for events.
        ending: Ending::Hold,
    })
    .await;

    let received: Vec<_> = follow(&host, Some(false), None).collect().await;

    assert!(received.is_empty(), "{received:?}");
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fails_a_follow_false_read_when_the_server_does_not_report_a_tail_index() {
    let (host, _) = listen(|_| Plan {
        headers: Vec::new(),
        lines: Vec::new(),
        ending: Ending::End(0),
    })
    .await;

    let stream = follow(&host, Some(false), None);
    futures::pin_mut!(stream);
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(
        error.to_string().contains("x-eve-stream-tail-index"),
        "{error}"
    );
}

#[tokio::test]
async fn never_abandons_a_progressing_turn_any_event_resets_the_idle_budget() {
    let events = [
        "step.started",
        "step.completed",
        "step.started",
        "session.completed",
    ];
    let idles_served = Arc::new(Mutex::new(std::collections::HashMap::<usize, usize>::new()));
    let served = idles_served.clone();
    let (host, connections) = listen(move |request| {
        let index = request.start_index();
        let mut served = served.lock().unwrap();
        let count = served.get(&index).copied().unwrap_or(0);
        if index < events.len() && count >= 2 {
            Plan {
                headers: Vec::new(),
                lines: vec![event(events[index])],
                ending: Ending::End(0),
            }
        } else {
            served.insert(index, count + 1);
            Plan {
                headers: Vec::new(),
                lines: Vec::new(),
                ending: Ending::End(10),
            }
        }
    })
    .await;

    let mut received = Vec::new();
    let stream = follow(&host, None, None);
    futures::pin_mut!(stream);
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        received.push(event.event_type().to_string());
        if event.event_type() == "session.completed" {
            break;
        }
    }

    assert_eq!(received, events);
    assert_eq!(connections.load(Ordering::SeqCst), 3 * events.len());
}

mod delivery_lines {
    use adam_client::clock::{FakeSleeper, TokioSleeper};
    use adam_client::open_stream::{
        ResolvedStreamReconnectPolicyOptions, StreamReconnectPolicy, StreamReconnectRetryPolicy,
    };
    use adam_client::transport::{ScriptedResponse, ScriptedTransport, TransportError};
    use adam_client::types::{ClientOptions, SendTurnOptions};
    use adam_client::{
        Client, DeliveryObservationError, DeliveryReadOptions, DeliverySendOptions,
        DeliveryStreamOptions,
    };
    use adam_protocol::{DeliverySessionState, SessionStreamVersion27};
    use bytes::Bytes;
    use futures::StreamExt;
    use serde_json::json;
    use std::sync::Arc;

    fn state() -> DeliverySessionState {
        DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: "s".into(),
            next_line: 0,
        }
    }
    fn response(body: &str) -> ScriptedResponse {
        ScriptedResponse::text(200, body)
            .header("x-eve-stream-version", "27")
            .header("x-eve-session-id", "s")
    }
    fn ack() -> ScriptedResponse {
        ScriptedResponse::json(
            202,
            json!({"ok":true,"status":"accepted","sessionId":"s","deliveryId":"d"}),
        )
        .header("x-eve-stream-version", "27")
    }

    #[tokio::test]
    async fn disabled_reconnect_on_a_send_remains_one_observation_and_never_resends() {
        let transport = Arc::new(ScriptedTransport::new(vec![
            ack(),
            response(
                "{\"at\":\"now\",\"facts\":[{\"type\":\"delivery.admitted\",\"data\":{\"deliveryId\":\"d\"}}]}\n",
            ),
        ]));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let session = client.delivery_sessions().attach(state()).unwrap();
        let delivery = session
            .send(
                "hello".into(),
                DeliverySendOptions {
                    options: SendTurnOptions {
                        stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            delivery
                .result::<serde_json::Value>(DeliveryReadOptions::default())
                .await
                .is_err()
        );
        assert_eq!(
            transport.requests.lock().await.len(),
            2,
            "no automatic resend or follow after Disabled"
        );
    }

    #[tokio::test]
    async fn modern_open_retries_use_the_supplied_existing_policy() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::text(503, "unavailable")
        }));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport.clone(),
            Arc::new(FakeSleeper::new()),
        );
        let session = client.delivery_sessions().attach(state()).unwrap();
        let mut stream = session.stream(DeliveryStreamOptions {
            stream_reconnect_policy: Some(StreamReconnectPolicy::Configured(
                ResolvedStreamReconnectPolicyOptions {
                    stream_open_reconnect_policy: Some(StreamReconnectRetryPolicy {
                        max_attempts: Some(2),
                        base_delay_ms: Some(0),
                        max_delay_ms: Some(0),
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        });
        assert!(matches!(
            stream.next().await,
            Some(Err(DeliveryObservationError::Client(_)))
        ));
        assert_eq!(transport.requests.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn reconnect_discards_partial_bytes_and_resumes_at_the_next_complete_line() {
        let first = ScriptedResponse { status:200,headers:vec![("x-eve-stream-version".into(),"27".into()),("x-eve-session-id".into(),"s".into())],chunks:vec![
            Ok(Bytes::from_static(b"{\"at\":\"now\",\"facts\":[{\"type\":\"delivery.admitted\",\"data\":{\"deliveryId\":\"d\"}}]}\n{\"at\":\"unfinished")),
            Err(TransportError::Disconnected("connection reset".into()))
        ] };
        let transport = Arc::new(ScriptedTransport::new(vec![
            ack(),
            first,
            response(
                "{\"at\":\"later\",\"facts\":[{\"type\":\"delivery.settled\",\"data\":{\"deliveryId\":\"d\",\"outcome\":\"applied\"}}]}\n",
            ),
        ]));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let session = client.delivery_sessions().attach(state()).unwrap();
        let delivery = session
            .send("hello".into(), DeliverySendOptions::default())
            .await
            .unwrap();
        delivery
            .result::<serde_json::Value>(DeliveryReadOptions::default())
            .await
            .unwrap();
        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 3);
        assert!(
            requests[2].url.contains("startIndex=1"),
            "{}",
            requests[2].url
        );
    }

    #[tokio::test]
    async fn unknown_lines_and_position_markers_advance_bounded_source_coverage() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            response("null\n{\"at\":\"now\",\"facts\":[{\"type\":\"future.fact\",\"data\":{}}]}\n{\"$eve\":\"position\",\"next\":4}\n")
            .header("x-eve-stream-tail-index","3")
        }));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport,
            Arc::new(TokioSleeper),
        );
        let session = client.delivery_sessions().attach(state()).unwrap();
        let snapshot = session
            .snapshot(DeliveryReadOptions::default())
            .await
            .unwrap();
        assert!(snapshot.facts.is_empty());
        assert_eq!(snapshot.session.next_line, 4);
        assert_eq!(
            session.state().next_line,
            0,
            "snapshot does not advance handle"
        );
        assert!(
            session
                .stream(DeliveryStreamOptions {
                    follow: false,
                    ..Default::default()
                })
                .collect::<Vec<_>>()
                .await
                .is_empty()
        );
        assert_eq!(session.state().next_line, 4);
        assert!(
            serde_json::from_value::<DeliverySessionState>(
                json!({"sessionId":"s","streamIndex":4})
            )
            .is_err()
        );
    }
}
