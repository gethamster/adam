//! Eve #4794 / #4797: stateful legacy Streamable HTTP session and GET ownership.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::watch;
use tokio::time::{Duration, timeout};

#[derive(Clone, Debug)]
struct SessionRequest {
    method: String,
    rpc: Option<String>,
    session: Option<String>,
    status: u16,
    protocol: Option<String>,
}
#[derive(Default)]
struct SessionState {
    next: u64,
    live: BTreeSet<String>,
    inbound: BTreeSet<String>,
    requests: Vec<SessionRequest>,
}
#[derive(Clone, Copy)]
enum GetFailure {
    Network(usize),
    Http(u16),
}
struct StatefulServer {
    url: String,
    state: Arc<Mutex<SessionState>>,
    changed: watch::Sender<u64>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for StatefulServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl StatefulServer {
    async fn start(stall_delete: bool) -> Self {
        Self::start_with_get_failure(stall_delete, None).await
    }
    async fn start_with_get_failure(stall_delete: bool, failure: Option<GetFailure>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(SessionState::default()));
        let (changed, _) = watch::channel(0);
        let task = tokio::spawn({
            let state = state.clone();
            let changed = changed.clone();
            async move {
                let mut children = tokio::task::JoinSet::new();
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    children.spawn(serve(
                        socket,
                        state.clone(),
                        changed.clone(),
                        stall_delete,
                        failure,
                    ));
                }
            }
        });
        Self {
            url,
            state,
            changed,
            task,
        }
    }
    fn client(&self, discovery: Option<bool>) -> McpConnectionClient {
        McpConnectionClient::new(make_connection(
            &self.url,
            Overrides {
                protocol_version_discovery: discovery,
                forward_principal: None,
                ..Default::default()
            },
        ))
    }
    async fn wait(&self, predicate: impl Fn(&SessionState) -> bool) {
        let mut changes = self.changed.subscribe();
        timeout(Duration::from_secs(2), async {
            loop {
                if predicate(&self.state.lock()) {
                    return;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .expect("stateful server request");
    }
}

async fn read_request(
    socket: &mut tokio::net::TcpStream,
) -> (String, BTreeMap<String, String>, JsonValue) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        assert!(head.len() < 16 * 1024);
        head.push(socket.read_u8().await.unwrap());
    }
    let text = std::str::from_utf8(&head).unwrap();
    let mut lines = text.split("\r\n");
    let method = lines.next().unwrap().split(' ').next().unwrap().to_owned();
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_owned()))
        .collect::<BTreeMap<_, _>>();
    let length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    assert!(length <= 64 * 1024);
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    (
        method,
        headers,
        serde_json::from_slice(&body).unwrap_or(JsonValue::Null),
    )
}

async fn serve(
    mut socket: tokio::net::TcpStream,
    state: Arc<Mutex<SessionState>>,
    changed: watch::Sender<u64>,
    stall_delete: bool,
    failure: Option<GetFailure>,
) {
    let (method, headers, body) = read_request(&mut socket).await;
    let session = headers.get("mcp-session-id").cloned();
    let rpc = body["method"].as_str().map(str::to_owned);
    let (status, result, new_session) = {
        let mut state = state.lock();
        let initialized = method == "POST" && rpc.as_deref() == Some("initialize");
        let known = session.as_ref().is_some_and(|id| state.live.contains(id));
        if initialized {
            state.next += 1;
            let id = format!("stateful-{}", state.next);
            state.live.insert(id.clone());
            (
                200,
                json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"stateful","version":"1"}}),
                Some(id),
            )
        } else if !known {
            (
                if session.is_some() { 404 } else { 400 },
                JsonValue::Null,
                None,
            )
        } else if method == "GET" {
            let status = match failure {
                Some(GetFailure::Http(status)) => status,
                Some(GetFailure::Network(count))
                    if state
                        .requests
                        .iter()
                        .filter(|request| request.method == "GET")
                        .count()
                        < count =>
                {
                    0 // Drop before any response: a genuine network failure.
                }
                _ if state.inbound.insert(session.clone().unwrap()) => 200,
                _ => 409,
            };
            (status, JsonValue::Null, None)
        } else if method == "DELETE" {
            if !stall_delete {
                state.live.remove(session.as_ref().unwrap());
            }
            (200, JsonValue::Null, None)
        } else if rpc.as_deref() == Some("notifications/initialized") {
            (202, JsonValue::Null, None)
        } else if rpc.as_deref() == Some("tools/list") {
            (200, json!({"tools":lookup_tool()}), None)
        } else {
            (400, JsonValue::Null, None)
        }
    };
    state.lock().requests.push(SessionRequest {
        method: method.clone(),
        rpc,
        session: session.clone(),
        status,
        protocol: headers.get("mcp-protocol-version").cloned(),
    });
    changed.send_modify(|revision| *revision += 1);
    if status == 0 {
        return;
    }
    let (mut reader, mut writer) = socket.into_split();
    if (method == "GET" && status == 200) || (method == "DELETE" && stall_delete) {
        if method == "GET" {
            writer.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n: ready\n\n\r\n").await.unwrap();
        }
        let mut byte = [0];
        let _ = reader.read(&mut byte).await;
        if method == "GET" {
            state.lock().inbound.remove(session.as_ref().unwrap());
            changed.send_modify(|revision| *revision += 1);
        }
        return;
    }
    let mut extra = vec![("connection", "close")];
    if let Some(id) = new_session.as_deref() {
        extra.push(("mcp-session-id", id));
    }
    let response =
        serde_json::to_vec(&json!({"jsonrpc":"2.0","id":body["id"],"result":result})).unwrap();
    write_response(&mut writer, status, "application/json", &extra, &response).await;
}

#[tokio::test]
async fn initial_get_network_failure_recovers_one_stream_without_repeating_posts() {
    let server = StatefulServer::start_with_get_failure(false, Some(GetFailure::Network(1))).await;
    let client = server.client(Some(false));
    client.get_tool_metadata().await.unwrap();
    server
        .wait(|state| {
            state
                .requests
                .iter()
                .filter(|request| request.method == "GET")
                .count()
                == 2
        })
        .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    client.close().await;
    let requests = server.state.lock().requests.clone();
    let gets = requests
        .iter()
        .filter(|request| request.method == "GET")
        .collect::<Vec<_>>();
    assert_eq!(gets.len(), 2, "{requests:?}");
    assert_eq!((gets[0].status, gets[1].status), (0, 200));
    assert_eq!(gets[0].session, gets[1].session);
    assert!(requests.iter().all(|request| request.status != 409));
    for method in ["initialize", "notifications/initialized", "tools/list"] {
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.rpc.as_deref() == Some(method))
                .count(),
            1,
            "{requests:?}"
        );
    }
}

fn observed_client(
    server: &StatefulServer,
) -> (
    McpConnectionClient,
    Arc<crate::mcp_http_client::GetRetryObserver>,
) {
    let observer = Arc::new(crate::mcp_http_client::GetRetryObserver::default());
    let mut client = server.client(Some(false));
    client.get_retry_started = Some(observer.clone());
    (client, observer)
}

async fn retry_wait_started(observer: &crate::mcp_http_client::GetRetryObserver) {
    timeout(Duration::from_secs(2), observer.started.notified())
        .await
        .expect("retry timer armed");
}

#[tokio::test]
async fn initial_get_network_retries_stop_after_the_pinned_two_retries() {
    let server = StatefulServer::start_with_get_failure(false, Some(GetFailure::Network(3))).await;
    let (client, observer) = observed_client(&server);
    client.get_tool_metadata().await.unwrap();
    retry_wait_started(&observer).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    retry_wait_started(&observer).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1500)).await;
    tokio::time::resume();
    server
        .wait(|state| {
            state
                .requests
                .iter()
                .filter(|request| request.method == "GET")
                .count()
                == 3
        })
        .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    client.close().await;
    let state = server.state.lock();
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|request| request.method == "GET")
            .count(),
        3
    );
    assert!(
        state
            .requests
            .iter()
            .filter(|request| request.method == "GET")
            .all(|request| request.status == 0)
    );
}

#[tokio::test]
async fn closing_the_client_cancels_an_armed_initial_get_retry_without_a_late_request() {
    let server = StatefulServer::start_with_get_failure(false, Some(GetFailure::Network(1))).await;
    let (client, observer) = observed_client(&server);
    client.get_tool_metadata().await.unwrap();
    retry_wait_started(&observer).await;
    tokio::time::pause();
    client.close().await;
    assert!(
        observer.cancelled.load(std::sync::atomic::Ordering::SeqCst),
        "close must drop the armed retry future before its deadline"
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let state = server.state.lock();
    assert_eq!(
        state
            .requests
            .iter()
            .filter(|request| request.method == "GET")
            .count(),
        1
    );
    // Real-clock DELETE is covered independently: paused time can expire its
    // best-effort network deadline before the loopback socket makes progress.
}

#[tokio::test]
async fn closing_an_attached_common_get_cancels_its_socket_without_reopening() {
    let server = StatefulServer::start(false).await;
    let client = server.client(Some(false));
    client.get_tool_metadata().await.unwrap();
    server.wait(|state| state.inbound.len() == 1).await;
    client.close().await;
    server.wait(|state| state.inbound.is_empty()).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    assert_eq!(
        server
            .state
            .lock()
            .requests
            .iter()
            .filter(|request| request.method == "GET")
            .count(),
        1
    );
}

#[tokio::test]
async fn initial_get_status_failures_are_not_network_retries() {
    use rmcp::transport::streamable_http_client::StreamableHttpClient;
    for status in [401, 403, 404, 405, 500] {
        let server =
            StatefulServer::start_with_get_failure(false, Some(GetFailure::Http(status))).await;
        server.state.lock().live.insert("fixture-session".into());
        let client = CredentialHttpClient::new(make_connection(&server.url, Overrides::default()));
        let response = client
            .get_stream(
                server.url.clone().into(),
                Some("fixture-session".into()),
                None,
                None,
                [(
                    http::HeaderName::from_static("mcp-protocol-version"),
                    http::HeaderValue::from_static("2025-11-25"),
                )]
                .into(),
            )
            .await;
        assert!(response.is_err());
        assert_eq!(
            server.state.lock().requests.len(),
            1,
            "HTTP {status} must not retry"
        );
    }
}

#[tokio::test]
async fn modern_and_resuming_gets_do_not_gain_initial_open_retries() {
    use rmcp::transport::streamable_http_client::StreamableHttpClient;
    for (version, resume) in [(Some("2026-07-28"), None), (None, Some("event-1"))] {
        let server =
            StatefulServer::start_with_get_failure(false, Some(GetFailure::Network(3))).await;
        server.state.lock().live.insert("fixture-session".into());
        let client = CredentialHttpClient::new(make_connection(&server.url, Overrides::default()));
        let headers = version
            .map(|version| {
                [(
                    http::HeaderName::from_static("mcp-protocol-version"),
                    http::HeaderValue::from_static(version),
                )]
                .into()
            })
            .unwrap_or_default();
        let response = client
            .get_stream(
                server.url.clone().into(),
                Some("fixture-session".into()),
                resume.map(str::to_owned),
                None,
                headers,
            )
            .await;
        assert!(response.is_err());
        assert_eq!(server.state.lock().requests.len(), 1);
    }
}

#[tokio::test]
async fn authored_modern_protocol_disables_retries_and_reserved_resume_header_stays_rejected() {
    use rmcp::transport::streamable_http_client::StreamableHttpClient;
    for (name, value) in [
        ("mcp-protocol-version", "2026-07-28"),
        ("last-event-id", "authored-event"),
    ] {
        let server =
            StatefulServer::start_with_get_failure(false, Some(GetFailure::Network(3))).await;
        server.state.lock().live.insert("fixture-session".into());
        let client = CredentialHttpClient::new(make_connection(
            &server.url,
            Overrides {
                headers: Some(HeadersDefinition::Map(
                    [(name.into(), HeaderValue::Static(value.into()))].into(),
                )),
                ..Default::default()
            },
        ));
        let response = client
            .get_stream(
                server.url.clone().into(),
                Some("fixture-session".into()),
                None,
                None,
                [(
                    http::HeaderName::from_static("mcp-protocol-version"),
                    http::HeaderValue::from_static("2025-11-25"),
                )]
                .into(),
            )
            .await;
        assert!(response.is_err());
        let state = server.state.lock();
        assert_eq!(
            state.requests.len(),
            if name == "mcp-protocol-version" { 1 } else { 0 },
            "outbound {name}={value} must not gain legacy retries"
        );
        if name == "mcp-protocol-version" {
            assert_eq!(state.requests[0].protocol.as_deref(), Some(value));
        }
        // The pinned backend rejects authored Last-Event-ID before I/O; it must
        // remain a terminal local error rather than enter network retry logic.
    }
}

#[tokio::test]
async fn default_discovery_connects_to_a_stateful_legacy_http_server() {
    let server = StatefulServer::start(false).await;
    let client = server.client(None);
    let metadata = client.get_tool_metadata().await;
    assert!(metadata.is_ok(), "{metadata:?}");
    client.close().await;
    let requests = server.state.lock().requests.clone();
    assert_eq!(requests[0].rpc.as_deref(), Some("server/discover"));
    assert_eq!(requests[0].status, 400);
    assert_eq!(requests[1].rpc.as_deref(), Some("initialize"));
    assert!(requests.iter().all(|request| request.status != 409));
}

#[tokio::test]
async fn closing_distinct_clients_deletes_each_stateful_session_exactly_once() {
    let server = StatefulServer::start(false).await;
    for _ in 0..2 {
        let client = server.client(Some(false));
        assert_eq!(client.get_tool_metadata().await.unwrap().len(), 1);
        client.close().await;
    }
    let state = server.state.lock();
    let deletes = state
        .requests
        .iter()
        .filter(|request| request.method == "DELETE")
        .collect::<Vec<_>>();
    assert_eq!(deletes.len(), 2);
    assert!(deletes.iter().all(|request| request.status == 200));
    assert_ne!(deletes[0].session, deletes[1].session);
    assert!(state.live.is_empty());
}

#[tokio::test]
async fn inbound_get_starts_after_initialization_and_stays_single_flight() {
    let server = StatefulServer::start(false).await;
    let client = server.client(Some(false));
    client.get_tool_metadata().await.unwrap();
    server
        .wait(|state| state.requests.iter().any(|request| request.method == "GET"))
        .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    let requests = server.state.lock().requests.clone();
    let gets = requests
        .iter()
        .filter(|request| request.method == "GET")
        .collect::<Vec<_>>();
    assert_eq!(gets.len(), 1, "{requests:?}");
    assert_eq!(gets[0].status, 200);
    assert!(gets[0].session.is_some());
    assert!(
        requests
            .iter()
            .position(|request| request.rpc.as_deref() == Some("notifications/initialized"))
            .unwrap()
            < requests
                .iter()
                .position(|request| request.method == "GET")
                .unwrap()
    );
    tokio::time::resume();
    client.close().await;
}

#[tokio::test]
async fn stalled_session_delete_is_bounded_by_the_native_five_second_deadline() {
    let server = StatefulServer::start(true).await;
    let client = Arc::new(server.client(Some(false)));
    client.get_tool_metadata().await.unwrap();
    let close = tokio::spawn({
        let client = client.clone();
        async move { client.close().await }
    });
    server
        .wait(|state| {
            state
                .requests
                .iter()
                .any(|request| request.method == "DELETE")
        })
        .await;
    tokio::time::pause();
    assert!(!close.is_finished());
    // Network arrival follows the library's timer creation; assert the upper bound
    // without assuming that real I/O consumed less than one millisecond beforehand.
    tokio::time::advance(Duration::from_secs(5)).await;
    timeout(Duration::from_secs(1), close)
        .await
        .expect("five-second cleanup must settle")
        .unwrap();
    tokio::time::resume();
}
