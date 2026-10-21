//! Proves the fixed connection tools through a real `connections-agent serve` process and a
//! real in-test MCP server. The scripted model searches the catalog, then calls
//! `connection_execute` with the discovered connection/tool pair. The stream retains the parent
//! result and nested `helper__greet` observation; bounded wire capture proves discovery, listing
//! and exactly one remote `tools/call` with the authored input.

// A test harness driving a real server (and a real in-test MCP server) legitimately reads the
// wall clock for its own deadlines and drives real I/O; the workspace lint exists for workflow
// bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rmcp::ErrorData;
use rmcp::RoleServer;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use tokio_util::sync::CancellationToken;

// --------------------------------------------------------------------------------------------
// The in-test MCP server: one tool, "greet". Hand-implemented (no `#[tool_router]`) so the
// dispatch is explicit and easy to audit: `tools/list` advertises `greet`, `tools/call` runs it.
// --------------------------------------------------------------------------------------------

#[derive(Clone)]
struct HelperServer;

fn greet_tool() -> Tool {
    let schema = serde_json::json!({
        "type": "object",
        "properties": { "name": { "type": "string", "description": "who to greet" } },
        "required": ["name"],
    });
    let schema = schema.as_object().cloned().unwrap_or_default();
    Tool::new("greet", "Greets someone by name", schema)
}

impl ServerHandler for HelperServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions("A tiny greeting server.")
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult {
            tools: vec![greet_tool()],
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name != "greet" {
            return Err(ErrorData::method_not_found::<
                rmcp::model::CallToolRequestMethod,
            >());
        }
        let name = request
            .arguments
            .as_ref()
            .and_then(|arguments| arguments.get("name"))
            .and_then(|value| value.as_str())
            .unwrap_or("there")
            .to_string();
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "Hello, {name}! (from helper)"
        ))])
        .into())
    }
}

type WireRequests = Arc<Mutex<Vec<serde_json::Value>>>;

/// Spawns the real MCP server and retains its synthetic JSON-RPC requests.
async fn spawn_helper_mcp_server() -> (String, CancellationToken, WireRequests) {
    let ct = CancellationToken::new();
    let config = StreamableHttpServerConfig::default().with_cancellation_token(ct.child_token());
    let service: StreamableHttpService<HelperServer, LocalSessionManager> =
        StreamableHttpService::new(|| Ok(HelperServer), Default::default(), config);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = requests.clone();
    let router =
        axum::Router::new()
            .nest_service("/mcp", service)
            .layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let observed = observed.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let bytes = axum::body::to_bytes(body, 64 * 1024).await.unwrap();
                        if let Ok(message) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                            observed.lock().unwrap().push(message);
                        }
                        next.run(axum::extract::Request::from_parts(
                            parts,
                            axum::body::Body::from(bytes),
                        ))
                        .await
                    }
                },
            ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let ct_clone = ct.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move { ct_clone.cancelled_owned().await })
            .await;
    });
    (format!("http://{addr}/mcp"), ct, requests)
}

// --------------------------------------------------------------------------------------------
// The spawned `connections-agent serve` process (mirrors `e2e/fixtures/memory`'s harness).
// --------------------------------------------------------------------------------------------

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

struct Server {
    child: Child,
    port: u16,
    log: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

fn start_server(port: u16, db: &Path, helper_mcp_url: &str) -> Server {
    let root = fixture_root();
    let log = db.with_extension("serve.log");
    let file = std::fs::File::create(&log).expect("create the server log");
    let child = Command::new(env!("CARGO_BIN_EXE_connections-agent"))
        .arg("serve")
        .arg("--dev")
        .arg("--port")
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&root)
        .env("ADAM_MOCK_SCRIPT", root.join("mock.json"))
        .env("HELPER_MCP_URL", helper_mcp_url)
        .env("ADAM_DB", db)
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(file.try_clone().expect("clone the log handle"))
        .stderr(file)
        .spawn()
        .expect("spawn connections-agent serve");
    let server = Server { child, port, log };
    wait_for_health(&server);
    server
}

fn wait_for_health(server: &Server) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let probe = curl(&[
            "-sS",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            &format!("{}/eve/v1/health", server.base()),
        ]);
        if probe.body.trim() == "200" {
            return;
        }
        assert!(
            Instant::now() <= deadline,
            "the server never became healthy on port {}\n--- server log ---\n{}",
            server.port,
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

struct CurlOutput {
    body: String,
    headers: String,
}

impl CurlOutput {
    fn header(&self, name: &str) -> Option<String> {
        let prefix = format!("{}:", name.to_ascii_lowercase());
        self.headers
            .lines()
            .find(|line| line.to_ascii_lowercase().starts_with(&prefix))
            .map(|line| line[line.find(':').unwrap() + 1..].trim().to_string())
    }

    fn status(&self) -> u16 {
        self.headers
            .lines()
            .filter(|line| line.starts_with("HTTP/"))
            .filter_map(|line| line.split_whitespace().nth(1))
            .filter_map(|code| code.parse().ok())
            .next_back()
            .unwrap_or(0)
    }

    fn events(&self) -> Vec<serde_json::Value> {
        self.body
            .lines()
            .filter(|line| !line.trim().is_empty())
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect()
    }

    fn event_types(&self) -> Vec<String> {
        self.events()
            .iter()
            .filter_map(|event| event.get("type").and_then(|v| v.as_str()))
            .map(str::to_string)
            .collect()
    }
}

fn curl(args: &[&str]) -> CurlOutput {
    let header_file = std::env::temp_dir().join(format!(
        "adam-curl-{}-{:?}.headers",
        std::process::id(),
        std::thread::current().id()
    ));
    let output = Command::new("curl")
        .arg("--max-time")
        .arg("30")
        .arg("-D")
        .arg(&header_file)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run curl");
    let headers = std::fs::read_to_string(&header_file).unwrap_or_default();
    let _ = std::fs::remove_file(&header_file);
    CurlOutput {
        body: String::from_utf8_lossy(&output.stdout).into_owned(),
        headers,
    }
}

fn post_json(server: &Server, path: &str, body: &str) -> CurlOutput {
    curl(&[
        "-sS",
        "-X",
        "POST",
        "-H",
        "content-type: application/json",
        "-d",
        body,
        &format!("{}{path}", server.base()),
    ])
}

fn read_stream(server: &Server, session_id: &str, start_index: i64) -> CurlOutput {
    curl(&[
        "-N",
        "-sS",
        &format!(
            "{}/eve/v1/session/{session_id}/stream?startIndex={start_index}&includeTailIndex=1&streamControlVersion=1",
            server.base()
        ),
    ])
}

fn await_waiting(server: &Server, session_id: &str, expected: usize, secs: u64) -> CurlOutput {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let stream = read_stream(server, session_id, 0);
        let types = stream.event_types();
        if types.iter().filter(|t| *t == "session.waiting").count() >= expected {
            return stream;
        }
        assert!(
            Instant::now() <= deadline,
            "session {session_id} never reached {expected} session.waiting event(s); saw {types:?}\n--- server log ---\n{}",
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
}

fn session_id(response: &CurlOutput) -> String {
    response
        .header("x-eve-session-id")
        .unwrap_or_else(|| panic!("no x-eve-session-id header in:\n{}", response.headers))
}

/// Search returns a connection/tool pair; execute reaches that live MCP tool and returns its text.
#[tokio::test(flavor = "multi_thread")]
async fn fixed_connection_search_then_execute_the_discovered_mcp_tool() {
    let (helper_mcp_url, helper_ct, requests) = spawn_helper_mcp_server().await;

    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let server = start_server(free_port(), &db, &helper_mcp_url);

    // --- turn 1: connection_search discovers the `greet` tool ---------------------------------
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"say hi to Ada"}"#);
    assert_eq!(
        created.status(),
        202,
        "{}\n{}",
        created.headers,
        created.body
    );
    let sid = session_id(&created);
    let after_search = await_waiting(&server, &sid, 1, 90);
    let search_result = after_search
        .events()
        .into_iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["toolName"] == "connection_search"
        })
        .unwrap_or_else(|| {
            panic!(
                "connection_search never produced an action.result: {:?}\n--- server log ---\n{}",
                after_search.event_types(),
                server.logs()
            )
        });
    assert_eq!(
        search_result["data"]["status"], "completed",
        "connection_search did not execute: {search_result}"
    );
    let output = &search_result["data"]["result"]["output"];
    let matched = output["tools"]
        .as_array()
        .expect("connection_search returns ranked tools")
        .iter()
        .any(|item| item["connection"] == "helper" && item["tool"] == "greet");
    assert!(
        matched,
        "connection_search never discovered helper__greet: {output}"
    );

    // --- turn 2: the fixed executor calls the discovered connection/tool pair ------------------
    let sent = post_json(
        &server,
        &format!("/eve/v1/session/{sid}"),
        r#"{"message":"now call it"}"#,
    );
    assert_eq!(sent.status(), 202, "{}\n{}", sent.headers, sent.body);
    let after_call = await_waiting(&server, &sid, 2, 90);
    let call_result = after_call
        .events()
        .into_iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["toolName"] == "connection_execute"
        })
        .unwrap_or_else(|| {
            panic!(
                "connection_execute never produced an action.result: {:?}\n--- server log ---\n{}",
                after_call.event_types(),
                server.logs()
            )
        });
    assert_eq!(
        call_result["data"]["status"],
        "completed",
        "connection_execute did not execute: {call_result}\n--- server log ---\n{}",
        server.logs()
    );
    let call_output = call_result["data"]["result"]["output"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| call_result["data"]["result"]["output"].to_string());
    assert!(
        call_output.contains("Hello, Ada!"),
        "the live MCP server's own text never reached the parent: {call_output}"
    );

    let events = after_call.events();
    let nested = events
        .iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["toolName"] == "helper__greet"
        })
        .expect("nested MCP observation");
    let parent_id = call_result["data"]["result"]["callId"]
        .as_str()
        .expect("executor call identity");
    assert_eq!(nested["data"]["result"]["parentCallId"], parent_id);
    assert_eq!(nested["data"]["result"]["callId"], format!("{parent_id}:1"));
    assert_eq!(nested["data"]["status"], "completed");
    assert_ne!(nested["data"]["result"]["isError"], true);
    assert_eq!(
        nested["data"]["result"]["output"],
        "Hello, Ada! (from helper)"
    );
    let requests = requests.lock().unwrap();
    assert!(
        requests
            .iter()
            .any(|request| request["method"] == "server/discover"),
        "real discovery: {requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request["method"] == "tools/list"),
        "real catalog: {requests:?}"
    );
    let calls: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "tools/call")
        .collect();
    assert_eq!(calls.len(), 1, "one remote effect: {requests:?}");
    assert_eq!(calls[0]["params"]["name"], "greet");
    assert_eq!(
        calls[0]["params"]["arguments"],
        serde_json::json!({"name":"Ada"})
    );
    helper_ct.cancel();
}
