//! eve `internal/invocation/mcp-agent-channel.scenario.test.ts`, against a spawned server.
//!
//! The scenario app (this fixture's `agent/`) mounts the MCP channel through the facade
//! (`adam::channels::mcp`) with header-named principals and a mock model that asks one
//! `ask_question`, completes with `MCP-LIFECYCLE-COMPLETE`, and fails on `MCP-FAILURE-PROBE`.
//! The test starts `mcp-agent-channel-agent serve --dev` (eve: `eve dev`) and drives it over real
//! HTTP in both MCP eras: the 2026-07-28 per-request envelope (`params._meta` plus the
//! `mcp-method`/`mcp-protocol-version`/`mcp-name` headers) and the legacy stateless transport
//! after an `initialize`. It covers the durable input lifecycle, principal isolation, cancelling
//! a pending invocation, the failure probe's sanitized error, and the rejected lookups.
//!
//! `crates/adam/tests/mcp_invocation_lifecycle.rs` runs the lifecycle half in process against a
//! programmatic bundle; this one runs the whole scenario against the real binary.
//!
//! Adapted (no reliable adam equivalent): eve's other scenario app in this file,
//! `MCP_BACKGROUND_SUBAGENT_DESCRIPTOR`, backs one case, "returns a background subagent result
//! from a durable MCP invocation". Every declared local subagent dispatches as a background child
//! task in adam (`adam-runtime/src/subagent_registry.rs`, `adam-subagents/src/dynamic_tools.rs`),
//! and both eve's and adam's session finalization terminate a session's owned child tasks once
//! its own turn ends without further tool calls (`crates/adam-session/src/session/finalization.rs`
//! ports eve's `terminateChildSessionsStep` faithfully; `crates/adam-session/src/session/turn.rs`
//! returns `TurnOutcome::Done` regardless of outstanding `background_tasks`, exactly as eve's
//! `execution/session/turn.ts` does). A `RunMode::Task` invocation (what `agent_start` uses) has
//! no park state for an owned-but-unsettled background task, so the delegating turn's own
//! response always finalizes the invocation before the child's self-delivered answer can land,
//! terminating the child. Verified empirically: a scenario agent that keeps re-issuing the
//! delegate call instead of finalizing still times out after 30s, because each redispatch
//! supersedes and cancels whichever child was still pending — there is no sequence of mock-model
//! responses through the real channel that lets the child settle before the parent does.

// A harness driving a real server reads the wall clock for its own deadlines; the workspace lint
// exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
const MCP_PROTOCOL_VERSION: &str = "2026-07-28";

/// A port nothing is listening on right now.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

struct Server {
    child: Child,
    url: String,
    log: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn logs(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

/// eve's `startEveDev`: the scenario app's dev server on a fresh database.
async fn start_server(client: &reqwest::Client, db: &Path) -> Server {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let port = free_port();
    let log = db.with_extension("log");
    let file = std::fs::File::create(&log).expect("create the server log");
    let child = Command::new(env!("CARGO_BIN_EXE_mcp-agent-channel-agent"))
        .arg("serve")
        .arg("--dev")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&root)
        .env("ADAM_DB", db)
        // eve runs the scenario with `EVE_MOCK_AUTHORED_MODELS: ""`: the authored mock model
        // answers, not the framework's catch-all mock.
        .env_remove("EVE_MOCK_AUTHORED_MODELS")
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(file.try_clone().expect("clone the log handle"))
        .stderr(file)
        .spawn()
        .expect("spawn mcp-agent-channel-agent serve");
    let server = Server {
        child,
        url: format!("http://127.0.0.1:{port}"),
        log,
    };
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        let healthy = client
            .get(format!("{}/eve/v1/health", server.url))
            .send()
            .await
            .is_ok_and(|response| response.status().is_success());
        if healthy {
            return server;
        }
        assert!(
            Instant::now() <= deadline,
            "the server never became healthy\n--- server log ---\n{}",
            server.logs()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[derive(Clone, Copy)]
enum Era {
    Legacy,
    Modern,
}

/// eve's `mcpRequest`: one JSON-RPC request to `/eve/v1/mcp` in `era`'s framing.
async fn mcp_request(
    client: &reqwest::Client,
    server: &Server,
    principal: &str,
    era: Era,
    method: &str,
    mut params: Map<String, Value>,
) -> reqwest::Response {
    let mut request = client
        .post(format!("{}/eve/v1/mcp", server.url))
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .header("x-test-principal", principal);
    if let Era::Modern = era {
        request = request
            .header("mcp-method", method)
            .header("mcp-protocol-version", MCP_PROTOCOL_VERSION);
        if let Some(name) = params.get("name").and_then(Value::as_str) {
            request = request.header("mcp-name", name);
        }
        params.insert(
            "_meta".to_string(),
            json!({
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": { "name": "eve-scenario", "version": "0.0.0" },
                "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
            }),
        );
    }
    let body = json!({
        "id": uuid::Uuid::new_v4().to_string(),
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    });
    request
        .body(body.to_string())
        .send()
        .await
        .expect("send the MCP request")
}

/// eve's `readJsonRpcResponse`: a JSON body, or the first `data:` event of an SSE body.
async fn read_json_rpc_response(response: reqwest::Response) -> Value {
    let status = response.status();
    let event_stream = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    let body = response.text().await.expect("read the MCP response");
    assert!(status.is_success(), "MCP HTTP {status}: {body}");
    if !event_stream {
        return serde_json::from_str(&body).expect("a JSON-RPC body");
    }
    let data = body
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("MCP response did not contain an SSE data event.");
    serde_json::from_str(data).expect("a JSON-RPC SSE event")
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        other => panic!("expected an object, got {other}"),
    }
}

/// eve's `callToolResult`: the raw tool result, error or not.
async fn call_tool_result(
    client: &reqwest::Client,
    server: &Server,
    principal: &str,
    era: Era,
    name: &str,
    arguments: Value,
) -> Map<String, Value> {
    let params = object(json!({ "arguments": arguments, "name": name }));
    let response = mcp_request(client, server, principal, era, "tools/call", params).await;
    let envelope = object(read_json_rpc_response(response).await);
    match envelope.get("result") {
        Some(Value::Object(result)) => result.clone(),
        _ => panic!("{name}: JSON-RPC envelope without a result: {envelope:?}"),
    }
}

/// eve's `callTool`: the tool's structured content, failing on an error result.
async fn call_tool(
    client: &reqwest::Client,
    server: &Server,
    principal: &str,
    era: Era,
    name: &str,
    arguments: Value,
) -> Map<String, Value> {
    let result = call_tool_result(client, server, principal, era, name, arguments).await;
    assert_ne!(
        result.get("isError"),
        Some(&Value::Bool(true)),
        "MCP tool {name} failed: {:?}",
        result.get("content")
    );
    match result.get("structuredContent") {
        Some(Value::Object(content)) => content.clone(),
        _ => panic!("{name}.structuredContent was not an object: {result:?}"),
    }
}

/// eve's `initializeLegacy`.
async fn initialize_legacy(client: &reqwest::Client, server: &Server, principal: &str) {
    let params = object(json!({
        "capabilities": {},
        "clientInfo": { "name": "eve-scenario", "version": "0.0.0" },
        "protocolVersion": "2025-11-25",
    }));
    let response = mcp_request(client, server, principal, Era::Legacy, "initialize", params).await;
    assert!(
        response.status().is_success(),
        "legacy initialize: {}",
        response.status()
    );
}

/// eve's `pollInvocation`: `agent_get` every 100 ms until the status is one of `statuses`.
async fn poll_invocation(
    client: &reqwest::Client,
    server: &Server,
    principal: &str,
    era: Era,
    invocation_id: &str,
    statuses: &[&str],
) -> Map<String, Value> {
    let deadline = Instant::now() + OPERATION_TIMEOUT;
    let mut last = Map::new();
    while Instant::now() < deadline {
        last = call_tool(
            client,
            server,
            principal,
            era,
            "agent_get",
            json!({ "invocationId": invocation_id }),
        )
        .await;
        if let Some(status) = last.get("status").and_then(Value::as_str)
            && statuses.contains(&status)
        {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "Timed out waiting for {} on {invocation_id}; last state: {last:?}\n--- server log ---\n{}",
        statuses.join(" or "),
        server.logs()
    );
}

fn required_string(map: &Map<String, Value>, key: &str) -> String {
    match map.get(key) {
        Some(Value::String(value)) if !value.is_empty() => value.clone(),
        other => panic!("{key} was not a non-empty string: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_a_durable_input_lifecycle_through_modern_and_legacy_requests() {
    let dir = tempfile::tempdir().expect("tempdir");
    let client = reqwest::Client::new();
    let server = start_server(&client, &dir.path().join("adam.db")).await;
    let (client, server) = (&client, &server);

    // Modern era: the durable input lifecycle.
    let started = call_tool(
        client,
        server,
        "alice",
        Era::Modern,
        "agent_start",
        json!({ "message": "Run the lifecycle." }),
    )
    .await;
    let invocation_id = required_string(&started, "invocationId");
    let pending = poll_invocation(
        client,
        server,
        "alice",
        Era::Modern,
        &invocation_id,
        &["input_required"],
    )
    .await;
    let request_id = match pending.get("inputRequests") {
        Some(Value::Object(requests)) => requests.keys().next().cloned(),
        _ => None,
    }
    .filter(|id| !id.is_empty())
    .unwrap_or_else(|| panic!("inputRequests had no request: {pending:?}"));

    // Another principal cannot see the invocation.
    let hidden = call_tool_result(
        client,
        server,
        "bob",
        Era::Modern,
        "agent_get",
        json!({ "invocationId": invocation_id }),
    )
    .await;
    assert_eq!(
        hidden.get("isError"),
        Some(&Value::Bool(true)),
        "{hidden:?}"
    );

    let responses = json!([{ "optionId": "yes", "requestId": request_id }]);
    let updated = call_tool(
        client,
        server,
        "alice",
        Era::Modern,
        "agent_update",
        json!({ "invocationId": invocation_id, "responses": responses }),
    )
    .await;
    assert_eq!(updated.get("invocationId"), Some(&json!(invocation_id)));

    let completed = poll_invocation(
        client,
        server,
        "alice",
        Era::Modern,
        &invocation_id,
        &["completed"],
    )
    .await;
    assert_eq!(
        completed.get("result"),
        Some(&json!("MCP-LIFECYCLE-COMPLETE")),
        "{completed:?}"
    );

    // Legacy era: initialize, then cancel a pending invocation.
    initialize_legacy(client, server, "alice").await;
    let legacy_started = call_tool(
        client,
        server,
        "alice",
        Era::Legacy,
        "agent_start",
        json!({ "message": "Cancel this lifecycle." }),
    )
    .await;
    let legacy_invocation_id = required_string(&legacy_started, "invocationId");
    poll_invocation(
        client,
        server,
        "alice",
        Era::Legacy,
        &legacy_invocation_id,
        &["input_required"],
    )
    .await;
    let cancelled = call_tool(
        client,
        server,
        "alice",
        Era::Legacy,
        "agent_cancel",
        json!({ "invocationId": legacy_invocation_id }),
    )
    .await;
    assert_eq!(
        cancelled.get("invocationId"),
        Some(&json!(legacy_invocation_id))
    );
    let cancelled = poll_invocation(
        client,
        server,
        "alice",
        Era::Legacy,
        &legacy_invocation_id,
        &["cancelled"],
    )
    .await;
    assert_eq!(cancelled.get("status"), Some(&json!("cancelled")));

    // The failure probe: a failed invocation carries a short, stack-free error.
    let failing = call_tool(
        client,
        server,
        "alice",
        Era::Modern,
        "agent_start",
        json!({ "message": "Trigger MCP-FAILURE-PROBE." }),
    )
    .await;
    let failing_invocation_id = required_string(&failing, "invocationId");
    let failed = poll_invocation(
        client,
        server,
        "alice",
        Era::Modern,
        &failing_invocation_id,
        &["failed"],
    )
    .await;
    let failure = match failed.get("error") {
        Some(Value::Object(error)) => error.clone(),
        other => panic!("error was not an object: {other:?}"),
    };
    let message = failure
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("error.message was not a string: {failure:?}"));
    assert!(!message.is_empty());
    let data = match failure.get("data") {
        Some(Value::Object(data)) => data,
        other => panic!("error.data was not an object: {other:?}"),
    };
    assert_eq!(data.get("runId"), Some(&json!(failing_invocation_id)));
    let serialized = Value::Object(failed.clone()).to_string();
    let stack_frame = serialized.lines().any(|line| {
        let trimmed = line.trim_start();
        trimmed.len() < line.len() && trimmed.starts_with("at ")
    });
    assert!(
        !stack_frame && !serialized.contains("\\n    at "),
        "{serialized}"
    );
    assert!(!serialized.contains("stack"), "{serialized}");
    assert!(serialized.len() < 4_096, "{}", serialized.len());

    // Unknown invocations and stale request ids are rejected.
    let unknown = call_tool_result(
        client,
        server,
        "alice",
        Era::Modern,
        "agent_get",
        json!({ "invocationId": "does-not-exist" }),
    )
    .await;
    assert_eq!(
        unknown.get("isError"),
        Some(&Value::Bool(true)),
        "{unknown:?}"
    );
    let not_pending = call_tool_result(
        client,
        server,
        "alice",
        Era::Modern,
        "agent_update",
        json!({
            "invocationId": invocation_id,
            "responses": [{ "optionId": "yes", "requestId": "stale" }],
        }),
    )
    .await;
    assert_eq!(
        not_pending.get("isError"),
        Some(&Value::Bool(true)),
        "{not_pending:?}"
    );
}
