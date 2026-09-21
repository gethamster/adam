//! The local-subagent e2e gate: a real `subagent-agent serve` process, over real HTTP, driven
//! with `curl`, on a real SQLite database.
//!
//! The shell transcript this test automates:
//!
//! ```sh
//! ADAM_MOCK_SCRIPT=e2e/fixtures/subagent/mock.json ADAM_DB=/tmp/adam.db \
//!   subagent-agent serve --dev --port $PORT --app-root e2e/fixtures/subagent
//! curl -sS -D - -X POST localhost:$PORT/eve/v1/session -d '{"message":"hi"}'
//! curl -N -sS -D - "localhost:$PORT/eve/v1/session/$SID/stream?startIndex=0&includeTailIndex=1&streamControlVersion=1"
//! ```
//!
//! The root agent (`adam::models::mock("root")`) calls its one local subagent, `helper`
//! (discovered from `agent/subagents/helper/{agent.rs,instructions.md}`, see
//! `crates/adam-discover/src/discover_subagent.rs`), which the runtime lowers to a model-visible
//! `helper` tool taking `{ message, agentId?, outputSchema? }`
//! (`crates/adam-tools/src/tools/agent.rs::subagent_tool_input_schema`,
//! `crates/adam-runtime/src/subagent_registry.rs::create_prepared_runtime_subagent_tool`). The
//! child session runs the `helper` mock to completion and the parent stream is expected to carry
//! `subagent.called` and `subagent.completed` (`crates/adam-protocol/src/message.rs`) before the
//! root's final answer.
//!
//! As of this writing, the runtime wiring that surfaces `subagent.called` /
//! `subagent.completed` on the *parent* stream is being implemented in `crates/adam-session` and
//! `crates/adam-subagents` by another workstream. Until that lands, the assertions below are
//! expected to fail (most likely because the session never reaches `session.waiting` after the
//! root calls `helper`, so `await_waiting` times out) — that is the known, intentional state of
//! this fixture; do not weaken the assertions to make it pass early.

// A test harness driving a real server legitimately reads the wall clock for its own deadlines;
// the workspace lint exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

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

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Spawns `subagent-agent serve --dev` against `db` and waits for `/eve/v1/health`.
fn start_server(port: u16, db: &Path, label: &str, extra_env: &[(&str, String)]) -> Server {
    let root = fixture_root();
    let log = db.with_extension(format!("{label}.log"));
    let file = std::fs::File::create(&log).expect("create the server log");
    let mut command = Command::new(env!("CARGO_BIN_EXE_subagent-agent"));
    command
        .arg("serve")
        .arg("--dev")
        .arg("--port")
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&root)
        .env("ADAM_MOCK_SCRIPT", root.join("mock.json"))
        .env("ADAM_DB", db)
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(file.try_clone().expect("clone the log handle"))
        .stderr(file);
    for (key, value) in extra_env {
        command.env(key, value);
    }
    let child = command.spawn().expect("spawn subagent-agent serve");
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
        // The last status line wins (a redirect chain would print several).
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

/// Runs `curl`, capturing the response headers separately from the body.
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

/// Reads the leased v25 NDJSON stream from `start_index`.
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

/// Polls the stream until it holds `expected` `session.waiting` events.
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

/// One turn: the root calls its local `helper` subagent and relays what it said.
///
/// `helper` runs as a child session started from the parent's `helper` tool call
/// (`crates/adam-runtime/src/subagent_registry.rs`, `crates/adam-subagents/src/execute_workflow.rs`
/// reads `message`/`agentId`/`outputSchema` off the tool input), so this turn spans two mock model
/// scripts (`root` and `helper` in `mock.json`) and is given a generous timeout.
#[test]
fn local_subagent_call_reaches_the_parent_stream() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let mut server = start_server(free_port(), &db, "serve", &[]);

    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(
        created.status(),
        202,
        "{}\n{}",
        created.headers,
        created.body
    );
    let sid = session_id(&created);

    // A subagent turn runs a whole child session before the parent turn can finish, so this is
    // deliberately much longer than a single-model turn's timeout.
    let stream = await_waiting(&server, &sid, 1, 90);
    assert_eq!(stream.status(), 200, "{}", stream.headers);

    let types = stream.event_types();
    let events = stream.events();

    // (a) the parent stream must carry both subagent lifecycle events.
    assert!(
        types.contains(&"subagent.called".to_string()),
        "no subagent.called event; saw {types:?}\n--- server log ---\n{}",
        server.logs()
    );
    assert!(
        types.contains(&"subagent.completed".to_string()),
        "no subagent.completed event; saw {types:?}\n--- server log ---\n{}",
        server.logs()
    );

    // (b) the completed event names the `helper` subagent and carries its scripted answer.
    let completed = events
        .iter()
        .find(|event| event["type"] == "subagent.completed")
        .unwrap_or_else(|| panic!("no subagent.completed event in {events:?}"));
    assert_eq!(
        completed["data"]["subagentName"], "helper",
        "unexpected subagentName: {completed}"
    );
    assert_eq!(
        completed["data"]["output"], "hello from helper",
        "unexpected subagent output: {completed}"
    );

    // (c) the root's final assistant text relays the helper's answer.
    let final_message = events
        .iter()
        .rev()
        .find(|event| event["type"] == "message.completed")
        .unwrap_or_else(|| panic!("no message.completed event in {events:?}"));
    let final_text = final_message["data"]["message"]
        .as_str()
        .unwrap_or_default();
    assert!(
        final_text.contains("hello from helper"),
        "the root's final text did not relay the helper's answer: {final_text:?}"
    );

    // (d) no event reports an error about the helper tool.
    for event in &events {
        let event_type = event["type"].as_str().unwrap_or_default();
        assert!(
            !matches!(event_type, "session.failed" | "turn.failed" | "step.failed"),
            "unexpected failure event: {event}\n--- server log ---\n{}",
            server.logs()
        );
        if event_type == "action.result" {
            let is_error = event["data"]["result"]
                .get("isError")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let tool_name = event["data"]["result"]["toolName"]
                .as_str()
                .unwrap_or_default();
            assert!(
                !(is_error && tool_name == "helper"),
                "the helper tool call errored: {event}\n--- server log ---\n{}",
                server.logs()
            );
        }
    }

    server.kill();
}
