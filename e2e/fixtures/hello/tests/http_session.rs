//! The Phase 3 gate, executed: a real `hello-agent serve` process, over real HTTP, driven with
//! `curl`, on a real SQLite database.
//!
//! The shell transcript these tests automate:
//!
//! ```sh
//! ADAM_MOCK_SCRIPT=e2e/fixtures/hello/mock.json ADAM_DB=/tmp/adam.db \
//!   hello-agent serve --dev --port $PORT --app-root e2e/fixtures/hello
//! curl -sS -D - -X POST localhost:$PORT/eve/v1/session -d '{"message":"hi"}'
//! curl -N -sS -D - "localhost:$PORT/eve/v1/session/$SID/stream?startIndex=0&includeTailIndex=1&streamControlVersion=1"
//! ```
//!
//! `POST /eve/v1/session` answers `202` with `x-eve-session-id` and the leased v25 NDJSON stream
//! is the separate `GET .../stream` — that is eve's own shape (`eve-channel/index.ts` returns
//! `{ status: 202 }` from the create route), so the plan's one-line gate is really these two
//! calls. `includeTailIndex=1` bounds the stream at the recorded tail so the request terminates
//! instead of holding the 60-second lease open.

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

    /// `SIGKILL`: no drain, no lease release — the crash half of the recovery scenario.
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Spawns `hello-agent serve --dev` against `db` and waits for `/eve/v1/health`.
fn start_server(port: u16, db: &Path, label: &str, extra_env: &[(&str, String)]) -> Server {
    let root = fixture_root();
    let log = db.with_extension(format!("{label}.log"));
    let file = std::fs::File::create(&log).expect("create the server log");
    let mut command = Command::new(env!("CARGO_BIN_EXE_hello-agent"));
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
    let child = command.spawn().expect("spawn hello-agent serve");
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

/// Create, stream, resume, send (with a tool call), cancel/compact/clear/reset, the derived CORS
/// preflight, `/eve/v1/info`, and a SIGKILL-and-resume on the same SQLite database.
#[test]
fn phase_3_http_session_gate() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let mut server = start_server(free_port(), &db, "serve", &[]);

    // --- create ------------------------------------------------------------------------------
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(
        created.status(),
        202,
        "{}\n{}",
        created.headers,
        created.body
    );
    let sid = session_id(&created);

    // --- the leased v25 NDJSON stream ----------------------------------------------------------
    let stream = await_waiting(&server, &sid, 1, 90);
    assert_eq!(stream.status(), 200, "{}", stream.headers);
    assert_eq!(
        stream.header("x-eve-stream-format").as_deref(),
        Some("ndjson")
    );
    assert_eq!(stream.header("x-eve-stream-version").as_deref(), Some("25"));
    assert_eq!(
        stream.header("x-eve-session-id").as_deref(),
        Some(sid.as_str())
    );
    assert_eq!(
        stream.header("x-eve-stream-tail-index").as_deref(),
        Some("8"),
        "{}",
        stream.headers
    );
    assert_eq!(
        stream.event_types(),
        [
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.appended",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ],
        "unexpected v25 event sequence\n--- server log ---\n{}",
        server.logs()
    );

    // --- resume from the tail ------------------------------------------------------------------
    let resumed = read_stream(&server, &sid, -1);
    assert_eq!(resumed.status(), 200, "{}", resumed.headers);
    assert_eq!(
        resumed.event_types(),
        ["session.waiting"],
        "startIndex=-1 replays only the last recorded event"
    );

    // --- send: a second turn that calls the fixture's one tool ----------------------------------
    let sent = post_json(
        &server,
        &format!("/eve/v1/session/{sid}"),
        r#"{"message":"echo pong"}"#,
    );
    assert_eq!(sent.status(), 202, "{}\n{}", sent.headers, sent.body);
    let after_send = await_waiting(&server, &sid, 2, 90);
    assert_eq!(
        after_send
            .event_types()
            .iter()
            .filter(|t| *t == "turn.completed")
            .count(),
        2,
        "{:?}",
        after_send.event_types()
    );
    let tool_result = after_send
        .events()
        .into_iter()
        .find(|event| event["type"] == "action.result")
        .expect("the echo tool call produced no action.result");
    assert_eq!(
        tool_result["data"]["status"], "completed",
        "the echo tool did not execute: {tool_result}"
    );
    assert_eq!(tool_result["data"]["result"]["output"]["echoed"], "pong");

    // --- the session commands -------------------------------------------------------------------
    for op in ["cancel", "compact", "clear", "reset"] {
        let response = post_json(&server, &format!("/eve/v1/session/{sid}/{op}"), "{}");
        assert!(
            (200..300).contains(&response.status()),
            "{op} returned {} — {}\n{}",
            response.status(),
            response.body,
            response.headers
        );
    }

    // --- the derived CORS preflight for an authored channel route --------------------------------
    // `channels/eve` ships CORS off (eve's default), so the preflight entry in the compiled route
    // plan comes from the fixture's own `channels/webhook.rs`.
    let preflight = curl(&[
        "-sS",
        "-o",
        "/dev/null",
        "-X",
        "OPTIONS",
        "-H",
        "origin: https://example.test",
        "-H",
        "access-control-request-method: POST",
        "-H",
        "access-control-request-headers: content-type",
        &format!("{}/hello", server.base()),
    ]);
    assert_eq!(preflight.status(), 204, "{}", preflight.headers);
    assert_eq!(
        preflight.header("access-control-allow-origin").as_deref(),
        Some("*")
    );
    assert_eq!(
        preflight.header("access-control-allow-methods").as_deref(),
        Some("GET,POST")
    );

    // --- info -------------------------------------------------------------------------------------
    let info = curl(&["-sS", &format!("{}/eve/v1/info", server.base())]);
    let info_json: serde_json::Value =
        serde_json::from_str(&info.body).unwrap_or_else(|error| panic!("{error}: {}", info.body));
    assert_eq!(info_json["kind"], "eve-agent-info");
    assert_eq!(info_json["mode"], "development");
    assert_eq!(info_json["agent"]["name"], "hello-agent");

    // --- crash recovery ----------------------------------------------------------------------------
    // A fresh session (the one above was reset, so it no longer accepts turns): drive one turn,
    // start a second, SIGKILL the process without draining, then bring a new one up on the same
    // SQLite database. The new worker takes over the dead worker's expired run lease and the
    // journal carries the in-flight turn to completion.
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(created.status(), 202, "{}", created.body);
    let crash_sid = session_id(&created);
    await_waiting(&server, &crash_sid, 1, 90);

    let crashed = post_json(
        &server,
        &format!("/eve/v1/session/{crash_sid}"),
        r#"{"message":"crash me"}"#,
    );
    assert_eq!(crashed.status(), 202, "{}", crashed.body);
    server.kill();
    drop(server);

    let mut restarted = start_server(free_port(), &db, "restarted", &[]);
    // The dead worker's run lease is 30s, so recovery has to outlast it.
    let recovered = await_waiting(&restarted, &crash_sid, 2, 180);
    assert_eq!(
        recovered
            .event_types()
            .iter()
            .filter(|t| *t == "turn.completed")
            .count(),
        2,
        "the session did not resume after a SIGKILL: {:?}\n--- server log ---\n{}",
        recovered.event_types(),
        restarted.logs()
    );
    restarted.kill();
}

/// A short `limits.sessionTimeoutMs` drives the session down its timeout path.
#[test]
fn session_timeout_ends_the_session() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("timeout.db");
    let mut server = start_server(
        free_port(),
        &db,
        "timeout",
        &[("ADAM_SESSION_TIMEOUT_MS", "2000".to_string())],
    );

    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(created.status(), 202, "{}", created.body);
    let sid = session_id(&created);
    await_waiting(&server, &sid, 1, 90);

    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let stream = read_stream(&server, &sid, 0);
        let types = stream.event_types();
        if types
            .iter()
            .any(|t| matches!(t.as_str(), "session.completed" | "session.ended"))
        {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "the session never timed out: {types:?}\n--- server log ---\n{}",
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    server.kill();
}
