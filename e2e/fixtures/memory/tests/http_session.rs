//! Proves `adam-memory`'s lifecycle dispatchers run end to end against a real `memory-agent
//! serve` process over real HTTP, on a real SQLite database: a first session's turn saves a fact
//! through the memory provider's dynamically advertised `profile__save_memory` tool, a brand-new
//! second session recalls it at `turn.started` (asserted through the scripted mock model's
//! request capture — see `ADAM_MOCK_CAPTURE` in `adam::models::mock`), and a forced `/compact` on
//! the first session exercises the `compaction.requested`/`compaction.completed` capture path.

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
}

/// Spawns `memory-agent serve --dev` against `db`, an isolated memory store, and a mock-request
/// capture file, and waits for `/eve/v1/health`.
fn start_server(
    port: u16,
    db: &Path,
    memory_dir: &Path,
    mock_capture: &Path,
    label: &str,
) -> Server {
    let root = fixture_root();
    let log = db.with_extension(format!("{label}.log"));
    let file = std::fs::File::create(&log).expect("create the server log");
    let child = Command::new(env!("CARGO_BIN_EXE_memory-agent"))
        .arg("serve")
        .arg("--dev")
        .arg("--port")
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&root)
        .env("ADAM_MOCK_SCRIPT", root.join("mock.json"))
        .env("ADAM_MOCK_CAPTURE", mock_capture)
        .env("ADAM_MEMORY_DIR", memory_dir)
        .env("ADAM_DB", db)
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(file.try_clone().expect("clone the log handle"))
        .stderr(file)
        .spawn()
        .expect("spawn memory-agent serve");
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

/// One JSON-line entry `adam::models::mock`'s `ADAM_MOCK_CAPTURE` seam appended for one scripted
/// model call: `{ "model": "memory", "messages": [ { "role": "...", "text": "..." }, ... ] }`.
fn read_mock_captures(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("one JSON object per captured line"))
        .collect()
}

fn capture_message_texts(capture: &serde_json::Value) -> Vec<String> {
    capture["messages"]
        .as_array()
        .expect("captured request has a messages array")
        .iter()
        .filter_map(|message| message["text"].as_str())
        .map(str::to_string)
        .collect()
}

/// Save a fact in one session, exercise forced compaction on it, then prove a brand-new second
/// session recalls the fact at `turn.started` — the gap the facade agent's report called out:
/// `SessionLifecycles::observe` dispatching the memory lifecycles, the provider's `tools()`
/// advertised through the dynamic-tool lifecycle (`profile__save_memory`), and
/// `prepare_memory_preamble` → `dispatch_memory_turn_started` → `drain_memory_commit` actually
/// injecting a recalled `memory.load` message into the next session's model prompt.
#[test]
fn memory_recall_crosses_sessions_and_survives_compaction() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let memory_dir = dir.path().join("memory-store");
    let mock_capture = dir.path().join("mock-capture.jsonl");
    let server = start_server(free_port(), &db, &memory_dir, &mock_capture, "serve");

    // --- session A: first turn, no memory saved yet -------------------------------------------
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(
        created.status(),
        202,
        "{}\n{}",
        created.headers,
        created.body
    );
    let sid_a = session_id(&created);
    let stream = await_waiting(&server, &sid_a, 1, 90);
    assert_eq!(stream.status(), 200, "{}", stream.headers);
    assert_eq!(
        stream
            .event_types()
            .iter()
            .filter(|t| *t == "turn.completed")
            .count(),
        1,
        "{:?}",
        stream.event_types()
    );

    // --- session A: second turn saves a fact through the memory provider's advertised tool -----
    let sent = post_json(
        &server,
        &format!("/eve/v1/session/{sid_a}"),
        r#"{"message":"remember: my favorite color is teal"}"#,
    );
    assert_eq!(sent.status(), 202, "{}\n{}", sent.headers, sent.body);
    let after_save = await_waiting(&server, &sid_a, 2, 90);
    let save_result = after_save
        .events()
        .into_iter()
        .find(|event| {
            event["type"] == "action.result"
                && event["data"]["result"]["toolName"] == "profile__save_memory"
        })
        .unwrap_or_else(|| {
            panic!(
                "the profile__save_memory tool never produced an action.result: {:?}\n--- server log ---\n{}",
                after_save.event_types(),
                server.logs()
            )
        });
    assert_eq!(
        save_result["data"]["status"], "completed",
        "profile__save_memory did not execute: {save_result}"
    );

    // --- forced compaction on session A: exercises compaction.requested/completed capture -----
    let compacted = post_json(&server, &format!("/eve/v1/session/{sid_a}/compact"), "{}");
    assert!(
        (200..300).contains(&compacted.status()),
        "compact returned {} — {}\n{}",
        compacted.status(),
        compacted.body,
        compacted.headers
    );
    // The compaction events can reach the stream shortly after the compact response (seen on a
    // loaded CI runner), so poll for them rather than reading the stream once.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let event_types = read_stream(&server, &sid_a, 0).event_types();
        if event_types.contains(&"compaction.requested".to_string())
            && event_types.contains(&"compaction.completed".to_string())
        {
            break;
        }
        let compaction_types: Vec<&String> = event_types
            .iter()
            .filter(|t| t.starts_with("compaction."))
            .collect();
        assert!(
            Instant::now() <= deadline,
            "expected compaction.requested and compaction.completed, saw {compaction_types:?} of {event_types:?}\ncompact response: {}\n--- server log ---\n{}",
            compacted.body,
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(300));
    }

    // --- session B: a brand-new session recalls the fact at turn.started ----------------------
    let created_b = post_json(
        &server,
        "/eve/v1/session",
        r#"{"message":"what do you remember about me?"}"#,
    );
    assert_eq!(
        created_b.status(),
        202,
        "{}\n{}",
        created_b.headers,
        created_b.body
    );
    let sid_b = session_id(&created_b);
    assert_ne!(sid_a, sid_b, "session B must be a brand-new session");
    let stream_b = await_waiting(&server, &sid_b, 1, 90);
    assert_eq!(
        stream_b
            .event_types()
            .iter()
            .filter(|t| *t == "turn.completed")
            .count(),
        1,
        "{:?}\n--- server log ---\n{}",
        stream_b.event_types(),
        server.logs()
    );

    // The decisive assertion: what the mock model actually saw for session B's one call included
    // the recalled memory.load message with the fact session A saved, not just the new question.
    let captures = read_mock_captures(&mock_capture);
    assert!(
        !captures.is_empty(),
        "no mock model requests were captured at {mock_capture:?}"
    );
    let session_b_request = captures
        .iter()
        .find(|capture| {
            capture_message_texts(capture)
                .iter()
                .any(|text| text.contains("what do you remember about me"))
        })
        .unwrap_or_else(|| {
            panic!("no captured request carried session B's turn input; captures: {captures:#?}")
        });
    let session_b_texts = capture_message_texts(session_b_request);
    assert!(
        session_b_texts
            .iter()
            .any(|text| text.contains("favorite color is teal")),
        "session B's prompt did not include the recalled memory; messages: {session_b_texts:#?}"
    );
}
