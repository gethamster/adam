//! Proves the subagent tier's boot wiring (`adam_subagents::runtime::install_subagent_runtime`,
//! the `session_callback`/`task_input` framework routes, the remote-stream-headers resolver) end
//! to end against a real `subagent-agent serve` process over real HTTP: the parent's mock reply
//! calls the `helper` local-subagent tool, and the parent's own stream should carry
//! `subagent.started`, one or more `subagent.event`, and `subagent.completed`; the child's own
//! stream should be reachable at `/eve/v1/session/:parentSessionId/subagents/:callId/:childSessionId/stream`.
//!
//! `await_subagent_lifecycle` bounds its wait (`SUBAGENT_LIFECYCLE_DEADLINE_SECS`) rather than
//! polling forever, so a broken dispatch chain fails this test loudly with the events actually
//! observed instead of hanging the suite.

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

fn start_server(port: u16, db: &Path) -> Server {
    let root = fixture_root();
    let log = db.with_extension("serve.log");
    let file = std::fs::File::create(&log).expect("create the server log");
    let child = Command::new(env!("CARGO_BIN_EXE_subagent-agent"))
        .arg("serve")
        .arg("--dev")
        .arg("--port")
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&root)
        .env("ADAM_MOCK_SCRIPT", root.join("mock.json"))
        .env("ADAM_DB", db)
        .env("ADAM_PUBLIC_URL", format!("http://127.0.0.1:{port}"))
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(file.try_clone().expect("clone the log handle"))
        .stderr(file)
        .spawn()
        .expect("spawn subagent-agent serve");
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

fn session_id(response: &CurlOutput) -> String {
    response
        .header("x-eve-session-id")
        .unwrap_or_else(|| panic!("no x-eve-session-id header in:\n{}", response.headers))
}

/// How long to wait for the subagent lifecycle events before failing loudly. Generous, because
/// the child is a real durable workflow run the worker has to pick up and drive, not a synchronous
/// call — but bounded, so a broken dispatch chain fails this test instead of hanging the suite.
const SUBAGENT_LIFECYCLE_DEADLINE_SECS: u64 = 45;

/// Polls the parent's stream until it carries every event type in `expect_types`, or the deadline
/// passes.
fn await_event_types(
    server: &Server,
    session_id: &str,
    expect_types: &[&str],
    secs: u64,
) -> Result<CurlOutput, CurlOutput> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let stream = read_stream(server, session_id, 0);
        let types = stream.event_types();
        if expect_types
            .iter()
            .all(|expected| types.iter().any(|t| t == expected))
        {
            return Ok(stream);
        }
        if Instant::now() > deadline {
            return Err(stream);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// The parent dispatching its local `helper` subagent should carry `subagent.started`, at least
/// one `subagent.event`, and `subagent.completed` on the parent's own stream, and the child's
/// stream should be reachable at the subagent-stream route.
#[test]
fn subagent_lifecycle_reaches_the_parent_stream() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let server = start_server(free_port(), &db);

    let created = post_json(&server, "/eve/v1/session", r#"{"message":"greet Ada"}"#);
    assert_eq!(
        created.status(),
        202,
        "{}\n{}",
        created.headers,
        created.body
    );
    let sid = session_id(&created);

    let expected = ["subagent.started", "subagent.event", "subagent.completed"];
    let stream = match await_event_types(&server, &sid, &expected, SUBAGENT_LIFECYCLE_DEADLINE_SECS)
    {
        Ok(stream) => stream,
        Err(stream) => panic!(
            "the parent stream never carried {expected:?} within {SUBAGENT_LIFECYCLE_DEADLINE_SECS}s; saw {:?}\n--- server log ---\n{}",
            stream.event_types(),
            server.logs()
        ),
    };

    let started = stream
        .events()
        .into_iter()
        .find(|event| event["type"] == "subagent.started")
        .expect("subagent.started");
    let call_id = started["data"]["callId"]
        .as_str()
        .expect("subagent.started carries a callId")
        .to_string();

    let called = stream
        .events()
        .into_iter()
        .find(|event| event["type"] == "subagent.called")
        .unwrap_or_else(|| {
            panic!(
                "no subagent.called event carrying the child session id: {:?}",
                stream.event_types()
            )
        });
    let child_session_id = called["data"]["childSessionId"]
        .as_str()
        .expect("subagent.called carries childSessionId")
        .to_string();

    let child_stream = read_stream(
        &server,
        &format!("{sid}/subagents/{call_id}/{child_session_id}"),
        0,
    );
    assert_eq!(
        child_stream.status(),
        200,
        "child stream route failed: {}\n{}",
        child_stream.headers,
        child_stream.body
    );
    assert!(
        child_stream
            .event_types()
            .iter()
            .any(|t| t == "session.started" || t == "turn.completed"),
        "the child's own stream carried no session activity: {:?}",
        child_stream.event_types()
    );
}
