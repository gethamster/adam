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

use sqlx::Connection as _;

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
    await_events(server, session_id, "session.waiting", expected, secs)
}

/// Polls the server's database until `expected` turns of the session are stored as finished.
///
/// `session.waiting` is visible a moment before that, and a kill in this gap counts the turn as
/// interrupted: the session ends, although its answer was already read.
fn await_stored_turns(server: &Server, db: &Path, session_id: &str, expected: i64, secs: u64) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a runtime");
    runtime.block_on(async {
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(db)
            .read_only(true);
        let mut database = sqlx::SqliteConnection::connect_with(&options)
            .await
            .expect("open the server's database");
        let deadline = Instant::now() + Duration::from_secs(secs);
        loop {
            let stored: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM steps WHERE run_id = ? \
                 AND json_extract(data, '$.stepName') = 'turnStep' \
                 AND json_extract(data, '$.status') = 'completed'",
            )
            .bind(session_id)
            .fetch_one(&mut database)
            .await
            .expect("count the stored turns");
            if stored >= expected {
                return;
            }
            assert!(
                Instant::now() <= deadline,
                "session {session_id} has {stored} of {expected} turn(s) stored as finished\n--- server log ---\n{}",
                server.logs()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
}

/// Polls the stream until it holds `expected` events of `kind`. A session that ended reaches no
/// further event, so the wait fails at once instead of at its deadline.
fn await_events(
    server: &Server,
    session_id: &str,
    kind: &str,
    expected: usize,
    secs: u64,
) -> CurlOutput {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let stream = read_stream(server, session_id, 0);
        let seen = count(&stream, kind);
        if seen >= expected {
            return stream;
        }
        let ended = has_ended(&stream);
        assert!(
            !ended && Instant::now() <= deadline,
            "session {session_id} {} with {seen} of {expected} {kind} event(s): status {} {:?}\n--- server log ---\n{}",
            if ended { "ended" } else { "is still" },
            stream.status(),
            stream.event_types(),
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
}

fn count(stream: &CurlOutput, kind: &str) -> usize {
    stream.event_types().iter().filter(|t| *t == kind).count()
}

/// Whether the session has ended. This agent keeps no history of an ended session: a read that
/// comes after the moment it ended is answered `410 session_expired` instead of its last events.
fn has_ended(stream: &CurlOutput) -> bool {
    (stream.status() == 410 && stream.body.contains("\"session_expired\""))
        || stream
            .event_types()
            .iter()
            .any(|t| matches!(t.as_str(), "session.completed" | "session.failed"))
}

fn session_id(response: &CurlOutput) -> String {
    response
        .header("x-eve-session-id")
        .unwrap_or_else(|| panic!("no x-eve-session-id header in:\n{}", response.headers))
}

/// Create, stream, resume, send (with a tool call), cancel/compact/clear/reset, the derived CORS
/// preflight, and `/eve/v1/info`.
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

    // --- send: a third turn exercising the sandbox's `bash` and `read_file` tools ---------------
    // Proves the per-step sandbox rehydration end-to-end under `serve --dev` (the host-subprocess
    // `process` backend): the scripted reply calls `bash` to write a file (the process backend
    // runs shell commands with the workspace as `cwd`, so the command uses a relative path — a
    // literal `/workspace/...` in shell text would hit the real host root, not the jail), then
    // `read_file` to read it back by its logical `/workspace/...` path (the tool-level path the
    // backend does translate), and the recorded `action.result` events must carry the real
    // command output and file content — not a "sandbox unavailable" tool error.
    let sandboxed = post_json(
        &server,
        &format!("/eve/v1/session/{sid}"),
        r#"{"message":"sandbox please"}"#,
    );
    assert_eq!(
        sandboxed.status(),
        202,
        "{}\n{}",
        sandboxed.headers,
        sandboxed.body
    );
    let after_sandbox = await_waiting(&server, &sid, 3, 90);
    assert_eq!(
        after_sandbox
            .event_types()
            .iter()
            .filter(|t| *t == "turn.completed")
            .count(),
        3,
        "{:?}\n--- server log ---\n{}",
        after_sandbox.event_types(),
        server.logs()
    );
    let action_results: Vec<serde_json::Value> = after_sandbox
        .events()
        .into_iter()
        .filter(|event| event["type"] == "action.result")
        .collect();
    let bash_result = action_results
        .iter()
        .find(|event| event["data"]["result"]["toolName"] == "bash")
        .unwrap_or_else(|| panic!("no bash action.result in {action_results:?}"));
    assert_eq!(
        bash_result["data"]["status"], "completed",
        "the bash tool did not execute: {bash_result}"
    );
    assert_eq!(bash_result["data"]["result"]["output"]["exitCode"], 0);
    assert_eq!(
        bash_result["data"]["result"]["output"]["stdout"]
            .as_str()
            .unwrap_or_default()
            .trim(),
        "hello",
        "the real sandbox process must have run the command: {bash_result}"
    );
    let read_result = action_results
        .iter()
        .find(|event| event["data"]["result"]["toolName"] == "read_file")
        .unwrap_or_else(|| panic!("no read_file action.result in {action_results:?}"));
    assert_eq!(
        read_result["data"]["status"], "completed",
        "the read_file tool did not execute: {read_result}"
    );
    assert_eq!(
        read_result["data"]["result"]["output"]["content"]
            .as_str()
            .unwrap_or_default()
            .trim(),
        // `read_file` numbers every returned line (`"{lineNumber}: {text}"`).
        "1: hello",
        "read_file must read back what bash actually wrote: {read_result}"
    );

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
    server.kill();
}

/// A message is durable once it is accepted: when the process dies before the turn begins, the
/// next one on the same SQLite database runs it.
///
/// The second server cannot begin the turn, however busy the machine is: the first one died
/// holding the session's 30-second run lease.
#[test]
fn a_message_accepted_before_a_sigkill_is_answered_after_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("accepted.db");
    let mut first = start_server(free_port(), &db, "first", &[]);
    let created = post_json(&first, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(created.status(), 202, "{}", created.body);
    let sid = session_id(&created);
    await_waiting(&first, &sid, 1, 90);
    await_stored_turns(&first, &db, &sid, 1, 30);
    first.kill();

    let mut second = start_server(free_port(), &db, "second", &[]);
    let accepted = post_json(
        &second,
        &format!("/eve/v1/session/{sid}"),
        r#"{"message":"crash me"}"#,
    );
    assert_eq!(accepted.status(), 202, "{}", accepted.body);
    let before = read_stream(&second, &sid, 0);
    assert_eq!(
        count(&before, "turn.started"),
        1,
        "the first server's lease ran out before the second one was killed: {:?}",
        before.event_types()
    );
    second.kill();

    let mut third = start_server(free_port(), &db, "third", &[]);
    // Recovery has to outlast the first server's lease.
    let recovered = await_waiting(&third, &sid, 2, 90);
    assert_eq!(
        count(&recovered, "turn.completed"),
        2,
        "the session did not resume after a SIGKILL: {:?}\n--- server log ---\n{}",
        recovered.event_types(),
        third.logs()
    );
    third.kill();
}

/// A turn that was already running when the process died is not repeated: nobody knows what it
/// did. The session ends and says so (`docs/reference/session-persistence.md`).
#[test]
fn a_turn_running_at_a_sigkill_ends_the_session_and_is_not_repeated() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("running.db");
    let script = dir.path().join("mock.json");
    // The second reply outlasts the server, so that the kill always lands inside the turn.
    std::fs::write(
        &script,
        r#"{"hello":[{"text":"Hello."},{"delayMs":600000,"text":"Never sent."}]}"#,
    )
    .expect("write the mock script");
    let script = script.display().to_string();
    let mut server = start_server(
        free_port(),
        &db,
        "serve",
        &[("ADAM_MOCK_SCRIPT", script.clone())],
    );
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(created.status(), 202, "{}", created.body);
    let sid = session_id(&created);
    await_waiting(&server, &sid, 1, 90);
    let sent = post_json(
        &server,
        &format!("/eve/v1/session/{sid}"),
        r#"{"message":"crash me"}"#,
    );
    assert_eq!(sent.status(), 202, "{}", sent.body);
    await_events(&server, &sid, "step.started", 2, 90);
    server.kill();

    let model_calls = dir.path().join("restarted-model-calls.ndjson");
    let mut restarted = start_server(
        free_port(),
        &db,
        "restarted",
        &[
            ("ADAM_MOCK_SCRIPT", script),
            ("ADAM_MOCK_CAPTURE", model_calls.display().to_string()),
        ],
    );
    // The dead server's run lease is 30s, so the takeover has to outlast it.
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let stream = read_stream(&restarted, &sid, 0);
        if has_ended(&stream) {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "the interrupted session never ended: status {} {:?}\n--- server log ---\n{}",
            stream.status(),
            stream.event_types(),
            restarted.logs()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(
        restarted.logs().contains("SESSION_EFFECT_OUTCOME_UNKNOWN"),
        "the session ended for another reason\n--- server log ---\n{}",
        restarted.logs()
    );
    assert_eq!(
        std::fs::read_to_string(&model_calls).unwrap_or_default(),
        "",
        "the interrupted model call was repeated"
    );
    restarted.kill();
}

/// An agent built with plain `adam build` answers on the stack its own runtime gives it. The
/// managed test run sets `RUST_MIN_STACK` to 16 MiB, which an ordinary shell does not, so a turn
/// that overflows the default stack would pass there. 1 MiB is less than an unoptimised turn
/// needs on any platform: the turn completes only when the program sets its own size.
#[cfg(debug_assertions)]
#[test]
fn an_unoptimised_agent_brings_its_own_stack() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let small = [("RUST_MIN_STACK", (1024 * 1024).to_string())];
    let mut server = start_server(free_port(), &db, "stack", &small);
    let created = post_json(&server, "/eve/v1/session", r#"{"message":"echo pong"}"#);
    assert_eq!(created.status(), 202, "{}", created.body);
    let stream = await_waiting(&server, &session_id(&created), 1, 30);
    assert!(
        stream.event_types().contains(&"turn.completed".to_string()),
        "{:?}",
        stream.event_types()
    );
    assert!(
        server.child.try_wait().expect("server status").is_none(),
        "the server stopped\n--- server log ---\n{}",
        server.logs()
    );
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

    // A timed-out session's run expires with its history, so a later read is answered
    // `410 session_expired`. Only a read that lands in the moment between the terminal event
    // and the expiry sees that event, so either answer proves the timeout.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let stream = read_stream(&server, &sid, 0);
        let types = stream.event_types();
        let expired = stream.status() == 410 && stream.body.contains("\"session_expired\"");
        if expired
            || types
                .iter()
                .any(|t| matches!(t.as_str(), "session.completed" | "session.ended"))
        {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "the session never timed out: status {} {types:?}\n--- server log ---\n{}",
            stream.status(),
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    server.kill();
}

/// `--dev` with nothing authored under `instrumentation/` installs the zero-config local trace
/// store, and one turn writes the eve span tree into `.adam/traces/v1/<trace>/segments/*.json`.
///
/// This is the same tree `crates/adam-instrumentation-runtime/tests/span_tree.rs` asserts against
/// an in-memory exporter, produced here by a real session on the in-memory durable store
/// (`ADAM_STORE=memory`) driven by the mock model over HTTP.
#[test]
fn dev_writes_the_eve_span_tree_to_the_local_store() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("traces.db");
    let mut server = start_server(
        free_port(),
        &db,
        "traces",
        &[("ADAM_STORE", "memory".to_string())],
    );

    let created = post_json(&server, "/eve/v1/session", r#"{"message":"hi"}"#);
    assert_eq!(created.status(), 202, "create returned {}", created.body);
    let session_id = created
        .header("x-eve-session-id")
        .expect("x-eve-session-id on the create response");
    await_waiting(&server, &session_id, 1, 120);

    let traces = fixture_root().join(".adam").join("traces").join("v1");
    let deadline = Instant::now() + Duration::from_secs(60);
    let spans = loop {
        let found = read_trace_spans(&traces, &session_id);
        if found.iter().any(|span| span.0 == "agent.step") {
            break found;
        }
        assert!(
            Instant::now() <= deadline,
            "no local trace segments for session {session_id} under {}\n--- server log ---\n{}",
            traces.display(),
            server.logs()
        );
        std::thread::sleep(Duration::from_millis(500));
    };

    let names: Vec<&str> = spans.iter().map(|span| span.0.as_str()).collect();
    assert!(
        names.iter().any(|name| name.starts_with("invoke_agent")),
        "the turn's agent invocation span is missing; saw {names:?}"
    );
    assert!(
        names.contains(&"agent.step"),
        "the step span is missing; saw {names:?}"
    );
    assert!(
        names.iter().any(|name| name.starts_with("chat ")),
        "the model-call span is missing; saw {names:?}"
    );
    let step = spans
        .iter()
        .find(|span| span.0 == "agent.step")
        .expect("checked above");
    assert_eq!(
        step.1.get("agent.framework.name").and_then(|v| v.as_str()),
        Some("eve")
    );
    assert_eq!(
        step.1.get("agent.run.id").and_then(|v| v.as_str()),
        Some(session_id.as_str())
    );

    server.kill();
}

/// Reads every span the local store holds for one session, as `(name, attributes)` pairs.
fn read_trace_spans(
    traces: &Path,
    session_id: &str,
) -> Vec<(String, serde_json::Map<String, serde_json::Value>)> {
    let Ok(entries) = std::fs::read_dir(traces) else {
        return Vec::new();
    };
    let mut spans = Vec::new();
    for entry in entries.flatten() {
        let segments = entry.path().join("segments");
        let Ok(files) = std::fs::read_dir(&segments) else {
            continue;
        };
        let mut owned = false;
        let mut trace_spans = Vec::new();
        for file in files.flatten() {
            if file.path().extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(text) = std::fs::read_to_string(file.path()) else {
                continue;
            };
            // One segment file holds one pretty-printed span.
            let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
                continue;
            };
            let Some(name) = value.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let attributes = value
                .get("attributes")
                .and_then(|v| v.as_object())
                .cloned()
                .unwrap_or_default();
            if attributes.get("agent.run.id").and_then(|v| v.as_str()) == Some(session_id) {
                owned = true;
            }
            trace_spans.push((name.to_string(), attributes));
        }
        if owned {
            spans.extend(trace_spans);
        }
    }
    spans
}
