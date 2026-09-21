//! Regression test: a real `adam-client` session sending a *second* turn against a real
//! `hello-agent serve` process must succeed.
//!
//! `adam-client`'s `ClientSession::send` requires the send route's JSON response to carry a
//! `deliveryId` (`crates/adam-client/src/session.rs`'s `send_internal`), which it uses to filter
//! the turn's own stream events. The host's per-route `attach_session` factory
//! (`adam-host/src/dispatch.rs`) mints that id from the channel's own delivery identity
//! (`channel_kind`/`channel_name`); a bare `SessionHandleMetadata::default()` — no channel
//! identity — silently mints none, which only shows up on the *second* send (the first turn goes
//! through `create_session_route`, a separate path this client doesn't validate).

// A test harness driving a real server legitimately reads the wall clock for its own deadlines;
// the workspace lint exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use adam::UserContent;
use adam_client::Client;
use adam_client::types::{ClientOptions, SendTurnOptions};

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
    let log = db.with_extension("client-second-turn.log");
    let file = std::fs::File::create(&log).expect("create the server log");
    let child = Command::new(env!("CARGO_BIN_EXE_hello-agent"))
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
        .stderr(file)
        .spawn()
        .expect("spawn hello-agent serve");
    let server = Server { child, port, log };
    wait_for_health(&server);
    server
}

fn wait_for_health(server: &Server) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let probe = Command::new("curl")
            .args([
                "-sS",
                "-o",
                "/dev/null",
                "-w",
                "%{http_code}",
                &format!("{}/eve/v1/health", server.base()),
            ])
            .output()
            .expect("run curl");
        if String::from_utf8_lossy(&probe.stdout).trim() == "200" {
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

/// A second `send()` on the same client session must succeed — it must not fail with "Message
/// route did not return a delivery id" the way it did before the host's per-route
/// `attach_session` carried the channel's real delivery identity.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_client_send_succeeds() {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = dir.path().join("adam.db");
    let server = start_server(free_port(), &db);

    let client = Client::new(ClientOptions::new(server.base()));
    let created = client
        .sessions
        .create(UserContent::text("hi"), SendTurnOptions::default())
        .await
        .unwrap_or_else(|error| {
            panic!(
                "session creation failed: {error}\n--- server log ---\n{}",
                server.logs()
            )
        });
    assert!(
        !created.response.session_id.is_empty(),
        "the created session has no id"
    );

    // The decisive assertion: this is the exact call that raised "Message route did not return a
    // delivery id. Update the server before sending with this client." before the fix.
    let second = created
        .session
        .send(
            UserContent::text("are you still there?"),
            SendTurnOptions::default(),
        )
        .await;
    let second = second.unwrap_or_else(|error| {
        panic!(
            "the second send failed: {error}\n--- server log ---\n{}",
            server.logs()
        )
    });
    assert_eq!(second.session_id, created.response.session_id);
}
