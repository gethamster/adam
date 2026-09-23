//! The new-user path end to end, as a person following the README would run it:
//!
//! `adam init my-agent` (against this checkout via `ADAM_LOCAL_PATH`), `adam add` a tool, a
//! connection and an instrumentation item, `adam integration setup web`, `adam integration setup
//! discord --non-interactive --answer ..` with a fake bot token (stored in the agent's vault),
//! `adam build`, then `adam start` in the background, create a session over HTTP, read the reply
//! off its stream, and check the Discord route is served.
//! The model is the scripted mock (`adam::models::mock` + `ADAM_MOCK_SCRIPT`), so no provider is
//! contacted. The project lives in an uncanonicalized temp dir, which on macOS sits behind the
//! `/var` -> `/private/var` symlink.
//!
//! Ignored by default because it compiles the full adam crate graph; run it with
//! `cargo test -p adam-cli --test new_user_smoke -- --ignored` (it shares this workspace's target
//! directory to reuse compiled dependencies).

// Waiting on a real server process: wall-clock deadlines are the point here, not a workflow body.
#![allow(clippy::disallowed_methods)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const REPLY: &str = "Hi from the mock model!";

fn adam(project: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.arg("--cwd").arg(project);
    command
}

fn run(command: &mut Command, what: &str) -> String {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    assert!(
        output.status.success(),
        "{what} failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"))
}

/// Kills the server when the test ends, pass or fail.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One HTTP/1.1 request; reads until the connection closes, `until` appears, or 30 s pass.
fn http(port: u16, method: &str, path: &str, body: Option<&str>, until: Option<&str>) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .expect("read timeout");
    let body = body.unwrap_or("");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("write request");
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut response = Vec::new();
    let mut buffer = [0u8; 8192];
    while Instant::now() < deadline {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                response.extend_from_slice(&buffer[..read]);
                if until.is_some_and(|needle| String::from_utf8_lossy(&response).contains(needle)) {
                    break;
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("read {path}: {error}"),
        }
    }
    String::from_utf8_lossy(&response).into_owned()
}

fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

#[test]
#[ignore = "compiles the full adam crate graph and serves the agent"]
fn a_new_agent_inits_adds_items_builds_serves_and_answers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("my-agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT),
        "adam init",
    );
    for item in [
        "tool/web_fetch",
        "connection/linear",
        "instrumentation/sentry",
    ] {
        run(
            adam(&project).arg("add").arg(item).arg("--non-interactive"),
            &format!("adam add {item}"),
        );
    }
    run(
        adam(&project).args(["integration", "setup", "web", "--non-interactive"]),
        "adam integration setup web",
    );
    assert!(project.join("agent/tools/web_fetch.rs").is_file());
    assert!(project.join("agent/connections/linear.rs").is_file());
    assert!(project.join("agent/instrumentation/sentry.rs").is_file());
    assert!(project.join("web/Cargo.toml").is_file());

    // A managed channel, non-interactively: the authorize step stores the (fake) bot token in the
    // agent's vault instead of a Vercel Connect connector. `ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION`
    // skips the Discord API calls a real token would get.
    run(
        adam(&project)
            .args(["integration", "setup", "discord", "--non-interactive"])
            .args([
                "--answer",
                r#"discord-bot-token="MTIzNDU2Nzg5MDEyMzQ1Njc4.fake.token""#,
                "--answer",
                r#"discord-command-name="ask""#,
                "--answer",
                r#"discord-command-description="Ask the agent""#,
            ])
            .env("ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION", "1"),
        "adam integration setup discord",
    );
    let discord = std::fs::read_to_string(project.join("agent/channels/discord.rs"))
        .expect("agent/channels/discord.rs");
    assert!(
        discord.contains("adam::channels::credential(\"discord\")"),
        "{discord}"
    );
    assert!(project.join(".adam/oauth.db").is_file());

    // The scripted mock model, so the turn is deterministic and offline.
    std::fs::write(
        project.join("agent/agent.rs"),
        // No `model_context_window_tokens`: the mock model compiles with a default window.
        "adam::agent! {\n    model: adam::models::mock(\"hello\"),\n}\n",
    )
    .expect("write agent.rs");
    let mock_script = project.join("mock.json");
    std::fs::write(
        &mock_script,
        format!("{{ \"hello\": [ {{ \"text\": {REPLY:?} }} ] }}\n"),
    )
    .expect("write mock.json");

    run(
        adam(&project)
            .arg("build")
            .env("CARGO_TARGET_DIR", target_dir()),
        "adam build",
    );

    let port = free_port();
    let log = std::fs::File::create(dir.path().join("serve.log")).expect("log");
    let _server = Server(
        adam(&project)
            .arg("start")
            .arg("--no-build")
            .arg("--port")
            .arg(port.to_string())
            .env("CARGO_TARGET_DIR", target_dir())
            .env("ADAM_DEV", "1")
            .env("ADAM_MOCK_SCRIPT", &mock_script)
            .env("ADAM_DB", dir.path().join("adam.db"))
            .stdout(Stdio::from(log.try_clone().expect("log")))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("adam start"),
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "adam start never listened:\n{}",
            std::fs::read_to_string(dir.path().join("serve.log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(250));
    }

    let created = http(
        port,
        "POST",
        "/eve/v1/session",
        Some(r#"{"message":"Hello there"}"#),
        None,
    );
    assert!(created.starts_with("HTTP/1.1 202"), "{created}");
    let session_id = created
        .split("\"sessionId\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or_else(|| panic!("no session id in {created}"))
        .to_string();

    let stream = http(
        port,
        "GET",
        &format!("/eve/v1/session/{session_id}/stream"),
        None,
        Some(REPLY),
    );
    assert!(stream.contains(REPLY), "no reply on the stream:\n{stream}");
    assert!(stream.contains("session.started"), "{stream}");

    // The Discord channel loaded with the stored credentials: its interactions route exists and
    // refuses an unsigned request instead of answering 404.
    let interaction = http(port, "POST", "/eve/v1/discord", Some("{}"), None);
    assert!(
        interaction.starts_with("HTTP/1.1 4") && !interaction.starts_with("HTTP/1.1 404"),
        "{interaction}"
    );
}
