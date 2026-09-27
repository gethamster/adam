//! Port of eve's `test/scenarios/dev-server-apps.scenario.test.ts`: "rebuilds mounted workspace
//! extensions from source and preserves the active dist on failure".
//!
//! eve mounts a workspace extension package, edits one of its authored tool source files under a
//! running `eve dev`, and asserts: a syntactically invalid edit fails the rebuild and the prior
//! `dist/` (and the tool description it serves) keeps answering; a corrected edit publishes a new
//! generation with the new tool description.
//!
//! `tests/dev_server_rebuild_scenario.rs` already proves the supervisor's structural-rebuild
//! transaction (failed candidates keep the prior generation, a fixed candidate is promoted) with
//! a [`CandidateBuilder`] that returns a fixed prebuilt fixture binary — real enough for the
//! proxy/health/drain mechanics, but it never actually compiles anything, so it cannot stand in
//! for "rebuilds *from source*". This port drives the same [`DevSupervisor`] over a
//! [`CandidateBuilder`] that runs a *real* `cargo build` of a scratch two-crate workspace: a
//! `worker` binary (the "mounted extension host", speaking the same minimal HTTP protocol as
//! `tests/fixtures/fake_worker.rs`) that reads its tool description from a path-dependency
//! `extension` crate (the "mounted workspace extension"), compiled fresh on every rebuild. The
//! worker and extension are dependency-free (`std` only) so the nested build never needs network
//! access, and the scratch workspace is fully isolated from this repo's own `Cargo.toml`/target.

// Drives a real `cargo build` per case and polls a live worker: bounded wall-clock waits are the
// only way to observe either.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use adam_cli::dev::classify::RebuildOutcome;
use adam_cli::dev::coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const EXTENSION_MARKER_ONE: &str = "workspace extension marker one";
const EXTENSION_MARKER_TWO: &str = "workspace extension marker two";

fn cargo_command() -> String {
    std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string())
}

/// Writes the scratch workspace's fixed sources: the `worker` binary crate depends on the
/// `extension` crate by path and serves its `TOOL_DESCRIPTION` over HTTP.
fn scaffold_workspace(root: &Path) {
    std::fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"worker\", \"extension\"]\nresolver = \"2\"\n",
    )
    .expect("workspace Cargo.toml");

    std::fs::create_dir_all(root.join("extension/src")).expect("extension/src");
    std::fs::write(
        root.join("extension/Cargo.toml"),
        "[package]\nname = \"extension\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .expect("extension Cargo.toml");

    std::fs::create_dir_all(root.join("worker/src")).expect("worker/src");
    std::fs::write(
        root.join("worker/Cargo.toml"),
        "[package]\nname = \"worker\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nextension = { path = \"../extension\" }\n",
    )
    .expect("worker Cargo.toml");
    std::fs::write(root.join("worker/src/main.rs"), WORKER_MAIN_SOURCE)
        .expect("worker/src/main.rs");
}

/// A minimal hand-rolled HTTP/1.1 server, mirroring `tests/fixtures/fake_worker.rs`'s protocol:
/// `GET /eve/v1/health` -> `200 ok` (the coordinator's readiness probe), and `GET
/// /tool-description` -> `200 <extension::TOOL_DESCRIPTION>` (what this scenario asserts on). No
/// third-party crates, so the nested build never resolves or fetches anything.
const WORKER_MAIN_SOURCE: &str = r#"
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};

fn main() {
    let bind = std::env::var("ADAM_BIND").expect("ADAM_BIND");
    let listener = TcpListener::bind(&bind).expect("bind ADAM_BIND");
    for stream in listener.incoming() {
        let Ok(mut stream) = stream else { continue };
        serve_one(&mut stream);
    }
}

fn serve_one(stream: &mut TcpStream) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    match path {
        "/eve/v1/health" => write_response(stream, 200, "ok"),
        "/tool-description" => write_response(stream, 200, extension::TOOL_DESCRIPTION),
        _ => write_response(stream, 404, "not found"),
    }
}

fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = if status == 200 { "OK" } else { "Not Found" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
}
"#;

fn extension_source(description: &str, valid: bool) -> String {
    if valid {
        format!("pub const TOOL_DESCRIPTION: &str = \"{description}\";\n")
    } else {
        // A syntactically invalid edit, analogous to eve's `const invalid: string = 1;`: `str` is
        // unsized and `1` is not a string literal, so this never compiles.
        format!("pub const TOOL_DESCRIPTION: &str = \"{description}\";\nconst invalid: str = 1;\n")
    }
}

fn write_extension_source(root: &Path, description: &str, valid: bool) {
    std::fs::write(
        root.join("extension/src/lib.rs"),
        extension_source(description, valid),
    )
    .expect("extension/src/lib.rs");
}

/// Runs a real `cargo build` of the scratch workspace's `worker` binary, isolated under its own
/// `target/` directory. Returns the compiled executable, or the captured rustc/cargo diagnostics
/// as the error a broken authored edit produces.
fn workspace_builder(root: PathBuf) -> Box<dyn CandidateBuilder> {
    Box::new(move || -> anyhow::Result<PathBuf> {
        let target_dir = root.join("target");
        let output = std::process::Command::new(cargo_command())
            .arg("build")
            .arg("--quiet")
            .arg("--manifest-path")
            .arg(root.join("Cargo.toml"))
            .arg("--target-dir")
            .arg(&target_dir)
            .arg("--bin")
            .arg("worker")
            .env("CARGO_TARGET_DIR", &target_dir)
            .output()
            .map_err(|error| anyhow::anyhow!("failed to run cargo build: {error}"))?;
        if !output.status.success() {
            anyhow::bail!(
                "workspace extension build failed:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(target_dir.join("debug").join("worker"))
    })
}

async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status line: {response:?}"));
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

async fn tool_description(supervisor: &DevSupervisor) -> String {
    let (status, body) = get(supervisor.public_addr(), "/tool-description").await;
    assert_eq!(status, 200);
    body
}

#[tokio::test]
async fn rebuilds_mounted_workspace_extensions_from_source_and_preserves_the_active_dist_on_failure()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let workspace_root = dir.path().join("workspace");
    std::fs::create_dir_all(&workspace_root).expect("workspace root");
    scaffold_workspace(&workspace_root);
    write_extension_source(&workspace_root, EXTENSION_MARKER_ONE, true);

    let app_root = dir.path().join("app");
    std::fs::create_dir_all(&app_root).expect("app root");
    let mut supervisor = DevSupervisor::start(
        app_root,
        "worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        workspace_builder(workspace_root.clone()),
        WorkerLaunch {
            args: Vec::new(),
            extra_env_fn: Box::new(|_addr| Vec::new()),
        },
    )
    .await
    .expect("supervisor starts generation 0 from a real build");
    assert_eq!(supervisor.current_generation(), 0);
    assert_eq!(tool_description(&supervisor).await, EXTENSION_MARKER_ONE);

    // An edit that fails to compile: the candidate build never produces a worker, so the prior
    // generation and its tool description keep serving.
    write_extension_source(&workspace_root, "rejected marker", false);
    let extension_src = workspace_root.join("extension/src/lib.rs");
    let outcome = supervisor
        .handle_batch(std::slice::from_ref(&extension_src))
        .await;
    assert_eq!(outcome, RebuildOutcome::Structural);
    assert_eq!(supervisor.current_generation(), 0);
    assert_eq!(tool_description(&supervisor).await, EXTENSION_MARKER_ONE);
    assert_eq!(get(supervisor.public_addr(), "/eve/v1/health").await.0, 200);

    // A corrected edit: the real rebuild succeeds and publishes a new generation.
    write_extension_source(&workspace_root, EXTENSION_MARKER_TWO, true);
    let outcome = supervisor
        .handle_batch(std::slice::from_ref(&extension_src))
        .await;
    assert_eq!(outcome, RebuildOutcome::Structural);
    assert_eq!(supervisor.current_generation(), 1);
    assert_eq!(tool_description(&supervisor).await, EXTENSION_MARKER_TWO);

    supervisor.shutdown().await;
}
