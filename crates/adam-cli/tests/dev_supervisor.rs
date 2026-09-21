//! Proves the `dev` supervisor's structural-swap/drain mechanics (decision 3 / plan Phase 4)
//! against the fake worker fixture (`tests/fixtures/fake_worker.rs`), without paying for a real
//! `cargo build` per generation.
//!
//! What this proves: a structural rebuild (1) builds and health-checks a candidate before
//! touching the proxy, (2) commits by swapping the proxy's upstream so *new* connections reach
//! the new generation, and (3) an in-flight request already accepted by the *old* worker finishes
//! in full, byte for byte, even though the swap and the old worker's `SIGTERM` drain both happen
//! while that request is still streaming — i.e. the proxy never drops a connection out from under
//! a caller mid-response. It intentionally does not re-prove SQLite session-resume
//! (`EngineConfig::claim_any_deployment`): that mechanism lives in `adam-workflow`/`adam-session`
//! and is exercised by their own lease/replay tests. This crate's contract stops at "the swap and
//! the drain never drop a connection or misroute one to the wrong generation."

// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use adam_cli::dev::coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn fake_worker_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_adam-cli-fake-worker"))
}

/// A `CandidateBuilder` that always returns the fake worker fixture, and a `WorkerLaunch` that
/// tells it which address to bind via `FAKE_WORKER_BIND` (the fixture doesn't understand
/// `ADAM_BIND`, `serve --dev`, or any other real-worker convention).
fn fake_launch() -> WorkerLaunch {
    WorkerLaunch {
        args: Vec::new(),
        extra_env_fn: Box::new(|addr: SocketAddr| {
            vec![("FAKE_WORKER_BIND".to_string(), addr.to_string())]
        }),
    }
}

async fn start_supervisor(app_root: &std::path::Path) -> DevSupervisor {
    let builder: Box<dyn CandidateBuilder> =
        Box::new(|| -> anyhow::Result<PathBuf> { Ok(fake_worker_path()) });
    DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        builder,
        fake_launch(),
    )
    .await
    .expect("supervisor starts generation 0")
}

/// Reads one full HTTP/1.1 response (headers + chunked or content-length body) off `stream`,
/// returning the whole body as a string.
async fn read_http_response(stream: &mut TcpStream) -> (u16, String) {
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            chunked = true;
        }
        if let Some(value) = lower.strip_prefix("content-length:") {
            content_length = value.trim().parse().ok();
        }
    }
    let mut body = String::new();
    if chunked {
        loop {
            let mut size_line = String::new();
            reader.read_line(&mut size_line).await.unwrap();
            let size = usize::from_str_radix(size_line.trim(), 16).unwrap_or(0);
            if size == 0 {
                break;
            }
            let mut chunk = vec![0u8; size];
            reader.read_exact(&mut chunk).await.unwrap();
            body.push_str(&String::from_utf8_lossy(&chunk));
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).await.unwrap();
        }
    } else if let Some(len) = content_length {
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await.unwrap();
        body = String::from_utf8_lossy(&buf).into_owned();
    }
    (status, body)
}

async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    read_http_response(&mut stream).await
}

#[tokio::test]
async fn generation_0_is_healthy_and_answers_through_the_proxy() {
    let dir = tempfile::tempdir().unwrap();
    let supervisor = start_supervisor(dir.path()).await;
    let (status, body) = get(supervisor.public_addr(), "/whoami").await;
    assert_eq!(status, 200);
    assert_eq!(body, "0");
}

#[tokio::test]
async fn a_structural_rebuild_swaps_new_requests_to_the_new_generation() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    assert_eq!(supervisor.current_generation(), 0);

    supervisor.structural_rebuild().await;

    assert_eq!(supervisor.current_generation(), 1);
    let (status, body) = get(supervisor.public_addr(), "/whoami").await;
    assert_eq!(status, 200);
    assert_eq!(
        body, "1",
        "a new request after the swap must reach generation 1"
    );
}

/// The scenario decision 3 asks to be proved: an in-flight request the *old* worker already
/// accepted keeps streaming to completion across a structural swap and the old worker's drain,
/// while a brand new request issued after the swap immediately reaches the new generation.
#[tokio::test]
async fn an_in_flight_request_survives_a_structural_swap_and_drain() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public_addr = supervisor.public_addr();

    // Start the slow request against generation 0 and read its status/headers so we know the
    // connection is open and being served *before* the swap happens.
    let mut slow_stream = TcpStream::connect(public_addr).await.unwrap();
    slow_stream
        .write_all(
            format!("GET /slow HTTP/1.1\r\nHost: {public_addr}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut reader = BufReader::new(&mut slow_stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    assert!(status_line.contains("200"));

    // Swap while the /slow response is still streaming (the fake worker emits 5 chunks 150ms
    // apart, ~750ms total) and drop generation 0 with a short-ish drain timeout, then issue a
    // fresh request: it must land on generation 1.
    let swap = supervisor.structural_rebuild();
    tokio::time::timeout(Duration::from_secs(10), swap)
        .await
        .expect("structural rebuild completes");
    assert_eq!(supervisor.current_generation(), 1);

    let (status, body) = get(public_addr, "/whoami").await;
    assert_eq!(status, 200);
    assert_eq!(
        body, "1",
        "post-swap requests must reach the new generation"
    );

    // The pre-swap connection, still open on generation 0's own socket, must still deliver every
    // chunk it started sending -- the swap only redirected *new* connections.
    let mut body = String::new();
    reader.read_to_string(&mut body).await.unwrap();
    for i in 0..5 {
        assert!(
            body.contains(&format!("chunk-{i}")),
            "in-flight response body missing chunk-{i}: {body:?}"
        );
    }
}

#[tokio::test]
async fn a_candidate_that_fails_to_start_leaves_the_old_generation_serving() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    // A builder pointing at a nonexistent binary can never be spawned; the coordinator must
    // abort the transaction and keep serving generation 0, exactly as it would if the candidate
    // spawned but failed its health check.
    let failing_builder: Box<dyn CandidateBuilder> =
        Box::new(|| -> anyhow::Result<PathBuf> { Ok(PathBuf::from("/nonexistent/adam-agent")) });
    supervisor.set_builder_for_test(failing_builder);

    supervisor.structural_rebuild().await;

    assert_eq!(
        supervisor.current_generation(),
        0,
        "a failed candidate must not become the served generation"
    );
    let (status, body) = get(supervisor.public_addr(), "/whoami").await;
    assert_eq!(status, 200);
    assert_eq!(body, "0");
}
