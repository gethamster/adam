//! Port of eve's `test/scenarios/dev-server-drain.scenario.test.ts` ("eve dev drained worker
//! replacement").
//!
//! eve runs `eve dev` on a weather app with an extra channel (`/drain/worker-id`,
//! `/drain/slow-stream`, `/drain/crash`) and replaces its worker by editing `.env.local`. Here the
//! dev supervisor runs over the fake worker fixture (`tests/fixtures/fake_worker.rs`), whose
//! `/whoami` names the generation that answered, `/stream` never ends on its own and `/crash`
//! exits the process; a replacement is the supervisor's structural rebuild (what a watched edit
//! triggers), and the crash check is the one `adam dev`'s run loop polls.
//!
//! "reports a socket-derived client address despite forged forwarding headers" is the worker's
//! guarantee (the proxy connects over loopback; the host reads the socket peer before any
//! `x-forwarded-for`), ported against the host dispatcher in
//! `adam-host/tests/dev_server_host_boundary.rs`.
//!
//! eve's first case also completes a model turn afterwards; that end-to-end half needs a real
//! agent build and is what the e2e fixtures cover.

// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use adam_cli::dev::coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn fake_worker_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_adam-cli-fake-worker"))
}

async fn start_supervisor(app_root: &std::path::Path) -> DevSupervisor {
    let builder: Box<dyn CandidateBuilder> =
        Box::new(|| -> anyhow::Result<PathBuf> { Ok(fake_worker_path()) });
    DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        builder,
        WorkerLaunch {
            args: Vec::new(),
            extra_env_fn: Box::new(|addr: SocketAddr| {
                vec![("FAKE_WORKER_BIND".to_string(), addr.to_string())]
            }),
        },
    )
    .await
    .expect("supervisor starts generation 0")
}

/// Reads one response's status line, headers and (content-length) body off `reader`.
async fn read_response<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> (u16, String) {
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status line: {status_line:?}"));
    let mut content_length = 0;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).await.unwrap();
    (status, String::from_utf8(body).unwrap())
}

async fn get(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .ok()?;
    Some(read_response(&mut BufReader::new(stream)).await)
}

/// Opens `GET /stream` and reads its head and first chunk.
async fn open_stream(addr: SocketAddr) -> BufReader<TcpStream> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("GET /stream HTTP/1.1\r\nHost: {addr}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert!(line.contains(" 200"), "{line:?}");
    loop {
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
    }
    assert!(next_chunk(&mut reader).await.is_some());
    reader
}

/// The next chunk of a chunked body, or `None` at its end (or when the connection dies).
async fn next_chunk(reader: &mut BufReader<TcpStream>) -> Option<String> {
    let mut size = String::new();
    if reader.read_line(&mut size).await.ok()? == 0 {
        return None;
    }
    let size = usize::from_str_radix(size.trim(), 16).ok()?;
    if size == 0 {
        return None;
    }
    let mut chunk = vec![0; size + 2];
    reader.read_exact(&mut chunk).await.ok()?;
    chunk.truncate(size);
    String::from_utf8(chunk).ok()
}

#[tokio::test]
async fn keeps_an_admitted_stream_flowing_on_the_retired_worker_across_a_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();
    let mut stream = open_stream(public).await;

    // The replacement's drain waits on this admitted stream, so it runs beside the reads.
    let replacement = tokio::spawn(async move {
        supervisor.structural_rebuild().await;
        supervisor
    });
    let promoted = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if get(public, "/whoami").await.map(|(_, body)| body) == Some("1".into()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        promoted.is_ok(),
        "the replacement worker was never promoted"
    );

    // The retired worker must still be producing: several further chunks arrive after the
    // swap, then the client walks away cleanly.
    for _ in 0..5 {
        assert_eq!(next_chunk(&mut stream).await.as_deref(), Some("chunk\n"));
    }
    drop(stream);

    let supervisor = tokio::time::timeout(Duration::from_secs(15), replacement)
        .await
        .expect("the retired worker drains once its stream is gone")
        .unwrap();
    assert_eq!(get(public, "/whoami").await, Some((200, "1".into())));
    supervisor.shutdown().await;
}

#[tokio::test]
async fn serves_a_kept_alive_connection_across_a_worker_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();

    let stream = TcpStream::connect(public).await.unwrap();
    let local_port = stream.local_addr().unwrap().port();
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    let request =
        format!("GET /whoami HTTP/1.1\r\nHost: {public}\r\nConnection: keep-alive\r\n\r\n");

    write.write_all(request.as_bytes()).await.unwrap();
    let first = read_response(&mut reader).await;
    assert_eq!(first, (200, "0".into()));

    supervisor.structural_rebuild().await;

    // The same client socket, still open, now reaches the replacement.
    write.write_all(request.as_bytes()).await.unwrap();
    let second = read_response(&mut reader).await;
    assert_eq!(write.as_ref().local_addr().unwrap().port(), local_port);
    assert_eq!(second, (200, "1".into()));
    supervisor.shutdown().await;
}

#[tokio::test]
async fn restarts_the_worker_after_a_crash_and_keeps_serving() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();
    assert_eq!(get(public, "/whoami").await, Some((200, "0".into())));
    assert!(!supervisor.restart_if_crashed().await);

    assert_eq!(get(public, "/crash").await, Some((200, "crashing".into())));

    // What `adam dev`'s run loop does every `CRASH_POLL_INTERVAL`.
    let restarted = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if supervisor.restart_if_crashed().await {
                return;
            }
            tokio::time::sleep(adam_cli::dev::coordinator::CRASH_POLL_INTERVAL).await;
        }
    })
    .await;
    assert!(restarted.is_ok(), "the crashed worker was never restarted");
    assert_eq!(supervisor.current_generation(), 1);
    assert_eq!(get(public, "/whoami").await, Some((200, "1".into())));
    assert_eq!(
        get(public, "/eve/v1/health").await,
        Some((200, "ok".into()))
    );
    supervisor.shutdown().await;
}

#[tokio::test]
async fn shuts_down_within_a_bounded_deadline_while_a_stream_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let supervisor = start_supervisor(dir.path()).await;
    let mut stream = open_stream(supervisor.public_addr()).await;

    let started = Instant::now();
    supervisor.shutdown().await;
    // eve's harness escalates to SIGKILL at 10s; a graceful stop must beat it.
    assert!(
        started.elapsed() < Duration::from_secs(9),
        "{:?}",
        started.elapsed()
    );

    // The open stream ends (or errors) rather than hanging.
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while next_chunk(&mut stream).await.is_some() {}
    })
    .await;
    assert!(ended.is_ok(), "the open stream never ended");
}
