//! Port of eve's `test/scenarios/dev-server-chaos.scenario.test.ts` ("eve dev server chaos").
//!
//! eve runs `eve dev` on a weather app with an extra chaos channel and hammers it with authored
//! edits, crashes, aborted streams and concurrent rebuilds while probing health. Here the dev
//! supervisor runs over the fake worker fixture (`tests/fixtures/fake_worker.rs`: `/whoami`,
//! `/stream`, `/crash`), an authored edit is the supervisor's structural rebuild, a broken edit
//! is a candidate build that fails, and crash recovery is the check `adam dev`'s run loop polls.
//!
//! The host-side cases, "reports the socket peer as the client address despite forged headers"
//! and "rejects untrusted internal transport requests on the public listener", are in
//! `adam-host/tests/dev_server_host_boundary.rs`. eve's follow-up model turns and tool-revision
//! checks need a real agent build and are what the e2e fixtures cover.

// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use adam_cli::dev::coordinator::{
    CRASH_POLL_INTERVAL, CandidateBuilder, DevSupervisor, WorkerLaunch,
};
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn fake_worker_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_adam-cli-fake-worker"))
}

fn working_builder() -> Box<dyn CandidateBuilder> {
    Box::new(|| -> anyhow::Result<PathBuf> { Ok(fake_worker_path()) })
}

/// A candidate build that fails the way a broken authored edit does.
fn broken_builder() -> Box<dyn CandidateBuilder> {
    Box::new(|| -> anyhow::Result<PathBuf> {
        anyhow::bail!("error: expected one of `,` or `}}`, found `is`")
    })
}

async fn start_supervisor(app_root: &std::path::Path) -> DevSupervisor {
    DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        working_builder(),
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

async fn get(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await.ok()?;
    let status = response.split_whitespace().nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_string();
    Some((status, body))
}

async fn health(addr: SocketAddr) -> Option<u16> {
    get(addr, "/eve/v1/health").await.map(|(status, _)| status)
}

/// eve's `startHealthProbe`: `GET /eve/v1/health` every 50ms, recording every non-200.
struct HealthProbe {
    probes: Arc<AtomicUsize>,
    failures: Arc<Mutex<Vec<String>>>,
    stopped: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl HealthProbe {
    fn start(addr: SocketAddr) -> Self {
        let probes = Arc::new(AtomicUsize::new(0));
        let failures = Arc::new(Mutex::new(Vec::new()));
        let stopped = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let (probes, failures, stopped) = (probes.clone(), failures.clone(), stopped.clone());
            async move {
                while !stopped.load(Ordering::SeqCst) {
                    probes.fetch_add(1, Ordering::SeqCst);
                    match tokio::time::timeout(Duration::from_secs(10), health(addr)).await {
                        Ok(Some(200)) => {}
                        other => failures.lock().push(format!("health: {other:?}")),
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        });
        Self {
            probes,
            failures,
            stopped,
            task,
        }
    }

    fn count(&self) -> usize {
        self.probes.load(Ordering::SeqCst)
    }

    async fn wait_past(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.count() <= count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the health probe keeps running");
    }

    async fn stop(self) -> Vec<String> {
        self.stopped.store(true, Ordering::SeqCst);
        self.task.await.unwrap();
        self.failures.lock().clone()
    }
}

/// Opens `GET /stream` through the proxy and reads its head and first chunk.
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

/// Polls the run loop's crash check until it restarts the worker.
async fn recover_from_crash(supervisor: &mut DevSupervisor) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !supervisor.restart_if_crashed().await {
            tokio::time::sleep(CRASH_POLL_INTERVAL).await;
        }
    })
    .await
    .expect("the crashed worker is restarted");
}

async fn wait_healthy(addr: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while health(addr).await != Some(200) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the dev server recovers");
}

#[tokio::test]
async fn keeps_every_request_succeeding_through_an_authored_edit_storm() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let probe = HealthProbe::start(supervisor.public_addr());
    probe.wait_past(0).await;

    for round in 1..=3u64 {
        let probes_before_round = probe.count();
        // Two quick edits, then a broken one the candidate build rejects: the served
        // generation must not move.
        supervisor.structural_rebuild().await;
        supervisor.structural_rebuild().await;
        let before_break = supervisor.current_generation();
        supervisor.set_builder_for_test(broken_builder());
        supervisor.structural_rebuild().await;
        assert_eq!(
            supervisor.current_generation(),
            before_break,
            "round {round}"
        );
        // The fix, rebuilt twice back to back.
        supervisor.set_builder_for_test(working_builder());
        supervisor.structural_rebuild().await;
        supervisor.structural_rebuild().await;
        probe.wait_past(probes_before_round).await;
    }

    let generation = supervisor.current_generation();
    assert_eq!(generation, 12);
    assert_eq!(
        get(supervisor.public_addr(), "/whoami").await,
        Some((200, generation.to_string()))
    );
    let failures = probe.stop().await;
    assert!(failures.is_empty(), "{failures:#?}");
    supervisor.shutdown().await;
}

#[tokio::test]
async fn recovers_through_worker_crashes_aborted_streams_and_concurrent_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();
    assert_eq!(get(public, "/whoami").await, Some((200, "0".into())));

    // A stream the client aborts mid-flight.
    drop(open_stream(public).await);

    let crash = get(public, "/crash").await.map(|(status, _)| status);
    assert!(matches!(crash, Some(200 | 502 | 503)), "{crash:?}");
    recover_from_crash(&mut supervisor).await;
    assert_eq!(get(public, "/whoami").await, Some((200, "1".into())));
    let burst = futures::future::join_all((0..10).map(|_| health(public))).await;
    assert_eq!(burst, vec![Some(200); 10]);

    // A crash racing a rebuild.
    let crash = tokio::spawn(get(public, "/crash"));
    supervisor.structural_rebuild().await;
    let _ = crash.await;
    // Whichever generation the crash hit, the run loop's crash check plus the proxy bring the
    // public port back.
    let recovered = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::time::sleep(CRASH_POLL_INTERVAL).await;
            supervisor.restart_if_crashed().await;
            if health(public).await == Some(200) {
                return;
            }
        }
    })
    .await;
    assert!(recovered.is_ok(), "the dev server never recovered");
    supervisor.shutdown().await;
}

#[tokio::test]
async fn terminates_an_open_stream_within_a_bounded_deadline_when_its_worker_crashes() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();
    let mut stream = open_stream(public).await;

    let _ = get(public, "/crash").await;
    let settled = tokio::time::timeout(Duration::from_secs(15), async {
        while next_chunk(&mut stream).await.is_some() {}
    })
    .await;
    assert!(settled.is_ok(), "the crashed worker's stream never settled");

    recover_from_crash(&mut supervisor).await;
    wait_healthy(public).await;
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
    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        while next_chunk(&mut stream).await.is_some() {}
    })
    .await;
    assert!(settled.is_ok(), "the shutdown stream never settled");
}
