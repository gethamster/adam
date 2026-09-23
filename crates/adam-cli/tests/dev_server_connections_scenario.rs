//! Port of eve's `test/scenarios/dev-server-connections.scenario.test.ts` ("eve dev server live
//! connections").
//!
//! eve holds a stream, a kept-alive socket and a WebSocket open across structural worker
//! replacements under `eve dev`. Here the dev supervisor runs over the fake worker fixture
//! (`tests/fixtures/fake_worker.rs`: `/whoami` names the serving generation, `/stream` never ends
//! on its own, `/socket` is an upgrade that echoes each line tagged with its generation), and a
//! replacement is the supervisor's structural rebuild. eve's candidate blocked in its
//! instrumentation boot is a candidate build held until the test releases it.

// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_cli::dev::coordinator::{DevSupervisor, WorkerLaunch};
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn fake_worker_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_adam-cli-fake-worker"))
}

async fn start_supervisor(app_root: &std::path::Path) -> DevSupervisor {
    DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        Box::new(|| -> anyhow::Result<PathBuf> { Ok(fake_worker_path()) }),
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
    reader
}

async fn wait_for_generation(addr: SocketAddr, generation: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if get(addr, "/whoami").await.map(|(_, body)| body).as_deref() == Some(generation) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("generation {generation} was never promoted"));
}

#[tokio::test(flavor = "multi_thread")]
async fn keeps_streams_and_parent_control_routes_alive_while_a_structural_candidate_is_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();
    let mut stream = open_stream(public).await;
    assert_eq!(next_chunk(&mut stream).await.as_deref(), Some("chunk\n"));

    // The public route must answer continuously through candidate preparation and promotion,
    // not merely at spot checks.
    let polling = Arc::new(AtomicBool::new(true));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let poller = tokio::spawn({
        let (polling, failures) = (polling.clone(), failures.clone());
        async move {
            while polling.load(Ordering::SeqCst) {
                match get(public, "/eve/v1/health").await {
                    Some((200, _)) => {}
                    other => failures.lock().push(format!("{other:?}")),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    });

    // A candidate whose preparation blocks until released.
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let (started_tx, release_rx) = (Mutex::new(started_tx), Mutex::new(release_rx));
    supervisor.set_builder_for_test(Box::new(move || -> anyhow::Result<PathBuf> {
        let _ = started_tx.lock().send(());
        let _ = release_rx.lock().recv();
        Ok(fake_worker_path())
    }));
    let rebuild = tokio::spawn(async move {
        supervisor.structural_rebuild().await;
        supervisor
    });
    tokio::task::spawn_blocking(move || started_rx.recv().unwrap())
        .await
        .unwrap();

    // While the candidate prepares, generation 0 keeps serving.
    assert_eq!(get(public, "/whoami").await, Some((200, "0".into())));
    release_tx.send(()).unwrap();
    wait_for_generation(public, "1").await;

    polling.store(false, Ordering::SeqCst);
    poller.await.unwrap();
    assert!(failures.lock().is_empty(), "{:?}", failures.lock());

    // The stream admitted before the swap is still served by the retired worker, then ends
    // cleanly once the client releases it.
    assert_eq!(next_chunk(&mut stream).await.as_deref(), Some("chunk\n"));
    drop(stream);
    let supervisor = tokio::time::timeout(Duration::from_secs(15), rebuild)
        .await
        .expect("the retired worker drains")
        .unwrap();
    supervisor.shutdown().await;
}

#[tokio::test]
async fn serves_a_kept_alive_connection_across_a_structural_worker_replacement() {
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
    assert_eq!(read_response(&mut reader).await, (200, "0".into()));

    supervisor
        .handle_batch(&[dir.path().join("agent/instrumentation/reload.rs")])
        .await;

    write.write_all(request.as_bytes()).await.unwrap();
    assert_eq!(read_response(&mut reader).await, (200, "1".into()));
    assert_eq!(write.as_ref().local_addr().unwrap().port(), local_port);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn keeps_an_admitted_websocket_on_its_worker_while_a_ready_replacement_is_promoted() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = start_supervisor(dir.path()).await;
    let public = supervisor.public_addr();

    let stream = TcpStream::connect(public).await.unwrap();
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);
    write
        .write_all(
            format!(
                "GET /socket HTTP/1.1\r\nHost: {public}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
                 Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    // Exactly one handshake reaches the client: the worker's own `101`.
    let mut head = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        head.push(line.trim_end().to_ascii_lowercase());
    }
    assert!(head[0].starts_with("http/1.1 101"), "{head:?}");
    assert!(
        head.iter()
            .any(|line| line == "sec-websocket-accept: fake-accept"),
        "{head:?}"
    );

    let mut exchange = async |message: &str| {
        write
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
        let mut reply = String::new();
        reader.read_line(&mut reply).await.unwrap();
        reply.trim_end().to_string()
    };
    assert_eq!(exchange("before").await, "hidden:0:before");

    let rebuild = tokio::spawn(async move {
        supervisor.structural_rebuild().await;
        supervisor
    });
    wait_for_generation(public, "1").await;

    assert_eq!(exchange("after").await, "hidden:0:after");
    drop(exchange);
    drop(write);
    drop(reader);
    let supervisor = tokio::time::timeout(Duration::from_secs(15), rebuild)
        .await
        .expect("the retired worker drains once the socket closes")
        .unwrap();
    supervisor.shutdown().await;
}
