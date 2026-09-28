//! A minimal stand-in for `<agent binary> serve --dev`, used only by `adam-cli`'s own dev
//! supervisor integration tests (`tests/dev_supervisor.rs`).
//!
//! It is a hand-rolled HTTP/1.1 server (no hyper/axum) so the test binary itself builds in well
//! under a second, which matters because the dev-supervisor tests spawn several generations of
//! it per test. It understands these fixed routes:
//!
//! - `GET /eve/v1/health` -> `200 ok` (what the coordinator's readiness probe polls).
//! - `GET /whoami` -> `200 <ADAM_GENERATION>` (lets a test tell which generation answered).
//! - `GET /slow` -> a chunked response that emits a few chunks with a delay between each,
//!   standing in for an in-flight NDJSON session stream that must keep draining from the *old*
//!   worker across a swap.
//! - `GET /stream` -> a chunked response that never ends on its own.
//! - `GET /crash` -> `200 crashing`, then the process exits with status 7.
//! - `GET /socket` (an upgrade) -> `101`, then echoes each line as `hidden:<generation>:<line>`.
//! - `GET /local-dev-capability` -> eve's `getLocalDevCapability()`: with no `EVE_DEV_CONTROL_URL`
//!   in its own environment, `200 {"available":false}`; otherwise it suspends the dev host's
//!   watcher lease over real HTTP (`EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH`), writes
//!   `local-dev-capability.marker` under `ADAM_APP_ROOT`, resumes the lease, then answers
//!   `200 {"appRoot":...,"available":true,"interactiveClient":<bool>}` (the last field carrying
//!   the caller's `x-eve-dev-interactive-client` header).
//!
//! On `SIGTERM` it stops accepting new connections but lets in-flight ones finish (an
//! `active` counter gates the actual `exit`), mirroring the graceful drain
//! `adam_host::drain::shutdown_signal` gives a real worker.

// A test fixture process, not a workflow body: the workspace's `clippy.toml` `disallowed-methods`
// list (decision 14) targets `mod workflow_bodies`, but this is its own `[[bin]]` crate root, so
// the allow needs repeating here (see `crates/adam-cli/src/lib.rs`'s copy for the CLI binary
// itself).
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use adam_protocol::dev_client_address::LOCAL_DEV_CONTROL_URL_ENV;
use adam_protocol::routes::{
    EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
};

#[tokio::main]
async fn main() {
    // `ADAM_BIND` is what a real `adam dev` supervisor hands its worker; the supervisor tests set
    // `FAKE_WORKER_BIND` instead.
    let bind: SocketAddr = std::env::var("FAKE_WORKER_BIND")
        .or_else(|_| std::env::var("ADAM_BIND"))
        .unwrap_or_else(|_| "127.0.0.1:0".to_string())
        .parse()
        .expect("FAKE_WORKER_BIND must be host:port");
    let listener = TcpListener::bind(bind).await.expect("bind");
    let local_addr = listener.local_addr().expect("local_addr");
    // The harness reads this line to learn the ephemeral port it was actually given.
    println!("LISTENING {local_addr}");
    use std::io::Write;
    std::io::stdout().flush().ok();

    let draining = Arc::new(AtomicBool::new(false));
    let active = Arc::new(AtomicUsize::new(0));

    #[cfg(unix)]
    {
        let draining = draining.clone();
        tokio::spawn(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("install SIGTERM handler");
            term.recv().await;
            draining.store(true, Ordering::SeqCst);
        });
    }

    loop {
        if draining.load(Ordering::SeqCst) && active.load(Ordering::SeqCst) == 0 {
            std::process::exit(0);
        }
        let accept = tokio::time::timeout(Duration::from_millis(50), listener.accept()).await;
        let Ok(Ok((stream, _))) = accept else {
            continue;
        };
        if draining.load(Ordering::SeqCst) {
            // Stop admitting new work once told to drain; already-open connections (tracked by
            // `active`) still run to completion below.
            drop(stream);
            continue;
        }
        let active = active.clone();
        active.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let _ = serve_one(stream).await;
            active.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

async fn serve_one(stream: TcpStream) -> std::io::Result<()> {
    let generation = std::env::var("ADAM_GENERATION").unwrap_or_default();
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(());
    }
    // Drain the rest of the request headers (ignored — no bodies in these fixed routes — except
    // the interactive-client hint `/local-dev-capability` echoes back).
    let mut interactive_client = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 || line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.trim_end().split_once(':')
            && name
                .trim()
                .eq_ignore_ascii_case("x-eve-dev-interactive-client")
        {
            interactive_client = value.trim() == "1";
        }
    }
    let path = request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .to_string();

    match path.as_str() {
        "/eve/v1/health" => {
            write_response(&mut write_half, 200, "ok").await?;
        }
        "/whoami" => {
            write_response(&mut write_half, 200, &generation).await?;
        }
        "/slow" => {
            write_half
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                )
                .await?;
            for i in 0..5u32 {
                let chunk = format!("chunk-{i}\n");
                let framed = format!("{:x}\r\n{chunk}\r\n", chunk.len());
                write_half.write_all(framed.as_bytes()).await?;
                write_half.flush().await?;
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            write_half.write_all(b"0\r\n\r\n").await?;
        }
        "/stream" => {
            // An open-ended stream (eve's `/drain/slow-stream`): a chunk every 50ms until the
            // client walks away or the process is killed.
            write_half
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                )
                .await?;
            loop {
                write_half.write_all(b"6\r\nchunk\n\r\n").await?;
                write_half.flush().await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        "/socket" => {
            // A stand-in WebSocket route: completes an upgrade handshake, then echoes each line
            // tagged with the generation that holds the connection.
            write_half
                .write_all(
                    b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: fake-accept\r\n\r\n",
                )
                .await?;
            write_half.flush().await?;
            let mut line = String::new();
            while reader.read_line(&mut line).await? > 0 {
                let reply = format!("hidden:{generation}:{}\n", line.trim_end());
                write_half.write_all(reply.as_bytes()).await?;
                write_half.flush().await?;
                line.clear();
            }
        }
        "/local-dev-capability" => {
            respond_local_dev_capability(&mut write_half, interactive_client).await?;
        }
        "/crash" => {
            // eve's `/drain/crash`: answer, then die unexpectedly.
            write_response(&mut write_half, 200, "crashing").await?;
            write_half.flush().await?;
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                std::process::exit(7);
            });
        }
        _ => {
            write_response(&mut write_half, 404, "not found").await?;
        }
    }
    write_half.flush().await?;
    Ok(())
}

async fn write_response(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    status: u16,
    body: &str,
) -> std::io::Result<()> {
    let reason = if status == 200 { "OK" } else { "Not Found" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    write_half.write_all(response.as_bytes()).await
}

/// `getLocalDevCapability()`'s route body (`runtime/local-dev-capability.ts`): scoped to whatever
/// `EVE_DEV_CONTROL_URL` this generation was launched with, exactly like a real agent worker
/// resolves the capability from its own process environment.
async fn respond_local_dev_capability(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    interactive_client: bool,
) -> std::io::Result<()> {
    let Some(control_addr) = std::env::var(LOCAL_DEV_CONTROL_URL_ENV)
        .ok()
        .filter(|url| !url.is_empty())
        .and_then(|url| {
            url.strip_prefix("http://")
                .and_then(|host| host.parse().ok())
        })
    else {
        return write_json_response(write_half, 200, &serde_json::json!({ "available": false }))
            .await;
    };
    let app_root = std::env::var("ADAM_APP_ROOT").unwrap_or_default();
    let lease = uuid::Uuid::new_v4().to_string();

    post_control(
        control_addr,
        &format!("{EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH}?lease={lease}"),
    )
    .await?;
    tokio::fs::write(
        std::path::Path::new(&app_root).join("local-dev-capability.marker"),
        "updated\n",
    )
    .await?;
    post_control(
        control_addr,
        &format!("{EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH}?lease={lease}"),
    )
    .await?;

    write_json_response(
        write_half,
        200,
        &serde_json::json!({
            "appRoot": app_root,
            "available": true,
            "interactiveClient": interactive_client,
        }),
    )
    .await
}

/// A bodyless `POST` to the dev host's control plane, over its own connection (matching this
/// fixture's hand-rolled HTTP/1.1 style — no reqwest client here).
async fn post_control(addr: SocketAddr, path_and_query: &str) -> std::io::Result<()> {
    let mut stream = TcpStream::connect(addr).await?;
    stream
        .write_all(
            format!(
                "POST {path_and_query} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    Ok(())
}

async fn write_json_response(
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    status: u16,
    body: &serde_json::Value,
) -> std::io::Result<()> {
    write_response(write_half, status, &body.to_string()).await
}
