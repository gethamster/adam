//! `adam-guest-agent`: the process `sandbox/microvm/build-rootfs.sh` installs into the guest
//! rootfs image and starts at boot (see that script and the crate README for the systemd/init
//! wiring). It listens for connections and serves one request per connection, exactly the
//! protocol `adam_sandbox_microvm::guest_agent::{protocol, server}` implement on the host side —
//! this file is a hand-kept, dependency-free copy of that wire format rather than a path
//! dependency on the workspace crate, so this binary (built for the guest's own Linux target, and
//! wanting to stay a small static binary) never pulls in the host crate's `hyper`/Firecracker-
//! client dependency tree. Keep the two in sync by hand when the protocol changes; the shapes are
//! deliberately kept tiny (one enum each way) to make that easy.
//!
//! # Transport
//!
//! - Real deployment: `AF_VSOCK`, via `tokio-vsock` (Linux only — the only OS a Firecracker guest
//!   ever runs). Port from `ADAM_GUEST_AGENT_VSOCK_PORT` (default 52, matching
//!   `MicrovmConfig::guest_agent_port`'s default).
//! - Local development/testing on a non-Linux workstation, or a Linux box without `/dev/vsock`
//!   available: a Unix domain socket at `ADAM_GUEST_AGENT_UNIX_SOCKET`, serving the identical
//!   protocol. Neither `adam-sandbox-microvm`'s own tests nor its gates depend on this binary
//!   building or running — they test the same protocol against an in-process fake — but this
//!   fallback lets a developer smoke-test the real binary without a VM.
//!
//! Root directory for `read_file`/`write_file`/`remove_path`/`run`'s `cwd` is
//! `ADAM_GUEST_AGENT_ROOT` (default `/workspace`).

// This binary only ever runs inside a Firecracker guest as PID-1-adjacent boot process, never as
// part of a durable `adam-workflow` body; it reads real env vars, spawns real subprocesses, and
// uses a real wall-clock timeout for a command's execution deadline, so `clippy.toml`'s
// `disallowed-methods` policy (aimed at workflow bodies, see the repo-root `clippy.toml`) does not
// apply here, mirroring the crate-level allow `adam-sandbox-microvm`'s own host-side code uses
// (see `../src/lib.rs`).
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum GuestRequest {
    Run {
        cmd: String,
        args: Vec<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    ReadFile {
        path: String,
    },
    WriteFile {
        path: String,
        data: String,
    },
    RemovePath {
        path: String,
        #[serde(default)]
        recursive: bool,
        #[serde(default)]
        force: bool,
    },
    Ping,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum GuestFrame {
    Stdout { data: String },
    Stderr { data: String },
    Exit { code: i32 },
    FileData { data: Option<String> },
    Ok,
    Error { message: String },
    Pong,
}

// Only read on Linux (`run_vsock`'s real implementation); the non-Linux fallback below never
// touches it, which would otherwise warn `dead_code` on this repo's macOS dev machine.
#[allow(dead_code)]
const DEFAULT_VSOCK_PORT: u32 = 52;
const DEFAULT_ROOT: &str = "/workspace";

#[tokio::main]
async fn main() {
    let root = PathBuf::from(
        std::env::var("ADAM_GUEST_AGENT_ROOT").unwrap_or_else(|_| DEFAULT_ROOT.to_string()),
    );
    if let Err(error) = tokio::fs::create_dir_all(&root).await {
        eprintln!(
            "adam-guest-agent: could not create root {}: {error}",
            root.display()
        );
    }

    if let Ok(socket_path) = std::env::var("ADAM_GUEST_AGENT_UNIX_SOCKET") {
        run_unix(&socket_path, root).await;
        return;
    }

    run_vsock(root).await;
}

#[cfg(target_os = "linux")]
async fn run_vsock(root: PathBuf) {
    use tokio_vsock::{VMADDR_CID_ANY, VsockAddr, VsockListener};

    let port: u32 = std::env::var("ADAM_GUEST_AGENT_VSOCK_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_VSOCK_PORT);
    let listener = match VsockListener::bind(VsockAddr::new(VMADDR_CID_ANY, port)) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("adam-guest-agent: failed to bind vsock port {port}: {error}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "adam-guest-agent: listening on vsock port {port}, root {}",
        root.display()
    );
    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                let root = root.clone();
                tokio::spawn(async move {
                    if let Err(error) = serve_connection(stream, root).await {
                        eprintln!("adam-guest-agent: connection ended with an error: {error}");
                    }
                });
            }
            Err(error) => eprintln!("adam-guest-agent: accept failed: {error}"),
        }
    }
}

#[cfg(not(target_os = "linux"))]
async fn run_vsock(_root: PathBuf) {
    eprintln!(
        "adam-guest-agent: real AF_VSOCK is only available on Linux; set \
         ADAM_GUEST_AGENT_UNIX_SOCKET for local testing on this host instead."
    );
    std::process::exit(1);
}

async fn run_unix(socket_path: &str, root: PathBuf) {
    let _ = tokio::fs::remove_file(socket_path).await;
    let listener = match tokio::net::UnixListener::bind(socket_path) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("adam-guest-agent: failed to bind unix socket {socket_path}: {error}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "adam-guest-agent: listening on unix socket {socket_path}, root {}",
        root.display()
    );
    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                let root = root.clone();
                tokio::spawn(async move {
                    if let Err(error) = serve_connection(stream, root).await {
                        eprintln!("adam-guest-agent: connection ended with an error: {error}");
                    }
                });
            }
            Err(error) => eprintln!("adam-guest-agent: accept failed: {error}"),
        }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

async fn serve_connection<T>(transport: T, root: PathBuf) -> Result<(), BoxError>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read_half, write_half) = tokio::io::split(transport);
    let mut reader = BufReader::new(read_half);
    let mut writer = write_half;

    let Some(request) = read_frame::<_, GuestRequest>(&mut reader).await? else {
        return Ok(());
    };

    match request {
        GuestRequest::Ping => write_frame(&mut writer, &GuestFrame::Pong).await,
        GuestRequest::ReadFile { path } => handle_read_file(&mut writer, &root, &path).await,
        GuestRequest::WriteFile { path, data } => {
            handle_write_file(&mut writer, &root, &path, &data).await
        }
        GuestRequest::RemovePath {
            path,
            recursive,
            force,
        } => handle_remove_path(&mut writer, &root, &path, recursive, force).await,
        GuestRequest::Run {
            cmd,
            args,
            cwd,
            env,
            timeout_ms,
        } => handle_run(reader, &mut writer, &root, cmd, args, cwd, env, timeout_ms).await,
    }
}

fn resolve_guest_path(root: &Path, logical: &str) -> Result<PathBuf, BoxError> {
    let stripped = logical
        .strip_prefix("/workspace/")
        .or_else(|| logical.strip_prefix("/workspace"))
        .or_else(|| logical.strip_prefix('/'))
        .unwrap_or(logical);
    let mut relative = PathBuf::new();
    for component in Path::new(stripped).components() {
        match component {
            Component::Normal(part) => relative.push(part),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
            Component::ParentDir => {
                return Err(format!("guest path escapes the workspace: \"{logical}\"").into());
            }
        }
    }
    Ok(root.join(relative))
}

async fn handle_read_file<W: AsyncWrite + Unpin>(
    writer: &mut W,
    root: &Path,
    path: &str,
) -> Result<(), BoxError> {
    let resolved = match resolve_guest_path(root, path) {
        Ok(p) => p,
        Err(error) => {
            return write_frame(
                writer,
                &GuestFrame::Error {
                    message: error.to_string(),
                },
            )
            .await;
        }
    };
    match tokio::fs::read(&resolved).await {
        Ok(bytes) => {
            use base64::Engine;
            let data = base64::engine::general_purpose::STANDARD.encode(bytes);
            write_frame(writer, &GuestFrame::FileData { data: Some(data) }).await
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            write_frame(writer, &GuestFrame::FileData { data: None }).await
        }
        Err(error) => {
            write_frame(
                writer,
                &GuestFrame::Error {
                    message: error.to_string(),
                },
            )
            .await
        }
    }
}

async fn handle_write_file<W: AsyncWrite + Unpin>(
    writer: &mut W,
    root: &Path,
    path: &str,
    data: &str,
) -> Result<(), BoxError> {
    let result: Result<(), BoxError> = async {
        use base64::Engine;
        let resolved = resolve_guest_path(root, path)?;
        if let Some(parent) = resolved.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let bytes = base64::engine::general_purpose::STANDARD.decode(data)?;
        tokio::fs::write(&resolved, bytes).await?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => write_frame(writer, &GuestFrame::Ok).await,
        Err(error) => {
            write_frame(
                writer,
                &GuestFrame::Error {
                    message: error.to_string(),
                },
            )
            .await
        }
    }
}

async fn handle_remove_path<W: AsyncWrite + Unpin>(
    writer: &mut W,
    root: &Path,
    path: &str,
    recursive: bool,
    force: bool,
) -> Result<(), BoxError> {
    let result: Result<(), BoxError> = async {
        let resolved = resolve_guest_path(root, path)?;
        let removal = if recursive {
            tokio::fs::remove_dir_all(&resolved).await
        } else {
            tokio::fs::remove_file(&resolved).await
        };
        match removal {
            Ok(()) => Ok(()),
            Err(error) if force && error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
    .await;
    match result {
        Ok(()) => write_frame(writer, &GuestFrame::Ok).await,
        Err(error) => {
            write_frame(
                writer,
                &GuestFrame::Error {
                    message: error.to_string(),
                },
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_run<R, W>(
    mut reader: BufReader<R>,
    writer: &mut W,
    root: &Path,
    cmd: String,
    args: Vec<String>,
    cwd: Option<String>,
    env: BTreeMap<String, String>,
    timeout_ms: Option<u64>,
) -> Result<(), BoxError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    let resolved_cwd = match cwd {
        Some(cwd) => match resolve_guest_path(root, &cwd) {
            Ok(p) => p,
            Err(error) => {
                return write_frame(
                    writer,
                    &GuestFrame::Error {
                        message: error.to_string(),
                    },
                )
                .await;
            }
        },
        None => root.to_path_buf(),
    };

    let mut command = Command::new(&cmd);
    command
        .args(&args)
        .current_dir(&resolved_cwd)
        .envs(&env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return write_frame(
                writer,
                &GuestFrame::Error {
                    message: format!("spawning \"{cmd}\": {error}"),
                },
            )
            .await;
        }
    };

    let mut stdin = child.stdin.take().expect("stdin piped");
    let mut stdout = child.stdout.take().expect("stdout piped");
    let mut stderr = child.stderr.take().expect("stderr piped");

    let stdin_task = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut reader, &mut stdin).await;
        drop(stdin);
    });

    let (tx, mut rx) = mpsc::unbounded_channel::<GuestFrame>();
    let stdout_tx = tx.clone();
    let stdout_task = tokio::spawn(async move {
        use base64::Engine;
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 8192];
        loop {
            match stdout.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let data = base64::engine::general_purpose::STANDARD.encode(&buf[..n]);
                    if stdout_tx.send(GuestFrame::Stdout { data }).is_err() {
                        break;
                    }
                }
            }
        }
    });
    let stderr_tx = tx.clone();
    let stderr_task = tokio::spawn(async move {
        use base64::Engine;
        use tokio::io::AsyncReadExt;
        let mut buf = [0u8; 8192];
        loop {
            match stderr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let data = base64::engine::general_purpose::STANDARD.encode(&buf[..n]);
                    if stderr_tx.send(GuestFrame::Stderr { data }).is_err() {
                        break;
                    }
                }
            }
        }
    });
    drop(tx);

    let writer_task = async {
        while let Some(frame) = rx.recv().await {
            write_frame(writer, &frame).await?;
        }
        Ok::<(), BoxError>(())
    };

    let wait = async {
        match timeout_ms {
            Some(ms) => tokio::time::timeout(Duration::from_millis(ms), child.wait())
                .await
                .map_err(|_| -> BoxError { "command timed out".into() })?
                .map_err(BoxError::from),
            None => child.wait().await.map_err(BoxError::from),
        }
    };

    let (writer_result, wait_result, _, _) =
        tokio::join!(writer_task, wait, stdout_task, stderr_task);
    writer_result?;
    let _ = stdin_task.await;

    match wait_result {
        Ok(status) => {
            write_frame(
                writer,
                &GuestFrame::Exit {
                    code: exit_code(&status),
                },
            )
            .await
        }
        Err(error) => {
            let _ = child.kill().await;
            write_frame(
                writer,
                &GuestFrame::Error {
                    message: error.to_string(),
                },
            )
            .await
        }
    }
}

fn exit_code(status: &std::process::ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status
        .code()
        .unwrap_or_else(|| status.signal().unwrap_or(-1))
}

async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<(), BoxError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_frame<R, T>(reader: &mut BufReader<R>) -> Result<Option<T>, BoxError>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;
    if bytes_read == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\n', '\r']);
    Ok(Some(serde_json::from_str(trimmed)?))
}
