//! The guest agent's request handling, shared verbatim between the real `guest/` binary (which
//! calls [`serve_connection`] per accepted vsock connection) and this crate's in-process fake
//! (which calls it per `tokio::io::duplex` pair) — the same code path is what both the shipped
//! agent and the tests run, so a protocol test here is also a guest-agent behavior test.

use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use adam_definitions::BoxError;
use base64::Engine;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

use super::protocol::{GuestFrame, GuestRequest, read_frame, write_frame};

/// Handles exactly one call on `transport` (one [`GuestRequest`] and its response frame(s)), then
/// returns. `root` is the guest-side directory logical paths resolve under (`/workspace` in a
/// real VM; a temp directory standing in for it in tests).
pub async fn serve_connection<T>(transport: T, root: PathBuf) -> Result<(), BoxError>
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

/// Resolves a logical sandbox path (`/workspace/foo`, `foo`, or an absolute path outside
/// `/workspace`) to a real path under `root`, rejecting `..` escapes the same way
/// `adam-sandbox-process`'s `Jail::relativize` does — the guest agent is the last line of defense
/// against a hostile path even though the VM boundary is the primary isolation mechanism.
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
    env: std::collections::BTreeMap<String, String>,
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

    // Forwards whatever raw bytes follow the `Run` request line (buffered remainder plus further
    // reads off the connection) into the child's stdin until the caller closes its write half.
    // The caller is free to keep that write half open past the process's own exit (interactive
    // `write_stdin`/`close_stdin` calls, see `guest_agent::client::GuestProcess`), so this task's
    // completion must never gate reporting the exit code below — it is aborted once `wait`
    // resolves instead of awaited, or a caller that never closes stdin would hang `Exit` forever.
    let stdin_task = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut reader, &mut stdin).await;
        drop(stdin);
    });

    let (tx, mut rx) = mpsc::unbounded_channel::<GuestFrame>();
    let stdout_tx = tx.clone();
    let stdout_task = tokio::spawn(async move {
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

    // Serializes frame writes so stdout/stderr chunks from the two reader tasks above never
    // interleave mid-frame on the wire.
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
    // Not awaited: see stdin_task's doc comment above. Aborting here (rather than leaving it to
    // finish whenever the connection itself eventually closes) frees the reader/child-stdin pair
    // promptly instead of leaking a parked task for the rest of the connection's lifetime.
    stdin_task.abort();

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

#[cfg(unix)]
fn exit_code(status: &std::process::ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status
        .code()
        .unwrap_or_else(|| status.signal().unwrap_or(-1))
}

#[cfg(not(unix))]
fn exit_code(status: &std::process::ExitStatus) -> i32 {
    status.code().unwrap_or(-1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_and_rejects_paths_like_the_process_jail() {
        let root = PathBuf::from("/root");
        assert_eq!(
            resolve_guest_path(&root, "/workspace/a/b.txt").unwrap(),
            PathBuf::from("/root/a/b.txt")
        );
        assert_eq!(
            resolve_guest_path(&root, "bare.txt").unwrap(),
            PathBuf::from("/root/bare.txt")
        );
        assert!(resolve_guest_path(&root, "/workspace/../../etc/passwd").is_err());
    }
}
