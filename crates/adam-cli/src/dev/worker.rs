//! One running worker process: `<agent binary> serve --dev --port <p>` (or the fake worker
//! fixture in tests), plus its health probe, its `.adam/logs` sink, and graceful `SIGTERM` drain.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

/// One worker generation the supervisor spawned.
pub struct Worker {
    pub generation: u64,
    pub addr: SocketAddr,
    app_root: PathBuf,
    child: Child,
    log_task: Option<tokio::task::JoinHandle<()>>,
}

/// Where a worker's own stdout/stderr are appended (`.adam/logs/worker-<generation>.log`), and
/// where the supervisor's own transaction log lives (`.adam/logs/dev.log`) — decision 3's
/// "logs sink to `.adam/logs`".
pub fn worker_log_path(app_root: &Path, generation: u64) -> PathBuf {
    app_root
        .join(".adam/logs")
        .join(format!("worker-{generation}.log"))
}

pub fn supervisor_log_path(app_root: &Path) -> PathBuf {
    app_root.join(".adam/logs/dev.log")
}

/// Appends one timestamped line to a `.adam/logs` file, creating parent directories as needed.
/// Best-effort: a logging failure never fails the command it is recording.
pub fn append_log_line(path: &Path, line: &str) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    use std::io::Write;
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(file, "[{}] {line}", chrono::Utc::now().to_rfc3339());
    }
}

/// Picks an ephemeral local port by binding and immediately releasing it. Good enough for a
/// dev supervisor (the window between release and the worker's own bind is a well-known, widely
/// accepted TOCTOU in local dev tooling).
pub fn ephemeral_port() -> std::io::Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

impl Worker {
    /// Spawns `executable` as generation `generation`, listening on `addr`, with `extra_env`
    /// applied on top of `ADAM_GENERATION`/`ADAM_APP_ROOT`/`ADAM_BIND`. stdout/stderr are piped
    /// into `.adam/logs/worker-<generation>.log`.
    pub fn spawn(
        executable: &Path,
        app_root: &Path,
        generation: u64,
        addr: SocketAddr,
        args: &[String],
        extra_env: &[(String, String)],
    ) -> anyhow::Result<Self> {
        let log_path = worker_log_path(app_root, generation);
        if let Some(parent) = log_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut command = Command::new(executable);
        command
            .args(args)
            .env("ADAM_GENERATION", generation.to_string())
            .env("ADAM_APP_ROOT", app_root)
            .env("ADAM_BIND", addr.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let mut child = command.spawn().map_err(|error| {
            anyhow::anyhow!("failed to spawn {}: {error}", executable.display())
        })?;

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let log_task = Some(tokio::spawn(pipe_logs(log_path, stdout, stderr)));

        Ok(Self {
            generation,
            addr,
            app_root: app_root.to_path_buf(),
            child,
            log_task,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Polls `GET /eve/v1/health` on this worker until it answers 2xx or `timeout` elapses.
    pub async fn wait_healthy(&mut self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                append_log_line(
                    &worker_log_path(&self.app_root, self.generation),
                    &format!("worker exited before becoming healthy: {status}"),
                );
                return false;
            }
            if probe_health(self.addr).await {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Sends `SIGTERM` (or, on non-Unix, kills directly) and waits up to `timeout` for a clean
    /// exit before force-killing. Draining is what lets an in-flight request finish naturally:
    /// the proxy has already stopped sending this worker *new* requests by the time this runs.
    pub async fn drain(mut self, timeout: Duration) {
        #[cfg(unix)]
        {
            if let Some(pid) = self.child.id() {
                unsafe {
                    send_sigterm(pid as i32);
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = self.child.start_kill();
        }
        let waited = tokio::time::timeout(timeout, self.child.wait()).await;
        if waited.is_err() {
            let _ = self.child.start_kill();
            let _ = self.child.wait().await;
        }
        if let Some(task) = self.log_task.take() {
            let _ = task.await;
        }
    }
}

async fn pipe_logs(
    log_path: PathBuf,
    stdout: Option<tokio::process::ChildStdout>,
    stderr: Option<tokio::process::ChildStderr>,
) {
    let mut tasks = Vec::new();
    if let Some(stdout) = stdout {
        let path = log_path.clone();
        tasks.push(tokio::spawn(pipe_stream(path, stdout, "out")));
    }
    if let Some(stderr) = stderr {
        let path = log_path.clone();
        tasks.push(tokio::spawn(pipe_stream(path, stderr, "err")));
    }
    for task in tasks {
        let _ = task.await;
    }
}

async fn pipe_stream<R: tokio::io::AsyncRead + Unpin>(log_path: PathBuf, reader: R, tag: &str) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        append_log_line(&log_path, &format!("[{tag}] {line}"));
    }
}

/// `GET /eve/v1/health`, using [`adam_protocol::routes::EVE_HEALTH_ROUTE_PATH`]. A bare TCP probe
/// would pass long before the HTTP server inside the worker is actually accepting requests.
async fn probe_health(addr: SocketAddr) -> bool {
    let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else {
        return false;
    };
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n",
        adam_protocol::routes::EVE_HEALTH_ROUTE_PATH
    );
    if stream.write_all(request.as_bytes()).await.is_err() {
        return false;
    }
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    if reader.read_line(&mut status_line).await.is_err() {
        return false;
    }
    status_line.contains(" 200")
}

#[cfg(unix)]
unsafe extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

/// Sends `SIGTERM` (15) to `pid` via the platform's `kill(2)`. `tokio::process::Child` only ever
/// offers `start_kill` (`SIGKILL`), which is too abrupt for a graceful drain.
#[cfg(unix)]
unsafe fn send_sigterm(pid: i32) {
    const SIGTERM: i32 = 15;
    unsafe {
        kill(pid, SIGTERM);
    }
}
