//! One running worker process: `<agent binary> serve --dev --port <p>` (or the fake worker
//! fixture in tests), plus its health probe, its `.adam/logs` sink, and graceful `SIGTERM` drain.
//!
//! On Unix every worker leads its own process group, so a drain or teardown reaches whatever the
//! worker itself spawned (sandbox helpers, stdio MCP servers), and on Linux it also carries
//! `PR_SET_PDEATHSIG` so a supervisor killed with `SIGKILL` still takes it down (the same
//! arrangement as `adam-evals`' `spawn.rs`). Because the group is not the terminal's foreground
//! group, a terminal `Ctrl-C` no longer reaches the worker directly: the supervisor handles
//! `SIGINT`/`SIGTERM`/`SIGHUP` and drains it ([`super::run`]).
//!
//! `.adam/logs` and [`append_log_line`] are also the closest adam counterpart to eve's
//! `cli/dev/diagnostic-sink.ts`: eve mints one exclusively-created, uniquely-named JSONL file per
//! `eve dev` process (`dev-<timestamp>-<pid>.log`), restricted `0700`/`0600` on POSIX. adam has a
//! single shared, append-mode, per-project log by design instead (this crate's own dev
//! diagnostics module documents that decision), so eve's per-process filename and its
//! `O_EXCL`-based collision detection (its test "uses exclusive creation for deterministic name
//! collisions") have no adam equivalent — adapted. The append-order guarantee and the
//! owner-only permissions **are** portable and ported as-is (eve's "creates a private per-process
//! log and preserves append order" and "restricts the log directory and file to the owner").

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
    /// The leader pid (= process-group id), kept after the child is reaped so a drain can still
    /// sweep stragglers left in the group; `None` once the group has been swept.
    #[cfg(unix)]
    pid_at_spawn: Option<u32>,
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

/// Creates `.adam/logs` (eve's `diagnostic-sink.ts` "restricts the log directory ... to the
/// owner"), restricted to the owner on Unix. `.adam/logs` can carry tool errors and other
/// sensitive output, so it is created private rather than at the process umask's default. A
/// no-op past the first call for a given directory.
pub(crate) fn ensure_private_logs_dir(parent: &Path) -> std::io::Result<()> {
    if parent.exists() {
        return Ok(());
    }
    std::fs::create_dir_all(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Appends one timestamped line to a `.adam/logs` file, creating parent directories as needed.
/// Best-effort: a logging failure never fails the command it is recording.
///
/// The file is created `0o600` on Unix (eve's diagnostic sink restricts its log file to the
/// owner the same way); the mode only takes effect when this call actually creates the file.
pub fn append_log_line(path: &Path, line: &str) {
    if let Some(parent) = path.parent() {
        let _ = ensure_private_logs_dir(parent);
    }
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    if let Ok(mut file) = options.open(path) {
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
        Self::spawn_with_tap(
            executable,
            app_root,
            generation,
            addr,
            args,
            extra_env,
            &crate::dev::output::OutputTap::default(),
        )
    }

    /// [`Worker::spawn`], also forwarding the worker's output lines into `tap` (the TUI's
    /// captured output, once `adam dev` attaches one).
    pub fn spawn_with_tap(
        executable: &Path,
        app_root: &Path,
        generation: u64,
        addr: SocketAddr,
        args: &[String],
        extra_env: &[(String, String)],
        tap: &crate::dev::output::OutputTap,
    ) -> anyhow::Result<Self> {
        let log_path = worker_log_path(app_root, generation);
        if let Some(parent) = log_path.parent() {
            ensure_private_logs_dir(parent)?;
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
        #[cfg(unix)]
        {
            // Leader of a new group whose id is the child's pid.
            command.process_group(0);
        }
        #[cfg(target_os = "linux")]
        {
            let parent = std::process::id() as libc::pid_t;
            // SAFETY: the closure runs in the forked child before exec and only calls
            // async-signal-safe functions (`prctl`, `getppid`) and builds an `io::Error` from an
            // errno, which does not allocate.
            unsafe {
                command.pre_exec(move || {
                    // The death signal fires when the *thread* that forked the child exits; tokio
                    // forks from a runtime worker thread that lives as long as the runtime, so in
                    // practice this tracks the supervisor process.
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    // The supervisor may already have died between fork and prctl.
                    if libc::getppid() != parent {
                        return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                    }
                    Ok(())
                });
            }
        }
        let mut child = command.spawn().map_err(|error| {
            anyhow::anyhow!("failed to spawn {}: {error}", executable.display())
        })?;

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let log_task = Some(tokio::spawn(pipe_logs(
            log_path,
            stdout,
            stderr,
            tap.clone(),
        )));

        Ok(Self {
            generation,
            addr,
            app_root: app_root.to_path_buf(),
            #[cfg(unix)]
            pid_at_spawn: child.id(),
            child,
            log_task,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// The worker's exit status once it has exited on its own (a crash), `None` while it runs.
    pub fn exit_status(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().ok().flatten()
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

    /// Sends `SIGTERM` to the worker's process group (or, on non-Unix, kills directly) and waits
    /// up to `timeout` for a clean exit before force-killing the group. Draining is what lets an
    /// in-flight request finish naturally: the proxy has already stopped sending this worker
    /// *new* requests by the time this runs.
    pub async fn drain(mut self, timeout: Duration) {
        #[cfg(unix)]
        signal_group(self.pid_at_spawn, libc::SIGTERM);
        #[cfg(not(unix))]
        {
            let _ = self.child.start_kill();
        }
        let waited = tokio::time::timeout(timeout, self.child.wait()).await;
        if waited.is_err() {
            let _ = self.child.start_kill();
            let _ = self.child.wait().await;
        }
        // Anything the worker left behind in its group goes with it.
        #[cfg(unix)]
        signal_group(self.pid_at_spawn.take(), libc::SIGKILL);
        if let Some(task) = self.log_task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for Worker {
    /// A worker dropped without [`Worker::drain`] (an error path, a panic) still takes its whole
    /// process group down; `kill_on_drop` alone would reach only the leader.
    fn drop(&mut self) {
        #[cfg(unix)]
        signal_group(self.pid_at_spawn.take(), libc::SIGKILL);
    }
}

/// Signals the process group led by `pid` (a worker spawned with `process_group(0)`).
#[cfg(unix)]
fn signal_group(pid: Option<u32>, signal: libc::c_int) {
    let Some(group) = pid.and_then(|pid| libc::pid_t::try_from(pid).ok()) else {
        return;
    };
    if group > 0 {
        // SAFETY: `kill` with a negative pid signals that process group; no memory is shared.
        unsafe {
            libc::kill(-group, signal);
        }
    }
}

async fn pipe_logs(
    log_path: PathBuf,
    stdout: Option<tokio::process::ChildStdout>,
    stderr: Option<tokio::process::ChildStderr>,
    tap: crate::dev::output::OutputTap,
) {
    use adam_tui::terminal_renderer::CapturedOutputSource;
    let mut tasks = Vec::new();
    if let Some(stdout) = stdout {
        let path = log_path.clone();
        let tap = tap.clone();
        tasks.push(tokio::spawn(pipe_stream(
            path,
            stdout,
            "out",
            tap,
            CapturedOutputSource::Stdout,
        )));
    }
    if let Some(stderr) = stderr {
        let path = log_path.clone();
        tasks.push(tokio::spawn(pipe_stream(
            path,
            stderr,
            "err",
            tap,
            CapturedOutputSource::Stderr,
        )));
    }
    for task in tasks {
        let _ = task.await;
    }
}

/// Appends each line to the worker's log and, while the TUI is attached, forwards it as the
/// agent process's own output (eve's captured `process.stdout`/`process.stderr`).
async fn pipe_stream<R: tokio::io::AsyncRead + Unpin>(
    log_path: PathBuf,
    reader: R,
    tag: &str,
    tap: crate::dev::output::OutputTap,
    source: adam_tui::terminal_renderer::CapturedOutputSource,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        append_log_line(&log_path, &format!("[{tag}] {line}"));
        tap.line(source, &line);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Ports the append-order half of eve's "creates a private per-process log and preserves
    /// append order"; the per-process-unique-filename half is adapted (see the module doc).
    #[test]
    fn append_log_line_preserves_append_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".adam/logs/dev.log");
        append_log_line(&path, "first\nwith a stack line");
        append_log_line(&path, "second");
        let content = std::fs::read_to_string(&path).expect("log");
        let first_at = content.find("first").expect("first present");
        let second_at = content.find("second").expect("second present");
        assert!(first_at < second_at);
    }

    /// eve: "restricts the log directory and file to the owner". POSIX only, mirroring eve's own
    /// `skipIf(process.platform === "win32")`: Windows reports `0o666` regardless of the mode
    /// passed to `mkdir`/`open` and relies on ACLs instead.
    #[cfg(unix)]
    #[test]
    fn restricts_the_log_directory_and_file_to_the_owner() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".adam/logs/dev.log");
        append_log_line(&path, "hello");

        let dir_mode = std::fs::metadata(dir.path().join(".adam/logs"))
            .expect("logs dir")
            .permissions()
            .mode();
        assert_eq!(dir_mode & 0o777, 0o700);

        let file_mode = std::fs::metadata(&path)
            .expect("log file")
            .permissions()
            .mode();
        assert_eq!(file_mode & 0o777, 0o600);
    }
}
