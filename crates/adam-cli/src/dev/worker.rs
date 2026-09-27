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
//!
//! `cli/dev/local-server-process.test.ts`'s six cases: three port below, named to match the eve
//! titles — "starts and hands cleanup to the child" (`tests::starts_and_hands_cleanup_to_the_child`),
//! "escalates when graceful cleanup misses the deadline"
//! (`tests::escalates_when_graceful_cleanup_misses_the_deadline`), "terminates surviving
//! descendants after the server child exits"
//! (`tests::terminates_surviving_descendants_after_the_server_child_exits`) — the same
//! `SIGTERM`-then-`SIGKILL` group escalation [`Worker::drain`] already implements. The remaining
//! three are eve-only:
//! - "finishes the close escalation inside the CLI forced-exit backstop" compares two Node
//!   constants (`DEV_SERVER_CLOSE_BUDGET_MS < FORCED_EXIT_BACKSTOP_MS`); [`crate::shutdown`]'s
//!   module doc already documents that adam has no call site combining a shutdown-signal listener
//!   with a live inherited-stdio subprocess, so there is no forced-exit backstop to compare
//!   against.
//! - "passes development extension selection to the child" forwards eve's `node_modules`-based
//!   dynamic extension discovery to the forked child at fork time; adam resolves extensions
//!   statically at Cargo-compile time (`adam_build::extension()`/codegen), so there is no runtime
//!   discovery step to forward.
//! - "can route child stdout to stderr for protocol-owning parents" redirects the dev-server
//!   child's live stdout to the parent's own stdout or stderr depending on which owns the
//!   terminal/protocol; [`crate::dev::output`] always pipes a worker's stdout/stderr into
//!   `.adam/logs` (and, once attached, the TUI's captured-output feed) and never echoes it to the
//!   parent's own live stdout/stderr, so there is no live stream to redirect.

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

/// The pool [`ephemeral_port`] hands out, `[PORT_POOL_START, PORT_POOL_END)`: below both Linux's
/// (`32768..=60999`) and macOS's (`49152..=65535`) default dynamic port range, so the kernel never
/// gives one of these ports to a concurrent `bind(:0)` or outbound `connect`, in this process or
/// any other.
const PORT_POOL_START: u16 = 20_000;
const PORT_POOL_END: u16 = 32_000;

/// Picks a free local port for a worker to bind.
///
/// The port is probed (bound and immediately released) and handed to a child process that binds
/// it itself, so something else could take it in between. A kernel-assigned `bind(:0)` port is
/// exactly what the next `bind(:0)` or outbound connection on the host may be given, which made
/// that window a real collision: concurrent supervisors (the dev-server scenario tests run
/// several at once) saw a worker exit on `EADDRINUSE` before it ever became healthy. Ports
/// therefore come from a fixed pool outside the kernel's dynamic range, walked by a process-wide
/// cursor from a random start: the kernel never assigns them, no two calls in one process return
/// the same port until the pool wraps, and separate processes start at unrelated offsets. Falls
/// back to a kernel-assigned port only when the whole pool is taken. Probes never overlap a
/// worker spawn (`port_probe_guard`), so no worker can inherit a probe socket and keep its port.
pub fn ephemeral_port() -> std::io::Result<u16> {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU32, Ordering};

    static CURSOR: OnceLock<AtomicU32> = OnceLock::new();
    let span = u32::from(PORT_POOL_END - PORT_POOL_START);
    let cursor = CURSOR.get_or_init(|| AtomicU32::new(random_seed() % span));
    for _ in 0..span {
        let offset = cursor.fetch_add(1, Ordering::Relaxed) % span;
        let Ok(offset) = u16::try_from(offset) else {
            continue;
        };
        let port = PORT_POOL_START + offset;
        let _no_worker_spawn_in_flight = port_probe_guard();
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    let _no_worker_spawn_in_flight = port_probe_guard();
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

/// Serializes [`ephemeral_port`]'s probe sockets against [`Worker::spawn_with_tap`]'s spawn.
///
/// Where the platform cannot create a socket close-on-exec atomically (macOS: std sets
/// `FD_CLOEXEC` in a second call after `socket()`), a worker spawned in that gap inherits the
/// probe socket; the probe's own bound port then stays bound for that worker's whole life, and
/// the worker handed that port fails its bind with `EADDRINUSE`. Concurrent supervisors in one
/// process (the dev-server scenario tests) hit exactly this.
fn port_probe_guard() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A per-process random starting offset for [`ephemeral_port`]'s cursor (std's `RandomState`
/// keys are seeded randomly per process).
fn random_seed() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    // Truncation is the point: any 32 bits of the hash are an equally random offset.
    hasher.finish() as u32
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
        let mut child = {
            let _no_port_probe_in_flight = port_probe_guard();
            command.spawn().map_err(|error| {
                anyhow::anyhow!("failed to spawn {}: {error}", executable.display())
            })?
        };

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

    #[cfg(unix)]
    fn pid_alive(pid: u32) -> bool {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        // SAFETY: signal 0 performs only the existence check; no signal is sent.
        unsafe { libc::kill(pid, 0) == 0 }
    }

    /// The ports handed to workers come from the pool the kernel never assigns, and successive
    /// calls in one process never repeat a port, so neither a concurrent `bind(:0)` nor a sibling
    /// supervisor can take a worker's port between the probe and the worker's own bind.
    #[test]
    fn ephemeral_ports_stay_outside_the_kernel_range_and_do_not_repeat() {
        let ports: Vec<u16> = (0..64).map(|_| ephemeral_port().expect("port")).collect();
        for port in &ports {
            assert!(
                (PORT_POOL_START..PORT_POOL_END).contains(port),
                "{port} is outside the worker port pool"
            );
        }
        let unique: std::collections::HashSet<_> = ports.iter().collect();
        assert_eq!(unique.len(), ports.len(), "{ports:?}");
    }

    fn test_addr() -> SocketAddr {
        "127.0.0.1:0".parse().expect("addr")
    }

    /// eve: "starts and hands cleanup to the child". A child with no `SIGTERM` trap dies as soon
    /// as `Worker::drain` signals its group, so drain returns well before its timeout without
    /// ever needing the unconditional `SIGKILL` sweep.
    #[cfg(unix)]
    #[tokio::test]
    async fn starts_and_hands_cleanup_to_the_child() {
        let dir = tempfile::tempdir().expect("tempdir");
        let worker = Worker::spawn(
            Path::new("/bin/sh"),
            dir.path(),
            0,
            test_addr(),
            &["-c".to_string(), "sleep 30".to_string()],
            &[],
        )
        .expect("spawn");
        let started = std::time::Instant::now();
        worker.drain(Duration::from_secs(5)).await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    /// eve: "escalates when graceful cleanup misses the deadline". A child that traps and ignores
    /// `SIGTERM` survives the graceful stage, so `Worker::drain` falls through to its
    /// unconditional group-wide `SIGKILL` once the timeout elapses.
    #[cfg(unix)]
    #[tokio::test]
    async fn escalates_when_graceful_cleanup_misses_the_deadline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let worker = Worker::spawn(
            Path::new("/bin/sh"),
            dir.path(),
            0,
            test_addr(),
            &["-c".to_string(), "trap '' TERM; sleep 30".to_string()],
            &[],
        )
        .expect("spawn");
        let pid = worker.pid().expect("pid");
        assert!(pid_alive(pid));
        worker.drain(Duration::from_millis(200)).await;
        assert!(!pid_alive(pid));
    }

    /// eve: "terminates surviving descendants after the server child exits". The direct child
    /// backgrounds a `SIGTERM`-ignoring grandchild in its own process group and exits on its own;
    /// `Worker::drain`'s final unconditional `SIGKILL` group sweep still reaps the grandchild even
    /// though the direct child was already gone before drain sent anything.
    #[cfg(unix)]
    #[tokio::test]
    async fn terminates_surviving_descendants_after_the_server_child_exits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pidfile = dir.path().join("grandchild.pid");
        let mut worker = Worker::spawn(
            Path::new("/bin/sh"),
            dir.path(),
            0,
            test_addr(),
            &[
                "-c".to_string(),
                "(trap '' TERM; sleep 30) & echo $! > \"$1\"".to_string(),
                "sh".to_string(),
                pidfile.to_string_lossy().into_owned(),
            ],
            &[],
        )
        .expect("spawn");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while worker.exit_status().is_none() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            worker.exit_status().is_some(),
            "direct child should have exited on its own"
        );

        let grandchild_pid: u32 = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(text) = std::fs::read_to_string(&pidfile)
                    && let Ok(pid) = text.trim().parse()
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("grandchild pid written");

        assert!(pid_alive(grandchild_pid));
        worker.drain(Duration::from_millis(200)).await;

        // The grandchild was reparented (its direct parent already exited), so it may briefly
        // linger as a zombie under whatever reaps orphans here before `kill(pid, 0)` reports it
        // gone; poll instead of asserting on the first check.
        let reaped_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while pid_alive(grandchild_pid) && tokio::time::Instant::now() < reaped_deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!pid_alive(grandchild_pid));
    }
}
