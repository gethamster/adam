//! Builds and starts an agent binary's `serve` on an ephemeral port, then tears it down.
//!
//! No eve counterpart: eve's runner boots its dev server in-process with
//! `createDevelopmentServer(appRoot, { host: "127.0.0.1", port: 0 })`. An adam agent is a
//! separate compiled binary, so the local target is a child process instead — built with cargo
//! when asked, started on a free port, health-waited through `adam-client`, and killed on drop.
//!
//! Because eve's server lives inside the runner's process, it can never outlive the runner. A
//! child process can, so the spawner restores that guarantee on unix: the server starts as the
//! leader of its own process group (so the whole server tree is torn down together, and a
//! terminal's Ctrl+C reaches the runner rather than racing it to the server), every live group is
//! killed when the runner receives SIGINT/SIGTERM/SIGHUP (see `teardown`, after which the signal
//! is re-delivered with its previous disposition, so the runner still exits the way it would have),
//! and on Linux the child also carries `PR_SET_PDEATHSIG` so even a SIGKILLed runner takes it down.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use adam_client::Client;
use adam_client::types::ClientOptions;
use tokio::process::{Child, Command};

/// The environment flag an adam server reads to know it is under an eval run
/// (eve: `EVE_EVALUATION_ENV_FLAG`).
pub const ADAM_EVALUATION_ENV_FLAG: &str = "ADAM_EVALUATION";
/// The per-run identifier an adam server stamps onto its runs (eve: `EVE_EVALUATION_RUN_ID_ENV`).
pub const ADAM_EVALUATION_RUN_ID_ENV: &str = "ADAM_EVALUATION_RUN_ID";

/// Env var the spawned target reads to discover the base URL of the server it is running
/// inside (eve's tools read Vercel-deployment env vars — `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL`
/// — for the same purpose; adam has no deployment platform to source that from, so the spawner
/// sets it directly since it already knows the bound host/port before starting the child).
pub const ADAM_LOCAL_BASE_URL_ENV: &str = "ADAM_LOCAL_BASE_URL";
/// Set to `1` to stream the spawned server's stdout/stderr through the eval runner.
pub const INHERIT_OUTPUT_ENV: &str = "ADAM_EVALS_INHERIT_OUTPUT";

/// How to produce and start the local target binary.
#[derive(Clone, Debug)]
pub struct SpawnTargetOptions {
    /// Directory the build and the server run in (the agent package root).
    pub app_root: PathBuf,
    /// When set, `cargo build -p <package>` runs first and its binary is started.
    pub cargo_package: Option<String>,
    /// Extra arguments for the build (for example `--profile adam-dev`).
    pub cargo_args: Vec<String>,
    /// An already-built binary to start instead of building one.
    pub binary: Option<PathBuf>,
    /// The subcommand and flags to start the server with. Defaults to `["serve", "--dev"]`:
    /// eve's runner boots a *development* server (`createDevelopmentServer`), so the local-dev
    /// auth walk of the framework `channels/eve` route applies exactly as it does under `adam dev`.
    pub serve_args: Vec<String>,
    /// Host to bind. Defaults to `127.0.0.1`.
    pub host: String,
    /// Port to bind; `0` picks a free one.
    pub port: u16,
    /// Extra environment for the child process.
    pub env: Vec<(String, String)>,
    /// How long to wait for the target to report healthy.
    pub health_timeout: Duration,
    /// Whether to inherit the child's stdout/stderr. Defaults to false (captured and dropped)
    /// unless `ADAM_EVALS_INHERIT_OUTPUT=1` is set, which streams the server's logs through so a
    /// failing eval can be diagnosed from its `RUST_LOG` output.
    pub inherit_output: bool,
}

impl SpawnTargetOptions {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            cargo_package: None,
            cargo_args: Vec::new(),
            binary: None,
            serve_args: vec!["serve".to_string(), "--dev".to_string()],
            host: "127.0.0.1".to_string(),
            port: 0,
            env: Vec::new(),
            health_timeout: Duration::from_secs(60),
            inherit_output: std::env::var(INHERIT_OUTPUT_ENV).is_ok_and(|value| value == "1"),
        }
    }

    pub fn cargo_package(mut self, package: impl Into<String>) -> Self {
        self.cargo_package = Some(package.into());
        self
    }

    pub fn binary(mut self, binary: impl Into<PathBuf>) -> Self {
        self.binary = Some(binary.into());
        self
    }
}

/// How long [`SpawnedTarget::shutdown`] lets the server drain after `SIGTERM` before killing it.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

/// A running local target. Dropping it kills the child process.
pub struct SpawnedTarget {
    child: Option<Child>,
    url: String,
    /// The server's process group (its own pid), registered with `teardown` while it runs.
    #[cfg(unix)]
    group: Option<i32>,
}

impl std::fmt::Debug for SpawnedTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpawnedTarget")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl SpawnedTarget {
    /// The base URL the eval client connects to.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The server's process id, while it runs.
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().and_then(Child::id)
    }

    /// Stops the server (and every process in its group) and waits for it to exit.
    ///
    /// The server first gets `SIGTERM` and up to [`SHUTDOWN_GRACE`] to drain, so its shutdown
    /// path runs: that is what stops the sandbox sessions (Docker containers) it opened. Whatever
    /// is left of the group is then `SIGKILL`ed.
    pub async fn shutdown(mut self) -> Result<(), String> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            teardown::terminate(pid as i32);
            let _ = tokio::time::timeout(SHUTDOWN_GRACE, child.wait()).await;
        }
        // `id()` turns `None` once the child is reaped; its group id could then be reused. The
        // leader may have exited in the grace period, so kill the group by its registered id
        // while it is still registered, not by the (possibly reaped) child's pid.
        self.kill_group();
        let killed = child.start_kill().map_err(|error| error.to_string());
        let waited = child.wait().await.map_err(|error| error.to_string());
        self.release_group();
        killed?;
        waited?;
        Ok(())
    }

    /// SIGKILLs the server's whole process group, so helpers it forked go with it.
    fn kill_group(&self) {
        #[cfg(unix)]
        if let Some(group) = self.group {
            teardown::kill_group(group);
        }
    }

    fn release_group(&mut self) {
        #[cfg(unix)]
        if let Some(group) = self.group.take() {
            teardown::unregister(group);
        }
    }
}

impl Drop for SpawnedTarget {
    fn drop(&mut self) {
        // A dropped handle must not leave the port bound for the next run.
        if self.pid().is_some() {
            self.kill_group();
        }
        if let Some(child) = &mut self.child {
            let _ = child.start_kill();
        }
        self.release_group();
    }
}

/// Builds (when asked), starts and health-waits a local agent server.
pub async fn spawn_target(options: SpawnTargetOptions) -> Result<SpawnedTarget, String> {
    let binary = match (&options.binary, &options.cargo_package) {
        (Some(binary), _) => binary.clone(),
        (None, Some(package)) => build_agent(&options, package).await?,
        (None, None) => {
            return Err(
                "spawn_target needs either `binary` or `cargo_package` to know what to start."
                    .to_string(),
            );
        }
    };

    let port = match options.port {
        0 => reserve_free_port(&options.host)?,
        port => port,
    };
    let url = format!("http://{}:{port}", options.host);

    let mut target = start_server(&options, &binary, port, &url)?;

    match wait_for_health(&url, options.health_timeout).await {
        Ok(()) => Ok(target),
        Err(error) => {
            let exit = target
                .child
                .as_mut()
                .and_then(|child| child.try_wait().ok().flatten());
            Err(match exit {
                Some(status) => format!("{error} The server exited with {status}."),
                None => error,
            })
        }
    }
}

/// Starts the server process (without waiting for health): in its own process group, registered
/// for signal teardown, and on Linux bound to this process's lifetime with `PR_SET_PDEATHSIG`.
fn start_server(
    options: &SpawnTargetOptions,
    binary: &std::path::Path,
    port: u16,
    url: &str,
) -> Result<SpawnedTarget, String> {
    let mut command = Command::new(binary);
    command
        .args(&options.serve_args)
        .arg("--host")
        .arg(&options.host)
        .arg("--port")
        .arg(port.to_string())
        .current_dir(&options.app_root)
        .env(ADAM_EVALUATION_ENV_FLAG, "1")
        .env(ADAM_EVALUATION_RUN_ID_ENV, new_run_id())
        .env(ADAM_LOCAL_BASE_URL_ENV, url)
        .kill_on_drop(true);
    for (key, value) in &options.env {
        command.env(key, value);
    }
    if !options.inherit_output {
        command.stdout(Stdio::null()).stderr(Stdio::null());
    }
    #[cfg(unix)]
    {
        teardown::install();
        // Leader of a new group whose id is the child's pid.
        command.process_group(0);
    }
    #[cfg(target_os = "linux")]
    {
        let parent = std::process::id() as libc::pid_t;
        // SAFETY: the closure runs in the forked child before exec and only calls
        // async-signal-safe functions (`prctl`, `getppid`) and constructs an `io::Error` from
        // an errno, which does not allocate.
        unsafe {
            command.pre_exec(move || {
                // The death signal fires when the *thread* that forked the child exits; tokio
                // forks from a runtime worker thread, which lives as long as the runtime, so in
                // practice this tracks the runner process. The signal/Drop teardown covers the
                // orderly paths either way.
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                // The runner may already have died between fork and prctl.
                if libc::getppid() != parent {
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
    }

    let child = command
        .spawn()
        .map_err(|error| format!("cannot start {}: {error}", binary.display()))?;
    #[cfg(unix)]
    let group = child.id().map(|pid| {
        let group = pid as i32;
        teardown::register(group);
        group
    });
    Ok(SpawnedTarget {
        child: Some(child),
        url: url.to_string(),
        #[cfg(unix)]
        group,
    })
}

async fn build_agent(options: &SpawnTargetOptions, package: &str) -> Result<PathBuf, String> {
    // CI distributes the agents alongside their eval executables. An explicitly
    // prepared run must use that artifact rather than rebuilding each target.
    if let Some(directory) = std::env::var_os("ADAM_EVAL_BIN_DIR") {
        return std::fs::canonicalize(PathBuf::from(directory).join(package))
            .map_err(|error| format!("cannot locate prepared agent {package}: {error}"));
    }
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut command = Command::new(&cargo);
    command
        .arg("build")
        .arg("-p")
        .arg(package)
        .args(&options.cargo_args)
        .arg("--message-format")
        .arg("json-render-diagnostics")
        .current_dir(&options.app_root)
        .stderr(if options.inherit_output {
            Stdio::inherit()
        } else {
            Stdio::null()
        });
    // The eval runner itself usually runs under `cargo run`, which exports the eval package's
    // per-package variables. Build scripts that track them (ring's reads CARGO_MANIFEST_DIR)
    // would see a different value than a plain `cargo build` does, and cargo would rebuild the
    // agent's dependency tree every time the two alternate or the fixture changes.
    for (key, _) in std::env::vars_os() {
        if let Some(key) = key.to_str()
            && is_package_scoped_cargo_var(key)
        {
            command.env_remove(key);
        }
    }
    let output = command
        .output()
        .await
        .map_err(|error| format!("cannot run cargo build -p {package}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo build -p {package} failed with {}",
            output.status
        ));
    }
    // The last `compiler-artifact` message naming an executable is the agent binary.
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .rev()
        .find_map(|line| {
            let value: adam_protocol::JsonValue = serde_json::from_str(line).ok()?;
            if value.get("reason")?.as_str()? != "compiler-artifact" {
                return None;
            }
            let executable = value.get("executable")?.as_str()?;
            Some(PathBuf::from(executable))
        })
        .ok_or_else(|| format!("cargo build -p {package} produced no executable"))
}

/// Whether `key` is one of the variables cargo sets for a single package's build or run
/// (as opposed to cargo configuration such as `CARGO_HOME` or `CARGO_PROFILE_*`).
fn is_package_scoped_cargo_var(key: &str) -> bool {
    matches!(
        key,
        "CARGO_MANIFEST_DIR"
            | "CARGO_MANIFEST_PATH"
            | "CARGO_MANIFEST_LINKS"
            | "CARGO_CRATE_NAME"
            | "CARGO_BIN_NAME"
            | "CARGO_PRIMARY_PACKAGE"
            | "CARGO_TARGET_TMPDIR"
            | "CARGO_RUSTC_CURRENT_DIR"
            | "OUT_DIR"
    ) || key.starts_with("CARGO_PKG_")
        || key.starts_with("CARGO_BIN_EXE_")
}

/// Binds an ephemeral port, reads it, and releases it.
///
/// There is a window between releasing and the child binding, which is the same window eve's
/// `port: 0` handoff has; the health wait below reports a clear error if the child loses it.
fn reserve_free_port(host: &str) -> Result<u16, String> {
    let listener = std::net::TcpListener::bind((host, 0))
        .map_err(|error| format!("cannot reserve a port on {host}: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| format!("cannot read the reserved port: {error}"))?
        .port();
    drop(listener);
    Ok(port)
}

async fn wait_for_health(url: &str, timeout: Duration) -> Result<(), String> {
    let client = Client::new(ClientOptions::new(url));
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_error: Option<String> = None;
    while tokio::time::Instant::now() < deadline {
        match client.health().await {
            Ok(_) => return Ok(()),
            Err(error) => {
                last_error = Some(error.to_string());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    Err(match last_error {
        None => format!("Timed out waiting for the spawned target at {url}."),
        Some(error) => {
            format!("Timed out waiting for the spawned target at {url}. Last error: {error}")
        }
    })
}

/// A per-run identifier: a timestamp, the process id and a process-wide counter, so two runs
/// started within the same clock tick still get distinct ids.
fn new_run_id() -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "{}-{}-{sequence}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        std::process::id()
    )
}

/// Kills every live spawned target's process group when the runner is signalled.
///
/// eve's runner hosts its server in-process, so a SIGINT/SIGTERM that ends the runner ends the
/// server with it. Here the server is a separate process group, which `Drop` only reaches on an
/// orderly exit: a signal's default action terminates the runner without unwinding. So the first
/// [`spawn_target`] installs a handler for SIGINT, SIGTERM and SIGHUP that SIGKILLs every
/// registered group, restores the disposition that was in place before (the default, or a handler
/// someone installed earlier), and re-raises the signal, so the runner then exits (or not) exactly
/// as it would have without the spawner. A signal that was ignored when the handler was installed
/// stays ignored. The registry is a fixed table of atomics because the handler may only use
/// async-signal-safe operations: atomic loads, `kill`, `sigaction` and `raise`.
#[cfg(unix)]
pub(crate) mod teardown {
    use std::sync::Once;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicI32, Ordering};

    /// More live targets than this at once is far beyond what a runner spawns (one per run);
    /// an overflowing registration is still killed by `Drop`, just not by the signal handler.
    const SLOTS: usize = 64;
    static GROUPS: [AtomicI32; SLOTS] = [const { AtomicI32::new(0) }; SLOTS];
    const SIGNALS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];
    /// The dispositions in place before [`install`], index-aligned with [`SIGNALS`].
    static PREVIOUS: OnceLock<[libc::sigaction; 3]> = OnceLock::new();
    static INSTALL: Once = Once::new();

    /// Installs the teardown handler once per process.
    pub(crate) fn install() {
        INSTALL.call_once(|| {
            // SAFETY: plain `sigaction` queries and installs on zeroed, fully initialized
            // structs; the handler below is async-signal-safe.
            unsafe {
                let mut previous: [libc::sigaction; 3] = std::mem::zeroed();
                for (signal, slot) in SIGNALS.iter().zip(previous.iter_mut()) {
                    libc::sigaction(*signal, std::ptr::null(), slot);
                }
                let previous = *PREVIOUS.get_or_init(|| previous);
                for (signal, old) in SIGNALS.iter().zip(previous.iter()) {
                    if old.sa_sigaction == libc::SIG_IGN {
                        continue;
                    }
                    let mut action: libc::sigaction = std::mem::zeroed();
                    action.sa_sigaction = on_signal as extern "C" fn(libc::c_int) as usize;
                    action.sa_flags = libc::SA_RESTART;
                    libc::sigemptyset(&mut action.sa_mask);
                    libc::sigaction(*signal, &action, std::ptr::null_mut());
                }
            }
        });
    }

    pub(crate) fn register(group: i32) {
        for slot in &GROUPS {
            if slot
                .compare_exchange(0, group, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    pub(crate) fn unregister(group: i32) {
        for slot in &GROUPS {
            if slot
                .compare_exchange(group, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    /// Whether `group` is currently registered (for tests).
    #[cfg(test)]
    pub(crate) fn is_registered(group: i32) -> bool {
        GROUPS
            .iter()
            .any(|slot| slot.load(Ordering::SeqCst) == group)
    }

    /// Asks the process `pid` (not its group) to shut down gracefully.
    pub(crate) fn terminate(pid: i32) {
        if pid > 0 {
            // SAFETY: `kill` only sends a signal; no memory is shared.
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
        }
    }

    pub(crate) fn kill_group(group: i32) {
        if group > 0 {
            // SAFETY: `kill` with a negative pid signals that process group; no memory is shared.
            unsafe {
                libc::kill(-group, libc::SIGKILL);
            }
        }
    }

    extern "C" fn on_signal(signal: libc::c_int) {
        for slot in &GROUPS {
            kill_group(slot.load(Ordering::SeqCst));
        }
        // SAFETY: `sigaction` and `raise` are async-signal-safe. The re-raised signal stays
        // blocked until this handler returns, then is delivered with the restored disposition.
        unsafe {
            match (
                SIGNALS.iter().position(|candidate| *candidate == signal),
                PREVIOUS.get(),
            ) {
                (Some(index), Some(previous)) => {
                    libc::sigaction(signal, &previous[index], std::ptr::null_mut());
                }
                _ => {
                    libc::signal(signal, libc::SIG_DFL);
                }
            }
            libc::raise(signal);
        }
    }
}

/// A client bound to a spawned target.
pub fn client_for(target: &SpawnedTarget) -> Arc<Client> {
    Arc::new(Client::new(ClientOptions::new(target.url())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spawning_without_a_binary_or_package_is_an_error() {
        let error = spawn_target(SpawnTargetOptions::new("."))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "spawn_target needs either `binary` or `cargo_package` to know what to start."
        );
    }

    #[test]
    fn package_scoped_cargo_vars_are_told_apart_from_cargo_configuration() {
        for key in [
            "CARGO_MANIFEST_DIR",
            "CARGO_MANIFEST_PATH",
            "CARGO_PKG_NAME",
            "CARGO_PKG_VERSION_MAJOR",
            "CARGO_CRATE_NAME",
            "CARGO_BIN_NAME",
            "CARGO_BIN_EXE_agent",
            "CARGO_PRIMARY_PACKAGE",
            "OUT_DIR",
        ] {
            assert!(is_package_scoped_cargo_var(key), "{key}");
        }
        for key in [
            "CARGO",
            "CARGO_HOME",
            "CARGO_TARGET_DIR",
            "CARGO_INCREMENTAL",
            "CARGO_BUILD_JOBS",
            "CARGO_PROFILE_DEV_DEBUG",
            "PATH",
        ] {
            assert!(!is_package_scoped_cargo_var(key), "{key}");
        }
    }

    #[test]
    fn a_reserved_port_is_usable() {
        // It is released, so it can be bound again. Another process on the machine can take an
        // ephemeral port in the window before the rebind (the same window the spawner has), so
        // one lost race is not a failure; every attempt losing it would be.
        let rebound = (0..5).any(|_| {
            let port = reserve_free_port("127.0.0.1").unwrap();
            assert!(port > 0);
            std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
        });
        assert!(rebound, "no reserved port could be bound again");
    }

    #[tokio::test]
    async fn a_binary_that_never_serves_reports_its_exit() {
        let options = SpawnTargetOptions {
            health_timeout: Duration::from_millis(300),
            ..SpawnTargetOptions::new(std::env::temp_dir()).binary("/usr/bin/true")
        };
        let error = spawn_target(options).await.unwrap_err();
        assert!(
            error.contains("Timed out waiting for the spawned target"),
            "{error}"
        );
        assert!(error.contains("exited with"), "{error}");
    }

    #[tokio::test]
    async fn a_missing_binary_is_reported() {
        let options = SpawnTargetOptions::new(std::env::temp_dir())
            .binary("/definitely/missing/agent-binary");
        assert!(
            spawn_target(options)
                .await
                .unwrap_err()
                .starts_with("cannot start /definitely/missing/agent-binary")
        );
    }

    /// Set in the re-executed test binary that plays the eval runner in
    /// [`a_signalled_runner_takes_its_spawned_target_down`]; its value is the pid-file path.
    #[cfg(unix)]
    const RUNNER_CHILD_ENV: &str = "ADAM_EVALS_TEARDOWN_RUNNER";

    /// A stand-in server: `sh` leads the group, forks a background member, writes both pids and
    /// waits. `start_server` appends `--host/--port`, which become `sh`'s positional parameters.
    #[cfg(unix)]
    fn fake_server(pid_file: &str) -> SpawnTargetOptions {
        SpawnTargetOptions {
            serve_args: vec![
                "-c".to_string(),
                format!(
                    "sleep 300 & echo \"$$ $!\" > {pid_file}.tmp && mv {pid_file}.tmp {pid_file}; wait"
                ),
                "sh".to_string(),
            ],
            ..SpawnTargetOptions::new(std::env::temp_dir())
        }
    }

    #[cfg(unix)]
    fn alive(pid: i32) -> bool {
        // SAFETY: signal 0 only probes for existence.
        unsafe { libc::kill(pid, 0) == 0 }
    }

    #[cfg(unix)]
    fn read_pids(path: &std::path::Path) -> Option<Vec<i32>> {
        let text = std::fs::read_to_string(path).ok()?;
        let pids: Vec<i32> = text
            .split_whitespace()
            .filter_map(|pid| pid.parse().ok())
            .collect();
        (pids.len() == 2).then_some(pids)
    }

    #[cfg(unix)]
    fn wait_until(what: &str, deadline: Duration, mut done: impl FnMut() -> bool) {
        let start = std::time::Instant::now();
        while !done() {
            assert!(start.elapsed() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_target_leads_its_own_process_group_and_shutdown_reaps_all_of_it() {
        let pid_file = std::env::temp_dir().join(format!("adam-evals-group-{}", new_run_id()));
        let target = start_server(
            &fake_server(&pid_file.to_string_lossy()),
            std::path::Path::new("/bin/sh"),
            1,
            "http://127.0.0.1:1",
        )
        .unwrap();
        wait_until(
            "the fake server's pid file",
            Duration::from_secs(20),
            || read_pids(&pid_file).is_some(),
        );
        let pids = read_pids(&pid_file).unwrap();
        let leader = target.pid().unwrap() as i32;
        assert_eq!(pids[0], leader);
        // SAFETY: getpgid only reads process metadata.
        assert_eq!(unsafe { libc::getpgid(leader) }, leader);
        assert_eq!(unsafe { libc::getpgid(pids[1]) }, leader);
        assert!(teardown::is_registered(leader));

        target.shutdown().await.unwrap();
        assert!(!teardown::is_registered(leader));
        // The background member was killed with its group; it is `sh`'s child, reparented and
        // reaped once `sh` is gone.
        wait_until("the group member to exit", Duration::from_secs(10), || {
            !alive(pids[1])
        });
        let _ = std::fs::remove_file(&pid_file);
    }

    /// The runner half of the signal test: never returns; the signal ends the process.
    #[cfg(unix)]
    fn play_runner(pid_file: &str) -> ! {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let _target = start_server(
                &fake_server(pid_file),
                std::path::Path::new("/bin/sh"),
                1,
                "http://127.0.0.1:1",
            )
            .unwrap();
            std::future::pending::<()>().await;
        });
        unreachable!("the runner is only ended by a signal")
    }

    /// eve's runner hosts its server in-process, so killing the runner kills the server. A
    /// SIGINT/SIGTERM/SIGHUP to an adam runner must likewise take its spawned target (the whole
    /// process group) down, even though the signal ends the runner without running `Drop`.
    #[cfg(unix)]
    #[test]
    fn a_signalled_runner_takes_its_spawned_target_down() {
        use std::os::unix::process::ExitStatusExt;

        if let Ok(pid_file) = std::env::var(RUNNER_CHILD_ENV) {
            play_runner(&pid_file);
        }
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            let pid_file =
                std::env::temp_dir().join(format!("adam-evals-signal-{signal}-{}", new_run_id()));
            let mut runner = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "spawn::tests::a_signalled_runner_takes_its_spawned_target_down",
                    "--exact",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(RUNNER_CHILD_ENV, &pid_file)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            wait_until(
                "the runner's target to start",
                Duration::from_secs(30),
                || read_pids(&pid_file).is_some(),
            );
            let pids = read_pids(&pid_file).unwrap();
            assert!(pids.iter().all(|pid| alive(*pid)), "{pids:?}");

            // SAFETY: signalling the child this test spawned.
            unsafe {
                libc::kill(runner.id() as i32, signal);
            }
            let status = runner.wait().unwrap();
            // The runner still dies of the signal it received: the handler re-raises it with the
            // prior (default) disposition after the teardown.
            assert_eq!(status.signal(), Some(signal), "{status:?}");
            let start = std::time::Instant::now();
            while pids.iter().any(|pid| alive(*pid)) && start.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(20));
            }
            let survivors: Vec<i32> = pids.iter().copied().filter(|pid| alive(*pid)).collect();
            for pid in &survivors {
                // Do not leak the stand-in server when the assertion below fails.
                // SAFETY: killing a process this test started.
                unsafe {
                    libc::kill(*pid, libc::SIGKILL);
                }
            }
            let _ = std::fs::remove_file(&pid_file);
            assert!(
                survivors.is_empty(),
                "target processes {survivors:?} outlived the runner after signal {signal}"
            );
        }
    }

    #[test]
    fn run_ids_are_distinct() {
        assert_ne!(new_run_id(), new_run_id());
    }
}
