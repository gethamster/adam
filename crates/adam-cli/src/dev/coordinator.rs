//! `RebuildCoordinator`: the transaction that turns a settled batch of changed paths into one of
//! `unchanged` / `runtime` / `structural` (decision 3), and the supervisor that owns the worker
//! generations, the reverse proxy, and the `.adam/logs` sink around it.
//!
//! Structural commit protocol: build a candidate worker while the current one keeps serving,
//! health-check it, swap the proxy's upstream (this *is* the commit — every request after this
//! line reaches the new generation), then drain the old worker with `SIGTERM`. Because the swap
//! only redirects *new* connections, a request the old worker already accepted keeps being served
//! by it, byte for byte, until it finishes or the drain timeout kills it -- see
//! `tests/dev_supervisor.rs` for the scenario that proves this. In-flight *sessions* additionally
//! resume from SQLite once the new generation claims their run (`EngineConfig::claim_any_deployment`
//! in `crates/adam/src/serve.rs`, exercised by `adam-workflow`/`adam-session`'s own lease tests —
//! this crate's part of the contract stops at "the swap and drain never drop a connection").

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use adam_tui::dev_watcher_log::{
    AUTHORED_ARTIFACTS_UPDATED_LOG_LINE, STRUCTURAL_RELOAD_LOG_LINE, format_rebuild_failed_log_line,
};
use adam_tui::terminal_renderer::CapturedOutputSource;

use crate::dev::classify::{RebuildOutcome, classify_batch};
use crate::dev::output::{OutputTap, change_detected_line};
use crate::dev::proxy::DevProxy;
use crate::dev::worker::{Worker, append_log_line, ephemeral_port, supervisor_log_path};

const HEALTH_TIMEOUT: Duration = Duration::from_secs(20);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the run loop checks whether the served worker crashed.
pub const CRASH_POLL_INTERVAL: Duration = Duration::from_millis(250);
/// How long a shutting-down supervisor waits for its worker's graceful exit before killing it.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Builds one candidate worker executable for the next generation. Production supplies
/// `cargo build --profile adam-dev`; tests supply a closure returning a prebuilt fixture binary
/// so the swap/drain mechanics can be exercised without paying for a real compile per case.
pub trait CandidateBuilder: Send + Sync {
    fn build(&self) -> anyhow::Result<PathBuf>;
}

impl<F: Fn() -> anyhow::Result<PathBuf> + Send + Sync> CandidateBuilder for F {
    fn build(&self) -> anyhow::Result<PathBuf> {
        self()
    }
}

/// Extra CLI args passed to every spawned worker, and the env vars beyond
/// `ADAM_GENERATION`/`ADAM_APP_ROOT`/`ADAM_BIND` it needs (e.g. the fake worker fixture reads
/// `FAKE_WORKER_BIND` instead of `ADAM_BIND`).
pub struct WorkerLaunch {
    pub args: Vec<String>,
    pub extra_env_fn: Box<dyn Fn(SocketAddr) -> Vec<(String, String)> + Send + Sync>,
}

impl WorkerLaunch {
    /// The real `<agent binary> serve --dev` launch: app root and bind address travel entirely
    /// through env (`ADAM_APP_ROOT`/`ADAM_BIND`), which `Worker::spawn` already sets.
    pub fn serve_dev() -> Self {
        Self {
            args: vec!["serve".to_string(), "--dev".to_string()],
            extra_env_fn: Box::new(|_addr| Vec::new()),
        }
    }
}

/// Runs one (blocking) candidate build off the async workers, so the proxy keeps serving and a
/// shutdown signal can still be observed while `cargo build` runs.
async fn build_candidate(
    builder: &std::sync::Arc<dyn CandidateBuilder>,
) -> anyhow::Result<PathBuf> {
    let builder = builder.clone();
    tokio::task::spawn_blocking(move || builder.build())
        .await
        .map_err(|error| anyhow::anyhow!("candidate build task failed: {error}"))?
}

pub struct DevSupervisor {
    app_root: PathBuf,
    package_name: String,
    proxy: DevProxy,
    current: Worker,
    generation: u64,
    builder: std::sync::Arc<dyn CandidateBuilder>,
    launch: WorkerLaunch,
    /// The TUI's captured-output feed, once attached ([`DevSupervisor::attach_output`]).
    tap: OutputTap,
    /// The crashed generation a restart was already attempted for: a replacement that fails to
    /// build is retried on the next watched change, not on every crash poll.
    crash_restart_attempted: Option<u64>,
}

/// Appends a supervisor line to `.adam/logs/dev.log` and shows it: through the TUI's captured
/// output while one is attached (so it cannot tear the frame), on stderr otherwise.
fn log_to(app_root: &Path, tap: &OutputTap, line: &str) {
    append_log_line(&supervisor_log_path(app_root), line);
    if !tap.line(CapturedOutputSource::Stdout, &format!("[dev] {line}")) {
        eprintln!("[dev] {line}");
    }
}

fn log(app_root: &Path, line: &str) {
    log_to(app_root, &OutputTap::default(), line);
}

impl DevSupervisor {
    /// Builds generation 0, waits for it to become healthy, then starts the public proxy in
    /// front of it.
    pub async fn start(
        app_root: PathBuf,
        package_name: String,
        public_bind: SocketAddr,
        builder: Box<dyn CandidateBuilder>,
        launch: WorkerLaunch,
    ) -> anyhow::Result<Self> {
        let builder: std::sync::Arc<dyn CandidateBuilder> = std::sync::Arc::from(builder);
        let executable = build_candidate(&builder).await?;
        let addr: SocketAddr = format!("127.0.0.1:{}", ephemeral_port()?).parse().unwrap();
        let extra_env = (launch.extra_env_fn)(addr);
        let tap = OutputTap::default();
        let mut worker = Worker::spawn_with_tap(
            &executable,
            &app_root,
            0,
            addr,
            &launch.args,
            &extra_env,
            &tap,
        )?;
        if !worker.wait_healthy(HEALTH_TIMEOUT).await {
            anyhow::bail!("generation 0 did not become healthy on {addr}");
        }
        log(
            &app_root,
            &format!(
                "generation 0 (pid {}) healthy on {addr}",
                worker.pid().unwrap_or_default()
            ),
        );
        let proxy = DevProxy::spawn(public_bind, addr).await?;
        log(
            &app_root,
            &format!("public proxy listening on {}", proxy.local_addr),
        );
        Ok(Self {
            app_root,
            package_name,
            proxy,
            current: worker,
            generation: 0,
            builder,
            launch,
            tap,
            crash_restart_attempted: None,
        })
    }

    /// Routes the workers' output and the supervisor's own lines into the TUI's captured-output
    /// feed from now on — generation 0 included, whose log pump already holds the tap.
    pub fn attach_output(&self, sender: adam_tui::dev_host::CapturedOutputSender) {
        self.tap.attach(sender);
    }

    fn log(&self, line: &str) {
        log_to(&self.app_root, &self.tap, line);
    }

    /// One rebuild lifecycle line in eve's watcher grammar, which the TUI condenses into its
    /// in-place status row (and a failure it holds back until the next prompt). Headless runs
    /// keep them in `.adam/logs/dev.log` only.
    fn lifecycle(&self, source: CapturedOutputSource, line: &str) {
        append_log_line(&supervisor_log_path(&self.app_root), line);
        self.tap.line(source, line);
    }

    /// Turns on the public proxy's parent-owned duties (signed client addresses, the
    /// runtime-artifacts routes).
    pub fn configure_proxy(&self, control: crate::dev::proxy::ProxyControl) {
        self.proxy.configure(control);
    }

    pub fn public_addr(&self) -> SocketAddr {
        self.proxy.local_addr
    }

    pub fn current_generation(&self) -> u64 {
        self.generation
    }

    pub fn current_addr(&self) -> SocketAddr {
        self.current.addr
    }

    /// Classifies a settled batch and acts on it, returning the outcome that was actually taken
    /// (a failed runtime rebuild falls back to structural, so the return can differ from the
    /// batch's raw classification).
    pub async fn handle_batch(&mut self, paths: &[PathBuf]) -> RebuildOutcome {
        match classify_batch(&self.app_root, paths) {
            RebuildOutcome::Unchanged => {
                self.log(&format!("{} path(s): unchanged", paths.len()));
                RebuildOutcome::Unchanged
            }
            RebuildOutcome::Runtime => {
                self.lifecycle(
                    CapturedOutputSource::Stdout,
                    &change_detected_line(&self.app_root, paths),
                );
                if self.try_runtime_rebuild().await {
                    self.lifecycle(
                        CapturedOutputSource::Stdout,
                        AUTHORED_ARTIFACTS_UPDATED_LOG_LINE,
                    );
                    RebuildOutcome::Runtime
                } else {
                    self.log(
                        "runtime rebuild unavailable on this worker; falling back to a structural rebuild",
                    );
                    self.structural_rebuild().await;
                    RebuildOutcome::Structural
                }
            }
            RebuildOutcome::Structural => {
                self.lifecycle(
                    CapturedOutputSource::Stdout,
                    &change_detected_line(&self.app_root, paths),
                );
                self.structural_rebuild().await;
                RebuildOutcome::Structural
            }
        }
    }

    /// `POST /eve/v1/dev/runtime-artifacts/rebuild` on the currently served worker: the
    /// in-process overlay swap (markdown/skills/workspace/env), no `cargo build` involved. Returns
    /// whether the worker acknowledged it.
    async fn try_runtime_rebuild(&self) -> bool {
        let base = format!("http://{}", self.current.addr);
        let client = adam_client::client::Client::new(adam_client::types::ClientOptions::new(base));
        let ctx = client.sessions.context();
        let ok = adam_client::dev_routes::rebuild_development_runtime_artifacts(&ctx, false)
            .await
            .is_some();
        self.log(&format!(
            "runtime rebuild on generation {}: {}",
            self.generation,
            if ok { "ok" } else { "unavailable" }
        ));
        ok
    }

    /// The structural transaction: build, health-check, swap (commit), drain. Never panics or
    /// leaves the supervisor without a serving worker -- a failed candidate is discarded and the
    /// current generation keeps serving.
    pub async fn structural_rebuild(&mut self) {
        let next_generation = self.generation + 1;
        self.lifecycle(CapturedOutputSource::Stdout, STRUCTURAL_RELOAD_LOG_LINE);
        self.log(&format!(
            "structural rebuild starting (generation {next_generation})"
        ));
        let executable = match build_candidate(&self.builder).await {
            Ok(path) => path,
            Err(error) => {
                self.lifecycle(
                    CapturedOutputSource::Stderr,
                    &format_rebuild_failed_log_line(&error.to_string()),
                );
                self.log(&format!(
                    "build failed, keeping generation {}: {error}",
                    self.generation
                ));
                return;
            }
        };
        let addr: SocketAddr = match ephemeral_port() {
            Ok(port) => format!("127.0.0.1:{port}").parse().unwrap(),
            Err(error) => {
                self.log(&format!("could not pick a candidate port: {error}"));
                return;
            }
        };
        let extra_env = (self.launch.extra_env_fn)(addr);
        let mut candidate = match Worker::spawn_with_tap(
            &executable,
            &self.app_root,
            next_generation,
            addr,
            &self.launch.args,
            &extra_env,
            &self.tap,
        ) {
            Ok(worker) => worker,
            Err(error) => {
                self.log(&format!(
                    "could not spawn generation {next_generation}: {error}"
                ));
                return;
            }
        };
        if !candidate.wait_healthy(HEALTH_TIMEOUT).await {
            self.lifecycle(
                CapturedOutputSource::Stderr,
                &format_rebuild_failed_log_line(&format!(
                    "generation {next_generation} failed its health check"
                )),
            );
            self.log(&format!(
                "generation {next_generation} failed its health check; discarding it"
            ));
            candidate.drain(Duration::from_secs(2)).await;
            return;
        }

        // Commit: every new connection from here on reaches the candidate. Already-accepted
        // connections on the old worker's own socket are untouched by this swap.
        self.proxy.upstream.set(addr);
        self.generation = next_generation;
        self.log(&format!(
            "generation {next_generation} (pid {}) healthy on {addr}; swapped",
            candidate.pid().unwrap_or_default()
        ));

        let outgoing = std::mem::replace(&mut self.current, candidate);
        outgoing.drain(DRAIN_TIMEOUT).await;
        self.log(&format!("generation {} drained", next_generation - 1));
    }

    /// eve's dev host restarts a worker that exits unexpectedly: when the served generation has
    /// died, rebuild and promote a replacement so the public port keeps serving. Returns whether
    /// a crash was found. The run loop polls this on [`CRASH_POLL_INTERVAL`].
    pub async fn restart_if_crashed(&mut self) -> bool {
        let Some(status) = self.current.exit_status() else {
            return false;
        };
        if self.crash_restart_attempted == Some(self.generation) {
            return false;
        }
        self.crash_restart_attempted = Some(self.generation);
        self.log(&format!(
            "generation {} exited unexpectedly ({status}); restarting",
            self.generation
        ));
        self.structural_rebuild().await;
        true
    }

    /// Stops the supervisor: drains the current worker (its whole process group) and closes the
    /// public proxy. `adam dev` runs this on `SIGINT`/`SIGTERM`/`SIGHUP` and when the TUI exits,
    /// so no worker outlives its supervisor.
    pub async fn shutdown(self) {
        let generation = self.generation;
        let app_root = self.app_root.clone();
        let tap = self.tap.clone();
        self.current.drain(SHUTDOWN_DRAIN_TIMEOUT).await;
        log_to(
            &app_root,
            &tap,
            &format!("generation {generation} drained; supervisor stopped"),
        );
    }

    pub fn package_name(&self) -> &str {
        &self.package_name
    }

    /// Test-only seam: swaps the candidate builder after construction, so a test can prove the
    /// "candidate never becomes healthy" abort path without a second `DevSupervisor::start`.
    #[doc(hidden)]
    pub fn set_builder_for_test(&mut self, builder: Box<dyn CandidateBuilder>) {
        self.builder = std::sync::Arc::from(builder);
    }
}
