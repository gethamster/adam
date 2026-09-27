//! `startHost` (`cli/dev/local-server-process.ts`): the seam `adam dev`'s local branch is
//! implemented against, so [`crate::dev::run`] can build-and-boot a real [`DevSupervisor`] in
//! production while a test substitutes a fake that never touches `cargo build`.
//!
//! eve's `DevelopmentServer` object owns its own rebuild loop internally, invisible to
//! `cli/dev/command.ts`; [`LocalServer::run_until_closed`] is the same idea — [`crate::dev::run`]
//! selects it against the TUI attachment rather than driving the watcher loop itself, so a fake
//! for tests can simply never resolve that future.

use std::net::SocketAddr;
use std::path::PathBuf;

use tokio::sync::Mutex;

use super::coordinator::{self, CandidateBuilder, DevSupervisor, WorkerLaunch};
use super::runtime_artifacts::{ControlCommand, RuntimeArtifactsControl, SourceSuspension};
use super::{diagnostics, model_auth, proxy, sandbox_cleanup, watcher};
use crate::project::{
    cargo_build_package, cargo_workspace_root, package_name, package_root, resolve_project,
};

/// `DevelopmentServerOptions.existing`: whether `adam dev` may attach to an already-running local
/// server for this app, or must refuse to start over one. adam's supervisor always builds a fresh
/// worker generation, so this is threaded through for shape parity with eve's `startHost` call
/// but never changes [`RealLocalServerLauncher`]'s behavior (its handles are always
/// [`LocalServerKind::Started`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExistingServerPolicy {
    AttachIfUnconfigured,
    Reject,
}

/// `startHost`'s options (`DevelopmentServerOptions`).
#[derive(Clone)]
pub struct LocalServerOptions {
    pub existing: ExistingServerPolicy,
    pub host: Option<String>,
    pub port: Option<u16>,
    /// eve's `DevBootProgressReporter`: fired around the local build/boot phases. The same
    /// callback is also handed to the TUI (see
    /// [`crate::bridge::TuiAttachOptions::on_boot_progress`]), so its own boot phases (e.g.
    /// connecting to the agent) report through the identical reference.
    pub on_boot_progress: Option<adam_tui::runner::BootProgressFn>,
    /// Extra environment for every worker generation (adam-specific: eve's
    /// `DevelopmentServerOptions` has no such field). See [`crate::dev::DevOptions::worker_env`].
    pub worker_env: Vec<(String, String)>,
}

/// `DevelopmentServer.start()`'s resolved handle kind (`"started"` vs `"existing"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalServerKind {
    Started,
    Existing,
}

/// `DevelopmentServer.start()`'s resolved handle (`{kind, appRoot, url}`): `adam dev` trusts this
/// over its own guess at the project root, since the host is the one that actually resolved it.
pub struct LocalServerStarted {
    pub kind: LocalServerKind,
    pub app_root: PathBuf,
    pub url: String,
    pub package_name: String,
    pub dev_host: adam_tui::dev_host::DevHost,
}

/// `startHost(appRoot, options)`'s returned `DevelopmentServer`. `?Send`: like
/// [`crate::bridge::TuiBridge`], the real implementation is only ever driven from `dev::run`'s own
/// task.
#[async_trait::async_trait(?Send)]
pub trait LocalServer {
    /// Builds and boots the server, resolving once it is ready to take traffic.
    async fn start(&self) -> anyhow::Result<LocalServerStarted>;
    /// Services the running server (file-watch rebuilds, crash restarts) until dropped. Never
    /// resolves on its own for the real implementation; a fake for tests can simply await
    /// forever.
    async fn run_until_closed(&self);
    /// Tears the server down. Safe to call more than once (a second call is a no-op).
    async fn close(&self);
}

/// `startHost` itself.
pub trait LocalServerLauncher: Sync {
    fn start_host(&self, app_root: &str, options: LocalServerOptions) -> Box<dyn LocalServer>;
}

/// The real `startHost`: builds and boots [`DevSupervisor`] against a `cargo build`.
#[derive(Default)]
pub struct RealLocalServerLauncher;

impl LocalServerLauncher for RealLocalServerLauncher {
    fn start_host(&self, app_root: &str, options: LocalServerOptions) -> Box<dyn LocalServer> {
        Box::new(RealLocalServer {
            root: app_root.to_string(),
            options,
            state: Mutex::new(None),
        })
    }
}

struct RunningState {
    supervisor: DevSupervisor,
    suspension: SourceSuspension,
    batches: tokio::sync::mpsc::UnboundedReceiver<Vec<PathBuf>>,
    _watch_handle: watcher::WatchHandle,
    control_commands: tokio::sync::mpsc::UnboundedReceiver<ControlCommand>,
    sandbox_run: sandbox_cleanup::DevSandboxRun,
}

struct RealLocalServer {
    root: String,
    options: LocalServerOptions,
    state: Mutex<Option<RunningState>>,
}

/// The default public port eve's dev server binds (distinct from `start`'s 3000).
const DEFAULT_DEV_PORT: u16 = 2000;

fn resolve_bind(host: &Option<String>, port: Option<u16>) -> anyhow::Result<SocketAddr> {
    let host = host.clone().unwrap_or_else(|| "127.0.0.1".to_string());
    let port = port
        .or_else(|| std::env::var("PORT").ok().and_then(|p| p.parse().ok()))
        .unwrap_or(DEFAULT_DEV_PORT);
    format!("{host}:{port}")
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid --host/--port: {error}"))
}

#[async_trait::async_trait(?Send)]
impl LocalServer for RealLocalServer {
    async fn start(&self) -> anyhow::Result<LocalServerStarted> {
        let project = resolve_project(&self.root)?;
        let app_root = PathBuf::from(&project.app_root);
        let name = package_name(&app_root)?;
        let public_bind = resolve_bind(&self.options.host, self.options.port)?;

        if let Some(report) = &self.options.on_boot_progress {
            report(adam_tui::runner::BootProgressEvent::PhaseStarted(
                "compiling agent".to_string(),
            ));
        }
        let phase_started_at = std::time::Instant::now();

        let builder_root = app_root.clone();
        let builder_name = name.clone();
        let builder: Box<dyn CandidateBuilder> =
            Box::new(move || cargo_build_package(&builder_root, &builder_name, "adam-dev", true));

        // eve's dev host owns model credentials and serves them to its workers; the broker lives
        // as long as this supervisor.
        let (runtime_artifacts, control_commands) = RuntimeArtifactsControl::channel();
        let model_auth =
            model_auth::DevModelAuthBroker::start(&app_root, runtime_artifacts.clone()).await?;
        let mut sandbox_run = sandbox_cleanup::DevSandboxRun::mint(&app_root);
        let mut worker_env = model_auth.worker_env();
        worker_env.push(sandbox_run.worker_env());
        let caller_env = self.options.worker_env.clone();
        let connection_root = app_root.clone();

        let launch = {
            let mut launch = WorkerLaunch::serve_dev();
            // eve's workers inherit `EVE_MODEL_CONNECTION` / `EVE_MODEL_KEY_SOURCE` from the dev
            // host's environment, which its loader re-applies from the saved `/login` connection
            // on every reload; re-read it per spawn so a restarted worker sees the current
            // connection.
            launch.extra_env_fn = Box::new(move |_addr| {
                let mut env = worker_env.clone();
                env.extend(model_auth::model_connection_worker_env(&connection_root));
                env.extend(caller_env.iter().cloned());
                env
            });
            launch
        };

        let supervisor = match DevSupervisor::start(
            app_root.clone(),
            name.clone(),
            public_bind,
            builder,
            launch,
        )
        .await
        {
            Ok(supervisor) => supervisor,
            Err(error) => {
                sandbox_run.finish().await;
                return Err(error);
            }
        };
        sandbox_run.record_intent();
        supervisor.configure_proxy(proxy::ProxyControl {
            client_address_secret: Some(model_auth.secret().to_string()),
            runtime_artifacts: Some(runtime_artifacts),
        });

        if let Some(report) = &self.options.on_boot_progress {
            report(adam_tui::runner::BootProgressEvent::PhaseFinished {
                phase: "compiling agent".to_string(),
                elapsed_ms: i64::try_from(phase_started_at.elapsed().as_millis())
                    .unwrap_or(i64::MAX),
            });
        }

        let package_root_dir = package_root(&app_root);
        let watch_set = watcher::resolve_watch_set(
            &app_root,
            &package_root_dir,
            cargo_workspace_root(&package_root_dir).as_deref(),
        );
        let (batches, watch_handle) = watcher::watch(watch_set)?;
        let url = format!("http://{}", supervisor.public_addr());
        let package_name_value = supervisor.package_name().to_string();

        // eve's TUI captures the dev server's own output and records it for diagnostics: the
        // supervisor forwards its workers' stdout/stderr and its rebuild lifecycle lines into the
        // TUI from here on, and the recorder backs the transcript's `details:` pointers.
        let (output_sender, output_feed) = adam_tui::dev_host::CapturedOutputFeed::channel();
        sandbox_run.attach_output(output_sender.clone());
        supervisor.attach_output(output_sender);
        let dev_host = adam_tui::dev_host::DevHost {
            output: Some(output_feed),
            diagnostics: Some(std::sync::Arc::new(
                diagnostics::DevDiagnosticsRecorder::new(&app_root),
            )),
        };

        *self.state.lock().await = Some(RunningState {
            supervisor,
            suspension: SourceSuspension::default(),
            batches,
            _watch_handle: watch_handle,
            control_commands,
            sandbox_run,
        });

        Ok(LocalServerStarted {
            kind: LocalServerKind::Started,
            app_root,
            url,
            package_name: package_name_value,
            dev_host,
        })
    }

    async fn run_until_closed(&self) {
        // A `tokio::sync::Mutex`, not a `RefCell`: `run_until_closed` awaits with the guard held
        // across each `tokio::select!` arm, which a `RefCell`'s guard cannot safely do. Only
        // `dev::run`'s own task ever touches `self` (see the module doc), so this never contends.
        let mut crash_poll = tokio::time::interval(coordinator::CRASH_POLL_INTERVAL);
        loop {
            let mut guard = self.state.lock().await;
            let Some(state) = guard.as_mut() else {
                return;
            };
            tokio::select! {
                biased;
                batch = state.batches.recv() => {
                    let Some(batch) = batch else { return };
                    on_batch(&mut state.supervisor, &mut state.suspension, &batch).await;
                }
                Some(command) = state.control_commands.recv() => {
                    on_control(&mut state.supervisor, &mut state.suspension, command).await;
                }
                _ = crash_poll.tick() => {
                    state.supervisor.restart_if_crashed().await;
                }
            }
        }
    }

    async fn close(&self) {
        let state = self.state.lock().await.take();
        if let Some(state) = state {
            state.supervisor.shutdown().await;
            state.sandbox_run.finish().await;
        }
    }
}

/// A settled watcher batch: held back while a lease suspends the authored-source watcher.
async fn on_batch(
    supervisor: &mut DevSupervisor,
    suspension: &mut SourceSuspension,
    batch: &[PathBuf],
) {
    if suspension.is_suspended() {
        suspension.defer(batch);
    } else {
        supervisor.handle_batch(batch).await;
    }
}

/// A runtime-artifacts control request. Releasing the last lease answers first, then hands the
/// changes deferred under it to the coordinator (see [`super::runtime_artifacts`] for why).
async fn on_control(
    supervisor: &mut DevSupervisor,
    suspension: &mut SourceSuspension,
    command: ControlCommand,
) {
    match command {
        ControlCommand::Suspend { lease, reply } => {
            suspension.suspend(lease);
            let _ = reply.send(());
        }
        ControlCommand::Resume { lease, reply } => {
            let released = suspension.resume(&lease);
            let _ = reply.send(format!("generation-{}", supervisor.current_generation()));
            if let Some(changes) = released
                && !changes.is_empty()
            {
                supervisor.handle_batch(&changes).await;
            }
        }
    }
}
