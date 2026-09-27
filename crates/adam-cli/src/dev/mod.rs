//! `adam dev [url]`: the development supervisor (decision 3 / plan Phase 4).
//!
//! With a URL, this skips the local supervisor entirely and just attaches the TUI bridge to the
//! remote deployment, mirroring eve's `dev <url>` remote mode. Without one, it stands up:
//!
//! - a public reverse proxy ([`proxy::DevProxy`], hyper) in front of the current worker,
//! - a `notify` file watcher ([`watcher`]) debounced through a pure, clock-injectable state
//!   machine ([`debounce::Debouncer`]),
//! - the `RebuildCoordinator` transaction ([`coordinator::DevSupervisor`]) that turns a settled
//!   batch into `unchanged`/`runtime`/`structural` and, for `structural`, builds a candidate
//!   worker, health-checks it, swaps the proxy (commit), and drains the old one,
//! - a `.adam/logs` sink for both the supervisor's own transaction log and every worker
//!   generation's stdout/stderr,
//! - `ADAM_GENERATION` handoff so `dev:<generation>` deployment ids advance across swaps,
//! - the development model-auth broker ([`model_auth::DevModelAuthBroker`]): the supervisor owns
//!   model credentials and every worker reads the current one over the loopback control plane,
//! - dev-run sandbox cleanup ([`sandbox_cleanup::DevSandboxRun`]): a per-run id tags every
//!   worker's sandbox containers, which are stopped on exit (or by the next run after a crash),
//! - the local-dev capability's host half: the control plane (and the public proxy) answer the
//!   runtime-artifacts suspend/resume routes ([`runtime_artifacts`]), whose leases hold watcher
//!   batches back until released, and the proxy stamps each request's signed peer address so a
//!   worker's ingress can tell the dev TUI's loopback requests apart. A `serve --dev` worker
//!   publishes the authored root beside the control-plane origin it is handed.

pub mod classify;
pub mod clock;
pub mod coordinator;
pub mod debounce;
pub mod diagnostics;
pub mod extension_watch;
pub mod model_auth;
pub mod output;
pub mod proxy;
pub mod runtime_artifacts;
pub mod sandbox_cleanup;
pub mod watcher;
pub mod worker;

use std::net::SocketAddr;
use std::path::PathBuf;

use coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};
use runtime_artifacts::{ControlCommand, RuntimeArtifactsControl, SourceSuspension};

use crate::bridge::{SetupBridge, TuiAttachOptions, TuiBridge};
use crate::dev_environment::process_development_environment;
use crate::project::{
    cargo_build_package, cargo_workspace_root, package_name, package_root, resolve_project,
};

/// `adam dev [url]` options (`DevelopmentCliOptions`): the render-mode flags are threaded through
/// to [`TuiBridge`] via [`resolve_tui_display_options`], mirroring eve's
/// `resolveTuiDisplayOptions`.
#[derive(Clone, Debug, Default)]
pub struct DevOptions {
    /// `--url <url>`, already normalized by
    /// [`crate::url_target::parse_development_server_url`].
    pub url: Option<String>,
    /// The bare positional URL (`adam dev https://...`); exclusive with [`Self::url`].
    pub bare_url: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub headers: Vec<(String, String)>,
    pub no_ui: bool,
    pub name: Option<String>,
    pub input: Option<String>,
    /// Internal fresh-agent handoff from `adam init` (`--onboard`, hidden).
    pub onboard: bool,
    pub tools: Option<adam_tui::TerminalPartDisplayMode>,
    pub reasoning: Option<adam_tui::TerminalPartDisplayMode>,
    pub subagents: Option<adam_tui::TerminalPartDisplayMode>,
    pub connection_auth: Option<adam_tui::TerminalPartDisplayMode>,
    pub assistant_response_stats: Option<adam_tui::AssistantResponseStatsMode>,
    pub context_size: Option<u64>,
    pub logs: Option<adam_tui::LogDisplayMode>,
    /// Extra environment for every worker generation, on top of the inherited environment (a
    /// test seam: e.g. `ADAM_MOCK_SCRIPT`/`ADAM_DB` for a fixture run without mutating this
    /// process's own environment).
    pub worker_env: Vec<(String, String)>,
    /// The current terminal cannot run the interactive UI (eve `!hasInteractiveTerminal()`):
    /// `dev` runs headless as if `--no-ui` were passed. `false` (the default) treats the
    /// terminal as interactive.
    pub non_interactive_terminal: bool,
}

/// Whether `adam dev` launches the terminal UI or keeps only the server running (`DevUiMode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DevUiMode {
    Tui,
    Headless,
}

/// `resolveDevUiMode` (`cli/dev/ui-options.ts`): `--no-ui` or a non-interactive terminal forces
/// headless.
#[must_use]
pub fn resolve_dev_ui_mode(no_ui: bool, interactive: bool) -> DevUiMode {
    if no_ui || !interactive {
        DevUiMode::Headless
    } else {
        DevUiMode::Tui
    }
}

/// `resolveDevelopmentUrlTarget` (`cli/dev/url-target.ts`): the remote target named by `--url`
/// or a bare URL, with URL userinfo lowered to a Basic `Authorization` header that explicit
/// `-H` headers override. `None` for a local run, where `-H` is rejected.
pub fn resolve_dev_url_target(
    options: &DevOptions,
) -> anyhow::Result<Option<crate::url_target::UrlTarget>> {
    if options.url.is_some() && options.bare_url.is_some() {
        anyhow::bail!("Pass either --url or a bare URL, not both.");
    }
    let Some(url) = options.url.as_deref().or(options.bare_url.as_deref()) else {
        if !options.headers.is_empty() {
            anyhow::bail!("The --header option can only be used with --url or a bare URL.");
        }
        return Ok(None);
    };
    if options.host.is_some() {
        anyhow::bail!("The --host option cannot be used with --url.");
    }
    if options.port.is_some() {
        anyhow::bail!("The --port option cannot be used with --url.");
    }
    if options.no_ui {
        anyhow::bail!("The --no-ui option cannot be used with --url.");
    }
    let url = crate::url_target::parse_development_server_url(url)
        .map_err(|error| anyhow::anyhow!(error))?;
    crate::url_target::resolve_development_url_target(&url, &options.headers)
        .map(Some)
        .map_err(|error| anyhow::anyhow!(error))
}

/// eve `dev <url>`'s announcement of the connection target (`↗ remote mode targeting <host>`, or
/// `local` for a development server on this machine; adam treats a loopback URL as local).
pub fn remote_target_line(server_url: &str) -> String {
    let mode = if crate::bridge::is_loopback_url(server_url) {
        "local"
    } else {
        "remote"
    };
    let host = url::Url::parse(server_url)
        .ok()
        .and_then(|url| {
            url.host_str().map(|host| match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_string(),
            })
        })
        .unwrap_or_else(|| server_url.to_string());
    format!("↗ {mode} mode targeting {host}")
}

/// `resolveTuiDisplayOptions` (`cli/dev/ui-options.ts`): `adam dev`'s own defaults —
/// `logs: stderr`, `reasoning: auto-collapsed`, `tools: auto-collapsed` — overridden by whichever
/// flags were passed; `subagents`/`connection-auth`/`assistant-response-stats`/`context-size`
/// only override [`adam_tui::TuiDisplayOptions`]'s own defaults when explicitly passed.
#[must_use]
pub fn resolve_tui_display_options(options: &DevOptions) -> adam_tui::TuiDisplayOptions {
    let mut display = adam_tui::TuiDisplayOptions {
        logs: options.logs.unwrap_or(adam_tui::LogDisplayMode::Stderr),
        reasoning: options
            .reasoning
            .unwrap_or(adam_tui::TerminalPartDisplayMode::AutoCollapsed),
        tools: options
            .tools
            .unwrap_or(adam_tui::TerminalPartDisplayMode::AutoCollapsed),
        ..adam_tui::TuiDisplayOptions::default()
    };
    if let Some(subagents) = options.subagents {
        display.subagents = subagents;
    }
    if let Some(connection_auth) = options.connection_auth {
        display.connection_auth = connection_auth;
    }
    if let Some(stats) = options.assistant_response_stats {
        display.assistant_response_stats = stats;
    }
    if let Some(context_size) = options.context_size {
        display.context_size = Some(context_size);
    }
    display
}

/// The default public port eve's dev server binds (distinct from `start`'s 3000).
const DEFAULT_DEV_PORT: u16 = 2000;

fn resolve_bind(options: &DevOptions) -> anyhow::Result<SocketAddr> {
    let host = options
        .host
        .clone()
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let port = options
        .port
        .or_else(|| std::env::var("PORT").ok().and_then(|p| p.parse().ok()))
        .unwrap_or(DEFAULT_DEV_PORT);
    format!("{host}:{port}")
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid --host/--port: {error}"))
}

pub async fn run(
    root: &str,
    options: DevOptions,
    setup: &dyn SetupBridge,
    tui: &dyn TuiBridge,
) -> anyhow::Result<i32> {
    let _ = setup; // `dev` itself never reaches the setup bridge; kept for a uniform call shape.
    let display = resolve_tui_display_options(&options);
    let remote_target = resolve_dev_url_target(&options)?;
    let mode = resolve_dev_ui_mode(options.no_ui, !options.non_interactive_terminal);
    if options.input.is_some() && mode == DevUiMode::Headless {
        anyhow::bail!("--input requires the interactive UI.");
    }
    if let Some(target) = remote_target {
        // eve loads the app's development env files into its own process before attaching the
        // TUI to a remote deployment (`cli/dev/run-remote.ts`); local mode never does this
        // because the dev env files there only ever reach the spawned worker processes.
        for (key, value) in process_development_environment(std::path::Path::new(root)) {
            // SAFETY: this runs first thing on `dev`'s remote-URL path, before any other task on
            // this process's runtime reads or writes the environment.
            unsafe { std::env::set_var(key, value) };
        }
        println!("{}", remote_target_line(&target.server_url));
        if mode == DevUiMode::Headless {
            println!("[dev] Interactive UI disabled because the current terminal is not a TTY.");
            return Ok(0);
        }
        tui.attach(&TuiAttachOptions {
            app_root: PathBuf::from(root),
            remote: !crate::bridge::is_loopback_url(&target.server_url),
            server_url: target.server_url,
            initial_input: options.input.clone(),
            name: options.name.clone(),
            headers: target.headers,
            display: display.clone(),
            onboard: options.onboard,
            dev_host: adam_tui::dev_host::DevHost::default(),
        })
        .await?;
        return Ok(0);
    }

    // Installed before the first worker exists, so a signal during the initial build or health
    // wait abandons the start (see below) instead of being lost.
    let mut shutdown = ShutdownSignals::install()?;
    let project = resolve_project(root)?;
    let app_root = PathBuf::from(&project.app_root);
    let name = package_name(&app_root)?;
    let public_bind = resolve_bind(&options)?;

    let package_root = package_root(&app_root);
    let mounted_extensions = extension_watch::discover_mounted_extensions(&package_root);

    let builder_root = app_root.clone();
    let builder_name = name.clone();
    let builder_extensions = mounted_extensions.clone();
    let builder: Box<dyn CandidateBuilder> = Box::new(move || {
        extension_watch::rebuild_with_extension_dist_refresh(&builder_extensions, || {
            cargo_build_package(&builder_root, &builder_name, "adam-dev", true)
        })
    });

    // eve's dev host owns model credentials and serves them to its workers; the broker lives as
    // long as this supervisor.
    let (runtime_artifacts, mut control_commands) = RuntimeArtifactsControl::channel();
    let model_auth =
        model_auth::DevModelAuthBroker::start(&app_root, runtime_artifacts.clone()).await?;
    let mut sandbox_run = sandbox_cleanup::DevSandboxRun::mint(&app_root);
    let mut worker_env = model_auth.worker_env();
    worker_env.push(sandbox_run.worker_env());
    let caller_env = options.worker_env.clone();
    let connection_root = app_root.clone();

    let starting = DevSupervisor::start(app_root.clone(), name.clone(), public_bind, builder, {
        let mut launch = WorkerLaunch::serve_dev();
        // eve's workers inherit `EVE_MODEL_CONNECTION` / `EVE_MODEL_KEY_SOURCE` from the dev
        // host's environment, which its loader re-applies from the saved `/login` connection on
        // every reload; re-read it per spawn so a restarted worker sees the current connection.
        launch.extra_env_fn = Box::new(move |_addr| {
            let mut env = worker_env.clone();
            env.extend(model_auth::model_connection_worker_env(&connection_root));
            env.extend(caller_env.iter().cloned());
            env
        });
        launch
    });
    // eve's dev host returns promptly when signalled during startup: dropping the pending start
    // drops (and so stops) any worker it already spawned, and the initial build is left behind.
    let started = tokio::select! {
        biased;
        () = shutdown.recv() => {
            sandbox_run.finish().await;
            return Ok(0);
        }
        started = starting => started,
    };
    let mut supervisor = match started {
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
    let mut suspension = SourceSuspension::default();

    let extension_sources: Vec<PathBuf> = mounted_extensions
        .iter()
        .map(|extension| extension.source_dir.clone())
        .collect();
    let watch_set = watcher::resolve_watch_set(
        &app_root,
        &package_root,
        cargo_workspace_root(&package_root).as_deref(),
        &extension_sources,
    );
    let (mut batches, _watch_handle) = watcher::watch(watch_set)?;
    let server_url = format!("http://{}", supervisor.public_addr());

    // `--no-ui` skips the TUI bridge entirely (a plain banner + signal wait) rather than
    // delegating to a bridge implementation that, once `adam-tui` is wired in, would otherwise
    // always try to paint a screen.
    if mode == DevUiMode::Headless {
        if !options.no_ui {
            println!("[dev] Interactive UI disabled because the current terminal is not a TTY.");
        }
        println!("[dev] server listening at {server_url}");
        let mut crash_poll = tokio::time::interval(coordinator::CRASH_POLL_INTERVAL);
        loop {
            tokio::select! {
                biased;
                () = shutdown.recv() => break,
                batch = batches.recv() => {
                    let Some(batch) = batch else { break };
                    on_batch(&mut supervisor, &mut suspension, &batch).await;
                }
                Some(command) = control_commands.recv() => {
                    on_control(&mut supervisor, &mut suspension, command).await;
                }
                _ = crash_poll.tick() => {
                    supervisor.restart_if_crashed().await;
                }
            }
        }
        supervisor.shutdown().await;
        sandbox_run.finish().await;
        return Ok(0);
    }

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
    let attach_options = TuiAttachOptions {
        app_root: app_root.clone(),
        server_url,
        initial_input: options.input.clone(),
        name: options
            .name
            .clone()
            .or_else(|| Some(supervisor.package_name().to_string())),
        headers: options.headers.clone(),
        display,
        onboard: options.onboard,
        remote: false,
        dev_host,
    };
    let attach = tui.attach(&attach_options);
    tokio::pin!(attach);

    let mut crash_poll = tokio::time::interval(coordinator::CRASH_POLL_INTERVAL);
    let outcome = loop {
        tokio::select! {
            biased;
            () = shutdown.recv() => break Ok(()),
            result = &mut attach => break result,
            batch = batches.recv() => {
                let Some(batch) = batch else { break Ok(()) };
                on_batch(&mut supervisor, &mut suspension, &batch).await;
            }
            Some(command) = control_commands.recv() => {
                on_control(&mut supervisor, &mut suspension, command).await;
            }
            _ = crash_poll.tick() => {
                supervisor.restart_if_crashed().await;
            }
        }
    };
    supervisor.shutdown().await;
    sandbox_run.finish().await;
    outcome?;
    Ok(0)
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
/// changes deferred under it to the coordinator (see [`runtime_artifacts`] for why).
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

/// The signals that stop `adam dev`: `SIGINT` (Ctrl-C), `SIGTERM` and `SIGHUP` on Unix, Ctrl-C
/// elsewhere. Each one runs the same orderly teardown, which drains the worker's process group.
struct ShutdownSignals {
    #[cfg(unix)]
    signals: Vec<tokio::signal::unix::Signal>,
}

impl ShutdownSignals {
    fn install() -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Ok(Self {
                signals: vec![
                    signal(SignalKind::interrupt())?,
                    signal(SignalKind::terminate())?,
                    signal(SignalKind::hangup())?,
                ],
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    /// Resolves when any of the signals arrives.
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            let waits = self
                .signals
                .iter_mut()
                .map(|signal| Box::pin(async move { signal.recv().await }));
            futures::future::select_all(waits).await;
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}
