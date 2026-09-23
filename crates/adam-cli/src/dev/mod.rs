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
//!   model credentials and every worker reads the current one over the loopback control plane.

pub mod classify;
pub mod clock;
pub mod coordinator;
pub mod debounce;
pub mod model_auth;
pub mod proxy;
pub mod watcher;
pub mod worker;

use std::net::SocketAddr;
use std::path::PathBuf;

use coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};

use crate::bridge::{SetupBridge, TuiAttachOptions, TuiBridge};
use crate::project::{
    cargo_build_package, cargo_workspace_root, package_name, package_root, resolve_project,
};

/// `adam dev [url]` options (`DevelopmentCliOptions`): the render-mode flags are threaded through
/// to [`TuiBridge`] via [`resolve_tui_display_options`], mirroring eve's
/// `resolveTuiDisplayOptions`.
#[derive(Clone, Debug, Default)]
pub struct DevOptions {
    pub url: Option<String>,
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
    if let Some(url) = &options.url {
        tui.attach(&TuiAttachOptions {
            app_root: PathBuf::from(root),
            server_url: url.clone(),
            initial_input: options.input.clone(),
            name: options.name.clone(),
            headers: options.headers.clone(),
            display: display.clone(),
            onboard: options.onboard,
            remote: !crate::bridge::is_loopback_url(url),
        })
        .await?;
        return Ok(0);
    }

    // Installed before the first worker exists, so a signal during the initial build is held
    // until the supervisor can drain what it started rather than killing it mid-spawn.
    let mut shutdown = ShutdownSignals::install()?;
    let project = resolve_project(root)?;
    let app_root = PathBuf::from(&project.app_root);
    let name = package_name(&app_root)?;
    let public_bind = resolve_bind(&options)?;

    let builder_root = app_root.clone();
    let builder_name = name.clone();
    let builder: Box<dyn CandidateBuilder> =
        Box::new(move || cargo_build_package(&builder_root, &builder_name, "adam-dev", true));

    // eve's dev host owns model credentials and serves them to its workers; the broker lives as
    // long as this supervisor.
    let model_auth = model_auth::DevModelAuthBroker::start(&app_root).await?;
    let mut worker_env = model_auth.worker_env();
    worker_env.extend(options.worker_env.clone());

    let mut supervisor =
        DevSupervisor::start(app_root.clone(), name.clone(), public_bind, builder, {
            let mut launch = WorkerLaunch::serve_dev();
            launch.extra_env_fn = Box::new(move |_addr| worker_env.clone());
            launch
        })
        .await?;

    let package_root = package_root(&app_root);
    let watch_set = watcher::resolve_watch_set(
        &app_root,
        &package_root,
        cargo_workspace_root(&package_root).as_deref(),
    );
    let (mut batches, _watch_handle) = watcher::watch(watch_set)?;
    let server_url = format!("http://{}", supervisor.public_addr());

    // `--no-ui` skips the TUI bridge entirely (a plain banner + signal wait) rather than
    // delegating to a bridge implementation that, once `adam-tui` is wired in, would otherwise
    // always try to paint a screen.
    if options.no_ui {
        println!("[dev] server listening at {server_url}");
        loop {
            tokio::select! {
                biased;
                () = shutdown.recv() => break,
                batch = batches.recv() => {
                    let Some(batch) = batch else { break };
                    supervisor.handle_batch(&batch).await;
                }
            }
        }
        supervisor.shutdown().await;
        return Ok(0);
    }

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
    };
    let attach = tui.attach(&attach_options);
    tokio::pin!(attach);

    let outcome = loop {
        tokio::select! {
            biased;
            () = shutdown.recv() => break Ok(()),
            result = &mut attach => break result,
            batch = batches.recv() => {
                let Some(batch) = batch else { break Ok(()) };
                supervisor.handle_batch(&batch).await;
            }
        }
    };
    supervisor.shutdown().await;
    outcome?;
    Ok(0)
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
