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
//! - `ADAM_GENERATION` handoff so `dev:<generation>` deployment ids advance across swaps.

pub mod classify;
pub mod clock;
pub mod coordinator;
pub mod debounce;
pub mod proxy;
pub mod watcher;
pub mod worker;

use std::net::SocketAddr;
use std::path::PathBuf;

use coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};

use crate::bridge::{SetupBridge, TuiAttachOptions, TuiBridge};
use crate::project::{cargo_build_package, package_name, resolve_project};

/// `adam dev [url]` options (`DevelopmentCliOptions`, trimmed to what a plain-terminal bridge and
/// this crate's own supervisor act on; the render-mode flags are accepted and threaded through to
/// [`TuiBridge`] for when a real TUI is wired in, but the plain bridge ignores them).
#[derive(Clone, Debug, Default)]
pub struct DevOptions {
    pub url: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub headers: Vec<(String, String)>,
    pub no_ui: bool,
    pub name: Option<String>,
    pub input: Option<String>,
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
    if let Some(url) = &options.url {
        tui.attach(&TuiAttachOptions {
            app_root: PathBuf::from(root),
            server_url: url.clone(),
            initial_input: options.input.clone(),
            name: options.name.clone(),
            headers: options.headers.clone(),
        })
        .await?;
        return Ok(0);
    }

    let project = resolve_project(root)?;
    let app_root = PathBuf::from(&project.app_root);
    let name = package_name(&app_root)?;
    let public_bind = resolve_bind(&options)?;

    let builder_root = app_root.clone();
    let builder_name = name.clone();
    let builder: Box<dyn CandidateBuilder> =
        Box::new(move || cargo_build_package(&builder_root, &builder_name, "adam-dev", true));

    let mut supervisor = DevSupervisor::start(
        app_root.clone(),
        name.clone(),
        public_bind,
        builder,
        WorkerLaunch::serve_dev(),
    )
    .await?;

    let (mut batches, _watch_handle) = watcher::watch(&app_root)?;
    let server_url = format!("http://{}", supervisor.public_addr());

    // `--no-ui` skips the TUI bridge entirely (a plain banner + Ctrl-C wait) rather than
    // delegating to a bridge implementation that, once `adam-tui` is wired in, would otherwise
    // always try to paint a screen.
    if options.no_ui {
        println!("[dev] server listening at {server_url}");
        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);
        loop {
            tokio::select! {
                biased;
                _ = &mut ctrl_c => break,
                batch = batches.recv() => {
                    let Some(batch) = batch else { break };
                    supervisor.handle_batch(&batch).await;
                }
            }
        }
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
    };
    let attach = tui.attach(&attach_options);
    tokio::pin!(attach);

    loop {
        tokio::select! {
            biased;
            result = &mut attach => {
                result?;
                break;
            }
            batch = batches.recv() => {
                let Some(batch) = batch else { break };
                supervisor.handle_batch(&batch).await;
            }
        }
    }
    Ok(0)
}
