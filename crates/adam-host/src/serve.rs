//! Top-level entry points (`internal/nitro/host/{start-production-server,start-development-server}.ts`,
//! narrowed to the request-serving half — see the crate docs for what stays with `adam-build`
//! and the later `adam dev` supervisor instead).

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use tower_http::trace::TraceLayer;

use crate::BoxError;
use crate::config::HostConfig;
use crate::cron::CronScheduler;
use crate::dispatch::mount;
use crate::drain::{drain_after, shutdown_signal};
use crate::state::AppState;

/// Resolves `config` into a router, for embedding inside a larger axum/tower app
/// (`adam-axum`'s job — this is the piece it wraps). Loading the compiled bundle is inherently
/// fallible I/O (a disk-backed dev source, a missing manifest), so unlike the plan's rough
/// sketch this returns a `Result` rather than an infallible `Router`.
pub async fn build_router(config: HostConfig) -> Result<Router, BoxError> {
    let state = AppState::build(config).await?;
    Ok(mount(state).layer(TraceLayer::new_for_http()))
}

/// Builds the state and router together, for callers (tests, [`serve`]) that also need the
/// cron scheduler, the bind address, or other pieces [`AppState`] carries.
pub async fn build(config: HostConfig) -> Result<(Arc<AppState>, Router), BoxError> {
    let state = AppState::build(config).await?;
    let router = mount(state.clone()).layer(TraceLayer::new_for_http());
    Ok((state, router))
}

/// Runs the host until a shutdown signal (Ctrl-C or `SIGTERM`) arrives, then drains in-flight
/// work before returning.
///
/// Starts the workflow worker (when [`HostConfig::engine`] is set) and the in-process cron
/// scheduler before accepting connections, and stops both — in that order, after the HTTP
/// listener has already stopped taking new connections — during drain.
pub async fn serve(config: HostConfig) -> Result<(), BoxError> {
    let bind_addr = config.bind_addr;
    let (state, router) = build(config).await?;
    crate::schedule_collections::ScheduleConsumers::validate(&state)?;
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;

    let worker = state
        .config
        .engine
        .as_ref()
        .map(|engine| engine.spawn_worker());
    let sweeper = state.config.engine.as_ref().and_then(|engine| {
        state
            .config
            .sweeper_interval
            .map(|interval| engine.run_sweeper(interval, state.config.sweeper_batch_limit))
    });
    let cron = match CronScheduler::start(state.clone()) {
        Ok(cron) => Some(cron),
        Err(error) => {
            tracing::warn!(%error, "failed to start the cron scheduler");
            None
        }
    };
    let schedule_consumers = crate::schedule_collections::ScheduleConsumers::start(state.clone())?;

    let local_addr = listener.local_addr().unwrap_or(bind_addr);
    tracing::info!(%bind_addr, "adam-host listening");
    set_local_base_url_env(local_addr);
    let make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    let serve_future = async {
        if let Err(error) = axum::serve(listener, make_service)
            .with_graceful_shutdown(shutdown_signal())
            .await
        {
            tracing::error!(%error, "server error");
        }
    };
    drain_after(
        state,
        cron,
        Some(schedule_consumers),
        worker,
        sweeper,
        serve_future,
    )
    .await;
    Ok(())
}

/// Env var a running tool reads to discover the base URL of the server it is executing inside
/// (`adam-evals/src/spawn.rs`'s `ADAM_LOCAL_BASE_URL_ENV`; eve's tools read the Vercel-deployment
/// `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL` env vars for the same purpose). Left untouched when
/// already set — a spawner (like `adam-evals`) that already knows the bound address before
/// starting this process takes precedence.
const LOCAL_BASE_URL_ENV: &str = "ADAM_LOCAL_BASE_URL";

fn set_local_base_url_env(local_addr: SocketAddr) {
    if std::env::var_os(LOCAL_BASE_URL_ENV).is_some() {
        return;
    }
    // A wildcard bind address (`0.0.0.0`/`::`) is not itself reachable; a tool recursing into
    // this same server needs the loopback address instead.
    let host = if local_addr.ip().is_unspecified() {
        if local_addr.is_ipv6() {
            "::1".to_string()
        } else {
            "127.0.0.1".to_string()
        }
    } else {
        local_addr.ip().to_string()
    };
    let url = if local_addr.is_ipv6() {
        format!("http://[{host}]:{}", local_addr.port())
    } else {
        format!("http://{host}:{}", local_addr.port())
    };
    // Safety: this runs once, synchronously, before the server starts accepting connections and
    // before any other thread in this process could be reading the environment concurrently.
    unsafe {
        std::env::set_var(LOCAL_BASE_URL_ENV, url);
    }
}
