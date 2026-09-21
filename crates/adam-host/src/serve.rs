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

    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    tracing::info!(%bind_addr, "adam-host listening");
    let make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    let serve_future = async {
        if let Err(error) = axum::serve(listener, make_service)
            .with_graceful_shutdown(shutdown_signal())
            .await
        {
            tracing::error!(%error, "server error");
        }
    };
    drain_after(state, cron, worker, sweeper, serve_future).await;
    Ok(())
}
