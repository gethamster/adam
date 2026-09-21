//! Resolves a [`HostConfig`] into a plain [`axum::Router`], the piece an embedding app nests or
//! wraps. This is a thin pass-through over [`adam_host::build_router`] / [`adam_host::build`]: all
//! the actual route composition (reserved `/eve/v1/*`, the channel route plan, CORS preflight, WS
//! upgrades, cron, dev routes) already happens there. eve's framework adapters had no equivalent
//! of this function — see the crate docs for why.

use adam_host::HostConfig;
use adam_host::state::AppState;
use axum::Router;
use std::sync::Arc;

/// Error type shared with [`adam_host`].
pub type BoxError = adam_host::BoxError;

/// Resolves `config` into a router ready to [`crate::nest_at`] or wrap with
/// [`crate::into_tower_service`] inside a larger axum/tower application.
///
/// This does not start a listener or the workflow worker/cron scheduler — those stay owned by
/// the embedding app (or by [`adam_host::serve()`] for a standalone deployment). Call it once at
/// startup; the returned [`Router`] is `Clone` and cheap to share.
pub async fn router(config: HostConfig) -> Result<Router, BoxError> {
    adam_host::build_router(config).await
}

/// Like [`router`], but also returns the shared [`AppState`] for callers that need it directly
/// (for example to drive [`adam_host::drain::drain_after`] themselves instead of using
/// [`adam_host::serve()`]).
pub async fn build(config: HostConfig) -> Result<(Arc<AppState>, Router), BoxError> {
    adam_host::build(config).await
}
