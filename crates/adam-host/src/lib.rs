//! `adam-host`: the axum HTTP host (eve `internal/nitro/*`, `eve-channel/*` wiring).
//!
//! eve's host is Nitro (a Vite/Rollup-based bundler + H3 server) driving a build-time-generated
//! virtual module graph: `internal/nitro/host/*` configures the bundler and dev watcher,
//! `internal/nitro/routes/*` are the request handlers the bundler wires in. adam has no bundler —
//! agents are ordinary cargo crates — so this crate is the runtime half only: it takes an already
//! *resolved* agent graph (`adam-runtime`) and a live [`adam_channel::Runtime`] and serves them
//! over axum. The eve files that only exist to configure Rollup/Vite/Nitro/Vercel build output
//! (`nitro-bundler-config.ts`, the `*-plugin.ts` files, `dev-runner.ts`, `build-application.ts`,
//! `vercel-build-output-config.ts`, `extension-*` distribution, and the whole dev rebuild-worker
//! supervisor) have no adam counterpart here: `adam-build`/`adam-macros` do that job at
//! `cargo build` time, and the `adam dev` supervisor (a later crate) owns process swap-on-rebuild.
//! What *does* port 1:1 is the request-serving surface:
//!
//! | eve source | adam module |
//! |---|---|
//! | `internal/nitro/routes/index.ts` (home page) | [`home`] |
//! | `internal/nitro/routes/info.ts`, `routes/agent-info/*` | [`agent_info`] |
//! | `internal/nitro/routes/channel-dispatch.ts`, `routes/channel-route-context.ts`, `host/application-route-registry.ts` | [`dispatch`] |
//! | `internal/nitro/host/channel-routes.ts` (CORS preflight derivation) | [`cors`] |
//! | `internal/nitro/host/cron-handler-route.ts`, `host/schedule-task-routes.ts`, `routes/schedule-task.ts` | [`cron`] |
//! | `internal/nitro/routes/dev-runtime-artifacts.ts`, `routes/dev-schedule-dispatch.ts` | [`dev_routes`] |
//! | `internal/nitro/host/drained-nitro-dev-server.ts` (drain) | [`drain`] |
//! | `internal/nitro/host/{start-production-server,start-development-server}.ts` | [`serve()`], [`build_router`] |
//! | `internal/vercel/build-agent-workspace.ts` routes, `build-multi-agent-landing-page.ts` | [`workspace_gateway`] |
//! | WebSocket peers (`eve-channel`'s `ws()` routes, `channel/routes.ts` `WebSocketPeer`) | [`websocket`] |
//!
//! The eve channel's own routes (`/eve/v1/session`, `/stream`, ...) and its leased NDJSON
//! streaming are **not** reimplemented here — they already exist as real `RouteHandler`s on the
//! resolved `channels/eve` node (`adam-channel-eve`), reached through the ordinary compiled
//! channel route plan like any other channel. This crate only supplies the host-side plumbing
//! those handlers read out of [`adam_channel::routes::RouteHandlerArgs::extensions`]: `from` /
//! `resolve_session` / `attach_session` / `to`, the [`adam_channel::route_context::RouteSessionCreator`],
//! [`adam_channel::route_context::AgentInfoRouteResponse`], and the
//! [`adam_channel_eve::FrameworkRouteHandlers`] extension point (left empty until the crates that
//! own connections/subagents/activity exist).

// A live HTTP host legitimately reads wall-clock time and randomness outside of any workflow
// step: request ids, axum's own timers, graceful-drain deadlines and the cron scheduler's sleep
// loop. Workflow bodies never call into this crate's code paths.
//
// `result_large_err` matches `adam-channel`'s own allow: `ChannelResponse` (the early-return
// error half of every `T | Response` union this host converts at the axum boundary) is large by
// design, and every early return already owns one rather than allocating a fresh box.
#![allow(
    clippy::disallowed_methods,
    clippy::type_complexity,
    clippy::result_large_err
)]

pub mod agent_info;
pub mod bridge;
pub mod config;
pub mod cors;
pub mod cron;
pub mod dev_routes;
pub mod dispatch;
pub mod drain;
pub mod home;
pub mod invocation_runs;
pub mod path_pattern;
pub mod request_tracing;
pub mod schedule_collections;
pub mod serve;
pub mod state;
pub mod static_bundle;
pub mod websocket;
pub mod workspace_gateway;

pub use config::*;
pub use serve::*;

/// Error type used across the host surface.
pub type BoxError = adam_definitions::BoxError;
