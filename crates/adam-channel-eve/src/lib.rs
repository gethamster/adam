//! `adam-channel-eve`: the default eve HTTP channel (`eve-channel/*`, `public/channels/eve.ts`).
//!
//! [`eve_channel`] builds a `define_channel` instance serving the built-in `/eve/v1` routes:
//! `GET` inspects the agent, `POST` creates a session, id-addressed `POST` routes deliver
//! follow-ups and controls, and `GET .../stream` streams a session's NDJSON event feed. Every
//! route runs the configured auth through `route_auth` before dispatching.
//!
//! Framework routes owned by later subsystems (connection callbacks, activity, session
//! callbacks, task input, workflow webhooks) are dispatched through the
//! [`FrameworkRouteHandlers`] extension the host attaches to route args, mirroring how eve reads
//! its route session creator from the dispatch context.

// Stream heartbeats and leases are host-side timers on an HTTP response; they never run inside
// a workflow body.
#![allow(
    clippy::disallowed_methods,
    clippy::result_large_err,
    clippy::large_enum_variant
)]

pub mod activity_observer_request;
pub mod audience;
pub mod channel;
pub mod create_request;
mod descendant_stream;
pub mod framework_routes;
pub mod host_context;
pub mod request;
mod studio_identity;
pub mod support;
pub mod types;

pub use activity_observer_request::*;
pub use audience::*;
pub use channel::*;
pub use create_request::*;
pub use framework_routes::*;
pub use host_context::*;
pub use request::*;
pub use support::*;
pub use types::*;

pub type BoxError = adam_channel::BoxError;

mod workflow_responder;
