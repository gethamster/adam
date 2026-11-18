//! `adam-channel-github`: the GitHub App channel (eve `public/channels/github/*`).
//!
//! [`github_channel::github_channel`] builds a `define_channel` instance serving GitHub App
//! webhooks at [`constants::GITHUB_CHANNEL_DEFAULT_ROUTE`]: issue/PR timeline comments and inline
//! review comments dispatch by default when they `@mention` the bot, and `issues` / `pull_request`
//! / `check_suite` / `check_run` / `workflow_run` events dispatch when the matching opt-in handler
//! is configured. Every module here ports exactly one eve `github/*.ts` file — see each module's
//! doc comment for the mapping.

// GitHub App JWTs are minted with `iat`/`exp` derived from the injected `Clock` seam
// (`crate::clock`), never from a bare `SystemTime::now()`/`Instant::now()` call outside that
// module, so `disallowed_methods` stays enabled crate-wide; installation-token HTTP calls use
// `reqwest` directly rather than a boxed trait object, which needs the larger closure/future
// types clippy flags as "complex".
#![allow(clippy::type_complexity)]

pub mod api;
pub mod auth;
pub mod binding;
pub mod checkout;
pub mod clock;
pub mod constants;
pub mod credential_lock;
pub mod defaults;
pub mod dispatch;
pub mod env;
pub mod github_channel;
pub mod inbound;
pub mod inbound_types;
mod installation_scope;
pub mod limits;
pub mod pr_context;
pub mod state;
pub mod verify;

pub use api::*;
pub use auth::*;
pub use binding::*;
pub use checkout::*;
pub use clock::*;
pub use constants::*;
pub use defaults::*;
pub use dispatch::*;
pub use env::*;
pub use github_channel::*;
pub use inbound::*;
pub use inbound_types::*;
pub use limits::*;
pub use pr_context::*;
pub use state::*;
pub use verify::*;

pub type BoxError = adam_channel::BoxError;
pub type BoxFuture<'a, T> = adam_channel::BoxFuture<'a, T>;
