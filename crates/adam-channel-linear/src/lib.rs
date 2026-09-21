//! `adam-channel-linear`: the Linear channel (eve `public/channels/linear/*`).
//!
//! [`linear_channel()`] builds a `define_channel` instance serving Linear's Agent Session webhook
//! route: HMAC-SHA256 signature verification, a GraphQL client for Linear's Agent Session /
//! Agent Activity API, issue/comment agent-session creation, the trusted-upload image proxy, and
//! Linear-native HITL (elicitation + `select` signals).
//!
//! Wire names stay `eve`: the channel kind hint (`"linear"`), the default webhook route path
//! (`LINEAR_CHANNEL_DEFAULT_ROUTE`, copied verbatim from eve's `constants.ts`), the
//! `agent-session:<id>` continuation token format, and the `<linear_context>` context block are
//! all copied byte-for-byte from eve so durable state written by existing eve deployments
//! rehydrates unchanged.
//!
//! Every module here ports exactly one eve `public/channels/linear/*.ts` file (see each module's
//! doc comment for the mapping), plus two adam-only additions required by
//! `clippy.toml`'s `disallowed-methods` policy: [`clock`], the wall-clock seam standing in for
//! eve's direct `Date.now()` calls in `verify.ts`, and [`mod@env`], the process-environment seam
//! standing in for eve's direct `process.env.*` reads in `auth.ts`.

// `LinearAgentActivityContent`/`LinearInboundEvent` are `T | Response`-shaped unions ported
// as-is from eve, and the GraphQL response-normalization helpers in `api.rs` intentionally take
// permissive `&serde_json::Value` shapes (mirroring eve's `isObject` guards over untrusted
// upstream JSON) rather than narrow generic bounds.
#![allow(
    clippy::type_complexity,
    clippy::result_large_err,
    clippy::large_enum_variant
)]

pub mod api;
pub mod auth;
pub mod clock;
pub mod constants;
pub mod defaults;
pub mod env;
pub mod hitl;
pub mod inbound;
pub mod inbound_images;
pub mod linear_channel;
pub mod verify;

pub use api::*;
pub use auth::*;
pub use clock::*;
pub use constants::*;
pub use defaults::*;
pub use env::*;
pub use hitl::*;
pub use inbound::*;
pub use inbound_images::*;
pub use linear_channel::*;
pub use verify::*;

pub type BoxError = adam_channel::BoxError;
pub type BoxFuture<'a, T> = adam_channel::BoxFuture<'a, T>;
