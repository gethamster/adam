//! `adam-channel-auth`: route-level HTTP authentication primitives
//! (`public/channels/auth.ts`, `channel/auth/*`).
//!
//! Strategy helpers return an [`AuthFn`] for route factories. Verifier helpers are lower-level
//! functions for custom route handlers.

// Wall-clock reads are the JWT `exp`/`nbf` checks and the JWKS refresh cooldown; both are
// inherently I/O-facing and never run inside a workflow body.
#![allow(
    clippy::disallowed_methods,
    clippy::result_large_err,
    clippy::large_enum_variant
)]

pub mod auth;
pub mod dev_environment;
pub mod http_basic;
pub mod jwt;
pub mod oidc;
pub mod token_claims;
pub mod types;
pub mod vercel_oidc_project;

pub use auth::*;
pub use dev_environment::*;
pub use http_basic::*;
pub use jwt::*;
pub use oidc::*;
pub use token_claims::*;
pub use types::*;
pub use vercel_oidc_project::*;

pub use adam_channel::ip_allow_list::{
    RuntimeIpAllowList, create_runtime_ip_allow_list, is_runtime_ip_allowed,
};

/// Error type used across the auth surface.
pub type BoxError = adam_channel::BoxError;
