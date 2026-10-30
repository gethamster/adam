//! `adam-oauth`: the OAuth broker that replaces Vercel Connect (plan decision 11).
//!
//! The broker owns one stable redirect — `<public_url>/eve/v1/oauth/callback` — and a
//! `state`-indexed pending table that bridges it to eve's per-attempt hook route
//! (`/eve/v1/connections/:name/callback/:attemptId/:token`). Around that sit PKCE, RFC 9728 /
//! RFC 8414 / RFC 7591 discovery and dynamic client registration for MCP servers, an encrypted
//! SQLite token vault keyed by session principal, single-flight refresh, and the device-code
//! flow for inputs with no browser.
//!
//! The broker is a plain library: the route pieces are functions that `adam-host` mounts, and
//! the clock, HTTP client and vault secret are injected.

// The broker is an I/O crate: it drives real HTTP and owns the wall-clock expiry comparisons the
// workflow-body determinism rules forbid inside a workflow body.
#![allow(clippy::disallowed_methods, clippy::type_complexity)]

pub mod broker;
mod broker_config;
mod broker_tokens;
pub mod channel_credentials;
pub mod clock;
pub mod db;
pub mod device_code;
pub mod discovery;
pub mod error;
pub mod http_client;
mod oidc_metadata;
pub mod pending;
pub mod pkce;
pub mod private_file;
pub mod provider;
pub mod refresh;
pub mod registration;
pub mod remote;
pub mod routes;
mod target_policy;
pub mod vault;

pub use broker::{BrokerConfig, OAuthBroker, ProviderEndpoints};
pub use clock::{Clock, FixedClock, SystemClock};
pub use db::{OAuthPool, open_database, open_in_memory};
pub use error::OAuthError;
pub use pending::{PendingAuthorization, PendingStore};
pub use provider::{ProviderDefaults, provider_defaults};
pub use remote::RemoteStore;
pub use routes::{
    OAUTH_CALLBACK_ROUTE_PATH, OAuthCallbackResponse, handle_oauth_callback,
    oauth_callback_redirect_uri,
};
pub use vault::{AuthorizationServerBinding, StoredToken, TokenVault, VaultKey};

pub use http_client::{OAuthHttpClient, OAuthHttpError};
