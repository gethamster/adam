//! Model authentication (`internal/model-auth/**` and `public/models/openai/chatgpt/**`).
//!
//! - [`ranking`]: `resolveGatewayCredential`, the gateway credential precedence authority.
//! - [`store`]: the machine secret store seam (`readModelSecret`/`writeModelSecret`), the
//!   refresh-only Vercel session and the default-connection preference.
//! - [`api_key`], [`vercel`], [`vercel_cli`], [`gateway_credential`]: resolving the credential a
//!   selected connection names (`resolveModelApiKey`, `resolveGatewayModelCredential`).
//! - [`protocol`], [`broker_client`], [`broker_server`]: the development model-auth broker. Under
//!   `adam dev` the supervisor owns every credential and each worker reads the current one over
//!   the authenticated loopback control plane, so `/login` takes effect without a restart.
//! - [`chatgpt`]: the ChatGPT subscription token broker (Codex app-server first, adam-owned
//!   credentials only when the `codex` binary is missing) and its sign-in state.
//! - [`transport`]: how provider clients apply a brokered credential at call time.
//! - [`available_models`]: the model catalogs `/login` and the model picker list.
//! - [`vercel_team`]: the Vercel team slug the dev status line shows for a Vercel connection.
//!
//! Credentials never reach logs: every credential-carrying type redacts its `Debug` form and every
//! error message is fixed text that never interpolates a provider response or a token.

pub mod api_key;
pub mod available_models;
pub mod broker_client;
pub mod broker_server;
pub mod chatgpt;
pub mod env;
pub mod gateway_credential;
pub mod http_json;
pub(crate) mod lock;
pub mod protocol;
pub mod ranking;
pub mod store;
pub mod transport;
pub mod vercel;
pub mod vercel_cli;
pub mod vercel_team;

pub use env::ModelAuthEnv;
pub use protocol::*;
pub use ranking::*;

use crate::error::ModelError;

/// A model-auth failure. Every message is safe to show a user: none carries a token or a raw
/// provider response.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ModelAuthError {
    /// A stored or refreshed ChatGPT session must be replaced by a new sign-in
    /// (`ChatGptSignInRequiredError`).
    #[error(
        "ChatGPT subscription login expired or was revoked. {}",
        chatgpt::oauth::CHATGPT_LOGIN_HINT
    )]
    ChatGptSignInRequired,
    /// No ChatGPT session exists (`ChatGptSignedOutError`).
    #[error("{0}")]
    ChatGptSignedOut(String),
    /// The `codex` executable cannot be found (`CodexBinaryNotFoundError`).
    #[error("The `codex` CLI was not found.")]
    CodexBinaryNotFound,
    /// The caller cancelled the lookup.
    #[error("{0}")]
    Aborted(String),
    /// Any other actionable failure.
    #[error("{0}")]
    Message(String),
}

impl ModelAuthError {
    /// A plain actionable failure.
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

impl From<ModelAuthError> for ModelError {
    fn from(error: ModelAuthError) -> Self {
        match error {
            ModelAuthError::Aborted(_) => ModelError::Aborted,
            other => ModelError::Config(other.to_string()),
        }
    }
}

/// Result alias for model-auth operations.
pub type ModelAuthResult<T> = Result<T, ModelAuthError>;

pub mod host_source;
