//! Connection authorization wire types and errors (`connections/errors.ts`).

use serde::{Deserialize, Serialize};

/// User-facing authorization challenge payload.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionAuthorizationChallenge {
    /// URL the user should visit: redirect target, device-code verification URL, or QR source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Short code to display alongside `url` (device code flow).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_code: Option<String>,
    /// ISO timestamp at which the authorization opportunity expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    /// Human-readable call to action when no `url` is available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Human-readable provider name for sign-in UI; presentation only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

/// Raised from a connection's `get_token` when authorization must be completed first.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ConnectionAuthorizationRequiredError {
    pub connection_name: String,
    pub message: String,
}

impl ConnectionAuthorizationRequiredError {
    pub const NAME: &'static str = "ConnectionAuthorizationRequiredError";

    pub fn new(connection_name: impl Into<String>, message: Option<String>) -> Self {
        let connection_name = connection_name.into();
        let message = message
            .unwrap_or_else(|| format!("Connection \"{connection_name}\" requires authorization."));
        Self {
            connection_name,
            message,
        }
    }
}

/// Raised when a connection's authorization fails. Retryable by default.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ConnectionAuthorizationFailedError {
    pub connection_name: String,
    pub message: String,
    /// Stable machine-readable reason (e.g. `access_denied`, `invalid_grant`, `principal_required`).
    pub reason: Option<String>,
    pub retryable: bool,
}

impl ConnectionAuthorizationFailedError {
    pub const NAME: &'static str = "ConnectionAuthorizationFailedError";

    pub fn new(
        connection_name: impl Into<String>,
        message: Option<String>,
        reason: Option<String>,
        retryable: Option<bool>,
    ) -> Self {
        let connection_name = connection_name.into();
        let message = message
            .unwrap_or_else(|| format!("Connection \"{connection_name}\" authorization failed."));
        Self {
            connection_name,
            message,
            reason,
            retryable: retryable.unwrap_or(true),
        }
    }
}
