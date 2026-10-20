//! Broker error type and its projection onto the connection authorization lifecycle.

use adam_definitions::connection::ConnectionAuthError;

/// Everything the broker can fail at.
#[derive(Debug, thiserror::Error)]
pub enum OAuthError {
    #[error("OAuth discovery failed: {0}")]
    Discovery(String),
    #[error(
        "OAuth authorization server does not match the pinned issuer (expected {expected}, received {actual})"
    )]
    AuthorizationServerMismatch { expected: String, actual: String },
    #[error("Dynamic client registration failed: {0}")]
    Registration(String),
    #[error("OAuth token exchange failed: {0}")]
    Token(String),
    #[error("The authorization callback carried no pending request (state \"{0}\").")]
    UnknownState(String),
    #[error("The authorization request expired before the callback arrived.")]
    Expired,
    #[error("The identity provider reported \"{error}\"{}.", .description.as_ref().map(|d| format!(": {d}")).unwrap_or_default())]
    Provider {
        error: String,
        description: Option<String>,
    },
    #[error("Token vault error: {0}")]
    Vault(String),
    #[error("The device authorization is still pending.")]
    AuthorizationPending,
    #[error("The device authorization was declined.")]
    AccessDenied,
    #[error("{0}")]
    Other(String),
}

impl OAuthError {
    /// A stable machine-readable reason for `authorization.completed`.
    pub fn reason(&self) -> &'static str {
        match self {
            OAuthError::Discovery(_) => "discovery_failed",
            OAuthError::AuthorizationServerMismatch { .. } => "authorization_server_mismatch",
            OAuthError::Registration(_) => "registration_failed",
            OAuthError::Token(_) => "invalid_grant",
            OAuthError::UnknownState(_) => "unknown_state",
            OAuthError::Expired => "authorization_expired",
            OAuthError::Provider { .. } => "provider_error",
            OAuthError::Vault(_) => "vault_error",
            OAuthError::AuthorizationPending => "authorization_pending",
            OAuthError::AccessDenied => "access_denied",
            OAuthError::Other(_) => "authorization_failed",
        }
    }

    /// Whether re-running the grant could succeed.
    pub fn retryable(&self) -> bool {
        !matches!(
            self,
            OAuthError::AccessDenied
                | OAuthError::Provider { .. }
                | OAuthError::AuthorizationServerMismatch { .. }
        )
    }

    /// Projects the failure onto the connection authorization lifecycle.
    pub fn into_connection_auth_error(self, connection_name: &str) -> ConnectionAuthError {
        let reason = self.reason().to_string();
        let retryable = self.retryable();
        ConnectionAuthError::Failed(adam_protocol::ConnectionAuthorizationFailedError::new(
            connection_name,
            Some(self.to_string()),
            Some(reason),
            Some(retryable),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_a_declined_device_authorization_to_a_terminal_failure() {
        let error = OAuthError::AccessDenied.into_connection_auth_error("notion");
        let ConnectionAuthError::Failed(failed) = error else {
            panic!("failed variant");
        };
        assert_eq!(failed.reason.as_deref(), Some("access_denied"));
        assert!(!failed.retryable);
        assert_eq!(failed.connection_name, "notion");
    }

    #[test]
    fn maps_a_token_exchange_failure_to_a_retryable_failure() {
        let error = OAuthError::Token("bad code".into()).into_connection_auth_error("notion");
        let ConnectionAuthError::Failed(failed) = error else {
            panic!("failed variant");
        };
        assert_eq!(failed.reason.as_deref(), Some("invalid_grant"));
        assert!(failed.retryable);
        assert!(failed.message.contains("bad code"));
    }

    #[test]
    fn renders_a_provider_error_with_its_description() {
        let error = OAuthError::Provider {
            error: "access_denied".into(),
            description: Some("The user declined".into()),
        };
        assert_eq!(
            error.to_string(),
            "The identity provider reported \"access_denied\": The user declined."
        );
    }
}
