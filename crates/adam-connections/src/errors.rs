//! Typed errors for the connection authorization lifecycle (`connections/errors.ts`).
//!
//! The error values themselves live in `adam_protocol` and are wrapped by
//! [`ConnectionAuthError`] in `adam_definitions`; this module owns the constructors and the
//! `err.name`-style guards eve uses to classify them across bundle boundaries.

pub use adam_definitions::connection::ConnectionAuthError;
pub use adam_protocol::{
    ConnectionAuthorizationChallenge, ConnectionAuthorizationFailedError,
    ConnectionAuthorizationRequiredError,
};

/// Options accepted by [`connection_authorization_required`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionAuthorizationRequiredErrorOptions {
    /// Override for the default message.
    pub message: Option<String>,
}

/// Options accepted by [`connection_authorization_failed`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionAuthorizationFailedErrorOptions {
    pub message: Option<String>,
    /// Stable machine-readable code describing why authorization failed.
    pub reason: Option<String>,
    /// Whether the runtime re-prompts the user after this failure. Defaults to `true`.
    pub retryable: Option<bool>,
}

/// `new ConnectionAuthorizationRequiredError(name, options)`.
pub fn connection_authorization_required(
    connection_name: &str,
    options: ConnectionAuthorizationRequiredErrorOptions,
) -> ConnectionAuthError {
    ConnectionAuthError::Required(ConnectionAuthorizationRequiredError::new(
        connection_name,
        options.message,
    ))
}

/// `new ConnectionAuthorizationFailedError(name, options)`.
pub fn connection_authorization_failed(
    connection_name: &str,
    options: ConnectionAuthorizationFailedErrorOptions,
) -> ConnectionAuthError {
    ConnectionAuthError::Failed(ConnectionAuthorizationFailedError::new(
        connection_name,
        options.message,
        options.reason,
        options.retryable,
    ))
}

/// Type guard for [`ConnectionAuthorizationRequiredError`].
pub fn is_connection_authorization_required_error(error: &ConnectionAuthError) -> bool {
    matches!(error, ConnectionAuthError::Required(_))
}

/// Type guard for [`ConnectionAuthorizationFailedError`].
pub fn is_connection_authorization_failed_error(error: &ConnectionAuthError) -> bool {
    matches!(error, ConnectionAuthError::Failed(_))
}

/// The connection name carried by either variant.
pub fn connection_auth_error_name(error: &ConnectionAuthError) -> Option<&str> {
    match error {
        ConnectionAuthError::Required(error) => Some(error.connection_name.as_str()),
        ConnectionAuthError::Failed(error) => Some(error.connection_name.as_str()),
        ConnectionAuthError::Other(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_the_required_message() {
        let error = connection_authorization_required("linear", Default::default());
        assert_eq!(
            error.to_string(),
            "Connection \"linear\" requires authorization."
        );
        assert!(is_connection_authorization_required_error(&error));
        assert!(!is_connection_authorization_failed_error(&error));
        assert_eq!(connection_auth_error_name(&error), Some("linear"));
    }

    #[test]
    fn accepts_a_custom_required_message() {
        let error = connection_authorization_required(
            "linear",
            ConnectionAuthorizationRequiredErrorOptions {
                message: Some("Sign in to Linear.".into()),
            },
        );
        assert_eq!(error.to_string(), "Sign in to Linear.");
    }

    #[test]
    fn defaults_the_failed_message_and_retryable() {
        let error = connection_authorization_failed("notion", Default::default());
        assert_eq!(
            error.to_string(),
            "Connection \"notion\" authorization failed."
        );
        let ConnectionAuthError::Failed(failed) = &error else {
            panic!("failed variant");
        };
        assert!(failed.retryable);
        assert_eq!(failed.reason, None);
        assert!(is_connection_authorization_failed_error(&error));
    }

    #[test]
    fn carries_reason_and_retryable() {
        let error = connection_authorization_failed(
            "notion",
            ConnectionAuthorizationFailedErrorOptions {
                message: Some("Denied.".into()),
                reason: Some("access_denied".into()),
                retryable: Some(false),
            },
        );
        let ConnectionAuthError::Failed(failed) = &error else {
            panic!("failed variant");
        };
        assert_eq!(failed.message, "Denied.");
        assert_eq!(failed.reason.as_deref(), Some("access_denied"));
        assert!(!failed.retryable);
    }
}
