//! Model-call errors and the transient/terminal classification the harness retries on.

use adam_protocol::JsonValue;

#[derive(Debug, thiserror::Error)]
pub enum ModelError {
    /// A trusted runtime refused admission before calling the model.
    ///
    /// `reason` is a machine reason code, not permission to display provider text.
    /// `message` is diagnostic text supplied by the embedding application, preserved
    /// unchanged for existing error readers.
    /// `retryable` describes whether a later request may succeed; it never authorizes
    /// an automatic retry.
    #[error("{message}")]
    AdmissionRefused {
        reason: String,
        message: String,
        retryable: bool,
    },
    /// The provider answered with a non-success status.
    #[error("{provider} API error ({status}): {message}")]
    ApiCall {
        provider: String,
        status: u16,
        message: String,
        /// Raw response body, truncated to 1000 characters.
        body: String,
        /// Structured error body when the provider returned JSON.
        data: Option<JsonValue>,
        /// Origin-specific retry decision; absent preserves the legacy status/data policy.
        /// This runtime error metadata is not part of any serialized wire format.
        retryable: Option<bool>,
    },
    #[error("network error talking to {provider}: {message}")]
    Network { provider: String, message: String },
    #[error("could not parse {provider} response: {message}")]
    Parse { provider: String, message: String },
    #[error("model call aborted")]
    Aborted,
    /// Missing keys, unknown providers, unsupported request shapes.
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Other(String),
}

impl ModelError {
    pub fn config(message: impl Into<String>) -> Self {
        ModelError::Config(message.into())
    }
    pub fn other(message: impl Into<String>) -> Self {
        ModelError::Other(message.into())
    }
    pub fn status_code(&self) -> Option<u16> {
        match self {
            ModelError::ApiCall { status, .. } => Some(*status),
            _ => None,
        }
    }
    /// Throttles, overloads and transport failures are worth retrying.
    pub fn is_retryable(&self) -> bool {
        match self {
            ModelError::AdmissionRefused { .. } => false,
            ModelError::ApiCall {
                retryable: Some(retryable),
                ..
            } => *retryable,
            ModelError::ApiCall { status, data, .. } => {
                let stream = data.as_ref().filter(|value| {
                    matches!(value["type"].as_str(), Some("error" | "response.failed"))
                });
                let quota_exhausted = stream.is_some_and(|value| {
                    let error = if value["type"] == "response.failed" {
                        &value["response"]["error"]
                    } else {
                        value.get("error").unwrap_or(value)
                    };
                    error["code"] == "insufficient_quota" || error["type"] == "insufficient_quota"
                });
                !quota_exhausted
                    && (is_transient_http_status(*status) || *status == 409 && stream.is_some())
            }
            ModelError::Network { .. } => true,
            _ => false,
        }
    }
    /// Tags mirroring eve's semantic-error catalog: `config` for missing credentials and
    /// unknown models, `transient` for throttles, `terminal` otherwise.
    pub fn tag(&self) -> &'static str {
        match self {
            ModelError::Config(_) => "config",
            ModelError::ApiCall { status, .. } if *status == 401 || *status == 403 => "config",
            error if error.is_retryable() => "transient",
            _ => "terminal",
        }
    }
}

/// `408`, `429` and every `5xx` are transient upstream failures (`model-call-error.ts`).
pub fn is_transient_http_status(status: u16) -> bool {
    status == 408 || status == 429 || status >= 500
}

pub type ModelResult<T> = Result<T, ModelError>;
