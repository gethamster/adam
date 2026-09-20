//! `harness/semantic-errors/signals.ts`.

use crate::error::HarnessError;

/// The structural facts extracted from one throwable on a cause chain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErrorLink {
    pub name: Option<String>,
    pub message: String,
    /// Node/undici style error code (`ECONNREFUSED`, `EADDRINUSE`, ...).
    pub code: Option<String>,
    pub status_code: Option<u16>,
    /// Gateway error body discriminator (`rate_limit_exceeded`, ...).
    pub error_type: Option<String>,
    /// Structured remediation authored at the throw site.
    pub hint: Option<String>,
}

/// The full cause chain of a throwable, outermost first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErrorSignals {
    pub chain: Vec<ErrorLink>,
}

pub fn extract_error_signals(error: &HarnessError) -> ErrorSignals {
    ErrorSignals {
        chain: error.links(),
    }
}
