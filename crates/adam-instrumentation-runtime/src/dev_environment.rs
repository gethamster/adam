//! Deployment-environment resolution for instrumentation
//! (`internal/application/dev-environment.ts`).
//!
//! `adam-channel-auth` already ports this file, but that crate sits in the integrations slice and
//! is not one of this crate's permitted dependencies, so the same three env reads live here
//! projected straight onto [`ConversationEnvironment`] (which is what every instrumentation call
//! site actually wants).

use adam_protocol::conversation::ConversationEnvironment;

/// Environment flag set for processes that belong to an `adam dev` session (`EVE_DEV`).
pub const EVE_DEV_ENV_FLAG: &str = "EVE_DEV";
/// adam-native alias of [`EVE_DEV_ENV_FLAG`].
pub const ADAM_DEV_ENV_FLAG: &str = "ADAM_DEV";

fn flag_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| value == "1")
}

/// Reports whether this process belongs to an `adam dev` session.
pub fn is_dev_environment() -> bool {
    flag_set(EVE_DEV_ENV_FLAG) || flag_set(ADAM_DEV_ENV_FLAG)
}

/// `VERCEL_ENV`, kept for parity with eve deployments; adam also reads `ADAM_ENV`.
pub fn deployment_env() -> Option<String> {
    std::env::var("ADAM_ENV")
        .ok()
        .or_else(|| std::env::var("VERCEL_ENV").ok())
        .filter(|value| !value.is_empty())
}

/// Resolves the deployment environment used by trace policies (`resolveInstrumentationEnvironment`).
pub fn resolve_instrumentation_environment() -> ConversationEnvironment {
    if is_dev_environment() || deployment_env().as_deref() == Some("development") {
        return ConversationEnvironment::Development;
    }
    if deployment_env().as_deref() == Some("preview") {
        ConversationEnvironment::Preview
    } else {
        ConversationEnvironment::Production
    }
}
