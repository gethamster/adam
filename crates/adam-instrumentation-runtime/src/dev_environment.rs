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

fn read_process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn flag_set(read: &impl Fn(&str) -> Option<String>, name: &str) -> bool {
    read(name).is_some_and(|value| value == "1")
}

/// Reports whether this process belongs to an `adam dev` session.
pub fn is_dev_environment() -> bool {
    is_dev_environment_from(&read_process_env)
}

fn is_dev_environment_from(read: &impl Fn(&str) -> Option<String>) -> bool {
    flag_set(read, EVE_DEV_ENV_FLAG) || flag_set(read, ADAM_DEV_ENV_FLAG)
}

/// `VERCEL_ENV`, kept for parity with eve deployments; adam also reads `ADAM_ENV`.
pub fn deployment_env() -> Option<String> {
    deployment_env_from(&read_process_env)
}

fn deployment_env_from(read: &impl Fn(&str) -> Option<String>) -> Option<String> {
    read("ADAM_ENV")
        .or_else(|| read("VERCEL_ENV"))
        .filter(|value| !value.is_empty())
}

/// Resolves the deployment environment used by trace policies (`resolveInstrumentationEnvironment`).
pub fn resolve_instrumentation_environment() -> ConversationEnvironment {
    resolve_instrumentation_environment_from(read_process_env)
}

/// [`resolve_instrumentation_environment`] over an explicit environment reader.
pub fn resolve_instrumentation_environment_from(
    read: impl Fn(&str) -> Option<String>,
) -> ConversationEnvironment {
    let deployment = deployment_env_from(&read);
    if is_dev_environment_from(&read) || deployment.as_deref() == Some("development") {
        return ConversationEnvironment::Development;
    }
    if deployment.as_deref() == Some("preview") {
        ConversationEnvironment::Preview
    } else {
        ConversationEnvironment::Production
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// eve `shared/conversation-context.test.ts`: "resolves development, preview, and
    /// production" (`vi.stubEnv` becomes an explicit environment map).
    #[test]
    fn resolves_development_preview_and_production() {
        let resolve = |pairs: &[(&str, &str)]| {
            let env: HashMap<String, String> = pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            resolve_instrumentation_environment_from(move |name| env.get(name).cloned())
        };
        assert_eq!(
            resolve(&[("EVE_DEV", "1")]),
            ConversationEnvironment::Development
        );
        assert_eq!(
            resolve(&[("EVE_DEV", "0"), ("VERCEL_ENV", "development")]),
            ConversationEnvironment::Development
        );
        assert_eq!(
            resolve(&[("EVE_DEV", "0"), ("VERCEL_ENV", "preview")]),
            ConversationEnvironment::Preview
        );
        assert_eq!(
            resolve(&[("EVE_DEV", "0"), ("VERCEL_ENV", "production")]),
            ConversationEnvironment::Production
        );
    }
}
