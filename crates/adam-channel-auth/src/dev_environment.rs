//! Deployment-environment flags (`internal/application/dev-environment.ts`).

/// Environment flag set for processes that belong to an `adam dev` session (`EVE_DEV`).
pub const EVE_DEV_ENV_FLAG: &str = "EVE_DEV";
/// adam-native alias of [`EVE_DEV_ENV_FLAG`].
pub const ADAM_DEV_ENV_FLAG: &str = "ADAM_DEV";

fn flag_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| value == "1")
}

/// Reports whether this process belongs to an `adam dev` session.
pub fn is_eve_dev_environment() -> bool {
    flag_set(EVE_DEV_ENV_FLAG) || flag_set(ADAM_DEV_ENV_FLAG)
}

/// Deployment environment used by setup hooks and trace policies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstrumentationEnvironment {
    Development,
    Preview,
    Production,
}

impl InstrumentationEnvironment {
    pub fn as_str(self) -> &'static str {
        match self {
            InstrumentationEnvironment::Development => "development",
            InstrumentationEnvironment::Preview => "preview",
            InstrumentationEnvironment::Production => "production",
        }
    }
}

/// `VERCEL_ENV`, kept for parity with eve deployments; adam also reads `ADAM_ENV`.
pub fn deployment_env() -> Option<String> {
    std::env::var("ADAM_ENV")
        .ok()
        .or_else(|| std::env::var("VERCEL_ENV").ok())
        .filter(|value| !value.is_empty())
}

/// Resolves the deployment environment used by setup hooks and trace policies.
pub fn resolve_instrumentation_environment() -> InstrumentationEnvironment {
    if is_eve_dev_environment() || deployment_env().as_deref() == Some("development") {
        return InstrumentationEnvironment::Development;
    }
    if deployment_env().as_deref() == Some("preview") {
        InstrumentationEnvironment::Preview
    } else {
        InstrumentationEnvironment::Production
    }
}

/// Environment flag set for a server `adam eval` started to run against.
pub const EVE_EVALUATION_ENV_FLAG: &str = "EVE_EVALUATION";
/// Stable identifier for the local eval run this server was started to serve.
pub const EVE_EVALUATION_RUN_ID_ENV: &str = "EVE_EVALUATION_RUN_ID";

/// Reports whether this process exists to serve an eval run.
pub fn is_eve_evaluation_environment() -> bool {
    flag_set(EVE_EVALUATION_ENV_FLAG)
}

pub fn resolve_eve_evaluation_run_id() -> Option<String> {
    if !is_eve_evaluation_environment() {
        return None;
    }
    std::env::var(EVE_EVALUATION_RUN_ID_ENV)
        .ok()
        .filter(|value| !value.is_empty())
}
