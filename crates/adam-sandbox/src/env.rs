//! Injected environment access.
//!
//! `adam-sandbox` never calls `std::env::var` directly (clippy.toml `disallowed-methods`
//! flags it): every call site here takes a `&dyn SandboxEnv` so backend selection and dev-mode
//! detection stay deterministic and testable. [`ProcessSandboxEnv`] is the one narrow adapter
//! that reads the real process environment.

/// Injected environment reader.
pub trait SandboxEnv: Send + Sync {
    fn var(&self, key: &str) -> Option<String>;
}

/// Reads the real process environment.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessSandboxEnv;

impl SandboxEnv for ProcessSandboxEnv {
    // The one narrow adapter that reads real process env; everything above this takes an
    // injected `SandboxEnv` so it can be tested deterministically.
    #[allow(clippy::disallowed_methods)]
    fn var(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

/// Forces a specific backend name through `ADAM_SANDBOX=<name>` regardless of availability
/// probes (decision 10: `process` is only selectable this way, or under `adam dev`).
pub const FORCE_BACKEND_ENV: &str = "ADAM_SANDBOX";
pub const DEV_SERVER_ENV: &str = "ADAM_DEV_SERVER";
pub const EVE_DEV_SERVER_ENV: &str = "EVE_DEV_SERVER";

/// True under `adam dev` (mirrors `adam_tools::is_dev_environment`; duplicated here rather than
/// depended on because `adam-tools` depends on `adam-sandbox`, not the other way round).
pub fn is_dev_environment(env: &dyn SandboxEnv) -> bool {
    env.var(DEV_SERVER_ENV).is_some_and(|v| !v.is_empty())
        || env.var(EVE_DEV_SERVER_ENV).is_some_and(|v| !v.is_empty())
}

/// The backend name forced through `ADAM_SANDBOX=<name>`, if set to a non-blank value.
pub fn forced_backend_name(env: &dyn SandboxEnv) -> Option<String> {
    env.var(FORCE_BACKEND_ENV)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[cfg(test)]
pub(crate) struct MapSandboxEnv(pub std::collections::HashMap<String, String>);

#[cfg(test)]
impl SandboxEnv for MapSandboxEnv {
    fn var(&self, key: &str) -> Option<String> {
        self.0.get(key).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dev_env_detects_either_var() {
        let mut map = std::collections::HashMap::new();
        map.insert("ADAM_DEV_SERVER".to_string(), "1".to_string());
        assert!(is_dev_environment(&MapSandboxEnv(map)));

        let mut map = std::collections::HashMap::new();
        map.insert("EVE_DEV_SERVER".to_string(), "1".to_string());
        assert!(is_dev_environment(&MapSandboxEnv(map)));

        assert!(!is_dev_environment(&MapSandboxEnv(Default::default())));
    }

    #[test]
    fn forced_backend_trims_and_ignores_blank() {
        let mut map = std::collections::HashMap::new();
        map.insert("ADAM_SANDBOX".to_string(), "  process  ".to_string());
        assert_eq!(
            forced_backend_name(&MapSandboxEnv(map)),
            Some("process".to_string())
        );

        let mut map = std::collections::HashMap::new();
        map.insert("ADAM_SANDBOX".to_string(), "   ".to_string());
        assert_eq!(forced_backend_name(&MapSandboxEnv(map)), None);
    }
}
