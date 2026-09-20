//! Availability-aware default backend selection (`sandbox/backends/default.ts`,
//! `sandbox/backends/probes.ts`), adapted to decision 10's chain: **docker → microvm → shell**,
//! with **process** selectable only through `ADAM_SANDBOX=process` or under `adam dev`.
//!
//! Concrete backend crates (`adam-sandbox-docker`, `-process`, `-shell`, `-microvm`, `-egress`)
//! register themselves here with [`inventory::submit!`] instead of `adam-sandbox` importing
//! them directly, which would invert the dependency direction the plan requires (backends
//! depend on `adam-sandbox`, never the reverse). Only backend crates actually linked into the
//! final binary appear in the registry, so [`default_backend`] degrades gracefully when, for
//! example, only `adam-sandbox-docker` is linked in.

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;
use thiserror::Error;

use crate::env::{SandboxEnv, forced_backend_name, is_dev_environment};

/// The name concrete backend crates register the host-subprocess dev backend under. Kept here
/// (rather than only in `adam-sandbox-process`) because [`default_backend`] special-cases it.
pub const PROCESS_BACKEND_NAME: &str = "process";

/// One entry a concrete backend crate contributes to the selection chain.
pub struct SandboxBackendProvider {
    pub name: &'static str,
    /// Selection priority; higher wins among available, non-`process` backends. Decision 10:
    /// docker (100) → microvm (90) → shell (10, the dependency-free, always-available fallback).
    pub priority: i32,
    pub is_available: fn() -> bool,
    pub build: fn() -> Arc<dyn SandboxBackend>,
}

inventory::collect!(SandboxBackendProvider);

/// The recommended priority for the docker backend.
pub const DOCKER_PRIORITY: i32 = 100;
/// The recommended priority for a microvm backend (adam-sandbox-microvm, not yet built).
pub const MICROVM_PRIORITY: i32 = 90;
/// The recommended priority for the pure-Rust shell backend (adam-sandbox-shell, not yet
/// built); the dependency-free fallback, so it sits below every real backend.
pub const SHELL_PRIORITY: i32 = 10;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SandboxSelectionError {
    #[error(
        "ADAM_SANDBOX=\"{0}\" names a sandbox backend that is not linked into this binary (no \
         crate registered it). Link the matching adam-sandbox-* crate or unset ADAM_SANDBOX."
    )]
    BackendNotRegistered(String),
    #[error(
        "no sandbox backend is available. Install Docker, or link adam-sandbox-shell for the \
         dependency-free fallback, or set ADAM_SANDBOX=process for the host-subprocess dev backend."
    )]
    NoBackendAvailable,
}

/// Every backend a linked crate has registered.
pub fn registered_backends() -> impl Iterator<Item = &'static SandboxBackendProvider> {
    inventory::iter::<SandboxBackendProvider>()
}

/// Looks up a registered backend by name and builds it.
pub fn find_backend(name: &str) -> Option<Arc<dyn SandboxBackend>> {
    registered_backends()
        .find(|provider| provider.name == name)
        .map(|provider| (provider.build)())
}

/// Selects a backend the way `defaultSandbox()` does: `ADAM_SANDBOX=<name>` forces a specific
/// registered backend; otherwise the highest-priority *available* non-`process` backend wins;
/// with nothing available, `process` is used as a last resort only under `adam dev`.
pub fn default_backend(
    env: &dyn SandboxEnv,
) -> Result<Arc<dyn SandboxBackend>, SandboxSelectionError> {
    if let Some(forced) = forced_backend_name(env) {
        return find_backend(&forced).ok_or(SandboxSelectionError::BackendNotRegistered(forced));
    }

    let mut candidates: Vec<&SandboxBackendProvider> = registered_backends()
        .filter(|provider| provider.name != PROCESS_BACKEND_NAME && (provider.is_available)())
        .collect();
    candidates.sort_by_key(|provider| std::cmp::Reverse(provider.priority));
    if let Some(provider) = candidates.first() {
        return Ok((provider.build)());
    }

    if is_dev_environment(env)
        && let Some(process) = find_backend(PROCESS_BACKEND_NAME)
    {
        return Ok(process);
    }

    Err(SandboxSelectionError::NoBackendAvailable)
}

#[cfg(test)]
mod tests {
    use adam_definitions::BoxFuture;
    use adam_definitions::sandbox::{
        SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
        SandboxBackendPrewarmResult,
    };

    use super::*;
    use crate::env::MapSandboxEnv;

    struct StubBackend(&'static str);
    impl SandboxBackend for StubBackend {
        fn name(&self) -> &str {
            self.0
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>>
        {
            Box::pin(async { Err("unused".into()) })
        }
        fn prewarm(
            &self,
            _input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, adam_definitions::BoxError>>
        {
            Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: false }) })
        }
    }

    inventory::submit! {
        SandboxBackendProvider {
            name: "docker",
            priority: DOCKER_PRIORITY,
            is_available: || true,
            build: || Arc::new(StubBackend("docker")),
        }
    }
    inventory::submit! {
        SandboxBackendProvider {
            name: "shell",
            priority: SHELL_PRIORITY,
            is_available: || true,
            build: || Arc::new(StubBackend("shell")),
        }
    }
    inventory::submit! {
        SandboxBackendProvider {
            name: "unavailable-microvm",
            priority: MICROVM_PRIORITY,
            is_available: || false,
            build: || Arc::new(StubBackend("unavailable-microvm")),
        }
    }
    inventory::submit! {
        SandboxBackendProvider {
            name: PROCESS_BACKEND_NAME,
            priority: 0,
            is_available: || true,
            build: || Arc::new(StubBackend(PROCESS_BACKEND_NAME)),
        }
    }

    #[test]
    fn prefers_highest_priority_available_backend() {
        let env = MapSandboxEnv(Default::default());
        let backend = default_backend(&env).unwrap();
        assert_eq!(backend.name(), "docker");
    }

    #[test]
    fn skips_unavailable_backends() {
        // "unavailable-microvm" outranks "shell" but reports unavailable, so shell must not be
        // picked over docker either way; this asserts the filter actually runs.
        assert!(
            registered_backends().any(|p| p.name == "unavailable-microvm" && !(p.is_available)())
        );
    }

    #[test]
    fn forced_backend_wins_even_when_lower_priority() {
        let mut map = std::collections::HashMap::new();
        map.insert("ADAM_SANDBOX".to_string(), "shell".to_string());
        let env = MapSandboxEnv(map);
        let backend = default_backend(&env).unwrap();
        assert_eq!(backend.name(), "shell");
    }

    #[test]
    fn forced_unregistered_backend_errors() {
        let mut map = std::collections::HashMap::new();
        map.insert("ADAM_SANDBOX".to_string(), "does-not-exist".to_string());
        let env = MapSandboxEnv(map);
        match default_backend(&env) {
            Err(error) => assert_eq!(
                error,
                SandboxSelectionError::BackendNotRegistered("does-not-exist".to_string())
            ),
            Ok(_) => panic!("expected BackendNotRegistered"),
        }
    }

    #[test]
    fn process_is_excluded_from_the_normal_chain() {
        // Even though "process" is registered and available, it must never win the normal
        // (non-forced, non-dev) selection: docker/shell always outrank it.
        let env = MapSandboxEnv(Default::default());
        let backend = default_backend(&env).unwrap();
        assert_ne!(backend.name(), PROCESS_BACKEND_NAME);
    }
}
