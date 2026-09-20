//! Process-environment seam used by `auth.rs`'s credential fallback chain.
//!
//! eve's `auth.ts` reads `process.env.*` directly as a fallback when no explicit credential is
//! supplied. `clippy.toml` disallows calling `std::env::var` directly anywhere in this crate, so
//! this module is the one narrow seam through which that lookup happens: [`ProcessEnv::var`] is
//! the only real implementation and the only place allowed to call `std::env::var`; every other
//! call site takes a `&dyn ChannelEnv` (or [`SharedEnv`]) so tests can inject a fixed map instead
//! of touching real process state.

use std::collections::HashMap;
use std::sync::Arc;

/// Source of environment-variable lookups.
pub trait ChannelEnv: Send + Sync {
    fn var(&self, name: &str) -> Option<String>;
}

/// Shared, cheaply cloned handle to a [`ChannelEnv`].
pub type SharedEnv = Arc<dyn ChannelEnv>;

/// Reads real process environment variables. The only place in this crate allowed to call
/// `std::env::var`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessEnv;

impl ChannelEnv for ProcessEnv {
    // Narrow, explicit seam for reading the real process environment (see module docs); every
    // other call site in this crate takes a `&dyn ChannelEnv` instead of reading env directly.
    #[allow(clippy::disallowed_methods)]
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

/// Builds the default production environment handle.
pub fn process_env() -> SharedEnv {
    Arc::new(ProcessEnv)
}

/// A fixed in-memory environment, for deterministic tests.
#[derive(Clone, Debug, Default)]
pub struct MapEnv(pub HashMap<String, String>);

impl MapEnv {
    pub fn new(entries: impl IntoIterator<Item = (&'static str, &'static str)>) -> Self {
        Self(
            entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )
    }
}

impl ChannelEnv for MapEnv {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_env_returns_only_configured_keys() {
        let env = MapEnv::new([("A", "1")]);
        assert_eq!(env.var("A"), Some("1".to_string()));
        assert_eq!(env.var("B"), None);
    }

    #[test]
    fn process_env_reads_through_the_narrow_allowed_seam() {
        // Just exercises the code path; the value depends on the host environment.
        let env = process_env();
        let _ = env.var("PATH");
    }
}
