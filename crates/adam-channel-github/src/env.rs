//! Environment seam used in place of eve's ambient `process.env.*` reads.
//!
//! `crates/clippy.toml` disallows calling `std::env::var` directly anywhere in this crate.
//! [`ProcessEnv::var`] is the single, narrowly-`allow`ed call site; every other module reaches
//! process environment variables only through `Arc<dyn ChannelEnv>` (mirroring the `Clock` seam
//! in `crate::clock`), so tests can inject a fixed, map-backed environment instead of the real
//! one. This is what lets `auth.rs` restore eve's `GITHUB_APP_ID` / `GITHUB_APP_PRIVATE_KEY` /
//! `GITHUB_WEBHOOK_SECRET` / `GITHUB_APP_SLUG` fallback chains without ever calling
//! `std::env::var` outside this module.

use std::collections::HashMap;
use std::sync::Arc;

/// Injectable source of process environment variables.
pub trait ChannelEnv: Send + Sync {
    fn var(&self, name: &str) -> Option<String>;
}

/// The real process environment. The only place in this crate allowed to call `std::env::var`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessEnv;

impl ChannelEnv for ProcessEnv {
    #[allow(clippy::disallowed_methods)]
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

/// Shared, cloneable environment handle.
pub type SharedEnv = Arc<dyn ChannelEnv>;

/// Builds the default production environment handle.
pub fn process_env() -> SharedEnv {
    Arc::new(ProcessEnv)
}

/// A fixed, map-backed environment for deterministic tests. Not gated behind `#[cfg(test)]` so
/// integration tests under `tests/` (compiled against the non-test rlib) can use it too.
#[derive(Clone, Debug, Default)]
pub struct MapEnv(pub HashMap<String, String>);

impl MapEnv {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.0.insert(name.into(), value.into());
        self
    }
}

impl ChannelEnv for MapEnv {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

/// Builds a [`SharedEnv`] handle over a [`MapEnv`]. Convenience for tests.
pub fn map_env(env: MapEnv) -> SharedEnv {
    Arc::new(env)
}
