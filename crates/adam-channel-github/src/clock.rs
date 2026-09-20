//! Clock seam used in place of eve's ambient `Date.now()` / `new Date()`.
//!
//! `crates/clippy.toml` disallows calling `SystemTime::now` directly anywhere in this crate.
//! [`SystemClock::now`] is the single, narrowly-`allow`ed call site; every other module reaches
//! wall-clock time only through `Arc<dyn Clock>` so tests can inject a fixed instant (installation
//! token expiry checks, GitHub App JWT `iat`/`exp`).

use std::sync::Arc;

use chrono::{DateTime, Utc};

/// Injectable source of the current time.
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

/// The real wall clock. The only place in this crate allowed to call `SystemTime::now`
/// (transitively, via `chrono::Utc::now`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    #[allow(clippy::disallowed_methods)]
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Shared, cloneable clock handle.
pub type SharedClock = Arc<dyn Clock>;

/// Builds the default production clock handle.
pub fn system_clock() -> SharedClock {
    Arc::new(SystemClock)
}

/// A fixed clock for deterministic tests. Not gated behind `#[cfg(test)]` so integration tests
/// under `tests/` (compiled against the non-test rlib) can use it too.
#[derive(Clone, Copy, Debug)]
pub struct FixedClock(pub DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}
