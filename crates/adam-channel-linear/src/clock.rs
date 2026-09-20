//! Wall-clock abstraction for the Linear channel.
//!
//! eve's `verify.ts` calls `Date.now()` directly when checking a webhook's timestamp skew.
//! `clippy.toml` disallows calling `SystemTime::now`/`Instant::now` (and other live-environment
//! reads) outside a narrow, explicitly allowed seam, so this crate threads a [`Clock`] through
//! instead of reading wall-clock time inline. [`SystemClock`] is the only place allowed to read
//! real time; tests inject [`FixedClock`] for deterministic timestamps.

use std::sync::Arc;

use chrono::{DateTime, Utc};

/// Source of wall-clock time for the Linear channel. Handlers never read the clock directly;
/// they take a `&dyn Clock` (or `SharedClock`) so tests can pin `now()`.
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

/// Shared, cheaply cloned handle to a [`Clock`].
pub type SharedClock = Arc<dyn Clock>;

/// The real wall clock. The only place in this crate allowed to call `Utc::now()` directly.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    // Narrow, explicit seam for reading real wall-clock time (see module docs); every other call
    // site in this crate takes a `&dyn Clock` instead of reading time directly.
    #[allow(clippy::disallowed_methods)]
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A fixed instant, for deterministic tests.
#[derive(Clone, Copy, Debug)]
pub struct FixedClock(pub DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_clock_returns_the_pinned_instant() {
        let at = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let clock = FixedClock(at);
        assert_eq!(clock.now(), at);
    }

    #[test]
    fn system_clock_advances() {
        let clock = SystemClock;
        let first = clock.now();
        let second = clock.now();
        assert!(second >= first);
    }
}
