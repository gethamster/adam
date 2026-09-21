//! Injected ambient capabilities: the clock, the sleeper and the environment reader.
//!
//! eve reaches for `Date.now()`, `setTimeout` and `process.env` freely inside the TUI. The
//! workspace's `clippy.toml` forbids those calls here, and the scripted terminal scenarios need
//! a frame-for-frame deterministic replay, so every such need is a trait object supplied by the
//! caller. [`SystemClock`] / [`TokioSleeper`] / [`SystemEnv`] are the production implementations;
//! [`FixedClock`], [`ManualSleeper`] and [`MapEnv`] are the deterministic test doubles.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

/// Wall-clock reader. Milliseconds since the Unix epoch, matching eve's `Date.now()`.
pub trait Clock: Send + Sync + 'static {
    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> i64;
}

/// Monotonic-ish waiting. Split from [`Clock`] so a test can advance time without sleeping.
pub trait Sleeper: Send + Sync + 'static {
    /// Resolves after `duration` has elapsed on this sleeper's timeline.
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Process-environment reader (`process.env` in eve).
pub trait EnvReader: Send + Sync + 'static {
    /// The value of `key`, or `None` when unset.
    fn var(&self, key: &str) -> Option<String>;
}

/// The bundle of ambient capabilities threaded through the TUI.
#[derive(Clone)]
pub struct Ambient {
    /// Wall clock.
    pub clock: Arc<dyn Clock>,
    /// Timer source.
    pub sleeper: Arc<dyn Sleeper>,
    /// Environment reader.
    pub env: Arc<dyn EnvReader>,
}

impl std::fmt::Debug for Ambient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ambient").finish_non_exhaustive()
    }
}

impl Default for Ambient {
    fn default() -> Self {
        Self::system()
    }
}

impl Ambient {
    /// The production bundle: real clock, tokio timer, real environment.
    #[must_use]
    pub fn system() -> Self {
        Self {
            clock: Arc::new(SystemClock),
            sleeper: Arc::new(TokioSleeper),
            env: Arc::new(SystemEnv),
        }
    }

    /// A deterministic bundle: a clock frozen at `now_ms`, a no-op sleeper, and `vars`.
    #[must_use]
    pub fn fake(now_ms: i64, vars: BTreeMap<String, String>) -> Self {
        Self {
            clock: Arc::new(FixedClock::new(now_ms)),
            sleeper: Arc::new(ManualSleeper),
            env: Arc::new(MapEnv::new(vars)),
        }
    }

    /// Milliseconds since the Unix epoch, per this bundle's clock.
    #[must_use]
    pub fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }
}

/// The real wall clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        // The one place in the crate that reads the host clock; everything else takes a `Clock`.
        #[allow(clippy::disallowed_methods)]
        let since = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    }
}

/// A clock frozen at a chosen instant, advanced explicitly by tests.
#[derive(Debug)]
pub struct FixedClock(AtomicI64);

impl FixedClock {
    /// A clock reading `now_ms`.
    #[must_use]
    pub fn new(now_ms: i64) -> Self {
        Self(AtomicI64::new(now_ms))
    }

    /// Moves the clock forward by `delta_ms`.
    pub fn advance(&self, delta_ms: i64) {
        self.0.fetch_add(delta_ms, Ordering::SeqCst);
    }

    /// Moves the clock to `now_ms`.
    pub fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// The tokio timer.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioSleeper;

impl Sleeper for TokioSleeper {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            // The one place in the crate that arms a real timer; everything else takes a
            // `Sleeper`.
            #[allow(clippy::disallowed_methods)]
            tokio::time::sleep(duration).await;
        })
    }
}

/// A sleeper that returns immediately: scripted scenarios drive their own frame cadence.
#[derive(Debug, Clone, Copy, Default)]
pub struct ManualSleeper;

impl Sleeper for ManualSleeper {
    fn sleep(&self, _duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }
}

/// The real process environment.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemEnv;

impl EnvReader for SystemEnv {
    fn var(&self, key: &str) -> Option<String> {
        // The one place in the crate that reads the host environment.
        #[allow(clippy::disallowed_methods)]
        std::env::var(key).ok()
    }
}

/// A fixed environment map.
#[derive(Debug, Clone, Default)]
pub struct MapEnv(BTreeMap<String, String>);

impl MapEnv {
    /// An environment holding exactly `vars`.
    #[must_use]
    pub fn new(vars: BTreeMap<String, String>) -> Self {
        Self(vars)
    }

    /// An empty environment.
    #[must_use]
    pub fn empty() -> Self {
        Self(BTreeMap::new())
    }

    /// Sets one variable, builder style.
    #[must_use]
    pub fn with(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.0.insert(key.into(), value.into());
        self
    }
}

impl EnvReader for MapEnv {
    fn var(&self, key: &str) -> Option<String> {
        self.0.get(key).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_clock_advances() {
        let clock = FixedClock::new(1_000);
        assert_eq!(clock.now_ms(), 1_000);
        clock.advance(250);
        assert_eq!(clock.now_ms(), 1_250);
        clock.set(7);
        assert_eq!(clock.now_ms(), 7);
    }

    #[test]
    fn map_env_reads_back() {
        let env = MapEnv::empty().with("EVE_TUI_UNICODE", "0");
        assert_eq!(env.var("EVE_TUI_UNICODE").as_deref(), Some("0"));
        assert_eq!(env.var("MISSING"), None);
    }
}
