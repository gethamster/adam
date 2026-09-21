//! Clock seam used in place of eve's ambient `Date.now()` / `new Date()`.
//!
//! `crates/clippy.toml` disallows calling `SystemTime::now` directly anywhere in this crate.
//! [`SystemClock::now`] is the single, narrowly-`allow`ed call site; every other module reaches
//! wall-clock time only through `Arc<dyn Clock>` so tests can inject a fixed instant (the
//! `reasoning.appended` typing-indicator throttle, Slack request-signature skew checks).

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

/// Milliseconds since the Unix epoch (`Date.now()`), the unit eve stores in
/// `SlackChannelState.lastReasoningTypingAtMs`.
pub fn now_ms(clock: &SharedClock) -> i64 {
    clock.now().timestamp_millis()
}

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

/// Injectable sleep seam used by the Slack Web API client's rate-limit backoff.
///
/// `crates/clippy.toml` disallows `tokio::time::sleep`; [`TokioSleeper::sleep`] is the single,
/// narrowly-`allow`ed call site so tests can drive retries without real time passing.
pub trait Sleeper: Send + Sync {
    /// Sleeps for `duration`.
    fn sleep(&self, duration: std::time::Duration) -> crate::BoxFuture<'static, ()>;
}

/// The real sleeper.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioSleeper;

impl Sleeper for TokioSleeper {
    #[allow(clippy::disallowed_methods)]
    fn sleep(&self, duration: std::time::Duration) -> crate::BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Shared, cloneable sleeper handle.
pub type SharedSleeper = Arc<dyn Sleeper>;

/// Builds the default production sleeper handle.
pub fn tokio_sleeper() -> SharedSleeper {
    Arc::new(TokioSleeper)
}

/// A sleeper that returns immediately and records every requested duration, for deterministic
/// retry tests. Not gated behind `#[cfg(test)]` so integration tests under `tests/` can use it.
#[derive(Clone, Debug, Default)]
pub struct RecordingSleeper {
    slept: Arc<parking_lot::Mutex<Vec<std::time::Duration>>>,
}

impl RecordingSleeper {
    /// A new recorder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Every duration passed to [`Sleeper::sleep`], in order.
    pub fn slept(&self) -> Vec<std::time::Duration> {
        self.slept.lock().clone()
    }
}

impl Sleeper for RecordingSleeper {
    fn sleep(&self, duration: std::time::Duration) -> crate::BoxFuture<'static, ()> {
        self.slept.lock().push(duration);
        Box::pin(async {})
    }
}
