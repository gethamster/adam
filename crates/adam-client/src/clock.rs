//! Injectable sleeper/clock so stream-reconnect backoff and submission timestamps are
//! deterministic in tests.
//!
//! eve's client (`client/open-stream.ts`) sleeps via `setTimeout` races against an
//! `AbortSignal` and stamps optimistic submissions with `Date.now()`. `clippy.toml` disallows
//! calling `tokio::time::sleep`/`std::time::{SystemTime::now, Instant::now}` directly outside a
//! narrow, explicitly-audited boundary; this module is that boundary — every other module
//! reaches wall-clock time only through the [`Sleeper`] trait, so tests substitute
//! [`FakeSleeper`] and assert on requested durations and timestamps instead of racing real time.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Mutex;

/// Sleeps for a duration, or returns early when `signal` fires; also the sole source of the
/// current wall-clock time (`Date.now()` in eve's client) for code outside this module.
#[async_trait::async_trait]
pub trait Sleeper: Send + Sync {
    async fn sleep(&self, duration: Duration);

    /// Milliseconds since the Unix epoch.
    fn now_millis(&self) -> u64;
}

/// Real wall-clock sleeper backed by the tokio runtime. Native only — wasm32 has no tokio time
/// driver (no reactor); use [`GlooSleeper`] there instead.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioSleeper;

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl Sleeper for TokioSleeper {
    #[allow(clippy::disallowed_methods)]
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    #[allow(clippy::disallowed_methods)]
    fn now_millis(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Real wall-clock sleeper for wasm32 builds of this crate, backed by `gloo-timers` (a JS
/// `setTimeout`) and `Date.now()` — the browser equivalents of [`TokioSleeper`]'s
/// `tokio::time::sleep`/`SystemTime::now`.
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct GlooSleeper;

#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
#[async_trait::async_trait]
impl Sleeper for GlooSleeper {
    async fn sleep(&self, duration: Duration) {
        // `gloo_timers::future::TimeoutFuture` is `!Send` (it holds a JS closure); the
        // `#[async_trait]`-generated `sleep` must return a `Send` future (the trait's supertrait,
        // kept as-is for native). See `transport.rs`'s `GlooTransport` for the same pattern.
        send_wrapper::SendWrapper::new(gloo_timers::future::sleep(duration)).await;
    }

    fn now_millis(&self) -> u64 {
        js_sys::Date::now() as u64
    }
}

/// Deterministic sleeper/clock for tests: records every requested duration, returns
/// immediately, and advances a simulated clock by the requested duration instead of the real one.
#[derive(Clone)]
pub struct FakeSleeper {
    recorded: Arc<Mutex<Vec<Duration>>>,
    calls: Arc<AtomicUsize>,
    now_millis: Arc<AtomicU64>,
}

impl Default for FakeSleeper {
    fn default() -> Self {
        Self {
            recorded: Arc::default(),
            calls: Arc::default(),
            now_millis: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl FakeSleeper {
    pub fn new() -> Self {
        Self::default()
    }

    /// Every duration requested so far, in order.
    pub async fn recorded(&self) -> Vec<Duration> {
        self.recorded.lock().await.clone()
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Sets the simulated clock read back by [`Sleeper::now_millis`].
    pub fn set_now_millis(&self, value: u64) {
        self.now_millis.store(value, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl Sleeper for FakeSleeper {
    async fn sleep(&self, duration: Duration) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.recorded.lock().await.push(duration);
        self.now_millis
            .fetch_add(duration.as_millis() as u64, Ordering::SeqCst);
    }

    fn now_millis(&self) -> u64 {
        self.now_millis.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fake_sleeper_records_without_waiting_and_advances_the_simulated_clock() {
        let sleeper = FakeSleeper::new();
        assert_eq!(sleeper.now_millis(), 0);
        sleeper.sleep(Duration::from_secs(5)).await;
        sleeper.sleep(Duration::from_millis(250)).await;
        assert_eq!(sleeper.call_count(), 2);
        assert_eq!(
            sleeper.recorded().await,
            vec![Duration::from_secs(5), Duration::from_millis(250)]
        );
        assert_eq!(sleeper.now_millis(), 5_250);
        sleeper.set_now_millis(1_000);
        assert_eq!(sleeper.now_millis(), 1_000);
    }
}
