//! Injectable wall-clock source for the inbound-signature timestamp-skew check (`verify.ts`'s
//! `Math.floor(Date.now() / 1000)`).
//!
//! `clippy.toml` disallows calling `SystemTime::now` directly outside a narrow,
//! explicitly-audited boundary; this module is that boundary for the crate — `verify_discord_request`
//! takes a `&dyn DiscordClock` instead of reading the wall clock itself, so tests can substitute
//! [`FakeDiscordClock`] and assert skew behavior deterministically instead of racing real time.

/// Source of the current time, in whole seconds since the Unix epoch.
pub trait DiscordClock: Send + Sync {
    fn now_unix_seconds(&self) -> i64;
}

/// Real wall-clock source.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemDiscordClock;

impl DiscordClock for SystemDiscordClock {
    #[allow(clippy::disallowed_methods)]
    fn now_unix_seconds(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0)
    }
}

/// Deterministic clock for tests: returns a fixed, settable timestamp.
#[derive(Clone, Debug)]
pub struct FakeDiscordClock {
    now: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl FakeDiscordClock {
    pub fn new(now_unix_seconds: i64) -> Self {
        Self {
            now: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(now_unix_seconds)),
        }
    }

    pub fn set(&self, now_unix_seconds: i64) {
        self.now
            .store(now_unix_seconds, std::sync::atomic::Ordering::SeqCst);
    }
}

impl DiscordClock for FakeDiscordClock {
    fn now_unix_seconds(&self) -> i64 {
        self.now.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_clock_reports_a_plausible_unix_timestamp() {
        // Sanity bound: some time after this crate was written, and not absurdly far in the
        // future. Guards against a unit conversion bug (millis vs seconds) more than exactness.
        let now = SystemDiscordClock.now_unix_seconds();
        assert!(now > 1_700_000_000);
        assert!(now < 4_000_000_000);
    }

    #[test]
    fn fake_clock_returns_the_configured_value() {
        let clock = FakeDiscordClock::new(1_700_000_000);
        assert_eq!(clock.now_unix_seconds(), 1_700_000_000);
        clock.set(1_800_000_000);
        assert_eq!(clock.now_unix_seconds(), 1_800_000_000);
    }
}
