//! Injected wall clock for token-expiry checks.
//!
//! Connection token caches compare `expires_at` against "now"; the workflow determinism rules
//! forbid reading the system clock directly, so the clock is a context-bound capability that
//! tests replace.

use std::sync::Arc;

/// Wall clock in milliseconds since the Unix epoch.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// The system clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        chrono::Utc::now().timestamp_millis().max(0) as u64
    }
}

/// A clock frozen at a fixed instant.
#[derive(Debug, Clone, Copy)]
pub struct FixedClock(pub u64);

impl Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

adam_context::context_key!(
    transient
    /// The clock bound by the runtime for the current step; the system clock when unset.
    pub static CONNECTION_CLOCK_KEY: Arc<dyn Clock> = "eve.internal.connectionClock"
);

/// The active clock, defaulting to the system clock outside a runtime scope.
pub fn now_ms() -> u64 {
    use adam_context::{ContextReaderExt, current_context};
    current_context()
        .and_then(|ctx| {
            let guard = ctx.lock();
            guard.get(&CONNECTION_CLOCK_KEY).map(|clock| clock.now_ms())
        })
        .unwrap_or_else(|| SystemClock.now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::{ContextContainer, share, with_context};

    #[test]
    fn reads_the_bound_clock() {
        let mut container = ContextContainer::new();
        container.set(
            &CONNECTION_CLOCK_KEY,
            Arc::new(FixedClock(42)) as Arc<dyn Clock>,
        );
        let ctx = share(container);
        assert_eq!(with_context(&ctx, now_ms), 42);
    }

    #[test]
    fn falls_back_to_the_system_clock() {
        assert!(now_ms() > 0);
    }
}
