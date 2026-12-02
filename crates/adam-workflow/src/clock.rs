//! Wall-clock abstraction so the engine's timestamps stay testable.

use std::sync::Arc;

use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use parking_lot::Mutex;

/// The engine's source of wall-clock time. Workflow bodies never read it directly; they use
/// [`crate::WorkflowCtx::now`], which is replay-stable.
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

/// `at` at the store's microsecond precision. Stores persist timestamps in microseconds, and
/// Linux clocks read nanoseconds; a value kept in memory at a finer precision than the store
/// keeps would differ from the same value read back.
pub fn store_precision(at: DateTime<Utc>) -> DateTime<Utc> {
    at.duration_trunc(TimeDelta::microseconds(1)).unwrap_or(at)
}

/// The system clock, at the store's microsecond precision.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        store_precision(Utc::now())
    }
}

/// A manually advanced clock for tests.
#[derive(Clone, Debug)]
pub struct ManualClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl ManualClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(store_precision(start))),
        }
    }
    pub fn advance(&self, duration: chrono::Duration) {
        let mut now = self.now.lock();
        *now = store_precision(*now + duration);
    }
    pub fn set(&self, at: DateTime<Utc>) {
        *self.now.lock() = store_precision(at);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.lock()
    }
}

pub type SharedClock = Arc<dyn Clock>;
