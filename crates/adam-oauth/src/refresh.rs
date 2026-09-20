//! Single-flight refresh.
//!
//! Several tool calls in one turn can find the same expired access token at the same moment.
//! Without coordination each would spend the refresh token, and providers that rotate refresh
//! tokens invalidate the losers' credentials. [`SingleFlight`] admits one refresh per key and
//! makes every other caller wait for — and reuse — its result.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

/// Coordinates one in-flight operation per key.
#[derive(Default)]
pub struct SingleFlight {
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl SingleFlight {
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs `operation` under `key`'s lock. `check` runs first inside the lock: when it returns
    /// `Some`, the value another caller just produced is reused and `operation` never runs.
    pub async fn run<T, E, C, F>(&self, key: &str, check: C, operation: F) -> Result<T, E>
    where
        C: AsyncFnOnce() -> Result<Option<T>, E>,
        F: AsyncFnOnce() -> Result<T, E>,
    {
        let lock = self.lock_for(key);
        let _guard = lock.lock().await;
        if let Some(value) = check().await? {
            return Ok(value);
        }
        let result = operation().await;
        self.release(key);
        result
    }

    fn lock_for(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock();
        Arc::clone(
            locks
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Drops the lock entry when nothing else holds it, so the map does not grow without bound.
    fn release(&self, key: &str) {
        let mut locks = self.locks.lock();
        if locks
            .get(key)
            .is_some_and(|lock| Arc::strong_count(lock) <= 2)
        {
            locks.remove(key);
        }
    }

    /// How many keys currently have a lock entry.
    pub fn len(&self) -> usize {
        self.locks.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn runs_the_operation_when_nothing_is_cached() {
        let flight = SingleFlight::new();
        let value = flight
            .run::<_, std::convert::Infallible, _, _>("linear", async || Ok(None), async || Ok(7))
            .await
            .expect("a value");
        assert_eq!(value, 7);
    }

    #[tokio::test]
    async fn reuses_a_value_that_appeared_while_waiting() {
        let flight = SingleFlight::new();
        let value = flight
            .run::<_, std::convert::Infallible, _, _>(
                "linear",
                async || Ok(Some(42)),
                async || panic!("the operation must not run"),
            )
            .await
            .expect("a value");
        assert_eq!(value, 42);
    }

    #[tokio::test]
    async fn admits_only_one_refresh_per_key() {
        let flight = Arc::new(SingleFlight::new());
        let refreshes = Arc::new(AtomicUsize::new(0));
        let cached = Arc::new(Mutex::new(None::<usize>));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let flight = Arc::clone(&flight);
            let refreshes = Arc::clone(&refreshes);
            let cached = Arc::clone(&cached);
            handles.push(tokio::spawn(async move {
                flight
                    .run::<_, std::convert::Infallible, _, _>(
                        "linear",
                        {
                            let cached = Arc::clone(&cached);
                            async move || Ok(*cached.lock())
                        },
                        {
                            let refreshes = Arc::clone(&refreshes);
                            let cached = Arc::clone(&cached);
                            async move || {
                                let value = refreshes.fetch_add(1, Ordering::SeqCst) + 1;
                                tokio::task::yield_now().await;
                                *cached.lock() = Some(value);
                                Ok(value)
                            }
                        },
                    )
                    .await
                    .expect("a value")
            }));
        }
        let mut values = Vec::new();
        for handle in handles {
            values.push(handle.await.expect("joined"));
        }

        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert!(values.iter().all(|value| *value == 1), "{values:?}");
    }

    #[tokio::test]
    async fn different_keys_do_not_block_each_other() {
        let flight = SingleFlight::new();
        let refreshes = AtomicUsize::new(0);
        for key in ["linear", "notion"] {
            flight
                .run::<_, std::convert::Infallible, _, _>(
                    key,
                    async || Ok(None),
                    async || {
                        refreshes.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .await
                .expect("ran");
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn releases_the_lock_entry_after_the_last_caller() {
        let flight = SingleFlight::new();
        flight
            .run::<_, std::convert::Infallible, _, _>("linear", async || Ok(None), async || Ok(()))
            .await
            .expect("ran");
        assert!(flight.is_empty());
    }

    #[tokio::test]
    async fn a_failing_operation_does_not_poison_the_key() {
        let flight = SingleFlight::new();
        let failed = flight
            .run::<(), &str, _, _>("linear", async || Ok(None), async || Err("boom"))
            .await;
        assert_eq!(failed, Err("boom"));
        let value = flight
            .run::<_, &str, _, _>("linear", async || Ok(None), async || Ok(1))
            .await
            .expect("a value");
        assert_eq!(value, 1);
    }
}
