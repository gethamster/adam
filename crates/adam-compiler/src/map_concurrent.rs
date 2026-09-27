//! Bounded-concurrency mapping that drains started work before rejecting, then reports the first
//! failure by input order (`shared/map-concurrent.ts`'s `mapConcurrent`).
//!
//! eve bounds concurrent *async* calls on Node's single-threaded event loop: a worker pool of
//! `concurrency` async loops each pull the next index and await it in turn. adam's compiler has no
//! event loop, so [`map_concurrent`] bounds real OS threads instead, over [`std::thread::scope`],
//! keeping the same contract: once any call fails, no further call starts, but every call already
//! in flight still runs to completion before the first failure (by input order) is returned.
//!
//! eve's only callers (`internal/workflow-bundle/builder.ts`, `internal/authored-runtime-modules.ts`)
//! are bundler-internal file processing that adam's compiler has no equivalent for (see
//! `internal/workflow-bundle/*` in `docs/TEST-PARITY.md`, adapted); the utility itself tests generic
//! concurrency semantics with no JS-specific behavior, so it is ported in full here rather than
//! marked eve-only.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Failure from [`map_concurrent`]: an invalid `concurrency`, or the first operation failure seen,
/// by input order (`mapConcurrent` throws either a `"Concurrency must be a positive integer."`
/// error or the first rejection it observes).
#[derive(Debug)]
pub enum MapConcurrentError<E> {
    /// `concurrency` was `0`. eve also rejects a non-integer concurrency (e.g. `1.5`); `usize`
    /// cannot express that case, so there is nothing to check for it.
    InvalidConcurrency,
    /// The first failure any in-flight call reported, by input order.
    Operation(E),
}

impl<E: std::fmt::Display> std::fmt::Display for MapConcurrentError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConcurrency => write!(f, "concurrency must be a positive integer"),
            Self::Operation(error) => write!(f, "{error}"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for MapConcurrentError<E> {}

/// Runs `operation` over `values` with at most `concurrency` calls in flight at once, returning
/// results in input order (`mapConcurrent`).
///
/// Once one call fails, no further call is started, but every call already in flight still runs
/// to completion; the first failure by input order is then returned.
///
/// # Errors
///
/// Returns [`MapConcurrentError::InvalidConcurrency`] when `concurrency` is `0`, or
/// [`MapConcurrentError::Operation`] with the first in-flight failure, by input order.
pub fn map_concurrent<T, R, E>(
    values: &[T],
    concurrency: usize,
    operation: impl Fn(&T, usize) -> Result<R, E> + Sync,
) -> Result<Vec<R>, MapConcurrentError<E>>
where
    T: Sync,
    R: Send,
    E: Send,
{
    if concurrency == 0 {
        return Err(MapConcurrentError::InvalidConcurrency);
    }
    let len = values.len();
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let failure: Mutex<Option<E>> = Mutex::new(None);
    let results: Mutex<Vec<Option<R>>> = Mutex::new((0..len).map(|_| None).collect());

    std::thread::scope(|scope| {
        for _ in 0..concurrency.min(len) {
            scope.spawn(|| {
                while !failed.load(Ordering::SeqCst) {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    if index >= len {
                        break;
                    }
                    match operation(&values[index], index) {
                        Ok(value) => results.lock().unwrap()[index] = Some(value),
                        Err(error) => {
                            if !failed.swap(true, Ordering::SeqCst) {
                                *failure.lock().unwrap() = Some(error);
                            }
                        }
                    }
                }
            });
        }
    });

    if let Some(error) = failure.into_inner().unwrap() {
        return Err(MapConcurrentError::Operation(error));
    }
    Ok(results
        .into_inner()
        .unwrap()
        .into_iter()
        .map(|value| value.expect("every index below `len` was assigned by a worker"))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::sync::{Arc, Barrier};

    // --- eve `shared/map-concurrent.test.ts` --------------------------------------------------

    /// eve: "bounds in-flight work and retains input order".
    #[test]
    fn bounds_in_flight_work_and_retains_input_order() {
        let active = AtomicUsize::new(0);
        let maximum = AtomicUsize::new(0);
        // Both workers' first pull is index 0 and index 1: force them to overlap so `maximum`
        // deterministically reaches 2 rather than depending on thread-scheduling timing.
        let barrier = Barrier::new(2);
        let values = [3i32, 2, 1, 0];

        let result = map_concurrent(&values, 2, |value, index| {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            maximum.fetch_max(current, Ordering::SeqCst);
            if index < 2 {
                barrier.wait();
            }
            active.fetch_sub(1, Ordering::SeqCst);
            Ok::<i32, std::convert::Infallible>(value * 2)
        })
        .unwrap();

        assert_eq!(result, vec![6, 4, 2, 0]);
        assert_eq!(maximum.load(Ordering::SeqCst), 2);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    /// eve: "drains started work before rejecting and stops scheduling". Ported over real OS
    /// threads (see the module doc): a 3-party barrier stands in for eve's synchronous-dispatch
    /// guarantee that both of the first two calls start before either observes a peer's failure,
    /// and `started`'s order is checked as a set rather than eve's exact `[0, 1]`, since a thread
    /// pool has no deterministic start order.
    #[test]
    fn drains_started_work_before_rejecting_and_stops_scheduling() {
        let started: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::new(Barrier::new(3)); // both workers, plus this test thread
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let values = Arc::new(vec![0i32, 1, 2]);

        let handle = {
            let started = Arc::clone(&started);
            let arrived = Arc::clone(&arrived);
            let release_rx = Arc::clone(&release_rx);
            let values = Arc::clone(&values);
            std::thread::spawn(move || {
                map_concurrent(&values, 2, |value, _index| {
                    started.lock().unwrap().push(*value);
                    arrived.wait();
                    if *value == 0 {
                        return Err("failed");
                    }
                    release_rx.lock().unwrap().recv().unwrap();
                    Ok(*value)
                })
            })
        };

        arrived.wait();
        assert!(!handle.is_finished());
        let mut seen = started.lock().unwrap().clone();
        seen.sort_unstable();
        assert_eq!(seen, vec![0, 1]);

        release_tx.send(()).unwrap();
        let result = handle.join().unwrap();
        assert!(matches!(
            result,
            Err(MapConcurrentError::Operation("failed"))
        ));
        // The third value is never started: the loop stops scheduling once index 0 fails.
        assert_eq!(started.lock().unwrap().len(), 2);
    }

    /// eve: "handles empty inputs and rejects invalid concurrency". eve also rejects a
    /// non-integer concurrency (`1.5`); `usize` cannot represent that, so only the `0` case ports.
    #[test]
    fn handles_empty_inputs_and_rejects_invalid_concurrency() {
        let empty: [i32; 0] = [];
        let result = map_concurrent(&empty, 8, |_, _| Ok::<i32, std::convert::Infallible>(1));
        assert_eq!(result.unwrap(), Vec::<i32>::new());

        assert!(matches!(
            map_concurrent(&empty, 0, |_, _| Ok::<i32, std::convert::Infallible>(1)),
            Err(MapConcurrentError::InvalidConcurrency)
        ));
    }
}
