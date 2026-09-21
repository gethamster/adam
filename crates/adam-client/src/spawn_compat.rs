//! Background-task spawning, abstracted over native tokio and wasm32's single-threaded
//! `wasm-bindgen-futures` executor.
//!
//! [`SessionEventStream`](crate::session_event_stream::SessionEventStream) runs one background
//! task per followed session (eve's own client has no such task — it drives everything from the
//! caller's own async context — this is the Rust equivalent of that background fan-out loop).
//! On native that is a real `tokio::spawn` + `JoinHandle::abort()`; wasm32 has no reactor to
//! spawn onto and no OS thread to abort, so [`spawn_loop`] there uses
//! `wasm_bindgen_futures::spawn_local` and [`TaskHandle::abort`] is cooperative: it flips a flag
//! ([`Stopper`]) the loop body checks between iterations. The loop body is written once and
//! takes a [`Stopper`] on both targets — `is_stopped()` is simply always `false` on native, where
//! `abort()` goes through the real `JoinHandle` instead.

use std::future::Future;

/// A running background task. `abort()` is best-effort: native truly cancels it; wasm32 asks the
/// loop to stop at its next cooperative [`Stopper::is_stopped`] check.
pub struct TaskHandle {
    #[cfg(not(target_arch = "wasm32"))]
    inner: tokio::task::JoinHandle<()>,
    #[cfg(target_arch = "wasm32")]
    stop: Stopper,
}

impl TaskHandle {
    pub fn abort(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.abort();
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.stop.stop();
        }
    }
}

/// Cooperative stop flag threaded into a spawned loop body. Real (atomic-backed) on wasm32;
/// always reports `is_stopped() == false` on native, where `TaskHandle::abort()` is a real
/// `JoinHandle::abort()` instead of relying on the loop noticing.
#[derive(Clone, Default)]
pub struct Stopper {
    #[cfg(target_arch = "wasm32")]
    flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl Stopper {
    #[cfg(target_arch = "wasm32")]
    fn stop(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[allow(clippy::unused_self)]
    pub fn is_stopped(&self) -> bool {
        #[cfg(target_arch = "wasm32")]
        {
            self.flag.load(std::sync::atomic::Ordering::SeqCst)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            false
        }
    }
}

/// Spawns a loop body built from a [`Stopper`] and returns a handle that can request it stop.
///
/// `make_fut` receives the same `Stopper` its future closes over, so the loop can check
/// `stop.is_stopped()` between iterations. The future runs to completion on its own when the
/// stream it drives ends; `TaskHandle::abort()` is for early disposal.
#[cfg(not(target_arch = "wasm32"))]
pub fn spawn_loop<F>(make_fut: impl FnOnce(Stopper) -> F) -> TaskHandle
where
    F: Future<Output = ()> + Send + 'static,
{
    let stop = Stopper::default();
    TaskHandle {
        inner: tokio::spawn(make_fut(stop)),
    }
}

#[cfg(target_arch = "wasm32")]
pub fn spawn_loop<F>(make_fut: impl FnOnce(Stopper) -> F) -> TaskHandle
where
    F: Future<Output = ()> + 'static,
{
    let stop = Stopper::default();
    wasm_bindgen_futures::spawn_local(make_fut(stop.clone()));
    TaskHandle { stop }
}

/// Fire-and-forget spawn with no handle (used for the reader-drop cleanup task, which nothing
/// ever aborts).
#[cfg(not(target_arch = "wasm32"))]
pub fn spawn_detached(fut: impl Future<Output = ()> + Send + 'static) {
    tokio::spawn(fut);
}

#[cfg(target_arch = "wasm32")]
pub fn spawn_detached(fut: impl Future<Output = ()> + 'static) {
    wasm_bindgen_futures::spawn_local(fut);
}
