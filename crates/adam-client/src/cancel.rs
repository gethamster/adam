//! A minimal cooperative cancellation signal, standing in for the DOM `AbortSignal` eve's
//! client threads through every request and stream (`signal?: AbortSignal` throughout
//! `client/*.ts`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::BoxFuture;
use tokio::sync::Notify;

/// A cheaply cloneable cancellation flag. Cloned handles observe the same cancellation.
#[derive(Clone, Default, Debug)]
pub struct CancelSignal {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
    /// `AbortSignal.any(...)`: this signal also reads as cancelled once any parent is.
    parents: Arc<Vec<CancelSignal>>,
}

impl CancelSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// `AbortSignal.any(signals)`: a signal that is cancelled once any of `signals` is (or
    /// once it is cancelled itself).
    pub fn any(signals: impl IntoIterator<Item = CancelSignal>) -> Self {
        Self {
            parents: Arc::new(signals.into_iter().collect()),
            ..Self::default()
        }
    }

    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) || self.parents.iter().any(Self::is_cancelled)
    }

    /// Resolves once this signal is cancelled; resolves immediately if already cancelled.
    pub async fn cancelled(&self) {
        self.wait().await;
    }

    fn wait(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if self.parents.is_empty() {
                return self.own_cancelled().await;
            }
            let mut waits: Vec<BoxFuture<'_, ()>> = vec![Box::pin(self.own_cancelled())];
            for parent in self.parents.iter() {
                waits.push(parent.wait());
            }
            futures::future::select_all(waits).await;
        })
    }

    async fn own_cancelled(&self) {
        let notified = self.notify.notified();
        futures::pin_mut!(notified);
        notified.as_mut().enable();
        if self.cancelled.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_wakes_waiters_and_is_idempotent() {
        let signal = CancelSignal::new();
        assert!(!signal.is_cancelled());
        let waiter = signal.clone();
        let handle = tokio::spawn(async move {
            waiter.cancelled().await;
        });
        signal.cancel();
        signal.cancel();
        handle.await.unwrap();
        assert!(signal.is_cancelled());
    }

    #[tokio::test]
    async fn any_follows_every_parent() {
        let first = CancelSignal::new();
        let second = CancelSignal::new();
        let combined = CancelSignal::any([first.clone(), second.clone()]);
        assert!(!combined.is_cancelled());
        let waiter = combined.clone();
        let handle = tokio::spawn(async move { waiter.cancelled().await });
        second.cancel();
        handle.await.unwrap();
        assert!(combined.is_cancelled());
        assert!(!first.is_cancelled());
    }
}
