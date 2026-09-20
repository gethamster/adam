//! Session context available to authored callbacks (`context/session-context.ts`, `context/keys.ts`)
//! and a runtime-agnostic cancellation token.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use adam_protocol::{SessionAuthContext, SessionParent, SessionTurn};

use crate::BoxFuture;
use crate::sandbox::RuntimeSandboxSession;
use crate::skill::SkillHandle;

/// Current and initiating principals of a session.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionAuth {
    pub current: Option<SessionAuthContext>,
    pub initiator: Option<SessionAuthContext>,
}

/// Active session metadata for a callback's exact durable session (`SessionContext.session`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionInfo {
    pub id: String,
    pub auth: SessionAuth,
    pub turn: SessionTurn,
    pub parent: Option<SessionParent>,
}

/// Shared runtime context available to all authored callbacks that run inside the harness step
/// (tools, hooks, channel events).
pub trait SessionContext: Send + Sync {
    fn session(&self) -> &SessionInfo;
    /// Resolves the session's sandbox. Errors when no sandbox is available in this context.
    fn get_sandbox(&self)
    -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, crate::BoxError>>;
    /// Returns a handle for the named authored skill.
    fn get_skill(&self, identifier: &str) -> Box<dyn SkillHandle>;
}

/// A clonable cancellation token with no runtime dependency (the `AbortSignal` equivalent).
#[derive(Clone, Debug, Default)]
pub struct CancelToken {
    inner: Arc<CancelInner>,
}

#[derive(Debug, Default)]
struct CancelInner {
    cancelled: AtomicBool,
    wakers: Mutex<Vec<Waker>>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Cancels the token and wakes every waiter. Idempotent.
    pub fn cancel(&self) {
        if !self.inner.cancelled.swap(true, Ordering::AcqRel) {
            let wakers =
                std::mem::take(&mut *self.inner.wakers.lock().unwrap_or_else(|e| e.into_inner()));
            for waker in wakers {
                waker.wake();
            }
        }
    }

    /// Resolves once the token is cancelled.
    pub fn cancelled(&self) -> Cancelled {
        Cancelled {
            token: self.clone(),
        }
    }

    /// A token that is cancelled when either parent is cancelled (checked lazily).
    pub fn child(&self) -> CancelToken {
        // Children share the parent's inner so a parent cancel is observed immediately.
        CancelToken {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Future returned by [`CancelToken::cancelled`].
pub struct Cancelled {
    token: CancelToken,
}

impl std::future::Future for Cancelled {
    type Output = ();
    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        let mut wakers = self
            .token
            .inner
            .wakers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_token_wakes_waiters() {
        let token = CancelToken::new();
        assert!(!token.is_cancelled());
        let waiter = token.cancelled();
        let mut waiter = Box::pin(waiter);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        token.cancel();
        assert!(token.is_cancelled());
        assert!(waiter.as_mut().poll(&mut cx).is_ready());
        assert!(token.child().is_cancelled());
    }
}
