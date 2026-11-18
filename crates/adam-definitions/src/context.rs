//! Session context available to authored callbacks (`context/session-context.ts`, `context/keys.ts`)
//! and a runtime-agnostic cancellation token.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use adam_protocol::{SessionParent, SessionTurn};

use crate::BoxFuture;
use crate::sandbox::RuntimeSandboxSession;
use crate::skill::SkillHandle;

/// Current and initiating principals of a session (the wire type lives in `adam-protocol`).
pub use adam_protocol::SessionAuth;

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
    /// Verified approval capability, present only in the actual approved connection call.
    fn approval(&self) -> Option<&crate::approved_call::ApprovedCall> {
        None
    }
    /// Resolves the session's sandbox. Errors when no sandbox is available in this context.
    fn get_sandbox(&self)
    -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, crate::BoxError>>;
    /// Returns a handle for the named authored skill. Errors when skill access is unavailable in
    /// this context.
    fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, crate::BoxError>;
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
    /// Tokens whose cancellation also cancels this one (`AbortSignal.any`).
    parents: Vec<CancelToken>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
            || self.inner.parents.iter().any(CancelToken::is_cancelled)
    }

    /// A token cancelled when any of `parents` is cancelled or when it is cancelled itself
    /// (`AbortSignal.any`). Distinct from every parent.
    pub fn any(parents: impl IntoIterator<Item = CancelToken>) -> CancelToken {
        CancelToken {
            inner: Arc::new(CancelInner {
                cancelled: AtomicBool::new(false),
                wakers: Mutex::new(Vec::new()),
                parents: parents.into_iter().collect(),
            }),
        }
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
        // Register with this token and every parent so a parent cancel wakes us too.
        let mut chain: Vec<&CancelToken> = vec![&self.token];
        let mut index = 0;
        while index < chain.len() {
            let token = chain[index];
            for parent in &token.inner.parents {
                chain.push(parent);
            }
            index += 1;
        }
        for token in chain {
            let mut wakers = token.inner.wakers.lock().unwrap_or_else(|e| e.into_inner());
            if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
                wakers.push(cx.waker().clone());
            }
        }
        if self.token.is_cancelled() {
            return Poll::Ready(());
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

    #[test]
    fn any_token_follows_its_parents() {
        let turn = CancelToken::new();
        let call = CancelToken::new();
        let bound = CancelToken::any([turn.clone(), call.clone()]);
        assert!(!bound.is_cancelled());
        let mut waiter = Box::pin(bound.cancelled());
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        turn.cancel();
        assert!(bound.is_cancelled());
        assert!(!call.is_cancelled());
        assert!(waiter.as_mut().poll(&mut cx).is_ready());
    }
}
