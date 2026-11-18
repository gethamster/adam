//! Native channel callback scope, bound to the exact shared context on each future poll.
//!
//! A shared virtual slot could expose one concurrent callback's authority to another callback or
//! model tool. This poll scope follows only the actual callback future and never enters JSON.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use adam_definitions::channel::ChannelEventCompletion;

use crate::SharedContext;

#[derive(Clone)]
struct Binding {
    context: SharedContext,
    completion: Option<Arc<dyn ChannelEventCompletion>>,
}

thread_local! {
    static CURRENT: RefCell<Vec<Binding>> = const { RefCell::new(Vec::new()) };
}

/// Returns authority only from this actual callback's current poll and exact context identity.
/// Retaining it does not extend callback lifetime; the session refuses a stale unbegun value.
pub fn channel_event_completion(
    context: &SharedContext,
) -> Option<Arc<dyn ChannelEventCompletion>> {
    CURRENT.with(|stack| {
        stack
            .borrow()
            .last()
            .filter(|binding| Arc::ptr_eq(&binding.context, context))
            .and_then(|binding| binding.completion.clone())
    })
}

struct PollScope;
impl Drop for PollScope {
    fn drop(&mut self) {
        CURRENT.with(|stack| {
            stack.borrow_mut().pop();
        });
    }
}

pin_project_lite::pin_project! {
    /// Framework-only scope around the actual adapter event handler invocation.
    pub struct ChannelCompletionScope<F> {
        binding: Binding,
        #[pin]
        future: F,
    }
}

impl<F: Future> Future for ChannelCompletionScope<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        CURRENT.with(|stack| stack.borrow_mut().push(this.binding.clone()));
        let _scope = PollScope;
        this.future.poll(cx)
    }
}

/// Framework-only: bind one native callback future; no durable context key can install this.
#[doc(hidden)]
pub fn scope_channel_event_completion<F: Future>(
    context: SharedContext,
    completion: Option<Arc<dyn ChannelEventCompletion>>,
    future: F,
) -> ChannelCompletionScope<F> {
    ChannelCompletionScope {
        binding: Binding {
            context,
            completion,
        },
        future,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ContextContainer, share};
    use adam_definitions::channel::ChannelCompletionLease;

    struct Native(&'static str);
    impl ChannelEventCompletion for Native {
        fn owner_id(&self) -> &str {
            self.0
        }
        fn begin(
            &self,
        ) -> adam_definitions::BoxFuture<
            '_,
            Result<Arc<dyn ChannelCompletionLease>, adam_definitions::BoxError>,
        > {
            Box::pin(async { Err("scope fixture never begins effects".into()) })
        }
    }
    async fn yielding() {
        let mut first = true;
        futures::future::poll_fn(move |cx| {
            if first {
                first = false;
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await
    }
    #[test]
    fn concurrent_callbacks_and_nested_empty_scopes_cannot_borrow_other_authority() {
        futures::executor::block_on(async {
            let context = share(ContextContainer::new());
            let other = share(ContextContainer::new());
            assert!(channel_event_completion(&context).is_none());
            let a = scope_channel_event_completion(
                context.clone(),
                Some(Arc::new(Native("a"))),
                async {
                    for _ in 0..2 {
                        assert_eq!(channel_event_completion(&context).unwrap().owner_id(), "a");
                        assert!(channel_event_completion(&other).is_none());
                        yielding().await;
                    }
                    scope_channel_event_completion(context.clone(), None, async {
                        assert!(channel_event_completion(&context).is_none());
                        yielding().await;
                        assert!(channel_event_completion(&context).is_none());
                    })
                    .await;
                    assert_eq!(channel_event_completion(&context).unwrap().owner_id(), "a");
                    assert!(
                        crate::serialize_context(&context.lock())
                            .unwrap()
                            .is_empty()
                    );
                },
            );
            let b = scope_channel_event_completion(
                context.clone(),
                Some(Arc::new(Native("b"))),
                async {
                    for _ in 0..3 {
                        assert_eq!(channel_event_completion(&context).unwrap().owner_id(), "b");
                        yielding().await;
                    }
                },
            );
            futures::join!(a, b);
            assert!(channel_event_completion(&context).is_none());
        });
    }
}
