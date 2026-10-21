//! Opaque approval revalidation marker, scoped to polling one policy future.
use std::cell::Cell;
use std::future::Future;
thread_local! { static RECHECK: Cell<bool> = const { Cell::new(false) }; }
struct Restore(bool);
impl Drop for Restore {
    fn drop(&mut self) {
        RECHECK.set(self.0);
    }
}

pub fn is_approval_recheck() -> bool {
    RECHECK.get()
}

/// Wrap an async block that constructs and awaits the policy, so even synchronous callback
/// setup observes the marker. Parallel policy futures retain independent polling scopes.
pub async fn with_approval_recheck<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    std::future::poll_fn(move |context| {
        let _restore = Restore(RECHECK.replace(true));
        future.as_mut().poll(context)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;
    #[test]
    fn marks_only_the_recheck_future_even_when_it_yields_next_to_an_initial_policy() {
        futures::executor::block_on(async {
            assert!(!is_approval_recheck());
            let mut first = true;
            let recheck = with_approval_recheck(futures::future::poll_fn(move |cx| {
                assert!(is_approval_recheck());
                if first {
                    first = false;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(7)
                }
            }));
            let initial = async {
                assert!(!is_approval_recheck());
                11
            };
            assert_eq!(futures::join!(recheck, initial), (7, 11));
            assert!(!is_approval_recheck());
        });
    }
    #[test]
    fn nested_rechecks_restore_the_parent_marker_and_leave_no_scope_after_a_panic() {
        let failed = std::panic::catch_unwind(|| {
            futures::executor::block_on(with_approval_recheck(async {
                assert!(is_approval_recheck());
                with_approval_recheck(async {
                    assert!(is_approval_recheck());
                })
                .await;
                assert!(is_approval_recheck());
                panic!("policy failed");
            }))
        });
        let panic = failed.expect_err("the policy panic must propagate");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"policy failed"));
        assert!(!is_approval_recheck());
    }
}
