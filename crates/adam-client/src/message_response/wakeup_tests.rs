//! Drive the real observer/cancellation path at the state-check → Notify-registration edge.
use super::*;
use adam_protocol::message::{EventMeta, TurnStartedData};
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Poll, Wake, Waker};

struct ResolveOnWake {
    future: Mutex<Option<BoxFuture<'static, ()>>>,
    finished: AtomicBool,
}

impl ResolveOnWake {
    fn poll(&self, waker: &Waker) -> Poll<()> {
        let mut slot = self.future.lock().unwrap();
        let result = slot
            .as_mut()
            .expect("resolver polled after completion")
            .as_mut()
            .poll(&mut Context::from_waker(waker));
        if result.is_ready() {
            slot.take();
            self.finished.store(true, Ordering::SeqCst);
        }
        result
    }
}

impl Wake for ResolveOnWake {
    fn wake(self: Arc<Self>) {
        // Tokio's fair mutex has granted this producer the permit. Resolve before
        // returning to the reader's guard drop, without a scheduler/timing assumption.
        assert!(self.poll(Waker::noop()).is_ready());
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.clone().wake();
    }
}

async fn cancellation_at_guard_release(started: bool, resumed: bool) {
    let body = if started {
        StreamEventBody::TurnStarted(TurnStartedData {
            sequence: 1,
            turn_id: "turn-race".into(),
            trace: None,
        })
    } else if resumed {
        StreamEventBody::InputResolved(adam_protocol::message::InputResolvedData {
            resolutions: Vec::new(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-race".into(),
        })
    } else {
        StreamEventBody::SessionWaiting(
            serde_json::from_value(serde_json::json!({
                "continuationToken":"session-race", "wait":"next-user-message"
            }))
            .unwrap(),
        )
    };
    let event = StreamEvent {
        body,
        meta: Some(EventMeta {
            at: "fixture".into(),
            id: None,
            delivery_ids: None,
        }),
    };
    let callbacks = Arc::new(AtomicUsize::new(0));
    let recorded = callbacks.clone();
    let response = MessageResponse::new_with_turn_resume(
        "session-race".into(),
        None,
        Arc::new(move |turn_id| {
            assert_eq!(turn_id, "turn-race");
            recorded.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(CancelTurnResult::Accepted {
                    session_id: "session-race".into(),
                })
            })
        }),
        Arc::new(move |_| Box::pin(futures::stream::iter([Ok(event.clone())]))),
        resumed.then(|| {
            let candidate = Arc::new(ResumedTurn::default());
            *candidate.turn.lock().unwrap() = Some("turn-race".into());
            assert!(candidate.initialized.set(Default::default()).is_ok());
            candidate
        }),
    );
    let held = response.turn_id.decided.lock().await;
    let mut cancel = Box::pin(response.cancel());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(cancel.as_mut().poll(&mut cx).is_pending());
    let mut observed = response.events();
    let producer = Arc::new(ResolveOnWake {
        future: Mutex::new(Some(Box::pin(async move {
            assert!(observed.next().await.unwrap().is_ok());
        }))),
        finished: AtomicBool::new(false),
    });
    // Queue the observer behind cancel's already-queued read of the same cell.
    let producer_waker = Waker::from(producer.clone());
    assert!(producer.poll(&producer_waker).is_pending());
    drop(held);
    // Its read observes undecided state. Dropping that guard synchronously wakes
    // the observer, which resolves/notifies before cancel can continue awaiting.
    let result = cancel.as_mut().poll(&mut cx);
    assert!(producer.finished.load(Ordering::SeqCst));
    let Poll::Ready(result) = result else {
        panic!("turn-id completion notification was lost");
    };
    assert_eq!(
        result.unwrap(),
        if started || resumed {
            CancelTurnResult::Accepted {
                session_id: "session-race".into(),
            }
        } else {
            CancelTurnResult::NoActiveTurn
        }
    );
    assert_eq!(
        callbacks.load(Ordering::SeqCst),
        usize::from(started || resumed)
    );
}

#[tokio::test]
async fn cancel_observes_a_turn_start_resolved_during_its_cell_guard_drop() {
    cancellation_at_guard_release(true, false).await;
}

#[tokio::test]
async fn cancel_observes_a_boundary_resolved_during_its_cell_guard_drop() {
    cancellation_at_guard_release(false, false).await;
}

#[tokio::test]
async fn cancel_observes_a_resumed_turn_resolved_during_its_cell_guard_drop() {
    cancellation_at_guard_release(false, true).await;
}
