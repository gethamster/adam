//! Port of eve's `cli/dev/tui/steering-stream.ts`.
//!
//! Follows accepted messages through their boundary, including a send racing settlement.
//! Delivery responses may overlap; stream event IDs deduplicate them.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_client::cancel::CancelSignal;
use adam_protocol::event_dedupe::EventDeduper;
use adam_protocol::message::StreamEvent;
use futures::stream::{Stream, StreamExt};
use tokio::sync::Mutex as AsyncMutex;

use crate::errors::{TuiError, TuiResult};

/// One source of session events the merged stream drains (eve's `AsyncIterable<MessageStreamEvent>`).
pub type EventStream = Pin<Box<dyn Stream<Item = StreamEvent> + Send>>;

/// The session capability [`SteeringStream`] needs to admit a steering message mid-turn.
///
/// eve threads an inline object typed `{ send(message, { turnPolicy: "steer", signal }):
/// Promise<AsyncIterable<MessageStreamEvent>> }`; adam names that shape as a trait so the
/// production client and test doubles satisfy the same seam.
#[async_trait::async_trait]
pub trait SteeringSession: Send + Sync {
    /// Sends `message` with `turnPolicy: "steer"`, cancellable via `signal`.
    async fn send(&self, message: &str, signal: CancelSignal) -> TuiResult<EventStream>;
}

/// The state [`SteeringStream`] shares between its `send` side and its iterator side (eve keeps
/// these as private fields on the class itself; adam moves them behind an `Arc` so a drained
/// [`EventStream`] can outlive a borrow of the handle that produced it).
struct Inner {
    session: Arc<dyn SteeringSession>,
    pending: AsyncMutex<VecDeque<EventStream>>,
    closed: AtomicBool,
    cancel: CancelSignal,
}

impl Inner {
    fn abort(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.cancel.cancel();
    }
}

/// eve's `SteeringStream`.
///
/// Wraps the turn's active event stream. [`SteeringStream::send`] admits a steering message
/// immediately — it neither cancels nor waits for the active stream — and queues the accepted
/// response's stream to be drained after it, in send order. [`SteeringStream::events`] merges
/// every queued source into one stream: events are deduplicated by id (a delivery response can
/// overlap the stream it followed), and every turn-boundary event is swallowed except the very
/// last one, which closes the merged stream. Cloning shares the same underlying queue, mirroring
/// eve's single mutable object.
#[derive(Clone)]
pub struct SteeringStream {
    inner: Arc<Inner>,
}

impl SteeringStream {
    /// eve's constructor: seeds the merge with the turn's already-open `initial` stream.
    #[must_use]
    pub fn new(initial: EventStream, session: Arc<dyn SteeringSession>) -> Self {
        let mut pending = VecDeque::new();
        pending.push_back(initial);
        Self {
            inner: Arc::new(Inner {
                session,
                pending: AsyncMutex::new(pending),
                closed: AtomicBool::new(false),
                cancel: CancelSignal::new(),
            }),
        }
    }

    /// eve's `send`.
    ///
    /// Admits `message` with `turnPolicy: "steer"` right away. Handles failure immediately even
    /// if the initial stream has not finished: on success, the accepted response's stream is
    /// queued to be drained in [`SteeringStream::events`]; on failure, nothing is queued and the
    /// error propagates to the caller.
    ///
    /// # Errors
    /// Returns an error when the stream has already ended ([`SteeringStream::abort`] was called,
    /// or the merged stream ran to completion), or when the session rejects the send.
    pub async fn send(&self, message: &str) -> TuiResult<()> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(TuiError::Other(
                "The active stream ended before steering was sent.".into(),
            ));
        }
        let stream = self
            .inner
            .session
            .send(message, self.inner.cancel.clone())
            .await?;
        self.inner.pending.lock().await.push_back(stream);
        Ok(())
    }

    /// eve's `abort`: closes the stream and cancels every in-flight and future send's signal.
    /// Idempotent.
    pub fn abort(&self) {
        self.inner.abort();
    }

    /// eve's `[Symbol.asyncIterator]`.
    ///
    /// Drains every queued source in send order: each source's events are deduplicated by id and
    /// yielded as they arrive, except a turn-boundary event, which is held back (superseded
    /// sources settling on the same boundary must not each close the stream) until every source
    /// is drained, at which point the last-seen boundary — if any — is yielded to close the
    /// stream. Aborts when the merge completes, matching eve's `finally { this.abort(); }`.
    #[must_use = "Poll the event stream to receive steering events"]
    pub fn events(&self) -> EventStream {
        let state = DrainState {
            inner: Arc::clone(&self.inner),
            seen: EventDeduper::new(),
            boundary: None,
            current: None,
            done: false,
        };
        Box::pin(futures::stream::unfold(state, drain_step))
    }
}

struct DrainState {
    inner: Arc<Inner>,
    seen: EventDeduper,
    boundary: Option<StreamEvent>,
    current: Option<EventStream>,
    done: bool,
}

async fn drain_step(mut state: DrainState) -> Option<(StreamEvent, DrainState)> {
    if state.done {
        state.inner.abort();
        return None;
    }
    loop {
        if let Some(current) = state.current.as_mut() {
            match current.next().await {
                Some(event) => {
                    if !state.seen.admit(&event) {
                        continue;
                    }
                    if event.is_current_turn_boundary_event() {
                        state.boundary = Some(event);
                        state.current = None;
                        continue;
                    }
                    return Some((event, state));
                }
                None => {
                    state.current = None;
                    continue;
                }
            }
        }

        let next_source = {
            let mut pending = state.inner.pending.lock().await;
            pending.pop_front()
        };
        match next_source {
            Some(source) => state.current = Some(source),
            None => {
                if let Some(boundary) = state.boundary.take() {
                    state.done = true;
                    return Some((boundary, state));
                }
                state.inner.abort();
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::{
        create_message_received_event, create_session_waiting_event, stamp_test_events,
    };
    use adam_protocol::user_content::UserContent;
    use tokio::sync::{Mutex as TokioMutex, oneshot};

    fn iterate(events: Vec<StreamEvent>) -> EventStream {
        Box::pin(futures::stream::iter(events))
    }

    async fn collect(mut stream: EventStream) -> Vec<StreamEvent> {
        let mut out = Vec::new();
        while let Some(event) = stream.next().await {
            out.push(event);
        }
        out
    }

    /// A session whose `send` resolves once, to a pre-built response stream, and panics if
    /// called a second time — every test here sends at most once per scripted session.
    struct OnceSession {
        response: TokioMutex<Option<EventStream>>,
    }

    impl OnceSession {
        fn boxed(response: EventStream) -> Arc<dyn SteeringSession> {
            Arc::new(Self {
                response: TokioMutex::new(Some(response)),
            })
        }
    }

    #[async_trait::async_trait]
    impl SteeringSession for OnceSession {
        async fn send(&self, _message: &str, _signal: CancelSignal) -> TuiResult<EventStream> {
            Ok(self
                .response
                .lock()
                .await
                .take()
                .expect("session.send called at most once in this fixture"))
        }
    }

    /// A session whose `send` always fails.
    struct FailingSession;

    #[async_trait::async_trait]
    impl SteeringSession for FailingSession {
        async fn send(&self, _message: &str, _signal: CancelSignal) -> TuiResult<EventStream> {
            Err(TuiError::Other("send failed".to_string()))
        }
    }

    /// A session that records every cancellation signal it was handed and resolves immediately
    /// to an empty stream.
    struct RecordingSession {
        signals: std::sync::Mutex<Vec<CancelSignal>>,
    }

    #[async_trait::async_trait]
    impl SteeringSession for RecordingSession {
        async fn send(&self, _message: &str, signal: CancelSignal) -> TuiResult<EventStream> {
            self.signals.lock().unwrap().push(signal);
            Ok(iterate(Vec::new()))
        }
    }

    /// A session whose `send` reports the message it was called with over a channel before
    /// blocking on a second channel — lets a test observe that the call happened eagerly,
    /// independent of when the caller awaits the returned future.
    struct GatedSession {
        called: TokioMutex<Option<oneshot::Sender<String>>>,
        release: TokioMutex<Option<oneshot::Receiver<()>>>,
    }

    #[async_trait::async_trait]
    impl SteeringSession for GatedSession {
        async fn send(&self, message: &str, _signal: CancelSignal) -> TuiResult<EventStream> {
            if let Some(tx) = self.called.lock().await.take() {
                let _ = tx.send(message.to_string());
            }
            if let Some(rx) = self.release.lock().await.take() {
                let _ = rx.await;
            }
            Ok(iterate(Vec::new()))
        }
    }

    /// A `message.received` body for a fixture. Bodies are stamped together, in one
    /// [`stamp_test_events`] call per test, so their ids stay sequential and distinct — stamping
    /// each one individually would hand every event the same `evt_test_0000` id and defeat the
    /// deduper entirely.
    fn message_body(
        text: &str,
        sequence: u64,
        turn_id: &str,
    ) -> adam_protocol::message::StreamEventBody {
        create_message_received_event(None, &UserContent::from(text), sequence, turn_id)
    }

    /// A `session.waiting` (turn-boundary) body for a fixture.
    fn waiting_body() -> adam_protocol::message::StreamEventBody {
        create_session_waiting_event("slack:C1:T1")
    }

    #[tokio::test]
    async fn submits_steering_immediately_without_cancelling_or_waiting_for_the_active_stream() {
        let (called_tx, called_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let session: Arc<dyn SteeringSession> = Arc::new(GatedSession {
            called: TokioMutex::new(Some(called_tx)),
            release: TokioMutex::new(Some(release_rx)),
        });
        let stream = SteeringStream::new(iterate(Vec::new()), session);

        let sending = tokio::spawn({
            let stream = stream.clone();
            async move { stream.send("Actually 2025").await }
        });

        // `send` calls the session eagerly, before its own future is awaited to completion —
        // eve's test asserts this by checking `session.send` was called before resolving the
        // mock's promise. There is no spy to assert "called with" against in Rust, so the
        // eagerly-reported message itself carries that assertion.
        let received = called_rx
            .await
            .expect("the session should be invoked before the release gate opens");
        assert_eq!(received, "Actually 2025");

        // eve's mock session also exposes an unused `cancel` spy and asserts it was never
        // called; adam's `SteeringSession` trait has no such method at all, so there is nothing
        // for `send` to have reached for — a stronger, type-level version of the same guarantee.
        release_tx.send(()).expect("release gate has a receiver");
        sending
            .await
            .expect("task did not panic")
            .expect("send resolves once released");
        stream.abort();
    }

    #[tokio::test]
    async fn deduplicates_a_steering_response_on_the_same_turn_and_emits_its_boundary_once() {
        let events = stamp_test_events(vec![
            message_body("first", 0, "turn_0"),
            message_body("steer", 0, "turn_0"),
            waiting_body(),
        ]);
        let session = OnceSession::boxed(iterate(events[1..].to_vec()));
        let stream = SteeringStream::new(iterate(events.clone()), session);

        stream.send("steer").await.expect("send admitted");
        assert_eq!(collect(stream.events()).await, events);
    }

    #[tokio::test]
    async fn follows_a_message_accepted_after_the_original_turn_settled() {
        let events = stamp_test_events(vec![
            message_body("first", 0, "turn_0"),
            waiting_body(),
            message_body("later", 1, "turn_1"),
            waiting_body(),
        ]);
        let session = OnceSession::boxed(iterate(events[2..].to_vec()));
        let stream = SteeringStream::new(iterate(events[..2].to_vec()), session);

        stream.send("later").await.expect("send admitted");
        assert_eq!(
            collect(stream.events()).await,
            vec![events[0].clone(), events[2].clone(), events[3].clone()]
        );
    }

    #[tokio::test]
    async fn skips_an_overlapping_settled_boundary_before_following_the_accepted_turn() {
        let events = stamp_test_events(vec![
            message_body("first", 0, "turn_0"),
            waiting_body(),
            message_body("later", 1, "turn_1"),
            waiting_body(),
        ]);
        // The accepted response overlaps the boundary the initial stream already settled on.
        let session = OnceSession::boxed(iterate(events[1..].to_vec()));
        let stream = SteeringStream::new(iterate(events[..2].to_vec()), session);

        stream.send("later").await.expect("send admitted");
        assert_eq!(
            collect(stream.events()).await,
            vec![events[0].clone(), events[2].clone(), events[3].clone()]
        );
    }

    #[tokio::test]
    async fn aborts_all_accepted_follow_up_responses_when_the_consumer_detaches() {
        // Keep a concretely typed handle alongside the one handed to `SteeringStream` (which
        // needs the trait-object form) so the test can inspect what was recorded afterward.
        let session = Arc::new(RecordingSession {
            signals: std::sync::Mutex::new(Vec::new()),
        });
        let stream = SteeringStream::new(iterate(Vec::new()), session.clone());

        stream.send("first").await.expect("first send admitted");
        stream.send("second").await.expect("second send admitted");
        stream.abort();

        assert!(
            session
                .signals
                .lock()
                .unwrap()
                .iter()
                .all(CancelSignal::is_cancelled)
        );

        let error = stream
            .send("late")
            .await
            .expect_err("stream is closed after abort");
        assert!(error.to_string().contains("active stream ended"));
    }

    #[tokio::test]
    async fn reports_failed_admission_without_losing_the_original_stream_boundary() {
        let events = stamp_test_events(vec![waiting_body()]);
        let stream = SteeringStream::new(iterate(events.clone()), Arc::new(FailingSession));

        let error = stream
            .send("steer")
            .await
            .expect_err("the session rejects every send");
        assert!(error.to_string().contains("send failed"));
        assert_eq!(collect(stream.events()).await, events);

        let error = stream
            .send("late")
            .await
            .expect_err("the stream closed itself once fully drained");
        assert!(error.to_string().contains("active stream ended"));
    }
}
