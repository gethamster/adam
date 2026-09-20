//! The response from `ClientSession::send`/`respond` (`client/message-response.ts`).

use std::pin::Pin;
use std::sync::Arc;

use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::message::{StreamEvent, StreamEventBody};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::Notify;

use crate::open_stream::OpenStreamError;
use crate::output_schema::extract_completed_result;
use crate::session_utils::{TurnStatus, summarize_turn_events};
use crate::types::MessageResult;

pub type EventStream = Pin<Box<dyn Stream<Item = Result<StreamEvent, OpenStreamError>> + Send>>;
type CancelTurnFn = Arc<
    dyn Fn(
            String,
        ) -> BoxFuture<
            'static,
            Result<CancelTurnResult, crate::session_controls::SessionControlError>,
        > + Send
        + Sync,
>;
/// Builds the event stream this response observes. `None` opens a fresh, independent
/// connection (eve's default); `Some(source)` drives the response from a caller-supplied
/// stream instead — eve's `consumeMessageResponse(response, source)` escape hatch, which
/// `crate::eve_agent_store::AgentStore` uses so a turn's `MessageResponse` and the store's
/// live session stream read from the same underlying connection rather than opening two.
type CreateStreamFn = Arc<dyn Fn(Option<EventStream>) -> EventStream + Send + Sync>;

/// Resolves at most once, to the first of: the turn id from `turn.started`, or `None` once the
/// turn reaches its boundary or the stream ends without ever starting one. Mirrors eve's
/// `Promise.withResolvers<string | undefined>()` (`client/message-response.ts`): whichever
/// happens first decides the outcome, and later attempts to resolve are no-ops.
#[derive(Default)]
struct TurnIdCell {
    decided: AsyncMutex<Option<Option<String>>>,
    notify: Notify,
}

impl TurnIdCell {
    fn new() -> Self {
        Self::default()
    }

    async fn resolve(&self, value: Option<String>) {
        let mut guard = self.decided.lock().await;
        if guard.is_none() {
            *guard = Some(value);
            self.notify.notify_waiters();
        }
    }

    /// Waits for the outcome, resolving immediately if it is already decided.
    async fn wait(&self) -> Option<String> {
        loop {
            if let Some(value) = &*self.decided.lock().await {
                return value.clone();
            }
            self.notify.notified().await;
        }
    }
}

/// Like `fetch()`, the response exposes its session ID as soon as the POST completes. Collect
/// the event stream via [`MessageResponse::result`] or consume it with [`MessageResponse::events`]
/// (or [`MessageResponse::consume`] to drive it from a shared stream instead of opening a new one).
pub struct MessageResponse {
    pub session_id: String,
    pub delivery_id: Option<String>,
    cancel_turn: CancelTurnFn,
    create_stream: CreateStreamFn,
    turn_id: Arc<TurnIdCell>,
}

impl MessageResponse {
    pub fn new(
        session_id: String,
        delivery_id: Option<String>,
        cancel_turn: CancelTurnFn,
        create_stream: CreateStreamFn,
    ) -> Self {
        Self {
            session_id,
            delivery_id,
            cancel_turn,
            create_stream,
            turn_id: Arc::new(TurnIdCell::new()),
        }
    }

    /// Requests cooperative cancellation of this exact turn.
    ///
    /// Waits for the response stream to identify the turn when necessary (matching eve: "If the
    /// server has not emitted `turn.started` yet, the request waits for that turn ID"). Continue
    /// consuming the stream (via [`MessageResponse::events`], [`MessageResponse::consume`], or
    /// [`MessageResponse::result`]) concurrently so that wait can resolve.
    pub async fn cancel(
        &self,
    ) -> Result<CancelTurnResult, crate::session_controls::SessionControlError> {
        match self.turn_id.wait().await {
            Some(turn_id) => (self.cancel_turn)(turn_id).await,
            None => Ok(CancelTurnResult::NoActiveTurn),
        }
    }

    /// Consumes the full event stream and returns the aggregated [`MessageResult`].
    pub async fn result<T: serde::de::DeserializeOwned>(
        &self,
    ) -> Result<MessageResult<T>, OpenStreamError> {
        let mut events = Vec::new();
        let mut stream = self.events();
        while let Some(event) = stream.next().await {
            events.push(event?);
        }
        let summary = summarize_turn_events(&events);
        Ok(MessageResult {
            data: extract_completed_result(&events),
            message: summary.message,
            input_requests: summary.input_requests,
            session_id: self.session_id.clone(),
            status: summary.status.unwrap_or(TurnStatus::Completed),
            events,
        })
    }

    /// Yields stream events one at a time by opening a fresh, independent connection.
    pub fn events(&self) -> EventStream {
        self.observe(None)
    }

    /// Yields stream events one at a time, reading from `source` instead of opening a new
    /// connection. `source` is typically one subscription of a
    /// [`crate::session_event_stream::SessionEventStream`] already shared with other readers.
    pub fn consume(&self, source: EventStream) -> EventStream {
        self.observe(Some(source))
    }

    fn observe(&self, source: Option<EventStream>) -> EventStream {
        let create_stream = self.create_stream.clone();
        let turn_id = self.turn_id.clone();
        Box::pin(async_stream::try_stream! {
            let mut inner = create_stream(source);
            // Mirrors eve's `try { ... } finally { this.#turnId.resolve(undefined); }`: the
            // turn id is decided (to `None`, if not already `Some` from `turn.started`) no
            // matter how this loop ends — a clean boundary, a read error, or the source simply
            // running out — so `cancel()` never hangs waiting on a response that already ended.
            while let Some(item) = inner.next().await {
                match item {
                    Ok(event) => {
                        if let StreamEventBody::TurnStarted(data) = &event.body {
                            turn_id.resolve(Some(data.turn_id.clone())).await;
                        } else if event.is_current_turn_boundary_event() {
                            turn_id.resolve(None).await;
                        }
                        yield event;
                    }
                    Err(error) => {
                        turn_id.resolve(None).await;
                        Err(error)?;
                    }
                }
            }
            turn_id.resolve(None).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::{EventMeta, TurnCompletedData, TurnStartedData};
    use futures::stream;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn event(body: StreamEventBody) -> StreamEvent {
        StreamEvent {
            body,
            meta: Some(EventMeta {
                at: "t".into(),
                id: None,
                delivery_ids: None,
            }),
        }
    }

    fn ok_cancel_fn(calls: Arc<AtomicUsize>) -> CancelTurnFn {
        Arc::new(move |_turn_id: String| {
            let calls = calls.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(CancelTurnResult::Accepted {
                    session_id: "s1".into(),
                })
            })
        })
    }

    #[tokio::test]
    async fn cancel_waits_for_turn_started_before_issuing_the_cancel_call() {
        let calls = Arc::new(AtomicUsize::new(0));
        let cancel_calls = calls.clone();
        let events = vec![
            event(StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 1,
                turn_id: "t1".into(),
                trace: None,
            })),
            event(StreamEventBody::TurnCompleted(TurnCompletedData {
                sequence: 2,
                turn_id: "t1".into(),
            })),
        ];
        let create_stream: CreateStreamFn =
            Arc::new(move |_source| Box::pin(stream::iter(events.clone().into_iter().map(Ok))));
        let response =
            MessageResponse::new("s1".into(), None, ok_cancel_fn(cancel_calls), create_stream);

        // Cancel is requested before any event has been read; it must still resolve once
        // `turn.started` arrives on the concurrently-driven stream, not answer immediately.
        let mut stream = response.events();
        let (cancel_result, _) = tokio::join!(response.cancel(), async {
            while stream.next().await.is_some() {}
        });
        assert!(matches!(
            cancel_result,
            Ok(CancelTurnResult::Accepted { .. })
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancel_resolves_to_no_active_turn_once_the_stream_ends_without_starting() {
        let calls = Arc::new(AtomicUsize::new(0));
        let create_stream: CreateStreamFn = Arc::new(|_source| Box::pin(stream::empty()));
        let response = MessageResponse::new(
            "s1".into(),
            None,
            ok_cancel_fn(calls.clone()),
            create_stream,
        );

        let mut stream = response.events();
        let (cancel_result, _) = tokio::join!(response.cancel(), async {
            while stream.next().await.is_some() {}
        });
        assert!(matches!(cancel_result, Ok(CancelTurnResult::NoActiveTurn)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn consume_drives_the_response_from_a_supplied_source_instead_of_opening_one() {
        let opened = Arc::new(AtomicUsize::new(0));
        let opened_for_closure = opened.clone();
        let create_stream: CreateStreamFn = Arc::new(move |source| match source {
            Some(source) => source,
            None => {
                opened_for_closure.fetch_add(1, Ordering::SeqCst);
                Box::pin(stream::empty())
            }
        });
        let response = MessageResponse::new(
            "s1".into(),
            None,
            ok_cancel_fn(Arc::new(AtomicUsize::new(0))),
            create_stream,
        );

        let source: EventStream = Box::pin(stream::iter(vec![Ok(event(
            StreamEventBody::TurnCompleted(TurnCompletedData {
                sequence: 1,
                turn_id: "t1".into(),
            }),
        ))]));
        let mut consumed = response.consume(source);
        let mut count = 0;
        while consumed.next().await.is_some() {
            count += 1;
        }
        assert_eq!(count, 1);
        assert_eq!(
            opened.load(Ordering::SeqCst),
            0,
            "consume() must not open its own connection"
        );
    }

    #[tokio::test]
    async fn events_propagates_a_read_error_and_still_settles_the_turn_id() {
        let create_stream: CreateStreamFn = Arc::new(|_source| {
            Box::pin(stream::iter(vec![Err(OpenStreamError::Other(
                "boom".into(),
            ))]))
        });
        let response = MessageResponse::new(
            "s1".into(),
            None,
            ok_cancel_fn(Arc::new(AtomicUsize::new(0))),
            create_stream,
        );
        let mut stream = response.events();
        let first = stream.next().await.unwrap();
        assert!(first.is_err());
        assert!(matches!(
            response.cancel().await,
            Ok(CancelTurnResult::NoActiveTurn)
        ));
    }
}
