//! The response from `ClientSession::send`/`respond` (`client/message-response.ts`).

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::message::{StreamEvent, StreamEventBody};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::Notify;

use crate::open_stream::OpenStreamError;
use crate::output_schema::extract_completed_result;
use crate::session_utils::{TurnEventProjection, TurnStatus};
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
            let notified = self.notify.notified();
            futures::pin_mut!(notified);
            notified.as_mut().enable();
            if let Some(value) = &*self.decided.lock().await {
                return value.clone();
            }
            notified.await;
        }
    }
}

/// Native turn lifecycle used only to verify an accepted answer's resumed turn.
#[derive(Default)]
pub(crate) struct ResumedTurn {
    initialized: tokio::sync::OnceCell<(
        TurnEventProjection,
        crate::session_utils::PendingAuthorizations,
    )>,
    turn: std::sync::Mutex<Option<String>>,
}

impl ResumedTurn {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Option<String>>, OpenStreamError> {
        self.turn.lock().map_err(|_| {
            OpenStreamError::Other("The resumed turn lifecycle is unavailable.".into())
        })
    }

    pub(crate) async fn initialize(
        &self,
        mut prefix: EventStream,
        delivery_id: Option<&str>,
    ) -> Result<
        (
            TurnEventProjection,
            crate::session_utils::PendingAuthorizations,
        ),
        OpenStreamError,
    > {
        let projection = self
            .initialized
            .get_or_try_init(|| async {
                let mut active = None;
                let mut work = TurnEventProjection::default();
                let mut authorizations = crate::session_utils::PendingAuthorizations::default();
                let mut response_started = false;
                while let Some(event) = prefix.next().await {
                    let event = event?;
                    response_started |= delivery_id.is_some_and(|id| {
                        event
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.delivery_ids.as_ref())
                            .is_some_and(|ids| ids.iter().any(|value| value == id))
                    });
                    // Restore the owner's earlier work without applying the accepted
                    // response twice or letting a later prefix tail erase its earlier wait.
                    if !response_started {
                        work.observe(&event);
                        authorizations.update(&event);
                    }
                    match &event.body {
                        StreamEventBody::TurnStarted(data) => active = Some(data.turn_id.clone()),
                        StreamEventBody::TurnCompleted(data)
                            if active.as_ref() == Some(&data.turn_id) =>
                        {
                            active = None
                        }
                        StreamEventBody::TurnFailed(data)
                            if active.as_ref() == Some(&data.turn_id) =>
                        {
                            active = None
                        }
                        StreamEventBody::TurnCancelled(data)
                            if active.as_ref() == Some(&data.turn_id) =>
                        {
                            active = None
                        }
                        StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_) => {
                            active = None
                        }
                        _ => {}
                    }
                }
                *self.lock()? = active;
                Ok::<_, OpenStreamError>((work, authorizations))
            })
            .await?;
        Ok(projection.clone())
    }

    pub(crate) fn retire(&self, event: &StreamEvent) -> Result<(), OpenStreamError> {
        let closed = match &event.body {
            StreamEventBody::TurnCompleted(data) => Some(&data.turn_id),
            StreamEventBody::TurnFailed(data) => Some(&data.turn_id),
            StreamEventBody::TurnCancelled(data) => Some(&data.turn_id),
            StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_) => {
                *self.lock()? = None;
                return Ok(());
            }
            _ => None,
        };
        if let Some(closed) = closed {
            let mut current = self.lock()?;
            if current.as_ref() == Some(closed) {
                *current = None;
            }
        }
        Ok(())
    }

    fn is_active(&self, turn_id: &str) -> Result<bool, OpenStreamError> {
        Ok(self.initialized.get().is_some()
            && !turn_id.is_empty()
            && self.lock()?.as_deref() == Some(turn_id))
    }
}

#[cfg(test)]
#[path = "message_response/wakeup_tests.rs"]
mod wakeup_tests;

/// Like `fetch()`, the response exposes its session ID as soon as the POST completes. Collect
/// the event stream via [`MessageResponse::result`] or consume it with [`MessageResponse::events`]
/// (or [`MessageResponse::consume`] to drive it from a shared stream instead of opening a new one).
pub struct MessageResponse {
    pub session_id: String,
    pub delivery_id: Option<String>,
    cancel_turn: CancelTurnFn,
    create_stream: CreateStreamFn,
    /// An answer may identify only a native turn verified to remain open.
    resumed_turn: Option<Arc<ResumedTurn>>,
    turn_id: Arc<TurnIdCell>,
    /// eve's `#settled`: set once the stream reaches its current-turn boundary, after which
    /// `cancel()` answers `no_active_turn` without calling the server.
    settled: Arc<AtomicBool>,
    /// eve's `#cancellation`: one guarded cancellation per response. A successful outcome is
    /// reused by later calls; a failed request is forgotten so the caller can retry.
    cancellation: AsyncMutex<Option<CancelTurnResult>>,
    /// eve's `#consumed`: each response can only be consumed once.
    consumed: AtomicBool,
}

impl MessageResponse {
    pub fn new(
        session_id: String,
        delivery_id: Option<String>,
        cancel_turn: CancelTurnFn,
        create_stream: CreateStreamFn,
    ) -> Self {
        Self::new_with_turn_resume(session_id, delivery_id, cancel_turn, create_stream, None)
    }

    pub(crate) fn new_with_turn_resume(
        session_id: String,
        delivery_id: Option<String>,
        cancel_turn: CancelTurnFn,
        create_stream: CreateStreamFn,
        resumed_turn: Option<Arc<ResumedTurn>>,
    ) -> Self {
        Self {
            session_id,
            delivery_id,
            cancel_turn,
            create_stream,
            resumed_turn,
            turn_id: Arc::new(TurnIdCell::new()),
            settled: Arc::new(AtomicBool::new(false)),
            cancellation: AsyncMutex::new(None),
            consumed: AtomicBool::new(false),
        }
    }

    /// Requests cooperative cancellation of this exact turn.
    ///
    /// Waits for the response stream to identify the turn when necessary. An input answer can
    /// identify a verified still-open turn through `input.resolved`, without another
    /// `turn.started`. Historical resolutions wait for the actual next `turn.started`. Continue
    /// consuming the stream (via [`MessageResponse::events`], [`MessageResponse::consume`], or
    /// [`MessageResponse::result`]) concurrently so that wait can resolve.
    pub async fn cancel(
        &self,
    ) -> Result<CancelTurnResult, crate::session_controls::SessionControlError> {
        self.cancel_with(|turn_id| (self.cancel_turn)(turn_id))
            .await
    }

    /// Uses the same exact-turn wait and successful cancellation cache with a guarded request.
    pub(crate) async fn cancel_with<F, Fut>(
        &self,
        cancel_turn: F,
    ) -> Result<CancelTurnResult, crate::session_controls::SessionControlError>
    where
        F: FnOnce(String) -> Fut,
        Fut: std::future::Future<
                Output = Result<CancelTurnResult, crate::session_controls::SessionControlError>,
            >,
    {
        if self.settled.load(Ordering::SeqCst) {
            return Ok(CancelTurnResult::NoActiveTurn);
        }
        let mut cancellation = self.cancellation.lock().await;
        if self.settled.load(Ordering::SeqCst) {
            return Ok(CancelTurnResult::NoActiveTurn);
        }
        if let Some(result) = &*cancellation {
            return Ok(result.clone());
        }
        let result = match self.turn_id.wait().await {
            Some(turn_id) => cancel_turn(turn_id).await?,
            None => CancelTurnResult::NoActiveTurn,
        };
        *cancellation = Some(result.clone());
        Ok(result)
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
        let mut projection = self
            .resumed_turn
            .as_ref()
            .and_then(|resumed| resumed.initialized.get())
            .map(|(projection, _)| projection.clone())
            .unwrap_or_default();
        for event in &events {
            projection.observe(event);
        }
        let summary = projection.summary();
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
    /// live connection. Input answers additionally read a finite history prefix to verify their
    /// resumed turn; this does not open another live follower. `source` is typically one subscription of a
    /// [`crate::session_event_stream::SessionEventStream`] already shared with other readers.
    pub fn consume(&self, source: EventStream) -> EventStream {
        self.observe(Some(source))
    }

    /// Each response can only be consumed once (eve throws `MessageResponse has already been
    /// consumed.`); a second [`MessageResponse::events`], [`MessageResponse::consume`] or
    /// [`MessageResponse::result`] yields that error instead of opening another stream.
    fn observe(&self, source: Option<EventStream>) -> EventStream {
        if self.consumed.swap(true, Ordering::SeqCst) {
            return Box::pin(futures::stream::once(async {
                Err(OpenStreamError::Other(
                    "MessageResponse has already been consumed.".into(),
                ))
            }));
        }
        let create_stream = self.create_stream.clone();
        let turn_id = self.turn_id.clone();
        let settled = self.settled.clone();
        let resumed_turn = self.resumed_turn.clone();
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
                        } else if let Some(resumed) = &resumed_turn
                            && let StreamEventBody::InputResolved(data) = &event.body
                            && resumed.is_active(&data.turn_id)?
                        {
                            turn_id.resolve(Some(data.turn_id.clone())).await;
                        } else if event.is_current_turn_boundary_event() {
                            settled.store(true, Ordering::SeqCst);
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

/// Ports of eve `client/message-response.test.ts` ("MessageResponse cancellation").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::session_controls::SessionControlError;
    use serde_json::json;
    use std::sync::Mutex;
    use tokio::sync::Notify;

    fn stamped(value: serde_json::Value) -> StreamEvent {
        serde_json::from_value(value).unwrap()
    }
    fn turn_started() -> StreamEvent {
        stamped(json!({
            "type": "turn.started",
            "data": {"sequence": 0, "turnId": "turn_1"},
            "meta": {"at": "2026-01-01T00:00:00.000Z", "id": "evt_1"}
        }))
    }
    fn boundary() -> StreamEvent {
        stamped(json!({
            "type": "session.waiting",
            "data": {"continuationToken": "session_1", "wait": "next-user-message"},
            "meta": {"at": "2026-01-01T00:00:00.001Z", "id": "evt_2"}
        }))
    }
    fn accepted() -> CancelTurnResult {
        CancelTurnResult::Accepted {
            session_id: "session_1".into(),
        }
    }

    /// A cancel fn that records turn ids and answers from a scripted queue (`Ok` once drained).
    fn scripted_cancel(
        calls: Arc<Mutex<Vec<String>>>,
        script: Arc<Mutex<Vec<Result<CancelTurnResult, SessionControlError>>>>,
    ) -> CancelTurnFn {
        Arc::new(move |turn_id: String| {
            let calls = calls.clone();
            let script = script.clone();
            Box::pin(async move {
                calls.lock().unwrap().push(turn_id);
                let mut script = script.lock().unwrap();
                if script.is_empty() {
                    Ok(accepted())
                } else {
                    script.remove(0)
                }
            })
        })
    }

    /// Yields `turn.started` after `start` (when given), then the boundary after `settle`.
    fn gated_stream(start: Option<Arc<Notify>>, settle: Arc<Notify>) -> CreateStreamFn {
        Arc::new(move |_source| {
            let start = start.clone();
            let settle = settle.clone();
            Box::pin(async_stream::stream! {
                if let Some(start) = start {
                    start.notified().await;
                }
                yield Ok(turn_started());
                settle.notified().await;
                yield Ok(boundary());
            })
        })
    }

    async fn consume(stream: EventStream) -> Vec<StreamEvent> {
        stream.map(|event| event.unwrap()).collect().await
    }

    #[tokio::test]
    async fn queues_one_guarded_cancellation_until_this_response_identifies_its_turn() {
        let start = Arc::new(Notify::new());
        let settle = Arc::new(Notify::new());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let response = MessageResponse::new(
            "session_1".into(),
            None,
            scripted_cancel(calls.clone(), Arc::default()),
            gated_stream(Some(start.clone()), settle.clone()),
        );

        let consumed = tokio::spawn(consume(response.events()));
        let first = response.cancel();
        let second = response.cancel();
        assert!(calls.lock().unwrap().is_empty());

        start.notify_one();
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap(), accepted());
        assert_eq!(second.unwrap(), accepted());
        assert_eq!(*calls.lock().unwrap(), vec!["turn_1".to_string()]);

        settle.notify_one();
        assert_eq!(consumed.await.unwrap(), vec![turn_started(), boundary()]);
        assert_eq!(
            response.cancel().await.unwrap(),
            CancelTurnResult::NoActiveTurn
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn allows_a_failed_cancellation_request_to_be_retried_for_the_same_live_turn() {
        let settle = Arc::new(Notify::new());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(vec![Err(SessionControlError::Invalid(
            "Cancel unavailable".into(),
        ))]));
        let response = MessageResponse::new(
            "session_1".into(),
            None,
            scripted_cancel(calls.clone(), script),
            gated_stream(None, settle.clone()),
        );

        let consumed = tokio::spawn(consume(response.events()));
        let error = response.cancel().await.unwrap_err();
        assert!(error.to_string().contains("Cancel unavailable"));
        assert_eq!(response.cancel().await.unwrap(), accepted());
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["turn_1".to_string(), "turn_1".to_string()]
        );

        settle.notify_one();
        consumed.await.unwrap();
    }

    #[tokio::test]
    async fn drops_a_queued_cancellation_when_the_response_settles_without_starting_a_turn() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let create_stream: CreateStreamFn =
            Arc::new(|_source| Box::pin(futures::stream::iter(vec![Ok(boundary())])));
        let response = MessageResponse::new(
            "session_1".into(),
            None,
            scripted_cancel(calls.clone(), Arc::default()),
            create_stream,
        );

        let (cancelled, _) = tokio::join!(response.cancel(), consume(response.events()));
        assert_eq!(cancelled.unwrap(), CancelTurnResult::NoActiveTurn);
        assert!(calls.lock().unwrap().is_empty());
    }
}
