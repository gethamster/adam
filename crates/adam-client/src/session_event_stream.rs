//! One shared transport with short-lived fan-out readers (`client/session-event-stream.ts`).
//!
//! eve's `SessionEventStream` follows a session once: every event is first handed to the owner's
//! `onEvent` (the store's projection), then pushed to each subscribed [`SessionEventReader`] —
//! a turn's `consumeMessageResponse(response, reader)` gate, a resume's catch-up follower. This
//! is the Rust equivalent: one background task drives `ClientSession::follow` (see
//! [`crate::spawn_compat`]), and [`SessionEventStream::subscribe`] hands back a reader that
//! receives every event pushed from the point it subscribed onward.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use adam_protocol::message::{StreamEvent, StreamEventBody};
use futures::future::BoxFuture;
use futures::{FutureExt, Stream, StreamExt};
use tokio::sync::{Notify, mpsc};

use crate::cancel::CancelSignal;
use crate::message_response::EventStream;
use crate::open_stream::{OpenStreamError, StreamReconnectPolicy};
use crate::session::ClientSession;
use crate::spawn_compat::{self, TaskHandle};
use crate::types::FollowSessionOptions;

/// A stream-ending failure, shared (cloned) across every reader subscribed when it occurs.
#[derive(Clone, Debug, thiserror::Error)]
pub enum SharedStreamError {
    /// eve's `AbortError` (`isAbortError`): the stream was detached or the reader's signal fired.
    #[error("{0}")]
    Aborted(Arc<str>),
    #[error("{0}")]
    Failed(Arc<str>),
}

impl SharedStreamError {
    pub fn is_abort(&self) -> bool {
        matches!(self, SharedStreamError::Aborted(_))
    }

    fn aborted(message: &str) -> Self {
        SharedStreamError::Aborted(Arc::from(message))
    }
}

impl From<OpenStreamError> for SharedStreamError {
    fn from(value: OpenStreamError) -> Self {
        match value {
            OpenStreamError::Aborted => SharedStreamError::aborted("This operation was aborted"),
            other => SharedStreamError::Failed(Arc::from(other.to_string())),
        }
    }
}

type FanoutItem = Result<StreamEvent, SharedStreamError>;

/// Callback receiving every followed event before any reader sees it.
pub type OnStreamEvent = Arc<dyn Fn(StreamEvent) + Send + Sync>;
/// Callback receiving a stream failure that was not caused by [`SessionEventStream::close`].
pub type OnStreamError = Arc<dyn Fn(SharedStreamError) + Send + Sync>;

/// The per-connection transport options a later turn may replace (`setOptions`).
#[derive(Clone, Default)]
pub struct StreamTransportOptions {
    pub headers: Option<Vec<(String, String)>>,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
}

/// `SessionEventStreamOptions`.
pub struct SessionEventStreamOptions {
    pub start_index: Option<i64>,
    pub catch_up: bool,
    pub transport: StreamTransportOptions,
    pub on_event: OnStreamEvent,
    pub on_error: OnStreamError,
}

/// A one-shot value many tasks can await (a resolved-once `Promise`).
pub(crate) struct Latch<T: Clone> {
    value: Mutex<Option<T>>,
    notify: Notify,
}

impl<T: Clone> Default for Latch<T> {
    fn default() -> Self {
        Self {
            value: Mutex::new(None),
            notify: Notify::new(),
        }
    }
}

impl<T: Clone> Latch<T> {
    /// Settles the latch; later calls are ignored, like resolving a settled promise.
    pub(crate) fn set(&self, value: T) {
        let mut slot = self.value.lock().unwrap();
        if slot.is_none() {
            *slot = Some(value);
            drop(slot);
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn get(&self) -> Option<T> {
        self.value.lock().unwrap().clone()
    }

    pub(crate) async fn wait(&self) -> T {
        loop {
            let notified = self.notify.notified();
            futures::pin_mut!(notified);
            notified.as_mut().enable();
            if let Some(value) = self.get() {
                return value;
            }
            notified.await;
        }
    }
}

/// The sending half of one reader, held by the stream.
struct ReaderSlot {
    tx: Mutex<Option<mpsc::UnboundedSender<FanoutItem>>>,
}

impl ReaderSlot {
    fn push(&self, event: &StreamEvent) {
        if let Some(tx) = &*self.tx.lock().unwrap() {
            let _ = tx.send(Ok(event.clone()));
        }
    }

    /// `end(error)`: buffered events stay readable, then the error (if any), then the end.
    fn end(&self, error: Option<SharedStreamError>) {
        if let Some(tx) = self.tx.lock().unwrap().take()
            && let Some(error) = error
        {
            let _ = tx.send(Err(error));
        }
    }
}

struct Inner {
    readers: Mutex<HashMap<u64, Arc<ReaderSlot>>>,
    next_id: AtomicU64,
    /// `Some(error?)` once ended.
    ended: Mutex<Option<Option<SharedStreamError>>>,
    transport: Mutex<StreamTransportOptions>,
    caught_up: Latch<Result<(), SharedStreamError>>,
    controller: CancelSignal,
    background: Mutex<Option<TaskHandle>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.controller.cancel();
        if let Some(handle) = self.background.lock().unwrap().take() {
            handle.abort();
        }
    }
}

impl Inner {
    fn finish(&self, error: Option<SharedStreamError>) {
        {
            let mut ended = self.ended.lock().unwrap();
            if ended.is_some() {
                return;
            }
            *ended = Some(error.clone());
        }
        let readers: Vec<Arc<ReaderSlot>> =
            self.readers.lock().unwrap().values().cloned().collect();
        for reader in readers {
            reader.end(error.clone());
        }
    }
}

/// One shared session connection, fanning out every event to its currently-subscribed readers.
#[derive(Clone)]
pub struct SessionEventStream {
    inner: Arc<Inner>,
}

impl SessionEventStream {
    /// Starts following `session` in the background.
    pub fn new(session: ClientSession, options: SessionEventStreamOptions) -> Self {
        let inner = Arc::new(Inner {
            readers: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            ended: Mutex::new(None),
            transport: Mutex::new(options.transport),
            caught_up: Latch::default(),
            controller: CancelSignal::new(),
            background: Mutex::new(None),
        });
        if !options.catch_up {
            inner.caught_up.set(Ok(()));
        }
        let weak = Arc::downgrade(&inner);
        let headers_source = weak.clone();
        let policy_source = weak.clone();
        let caught_up_target = weak.clone();
        let follow = session.follow(FollowSessionOptions {
            start_index: options.start_index,
            signal: Some(inner.controller.clone()),
            resolve_headers: Some(Arc::new(move || {
                headers_source
                    .upgrade()
                    .and_then(|inner| inner.transport.lock().unwrap().headers.clone())
            })),
            resolve_reconnect_policy: Some(Arc::new(move || {
                policy_source.upgrade().and_then(|inner| {
                    inner
                        .transport
                        .lock()
                        .unwrap()
                        .stream_reconnect_policy
                        .clone()
                })
            })),
            on_caught_up: options.catch_up.then(|| {
                Arc::new(move || {
                    if let Some(inner) = caught_up_target.upgrade() {
                        inner.caught_up.set(Ok(()));
                    }
                }) as crate::open_stream::CaughtUpCallback
            }),
            ..Default::default()
        });
        let controller = inner.controller.clone();
        let on_event = options.on_event;
        let on_error = options.on_error;
        let handle = spawn_compat::spawn_loop(move |stop| async move {
            let mut follow = follow;
            loop {
                if stop.is_stopped() {
                    return;
                }
                let next = follow.next().await;
                let Some(inner) = weak.upgrade() else { return };
                match next {
                    None => {
                        inner.caught_up.set(Ok(()));
                        inner.finish(None);
                        return;
                    }
                    Some(Ok(event)) => {
                        if controller.is_cancelled() {
                            return;
                        }
                        on_event(event.clone());
                        let readers: Vec<Arc<ReaderSlot>> =
                            inner.readers.lock().unwrap().values().cloned().collect();
                        for reader in readers {
                            reader.push(&event);
                        }
                        if matches!(
                            event.body,
                            StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_)
                        ) {
                            inner.caught_up.set(Ok(()));
                            inner.finish(None);
                            return;
                        }
                    }
                    Some(Err(error)) => {
                        let error = SharedStreamError::from(error);
                        inner.caught_up.set(Err(error.clone()));
                        inner.finish(Some(error.clone()));
                        if !controller.is_cancelled() {
                            on_error(error);
                        }
                        return;
                    }
                }
            }
        });
        *inner.background.lock().unwrap() = Some(handle);
        Self { inner }
    }

    /// Resolves once a `catch_up` stream has read through the durable tail it observed on its
    /// first connection (immediately for a non-catch-up stream); rejects if the stream fails or
    /// is closed first.
    pub async fn caught_up(&self) -> Result<(), SharedStreamError> {
        self.inner.caught_up.wait().await
    }

    /// Subscribes a fresh reader that receives every event pushed from this call onward. A
    /// cancelled `signal` ends the reader with an abort error.
    pub fn subscribe(&self, signal: Option<CancelSignal>) -> SessionEventReader {
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        let slot = Arc::new(ReaderSlot {
            tx: Mutex::new(Some(tx)),
        });
        let ended = self.inner.ended.lock().unwrap().clone();
        match ended {
            Some(error) => slot.end(error),
            None => {
                self.inner.readers.lock().unwrap().insert(id, slot.clone());
            }
        }
        let abort = signal.map(|signal| async move { signal.cancelled().await }.boxed());
        SessionEventReader {
            inner: Arc::new(Mutex::new(ReaderInner {
                id,
                rx,
                slot,
                abort,
                stream: Arc::downgrade(&self.inner),
            })),
        }
    }

    /// True once the underlying connection has ended (successfully or with an error).
    pub fn ended(&self) -> bool {
        self.inner.ended.lock().unwrap().is_some()
    }

    /// `setOptions`: replaces the headers and reconnect policy the next (re)connection uses.
    pub fn set_options(&self, options: StreamTransportOptions) {
        *self.inner.transport.lock().unwrap() = options;
    }

    /// Detaches the stream: aborts the connection, rejects `caught_up`, and ends every reader
    /// with an abort error.
    pub fn close(&self) {
        let error = SharedStreamError::aborted("Session stream was detached.");
        self.inner.controller.cancel();
        if let Some(handle) = self.inner.background.lock().unwrap().take() {
            handle.abort();
        }
        self.inner.caught_up.set(Err(error.clone()));
        self.inner.finish(Some(error));
    }
}

struct ReaderInner {
    id: u64,
    rx: mpsc::UnboundedReceiver<FanoutItem>,
    slot: Arc<ReaderSlot>,
    abort: Option<BoxFuture<'static, ()>>,
    stream: Weak<Inner>,
}

impl ReaderInner {
    fn dispose(&mut self) {
        self.slot.end(None);
        while self.rx.try_recv().is_ok() {}
        if let Some(stream) = self.stream.upgrade() {
            stream.readers.lock().unwrap().remove(&self.id);
        }
    }
}

impl Drop for ReaderInner {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// One subscription to a [`SessionEventStream`]. Clones share the same queue, so a turn can read
/// a prefix through its response gate and keep reading the rest itself.
#[derive(Clone)]
pub struct SessionEventReader {
    inner: Arc<Mutex<ReaderInner>>,
}

impl SessionEventReader {
    /// Drops every buffered event (`discard()`).
    pub fn discard(&self) {
        let mut inner = self.inner.lock().unwrap();
        while inner.rx.try_recv().is_ok() {}
    }

    /// `[Symbol.dispose]()`: ends the reader, clears its buffer, and unsubscribes it.
    pub fn dispose(&self) {
        self.inner.lock().unwrap().dispose();
    }
}

impl Stream for SessionEventReader {
    type Item = FanoutItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(abort) = inner.abort.as_mut()
            && abort.as_mut().poll(cx).is_ready()
        {
            inner.abort = None;
            inner.slot.end(Some(SharedStreamError::aborted(
                "This operation was aborted",
            )));
        }
        inner.rx.poll_recv(cx)
    }
}

/// Adapts a [`SessionEventReader`] into the [`EventStream`] shape
/// [`crate::message_response::MessageResponse::consume`] expects, mapping the shared error type
/// back to [`OpenStreamError`].
pub fn reader_as_event_stream(reader: SessionEventReader) -> EventStream {
    Box::pin(reader.map(|item| {
        item.map_err(|error| match error {
            SharedStreamError::Aborted(_) => OpenStreamError::Aborted,
            SharedStreamError::Failed(message) => OpenStreamError::Other(message.to_string()),
        })
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::TokioSleeper;
    use crate::transport::{HttpTransport, RedirectPolicy, ScriptedResponse, ScriptedTransport};
    use crate::types::ClientSessionState;

    fn session(transport: ScriptedTransport) -> ClientSession {
        let transport: Arc<dyn HttpTransport> = Arc::new(transport);
        let ctx = crate::client::build_session_context(
            "https://agent.example.com".to_string(),
            RedirectPolicy::default(),
            transport,
            Arc::new(TokioSleeper),
            None,
            None,
        );
        ClientSession::from_state(
            ctx,
            ClientSessionState {
                session_id: "s1".into(),
                stream_index: 0,
            },
        )
    }

    fn options(on_event: OnStreamEvent) -> SessionEventStreamOptions {
        SessionEventStreamOptions {
            start_index: None,
            catch_up: false,
            transport: StreamTransportOptions::default(),
            on_event,
            on_error: Arc::new(|_| {}),
        }
    }

    #[tokio::test]
    async fn fans_one_connection_out_to_every_subscriber_after_on_event() {
        let transport = ScriptedTransport::new(vec![ScriptedResponse::ndjson(
            200,
            vec![("x-eve-stream-version".into(), "25".into())],
            vec![
                r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a"}}"#,
                r#"{"type":"session.completed","meta":{"at":"b"}}"#,
            ],
        )]);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = seen.clone();
        let stream = SessionEventStream::new(
            session(transport),
            options(Arc::new(move |event: StreamEvent| {
                sink.lock().unwrap().push(event.event_type());
            })),
        );
        let reader_a = stream.subscribe(None);
        let reader_b = stream.subscribe(None);

        let collect = |reader: SessionEventReader| async {
            let mut events = Vec::new();
            let mut reader = reader;
            while let Some(item) = reader.next().await {
                events.push(item.unwrap());
            }
            events
        };
        let (events_a, events_b) = tokio::join!(collect(reader_a), collect(reader_b));
        assert_eq!(events_a.len(), 2);
        assert_eq!(events_b.len(), 2);
        assert_eq!(events_a[0].event_type(), "turn.started");
        assert_eq!(events_b[1].event_type(), "session.completed");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["turn.started", "session.completed"]
        );
        assert!(stream.ended());
    }

    #[tokio::test]
    async fn close_ends_readers_with_an_abort_error_and_rejects_catch_up() {
        let transport = ScriptedTransport::with_handler(|_| {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![],
            )
        });
        let stream = SessionEventStream::new(
            session(transport),
            SessionEventStreamOptions {
                catch_up: true,
                ..options(Arc::new(|_| {}))
            },
        );
        let mut reader = stream.subscribe(None);
        stream.close();
        assert!(matches!(
            reader.next().await,
            Some(Err(SharedStreamError::Aborted(_)))
        ));
        assert!(reader.next().await.is_none());
        assert!(matches!(
            stream.caught_up().await,
            Err(SharedStreamError::Aborted(_))
        ));
        // A reader subscribed after the end observes it at once.
        let mut late = stream.subscribe(None);
        assert!(matches!(late.next().await, Some(Err(_))));
    }

    #[tokio::test]
    async fn a_cancelled_reader_signal_ends_only_that_reader() {
        let transport = ScriptedTransport::with_handler(|_| {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![],
            )
        });
        let stream = SessionEventStream::new(session(transport), options(Arc::new(|_| {})));
        let signal = CancelSignal::new();
        let mut reader = stream.subscribe(Some(signal.clone()));
        signal.cancel();
        assert!(matches!(
            reader.next().await,
            Some(Err(SharedStreamError::Aborted(_)))
        ));
        assert!(!stream.ended());
        stream.close();
    }
}
