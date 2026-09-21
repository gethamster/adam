//! One shared transport with short-lived fan-out readers (`client/session-event-stream.ts`).
//!
//! eve's `SessionEventStream` follows a session once and lets multiple `for await` loops read
//! the same live connection — the store's own projection loop, and each in-flight
//! `MessageResponse` via `consumeMessageResponse(response, reader)`. This is the Rust
//! equivalent: one background task drives `ClientSession::follow`, and every
//! [`SessionEventStream::subscribe`] call hands back a fresh [`SessionEventReader`] that
//! receives every event fanned out from the point it subscribed onward.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};

use adam_protocol::message::StreamEvent;
use futures::{Stream, StreamExt};
use tokio::sync::{Mutex, mpsc};

use crate::message_response::EventStream;
use crate::open_stream::OpenStreamError;
use crate::session::ClientSession;
use crate::spawn_compat::{self, TaskHandle};
use crate::types::FollowSessionOptions;

/// A stream-ending failure, shared (cloned) across every reader subscribed when it occurs.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{0}")]
pub struct SharedStreamError(pub Arc<str>);

impl From<OpenStreamError> for SharedStreamError {
    fn from(value: OpenStreamError) -> Self {
        SharedStreamError(Arc::from(value.to_string()))
    }
}

type FanoutItem = Result<StreamEvent, SharedStreamError>;

struct Inner {
    readers: Mutex<HashMap<u64, mpsc::UnboundedSender<FanoutItem>>>,
    next_id: AtomicU64,
    ended: AtomicBool,
    background: std::sync::Mutex<Option<TaskHandle>>,
}

/// One shared session connection, fanning out every event to its currently-subscribed readers.
#[derive(Clone)]
pub struct SessionEventStream {
    inner: Arc<Inner>,
}

impl SessionEventStream {
    /// Starts following `session` in the background. Call [`SessionEventStream::subscribe`] for
    /// each concurrent reader (a store's own projection loop, one per in-flight turn, ...).
    pub fn new(session: ClientSession, options: FollowSessionOptions) -> Self {
        let inner = Arc::new(Inner {
            readers: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            ended: AtomicBool::new(false),
            background: std::sync::Mutex::new(None),
        });
        let background_inner = inner.clone();
        let handle = spawn_compat::spawn_loop(move |stop| async move {
            let mut stream = session.follow(options);
            loop {
                if stop.is_stopped() {
                    break;
                }
                let next = stream.next().await;
                let Some(item) = next else { break };
                // A terminal session event ends this connection here, exactly like eve's
                // `SessionEventStream` (`client/session-event-stream.ts`): without this, the
                // underlying `follow_stream_iterable` would keep trying to reconnect past a
                // session that has already finished.
                let is_terminal = matches!(
                    &item,
                    Ok(event) if matches!(event.body, adam_protocol::message::StreamEventBody::SessionCompleted | adam_protocol::message::StreamEventBody::SessionFailed(_))
                );
                let mapped: FanoutItem = item.map_err(SharedStreamError::from);
                let is_err = mapped.is_err();
                let readers = background_inner.readers.lock().await;
                for tx in readers.values() {
                    // A reader that stopped polling (dropped) has a closed channel; sending to
                    // it fails silently, which is fine — its `Drop` impl already unregistered it
                    // and this loop is not the one racing to remove it.
                    let _ = tx.send(mapped.clone());
                }
                drop(readers);
                if is_err || is_terminal {
                    break;
                }
            }
            background_inner.ended.store(true, Ordering::SeqCst);
            background_inner.readers.lock().await.clear();
        });
        *inner.background.lock().unwrap() = Some(handle);
        Self { inner }
    }

    /// Subscribes a fresh reader that receives every event fanned out from this call onward.
    pub async fn subscribe(&self) -> SessionEventReader {
        let id = self.inner.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.readers.lock().await.insert(id, tx);
        SessionEventReader {
            id,
            rx,
            inner: self.inner.clone(),
        }
    }

    /// True once the underlying connection has ended (successfully or with an error).
    pub fn ended(&self) -> bool {
        self.inner.ended.load(Ordering::SeqCst)
    }

    /// Stops the background connection. Existing readers observe the end of their stream.
    pub fn close(&self) {
        if let Some(handle) = self.inner.background.lock().unwrap().take() {
            handle.abort();
        }
        self.inner.ended.store(true, Ordering::SeqCst);
    }
}

/// One subscription to a [`SessionEventStream`].
pub struct SessionEventReader {
    id: u64,
    rx: mpsc::UnboundedReceiver<FanoutItem>,
    inner: Arc<Inner>,
}

impl Stream for SessionEventReader {
    type Item = FanoutItem;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

impl Drop for SessionEventReader {
    fn drop(&mut self) {
        let inner = self.inner.clone();
        let id = self.id;
        spawn_compat::spawn_detached(async move {
            inner.readers.lock().await.remove(&id);
        });
    }
}

/// Adapts a [`SessionEventReader`] into the [`EventStream`] shape
/// [`crate::message_response::MessageResponse::consume`] expects, mapping the shared error type
/// back to [`OpenStreamError`].
pub fn reader_as_event_stream(reader: SessionEventReader) -> EventStream {
    Box::pin(reader.map(|item| item.map_err(|error| OpenStreamError::Other(error.to_string()))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cancel::CancelSignal;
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

    #[tokio::test]
    async fn fans_one_connection_out_to_every_subscriber() {
        let transport = ScriptedTransport::new(vec![ScriptedResponse::ndjson(
            200,
            vec![("x-eve-stream-version".into(), "25".into())],
            vec![
                r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a"}}"#,
                r#"{"type":"session.completed","meta":{"at":"b"}}"#,
            ],
        )]);
        let stream = SessionEventStream::new(
            session(transport),
            FollowSessionOptions {
                signal: Some(CancelSignal::new()),
                ..Default::default()
            },
        );
        let reader_a = stream.subscribe().await;
        let reader_b = stream.subscribe().await;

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
    }
}
