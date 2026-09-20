//! Reads newline-delimited stream events from a transport body (`client/ndjson.ts`).
//!
//! Yields one parsed, version-normalized `StreamEvent` per complete NDJSON line, or an
//! `Item::LeaseEnded` marker when the leased-mode sentinel (`{"$eve":"stream.lease-ended",...}`)
//! arrives. Idle timeouts and cancellation are layered on top of the transport's byte stream via
//! [`crate::clock::Sleeper`] / [`crate::cancel::CancelSignal`] rather than raw tokio primitives,
//! so reconnect tests can drive them deterministically.

use std::sync::Arc;
use std::time::Duration;

use adam_protocol::message::StreamEvent;
use adam_protocol::message::read_stream_control;
use adam_protocol::message_version::{VersionError, normalize_message_stream_event};
use adam_protocol::ndjson::NdjsonDecoder;
use adam_protocol::stream_version::MessageStreamVersion;
use futures::{Stream, StreamExt};

use crate::cancel::CancelSignal;
use crate::clock::Sleeper;
use crate::transport::{ByteStream, TransportError};

#[derive(Debug, thiserror::Error)]
pub enum NdjsonError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("invalid NDJSON line: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Version(#[from] VersionError),
    #[error("session stream was idle")]
    Idle,
}

impl NdjsonError {
    /// Mirrors `isStreamDisconnectError`: true for failures that are safe to reconnect over.
    pub fn is_stream_disconnect(&self) -> bool {
        match self {
            NdjsonError::Transport(e) => e.is_stream_disconnect(),
            NdjsonError::Idle => true,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum NdjsonItem {
    Event(StreamEvent),
    /// Leased-mode heartbeat sentinel; the caller should reconnect for a fresh lease.
    LeaseEnded,
}

pub struct NdjsonOptions {
    /// `Some("1")` enables leased-mode sentinel detection.
    pub control_version: bool,
    pub idle_timeout: Option<Duration>,
    pub stream_version: MessageStreamVersion,
    pub signal: Option<CancelSignal>,
}

/// Reads NDJSON events from `body`, one parsed [`NdjsonItem`] at a time.
pub fn read_ndjson_stream(
    body: ByteStream,
    options: NdjsonOptions,
    sleeper: Arc<dyn Sleeper>,
) -> impl Stream<Item = Result<NdjsonItem, NdjsonError>> {
    async_stream::try_stream! {
        let mut body = body;
        let mut decoder = NdjsonDecoder::new();
        loop {
            if let Some(signal) = &options.signal
                && signal.is_cancelled()
            {
                return;
            }

            // `body.next()` is listed before the idle sleep in each `biased` select so that a
            // chunk which is *already* available (real bytes that arrived, or a mock stream
            // that resolves synchronously in tests) always wins a same-poll race against the
            // timeout; a genuinely idle transport still times out once the sleep future is the
            // only one that can make progress.
            let next = match (&options.idle_timeout, &options.signal) {
                (Some(idle), Some(signal)) => tokio::select! {
                    biased;
                    _ = signal.cancelled() => return,
                    chunk = body.next() => Ok(chunk),
                    _ = sleeper.sleep(*idle) => Err(NdjsonError::Idle),
                },
                (Some(idle), None) => tokio::select! {
                    biased;
                    chunk = body.next() => Ok(chunk),
                    _ = sleeper.sleep(*idle) => Err(NdjsonError::Idle),
                },
                (None, Some(signal)) => tokio::select! {
                    biased;
                    _ = signal.cancelled() => return,
                    chunk = body.next() => Ok(chunk),
                },
                (None, None) => Ok(body.next().await),
            };

            let chunk = match next {
                Ok(chunk) => chunk,
                Err(idle_error) => Err(idle_error)?,
            };

            let Some(chunk) = chunk else {
                for line in flush_trailing(&mut decoder) {
                    let item = parse_line(line?, options.control_version, options.stream_version)?;
                    if let Some(item) = item {
                        yield item;
                    }
                }
                return;
            };
            let chunk = chunk?;
            let lines = decoder.push(&chunk);
            for line in lines {
                let item = parse_line(line?, options.control_version, options.stream_version)?;
                if let Some(item) = item {
                    yield item;
                }
            }
        }
    }
}

fn flush_trailing(
    decoder: &mut NdjsonDecoder,
) -> Vec<Result<serde_json::Value, serde_json::Error>> {
    decoder.finish().into_iter().collect()
}

fn parse_line(
    value: serde_json::Value,
    control_version: bool,
    stream_version: MessageStreamVersion,
) -> Result<Option<NdjsonItem>, NdjsonError> {
    if control_version && read_stream_control(&value).is_some() {
        return Ok(Some(NdjsonItem::LeaseEnded));
    }
    let event = normalize_message_stream_event(stream_version, value)?;
    Ok(Some(NdjsonItem::Event(event)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeSleeper;
    use bytes::Bytes;
    use futures::stream;

    fn body_of(chunks: Vec<&'static str>) -> ByteStream {
        Box::pin(stream::iter(chunks.into_iter().map(|c| Ok(Bytes::from(c)))))
    }

    #[tokio::test]
    async fn yields_one_event_per_complete_line_across_chunk_boundaries() {
        let body = body_of(vec![
            "{\"type\":\"turn.started\",\"data\":{\"sequence\":1,\"turnId\":\"t1\"},\"meta\":{\"at\":\"2026-01-01T00:00:00Z\"}}\n",
            "\n",
            "{\"type\":\"turn.completed\",\"data\":{\"sequence\":2,\"turnId\":\"t1\"},\"meta\":{\"at\":\"2026-01-01T00:00:01Z\"}}\n",
        ]);
        let sleeper = Arc::new(FakeSleeper::new());
        let stream = read_ndjson_stream(
            body,
            NdjsonOptions {
                control_version: false,
                idle_timeout: None,
                stream_version: MessageStreamVersion::V25,
                signal: None,
            },
            sleeper,
        );
        let items: Vec<_> = stream.collect().await;
        assert_eq!(items.len(), 2);
        for item in &items {
            assert!(matches!(item, Ok(NdjsonItem::Event(_))));
        }
    }

    #[tokio::test]
    async fn recognizes_the_lease_ended_sentinel_only_in_leased_mode() {
        let body = body_of(vec!["{\"$eve\":\"stream.lease-ended\",\"version\":1}\n"]);
        let sleeper = Arc::new(FakeSleeper::new());
        let stream = read_ndjson_stream(
            body,
            NdjsonOptions {
                control_version: true,
                idle_timeout: None,
                stream_version: MessageStreamVersion::V25,
                signal: None,
            },
            sleeper,
        );
        let items: Vec<_> = stream.collect().await;
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], Ok(NdjsonItem::LeaseEnded)));
    }

    #[tokio::test]
    async fn yields_a_trailing_line_without_a_final_newline() {
        let body = body_of(vec![
            "{\"type\":\"turn.started\",\"data\":{\"sequence\":1,\"turnId\":\"t1\"},\"meta\":{\"at\":\"x\"}}",
        ]);
        let sleeper = Arc::new(FakeSleeper::new());
        let stream = read_ndjson_stream(
            body,
            NdjsonOptions {
                control_version: false,
                idle_timeout: None,
                stream_version: MessageStreamVersion::V25,
                signal: None,
            },
            sleeper,
        );
        let items: Vec<_> = stream.collect().await;
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], Ok(NdjsonItem::Event(_))));
    }
}
