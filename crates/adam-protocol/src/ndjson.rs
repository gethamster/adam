//! Newline-delimited JSON framing (`execution/ndjson-stream.ts`, `protocol/message.ts::encodeMessageStreamEvent`).

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_core::Stream;

use crate::errors::BoxError;

/// Incremental NDJSON decoder: feed bytes, receive parsed values line by line.
///
/// Blank lines (heartbeats) are skipped. A trailing unterminated line is returned by
/// [`NdjsonDecoder::finish`].
#[derive(Debug, Default)]
pub struct NdjsonDecoder {
    buffer: BytesMut,
}

impl NdjsonDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends bytes and returns every complete line parsed so far.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Result<serde_json::Value, serde_json::Error>> {
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        while let Some(newline) = self.buffer.iter().position(|b| *b == b'\n') {
            let line = self.buffer.split_to(newline + 1);
            let text = String::from_utf8_lossy(&line[..newline]);
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                out.push(serde_json::from_str(trimmed));
            }
        }
        out
    }

    /// Flushes a trailing unterminated line at end of stream.
    pub fn finish(&mut self) -> Option<Result<serde_json::Value, serde_json::Error>> {
        let rest = self.buffer.split();
        let text = String::from_utf8_lossy(&rest);
        let trimmed = text.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(serde_json::from_str(trimmed))
        }
    }

    /// Bytes buffered without a terminating newline.
    pub fn pending_len(&self) -> usize {
        self.buffer.len()
    }
}

/// Encodes one JSON-serializable value as a single NDJSON line (`${JSON.stringify(v)}\n`).
pub fn encode_ndjson_line<T: serde::Serialize>(value: &T) -> Bytes {
    let mut out = serde_json::to_vec(value).expect("protocol values serialize");
    out.push(b'\n');
    Bytes::from(out)
}

/// Transforms a byte stream of NDJSON into a stream of parsed values (`parseNdjsonStream`).
///
/// `source` is polled lazily, exactly like eve's underlying `ReadableStream`: nothing is read
/// until the returned stream is polled. Dropping the returned stream drops `source` with it,
/// which is Rust's equivalent of eve's `reader.cancel()` forwarding — the source's own `Drop`
/// (or, for a real reader, its teardown) runs as part of that drop, so a parked run's poll loop
/// does not leak past the last poll of this stream.
pub fn parse_ndjson_stream<S, F, T>(source: S, map: F) -> NdjsonStream<S, F>
where
    S: Stream<Item = Result<Bytes, BoxError>> + Unpin,
    F: FnMut(serde_json::Value) -> T,
{
    NdjsonStream {
        source,
        decoder: NdjsonDecoder::new(),
        map,
        pending: VecDeque::new(),
        done: false,
    }
}

/// Stream returned by [`parse_ndjson_stream`].
pub struct NdjsonStream<S, F> {
    source: S,
    decoder: NdjsonDecoder,
    map: F,
    pending: VecDeque<Result<serde_json::Value, serde_json::Error>>,
    done: bool,
}

impl<S, F, T> Stream for NdjsonStream<S, F>
where
    S: Stream<Item = Result<Bytes, BoxError>> + Unpin,
    F: FnMut(serde_json::Value) -> T + Unpin,
{
    type Item = Result<T, BoxError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(line) = self.pending.pop_front() {
                return Poll::Ready(Some(match line {
                    Ok(value) => Ok((self.map)(value)),
                    Err(error) => {
                        self.done = true;
                        Err(Box::new(error) as BoxError)
                    }
                }));
            }
            if self.done {
                return Poll::Ready(None);
            }
            match Pin::new(&mut self.source).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    if let Some(line) = self.decoder.finish() {
                        self.pending.push_back(line);
                    }
                    self.done = true;
                }
                Poll::Ready(Some(Err(error))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(error)));
                }
                Poll::Ready(Some(Ok(bytes))) => {
                    let lines = self.decoder.push(&bytes);
                    self.pending.extend(lines);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::StreamExt;
    use futures::executor::block_on;

    use super::*;

    #[test]
    fn splits_lines_across_chunk_boundaries_and_skips_heartbeats() {
        let mut decoder = NdjsonDecoder::new();
        assert!(decoder.push(b"{\"a\":").is_empty());
        let first = decoder.push(b"1}\n\n  \n{\"b\":2}\n{\"c\"");
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].as_ref().unwrap()["a"], 1);
        assert_eq!(first[1].as_ref().unwrap()["b"], 2);
        let tail = decoder.push(b":3}");
        assert!(tail.is_empty());
        assert_eq!(decoder.finish().unwrap().unwrap()["c"], 3);
        assert!(decoder.finish().is_none());
    }

    #[test]
    fn encodes_one_line_per_value() {
        assert_eq!(
            &encode_ndjson_line(&serde_json::json!({"x": 1}))[..],
            b"{\"x\":1}\n"
        );
    }

    // Ports of `execution/ndjson-stream.test.ts`'s `parseNdjsonStream` describe block.

    fn ok(bytes: &'static [u8]) -> Result<Bytes, BoxError> {
        Ok(Bytes::from_static(bytes))
    }

    #[test]
    fn parses_newline_delimited_json_into_values() {
        let source = futures::stream::iter([ok(b"{\"i\":0}\n{\"i\":1}\n"), ok(b"{\"i\":2}\n")]);

        let values: Vec<serde_json::Value> =
            block_on(parse_ndjson_stream(source, |value| value).collect::<Vec<_>>())
                .into_iter()
                .map(|item| item.unwrap())
                .collect();

        assert_eq!(
            values,
            vec![
                serde_json::json!({"i": 0}),
                serde_json::json!({"i": 1}),
                serde_json::json!({"i": 2}),
            ]
        );
    }

    #[test]
    fn emits_a_trailing_line_that_is_not_newline_terminated_at_eof() {
        let source = futures::stream::iter([ok(b"{\"i\":0}\n{\"i\":1}")]);

        let values: Vec<serde_json::Value> =
            block_on(parse_ndjson_stream(source, |value| value).collect::<Vec<_>>())
                .into_iter()
                .map(|item| item.unwrap())
                .collect();

        assert_eq!(
            values,
            vec![serde_json::json!({"i": 0}), serde_json::json!({"i": 1})]
        );
    }

    #[test]
    fn reassembles_values_split_across_chunk_boundaries() {
        let source = futures::stream::iter([ok(b"{\"i\":"), ok(b"0}\n")]);

        let values: Vec<serde_json::Value> =
            block_on(parse_ndjson_stream(source, |value| value).collect::<Vec<_>>())
                .into_iter()
                .map(|item| item.unwrap())
                .collect();

        assert_eq!(values, vec![serde_json::json!({"i": 0})]);
    }

    #[test]
    fn maps_parsed_values_before_exposing_them() {
        let source = futures::stream::iter([ok(b"{\"i\":1}\n")]);

        let values: Vec<serde_json::Value> = block_on(
            parse_ndjson_stream(source, |value| {
                let i = value["i"].as_i64().unwrap();
                serde_json::json!({"i": i + 1})
            })
            .collect::<Vec<_>>(),
        )
        .into_iter()
        .map(|item| item.unwrap())
        .collect();

        assert_eq!(values, vec![serde_json::json!({"i": 2})]);
    }

    /// A source that yields one chunk and then stays pending forever, mirroring eve's
    /// parked-run regression fixture. Its `Drop` flips `dropped`, standing in for eve's
    /// `reader.cancel(reason)` callback: in Rust, cancellation is dropping the stream.
    struct NeverEndingSource {
        first: Option<Result<Bytes, BoxError>>,
        dropped: Arc<AtomicBool>,
    }

    impl Stream for NeverEndingSource {
        type Item = Result<Bytes, BoxError>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.first.take() {
                Some(item) => Poll::Ready(Some(item)),
                None => Poll::Pending,
            }
        }
    }

    impl Drop for NeverEndingSource {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn forwards_cancellation_to_a_source_that_never_reaches_eof() {
        let dropped = Arc::new(AtomicBool::new(false));
        let source = NeverEndingSource {
            first: Some(ok(b"{\"i\":0}\n")),
            dropped: dropped.clone(),
        };

        let mut stream = parse_ndjson_stream(source, |value| value);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        let first = Pin::new(&mut stream).poll_next(&mut cx);
        assert!(matches!(first, Poll::Ready(Some(Ok(_)))));
        assert!(!dropped.load(Ordering::SeqCst));

        drop(stream);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn surfaces_source_errors_to_the_consumer() {
        let source = futures::stream::iter([Err(
            Box::<dyn std::error::Error + Send + Sync>::from("source exploded") as BoxError,
        )]);

        let values: Vec<Result<serde_json::Value, BoxError>> =
            block_on(parse_ndjson_stream(source, |value| value).collect::<Vec<_>>());

        assert_eq!(values.len(), 1);
        let error = values.into_iter().next().unwrap().unwrap_err();
        assert_eq!(error.to_string(), "source exploded");
    }
}
