//! Parsing a run's byte stream into protocol events (`execution/ndjson-stream.ts`).
//!
//! The session stream is newline-delimited JSON: each chunk may carry any fraction of a line, so
//! the decoder buffers until a newline and normalizes every decoded event from the stream version
//! it was persisted at.

use adam_channel::BoxError;
use adam_channel::runtime::EventStream;
use adam_protocol::ndjson::NdjsonDecoder;
use adam_protocol::{StreamEvent, normalize_persisted_message_stream_event};
use adam_workflow::RunReadable;
use futures::StreamExt;

/// Parses a run readable into a stream of normalized protocol events.
pub fn parse_ndjson_event_stream(readable: RunReadable) -> EventStream {
    let mut decoder = NdjsonDecoder::new();
    let stream = readable.flat_map(move |chunk| {
        let outcomes: Vec<Result<StreamEvent, BoxError>> = match chunk {
            Err(error) => vec![Err(Box::new(error) as BoxError)],
            Ok(bytes) => decoder
                .push(&bytes)
                .into_iter()
                .map(|line| {
                    let value = line.map_err(|error| Box::new(error) as BoxError)?;
                    normalize_persisted_message_stream_event(value)
                        .map_err(|error| Box::new(error) as BoxError)
                })
                .collect(),
        };
        futures::stream::iter(outcomes)
    });
    Box::pin(stream)
}
