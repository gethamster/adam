//! Parsing a run's byte stream into protocol events (`execution/ndjson-stream.ts`).
//!
//! The session stream is newline-delimited JSON: each chunk may carry any fraction of a line, so
//! the decoder buffers until a newline and normalizes every decoded event from the stream version
//! it was persisted at.

use adam_channel::BoxError;
use adam_channel::runtime::EventStream;
use adam_protocol::ndjson::parse_ndjson_stream;
use adam_protocol::normalize_persisted_message_stream_event;
use adam_workflow::RunReadable;
use futures::StreamExt;

/// Parses a run readable into a stream of normalized protocol events.
pub fn parse_ndjson_event_stream(readable: RunReadable) -> EventStream {
    let bytes = readable.map(|chunk| chunk.map_err(|error| Box::new(error) as BoxError));
    let events = parse_ndjson_stream(bytes, |value| {
        normalize_persisted_message_stream_event(value).map_err(|error| Box::new(error) as BoxError)
    })
    .map(|outcome| outcome.and_then(|normalized| normalized));
    Box::pin(events)
}
