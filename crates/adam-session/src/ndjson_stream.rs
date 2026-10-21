//! Parsing a run's byte stream into protocol events (`execution/ndjson-stream.ts`).
//!
//! The session stream is newline-delimited JSON: each chunk may carry any fraction of a line, so
//! the decoder buffers until a newline and normalizes every decoded event from the stream version
//! it was persisted at.

use adam_channel::BoxError;
use adam_channel::runtime::EventStream;
use adam_protocol::ndjson::parse_ndjson_stream;
use adam_protocol::normalize_persisted_message_stream_event;
use adam_workflow::{RunReadable, SharedStore};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use std::collections::VecDeque;

/// Parses a run readable into a stream of normalized protocol events.
pub fn parse_ndjson_event_stream(readable: RunReadable) -> EventStream {
    let bytes = readable.map(|chunk| chunk.map_err(|error| Box::new(error) as BoxError));
    parse_ndjson_event_chunks(Box::pin(bytes))
}

fn parse_ndjson_event_chunks(bytes: BoxStream<'static, Result<Bytes, BoxError>>) -> EventStream {
    let events = parse_ndjson_stream(bytes, |value| {
        normalize_persisted_message_stream_event(value).map_err(|error| Box::new(error) as BoxError)
    })
    .map(|outcome| outcome.and_then(|normalized| normalized));
    Box::pin(events)
}

/// Captures a physical byte-chunk boundary before constructing a finite history reader.
/// Fetching finite pages directly avoids following an open run or hanging on deleted chunks.
pub async fn snapshot_ndjson_events(
    store: SharedStore,
    run_id: &str,
) -> Result<EventStream, BoxError> {
    let name = adam_workflow::stream_name(None);
    let tail = store.stream_info(run_id, &name).await?.tail_index;
    let end = tail
        .checked_add(1)
        .and_then(|end| u64::try_from(end).ok())
        .ok_or("Invalid event stream tail index.")?;
    let state = (
        store,
        run_id.to_string(),
        name,
        0u64,
        VecDeque::<Bytes>::new(),
    );
    let chunks = futures::stream::try_unfold(
        state,
        move |(store, run_id, name, mut next, mut buffered)| async move {
            if buffered.is_empty() && next < end {
                let limit = (end - next).min(256) as usize;
                let page = store.stream_chunks(&run_id, &name, next, limit).await?;
                if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
                    return Err::<_, BoxError>(
                        "Event history changed while reading its snapshot.".into(),
                    );
                }
                next += page.chunks.len() as u64;
                buffered.extend(page.chunks);
            }
            Ok(buffered
                .pop_front()
                .map(|chunk| (chunk, (store, run_id, name, next, buffered))))
        },
    );
    Ok(parse_ndjson_event_chunks(Box::pin(chunks)))
}
