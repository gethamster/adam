//! Parsing a run's byte stream into protocol events (`execution/ndjson-stream.ts`).
//!
//! The session stream is newline-delimited JSON: each chunk may carry any fraction of a line, so
//! the decoder buffers until a newline and normalizes every decoded event from the stream version
//! it was persisted at.

use adam_channel::BoxError;
use adam_channel::runtime::EventStream;
use adam_protocol::GetEventStreamOptions;
use adam_protocol::ndjson::parse_ndjson_stream;
use adam_protocol::normalize_persisted_message_stream_event;
use adam_workflow::{RunReadable, SharedStore};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use std::collections::VecDeque;

const RECENT_SNAPSHOT_MAX_BYTES: usize = 4 * 1024 * 1024;
const RECENT_SNAPSHOT_MAX_RECORDS: usize = 500;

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
/// Negative offsets select recent raw chunks, with bounded decoding and a checked line boundary;
/// an unavailable predecessor or a cut through a line rejects that snapshot.
pub async fn snapshot_ndjson_events(
    store: SharedStore,
    run_id: &str,
    options: GetEventStreamOptions,
) -> Result<EventStream, BoxError> {
    let name = adam_workflow::stream_name(None);
    let tail = store.stream_info(run_id, &name).await?.tail_index;
    let end = tail
        .checked_add(1)
        .and_then(|end| u64::try_from(end).ok())
        .ok_or("Invalid event stream tail index.")?;
    let offset = options.start_index.unwrap_or(0);
    let start = if offset < 0 {
        end.saturating_sub(offset.unsigned_abs())
    } else {
        (offset as u64).min(end)
    };
    if start > 0 && start < end {
        let previous = store.stream_chunks(run_id, &name, start - 1, 1).await?;
        if previous.start_index != start - 1
            || previous.chunks.len() != 1
            || previous.chunks[0].last() != Some(&b'\n')
        {
            return Err("Event snapshot starts inside an incomplete line.".into());
        }
    }
    // This applies only to explicitly recent snapshots. Full retained-history snapshots keep
    // their existing behavior. Check before the NDJSON decoder can eagerly parse a large chunk.
    let budget = (offset < 0).then_some((RECENT_SNAPSHOT_MAX_BYTES, RECENT_SNAPSHOT_MAX_RECORDS));
    let state = (
        store,
        run_id.to_string(),
        name,
        start,
        VecDeque::<Bytes>::new(),
        budget,
    );
    let chunks = futures::stream::try_unfold(
        state,
        move |(store, run_id, name, mut next, mut buffered, mut budget)| async move {
            if buffered.is_empty() && next < end {
                let limit = (end - next).min(256) as usize;
                let page = store.stream_chunks(&run_id, &name, next, limit).await?;
                if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
                    return Err::<_, BoxError>(
                        "Event history changed while reading its snapshot.".into(),
                    );
                }
                if let Some((bytes, lines)) = &mut budget {
                    for chunk in &page.chunks {
                        *bytes = bytes
                            .checked_sub(chunk.len())
                            .ok_or("Recent event snapshot exceeded its byte budget.")?;
                        let newlines = chunk.iter().filter(|byte| **byte == b'\n').count();
                        *lines = lines
                            .checked_sub(newlines)
                            .ok_or("Recent event snapshot exceeded its record budget.")?;
                    }
                }
                next += page.chunks.len() as u64;
                buffered.extend(page.chunks);
            }
            Ok(buffered
                .pop_front()
                .map(|chunk| (chunk, (store, run_id, name, next, buffered, budget))))
        },
    );
    Ok(parse_ndjson_event_chunks(Box::pin(chunks)))
}
