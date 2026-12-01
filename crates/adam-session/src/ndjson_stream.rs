//! Parsing a run's byte stream into protocol events (`execution/ndjson-stream.ts`).
//!
//! The session stream is newline-delimited JSON: each chunk may carry any fraction of a line, so
//! the decoder buffers until a newline and normalizes every decoded event from the stream version
//! it was persisted at.

use adam_channel::BoxError;
use adam_channel::runtime::EventStream;
use adam_protocol::ndjson::{NdjsonDecoder, parse_ndjson_stream};
use adam_protocol::normalize_persisted_message_stream_event;
use adam_protocol::{GetEventStreamOptions, JsonValue};
use adam_workflow::{RunReadable, SharedStore};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use std::collections::VecDeque;

const RECENT_SNAPSHOT_MAX_BYTES: usize = 4 * 1024 * 1024;
const RECENT_SNAPSHOT_MAX_RECORDS: usize = 500;

#[path = "ndjson_history_follow.rs"]
mod history_follow;
pub(crate) use history_follow::follow_current_history;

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
    Ok(parse_ndjson_event_chunks(
        snapshot_chunks(store, run_id, options, 256).await?,
    ))
}

async fn snapshot_chunks(
    store: SharedStore,
    run_id: &str,
    options: GetEventStreamOptions,
    page_size: u64,
) -> Result<BoxStream<'static, Result<Bytes, BoxError>>, BoxError> {
    Ok(capture_snapshot_chunks(store, run_id, options, page_size)
        .await?
        .chunks)
}

struct ChunkSnapshot {
    chunks: BoxStream<'static, Result<Bytes, BoxError>>,
    closed: bool,
}

async fn capture_snapshot_chunks(
    store: SharedStore,
    run_id: &str,
    options: GetEventStreamOptions,
    page_size: u64,
) -> Result<ChunkSnapshot, BoxError> {
    let name = adam_workflow::stream_name(None);
    let info = store.stream_info(run_id, &name).await?;
    let end = info
        .tail_index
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
                let limit = (end - next).min(page_size) as usize;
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
    Ok(ChunkSnapshot {
        chunks: Box::pin(chunks),
        closed: info.done,
    })
}

enum TailPolicy {
    Ignore,
    ValidOnly,
    Strict,
}

async fn decode_captured_records(
    mut chunks: BoxStream<'static, Result<Bytes, BoxError>>,
    tail_policy: TailPolicy,
    mut observe: impl FnMut(JsonValue) -> Result<(), BoxError>,
) -> Result<(), BoxError> {
    let mut decoder = NdjsonDecoder::new();
    while let Some(chunk) = chunks.next().await {
        for record in decoder.push(&chunk?) {
            observe(record?)?;
        }
    }

    if matches!(tail_policy, TailPolicy::Ignore) {
        return Ok(());
    }
    match decoder.finish() {
        Some(Ok(record)) => observe(record),
        Some(Err(error)) if matches!(tail_policy, TailPolicy::ValidOnly) && error.is_eof() => {
            Ok(())
        }
        Some(Err(error)) => Err(error.into()),
        None => Ok(()),
    }
}

/// Captures retained history before decoding, preserving original event slots across raw chunks.
/// Prefix reconstruction is read-only and never registers a delivery publication baseline.
pub async fn snapshot_current_history(
    store: SharedStore,
    run_id: &str,
    start_index: Option<i64>,
) -> Result<adam_channel::runtime::CurrentHistorySnapshot, BoxError> {
    use adam_protocol::current_history::CurrentHistoryReader;
    let metadata = store.get_run_metadata(run_id).await?;
    let terminal = metadata.status.is_terminal();
    let ChunkSnapshot { chunks, closed } =
        capture_snapshot_chunks(store, run_id, GetEventStreamOptions::default(), 256).await?;
    let tail_policy = if terminal || closed {
        TailPolicy::Strict
    } else {
        TailPolicy::ValidOnly
    };
    let mut reader = CurrentHistoryReader::default();
    let mut position = 0_u64;
    let from = start_index.unwrap_or(0);
    let mut lines = VecDeque::new();
    let mut recent_bytes = 0_usize;
    let mut last_budget_drop = None;

    decode_captured_records(chunks, tail_policy, |record| {
        let line = reader.read(&record, position);
        if from < 0 || position >= from as u64 {
            let value = line
                .map(|line| serde_json::to_value(line).expect("history line serializes"))
                .unwrap_or_else(|| serde_json::json!({"$eve":"position","next":position+1}));
            let bytes = adam_protocol::ndjson::encode_ndjson_line(&value);
            recent_bytes = recent_bytes
                .checked_add(bytes.len())
                .ok_or("History snapshot is too large.")?;
            lines.push_back(bytes);
            if from < 0 {
                let keep = from.unsigned_abs().min(RECENT_SNAPSHOT_MAX_RECORDS as u64);
                while lines.len() as u64 > keep {
                    recent_bytes -= lines.pop_front().expect("nonempty recent history").len();
                }
                while recent_bytes > RECENT_SNAPSHOT_MAX_BYTES {
                    last_budget_drop = Some(position + 1 - lines.len() as u64);
                    recent_bytes -= lines.pop_front().expect("nonempty oversized history").len();
                }
            }
        }
        position = position
            .checked_add(1)
            .ok_or("History position overflow.")?;
        Ok(())
    })
    .await?;
    // A negative cursor's requested window must not silently shrink to the recent-read budget.
    if from < 0 && from.unsigned_abs().min(position) > RECENT_SNAPSHOT_MAX_RECORDS as u64 {
        return Err("Recent current history snapshot exceeded its record budget.".into());
    }
    if from < 0
        && last_budget_drop
            .is_some_and(|dropped| dropped >= position.saturating_sub(from.unsigned_abs()))
    {
        return Err("Recent current history snapshot exceeded its byte budget.".into());
    }
    let tail_index = i64::try_from(position).map_err(|_| "History tail overflow.")? - 1;
    Ok(adam_channel::runtime::CurrentHistorySnapshot {
        tail_index,
        lines: Box::pin(futures::stream::iter(lines.into_iter().map(Ok))),
    })
}

/// Reads the selected original event slot, decoding only its required physical prefix.
/// Single-chunk pages and early cancellation avoid scanning later events for a matching child.
pub async fn snapshot_history_record(
    store: SharedStore,
    run_id: &str,
    position: u64,
) -> Result<Option<serde_json::Value>, BoxError> {
    let chunks = snapshot_chunks(store, run_id, GetEventStreamOptions::default(), 1).await?;
    let mut records = parse_ndjson_stream(chunks, std::convert::identity);
    let mut index = 0_u64;
    while let Some(record) = records.next().await {
        let record = record?;
        if index == position {
            return Ok(Some(record));
        }
        index = index.checked_add(1).ok_or("History position overflow.")?;
    }
    Ok(None)
}
