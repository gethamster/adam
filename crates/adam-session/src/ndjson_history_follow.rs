//! Read-only retained-history follow; only the durable source owner ends its byte stream.
use super::{RECENT_SNAPSHOT_MAX_BYTES, RECENT_SNAPSHOT_MAX_RECORDS, snapshot_chunks};
use adam_channel::{BoxError, delivery::SessionLineStream};
use adam_protocol::{GetEventStreamOptions, JsonValue, current_history::CurrentHistoryReader};
use adam_workflow::Engine;
use futures::StreamExt;
use std::{collections::VecDeque, sync::Arc};

#[path = "ndjson_history_follow_source.rs"]
mod source;

fn line(reader: &mut CurrentHistoryReader, record: &JsonValue, position: u64) -> JsonValue {
    reader
        .read(record, position)
        .map(|line| serde_json::to_value(line).expect("history line serializes"))
        .unwrap_or_else(|| serde_json::json!({"$eve":"position","next":position+1}))
}

/// Count the captured complete prefix for a recent cursor without following an open owner.
/// A nonterminal writer may have a split line in flight; it belongs to the live reader.
async fn recent_start(engine: &Engine, id: &str, requested: u64) -> Result<u64, BoxError> {
    let store = engine.store();
    let terminal = store.get_run(id).await?.status.is_terminal();
    let mut chunks =
        snapshot_chunks(store.clone(), id, GetEventStreamOptions::default(), 256).await?;
    let mut decoder = adam_protocol::ndjson::NdjsonDecoder::new();
    let mut reader = CurrentHistoryReader::default();
    let mut position = 0_u64;
    let mut sizes = VecDeque::new();
    let mut recent_bytes = 0_usize;
    let mut observe = |record: JsonValue| -> Result<(), BoxError> {
        let next = position
            .checked_add(1)
            .ok_or("History position overflow.")?;
        let value = line(&mut reader, &record, position);
        let size = adam_protocol::ndjson::encode_ndjson_line(&value).len();
        position = next;
        sizes.push_back(size);
        recent_bytes = recent_bytes
            .checked_add(size)
            .ok_or("History snapshot is too large.")?;
        while sizes.len() as u64 > requested.min(RECENT_SNAPSHOT_MAX_RECORDS as u64) {
            recent_bytes -= sizes.pop_front().expect("nonempty recent history");
        }
        Ok(())
    };
    while let Some(chunk) = chunks.next().await {
        for record in decoder.push(&chunk?) {
            observe(record?)?;
        }
    }
    if terminal && let Some(record) = decoder.finish() {
        observe(record?)?;
    }
    if requested.min(position) > RECENT_SNAPSHOT_MAX_RECORDS as u64 {
        return Err("Recent current history snapshot exceeded its record budget.".into());
    }
    if recent_bytes > RECENT_SNAPSHOT_MAX_BYTES {
        return Err("Recent current history snapshot exceeded its byte budget.".into());
    }
    Ok(position.saturating_sub(requested))
}

pub(crate) async fn follow_current_history(
    engine: Arc<Engine>,
    id: &str,
    start_index: Option<i64>,
) -> Result<SessionLineStream, BoxError> {
    let requested = start_index.unwrap_or(0);
    let from = if requested < 0 {
        recent_start(&engine, id, requested.unsigned_abs()).await?
    } else {
        requested as u64
    };
    // Replay the immutable prefix into the reader even when it precedes the requested cursor.
    // The exact source's durable terminal status bounds its final tail. Worker availability is
    // not retirement evidence. Dropping the consumer drops the underlying subscription.
    let bytes = source::chunks(engine.store().clone(), id.to_owned());
    let records =
        adam_protocol::ndjson::parse_ndjson_stream(Box::pin(bytes), std::convert::identity);
    let state = (records, CurrentHistoryReader::default(), 0_u64);
    Ok(Box::pin(futures::stream::try_unfold(
        state,
        move |(mut records, mut reader, mut position)| async move {
            loop {
                let Some(record) = records.next().await else {
                    return Ok(None);
                };
                let record = record?;
                let next = position
                    .checked_add(1)
                    .ok_or("History position overflow.")?;
                let value = line(&mut reader, &record, position);
                let visible = position >= from;
                position = next;
                if visible {
                    return Ok(Some((
                        adam_protocol::ndjson::encode_ndjson_line(&value),
                        (records, reader, position),
                    )));
                }
            }
        },
    )))
}
