//! Bounded migration of current prompt owners from this session's sealed event stream.
use adam_harness::types::HarnessSession;
use adam_harness::{HarnessError, HarnessResult};
use adam_protocol::ndjson::NdjsonDecoder;
use adam_protocol::{StreamEventBody, normalize_persisted_message_stream_event};
use adam_workflow::RunWritable;

const MAX_CHUNKS: u64 = 4096;
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_EVENTS: usize = 8192;

fn unavailable() -> HarnessError {
    HarnessError::type_error("The native pending prompt history is unavailable")
}

/// Reads only the owning writer's fixed run/namespace, to a captured physical end. No reader
/// follows an open stream, and no arbitrary snapshot/public projection supplies native ownership.
pub async fn reconcile_prompt_state(
    writer: &RunWritable,
    session: &HarnessSession,
) -> HarnessResult<HarnessSession> {
    if !adam_harness::prompt_selection::needs_prompt_reconciliation(session)? {
        return Ok(session.clone());
    }
    let end = writer
        .tail_index()
        .await
        .map_err(|error| HarnessError::from_box(Box::new(error)))?
        .checked_add(1)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(unavailable)?;
    if end > MAX_CHUNKS {
        return Err(unavailable());
    }
    let mut next = 0;
    let mut bytes = 0usize;
    let mut records = 0usize;
    let mut raw = Vec::new();
    let mut decoder = NdjsonDecoder::new();
    let mut events = Vec::new();
    while next < end {
        let limit = (end - next).min(128) as usize;
        let page = writer
            .read_chunks(next, limit)
            .await
            .map_err(|error| HarnessError::from_box(Box::new(error)))?;
        if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
            return Err(unavailable());
        }
        next += page.chunks.len() as u64;
        for chunk in page.chunks {
            bytes = bytes.checked_add(chunk.len()).ok_or_else(unavailable)?;
            if bytes > MAX_BYTES {
                return Err(unavailable());
            }
            records = records
                .checked_add(chunk.iter().filter(|b| **b == b'\n').count())
                .ok_or_else(unavailable)?;
            if records > MAX_EVENTS {
                return Err(unavailable());
            }
            raw.extend_from_slice(&chunk);
            for value in decoder.push(&chunk) {
                append(&mut events, value.map_err(|_| unavailable())?)?;
            }
        }
    }
    std::str::from_utf8(&raw).map_err(|_| unavailable())?;
    if let Some(value) = decoder.finish() {
        append(&mut events, value.map_err(|_| unavailable())?)?;
    }
    adam_harness::prompt_selection::reconcile_prompt_events(session, &events)
}
fn append(events: &mut Vec<StreamEventBody>, value: adam_protocol::JsonValue) -> HarnessResult<()> {
    if events.len() == MAX_EVENTS {
        return Err(unavailable());
    }
    events.push(
        normalize_persisted_message_stream_event(value)
            .map_err(|_| unavailable())?
            .body,
    );
    Ok(())
}

#[cfg(test)]
#[path = "prompt_reconciliation_tests.rs"]
mod tests;
