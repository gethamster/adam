//! Fresh-provider ID allocation from this Session's complete retained native evidence.
//!
//! A public call ID reserves a spelling; it never proves execution, approval, or replay ownership.
use adam_definitions::context::CancelToken;
use adam_harness::provider_call_ids::ProviderCallIds;
use adam_harness::types::HarnessSession;
use adam_protocol::ndjson::NdjsonDecoder;
use adam_protocol::{StreamEventBody, normalize_persisted_message_stream_event};
use adam_workflow::{RunWritable, WorkflowCtx};

use crate::error::{SessionError, SessionResult};

const PAGE_SIZE: u64 = 128;

fn unavailable() -> SessionError {
    SessionError::message("The retained native provider call identities could not be verified.")
}

pub(crate) async fn seed(
    workflow: &WorkflowCtx,
    writer: &RunWritable,
    session: &HarnessSession,
    abort: Option<&CancelToken>,
) -> SessionResult<ProviderCallIds> {
    let Some(step) = workflow.session_step_context() else {
        return seed_legacy(workflow, writer, session, abort).await;
    };
    if session.session_id != step.run_id
        || writer.run_id() != step.run_id
        || writer.name() != "default"
    {
        return Err(unavailable());
    }
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(SessionError::TurnCancelled);
    }
    let owner = step.owner.as_ref().ok_or_else(unavailable)?;
    let store = step.engine().store();
    if !store.session_call_names_imported(&step.run_id).await? {
        let imported = seed_legacy(workflow, writer, session, abort).await?;
        store
            .reserve_session_call_name_owned(&step.run_id, imported.reserved_ids(), None, owner)
            .await?;
    }
    let ids = ProviderCallIds::for_session(session)?;
    Ok(ids.with_reservation(std::sync::Arc::new(move |raw, known| {
        let step = step.clone();
        Box::pin(async move {
            let owner = step.owner.as_ref().ok_or_else(|| {
                adam_model::ModelError::other("Native call name owner is unavailable.")
            })?;
            step.engine()
                .store()
                .reserve_session_call_name_owned(&step.run_id, known, Some(raw), owner)
                .await
                .map_err(|_| {
                    adam_model::ModelError::other(
                        "The native provider call name could not be reserved.",
                    )
                })?
                .ok_or_else(|| {
                    adam_model::ModelError::other("The native provider call name was not reserved.")
                })
        })
    })))
}

/// Reads one fixed physical end in cancellable pages. There is no per-Session history quota.
/// RunWritable reads do not verify a lease: existing native provider/effect fences still own that.
async fn seed_legacy(
    workflow: &WorkflowCtx,
    writer: &RunWritable,
    session: &HarnessSession,
    abort: Option<&CancelToken>,
) -> SessionResult<ProviderCallIds> {
    if session.session_id.is_empty()
        || session.session_id != workflow.run_id()
        || writer.run_id() != workflow.run_id()
        || writer.name() != "default"
    {
        return Err(unavailable());
    }
    let ids = ProviderCallIds::for_session(session)?;
    let tail = match abort {
        Some(abort) => tokio::select! {
            biased;
            () = abort.cancelled() => return Err(SessionError::TurnCancelled),
            tail = writer.tail_index() => tail?,
        },
        None => writer.tail_index().await?,
    };
    let end = tail
        .checked_add(1)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(unavailable)?;
    let mut next = 0;
    let mut decoder = NdjsonDecoder::new();
    let mut utf8_tail = Vec::new();
    while next < end {
        if abort.is_some_and(CancelToken::is_cancelled) {
            return Err(SessionError::TurnCancelled);
        }
        let limit = (end - next).min(PAGE_SIZE) as usize;
        let read = writer.read_chunks(next, limit);
        let page = match abort {
            Some(abort) => tokio::select! {
                biased;
                () = abort.cancelled() => return Err(SessionError::TurnCancelled),
                page = read => page?,
            },
            None => read.await?,
        };
        if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
            return Err(unavailable());
        }
        next = next
            .checked_add(page.chunks.len() as u64)
            .ok_or_else(unavailable)?;
        for chunk in page.chunks {
            validate_utf8(&mut utf8_tail, &chunk)?;
            for value in decoder.push(&chunk) {
                include_event(&ids, &session.session_id, value.map_err(|_| unavailable())?)?;
            }
        }
    }
    if !utf8_tail.is_empty() {
        return Err(unavailable());
    }
    if let Some(value) = decoder.finish() {
        include_event(&ids, &session.session_id, value.map_err(|_| unavailable())?)?;
    }
    // records validates the existing fixed-run Tool bindings, including unacknowledged IDs.
    // check_admission elsewhere still refuses unfinished operations; this read cannot grant one.
    let log = crate::inline_completion::CompletionLog::for_workflow(workflow);
    let read = log.tool_call_ids(&session.session_id);
    let inline_ids = match abort {
        Some(abort) => tokio::select! {
            biased;
            () = abort.cancelled() => return Err(SessionError::TurnCancelled),
            ids = read => ids?,
        },
        None => read.await?,
    };
    ids.include_ids(inline_ids)?;
    Ok(ids)
}

fn validate_utf8(tail: &mut Vec<u8>, chunk: &[u8]) -> SessionResult<()> {
    let mut bytes = std::mem::take(tail);
    bytes.extend_from_slice(chunk);
    match std::str::from_utf8(&bytes) {
        Ok(_) => Ok(()),
        Err(error) if error.error_len().is_none() => {
            tail.extend_from_slice(&bytes[error.valid_up_to()..]);
            Ok(())
        }
        Err(_) => Err(unavailable()),
    }
}

fn include_event(
    ids: &ProviderCallIds,
    session_id: &str,
    value: adam_protocol::JsonValue,
) -> SessionResult<()> {
    let event = normalize_persisted_message_stream_event(value).map_err(|_| unavailable())?;
    let mut taken = Vec::new();
    match event.body {
        StreamEventBody::ActionInputAppended(data) => taken.push(data.call_id),
        StreamEventBody::ActionsRequested(data) => {
            taken.extend(
                data.actions
                    .iter()
                    .map(|action| action.call_id().to_string()),
            );
            taken.extend(data.presentation.into_iter().flat_map(|p| p.into_keys()));
        }
        StreamEventBody::InputRequested(data) => {
            for request in data.requests {
                taken.push(request.request_id);
                taken.push(request.action.call_id);
                taken.extend(request.action.parent_call_id);
            }
        }
        StreamEventBody::InputResolved(data) => {
            taken.extend(
                data.resolutions
                    .into_iter()
                    .map(|resolution| resolution.request_id),
            );
        }
        StreamEventBody::ApprovalCandidate(data) => taken.push(data.request_id),
        StreamEventBody::ApprovalSettled(data) => taken.push(data.request_id),
        StreamEventBody::ActionPartial(data) => {
            taken.push(data.result.call_id);
            taken.extend(data.presentation.into_iter().flat_map(|p| p.into_keys()));
        }
        StreamEventBody::ActionResult(data) => {
            taken.push(data.result.call_id().to_string());
            taken.extend(data.presentation.into_iter().flat_map(|p| p.into_keys()));
        }
        StreamEventBody::SubagentCalled(data) => {
            if data.session_id != session_id {
                return Err(unavailable());
            }
            taken.push(data.call_id);
        }
        StreamEventBody::SubagentEvent(data) => taken.push(data.call_id),
        StreamEventBody::SubagentStarted(data) => taken.push(data.call_id),
        StreamEventBody::SubagentCompleted(data) => taken.push(data.call_id),
        // A nested child's own calls belong to that child's allocation horizon, not this one.
        _ => {}
    }
    ids.include_ids(taken)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf8_validation_is_incremental_and_never_replaces_invalid_bytes() {
        let mut tail = Vec::new();
        validate_utf8(&mut tail, &[0xe2, 0x82]).unwrap();
        assert_eq!(tail, [0xe2, 0x82]);
        validate_utf8(&mut tail, &[0xac, b'\n']).unwrap();
        assert!(tail.is_empty());
        assert!(validate_utf8(&mut tail, &[0xff]).is_err());
    }
}
