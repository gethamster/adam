//! The one pending request a typed reply addresses. This view is display data, never authority.

use std::collections::{BTreeMap, BTreeSet};

use adam_context::{ContextContainer, ContextReader, ContextReaderExt, context_key};
use adam_protocol::{InputRequest, InputRequestKind, StreamEventBody};
use serde::{Deserialize, Serialize};

use crate::BoxError;

/// Chooses a budget prompt first, otherwise the oldest unanswered request.
/// The caller owns the request order and the facts describing answers already waiting.
pub fn select_next_prompt<'a>(
    requests: impl IntoIterator<Item = &'a InputRequest>,
    answered: impl Fn(&str) -> bool,
) -> Option<&'a InputRequest> {
    let mut first = None;
    for request in requests {
        if answered(&request.request_id) {
            continue;
        }
        if request.kind == InputRequestKind::SessionLimit {
            return Some(request);
        }
        first.get_or_insert(request);
    }
    first
}

// Only public request data lives here. The native matcher reads its owning pending batches,
// not this serialized read view. Keeping this metadata outside virtual provider values lets
// event callbacks read it after a provider has rebuilt its transient context.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PromptView {
    requests: Vec<InputRequest>,
    waiting: BTreeSet<String>,
    candidates: BTreeMap<String, String>,
}
context_key!(static PROMPT_VIEW: PromptView = "eve.internal.channelPromptView");

/// The request a typed reply addresses now, as observed by a native channel callback.
/// Missing view metadata is an error, not evidence that no requests are open.
pub fn next_prompt(context: &dyn ContextReader) -> Result<Option<InputRequest>, BoxError> {
    let view = context.require(&PROMPT_VIEW)?;
    Ok(select_next_prompt(&view.requests, |id| {
        view.waiting.contains(id) || view.candidates.values().any(|request| request == id)
    })
    .cloned())
}

/// Installs the narrow read view from the owning native pending-input state.
/// Consumers must never use this display metadata to authorize an answer.
#[doc(hidden)]
pub fn bind_prompt_view(
    context: &mut ContextContainer,
    requests: Vec<InputRequest>,
    waiting: BTreeSet<String>,
    candidates: BTreeMap<String, String>,
) -> Result<(), BoxError> {
    let mut ids = BTreeSet::new();
    if requests
        .iter()
        .any(|request| !ids.insert(request.request_id.clone()))
    {
        return Err("Pending prompt request IDs must be unique.".into());
    }
    context.set(
        &PROMPT_VIEW,
        PromptView {
            requests,
            waiting,
            candidates,
        },
    );
    Ok(())
}

/// Includes the current native event before dispatching its channel handlers.
#[doc(hidden)]
pub fn observe_prompt_event(context: &mut ContextContainer, event: &StreamEventBody) {
    let Some(mut view) = context.get(&PROMPT_VIEW).cloned() else {
        return;
    };
    match event {
        StreamEventBody::InputRequested(event) => {
            for request in &event.requests {
                if let Some(existing) = view
                    .requests
                    .iter_mut()
                    .find(|r| r.request_id == request.request_id)
                {
                    *existing = request.clone();
                } else {
                    view.requests.push(request.clone());
                }
            }
        }
        StreamEventBody::InputResolved(event) => {
            for resolution in &event.resolutions {
                view.requests
                    .retain(|request| request.request_id != resolution.request_id);
                view.waiting.remove(&resolution.request_id);
                view.candidates
                    .retain(|_, request| *request != resolution.request_id);
            }
        }
        StreamEventBody::ApprovalCandidate(event) => {
            if event.outcome == adam_protocol::message::ApprovalCandidateOutcome::Pending {
                view.candidates
                    .insert(event.candidate_id.clone(), event.request_id.clone());
            } else {
                view.candidates.remove(&event.candidate_id);
            }
        }
        StreamEventBody::ApprovalSettled(event) => {
            view.waiting.insert(event.request_id.clone());
            view.candidates
                .retain(|_, request| *request != event.request_id);
        }
        StreamEventBody::SessionFailed(_)
        | StreamEventBody::SessionCompleted
        | StreamEventBody::ContextCleared(_) => {
            view.requests.clear();
            view.waiting.clear();
            view.candidates.clear();
        }
        _ => return,
    }
    context.set(&PROMPT_VIEW, view);
}

#[cfg(test)]
#[path = "next_prompt_tests.rs"]
mod tests;
