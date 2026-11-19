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

/// Coordinates of the native event that first published this request.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptEventCoordinates {
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

impl PromptEventCoordinates {
    fn matches(&self, sequence: u64, step_index: u64, turn_id: &str) -> bool {
        self.sequence == sequence && self.step_index == step_index && self.turn_id == turn_id
    }
}

/// Public display data bound to an opaque native pending-request owner.
/// The key contains no credentials and confers no answer authority.
#[doc(hidden)]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptViewEntry {
    pub request: InputRequest,
    pub owner_key: String,
    /// Older native all-local batches retain their owner and vector order without event
    /// coordinates. Only a current native owner rebind may retire such a row.
    #[serde(default)]
    pub event: Option<PromptEventCoordinates>,
}

// The native matcher reads its owning pending batches, never this serialized display view.
// Durable metadata survives provider context refresh; old unbound views fail closed.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundPromptView {
    entries: Vec<PromptViewEntry>,
    waiting: BTreeSet<String>,
    candidates: BTreeMap<String, String>,
    closed_owners: BTreeSet<String>,
}
// Legacy rows have no native owner binding. They may reopen for reconciliation,
// but cannot be presented as a verified queue, including when their list is empty.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyPromptView {
    requests: Vec<InputRequest>,
    waiting: BTreeSet<String>,
    candidates: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum PromptView {
    Bound(BoundPromptView),
    Unavailable(LegacyPromptView),
}
context_key!(static PROMPT_VIEW: PromptView = "eve.internal.channelPromptView");

fn validate_entries(entries: &[PromptViewEntry]) -> Result<(), BoxError> {
    let mut ids = BTreeSet::new();
    let mut owners = BTreeSet::new();
    for entry in entries {
        if entry.owner_key.is_empty()
            || !ids.insert(&entry.request.request_id)
            || !owners.insert(&entry.owner_key)
        {
            return Err("Pending prompts require distinct native owners and request IDs.".into());
        }
    }
    Ok(())
}

/// The request a typed reply addresses now, as observed by a native channel callback.
/// Missing view metadata is an error, not evidence that no requests are open.
pub fn next_prompt(context: &dyn ContextReader) -> Result<Option<InputRequest>, BoxError> {
    Ok(next_prompt_entry(context)?.map(|entry| entry.request))
}

/// Display-only current native row; its opaque owner key is never an answer capability.
#[doc(hidden)]
pub fn next_prompt_entry(context: &dyn ContextReader) -> Result<Option<PromptViewEntry>, BoxError> {
    let PromptView::Bound(view) = context.require(&PROMPT_VIEW)? else {
        return Err("The native pending prompt view is unavailable.".into());
    };
    validate_entries(&view.entries)?;
    let selected = select_next_prompt(
        view.entries
            .iter()
            .filter(|entry| !view.closed_owners.contains(&entry.owner_key))
            .map(|entry| &entry.request),
        |id| view.waiting.contains(id) || view.candidates.values().any(|request| request == id),
    );
    Ok(selected
        .and_then(|request| {
            view.entries
                .iter()
                .find(|entry| entry.request.request_id == request.request_id)
        })
        .cloned())
}
/// Includes waiting owners so an unknown send remains held across temporary head changes.
#[doc(hidden)]
pub fn live_prompt_entries(context: &dyn ContextReader) -> Result<Vec<PromptViewEntry>, BoxError> {
    let PromptView::Bound(view) = context.require(&PROMPT_VIEW)? else {
        return Err("The native pending prompt view is unavailable.".into());
    };
    validate_entries(&view.entries)?;
    Ok(view
        .entries
        .iter()
        .filter(|entry| !view.closed_owners.contains(&entry.owner_key))
        .cloned()
        .collect())
}

/// Installs the combined local and child read view from owning native pending-input state.
/// Consumers must never use this display metadata to authorize an answer.
#[doc(hidden)]
pub fn bind_prompt_view(
    context: &mut ContextContainer,
    entries: Vec<PromptViewEntry>,
    waiting: BTreeSet<String>,
    candidates: BTreeMap<String, String>,
) -> Result<(), BoxError> {
    validate_entries(&entries)?;
    let closed_owners = context
        .get(&PROMPT_VIEW)
        .and_then(|view| match view {
            PromptView::Bound(view) => Some(&view.closed_owners),
            PromptView::Unavailable(_) => None,
        })
        .map(|closed_owners| {
            closed_owners
                .iter()
                .filter(|owner| entries.iter().any(|entry| &entry.owner_key == *owner))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    context.set(
        &PROMPT_VIEW,
        PromptView::Bound(BoundPromptView {
            entries,
            waiting,
            candidates,
            closed_owners,
        }),
    );
    Ok(())
}

/// Makes a failed native reconciliation unavailable without inventing an empty queue.
#[doc(hidden)]
pub fn invalidate_prompt_view(context: &mut ContextContainer) {
    context.set(
        &PROMPT_VIEW,
        PromptView::Unavailable(LegacyPromptView {
            requests: Vec::new(),
            waiting: BTreeSet::new(),
            candidates: BTreeMap::new(),
        }),
    );
}

fn has_request_origin(
    view: &BoundPromptView,
    request_id: &str,
    sequence: u64,
    step_index: u64,
    turn_id: &str,
) -> bool {
    view.entries.iter().any(|entry| {
        entry.request.request_id == request_id
            && entry
                .event
                .as_ref()
                .is_some_and(|event| event.matches(sequence, step_index, turn_id))
            && !view.closed_owners.contains(&entry.owner_key)
    })
}

/// Includes the current native event before dispatching its channel handlers.
/// Requests are bound by the owner before publication; events cannot create or retarget them.
#[doc(hidden)]
pub fn observe_prompt_event(context: &mut ContextContainer, event: &StreamEventBody) {
    let Some(PromptView::Bound(mut view)) = context.get(&PROMPT_VIEW).cloned() else {
        return;
    };
    match event {
        StreamEventBody::InputResolved(event) => {
            for resolution in &event.resolutions {
                for entry in &view.entries {
                    if entry.request.request_id == resolution.request_id
                        && entry.event.as_ref().is_some_and(|origin| {
                            origin.matches(event.sequence, event.step_index, &event.turn_id)
                        })
                    {
                        view.closed_owners.insert(entry.owner_key.clone());
                        view.waiting.remove(&resolution.request_id);
                        view.candidates
                            .retain(|_, request| *request != resolution.request_id);
                    }
                }
            }
        }
        StreamEventBody::ApprovalCandidate(event) => {
            if !has_request_origin(
                &view,
                &event.request_id,
                event.sequence,
                event.step_index,
                &event.turn_id,
            ) {
                return;
            }
            if event.outcome == adam_protocol::message::ApprovalCandidateOutcome::Pending {
                view.candidates
                    .insert(event.candidate_id.clone(), event.request_id.clone());
            } else {
                view.candidates.remove(&event.candidate_id);
            }
        }
        StreamEventBody::ApprovalSettled(event) => {
            if !has_request_origin(
                &view,
                &event.request_id,
                event.sequence,
                event.step_index,
                &event.turn_id,
            ) {
                return;
            }
            view.waiting.insert(event.request_id.clone());
            view.candidates
                .retain(|_, request| *request != event.request_id);
        }
        StreamEventBody::SessionFailed(_)
        | StreamEventBody::SessionCompleted
        | StreamEventBody::ContextCleared(_) => {
            view.entries.clear();
            view.waiting.clear();
            view.candidates.clear();
            view.closed_owners.clear();
        }
        _ => return,
    }
    context.set(&PROMPT_VIEW, PromptView::Bound(view));
}

#[cfg(test)]
#[path = "next_prompt_tests.rs"]
mod tests;
