//! Pending human input comes from accepted native lifecycle facts, not response submission.
use std::collections::BTreeSet;

use adam_protocol::input::InputRequest;
use adam_protocol::message::{StreamEvent, StreamEventBody};

/// Keep the original request order and its owning turn across response-turn segments.
pub(crate) fn project_pending_inputs(events: &[StreamEvent]) -> Vec<InputRequest> {
    let mut pending: Vec<(String, InputRequest)> = Vec::new();
    let mut seen = BTreeSet::new();
    for event in events {
        if let Some(id) = event.id()
            && !seen.insert(id)
        {
            continue;
        }
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    match pending.iter_mut().find(|(turn, existing)| {
                        turn == &data.turn_id && existing.request_id == request.request_id
                    }) {
                        Some((_, existing)) => *existing = request.clone(),
                        None => pending.push((data.turn_id.clone(), request.clone())),
                    }
                }
            }
            StreamEventBody::InputResolved(data) => {
                pending.retain(|(turn, request)| {
                    turn != &data.turn_id
                        || !data.resolutions.iter().any(|resolution| {
                            resolution.request_id == request.request_id
                                && resolution.kind == request.kind
                        })
                });
            }
            StreamEventBody::TurnCancelled(data) => {
                pending.retain(|(turn, _)| turn != &data.turn_id);
            }
            StreamEventBody::TurnFailed(data) => {
                pending.retain(|(turn, _)| turn != &data.turn_id);
            }
            StreamEventBody::ContextCleared(_) | StreamEventBody::SessionFailed(_) => {
                pending.clear()
            }
            // A parked turn is completed before session.waiting; that epilogue cannot retire
            // its unanswered requests. New-turn activity is not a resolution either.
            _ => {}
        }
    }
    pending.into_iter().map(|(_, request)| request).collect()
}

#[cfg(test)]
#[path = "pending_inputs_tests.rs"]
mod tests;
