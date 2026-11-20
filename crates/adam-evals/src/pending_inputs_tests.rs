//! Owning native-event projection units, separate from the public HTTP/client journey.
use super::*;
use crate::conformance::testing::{event, input_requested, session_completed, session_waiting};
use crate::runner::{DeriveRunFactsOptions, derive_run_facts};
use adam_protocol::input::InputRequestKind;
use adam_protocol::message::{
    ContextClearedData, InputResolution, InputResolutionOutcome, InputResolvedData,
    TurnCancelledData, TurnCompletedData, TurnFailedData,
};

fn request(turn: &str, id: &str, kind: InputRequestKind, event_id: &str) -> StreamEvent {
    let mut value = input_requested(id, &format!("call-{id}"), "tool");
    if let StreamEventBody::InputRequested(data) = &mut value.body {
        data.turn_id = turn.to_string();
        data.requests[0].kind = kind;
    }
    value.meta.as_mut().unwrap().id = Some(event_id.into());
    value
}

fn resolution(
    turn: &str,
    id: &str,
    kind: InputRequestKind,
    outcome: InputResolutionOutcome,
) -> StreamEvent {
    event(StreamEventBody::InputResolved(InputResolvedData {
        turn_id: turn.into(),
        step_index: 0,
        sequence: 1,
        resolutions: vec![InputResolution {
            kind,
            outcome,
            request_id: id.into(),
            response: None,
        }],
    }))
}

fn ids(events: &[StreamEvent]) -> Vec<String> {
    project_pending_inputs(events)
        .into_iter()
        .map(|request| request.request_id)
        .collect()
}

#[test]
fn partial_resolution_keeps_older_requests_and_historical_facts() {
    let events = vec![
        request("original", "A", InputRequestKind::Question, "a"),
        request("original", "B", InputRequestKind::Question, "b"),
        session_waiting(),
        resolution(
            "original",
            "A",
            InputRequestKind::Question,
            InputResolutionOutcome::Answered,
        ),
        event(StreamEventBody::TurnCompleted(TurnCompletedData {
            turn_id: "response".into(),
            sequence: 1,
        })),
        session_waiting(),
    ];
    assert_eq!(ids(&events), ["B"]);
    let facts = derive_run_facts(&events, &DeriveRunFactsOptions::default());
    assert!(facts.parked);
    assert_eq!(
        facts
            .input_requests
            .iter()
            .map(|request| request.request_id.as_str())
            .collect::<Vec<_>>(),
        ["A", "B"]
    );
    assert_eq!(facts.tool_call_count, 2);
}

#[test]
fn every_terminal_input_outcome_is_bound_to_original_turn_id_and_request_kind() {
    for outcome in [
        InputResolutionOutcome::Answered,
        InputResolutionOutcome::Approved,
        InputResolutionOutcome::Denied,
        InputResolutionOutcome::Ignored,
        InputResolutionOutcome::Invalid,
    ] {
        let mut events = vec![
            request("owner-A", "same", InputRequestKind::Question, "a"),
            request("owner-B", "same", InputRequestKind::Question, "b"),
            request("owner-A", "sibling", InputRequestKind::Question, "c"),
            resolution("foreign", "same", InputRequestKind::Question, outcome),
            resolution("owner-A", "same", InputRequestKind::ToolApproval, outcome),
        ];
        assert_eq!(ids(&events), ["same", "same", "sibling"]);
        events.push(resolution(
            "owner-A",
            "same",
            InputRequestKind::Question,
            outcome,
        ));
        assert_eq!(ids(&events), ["same", "sibling"]);
        let retained = project_pending_inputs(&events);
        assert_eq!(retained[0].action.call_id, "call-same");
    }
}

#[test]
fn all_native_parked_epilogues_preserve_requests_until_input_resolved() {
    let mut events = vec![
        request("original", "pending", InputRequestKind::Question, "a"),
        event(StreamEventBody::TurnCompleted(TurnCompletedData {
            turn_id: "original".into(),
            sequence: 0,
        })),
        session_waiting(),
        session_completed(),
    ];
    assert_eq!(ids(&events), ["pending"]);
    assert!(derive_run_facts(&events, &Default::default()).parked);
    events.push(resolution(
        "original",
        "pending",
        InputRequestKind::Question,
        InputResolutionOutcome::Answered,
    ));
    assert!(ids(&events).is_empty());
    assert!(!derive_run_facts(&events, &Default::default()).parked);
}

#[test]
fn cancellation_and_failure_retire_only_their_own_pending_turns() {
    let original = vec![
        request("owner-A", "A", InputRequestKind::Question, "a"),
        request("owner-B", "B", InputRequestKind::SessionLimit, "b"),
    ];
    let mut events = original.clone();
    events.push(event(StreamEventBody::TurnCancelled(TurnCancelledData {
        turn_id: "foreign".into(),
        sequence: 0,
    })));
    assert_eq!(ids(&events), ["A", "B"]);
    events.push(event(StreamEventBody::TurnCancelled(TurnCancelledData {
        turn_id: "owner-A".into(),
        sequence: 0,
    })));
    assert_eq!(ids(&events), ["B"]);
    events.push(event(StreamEventBody::TurnFailed(TurnFailedData {
        turn_id: "owner-B".into(),
        sequence: 0,
        code: "fixture".into(),
        message: "terminal failure".into(),
        details: None,
        failure: None,
    })));
    assert!(ids(&events).is_empty());
    let mut cleared = original;
    cleared.push(event(StreamEventBody::ContextCleared(ContextClearedData {
        sequence: 0,
        session_id: "session".into(),
        turn_id: "owner-A".into(),
    })));
    assert!(ids(&cleared).is_empty());
}

#[test]
fn repeated_native_event_ids_do_not_resurrect_resolved_requests() {
    let original = request("owner", "A", InputRequestKind::Question, "same-event");
    let events = vec![
        original.clone(),
        resolution(
            "owner",
            "A",
            InputRequestKind::Question,
            InputResolutionOutcome::Answered,
        ),
        original,
    ];
    assert!(ids(&events).is_empty());
}
