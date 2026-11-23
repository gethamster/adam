//! A sign-in card belongs to its exact attempt and native publication origin.
use super::*;
use serde_json::{Value, json};
fn required(id: &str, turn: &str, sequence: u64) -> EveAgentReducerEvent {
    EveAgentReducerEvent::Server(serde_json::from_value(json!({"type":"authorization.required","data":{"name":"service","description":id,"attemptId":id,"authorization":{"url":format!("https://fixture.invalid/{id}")},"sequence":sequence,"stepIndex":0,"turnId":turn}})).unwrap())
}
fn completed(id: Option<&str>, turn: &str, sequence: u64) -> EveAgentReducerEvent {
    let mut data = json!({"name":"service","outcome":"authorized","sequence":sequence,"stepIndex":0,"turnId":turn});
    if let Some(id) = id {
        data["attemptId"] = Value::String(id.into());
    }
    EveAgentReducerEvent::Server(
        serde_json::from_value(json!({"type":"authorization.completed","data":data})).unwrap(),
    )
}
fn project(events: Vec<EveAgentReducerEvent>) -> EveMessageData {
    let reducer = default_message_reducer();
    events
        .iter()
        .fold(reducer.initial(), |data, event| reducer.reduce(data, event))
}
fn cards_for_test(data: &EveMessageData) -> Vec<&EveAuthorizationPart> {
    data.messages
        .iter()
        .flat_map(|m| &m.parts)
        .filter_map(|p| match p {
            EveMessagePart::Authorization(a) => Some(a),
            _ => None,
        })
        .collect()
}
#[test]
fn authorization_attempt_cards_preserve_same_provider_same_step_siblings() {
    let data = project(vec![
        required("first", "owner", 0),
        required("second", "owner", 0),
    ]);
    let cards = cards_for_test(&data);
    assert_eq!(
        cards.len(),
        2,
        "independent sign-in prompts must not overwrite one another"
    );
    assert!(
        cards
            .iter()
            .all(|c| matches!(c.state, AuthorizationPartState::Required))
    );
    assert!(cards.iter().any(|c| c.description == "first"));
    assert!(cards.iter().any(|c| c.description == "second"));
    assert_eq!(cards[0].attempt_id.as_deref(), Some("first"));
    assert_eq!(cards[1].attempt_id.as_deref(), Some("second"));
    assert!(cards.iter().all(|c| c.sequence == 0));
    let settled = project(vec![
        required("first", "owner", 0),
        required("second", "owner", 0),
        completed(Some("first"), "owner", 0),
    ]);
    let parts = cards_for_test(&settled);
    assert_eq!(parts.len(), 2);
    assert!(matches!(
        parts
            .iter()
            .find(|c| c.attempt_id.as_deref() == Some("first"))
            .unwrap()
            .state,
        AuthorizationPartState::Completed { .. }
    ));
    assert!(matches!(
        parts
            .iter()
            .find(|c| c.attempt_id.as_deref() == Some("second"))
            .unwrap()
            .state,
        AuthorizationPartState::Required
    ));
}
#[test]
fn authorization_attempt_completion_updates_its_original_card_instead_of_the_latest_provider() {
    let data = project(vec![
        required("first", "first-turn", 0),
        required("second", "second-turn", 1),
        completed(Some("first"), "first-turn", 0),
    ]);
    let cards = cards_for_test(&data);
    let first = cards.iter().find(|c| c.description == "first").unwrap();
    let second = cards.iter().find(|c| c.description == "second").unwrap();
    assert!(matches!(
        first.state,
        AuthorizationPartState::Completed { .. }
    ));
    assert!(matches!(second.state, AuthorizationPartState::Required));
    assert_eq!(
        second.authorization.as_ref().unwrap().url.as_deref(),
        Some("https://fixture.invalid/second")
    );
}
#[test]
fn authorization_attempt_card_refuses_unidentified_and_foreign_origin_completions() {
    for event in [
        completed(None, "owner", 0),
        completed(Some("current"), "foreign", 0),
        completed(Some("current"), "owner", 1),
    ] {
        let data = project(vec![required("current", "owner", 0), event]);
        let cards = cards_for_test(&data);
        let current = cards.iter().find(|c| c.description == "current").unwrap();
        assert!(
            matches!(current.state, AuthorizationPartState::Required),
            "unbound/stale completion cannot close the current card"
        );
    }
}
