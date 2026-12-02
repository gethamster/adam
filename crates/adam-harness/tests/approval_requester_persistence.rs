//! Eve #3928: the caller who parked an approval is distinct from later callers/responders.
//!
//! These regressions use the existing durable batch API so their first RED is behavioral,
//! rather than a compilation failure referring to the not-yet-added policy field.

use adam_context::container::{ContextContainer, share, with_context};
use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_harness::pending_input_batches::{
    LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY, PendingInputBatchEvent,
    append_pending_input_batch, get_pending_input_batches, remove_pending_input_batches,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{InputRequest, JsonValue, SessionAuth, SessionAuthContext, SessionTurn};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"tenant": "requester-fixture", "roles": ["member", id]},
        "authenticator": "verified-fixture",
        "issuer": "https://issuer.test",
        "principalId": id,
        "principalType": "user",
        "subject": format!("subject-{id}")
    }))
    .unwrap()
}

fn anonymous() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {}, "authenticator": "none",
        "principalId": "anonymous", "principalType": "anonymous"
    }))
    .unwrap()
}

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({
        "action": {"callId": format!("call-{id}"), "input": {"request": id},
                   "kind": "tool-call", "toolName": "publish"},
        "allowFreeform": false, "display": "confirmation", "kind": "tool-approval",
        "options": [{"id": "approve", "label": "Approve"},
                    {"id": "cancel", "label": "Cancel"}],
        "prompt": "Approve publication", "requestId": id
    }))
    .unwrap()
}

fn session() -> HarnessSession {
    HarnessSession {
        session_id: "approval-requester-persistence".into(),
        ..Default::default()
    }
}

fn park(
    session: &HarnessSession,
    id: &str,
    auth_seed: Option<Option<SessionAuthContext>>,
    session_auth: Option<SessionAuth>,
) -> HarnessSession {
    let mut context = ContextContainer::default();
    if let Some(auth) = auth_seed {
        context.set(&AUTH_KEY, auth);
    }
    if let Some(auth) = session_auth {
        context.set_virtual_context(
            &SESSION_KEY,
            Session {
                auth,
                parent: None,
                session_id: session.session_id.clone(),
                turn: SessionTurn {
                    id: format!("turn-{id}"),
                    sequence: 1,
                },
            },
        );
    }
    with_context(&share(context), || {
        append_pending_input_batch(
            session,
            Some(PendingInputBatchEvent {
                sequence: 1,
                step_index: 0,
                turn_id: format!("turn-{id}"),
            }),
            Some(format!("activity-{id}")),
            vec![request(id)],
            Some(vec![id.into()]),
            Vec::new(),
        )
    })
}

fn cold(session: &HarnessSession) -> HarnessSession {
    serde_json::from_slice(&serde_json::to_vec(session).unwrap()).unwrap()
}

fn requester(session: &HarnessSession, id: &str) -> JsonValue {
    let batch = session
        .state_value(PENDING_INPUT_BATCHES_KEY)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|batch| {
            batch["requests"]
                .as_array()
                .unwrap()
                .iter()
                .any(|request| request["requestId"] == id)
        })
        .unwrap();
    batch.get("requester").cloned().unwrap_or(JsonValue::Null)
}

#[test]
fn captures_original_requester_across_cold_recovery_and_a_later_caller() {
    let alice = actor("alice");
    let bob = actor("bob");
    let parked = park(&session(), "alice-request", Some(Some(alice.clone())), None);
    let resumed = park(
        &cold(&parked),
        "bob-request",
        Some(Some(bob.clone())),
        Some(SessionAuth {
            current: Some(actor("ambient-current")),
            initiator: Some(actor("session-owner")),
        }),
    );
    let recovered = cold(&resumed);

    assert_eq!(requester(&recovered, "alice-request"), json!(alice));
    assert_eq!(requester(&recovered, "bob-request"), json!(bob));
    let batches = get_pending_input_batches(recovered.state.as_ref());
    assert_eq!(batches.len(), 2);
    assert_eq!(
        batches[0].event.as_ref().unwrap().turn_id,
        "turn-alice-request"
    );
    assert_eq!(batches[1].requests[0].action.call_id, "call-bob-request");
}

#[test]
fn active_auth_takes_precedence_over_current_session_auth_and_initiator() {
    let active = actor("active-caller");
    let parked = park(
        &session(),
        "request",
        Some(Some(active.clone())),
        Some(SessionAuth {
            current: Some(actor("session-current")),
            initiator: Some(actor("session-owner")),
        }),
    );

    assert_eq!(requester(&cold(&parked), "request"), json!(active));
}

#[test]
fn absent_auth_seed_falls_back_to_current_session_auth_but_explicit_null_does_not() {
    let current = actor("current-caller");
    let auth = || {
        Some(SessionAuth {
            current: Some(current.clone()),
            initiator: Some(actor("session-owner")),
        })
    };
    let parked = park(&session(), "request", None, auth());
    assert_eq!(requester(&cold(&parked), "request"), json!(current));
    // An explicitly unauthenticated message is never attributed to the session's caller.
    let parked = park(&session(), "request", Some(None), auth());
    assert_eq!(requester(&cold(&parked), "request"), JsonValue::Null);
}

#[test]
fn rewriting_batches_preserves_a_previously_persisted_requester() {
    let alice = actor("alice");
    let persisted = session().with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        json!([{"requester": alice, "requests": [request("alice-request")],
                "responseMessages": []}]),
    );
    let resumed = park(
        &cold(&persisted),
        "bob-request",
        Some(Some(actor("bob"))),
        None,
    );

    assert_eq!(requester(&cold(&resumed), "alice-request"), json!(alice));
}

#[test]
fn anonymous_and_unauthenticated_callers_never_adopt_the_session_initiator() {
    for (seed, current) in [
        (Some(Some(anonymous())), Some(actor("stale-current"))),
        (None, Some(anonymous())),
        (Some(None), None),
        (None, None),
    ] {
        let parked = park(
            &session(),
            "request",
            seed,
            Some(SessionAuth {
                current,
                initiator: Some(actor("session-owner")),
            }),
        );
        assert_eq!(requester(&cold(&parked), "request"), JsonValue::Null);
    }
}

#[test]
fn legacy_singleton_and_collection_batches_do_not_adopt_a_later_caller() {
    for key in [LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY] {
        let batch = json!({"requests": [request("legacy")], "responseMessages": []});
        let value = if key == LEGACY_PENDING_INPUT_BATCH_KEY {
            batch
        } else {
            json!([batch])
        };
        let legacy = session().with_state_entry(key, value);
        let appended = park(&cold(&legacy), "new", Some(Some(actor("bob"))), None);

        assert_eq!(requester(&appended, "legacy"), JsonValue::Null);
        assert_eq!(requester(&appended, "new"), json!(actor("bob")));
        assert!(
            appended
                .state_value(LEGACY_PENDING_INPUT_BATCH_KEY)
                .is_none()
        );
    }
}

#[test]
fn removing_a_sibling_preserves_the_remaining_batch_requester() {
    let alice = actor("alice");
    let persisted = session().with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        json!([
            {"requester": alice, "requests": [request("keep")], "responseMessages": []},
            {"requester": actor("bob"), "requests": [request("remove")], "responseMessages": []}
        ]),
    );
    let batches = get_pending_input_batches(persisted.state.as_ref());
    let remaining = remove_pending_input_batches(&persisted, &batches[1..]);

    assert_eq!(requester(&cold(&remaining), "keep"), json!(alice));
    assert_eq!(get_pending_input_batches(remaining.state.as_ref()).len(), 1);
}

#[test]
fn no_ambient_context_parks_an_unattributed_request() {
    let parked = append_pending_input_batch(
        &session(),
        None,
        None,
        vec![request("request")],
        None,
        Vec::new(),
    );

    assert_eq!(requester(&cold(&parked), "request"), JsonValue::Null);
}
