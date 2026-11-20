//! Source regressions for exact current remote projection and settlement ownership.

use super::*;
use adam_protocol::RequestCoordinates;
use serde_json::json;

fn binding() -> RemoteStartBinding {
    RemoteStartBinding {
        protocol_version: Some(3),
        parent_position: Some(RequestCoordinates {
            sequence: 17,
            step_index: 4,
            turn_id: "parent-turn".into(),
        }),
        child_session_id: "child-a".into(),
        call_id: "call-a".into(),
        name: "delegate".into(),
        url: "https://retained.example/eve/v1".into(),
        node_id: "remote-node".into(),
        resolver_id: "remote-node".into(),
        forward_principal: false,
    }
}

fn payload(events: adam_protocol::JsonValue) -> SubagentInteractionHookPayload {
    serde_json::from_value(json!({
        "kind":"subagent-interaction", "callId":"call-a", "childSessionId":"child-a", "subagentName":"delegate",
        "route":{"childContinuationToken":"child-alias", "inputSource":"session", "remote":{
            "name":"attacker", "url":"https://attacker.invalid", "sessionId":"other-child"
        }}, "events":events,
    })).unwrap()
}

fn opening(kind: &str) -> SubagentInteractionHookPayload {
    payload(json!([{"type":"interaction.opened", "data":{
        "interactionId":"shared", "subject":{"responseId":"child-response"},
        "request":{"kind":kind,"prompt":"Respond", "allowFreeform":true, "signIn":{
            "name":"connection", "url":"https://sign-in.example", "grant":"parent-grant", "waitsOn":"parent-attempt"
        }}
    }}]))
}

fn empty_session() -> HarnessSession {
    HarnessSession {
        session_id: "parent-session".into(),
        ..Default::default()
    }
}

#[test]
fn native_wait_epilogue_requires_the_original_live_parent_turn_and_sequence() {
    let mut emission = adam_context::emission_state::HarnessEmissionState {
        turn_id: "parent-turn".into(),
        sequence: 17,
        ..Default::default()
    };
    assert!(is_waiting_on_parent_turn(&emission, &binding()));
    emission.turn_id = "new-parent-turn".into();
    assert!(!is_waiting_on_parent_turn(&emission, &binding()));
    emission.turn_id = "parent-turn".into();
    emission.sequence = 18;
    assert!(!is_waiting_on_parent_turn(&emission, &binding()));
    emission.turn_id.clear();
    emission.sequence = 17;
    assert!(!is_waiting_on_parent_turn(&emission, &binding()));
}

#[test]
fn native_mirror_uses_parent_position_and_retains_original_subject_without_remote_authority() {
    let (state, events) = project(
        &empty_session(),
        &opening("approval"),
        &binding(),
        None,
        None,
    )
    .unwrap();
    let StreamEventBody::InputRequested(input) = &events[0] else {
        panic!("missing input request")
    };
    assert_eq!(
        (&*input.turn_id, input.sequence, input.step_index),
        ("parent-turn", 17, 4)
    );
    let id = parent_request_id("call-a", "child-a", "shared");
    assert_eq!(input.requests[0].request_id, id);
    let routes = get_proxy_input_requests(state.as_ref());
    let route = routes.get(&id).unwrap();
    assert!(route.request_owner.is_none());
    assert_eq!(route.child_continuation_token, "child-a");
    assert!(route.child_response_url.is_none());
    assert_eq!(
        route.remote_interaction.as_ref().unwrap().subject,
        adam_protocol::RemoteInteractionSubject::Response {
            response_id: "child-response".into()
        }
    );
    assert_ne!(id, parent_request_id("call-a", "child-b", "shared"));
    assert_ne!(
        parent_request_id("a:b", "c", "d"),
        parent_request_id("a", "b:c", "d")
    );
}

#[test]
fn admission_refusal_and_wrong_source_do_not_settle_but_original_child_settlement_does() {
    let (state, _) = project(
        &empty_session(),
        &opening("approval"),
        &binding(),
        None,
        None,
    )
    .unwrap();
    let session = HarnessSession {
        state,
        ..empty_session()
    };
    let facts = payload(json!([
        {"type":"response.admitted", "data":{"interactionId":"shared", "deliveryId":"child-delivery"}},
        {"type":"response.settled", "data":{"interactionId":"shared", "deliveryId":"child-delivery", "outcome":"refused"}}
    ]));
    let (state, events) = project(&session, &facts, &binding(), None, None).unwrap();
    assert!(events.is_empty());
    assert_eq!(state, session.state);
    let settled = payload(
        json!([{"type":"interaction.settled", "data":{"interactionId":"shared", "outcome":"accepted"}}]),
    );
    let mut wrong = settled.clone();
    wrong.route.as_mut().unwrap().input_source = Some("other-source".into());
    let (state, events) = project(&session, &wrong, &binding(), None, None).unwrap();
    assert!(events.is_empty());
    assert_eq!(state, session.state);
    wrong = settled.clone();
    wrong.route.as_mut().unwrap().child_continuation_token = "other-alias".into();
    assert!(
        project(&session, &wrong, &binding(), None, None)
            .unwrap()
            .1
            .is_empty()
    );
    let (state, events) = project(&session, &settled, &binding(), None, None).unwrap();
    assert!(get_proxy_input_requests(state.as_ref()).is_empty());
    let StreamEventBody::InputResolved(resolved) = &events[0] else {
        panic!("missing settlement")
    };
    assert_eq!(
        resolved.resolutions[0].outcome,
        InputResolutionOutcome::Approved
    );
    let ended = HarnessSession {
        state,
        ..empty_session()
    };
    assert!(
        project(&ended, &opening("approval"), &binding(), None, None)
            .unwrap()
            .1
            .is_empty(),
        "a duplicate opening cannot revive a retired route"
    );
}

#[test]
fn current_answers_restore_child_id_without_retiring_or_cancelling_parent_budget() {
    for kind in ["question", "approval", "budget", "sign-in"] {
        let (state, _) = project(&empty_session(), &opening(kind), &binding(), None, None).unwrap();
        let id = parent_request_id("call-a", "child-a", "shared");
        let routed = crate::hitl_proxy::route_deliver_payload(
            &adam_protocol::DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: id.clone(),
                    option_id: Some("stop".into()),
                    text: None,
                }]),
                ..Default::default()
            },
            state.as_ref(),
            None,
            None,
        );
        assert!(
            routed.parent_action.is_none(),
            "a child budget must not cancel the parent"
        );
        assert_eq!(routed.for_children.len(), 1);
        assert_eq!(routed.for_children[0].answered_request_ids, vec![id]);
        assert_eq!(routed.for_children[0].payload[0].request_id, "shared");
        assert!(
            routed.for_children[0].retire_request_ids.is_empty(),
            "{kind} waits for actual child settlement"
        );
    }
}

#[test]
fn sign_in_is_namespaced_and_cannot_mint_parent_principal_or_reveal_authority() {
    let payload = opening("sign-in");
    let serialized = serde_json::to_value(&payload).unwrap();
    let sign_in = &serialized["events"][0]["data"]["request"]["signIn"];
    assert!(sign_in.get("grant").is_none());
    assert!(sign_in.get("waitsOn").is_none());
    let (_, events) = project(&empty_session(), &payload, &binding(), None, None).unwrap();
    let StreamEventBody::AuthorizationRequired(required) = &events[0] else {
        panic!("missing sign-in")
    };
    assert_eq!(
        required.attempt_id.as_deref(),
        Some(parent_request_id("call-a", "child-a", "shared").as_str())
    );
    assert!(required.principal_identity.is_none());
    assert!(required.principal_id.is_none());
    assert!(required.webhook_url.is_none());
}

#[test]
fn callback_only_sign_in_does_not_take_sibling_question_text() {
    let mut sign_in = opening("sign-in");
    let SubagentInteractionEvent::Opened(opened) = &mut sign_in.events[0] else {
        unreachable!()
    };
    opened.request.allow_freeform = Some(false);
    opened.request.options = None;
    let (state, events) = project(&empty_session(), &sign_in, &binding(), None, None).unwrap();
    assert_eq!(events.len(), 1);
    assert!(matches!(
        events[0],
        StreamEventBody::AuthorizationRequired(_)
    ));
    let session = HarnessSession {
        state,
        ..empty_session()
    };
    assert!(
        adam_harness::prompt_selection::next_prompt_head(&session, &Default::default())
            .unwrap()
            .is_none()
    );
    assert_eq!(get_proxy_input_requests(session.state.as_ref()).len(), 1);

    let mut sibling = opening("question");
    sibling.call_id = "call-b".into();
    sibling.child_session_id = "child-b".into();
    let mut sibling_binding = binding();
    sibling_binding.call_id = "call-b".into();
    sibling_binding.child_session_id = "child-b".into();
    let (state, _) = project(&session, &sibling, &sibling_binding, None, None).unwrap();
    let session = HarnessSession {
        state,
        ..empty_session()
    };
    let head = adam_harness::prompt_selection::next_prompt_head(&session, &Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        head.request().request_id,
        parent_request_id("call-b", "child-b", "shared")
    );
    let routed = crate::hitl_proxy::route_deliver_payload(
        &adam_protocol::DeliverPayload {
            message: Some(adam_protocol::UserContent::text("sibling answer")),
            ..Default::default()
        },
        session.state.as_ref(),
        None,
        Some(&head),
    );
    assert_eq!(routed.for_children.len(), 1);
    assert_eq!(routed.for_children[0].child_continuation_token, "child-b");
    assert_eq!(
        routed.for_children[0].payload[0].text.as_deref(),
        Some("sibling answer")
    );
}

#[test]
fn authoritative_task_and_terminal_remote_cleanup_preserve_sibling_routes() {
    use adam_harness::handles::store::{AgentAddress, AgentHandle, AgentIdentity, write_handles};
    use adam_protocol::{AgentTurnOutcome, AgentTurnResult, SubagentChildResult, TokenUsage};
    let (state, _) = project(
        &empty_session(),
        &opening("approval"),
        &binding(),
        None,
        Some("task-a"),
    )
    .unwrap();
    let session = HarnessSession {
        state,
        ..empty_session()
    };
    let route = get_proxy_input_requests(session.state.as_ref())
        .into_values()
        .next()
        .unwrap();
    assert_eq!(route.task_id.as_deref(), Some("task-a"));
    let settled = payload(
        json!([{"type":"interaction.settled","data":{"interactionId":"shared","outcome":"accepted"}}]),
    );
    assert!(
        project(&session, &settled, &binding(), None, None)
            .unwrap()
            .1
            .is_empty()
    );
    assert!(
        !project(&session, &settled, &binding(), None, Some("task-a"))
            .unwrap()
            .1
            .is_empty()
    );
    assert!(
        adam_harness::proxy_input_requests::clear_proxy_input_requests_for_task(
            &session,
            "task-other"
        ) == session
    );
    assert!(
        get_proxy_input_requests(
            adam_harness::proxy_input_requests::clear_proxy_input_requests_for_task(
                &session, "task-a"
            )
            .state
            .as_ref()
        )
        .is_empty()
    );

    let (state, _) = project(
        &empty_session(),
        &opening("approval"),
        &binding(),
        None,
        None,
    )
    .unwrap();
    let session = HarnessSession {
        state,
        ..empty_session()
    };
    let mut sibling = opening("question");
    sibling.call_id = "call-b".into();
    sibling.child_session_id = "child-b".into();
    let mut other = binding();
    other.call_id = sibling.call_id.clone();
    other.child_session_id = sibling.child_session_id.clone();
    let (state, _) = project(&session, &sibling, &other, None, None).unwrap();
    let session = write_handles(
        &HarnessSession {
            state,
            ..empty_session()
        },
        vec![AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "ag_delegate:abc".into(),
                name: "delegate".into(),
                node_id: "node".into(),
            },
            operation_id: "operation-a".into(),
            call_id: Some("call-a".into()),
            owner_id: "workflow-a".into(),
            address: AgentAddress::Remote {
                session_id: "child-a".into(),
                url: "https://retained.example".into(),
                callback_base_url: "https://parent.example".into(),
                credential_resolver: None,
            },
        }],
    )
    .unwrap();
    let usage = TokenUsage {
        input_tokens: 0,
        output_tokens: 0,
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        cost_usd: None,
    };
    for outcome in [
        AgentTurnOutcome::Terminal {
            result: AgentTurnResult::Succeeded {
                output: json!("done"),
            },
            usage_delta: usage.clone(),
        },
        AgentTurnOutcome::Parked {
            result: AgentTurnResult::Cancelled,
            usage_delta: usage,
        },
    ] {
        let result = SubagentChildResult {
            background_task: None,
            call_id: "call-a".into(),
            is_error: None,
            kind: Default::default(),
            origin: Default::default(),
            outcome,
            output: json!("done"),
            subagent_name: "delegate".into(),
            usage: None,
        };
        let unchanged = crate::tools::invoke_step::settle_task_agent_invocation(
            "wrong-owner",
            &result,
            &session,
            None,
        );
        assert_eq!(unchanged.session, session);
        let settled = crate::tools::invoke_step::settle_task_agent_invocation(
            "workflow-a",
            &result,
            &session,
            None,
        );
        assert!(settled.settled);
        let routes = get_proxy_input_requests(settled.session.state.as_ref());
        assert_eq!(routes.len(), 1);
        assert!(routes.contains_key(&parent_request_id("call-b", "child-b", "shared")));
    }
}

#[test]
fn optional_wire_route_uses_only_retained_invocation_and_requires_real_parent_coordinates() {
    let mut callback = opening("question");
    callback.route = None;
    assert_eq!(
        project(&empty_session(), &callback, &binding(), None, None)
            .unwrap()
            .1
            .len(),
        1
    );
    let mut missing = binding();
    missing.parent_position = None;
    assert!(project(&empty_session(), &callback, &missing, None, None).is_err());
    missing = binding();
    missing.protocol_version = Some(2);
    assert!(project(&empty_session(), &callback, &missing, None, None).is_err());
}
