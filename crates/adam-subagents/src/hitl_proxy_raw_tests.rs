//! Real native prompt selection feeds proxy routing; display metadata never selects an answer.
use super::*;
use std::collections::BTreeSet;

use adam_harness::clear_context::remember_proxy_coordinates;
use adam_harness::pending_input_batches::PendingInputBatchEvent;
use adam_harness::prompt_selection::{next_prompt_head, record_proxy_requests};
use adam_harness::proxy_input_requests::upsert_proxy_input_requests;
use adam_harness::types::HarnessSession;
use adam_protocol::{InputRequest, InputRequestKind};
use serde_json::json;

fn request(id: &str, kind: InputRequestKind, freeform: bool) -> InputRequest {
    serde_json::from_value(json!({
        "requestId": id, "kind": kind, "prompt": "Continue?", "allowFreeform": freeform,
        "action": {"kind":"tool-call", "callId": format!("call-{id}"), "toolName":"ask", "input":{}},
        "options": [{"id":"yes", "label":"Yes"}, {"id":"stop", "label":"Stop"}]
    }))
    .unwrap()
}

fn append_proxy(mut session: HarnessSession, request: &InputRequest) -> HarnessSession {
    let id = &request.request_id;
    let route = serde_json::from_value(json!({
        "kind":request.kind, "childContinuationToken":format!("child-{id}"),
        "requestOwner":{"callId":format!("call-{id}"), "childSessionId":format!("session-{id}"), "turnId":"child-turn"},
    })).unwrap();
    session = upsert_proxy_input_requests(&session, &[(id.clone(), route)], &format!("child-{id}"));
    let event = PendingInputBatchEvent {
        sequence: 1,
        step_index: 0,
        turn_id: "child-turn".into(),
    };
    session.state = remember_proxy_coordinates(
        session.state.as_ref(),
        std::slice::from_ref(id),
        event.clone(),
    )
    .unwrap();
    record_proxy_requests(&session, std::slice::from_ref(request), event).unwrap()
}

fn native(requests: &[InputRequest]) -> HarnessSession {
    let mut session = HarnessSession {
        session_id: "parent-session".into(),
        ..Default::default()
    };
    for request in requests {
        session = append_proxy(session, request);
    }
    // The head has to survive a real checkpoint/reopen, not an in-memory public view.
    serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap()
}

fn route(
    session: &HarnessSession,
    payload: &DeliverPayload,
    taken: &BTreeSet<String>,
) -> RoutedDeliverPayload {
    let head = next_prompt_head(session, taken).unwrap();
    route_deliver_payload(payload, session.state.as_ref(), None, head.as_ref())
}

#[test]
fn raw_proxy_answers_use_the_selected_native_question_approval_and_limit() {
    for (kind, text, option) in [
        (InputRequestKind::Question, "Yes", "yes"),
        (InputRequestKind::ToolApproval, "Yes", "yes"),
        (InputRequestKind::SessionLimit, "Stop", "stop"),
    ] {
        let session = native(&[request("first", kind, false)]);
        let payload: DeliverPayload = serde_json::from_value(json!({
            "message":"speaker: decorated answer", "__eveInputText":text,
        }))
        .unwrap();
        let routed = route(&session, &payload, &BTreeSet::new());
        assert!(
            routed.for_self.is_none(),
            "raw carrier must not leave a phantom parent payload"
        );
        assert_eq!(routed.for_children.len(), 1);
        let child = &routed.for_children[0];
        assert_eq!(child.answered_request_ids, ["first"]);
        assert_eq!(
            child.payload,
            [InputResponse {
                request_id: "first".into(),
                option_id: Some(option.into()),
                text: None
            }]
        );
        assert!(child.dismissed_request_ids.is_empty());
        assert_eq!(
            routed.parent_action,
            (kind == InputRequestKind::SessionLimit).then_some(RoutedParentAction::CancelTurn)
        );
        assert_eq!(
            child.retire_request_ids.is_empty(),
            kind == InputRequestKind::ToolApproval
        );
    }
}

#[test]
fn empty_or_malformed_raw_multipart_and_structured_responses_never_promote_display_text() {
    let session = native(&[request("first", InputRequestKind::Question, false)]);
    for value in [
        json!({"message":"Yes", "__eveInputText":""}),
        json!({"message":"Yes", "__eveInputText":{"answer":"Yes"}}),
        json!({"message":"Yes", "__eveInputText":null}),
        json!({"message":[{"type":"text", "text":"Yes"}], "__eveInputText":"Yes"}),
        json!({"message":"Yes", "__eveInputText":"Yes", "inputResponses":[{"requestId":"other", "text":"explicit"}]}),
    ] {
        let payload = serde_json::from_value(value).unwrap();
        let routed = route(&session, &payload, &BTreeSet::new());
        assert!(routed.for_children.is_empty());
        assert_eq!(routed.for_self, Some(payload));
    }
}

#[test]
fn typed_proxy_matching_never_skips_or_dismisses_the_first_request() {
    let session = native(&[
        request("first", InputRequestKind::Question, false),
        request("second", InputRequestKind::Question, true),
    ]);
    let payload: DeliverPayload =
        serde_json::from_value(json!({"message":"different steering text"})).unwrap();
    let routed = route(&session, &payload, &BTreeSet::new());
    assert!(routed.for_children.is_empty());
    assert_eq!(routed.for_self, Some(payload.clone()));

    let routed = route(&session, &payload, &BTreeSet::from(["first".into()]));
    assert_eq!(routed.for_children.len(), 1);
    assert_eq!(routed.for_children[0].answered_request_ids, ["second"]);
    assert_eq!(
        routed.for_children[0].payload[0].text.as_deref(),
        Some("different steering text")
    );
}

#[test]
fn route_veto_does_not_skip_the_global_head() {
    let session = native(&[
        request("first", InputRequestKind::Question, true),
        request("second", InputRequestKind::Question, true),
    ]);
    let head = next_prompt_head(&session, &BTreeSet::new()).unwrap();
    let payload = DeliverPayload {
        message: Some(UserContent::Text("reply".into())),
        ..Default::default()
    };
    let veto = |id: &str, _: &ProxyInputRequest| id != "first";
    let routed =
        route_deliver_payload(&payload, session.state.as_ref(), Some(&veto), head.as_ref());
    assert!(routed.for_children.is_empty());
    assert_eq!(routed.for_self, Some(payload));
}

#[test]
fn a_local_head_keeps_raw_proxy_text_for_the_parent_after_reopen() {
    use adam_harness::pending_input_batches::PENDING_INPUT_BATCHES_KEY;
    use adam_harness::prompt_selection::record_local_requests;
    let local = request("local-first", InputRequestKind::Question, true);
    let session = HarnessSession {
        session_id: "parent-session".into(),
        ..Default::default()
    }
    .with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        json!([{
            "event":{"sequence":1,"stepIndex":0,"turnId":"parent-turn"},
            "requests":[local],"responseMessages":[],
        }]),
    );
    let session = record_local_requests(&session).unwrap();
    let session = append_proxy(
        session,
        &request("proxy-second", InputRequestKind::Question, true),
    );
    let session: HarnessSession =
        serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
    let head = next_prompt_head(&session, &BTreeSet::new())
        .unwrap()
        .unwrap();
    assert!(!head.is_proxy());
    let payload: DeliverPayload =
        serde_json::from_value(json!({"message":"decorated", "__eveInputText":"raw answer"}))
            .unwrap();
    let routed = route(&session, &payload, &BTreeSet::new());
    assert!(routed.for_children.is_empty());
    assert_eq!(routed.for_self, Some(payload));
}
