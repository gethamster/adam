//! Shared portable authority regressions for Eve #3954/#4827/#4947/#4825.
//! These exercise current public APIs and durable state, without implementing the policy rules.

use std::sync::{Arc, Mutex};

use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::approval::{Approval, ApprovalResponseDecision, ApprovalResponseKind};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, ApprovalDeliveryResult, coordinate_approval_delivery,
};
use adam_harness::pending_input_batches::{
    PENDING_INPUT_BATCHES_KEY, append_pending_input_batch, get_pending_input_batches,
};
use adam_harness::{HarnessSession, HarnessToolDefinition, HarnessToolMap, StepInput};
use adam_protocol::{
    AttributedInputResponse, InputRequest, InputResponse, SessionAuth, SessionAuthContext,
    SessionTurn,
};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {"tenant": "group-a"}, "authenticator": "verified-fixture",
        "issuer": "https://issuer.test", "principalType": "user", "principalId": id
    }))
    .unwrap()
}

fn context(caller: Option<SessionAuthContext>) -> adam_context::SharedContext {
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, caller.clone());
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: caller,
                initiator: Some(actor("session-owner")),
            },
            parent: None,
            session_id: "group-a-authority".into(),
            turn: SessionTurn {
                id: "later-turn".into(),
                sequence: 2,
            },
        },
    );
    adam_context::share(context)
}

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({
        "action": {"callId": format!("call-{id}"), "input": {},
                   "kind": "tool-call", "toolName": "publish"},
        "allowFreeform": false, "display": "confirmation", "kind": "tool-approval",
        "options": [{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
        "prompt": "Publish the change?", "requestId": id
    }))
    .unwrap()
}

fn pending(caller: Option<SessionAuthContext>, ids: &[&str], policy: bool) -> HarnessSession {
    let requests = ids.iter().map(|id| request(id)).collect();
    adam_context::with_context(&context(caller), || {
        append_pending_input_batch(
            &HarnessSession {
                session_id: "group-a-authority".into(),
                ..Default::default()
            },
            None,
            None,
            requests,
            policy.then(|| ids.iter().map(|id| (*id).into()).collect()),
            Vec::new(),
        )
    })
}

fn cold(session: &HarnessSession) -> HarnessSession {
    serde_json::from_slice(&serde_json::to_vec(session).unwrap()).unwrap()
}

fn answer(id: &str, option: Option<&str>, auth: Option<SessionAuthContext>) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth,
            response: InputResponse {
                request_id: id.into(),
                option_id: option.map(Into::into),
                text: None,
            },
        }]),
        ..Default::default()
    }
}

async fn deliver(
    session: &HarnessSession,
    input: Option<&StepInput>,
    tools: &HarnessToolMap,
) -> ApprovalDeliveryResult {
    adam_context::scoped(
        context(Some(actor("alice"))),
        coordinate_approval_delivery(100, session, input, tools),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn acp_deny_persists_cancel_before_the_real_response_policy_runs() {
    let observations = Arc::new(Mutex::new(Vec::new()));
    let saved = Arc::clone(&observations);
    let mut tool = HarnessToolDefinition::new("publish", "Publish change", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            saved.lock().unwrap().push((
                ctx.request.principal,
                ctx.responder,
                ctx.response.decision,
            ));
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let initial = pending(Some(actor("alice")), &["gate"], true);
    let input = answer("gate", Some("deny"), Some(actor("bob")));
    let ingested = deliver(&initial, Some(&input), &tools).await;
    let audit = get_approval_audit_state(ingested.session.state.as_ref());
    assert_eq!(
        audit.active_candidates.len(),
        1,
        "Deny must become a durable candidate"
    );
    assert_eq!(
        audit.active_candidates[0].decision,
        ApprovalResponseKind::Cancel
    );
    assert_eq!(ingested.kind, ApprovalDeliveryKind::ContinueCoordination);
    assert!(audit.settlements.is_empty());
    assert!(
        observations.lock().unwrap().is_empty(),
        "persist before calling policy"
    );
    let settled = deliver(&cold(&ingested.session), None, &tools).await;
    assert_eq!(
        *observations.lock().unwrap(),
        vec![(
            Some(actor("alice")),
            actor("bob"),
            ApprovalResponseKind::Cancel
        )]
    );
    assert_eq!(
        settled.step_input.unwrap().input_responses.unwrap()[0]
            .option_id
            .as_deref(),
        Some("cancel")
    );
    assert_eq!(
        get_approval_audit_state(settled.session.state.as_ref())
            .settlements
            .len(),
        1
    );
}

#[tokio::test]
async fn direct_responses_require_the_complete_original_identity_domain_after_recovery() {
    for field in ["principalId", "issuer", "authenticator", "principalType"] {
        for option in ["approve", "cancel"] {
            let initial = cold(&pending(Some(actor("alice")), &["gate"], false));
            let mut wrong = serde_json::to_value(actor("alice")).unwrap();
            wrong[field] = json!("different-domain");
            let input = answer(
                "gate",
                Some(option),
                Some(serde_json::from_value(wrong).unwrap()),
            );
            let refused = deliver(&initial, Some(&input), &HarnessToolMap::new()).await;
            assert!(
                get_approval_audit_state(refused.session.state.as_ref())
                    .settlements
                    .is_empty(),
                "{field}/{option}"
            );
            assert_eq!(
                refused.feedback,
                ["Only the person who requested this action can respond to this approval."],
                "{field}/{option}"
            );
            assert!(
                refused
                    .step_input
                    .unwrap()
                    .input_responses
                    .unwrap_or_default()
                    .is_empty()
            );
            assert_eq!(
                get_pending_input_batches(refused.session.state.as_ref()).len(),
                1
            );
        }
    }
}

#[tokio::test]
async fn explicit_null_answer_never_borrows_ambient_auth_and_requester_cancel_stays_decisive() {
    let initial = cold(&pending(Some(actor("alice")), &["gate"], false));
    let input = answer("gate", Some("approve"), None);
    let refused = deliver(&initial, Some(&input), &HarnessToolMap::new()).await;
    assert_eq!(
        refused.feedback,
        ["Authentication is required to respond to this approval."]
    );
    assert!(
        get_approval_audit_state(refused.session.state.as_ref())
            .settlements
            .is_empty()
    );
    assert!(
        refused
            .step_input
            .unwrap()
            .input_responses
            .unwrap_or_default()
            .is_empty()
    );
    let own_cancel = answer("gate", Some("cancel"), Some(actor("alice")));
    let settled = deliver(
        &cold(&refused.session),
        Some(&own_cancel),
        &HarnessToolMap::new(),
    )
    .await;
    let audit = get_approval_audit_state(settled.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].actor.principal_id, "alice");
    assert_eq!(
        settled.step_input.unwrap().input_responses.unwrap()[0]
            .option_id
            .as_deref(),
        Some("cancel")
    );
}

#[tokio::test]
async fn anonymous_and_legacy_originals_allow_null_responder_with_standard_anonymous_audit() {
    for origin in ["unauthenticated", "anonymous", "legacy"] {
        let caller = (origin == "anonymous").then(|| serde_json::from_value(json!({
            "attributes": {}, "authenticator": "none", "principalType": "anonymous", "principalId": "anonymous"
        })).unwrap());
        let initial = pending(caller, &["gate"], false);
        let initial = if origin == "legacy" {
            let mut value = initial
                .state_value(PENDING_INPUT_BATCHES_KEY)
                .unwrap()
                .clone();
            value[0].as_object_mut().unwrap().remove("requester");
            initial.with_state_entry(PENDING_INPUT_BATCHES_KEY, value)
        } else {
            initial
        };
        let input = answer("gate", Some("approve"), None);
        let settled = deliver(&cold(&initial), Some(&input), &HarnessToolMap::new()).await;
        let audit = get_approval_audit_state(settled.session.state.as_ref());
        assert_eq!(audit.settlements.len(), 1, "{origin}");
        assert_eq!(audit.settlements[0].actor.authenticator, "none");
        assert_eq!(audit.settlements[0].actor.principal_type, "anonymous");
        assert_eq!(audit.settlements[0].actor.principal_id, "anonymous");
        assert_eq!(
            settled.step_input.unwrap().input_responses.unwrap()[0]
                .option_id
                .as_deref(),
            Some("approve")
        );
    }
}

#[tokio::test]
async fn invalid_approval_answer_is_consumed_with_feedback_and_preserves_question_sibling() {
    for option in [Some("not-an-option"), Some(""), None] {
        let initial = pending(Some(actor("alice")), &["gate"], false);
        let mut question = request("question");
        question.kind = adam_protocol::InputRequestKind::Question;
        question.options = Some(
            serde_json::from_value(json!([
                {"id":"yes", "label":"Yes"}, {"id":"no", "label":"No"}
            ]))
            .unwrap(),
        );
        let initial =
            append_pending_input_batch(&initial, None, None, vec![question], None, Vec::new());
        let question_answer = InputResponse {
            request_id: "question".into(),
            option_id: Some("yes".into()),
            text: Some("preserve me".into()),
        };
        let input = StepInput {
            input_responses: Some(vec![
                InputResponse {
                    request_id: "gate".into(),
                    option_id: option.map(Into::into),
                    text: None,
                },
                question_answer.clone(),
            ]),
            ..Default::default()
        };
        let refused = deliver(&cold(&initial), Some(&input), &HarnessToolMap::new()).await;
        assert_eq!(
            refused.feedback,
            ["Respond to this approval with Approve or Cancel."]
        );
        assert!(
            get_approval_audit_state(refused.session.state.as_ref())
                .settlements
                .is_empty()
        );
        assert_eq!(
            refused.step_input.unwrap().input_responses.unwrap(),
            vec![question_answer]
        );
        assert_eq!(
            get_pending_input_batches(refused.session.state.as_ref()).len(),
            2
        );
    }
}

#[tokio::test]
async fn settled_repeat_is_discarded_before_auth_while_another_saved_policy_runs_once() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let saved = Arc::clone(&calls);
    let mut tool = HarnessToolDefinition::new("publish", "Publish change", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            saved
                .lock()
                .unwrap()
                .push((ctx.request.request_id, ctx.responder.principal_id));
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let initial = pending(Some(actor("alice")), &["first", "second"], true);
    let mut first = answer("first", Some("cancel"), Some(actor("alice")));
    first.attributed_input_responses.as_mut().unwrap()[0]
        .response
        .text = Some("original note".into());
    let ingested = deliver(&initial, Some(&first), &tools).await;
    let first_settled = deliver(&cold(&ingested.session), None, &tools).await;
    assert_eq!(
        get_approval_audit_state(first_settled.session.state.as_ref())
            .settlements
            .len(),
        1
    );
    let second = answer("second", Some("approve"), Some(actor("alice")));
    let candidate = deliver(&first_settled.session, Some(&second), &tools).await;
    calls.lock().unwrap().clear();
    let repeated = answer("first", Some("approve"), None);
    let settled = deliver(&cold(&candidate.session), Some(&repeated), &tools).await;
    assert!(
        settled.feedback.is_empty(),
        "an already-decided answer must not be reauthenticated: {:?}",
        settled.feedback
    );
    assert_eq!(
        *calls.lock().unwrap(),
        vec![("second".into(), "alice".into())]
    );
    let responses = settled.step_input.unwrap().input_responses.unwrap();
    assert_eq!(responses[0].option_id.as_deref(), Some("cancel"));
    assert_eq!(responses[0].text.as_deref(), Some("original note"));
    assert_eq!(
        get_approval_audit_state(settled.session.state.as_ref())
            .settlements
            .len(),
        2
    );
}

#[tokio::test]
async fn matching_requester_control_preserves_the_accepted_note_and_request_identity() {
    let initial = cold(&pending(Some(actor("alice")), &["gate"], false));
    let original = get_pending_input_batches(initial.state.as_ref())[0].requests[0].clone();
    let mut input = answer("gate", Some("approve"), Some(actor("alice")));
    input.attributed_input_responses.as_mut().unwrap()[0]
        .response
        .text = Some("original note".into());
    let accepted = deliver(&initial, Some(&input), &HarnessToolMap::new()).await;
    let audit = get_approval_audit_state(accepted.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].actor.principal_id, "alice");
    assert_eq!(audit.settlements[0].text.as_deref(), Some("original note"));
    let response = accepted.step_input.unwrap().input_responses.unwrap();
    assert_eq!(response[0].request_id, original.request_id);
    assert_eq!(response[0].option_id.as_deref(), Some("approve"));
    assert_eq!(response[0].text.as_deref(), Some("original note"));
    assert_eq!(
        get_pending_input_batches(accepted.session.state.as_ref())[0].requests[0]
            .action
            .call_id,
        original.action.call_id
    );
}

#[tokio::test]
async fn requester_cancel_policy_control_uses_original_principal_and_separate_responder() {
    let mut tool = HarnessToolDefinition::new("publish", "Publish change", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(|ctx| {
            assert_eq!(ctx.response.decision, ApprovalResponseKind::Cancel);
            let allowed = ctx.request.principal == Some(ctx.responder);
            Box::pin(async move {
                Ok(if allowed {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Only the requester can cancel.".into(),
                    }
                })
            })
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let initial = pending(Some(actor("alice")), &["gate"], true);
    let bob = answer("gate", Some("cancel"), Some(actor("bob")));
    let candidate = deliver(&initial, Some(&bob), &tools).await;
    let refused = deliver(&cold(&candidate.session), None, &tools).await;
    assert!(
        get_approval_audit_state(refused.session.state.as_ref())
            .settlements
            .is_empty()
    );
    assert_eq!(
        get_pending_input_batches(refused.session.state.as_ref()).len(),
        1
    );
    let alice = answer("gate", Some("cancel"), Some(actor("alice")));
    let candidate = deliver(&refused.session, Some(&alice), &tools).await;
    let settled = deliver(&cold(&candidate.session), None, &tools).await;
    assert_eq!(
        get_approval_audit_state(settled.session.state.as_ref()).settlements[0]
            .actor
            .principal_id,
        "alice"
    );
    assert_eq!(
        settled.step_input.unwrap().input_responses.unwrap()[0]
            .option_id
            .as_deref(),
        Some("cancel")
    );
}
