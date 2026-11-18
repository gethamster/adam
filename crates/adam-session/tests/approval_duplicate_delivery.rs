//! Eve #4825: a consumed duplicate must not skip an already-persisted authorizer.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, coordinate_approval_delivery, should_prepare_approval_policy_tools,
};
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::pending_input_batches::{
    append_pending_input_batch, get_pending_input_batches, remove_pending_input_batches,
};
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{AttributedInputResponse, InputResponse, SessionAuthContext, StepInput};
use serde_json::json;

fn answer(request_id: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(SessionAuthContext {
                attributes: Default::default(),
                authenticator: "verified-fixture".into(),
                issuer: Some("https://issuer.test".into()),
                principal_id: "alice".into(),
                principal_type: "user".into(),
                subject: None,
            }),
            response: InputResponse {
                option_id: Some("approve".into()),
                request_id: request_id.into(),
                text: None,
            },
        }]),
        ..Default::default()
    }
}

fn pending(session: &HarnessSession, request_id: &str, response_auth: bool) -> HarnessSession {
    append_pending_input_batch(session, None, None, vec![serde_json::from_value(json!({
        "action":{"callId":format!("call-{request_id}"),"input":{},"kind":"tool-call","toolName":"gate"},
        "allowFreeform":false,"display":"confirmation","kind":"tool-approval",
        "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
        "prompt":"Approve gate","requestId":request_id
    })).unwrap()], response_auth.then(|| vec![request_id.into()]), Vec::new())
}

#[tokio::test]
async fn consumed_duplicate_authorizes_once_after_cold_recovery() {
    resume_with_delivery(Delivery::Duplicate).await;
}

#[tokio::test]
async fn direct_sibling_answer_does_not_skip_the_active_candidate() {
    resume_with_delivery(Delivery::DirectSibling).await;
}

#[tokio::test]
async fn unauthenticated_duplicate_cannot_replace_the_persisted_responder() {
    resume_with_delivery(Delivery::AnonymousDuplicate).await;
}

#[tokio::test]
async fn consumed_cancel_duplicate_prepares_the_saved_authorizer() {
    resume_with_delivery(Delivery::CancelDuplicate).await;
}

#[tokio::test]
async fn a_retired_settlement_duplicate_does_not_park_unrelated_active_authorization() {
    resume_with_delivery(Delivery::RetiredDuplicate).await;
}

enum Delivery {
    Duplicate,
    DirectSibling,
    AnonymousDuplicate,
    CancelDuplicate,
    RetiredDuplicate,
}

async fn resume_with_delivery(delivery: Delivery) {
    let sibling = matches!(delivery, Delivery::DirectSibling);
    let anonymous = matches!(delivery, Delivery::AnonymousDuplicate);
    let cancel = matches!(delivery, Delivery::CancelDuplicate);
    let retired = matches!(delivery, Delivery::RetiredDuplicate);
    let calls = Arc::new(AtomicUsize::new(0));
    let called = calls.clone();
    let mut tool = HarnessToolDefinition::new("gate", "Protected action", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.responder.principal_id, "alice");
            called.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("gate".into(), tool)]);
    let initial = pending(
        &HarnessSession {
            session_id: "duplicate-approval".into(),
            ..Default::default()
        },
        "protected",
        true,
    );
    let initial = if sibling {
        pending(&initial, "direct", false)
    } else {
        initial
    };
    let initial = if retired {
        let with_retired = pending(&initial, "retired", false);
        let settled =
            coordinate_approval_delivery(0, &with_retired, Some(&answer("retired")), &tools)
                .await
                .unwrap()
                .session;
        let completed = get_pending_input_batches(settled.state.as_ref())
            .into_iter()
            .find(|batch| batch.request_ids().any(|id| id == "retired"))
            .unwrap();
        remove_pending_input_batches(&settled, &[completed])
    } else {
        initial
    };
    assert!(
        !should_prepare_approval_policy_tools(1, &initial, Some(&answer("protected"))),
        "a new candidate must persist before policy callbacks run"
    );
    let mut first_answer = answer("protected");
    if cancel {
        first_answer.attributed_input_responses.as_mut().unwrap()[0]
            .response
            .option_id = Some("cancel".into());
    }
    let first = coordinate_approval_delivery(1, &initial, Some(&first_answer), &tools)
        .await
        .unwrap();
    assert_eq!(first.kind, ApprovalDeliveryKind::ContinueCoordination);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "persist the candidate before policy work"
    );
    let cold: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
    let mut delivery = answer(if retired {
        "retired"
    } else if sibling {
        "direct"
    } else {
        "protected"
    });
    if anonymous {
        delivery.attributed_input_responses.as_mut().unwrap()[0].auth = None;
    }
    if cancel {
        delivery.attributed_input_responses.as_mut().unwrap()[0]
            .response
            .option_id = Some("cancel".into());
    }
    let mut context = adam_context::ContextContainer::default();
    context.set_virtual_context(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            auth: Default::default(),
            parent: None,
            session_id: cold.session_id.clone(),
            turn: adam_protocol::SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        },
    );
    let result = adam_context::scoped(
        adam_context::share(context),
        coordinate_approval_delivery(2, &cold, Some(&delivery), &tools),
    )
    .await
    .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "an existing candidate needs its authorizer in this delivery"
    );
    assert!(
        should_prepare_approval_policy_tools(2, &cold, Some(&delivery)),
        "rebind policy callbacks for the existing candidate"
    );
    assert_eq!(
        result.feedback,
        if anonymous {
            vec!["Authentication is required to respond to this approval."]
        } else {
            vec![]
        }
    );
    let audit = get_approval_audit_state(result.session.state.as_ref());
    assert_eq!(
        audit.settlements.len(),
        if sibling || retired { 2 } else { 1 }
    );
    assert!(audit.active_candidates.is_empty());
    let responses = result
        .step_input
        .as_ref()
        .unwrap()
        .input_responses
        .as_ref()
        .unwrap();
    assert_eq!(responses.len(), if sibling { 2 } else { 1 });
    assert!(
        responses
            .iter()
            .all(|response| response.option_id.as_deref()
                == Some(if cancel { "cancel" } else { "approve" }))
    );
    let replay = coordinate_approval_delivery(3, &result.session, Some(&delivery), &tools)
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "settled duplicates never run policy again"
    );
    assert_eq!(
        get_approval_audit_state(replay.session.state.as_ref()).settlements,
        audit.settlements
    );
}
