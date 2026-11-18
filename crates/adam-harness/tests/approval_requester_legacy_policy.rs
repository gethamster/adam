//! Eve #3928 compatibility: an authored response policy can keep using its prior context fields.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::approval::{Approval, ApprovalResponseDecision, ApprovalResponseKind};
use adam_harness::approval_candidates::{ApprovalSettlementOutcome, get_approval_audit_state};
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, coordinate_approval_delivery,
};
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::pending_input_batches::append_pending_input_batch;
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{
    AttributedInputResponse, InputResponse, SessionAuth, SessionAuthContext, SessionTurn, StepInput,
};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {}, "authenticator": "verified-fixture", "issuer": "https://issuer.test",
        "principalId": id, "principalType": "user"
    }))
    .unwrap()
}

#[tokio::test]
async fn legacy_policy_ignoring_principal_keeps_the_verified_responder_after_recovery() {
    let mut tool = HarnessToolDefinition::new("publish", "Publish a change", Default::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            assert_eq!(ctx.request.call_id, "call-publish");
            assert_eq!(ctx.request.request_id, "approval-publish");
            assert_eq!(ctx.request.tool_name, "publish");
            assert_eq!(ctx.request.tool_input, Some(json!({"change": "requested"})));
            assert_eq!(ctx.responder, actor("bob"));
            assert_eq!(ctx.session.initiator, Some(actor("session-owner")));
            assert_eq!(ctx.session.turn.id, "later-turn");
            assert_eq!(ctx.response.decision, ApprovalResponseKind::Approve);
            called.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("publish".into(), tool)]);
    let mut initial_context = adam_context::ContextContainer::default();
    initial_context.set(&AUTH_KEY, Some(actor("alice")));
    let initial = adam_context::with_context(&adam_context::share(initial_context), || {
        append_pending_input_batch(
            &HarnessSession {
                session_id: "legacy-policy".into(),
                ..Default::default()
            },
            None,
            None,
            vec![
                serde_json::from_value(json!({
                    "action": {"callId": "call-publish", "input": {"change": "requested"},
                               "kind": "tool-call", "toolName": "publish"},
                    "allowFreeform": false, "display": "confirmation", "kind": "tool-approval",
                    "options": [{"id": "approve", "label": "Approve"}],
                    "prompt": "Approve publication", "requestId": "approval-publish"
                }))
                .unwrap(),
            ],
            Some(vec!["approval-publish".into()]),
            Vec::new(),
        )
    });
    let delivery = StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor("bob")),
            response: InputResponse {
                request_id: "approval-publish".into(),
                option_id: Some("approve".into()),
                text: None,
            },
        }]),
        ..Default::default()
    };
    let ingested = coordinate_approval_delivery(1, &initial, Some(&delivery), &tools)
        .await
        .unwrap();
    assert_eq!(ingested.kind, ApprovalDeliveryKind::ContinueCoordination);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let cold: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&ingested.session).unwrap()).unwrap();
    let mut context = adam_context::ContextContainer::default();
    context.set(&AUTH_KEY, Some(actor("ambient-carol")));
    context.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(actor("ambient-carol")),
                initiator: Some(actor("session-owner")),
            },
            parent: None,
            session_id: cold.session_id.clone(),
            turn: SessionTurn {
                id: "later-turn".into(),
                sequence: 2,
            },
        },
    );
    let settled = adam_context::scoped(
        adam_context::share(context),
        coordinate_approval_delivery(2, &cold, None, &tools),
    )
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let audit = get_approval_audit_state(settled.session.state.as_ref());
    assert_eq!(audit.settlements.len(), 1);
    assert_eq!(audit.settlements[0].request_id, "approval-publish");
    assert_eq!(audit.settlements[0].actor.principal_id, "bob");
    assert_eq!(audit.settlements[0].actor.principal_type, "user");
    assert_eq!(audit.settlements[0].actor.authenticator, "verified-fixture");
    assert_eq!(
        audit.settlements[0].actor.issuer.as_deref(),
        Some("https://issuer.test")
    );
    assert_eq!(
        audit.settlements[0].outcome,
        ApprovalSettlementOutcome::Allowed
    );
}
