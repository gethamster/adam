//! Eve #4825: a response policy authorizes cancellation as well as approval.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_definitions::approval::{Approval, ApprovalResponseDecision, ApprovalResponseKind};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, coordinate_approval_delivery,
};
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::pending_input_batches::append_pending_input_batch;
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{AttributedInputResponse, InputResponse, SessionAuthContext, StepInput};
use serde_json::json;

#[tokio::test]
async fn cancellation_requires_authorization_after_cold_recovery() {
    for policy in ["allowed", "rejected", "error", "removed"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let called = calls.clone();
        let mut tool = HarnessToolDefinition::new("gate", "Protected action", Default::default());
        tool.approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |ctx| {
                assert_eq!(ctx.response.decision, ApprovalResponseKind::Cancel);
                assert_eq!(ctx.responder.principal_id, "unapproved-responder");
                called.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    match policy {
                        "allowed" => Ok(ApprovalResponseDecision::Allowed),
                        "rejected" => Ok(ApprovalResponseDecision::Rejected {
                            reason: "Not the permitted responder".into(),
                        }),
                        _ => Err("Authorizer unavailable".into()),
                    }
                })
            })),
        });
        let mut tools = HarnessToolMap::from_iter([("gate".into(), tool)]);
        let session = append_pending_input_batch(
            &HarnessSession {
                session_id: "response-policy-cancel".into(),
                ..Default::default()
            },
            None,
            None,
            vec![
                serde_json::from_value(json!({
                    "action":{"callId":"call-1","input":{},"kind":"tool-call","toolName":"gate"},
                    "allowFreeform":false,"display":"confirmation","kind":"tool-approval",
                    "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
                    "prompt":"Approve gate","requestId":"approval-1"
                }))
                .unwrap(),
            ],
            Some(vec!["approval-1".into()]),
            Vec::new(),
        );
        let input = StepInput {
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth: Some(SessionAuthContext {
                    attributes: Default::default(),
                    authenticator: "verified-fixture".into(),
                    issuer: Some("https://issuer.test".into()),
                    principal_id: "unapproved-responder".into(),
                    principal_type: "user".into(),
                    subject: None,
                }),
                response: InputResponse {
                    option_id: Some("cancel".into()),
                    request_id: "approval-1".into(),
                    text: Some("Do not run it".into()),
                },
            }]),
            ..Default::default()
        };
        let first = coordinate_approval_delivery(1, &session, Some(&input), &tools)
            .await
            .unwrap();
        assert!(
            get_approval_audit_state(first.session.state.as_ref())
                .settlements
                .is_empty(),
            "an unapproved responder must not settle Cancel before the policy runs"
        );
        assert_eq!(first.kind, ApprovalDeliveryKind::ContinueCoordination);
        if policy == "removed" {
            tools.get_mut("gate").unwrap().approval = None;
        }
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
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
        let second = adam_context::scoped(
            adam_context::share(context),
            coordinate_approval_delivery(2, &cold, None, &tools),
        )
        .await
        .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(policy != "removed")
        );
        let audit = get_approval_audit_state(second.session.state.as_ref());
        if policy == "allowed" {
            assert_eq!(audit.settlements.len(), 1);
            assert_eq!(
                audit.settlements[0].outcome,
                adam_harness::approval_candidates::ApprovalSettlementOutcome::Cancelled
            );
        } else {
            assert!(audit.settlements.is_empty());
            assert_eq!(audit.candidate_history.len(), 1);
            assert_eq!(
                audit.candidate_history[0].decision,
                ApprovalResponseKind::Cancel
            );
        }
    }
}
