use super::*;
use adam_context::{ContextContainer, scoped, share};
use adam_protocol::SessionAuthContext;
use serde_json::json;

use crate::approval_candidates::settle_direct_approval_response_with_note_at;
use crate::pending_input_batches::{append_pending_input_batch, remove_pending_input_batches};

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({
        "action":{"kind":"tool-call","callId":id,"toolName":"delete","input":{"id":1}},
        "kind":"tool-approval","prompt":"Delete?","requestId":id,
    }))
    .unwrap()
}

fn park(session: &HarnessSession, id: &str) -> HarnessSession {
    let request = request(id);
    record_evaluation(
        id,
        "delete",
        &json!({"id":1}),
        Some(RememberRequest {
            key: "caller/tool/resource".into(),
            state: Some(json!({"resource":1})),
        }),
    );
    append_pending_input_batch(session, None, None, vec![request], None, vec![])
}

fn response(id: &str, approve: bool) -> InputResponse {
    InputResponse {
        request_id: id.into(),
        option_id: Some(if approve { "approve" } else { "cancel" }.into()),
        text: None,
    }
}

fn settle(session: &HarnessSession, id: &str, approve: bool, order: u64) -> HarnessSession {
    let actor = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".into(),
        issuer: None,
        principal_id: "alice".into(),
        principal_type: "user".into(),
        subject: None,
    };
    let settled = settle_direct_approval_response_with_note_at(
        &actor,
        if approve {
            ApprovalSettlementOutcome::Allowed
        } else {
            ApprovalSettlementOutcome::Cancelled
        },
        id,
        100,
        session.state.as_ref(),
        None,
        Some(order),
    );
    session.with_state(settled.state)
}

#[tokio::test]
async fn latest_human_decision_wins_across_cold_and_out_of_order_batch_resolution() {
    scoped(share(ContextContainer::new()), async {
        let session = park(&HarnessSession::default(), "older-acceptance");
        let session = park(&session, "newer-denial");
        let session = settle(&session, "older-acceptance", true, 1);
        let session = settle(&session, "newer-denial", false, 2);
        let session = remember_decisions(&session, &[response("newer-denial", false)]);
        let mut restored = HarnessSession::default();
        restored.state =
            serde_json::from_str(&serde_json::to_string(&session.state).unwrap()).unwrap();
        // The older suspended call is processed later, but its response cannot undo denial.
        let restored = remember_decisions(&restored, &[response("older-acceptance", true)]);
        let read = approval_memory(&restored);
        assert_eq!(
            read.remembered["caller/tool/resource"].outcome,
            RememberedApprovalOutcome::Declined
        );
        assert_eq!(
            read.remembered["caller/tool/resource"].state,
            Some(json!({"resource":1}))
        );
        assert!(read.pending.contains("caller/tool/resource"));

        let restored = remove_pending_input_batches(
            &restored,
            &get_pending_input_batches(restored.state.as_ref()),
        );
        let restored = park(&restored, "latest-acceptance");
        let restored = settle(&restored, "latest-acceptance", true, 3);
        let restored = remember_decisions(&restored, &[response("latest-acceptance", true)]);
        assert_eq!(
            approval_memory(&restored).remembered["caller/tool/resource"].outcome,
            RememberedApprovalOutcome::Accepted
        );
    })
    .await;
}

#[tokio::test]
async fn denial_wins_tied_delivery_responses_in_either_suspended_order() {
    scoped(share(ContextContainer::new()), async {
        for reversed in [false, true] {
            let session = park(&HarnessSession::default(), "accept");
            let session = park(&session, "deny");
            let session = settle(&session, "accept", true, 7);
            let session = settle(&session, "deny", false, 7);
            let responses = if reversed {
                vec![response("deny", false), response("accept", true)]
            } else {
                vec![response("accept", true), response("deny", false)]
            };
            let session = remember_decisions(&session, &responses[..1]);
            let session = remember_decisions(&session, &responses[1..]);
            assert_eq!(
                approval_memory(&session).remembered["caller/tool/resource"].outcome,
                RememberedApprovalOutcome::Declined
            );
        }
    })
    .await;
}

#[tokio::test]
async fn public_approval_input_and_a_mismatched_call_cannot_create_consent_memory() {
    scoped(share(ContextContainer::new()), async {
        let session = append_pending_input_batch(
            &HarnessSession::default(),
            None,
            None,
            vec![request("plain")],
            None,
            vec![],
        );
        assert!(
            get_pending_input_batches(session.state.as_ref())[0]
                .approval_memory
                .is_empty()
        );
        let remembered = remember_decisions(&session, &[response("plain", true)]);
        assert!(approval_memory(&remembered).remembered.is_empty());

        record_evaluation(
            "wrong-input",
            "delete",
            &json!({"id":2}),
            Some(RememberRequest {
                key: "forged".into(),
                state: None,
            }),
        );
        let session = append_pending_input_batch(
            &session,
            None,
            None,
            vec![request("wrong-input")],
            None,
            vec![],
        );
        assert!(
            get_pending_input_batches(session.state.as_ref())[1]
                .approval_memory
                .is_empty()
        );
    })
    .await;
}
