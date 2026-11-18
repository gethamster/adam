//! Filtering a settled answer must preserve another answer's verified sender, including None.
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::coordinate_approval_delivery;
use adam_harness::pending_input_batches::append_pending_input_batch;
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{AttributedInputResponse, InputResponse, SessionAuthContext, StepInput};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "verified-fixture".into(),
        issuer: Some("https://issuer.test".into()),
        principal_id: id.into(),
        principal_type: "user".into(),
        subject: None,
    }
}
fn response(id: &str) -> InputResponse {
    InputResponse {
        request_id: id.into(),
        option_id: Some("approve".into()),
        text: None,
    }
}

#[tokio::test]
async fn a_settled_answer_replay_cannot_replace_a_siblings_explicit_sender() {
    for attributed in [Some(actor("alice")), None] {
        let session = append_pending_input_batch(&HarnessSession { session_id: "response-attribution".into(), ..Default::default() }, None, None,
            ["settled", "protected"].into_iter().map(|id| serde_json::from_value(json!({
                "action":{"callId":format!("call-{id}"),"input":{},"kind":"tool-call","toolName":"gate"},
                "allowFreeform":false,"display":"confirmation","kind":"tool-approval",
                "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
                "prompt":"Approve gate","requestId":id
            })).unwrap()).collect(), Some(vec!["protected".into()]), Vec::new());
        let first = coordinate_approval_delivery(
            1,
            &session,
            Some(&StepInput {
                attributed_input_responses: Some(vec![AttributedInputResponse {
                    source_delivery_id: None,
                    auth: Some(actor("alice")),
                    response: response("settled"),
                }]),
                ..Default::default()
            }),
            &HarnessToolMap::new(),
        )
        .await
        .unwrap();
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
        let mut context = adam_context::ContextContainer::default();
        context.set_virtual_context(
            &adam_context::keys::SESSION_KEY,
            adam_context::keys::Session {
                auth: adam_protocol::SessionAuth {
                    current: Some(actor("mallory")),
                    ..Default::default()
                },
                parent: None,
                session_id: cold.session_id.clone(),
                turn: adam_protocol::SessionTurn {
                    id: "turn_1".into(),
                    sequence: 1,
                },
            },
        );
        let delivery = StepInput {
            input_responses: first.step_input.unwrap().input_responses,
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth: attributed.clone(),
                response: response("protected"),
            }]),
            ..Default::default()
        };
        let result = adam_context::scoped(
            adam_context::share(context),
            coordinate_approval_delivery(2, &cold, Some(&delivery), &HarnessToolMap::new()),
        )
        .await
        .unwrap();
        let candidates = get_approval_audit_state(result.session.state.as_ref()).active_candidates;
        if let Some(expected) = attributed {
            assert_eq!(candidates.len(), 1);
            assert_eq!(
                candidates[0].responder, expected,
                "filtering another request must never adopt the ambient caller"
            );
        } else {
            assert!(
                candidates.is_empty(),
                "explicit anonymous attribution must not adopt the ambient caller"
            );
            assert_eq!(
                result.feedback,
                vec!["Authentication is required to respond to this approval."]
            );
        }
    }
}
