//! Eve #4825: preserve the first accepted decision and its note across recovery.
use std::sync::Arc;

use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::coordinate_approval_delivery;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::pending_input_batches::append_pending_input_batch;
use adam_harness::types::{HarnessSession, HarnessToolMap};
use adam_protocol::{AttributedInputResponse, InputResponse, SessionAuthContext, StepInput};
use serde_json::json;

fn actor() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "verified-fixture".into(),
        issuer: Some("https://issuer.test".into()),
        principal_id: "alice".into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn answers(responses: &[(&str, &str, Option<&str>)]) -> StepInput {
    StepInput {
        attributed_input_responses: Some(
            responses
                .iter()
                .map(|(id, option, text)| AttributedInputResponse {
                    source_delivery_id: None,
                    auth: Some(actor()),
                    response: InputResponse {
                        request_id: (*id).into(),
                        option_id: Some((*option).into()),
                        text: text.map(Into::into),
                    },
                })
                .collect(),
        ),
        ..Default::default()
    }
}

fn pending(ids: &[&str], response_policy: bool) -> HarnessSession {
    append_pending_input_batch(&HarnessSession { session_id: "first-answer".into(), ..Default::default() }, None, None,
        ids.iter().map(|id| serde_json::from_value(json!({
            "action":{"callId":format!("call-{id}"),"input":{},"kind":"tool-call","toolName":"gate"},
            "allowFreeform":false,"display":"confirmation","kind":"tool-approval",
            "options":[{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
            "prompt":"Approve gate","requestId":id
        })).unwrap()).collect(), response_policy.then(|| ids.iter().map(|id| (*id).into()).collect()), Vec::new())
}

#[tokio::test]
async fn a_direct_settlement_retains_its_first_decision_and_note_after_recovery() {
    for repeated_option in ["approve", "cancel"] {
        let first = coordinate_approval_delivery(
            1,
            &pending(&["first", "second"], false),
            Some(&answers(&[(
                "first",
                "cancel",
                Some("only the three-pack"),
            )])),
            &HarnessToolMap::new(),
        )
        .await
        .unwrap();
        let cold: HarnessSession =
            serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
        let repeated = coordinate_approval_delivery(
            2,
            &cold,
            Some(&answers(&[
                ("first", repeated_option, Some("never mind")),
                ("second", "approve", None),
            ])),
            &HarnessToolMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            repeated.step_input.unwrap().input_responses.unwrap(),
            vec![
                InputResponse {
                    request_id: "first".into(),
                    option_id: Some("cancel".into()),
                    text: Some("only the three-pack".into())
                },
                InputResponse {
                    request_id: "second".into(),
                    option_id: Some("approve".into()),
                    text: None
                },
            ]
        );
        let audit = get_approval_audit_state(repeated.session.state.as_ref());
        assert_eq!(
            serde_json::to_value(&audit.settlements[0]).unwrap()["text"],
            "only the three-pack"
        );
        assert_eq!(audit.settlements.len(), 2);
    }
}

#[tokio::test]
async fn an_authorized_cancel_keeps_the_original_candidate_note() {
    let mut tool = HarnessToolDefinition::new("gate", "Protected action", Default::default());
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(|_| {
            Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
        })),
    });
    let tools = HarnessToolMap::from_iter([("gate".into(), tool)]);
    let first = coordinate_approval_delivery(
        1,
        &pending(&["first"], true),
        Some(&answers(&[(
            "first",
            "cancel",
            Some("only the three-pack"),
        )])),
        &tools,
    )
    .await
    .unwrap();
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
    let duplicate = answers(&[("first", "cancel", Some("never mind"))]);
    let settled = adam_context::scoped(
        adam_context::share(context),
        coordinate_approval_delivery(2, &cold, Some(&duplicate), &tools),
    )
    .await
    .unwrap();
    assert_eq!(
        settled.step_input.unwrap().input_responses.unwrap(),
        vec![InputResponse {
            request_id: "first".into(),
            option_id: Some("cancel".into()),
            text: Some("only the three-pack".into()),
        }]
    );
    let audit = get_approval_audit_state(settled.session.state.as_ref());
    assert!(
        serde_json::to_value(&audit.candidate_history[0])
            .unwrap()
            .get("text")
            .is_none(),
        "terminal candidate audit excludes the private answer note"
    );
}
