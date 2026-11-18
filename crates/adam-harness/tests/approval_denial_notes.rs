//! Denial notes retain their accepted responder and reach model-visible results after recovery.

use std::sync::{Arc, Mutex};

use adam_context::keys::{AUTH_KEY, SESSION_KEY, Session};
use adam_definitions::approval::{Approval, ApprovalResponseDecision, ApprovalResponseKind};
use adam_harness::approval_candidates::get_approval_audit_state;
use adam_harness::approval_delivery_coordinator::{
    ApprovalDeliveryKind, ApprovalDeliveryResult, coordinate_approval_delivery,
};
use adam_harness::input_requests::resolve_pending_input;
use adam_harness::pending_input_batches::{
    PendingInputBatchEvent, append_pending_input_batch, get_pending_input_batches,
};
use adam_harness::{HarnessSession, HarnessToolDefinition, HarnessToolMap, StepInput};
use adam_protocol::{
    AttributedInputResponse, InputRequest, InputResponse, ModelMessage, SessionAuth,
    SessionAuthContext, SessionTurn, ToolContentPart, ToolResultOutput,
};
use serde_json::json;

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "verified-fixture", "issuer": "https://issuer.test",
        "principalType": "user", "principalId": id
    }))
    .unwrap()
}

fn context() -> adam_context::SharedContext {
    let mut ctx = adam_context::ContextContainer::default();
    ctx.set(&AUTH_KEY, Some(actor("requester")));
    ctx.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(actor("requester")),
                initiator: Some(actor("session-owner")),
            },
            parent: None,
            session_id: "denial-notes".into(),
            turn: SessionTurn {
                id: "resumed-turn".into(),
                sequence: 2,
            },
        },
    );
    adam_context::share(ctx)
}

fn pending(response_authorized: bool) -> HarnessSession {
    let request: InputRequest = serde_json::from_value(json!({
        "action": {"callId": "publish-call", "input": {}, "kind": "tool-call", "toolName": "publish"},
        "allowFreeform": false, "display": "confirmation", "kind": "tool-approval",
        "options": [{"id":"approve","label":"Approve"},{"id":"cancel","label":"Cancel"}],
        "prompt": "Publish?", "requestId": "publish-approval"
    }))
    .unwrap();
    adam_context::with_context(&context(), || {
        append_pending_input_batch(
            &HarnessSession {
                session_id: "denial-notes".into(),
                ..Default::default()
            },
            Some(PendingInputBatchEvent {
                sequence: 1,
                step_index: 0,
                turn_id: "original-turn".into(),
            }),
            None,
            vec![request],
            response_authorized.then(|| vec!["publish-approval".into()]),
            Vec::new(),
        )
    })
}

fn cold(session: &HarnessSession) -> HarnessSession {
    serde_json::from_slice(&serde_json::to_vec(session).unwrap()).unwrap()
}

fn answer(option: &str, responder: &str, text: &str) -> StepInput {
    StepInput {
        attributed_input_responses: Some(vec![AttributedInputResponse {
            source_delivery_id: None,
            auth: Some(actor(responder)),
            response: InputResponse {
                request_id: "publish-approval".into(),
                option_id: Some(option.into()),
                text: Some(text.into()),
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
        context(),
        coordinate_approval_delivery(100, session, input, tools),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn accepted_denial_note_survives_authorization_cold_recovery_and_later_answer() {
    for response_authorized in [false, true] {
        for option in ["cancel", "deny"] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let saved = Arc::clone(&seen);
            let mut tool = HarnessToolDefinition::new("publish", "Publish", Default::default());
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
            let responder = if response_authorized {
                "reviewer"
            } else {
                "requester"
            };
            let original_note = " \nPlease get a \"review\" first.\nHold release. \t";
            let first = deliver(
                &cold(&pending(response_authorized)),
                Some(&answer(option, responder, original_note)),
                &tools,
            )
            .await;
            let settled = if response_authorized {
                assert_eq!(first.kind, ApprovalDeliveryKind::ContinueCoordination);
                assert!(
                    seen.lock().unwrap().is_empty(),
                    "candidate must persist before policy"
                );
                let audit = get_approval_audit_state(first.session.state.as_ref());
                assert_eq!(
                    audit.active_candidates[0].text.as_deref(),
                    Some(original_note)
                );
                let settled = deliver(&cold(&first.session), None, &tools).await;
                assert_eq!(
                    *seen.lock().unwrap(),
                    [(
                        Some(actor("requester")),
                        actor("reviewer"),
                        ApprovalResponseKind::Cancel
                    )]
                );
                settled
            } else {
                assert!(seen.lock().unwrap().is_empty());
                first
            };
            let audit = get_approval_audit_state(settled.session.state.as_ref());
            assert_eq!(audit.settlements[0].actor.principal_id, responder);
            assert_eq!(audit.settlements[0].text.as_deref(), Some(original_note));
            let replay = deliver(
                &cold(&settled.session),
                Some(&answer("cancel", "requester", "replace accepted note")),
                &tools,
            )
            .await;
            let resolved = resolve_pending_input(
                false,
                None,
                None,
                None,
                false,
                &cold(&replay.session),
                replay.step_input.as_ref(),
            )
            .unwrap();
            let expected = "Tool execution was denied. The person who denied it wrote: \"Please get a \\\"review\\\" first.\\nHold release.\"";
            let Some(ModelMessage::Tool { content, .. }) = resolved.messages.last() else {
                panic!("missing model-visible denial result")
            };
            assert!(content.iter().any(|part| matches!(part, ToolContentPart::ToolResult { output: ToolResultOutput::ExecutionDenied { reason: Some(reason) }, .. } if reason == expected)));
            assert_eq!(resolved.rejected_actions[0].event.turn_id, "original-turn");
            assert_eq!(
                resolved.rejected_actions[0].results[0].output["message"],
                expected
            );
            assert!(get_pending_input_batches(resolved.session.state.as_ref()).is_empty());
        }
    }
}

#[tokio::test]
async fn foreign_denial_note_cannot_enter_pending_input_resolution() {
    let initial = cold(&pending(false));
    let rejected = deliver(
        &initial,
        Some(&answer("cancel", "foreign", "forged denial note")),
        &HarnessToolMap::new(),
    )
    .await;
    assert!(
        get_approval_audit_state(rejected.session.state.as_ref())
            .settlements
            .is_empty()
    );
    let resolved = resolve_pending_input(
        false,
        None,
        None,
        None,
        false,
        &rejected.session,
        rejected.step_input.as_ref(),
    )
    .unwrap();
    assert!(resolved.messages.is_empty());
    assert!(resolved.rejected_actions.is_empty());
    assert_eq!(
        get_pending_input_batches(resolved.session.state.as_ref()).len(),
        1
    );
}
