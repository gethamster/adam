//! Actual original inbox admission, child acknowledgement, and parent settlement projection.
use super::forwarded_delivery_identity::{actor, answer_delivery, start_parked_child};
use super::*;
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::session::input_queue::{SessionInputQueue, TurnSelection};
use adam_session::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};

/// This uses the production inbox reader/admission path, not receipt-shaped JSON or an
/// exposed constructor for the private provenance. The capture remains native in this process.
async fn admitted_answer(
    engine: &Arc<Engine>,
    delivery: DeliverHookPayload,
    ordinal: usize,
) -> (TurnSelection, adam_protocol::AcceptedDeliveryReceipt) {
    let selected = Arc::new(Mutex::new(None));
    let captured = selected.clone();
    let workflow = format!("workflow//tests//originalAnswer{ordinal}");
    engine.registry().register_fn(&workflow, move |ctx, input| {
        let captured = captured.clone();
        Box::pin(async move {
            let token = input["token"].as_str().unwrap();
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            inbox
                .claim_session_hook(token)
                .await
                .map_err(|e| WorkflowError::failed(e.to_string()))?;
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                create_durable_session_state(&adam_harness::types::HarnessSession {
                    continuation_token: token.into(),
                    session_id: "parent-session".into(),
                    ..Default::default()
                }),
            );
            let mut queue = SessionInputQueue::new();
            let instruction = inbox
                .with_pump(next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &RootOnlyChildSessionRuntime,
                    &ctx.run_id(),
                    &NextTurnOptions::default(),
                ))
                .await
                .map_err(|e| WorkflowError::failed(e.to_string()))?;
            let NextTurnInstruction::Turn(selection) = instruction else {
                return Err(WorkflowError::failed(format!(
                    "expected native answer selection: {instruction:?}"
                )));
            };
            *captured.lock().unwrap() = Some(selection);
            Ok(JsonValue::Null)
        })
    });
    let token = format!("original-answer-{ordinal}");
    let run = engine
        .start(
            &workflow,
            serde_json::json!({"token":token}),
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let ack = resume_session_inbox(
        engine,
        &SessionAddress::Token(token),
        serde_json::to_value(delivery).unwrap(),
    )
    .await
    .unwrap();
    let receipt = ack.receipt.expect("actual committed original receipt");
    engine.drive(run.run_id()).await.unwrap();
    let selection = selected
        .lock()
        .unwrap()
        .take()
        .expect("native original admission");
    assert!(!selection.receipt_evidence.is_empty());
    (selection, receipt)
}

#[tokio::test]
async fn native_receipt_local_child_credits_only_deciding_original_and_restores_parent_trace() {
    Box::pin(deciding_original_receipt(false)).await;
}

#[tokio::test]
async fn native_raw_proxy_approval_credits_only_the_actual_deciding_receipt_once() {
    Box::pin(deciding_original_receipt(true)).await;
}

fn raw_answer(person: &str, label: &str, text: &str) -> DeliverHookPayload {
    let mut delivery = answer_delivery(&[], person, label);
    let payload = &mut delivery.payloads[0];
    payload.input_responses = None;
    payload.message = Some(adam_protocol::UserContent::text("speaker: Approve"));
    adam_protocol::attach_input_text(&mut payload.extra, Some(text));
    delivery
}

async fn deciding_original_receipt(raw: bool) {
    let _guard = CHILD_JOURNEY_LOCK.lock().await;
    use adam_definitions::approval::ApprovalResponseDecision;
    let effects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let effect = effects.clone();
    let responders = Arc::new(Mutex::new(Vec::new()));
    let observed_responders = responders.clone();
    let mut tool = ToolDefinition::new(
        "Sends an email.",
        empty_object_schema(),
        Arc::new(move |_, _| {
            effect.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(ToolOutcome::Value(serde_json::json!("sent"))) })
        }),
    );
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            observed_responders
                .lock()
                .unwrap()
                .push((ctx.request.principal.clone(), ctx.responder.clone()));
            Box::pin(async move {
                Ok(if ctx.responder.principal_id == "approver" {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Not this approver".into(),
                    }
                })
            })
        })),
    });
    install_bundle_with_tool(tool);
    PARENT_PAYLOADS.lock().unwrap().clear();
    let h = harness(MockModel::respond(|request| {
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(APPROVAL_TOOL, serde_json::json!({}))],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("sent")
        }
    }));
    let parent = h
        .engine
        .start(
            PARENT_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .unwrap();
    h.engine.drive(parent.run_id()).await.unwrap();
    let child = start_parked_child(&h, "receipt-child").await;
    h.engine.drive(parent.run_id()).await.unwrap();
    let prompt: adam_protocol::SubagentInputRequestHookPayload = serde_json::from_value(
        parent_payloads()
            .into_iter()
            .find(|payload| payload["kind"] == "subagent-input-request")
            .unwrap(),
    )
    .unwrap();
    let request_id = prompt.event.requests[0].request_id.clone();
    let children = adam_session::child_session_runtime::default_child_session_runtime().unwrap();
    let mut context = parent_context(parent.run_id());
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(actor("approver")).unwrap(),
    );
    context.insert(
        adam_context::keys::TURN_DELIVERY_IDS_KEY.name().into(),
        serde_json::json!(["unrelated-earlier-trace"]),
    );
    let mut state = children
        .proxy_subagent_input_request(&context, &parent_session_state(), &prompt, None)
        .await
        .unwrap()
        .session_state
        .unwrap();
    state = serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
    let mut deciding_parent = None;
    let mut deciding_replay = None;
    if raw {
        // A decorated display message cannot override an empty/mismatching private carrier.
        // A foreign delivery also cannot borrow the parent's principal for typed matching.
        for (ordinal, person, label, text) in [
            (10, "approver", "empty-source", ""),
            (
                11,
                "approver",
                "mismatched-source",
                "not an approval option",
            ),
            (12, "foreign", "foreign-source", "Approve"),
        ] {
            let (selection, _) =
                admitted_answer(&h.engine, raw_answer(person, label, text), ordinal).await;
            let routed = children
                .route_deliver_to_children(
                    &context,
                    &state,
                    selection.delivery,
                    &selection.receipt_evidence,
                    no_authored_hook_publication(),
                )
                .await
                .unwrap();
            if let Some(updated) = routed.transition().session_state.clone() {
                state = updated;
            }
            h.engine.drive(&child).await.unwrap();
            assert_eq!(effects.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(responders.lock().unwrap().is_empty());
            assert_eq!(
                adam_subagents::runtime::session_proxy_routes(&state).len(),
                1
            );
        }
    }
    for (ordinal, person, label) in [
        (0, "refused", "refused-source"),
        (1, "approver", "deciding-source"),
    ] {
        let delivery = if raw {
            // Each is a person's own native turn input. The child still decides whether that
            // responder may approve the original requester's call.
            context.insert(
                "eve.auth".into(),
                serde_json::to_value(actor(person)).unwrap(),
            );
            raw_answer(person, label, "Approve")
        } else {
            answer_delivery(std::slice::from_ref(&request_id), person, label)
        };
        let (selection, receipt) = admitted_answer(&h.engine, delivery, ordinal).await;
        if person == "approver" {
            deciding_replay = Some((
                selection.delivery.clone(),
                selection.receipt_evidence.clone(),
            ));
        }
        let routed = children
            .route_deliver_to_children(
                &context,
                &state,
                selection.delivery,
                &selection.receipt_evidence,
                no_authored_hook_publication(),
            )
            .await
            .unwrap();
        state = routed.transition().session_state.clone().unwrap();
        h.engine.drive(&child).await.unwrap();
        if person == "approver" {
            deciding_parent = Some(receipt.receipt_id);
        } else {
            assert_eq!(effects.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(
                adam_subagents::runtime::session_proxy_routes(&state).len(),
                1
            );
        }
    }
    assert_eq!(effects.load(std::sync::atomic::Ordering::SeqCst), 1);
    {
        let observed = responders.lock().unwrap();
        assert_eq!(observed.len(), 2);
        assert_eq!(observed[0].0, Some(actor("requester")));
        assert_eq!(observed[1].0, Some(actor("requester")));
        assert_eq!(observed[0].1, actor("refused"));
        assert_eq!(observed[1].1, actor("approver"));
    }
    h.engine.drive(parent.run_id()).await.unwrap();
    let settlements: Vec<adam_protocol::SubagentAuthorizationEventHookPayload> = parent_payloads()
        .into_iter()
        .filter(|payload| payload["kind"] == "subagent-authorization-event")
        .filter_map(|payload| serde_json::from_value(payload).ok())
        .filter(
            |payload: &adam_protocol::SubagentAuthorizationEventHookPayload| {
                matches!(
                    payload.event,
                    adam_protocol::SubagentAuthorizationEvent::ApprovalSettled(_)
                )
            },
        )
        .collect();
    assert_eq!(settlements.len(), 1);
    let transition = children
        .proxy_subagent_authorization_event(&context, &state, &settlements[0])
        .await
        .unwrap();
    let parent_events = events(&h.engine, parent.run_id()).await;
    let settled = parent_events
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .find(|e| e["type"] == "approval.settled")
        .unwrap_or_else(|| {
            panic!("parent settlement missing; events={parent_events:?}; transition={transition:?}")
        });
    assert_eq!(
        settled["meta"]["deliveryIds"],
        serde_json::json!(["deciding-source"])
    );
    assert_eq!(
        settled["data"]["decidingReceiptId"],
        serde_json::json!(deciding_parent)
    );
    assert_eq!(
        transition.serialized_context.unwrap()[adam_context::keys::TURN_DELIVERY_IDS_KEY.name()],
        serde_json::json!(["unrelated-earlier-trace"])
    );
    state = transition.session_state.unwrap();
    assert!(adam_subagents::runtime::session_proxy_routes(&state).is_empty());
    if raw {
        let (delivery, evidence) = deciding_replay.unwrap();
        let replay = children
            .route_deliver_to_children(
                &context,
                &state,
                delivery,
                &evidence,
                no_authored_hook_publication(),
            )
            .await
            .unwrap();
        if let Some(updated) = replay.transition().session_state.clone() {
            state = updated;
        }
        h.engine.drive(&child).await.unwrap();
        h.engine.drive(parent.run_id()).await.unwrap();
        assert_eq!(effects.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(responders.lock().unwrap().len(), 2);
        assert!(adam_subagents::runtime::session_proxy_routes(&state).is_empty());
        let final_events = events(&h.engine, parent.run_id()).await;
        assert_eq!(
            event_types(&final_events)
                .iter()
                .filter(|kind| **kind == "approval.settled")
                .count(),
            1
        );
    }
}
