use super::*;
use adam_definitions::approval::ApprovalResponseDecision;
use adam_protocol::{ChannelDeliveryMetadata, ChannelDeliveryMetadataEntry, SessionAuthContext};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(serde_json::json!({
        "attributes": {"role": id}, "authenticator": "test", "issuer": "test-issuer",
        "principalId": id, "principalType": "user",
    }))
    .unwrap()
}

pub(super) async fn start_parked_child(harness: &Harness, call_id: &str) -> String {
    let action = adam_protocol::RuntimeAgentDispatchRequest::SubagentCall {
        call_id: call_id.into(),
        description: "writes drafts".into(),
        input: serde_json::json!({"message": "draft the note"})
            .as_object()
            .unwrap()
            .clone(),
        name: "writer".into(),
        node_id: adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into(),
        subagent_name: "writer".into(),
    };
    let session = adam_harness::types::HarnessSession {
        continuation_token: PARENT_HOOK_TOKEN.into(),
        session_id: "parent-session".into(),
        ..Default::default()
    };
    let parent = SubagentParentContext {
        conversation_id: None,
        lineage: Some(adam_protocol::SessionParent {
            call_id: call_id.into(),
            root_session_id: session.session_id.clone(),
            session_id: session.session_id.clone(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        }),
        continuation_token: Some(PARENT_HOOK_TOKEN.into()),
        trace_context: None,
        origin_audience: None,
    };
    let source = SubagentInputSource::Local {
        description: "writes drafts".into(),
        output_schema: None,
    };
    let adapter = framework_adapters()
        .into_iter()
        .find(|adapter| adapter.kind == "subagent")
        .unwrap();
    let tier = SubagentTierConfig::new(
        harness.engine.clone(),
        RuntimeCompiledArtifactsSource::bundled(),
    );
    let outcome = start_local_subagent(StartLocalSubagent {
        action: &action,
        build: BuildSubagentRunInput {
            action: &action,
            auth: Some(actor("requester")),
            capabilities: Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            }),
            channel_metadata: None,
            inherited_conversation: None,
            initiator_auth: Some(actor("requester")),
            graph: None,
            sandbox_session_id: None,
            self_agent: false,
            parent: &parent,
            activity_observer: None,
            session: &session,
            source: &source,
            task_id: None,
            adapter,
        },
        current_session: session.clone(),
        dynamic_subagent_agent_config: None,
        runtimes: &tier,
        source: &source,
    })
    .await;
    let adam_subagents::handle_dispatch::DispatchOutcome::Called { address, .. } = outcome else {
        panic!("child did not start: {outcome:?}")
    };
    let id = address.session_id().to_owned();
    harness.engine.drive(&id).await.unwrap();
    let child_events = events(&harness.engine, &id).await;
    assert!(event_types(&child_events).contains(&"input.requested"));
    id
}

pub(super) fn answer_delivery(
    request_ids: &[String],
    responder: &str,
    source_id: &str,
) -> DeliverHookPayload {
    let payload = serde_json::from_value(serde_json::json!({
        "state": {"parentOnly": "preserved"},
        "inputResponses": request_ids.iter().map(|id| serde_json::json!({
            "requestId": id, "optionId": "approve"
        })).collect::<Vec<_>>()
    }))
    .unwrap();
    DeliverHookPayload {
        auth: Some(Some(actor(responder))),
        delivery_id: Some(source_id.into()),
        delivery_metadata: Some(vec![ChannelDeliveryMetadataEntry {
            payload_index: 0,
            metadata: ChannelDeliveryMetadata {
                accepted_deployment_id: Some("build:test".into()),
                channel_kind: "test".into(),
                channel_name: "private".into(),
                delivery_id: source_id.into(),
                request_id: Some("original-request".into()),
                request_trace_context: None,
            },
        }]),
        payloads: vec![payload],
        ..Default::default()
    }
}

#[tokio::test]
async fn state_bearing_answers_keep_each_parked_child_identity_and_requester_across_refusal_and_retry()
 {
    Box::pin(state_bearing_child_identity_journey()).await;
}

async fn state_bearing_child_identity_journey() {
    let _guard = CHILD_JOURNEY_LOCK.lock().await;
    let executed = Arc::new(Mutex::new(Vec::new()));
    let executed_capture = executed.clone();
    let responses = Arc::new(Mutex::new(Vec::new()));
    let response_capture = responses.clone();
    let mut tool = ToolDefinition::new(
        "Sends an email.",
        empty_object_schema(),
        Arc::new(move |_, ctx| {
            let executed = executed_capture.clone();
            Box::pin(async move {
                executed
                    .lock()
                    .unwrap()
                    .push((ctx.session().id.clone(), ctx.session().auth.clone()));
                Ok(ToolOutcome::Value(serde_json::json!("sent")))
            })
        }),
    );
    tool.approval = Some(Approval::Configured {
        request: Approval::always().request_policy().clone(),
        response: Some(Arc::new(move |ctx| {
            response_capture.lock().unwrap().push((
                ctx.session.id,
                ctx.request.principal,
                ctx.responder.clone(),
            ));
            Box::pin(async move {
                Ok(if ctx.responder.principal_id == "approver" {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Choose an authorized approver.".into(),
                    }
                })
            })
        })),
    });
    install_bundle_with_tool(tool);
    PARENT_PAYLOADS.lock().unwrap().clear();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let model_capture = model_calls.clone();
    let model = MockModel::respond(move |request| {
        let ordinal = model_capture.fetch_add(1, Ordering::SeqCst);
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    id: Some(format!("identity-tool-call-{ordinal}")),
                    ..MockModelToolCall::new(APPROVAL_TOOL, serde_json::json!({}))
                }],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("the email is sent")
        }
    });
    let harness = harness(model);
    let parent = harness
        .engine
        .start(
            PARENT_COLLECTOR_WORKFLOW,
            serde_json::json!(2),
            Default::default(),
        )
        .await
        .unwrap();
    let parent_id = parent.run_id().to_owned();
    harness.engine.drive(&parent_id).await.unwrap();
    let child_a = start_parked_child(&harness, "identity-child-a").await;
    let child_b = start_parked_child(&harness, "identity-child-b").await;
    harness.engine.drive(&parent_id).await.unwrap();
    let children = adam_session::child_session_runtime::default_child_session_runtime().unwrap();
    let mut context = parent_context(&parent_id);
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(actor("approver")).unwrap(),
    );
    let mut state = parent_session_state();
    let mut request_ids = Vec::new();
    for call in ["identity-child-a", "identity-child-b"] {
        let forwarded = parent_payloads()
            .into_iter()
            .find(|payload| {
                payload["kind"] == "subagent-input-request" && payload["callId"] == call
            })
            .unwrap();
        request_ids.push(
            forwarded["event"]["requests"][0]["requestId"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
        let payload = serde_json::from_value(forwarded).unwrap();
        let transition = children
            .proxy_subagent_input_request(&context, &state, &payload, None)
            .await
            .unwrap();
        state = transition.session_state.unwrap();
    }
    assert_ne!(request_ids[0], request_ids[1]);
    assert!(executed.lock().unwrap().is_empty());

    let mut share_ids = Vec::new();
    for (responder, source_id) in [
        ("refused", "refused-original"),
        ("approver", "approved-original"),
    ] {
        let delivery = answer_delivery(&request_ids, responder, source_id);
        let routed = children
            .route_deliver_to_children(
                &context,
                &state,
                delivery.clone(),
                &[],
                no_authored_hook_publication(),
            )
            .await
            .unwrap();
        let RoutedDelivery::Remainder {
            remainder,
            transition,
        } = routed
        else {
            panic!("answer must not cancel the parent")
        };
        if responder == "approver" {
            let remainder = remainder.expect("parent owner retains its state-bearing remainder");
            assert_eq!(remainder.payloads.len(), 1);
            assert_eq!(
                serde_json::to_value(&remainder.payloads[0]).unwrap()["state"],
                serde_json::json!({"parentOnly":"preserved"})
            );
            assert!(remainder.payloads[0].input_responses.is_none());
            assert_eq!(
                remainder.delivery_metadata.as_ref().unwrap()[0]
                    .metadata
                    .delivery_id,
                source_id
            );
        } else {
            assert!(
                remainder.is_none(),
                "foreign responder cannot alter parent state"
            );
        }
        state = transition.session_state.unwrap_or(state);
        // The identical accepted envelope may be replayed after forwarding, before either child runs.
        children
            .route_deliver_to_children(
                &context,
                &state,
                delivery,
                &[],
                no_authored_hook_publication(),
            )
            .await
            .unwrap();
        for id in [&child_a, &child_b] {
            harness.engine.drive(id).await.unwrap();
        }
        if responder == "refused" {
            assert!(executed.lock().unwrap().is_empty());
            assert_eq!(model_calls.load(Ordering::SeqCst), 2);
            assert_eq!(
                responses.lock().unwrap().len(),
                2,
                "same delivery is not a second candidate"
            );
            assert_eq!(
                adam_subagents::runtime::session_proxy_routes(&state).len(),
                2
            );
            for id in [&child_a, &child_b] {
                let events = events(&harness.engine, id).await;
                let rejected = events
                    .iter()
                    .map(|event| serde_json::to_value(event).unwrap())
                    .find(|event| {
                        event["type"] == "approval.candidate"
                            && event["data"]["outcome"] == "rejected"
                    })
                    .expect("refusal feedback");
                assert_eq!(rejected["data"]["responderPrincipalId"], "refused");
                let ids = rejected["meta"]["deliveryIds"]
                    .as_array()
                    .expect("child delivery trace identity");
                assert_eq!(ids.len(), 1);
                share_ids.push(ids[0].as_str().unwrap().to_owned());
            }
        }
    }
    harness.engine.drive(&parent_id).await.unwrap();
    assert_ne!(share_ids[0], share_ids[1]);
    for share in share_ids {
        assert!(share.starts_with("forwarded:"));
        assert_eq!(share.len(), 74);
    }
    let executed = executed.lock().unwrap();
    assert_eq!(executed.len(), 2);
    assert_eq!(model_calls.load(Ordering::SeqCst), 4);
    for id in [&child_a, &child_b] {
        assert_eq!(
            executed.iter().filter(|(session, _)| session == id).count(),
            1
        );
        let (_, auth) = executed.iter().find(|(session, _)| session == id).unwrap();
        assert_eq!(auth.current, Some(actor("requester")));
        assert_eq!(auth.initiator, Some(actor("requester")));
    }
    let responses = responses.lock().unwrap();
    assert_eq!(responses.len(), 4);
    for (_, requester, _) in responses.iter() {
        assert_eq!(requester, &Some(actor("requester")));
    }
    assert_eq!(
        responses
            .iter()
            .filter(|(_, _, responder)| responder.principal_id == "approver")
            .count(),
        2
    );
}
