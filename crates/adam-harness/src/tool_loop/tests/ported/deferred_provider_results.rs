//! #4891/#4892: one actual response owns the pending provider-result boundary.
use super::*;
use crate::announcements::{Announcement, set_pending_announcement};
use adam_context::ContextReaderExt;
use adam_context::keys::{HISTORY_STATE_KEY, HistoryState};
use std::sync::atomic::{AtomicUsize, Ordering};

fn provider_call() -> ModelStreamPart {
    let mut part = tool_call("server", "web_search", json!({"query":"Current facts"}));
    if let ModelStreamPart::ToolCall {
        provider_executed, ..
    } = &mut part
    {
        *provider_executed = true;
    }
    part
}
fn provider_result() -> ModelStreamPart {
    ModelStreamPart::ToolResult {
        tool_call_id: "server".into(),
        tool_name: "web_search".into(),
        result: json!({"actual":"search result"}),
        is_error: false,
    }
}
fn set_catalog(context: &adam_context::SharedContext, version: &str) {
    let version = version.to_string();
    set_pending_announcement(
        &mut context.lock(),
        "catalog",
        Some(Announcement::new(version.clone(), move |_| {
            Some(format!("Catalog {version}"))
        })),
    );
}
fn assert_waiting_request(request: &ModelRequest) {
    assert!(matches!(
        request.messages.last(),
        Some(ModelMessage::Tool { .. })
    ));
    assert!(crate::provider_tool_history::awaits_provider_tool_result(
        &request.messages
    ));
    let text = serde_json::to_string(&request.messages).unwrap();
    for withheld in [
        "Steering instruction",
        "Durable delivery context",
        "Current client page",
        "Catalog v2",
    ] {
        assert!(!text.contains(withheld), "{text}");
    }
    let body = adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
        .build_body(request)
        .unwrap();
    let tail = body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(tail["role"], "user");
    assert!(
        tail["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "tool_result" && part["tool_use_id"] == "local")
    );
    assert!(
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .any(|part| part["type"] == "server_tool_use" && part["id"] == "server")
    );
}

async fn run_deferred_case(result_arrives: bool, empty_retry: bool, quiet_response: bool) {
    assert!(!quiet_response || (!result_arrives && !empty_retry));
    let context = test_context();
    set_catalog(&context, "v1");
    let effects = StdArc::new(AtomicUsize::new(0));
    let observed = effects.clone();
    let mut local =
        HarnessToolDefinition::new("read_file", "Read once", object(json!({"type":"object"})));
    local.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let effects = observed.clone();
        async move {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!("Local body")))
        }
    }));
    let response_index = if empty_retry { 2 } else { 1 };
    let model = ScriptedModel::with_provider("anthropic.messages", move |request, index| {
        if index == 0 {
            return Ok(vec![
                provider_call(),
                tool_call("local", "read_file", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]);
        }
        if index <= response_index {
            assert_waiting_request(request);
            if index > 1 {
                assert!(
                    request
                        .system
                        .iter()
                        .any(|message| message.content.contains("previous reply was empty"))
                );
                assert!(
                    !serde_json::to_string(&request.messages)
                        .unwrap()
                        .contains("previous reply was empty")
                );
            }
            if empty_retry && index == 1 {
                // An intentional root Stop is quiet success; Other still exercises retry notes.
                return Ok(vec![finish(FinishReason::Other, usage(1, 0))]);
            }
            let mut parts = if result_arrives {
                vec![provider_result()]
            } else {
                vec![]
            };
            if quiet_response {
                parts.push(finish(FinishReason::Stop, usage(1, 0)));
            } else {
                parts.extend(reply("The next response completed.", FinishReason::Stop));
            }
            return Ok(parts);
        }
        assert_eq!(
            index,
            response_index + 1,
            "No duplicate provider invocation"
        );
        let text = serde_json::to_string(&request.messages).unwrap();
        for released in [
            "Steering instruction",
            "Durable delivery context",
            "Current client page",
            "Catalog v2",
        ] {
            assert!(text.contains(released), "{text}");
        }
        assert_eq!(text.matches("Steering instruction").count(), 1);
        let results:Vec<_>=request.messages.iter().filter_map(|message| match message {ModelMessage::Tool{content,..}=>Some(content),_=>None}).flatten().filter(|part| matches!(part,ToolContentPart::ToolResult{tool_call_id,..} if tool_call_id=="server")).collect();
        assert_eq!(results.len(), usize::from(!result_arrives));
        if !result_arrives {
            assert!(
                serde_json::to_string(&results)
                    .unwrap()
                    .contains("execution outcome is unknown")
            );
        }
        let _ = adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
            .build_body(request)?;
        Ok(reply("Steering applied.", FinishReason::Stop))
    });
    let collector = EventCollector::new();
    let config = || {
        scripted_config(
            RunMode::Conversation,
            tool_map(vec![local.clone()]),
            &model,
            &collector,
        )
    };
    let first = adam_context::scoped(
        context.clone(),
        Box::pin(ToolLoopHarness::new(config()).run_step(
            test_session(),
            Some(user_input("Search and read the file.")),
        )),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        context
            .lock()
            .get(&HISTORY_STATE_KEY)
            .unwrap()
            .announcements["catalog"],
        "v1"
    );
    set_catalog(&context, "v2");
    let steering = StepInput {
        message: Some(UserContent::Text("Steering instruction".into())),
        context: Some(vec!["Durable delivery context".into()]),
        client_context: Some(vec!["Current client page".into()]),
        ..Default::default()
    };
    let second = adam_context::scoped(
        context.clone(),
        Box::pin(ToolLoopHarness::new(config()).run_step(first.session, Some(steering))),
    )
    .await
    .unwrap();
    assert!(
        second.next.is_continue(),
        "Queued input is released after one response"
    );
    assert_eq!(model.calls(), response_index + 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let baseline = context
        .lock()
        .get(&HISTORY_STATE_KEY)
        .cloned()
        .unwrap_or_else(HistoryState::default);
    assert_eq!(baseline.announcements["catalog"], "v1");
    assert!(crate::pending_input_batches::get_deferred_step_input(&second.session).is_some());
    let bytes = serde_json::to_vec(&second.session).unwrap();
    let bound = context
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .cloned()
        .unwrap();
    let mut durable_context = context.lock().fork();
    durable_context.delete(&adam_context::keys::SESSION_KEY);
    let snapshot = adam_context::serialize_context(&durable_context).unwrap();
    let mut cold = adam_context::deserialize_context(snapshot).await.unwrap();
    cold.set_virtual_context(&adam_context::keys::SESSION_KEY, bound);
    let cold = adam_context::share(cold);
    set_catalog(&cold, "v2");
    let done = adam_context::scoped(
        cold.clone(),
        Box::pin(
            ToolLoopHarness::new(config()).run_step(serde_json::from_slice(&bytes).unwrap(), None),
        ),
    )
    .await
    .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls(), response_index + 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(crate::pending_input_batches::get_deferred_step_input(&done.session).is_none());
    assert_eq!(
        cold.lock().get(&HISTORY_STATE_KEY).unwrap().announcements["catalog"],
        "v2"
    );
    let history = serde_json::to_string(&done.session.history).unwrap();
    assert_eq!(history.matches("Steering instruction").count(), 1);
    assert!(!history.contains("previous reply was empty"));
    let provider_events = events_of(&collector, "action.result")
        .into_iter()
        .filter(|event| event["data"]["result"]["callId"] == "server")
        .count();
    assert_eq!(
        provider_events,
        usize::from(result_arrives),
        "Pure history repair adds no action settlement"
    );
}

#[tokio::test]
async fn holds_input_and_catalog_for_one_response_with_and_without_the_deferred_result() {
    for arrives in [false, true] {
        run_deferred_case(arrives, false, false).await;
    }
    // A genuine quiet root Stop still holds queued input/catalog until this response completes,
    // then the cold next step releases them once and repairs the missing provider result.
    run_deferred_case(false, false, true).await;
}

#[tokio::test]
async fn keeps_empty_retry_notes_system_only_and_releases_queued_input_after_the_response() {
    run_deferred_case(true, true, false).await;
}

#[test]
fn steering_split_keeps_attributed_answers_and_native_receipt_evidence_in_the_current_invocation() {
    let response = InputResponse {
        request_id: "approval-1".into(),
        option_id: Some("approve".into()),
        text: None,
    };
    let receipt = adam_protocol::NativeApprovalReceipt::for_admitted_response(
        adam_protocol::AcceptedDeliveryReceipt::new("session".into(), "delivery".into()).unwrap(),
        "session",
        None,
        Some("source".into()),
        response.clone(),
    )
    .unwrap();
    let mut input = StepInput {
        native_approval_receipts: vec![receipt.clone()],
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: Some("source".into()),
            auth: None,
            response: response.clone(),
        }]),
        input_responses: Some(vec![response]),
        message: Some(UserContent::Text("Steering".into())),
        context: Some(vec!["Context".into()]),
        client_context: Some(vec!["Client".into()]),
        ..Default::default()
    };
    let attributed = input.attributed_input_responses.clone();
    let responses = input.input_responses.clone();
    let queued = take_steering_input(&mut input);
    assert_eq!(input.native_approval_receipts, vec![receipt]);
    assert_eq!(input.attributed_input_responses, attributed);
    assert_eq!(input.input_responses, responses);
    assert!(input.message.is_none());
    assert!(input.context.is_none());
    assert!(input.client_context.is_none());
    assert!(queued.native_approval_receipts.is_empty());
    assert!(queued.attributed_input_responses.is_none());
    assert!(queued.input_responses.is_none());
    let saved = serde_json::to_value(&queued).unwrap();
    assert!(!saved.to_string().contains("approval-1"));
    assert_eq!(serde_json::from_value::<StepInput>(saved).unwrap(), queued);
}
