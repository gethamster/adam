//! `tool-loop.test.ts` provider-executed `web_search` normalization and emission cases, ported
//! 1:1. eve mocks the AI SDK step result; adam replays the equivalent provider stream parts.

use super::*;

fn search_call(id: &str, input: JsonValue, provider_executed: bool) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: "web_search".into(),
        raw_input: input.to_string(),
        input,
        provider_executed,
        invalid: None,
        provider_metadata: None,
    }
}

fn search_result(id: &str, result: JsonValue, is_error: bool) -> ModelStreamPart {
    ModelStreamPart::ToolResult {
        tool_call_id: id.into(),
        tool_name: "web_search".into(),
        result,
        is_error,
    }
}

fn search_session(model_id: &str) -> HarnessSession {
    let mut session = session_with_model(model_id, None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "web_search".into(),
        description: "Search the web".into(),
        ..Default::default()
    }];
    session
}

async fn run_search(
    session: HarnessSession,
    message: &str,
    parts: Vec<ModelStreamPart>,
    collector: &StdArc<EventCollector>,
) -> StepResult {
    let model = ScriptedModel::new(move |_, _| Ok(parts.clone()));
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        collector,
    ))
    .run_step(session, Some(user_input(message)))
    .await
    .unwrap()
}

fn tail(session: &HarnessSession, count: usize) -> Vec<JsonValue> {
    let history = history_json(session);
    let history = history.as_array().unwrap();
    history[history.len() - count..].to_vec()
}

fn web_search_output() -> JsonValue {
    json!([{
        "encryptedContent": "encrypted-content",
        "pageAge": null,
        "title": "Example result",
        "type": "web_search_result",
        "url": "https://example.com/result",
    }])
}

#[tokio::test]
async fn does_not_persist_provider_executed_deferred_tool_results_as_generic_tool_messages() {
    let call_id = "srvtoolu_01HhTt9QAEancMSj7jE8CXN7";
    let mut session = search_session("anthropic/claude-opus-4.6");
    session.history = messages(json!([
        { "content": "Search release notes.", "kind": "user", "role": "user" },
        {
            "content": [{
                "input": { "query": "eve release note current" },
                "providerExecuted": true,
                "toolCallId": call_id,
                "toolName": "web_search",
                "type": "tool-call",
            }],
            "role": "assistant",
        },
        { "content": "Keep working while search resolves.", "kind": "user", "role": "user" },
    ]));
    let mut parts = vec![search_result(call_id, web_search_output(), false)];
    parts.extend(reply("Search result captured.", FinishReason::Stop));

    let result = run_search(session, "continue", parts, &EventCollector::new()).await;

    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    let tool_messages = history
        .iter()
        .filter(|message| {
            message["role"] == json!("tool") && message["content"].to_string().contains(call_id)
        })
        .count();
    assert_eq!(tool_messages, 0, "{history:?}");
    let in_assistant = history
        .iter()
        .filter(|message| message["role"] == json!("assistant"))
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .any(|part| {
            part["type"] == json!("tool-result")
                && part["toolCallId"] == json!(call_id)
                && part["toolName"] == json!("web_search")
        });
    assert!(in_assistant, "{history:?}");
}

#[tokio::test]
async fn continues_after_a_provider_executed_web_search_returns_without_assistant_text() {
    let call_id = "parallel_search_1";
    let output = json!({ "results": [], "searchId": "search-1" });
    let parts = vec![
        search_call(call_id, json!({ "objective": "Search the web." }), true),
        search_result(call_id, output.clone(), false),
        finish(FinishReason::Stop, ModelUsage::default()),
    ];

    let result = run_search(
        search_session("openai/gpt-5.5"),
        "Search the web.",
        parts,
        &EventCollector::new(),
    )
    .await;

    assert!(result.next.is_continue(), "{:?}", result.next);
    // Adapted: adam keeps `providerExecuted: true` on the provider result part (its providers
    // replay it as a server tool result); eve's mocked response message omits it.
    let mut last = tail(&result.session, 1)[0].clone();
    last["content"][1]
        .as_object_mut()
        .unwrap()
        .remove("providerExecuted");
    assert_eq!(
        last,
        json!({
            "content": [
                {
                    "input": { "objective": "Search the web." },
                    "providerExecuted": true,
                    "toolCallId": call_id,
                    "toolName": "web_search",
                    "type": "tool-call",
                },
                {
                    "output": { "type": "json", "value": output },
                    "toolCallId": call_id,
                    "toolName": "web_search",
                    "type": "tool-result",
                },
            ],
            "role": "assistant",
        })
    );
}

#[tokio::test]
async fn emits_provider_executed_web_search_errors_through_normal_failed_action_results() {
    let call_id = "srvtoolu_error";
    let collector = EventCollector::new();
    let parts = vec![
        search_call(
            call_id,
            json!({ "query": "eve release note current" }),
            true,
        ),
        search_result(call_id, json!("Search failed"), true),
        finish(FinishReason::Stop, ModelUsage::default()),
    ];

    let result = run_search(
        search_session("anthropic/claude-opus-4.6"),
        "Use web_search.",
        parts,
        &collector,
    )
    .await;

    assert_eq!(
        events_of(&collector, "action.result"),
        vec![json!({
            "type": "action.result",
            "data": {
                "error": { "code": "ACTION_RESULT_FAILED", "message": "Search failed" },
                "result": {
                    "callId": call_id,
                    "isError": true,
                    "kind": "tool-result",
                    "output": "Search failed",
                    "toolName": "web_search",
                },
                "sequence": 0,
                "stepIndex": 0,
                "status": "failed",
                "turnId": "turn_0",
            },
        })]
    );
    assert!(result.next.is_continue(), "{:?}", result.next);
    // Adapted: eve's mocked AI SDK response drops the provider marker from the call, so eve
    // normalizes the pair into assistant + tool messages; adam's stream keeps the marker, so the
    // native call/result pair stays in the assistant message.
    let last = tail(&result.session, 1)[0].clone();
    assert_eq!(last["role"], json!("assistant"));
    assert_eq!(last["content"][1]["type"], json!("tool-result"));
}

#[tokio::test]
async fn feeds_malformed_provider_web_search_input_back_to_the_model() {
    let invalid_input = "{\"query\": 2025 NBA Finals champion}";
    let collector = EventCollector::new();
    let model = ScriptedModel::new(move |_, index| {
        if index > 0 {
            return Ok(reply("I'll fix the search arguments.", FinishReason::Stop));
        }
        Ok(vec![
            ModelStreamPart::ToolCall {
                tool_call_id: "search-malformed".into(),
                tool_name: "web_search".into(),
                input: json!(invalid_input),
                raw_input: invalid_input.into(),
                provider_executed: true,
                invalid: None,
                provider_metadata: None,
            },
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let first = harness
        .run_step(
            search_session("anthropic/claude-opus-5"),
            Some(user_input("Who won the 2025 NBA Finals?")),
        )
        .await
        .unwrap();

    assert!(first.next.is_continue(), "{:?}", first.next);
    let results = events_of(&collector, "action.result");
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["data"]["status"], json!("failed"));
    let prefix = "Failed to parse tool-call arguments for \"web_search\" (search-malformed):";
    assert!(
        results[0]["data"]["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .starts_with(prefix),
        "{results:?}"
    );
    let history = history_json(&first.session);
    let failed = history.as_array().unwrap().last().unwrap().clone();
    assert_eq!(failed["role"], json!("tool"));
    let part = &failed["content"][0];
    assert_eq!(part["type"], json!("tool-result"));
    assert_eq!(part["toolCallId"], json!("search-malformed"));
    assert_eq!(part["toolName"], json!("web_search"));
    assert_eq!(part["output"]["type"], json!("error-text"));
    assert!(
        part["output"]["value"]
            .as_str()
            .unwrap_or_default()
            .starts_with(prefix),
        "{failed}"
    );
    assert!(
        !failed
            .to_string()
            .contains("Expected a JSON-serializable object.")
    );

    harness.run_step(first.session.clone(), None).await.unwrap();
    let second = model.requests.lock()[1].clone();
    assert_eq!(serde_json::to_value(&second.messages).unwrap(), history);
}

/// eve's stream reports the provider call without its `providerExecuted` marker while the
/// response message carries it; adam's stream always carries the marker, so this checks the
/// outcome eve guards: the provider search is announced and answered exactly once, and nothing
/// is re-emitted after the final message.
#[tokio::test]
async fn does_not_re_emit_a_provider_web_search_when_its_stream_call_lacks_the_provider_marker() {
    let call_id = "srvtoolu_01HhTt9QAEancMSj7jE8CXN7";
    let collector = EventCollector::new();
    let mut parts = vec![
        search_call(
            call_id,
            json!({ "query": "eve release note current" }),
            true,
        ),
        search_result(call_id, web_search_output(), false),
    ];
    parts.extend(reply("Search result captured.", FinishReason::Stop));

    let result = run_search(
        search_session("anthropic/claude-opus-4.6"),
        "Use web_search.",
        parts,
        &collector,
    )
    .await;

    assert_eq!(
        events_of(&collector, "actions.requested"),
        vec![json!({
            "type": "actions.requested",
            "data": {
                "actions": [{
                    "callId": call_id,
                    "input": { "query": "eve release note current" },
                    "kind": "tool-call",
                    "toolName": "web_search",
                }],
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_0",
            },
        })]
    );
    assert_eq!(
        events_of(&collector, "action.result"),
        vec![json!({
            "type": "action.result",
            "data": {
                "result": {
                    "callId": call_id,
                    "kind": "tool-result",
                    "output": web_search_output(),
                    "toolName": "web_search",
                },
                "sequence": 0,
                "stepIndex": 0,
                "status": "completed",
                "turnId": "turn_0",
            },
        })]
    );
    let events = collector.events.lock().clone();
    let final_message = events
        .iter()
        .position(|event| {
            let event = serde_json::to_value(event).unwrap();
            event["type"] == json!("message.completed")
                && event["data"]["finishReason"] != json!("tool-calls")
        })
        .expect("a final message.completed");
    assert!(
        !events[final_message + 1..]
            .iter()
            .any(|event| matches!(event.event_type(), "actions.requested" | "action.result")),
        "{:?}",
        collector.types()
    );
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        history_json(&result.session)
            .as_array()
            .unwrap()
            .last()
            .unwrap()["role"],
        json!("assistant")
    );
}

#[tokio::test]
async fn normalizes_provider_history_before_parking_on_an_input_request() {
    let search_id = "parallel_search_before_gate";
    let gate_id = "gate-after-search";
    let output = json!({ "results": [], "searchId": "search-1" });
    let mut parts = text_parts("I looked that up and need a choice.");
    parts.extend([
        search_call(search_id, json!({ "objective": "Search the web." }), true),
        search_result(search_id, output.clone(), false),
        tool_call(gate_id, "add", json!({ "action": "run" })),
        finish(FinishReason::ToolCalls, ModelUsage::default()),
    ]);
    let model = ScriptedModel::new(move |_, _| Ok(parts.clone()));
    let mut add = inline_tool("add", json!("42"));
    add.approval = Some(Approval::always());
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![add]),
        &model,
        &EventCollector::new(),
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });

    let result = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(config).run_step(
            search_session("anthropic/claude-sonnet-5"),
            Some(user_input("Search, then run the gated tool.")),
        ),
    )
    .await
    .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    let batches = result
        .session
        .state_value(crate::pending_input_batches::PENDING_INPUT_BATCHES_KEY)
        .cloned()
        .expect("a pending input batch");
    let response_messages = batches[0]["responseMessages"].clone();
    let approval_id = response_messages[2]["content"][1]["approvalId"].clone();
    assert_eq!(
        response_messages,
        json!([
            {
                "content": [
                    { "text": "I looked that up and need a choice.", "type": "text" },
                    {
                        "input": { "objective": "Search the web." },
                        "providerExecuted": false,
                        "toolCallId": search_id,
                        "toolName": "web_search",
                        "type": "tool-call",
                    },
                ],
                "role": "assistant",
            },
            {
                "content": [{
                    "output": { "type": "json", "value": output },
                    "toolCallId": search_id,
                    "toolName": "web_search",
                    "type": "tool-result",
                }],
                "role": "tool",
            },
            {
                "content": [
                    {
                        "input": { "action": "run" },
                        "toolCallId": gate_id,
                        "toolName": "add",
                        "type": "tool-call",
                    },
                    {
                        "approvalId": approval_id,
                        "toolCallId": gate_id,
                        "type": "tool-approval-request",
                    },
                ],
                "role": "assistant",
            },
        ])
    );
}
