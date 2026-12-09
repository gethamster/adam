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
async fn replays_the_answer_after_native_search_results_on_the_next_actual_model_request() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let effects = StdArc::new(AtomicUsize::new(0));
    let observed = effects.clone();
    let mut search =
        HarnessToolDefinition::new("web_search", "Search", object(json!({"type":"object"})));
    search.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let effects = observed.clone();
        async move {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!({"should":"not execute"})))
        }
    }));
    let model = ScriptedModel::with_provider("anthropic.messages", |request, index| {
        if index == 0 {
            let mut parts = text_parts("I will search first.");
            parts.push(search_call(
                "search-answer",
                json!({"query":"Fixture result"}),
                true,
            ));
            parts.push(search_result("search-answer", web_search_output(), false));
            let mut answer = reply("Here is the answer after searching.", FinishReason::Stop);
            // Real providers identify separate content blocks independently (text_{index}).
            for part in &mut answer {
                match part {
                    ModelStreamPart::TextStart { id, .. }
                    | ModelStreamPart::TextDelta { id, .. }
                    | ModelStreamPart::TextEnd { id, .. } => *id = "answer".into(),
                    _ => {}
                }
            }
            parts.extend(answer);
            return Ok(parts);
        }
        assert_eq!(
            index, 1,
            "No extra model request is needed to repair history"
        );
        assert_eq!(
            call_result_order(&request.messages),
            ["call:search-answer", "result:search-answer"]
        );
        let raw = serde_json::to_value(&request.messages).unwrap();
        let raw = raw.as_array().unwrap();
        let result_index = raw
            .iter()
            .position(|message| {
                message["role"] == "assistant"
                    && message["content"].as_array().is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part["type"] == "tool-result" && part["toolCallId"] == "search-answer"
                        })
                    })
            })
            .unwrap();
        let answer_index = raw
            .iter()
            .position(|message| {
                message["role"] == "assistant"
                    && message["content"].as_array().is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part["type"] == "text"
                                && part["text"] == "Here is the answer after searching."
                        })
                    })
            })
            .unwrap_or_else(|| panic!("Post-result answer missing from actual request: {raw:?}"));
        assert!(result_index < answer_index, "{raw:?}");
        assert!(
            !raw.iter().any(|message| message["role"] == "tool"
                && message["content"].to_string().contains("search-answer")),
            "Native provider result remains inline"
        );
        let body =
            adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
                .build_body(request)
                .unwrap();
        let blocks: Vec<_> = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap())
            .collect();
        let result = blocks
            .iter()
            .position(|block| {
                block["type"] == "web_search_tool_result" && block["tool_use_id"] == "search-answer"
            })
            .unwrap();
        let answer = blocks
            .iter()
            .position(|block| {
                block["type"] == "text" && block["text"] == "Here is the answer after searching."
            })
            .unwrap();
        assert!(result < answer);
        Ok(reply(
            "The followup preserved search order.",
            FinishReason::Stop,
        ))
    });
    let collector = EventCollector::new();
    let config = || {
        scripted_config(
            RunMode::Conversation,
            tool_map(vec![search.clone()]),
            &model,
            &collector,
        )
    };
    let first = ToolLoopHarness::new(config())
        .run_step(
            search_session("anthropic/claude-opus-4.6"),
            Some(user_input("Search and answer.")),
        )
        .await
        .unwrap();
    assert!(first.next.is_park());
    assert_eq!(model.calls(), 1);
    let events = collector.events.lock().clone();
    let preamble=events.iter().position(|event|matches!(event,StreamEventBody::MessageCompleted(data) if data.message.as_deref()==Some("I will search first."))).unwrap();
    let result=events.iter().position(|event|matches!(event,StreamEventBody::ActionResult(data) if data.result.call_id()=="search-answer")).unwrap();
    let answer=events.iter().position(|event|matches!(event,StreamEventBody::MessageCompleted(data) if data.message.as_deref()==Some("Here is the answer after searching."))).unwrap();
    assert!(preamble < result && result < answer);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, StreamEventBody::StepStarted(_)))
            .count(),
        1
    );
    let completed: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::MessageCompleted(data) => Some((&data.turn_id, data.step_index)),
            _ => None,
        })
        .collect();
    assert_eq!(completed.len(), 2);
    assert_eq!(
        completed[0], completed[1],
        "Both text generations belong to the same model step"
    );
    let restored: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
    let done = ToolLoopHarness::new(config())
        .run_step(restored, Some(user_input("Follow up.")))
        .await
        .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(events_of(&collector, "action.result").len(), 1);
    assert!(!collector.types().contains(&"turn.failed"));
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
    ]))
    .into();
    let mut parts = vec![search_result(call_id, web_search_output(), false)];
    parts.extend(reply("Search result captured.", FinishReason::Stop));

    let collector = EventCollector::new();
    // This framing test supplies an explicit earlier introduction through the emitter.
    // Handwritten model history is not call ownership; actual native ownership/recovery is
    // covered by the Session/SQLite fixture, not this controlled dispatch contract.
    let native =
        super::deferred_provider_results::ProviderDispatchFixture::new(collector.emit_fn());
    let capture = native.capture();
    let source = crate::model_call::HarnessStreamPart::ToolCall(crate::step_hooks::StepToolCall {
        tool_call_id: call_id.into(),
        tool_name: "web_search".into(),
        input: json!({"query":"eve release note current"}),
        raw_input: None,
        provider_executed: true,
        invalid: None,
        dynamic: false,
        provider_metadata: None,
    });
    let state = crate::emission_state::HarnessEmissionState {
        session_started: true,
        turn_id: "earlier-unit-turn".into(),
        ..Default::default()
    };
    capture
        .scope(crate::emission::emit_stream_content(
            &collector.emit_fn(),
            &state,
            Box::pin(futures::stream::iter([source])),
            None,
        ))
        .await
        .unwrap();
    let result = capture
        .scope(run_search(session, "continue", parts, &collector))
        .await;
    assert_eq!(events_of(&collector, "actions.requested").len(), 1);
    assert_eq!(events_of(&collector, "action.result").len(), 1);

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

// #3850: provider outcomes may arrive after an already selected local call.
type Fetches = StdArc<PlMutex<Vec<(String, JsonValue)>>>;

fn mixed_local_fetch_parts() -> Vec<ModelStreamPart> {
    let mut parts = text_parts("Before searching.");
    parts.extend([
        search_call("search-1", json!({"query":"First"}), true),
        search_result("search-1", json!({"results":[1]}), false),
        tool_call(
            "fetch-1",
            "web_fetch",
            json!({"url":"https://example.com/page"}),
        ),
        search_call("search-2", json!({"query":"Second"}), true),
        search_result("search-2", json!({"results":[2]}), false),
        finish(FinishReason::ToolCalls, usage(1, 1)),
    ]);
    parts
}

fn local_fetch_tool(fetches: &Fetches, approval: bool) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "web_fetch",
        "Read the selected page",
        object(
            json!({"type":"object","properties":{"url":{"type":"string"}},"required":["url"],"additionalProperties":false}),
        ),
    );
    if approval {
        tool.approval = Some(Approval::always());
    }
    let fetches = fetches.clone();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, options| {
        let fetches = fetches.clone();
        async move {
            fetches.lock().push((options.tool_call_id, input));
            Ok(ToolOutcome::Value(json!("Page body")))
        }
    }));
    tool
}

fn mixed_model() -> StdArc<ScriptedModel> {
    ScriptedModel::with_provider("anthropic.messages", |_, index| match index {
        0 => Ok(mixed_local_fetch_parts()),
        1 => Ok(reply("The page is ready.", FinishReason::Stop)),
        _ => Err(ModelError::other("Unexpected duplicate model call")),
    })
}

fn call_result_order(messages: &[ModelMessage]) -> Vec<String> {
    let serialized = serde_json::to_value(messages).unwrap();
    serialized
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter_map(|part| match part["type"].as_str() {
            Some("tool-call") => Some(format!("call:{}", part["toolCallId"].as_str().unwrap())),
            Some("tool-result") => Some(format!("result:{}", part["toolCallId"].as_str().unwrap())),
            _ => None,
        })
        .collect()
}

fn assert_mixed_model_request(request: &ModelRequest, approval_id: Option<&str>) {
    assert_eq!(
        call_result_order(&request.messages),
        [
            "call:search-1",
            "result:search-1",
            "call:search-2",
            "result:search-2",
            "call:fetch-1",
            "result:fetch-1",
        ]
    );
    let raw = serde_json::to_value(&request.messages).unwrap();
    let raw = raw.as_array().unwrap();
    let call_index = raw
        .iter()
        .position(|message| {
            message["role"] == "assistant"
                && message["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["type"] == "tool-call" && part["toolCallId"] == "fetch-1")
                })
        })
        .unwrap();
    let result_index = if let Some(approval_id) = approval_id {
        // Native approval history retains its accepted control response before the result.
        // It must be the exact captured approval, not another intervening call or message.
        let control = &raw[call_index + 1];
        assert_eq!(control["role"], "tool");
        let parts = control["content"].as_array().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0]["type"], "tool-approval-response");
        assert_eq!(parts[0]["approvalId"], approval_id);
        assert_eq!(parts[0]["approved"], true);
        call_index + 2
    } else {
        call_index + 1
    };
    assert_eq!(raw[result_index]["role"], "tool");
    assert!(
        raw[result_index]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "tool-result" && part["toolCallId"] == "fetch-1")
    );

    // Build the real provider body without any HTTP call or credential resolution.
    let body = adam_model::providers::AnthropicModel::new("claude-opus-4-6", "unused-fixture-key")
        .build_body(request)
        .unwrap();
    let messages = body["messages"].as_array().unwrap();
    let call_index = messages
        .iter()
        .position(|message| {
            message["role"] == "assistant"
                && message["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["type"] == "tool_use" && part["id"] == "fetch-1")
                })
        })
        .unwrap();
    assert_eq!(messages[call_index + 1]["role"], "user");
    assert!(
        messages[call_index + 1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "tool_result" && part["tool_use_id"] == "fetch-1")
    );
    for id in ["search-1", "search-2", "fetch-1"] {
        let blocks = messages
            .iter()
            .flat_map(|message| message["content"].as_array().unwrap());
        assert_eq!(
            blocks
                .clone()
                .filter(|part| part["type"] == "tool_use" && part["id"] == id)
                .count(),
            1
        );
        assert_eq!(
            blocks
                .filter(|part| part["type"] == "tool_result" && part["tool_use_id"] == id)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn keeps_local_results_adjacent_after_interleaved_provider_outcomes_in_the_next_request() {
    let model = mixed_model();
    let fetches = Fetches::default();
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![local_fetch_tool(&fetches, false)]),
        &model,
        &collector,
    ));
    let first = adam_context::scoped(
        test_context(),
        harness.run_step(
            search_session("anthropic/claude-opus-4.6"),
            Some(user_input("Read the page after searching.")),
        ),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue());
    assert_eq!(model.calls(), 1);
    assert_eq!(fetches.lock().len(), 1);
    let restored = serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap();
    let done = adam_context::scoped(test_context(), harness.run_step(restored, None))
        .await
        .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls(), 2);
    assert_eq!(
        *fetches.lock(),
        vec![("fetch-1".into(), json!({"url":"https://example.com/page"}))]
    );
    assert_mixed_model_request(&model.requests.lock()[1], None);
}

#[tokio::test]
async fn keeps_local_call_approval_identity_and_once_effect_through_mixed_provider_history_reopen()
{
    let context = test_context();
    // This is the same native requester before and after the cold context roundtrip.
    // The generic test context is anonymous and cannot approve an auth-required request.
    let requester: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
        "attributes":{},"authenticator":"test","issuer":"provider-order-test",
        "principalId":"requester","principalType":"user"
    }))
    .unwrap();
    context
        .lock()
        .set(&adam_context::keys::AUTH_KEY, Some(requester.clone()));
    context
        .lock()
        .set(&adam_context::keys::SESSION_ID_KEY, "sess-test".to_string());
    let mut bound = context
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .unwrap()
        .clone();
    bound.auth.current = Some(requester.clone());
    bound.auth.initiator = Some(requester.clone());
    context.lock().delete(&adam_context::keys::SESSION_KEY);
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, bound.clone());
    let model = mixed_model();
    let fetches = Fetches::default();
    let collector = EventCollector::new();
    let preparations = StdArc::new(std::sync::atomic::AtomicUsize::new(0));
    let config = || {
        let mut config = scripted_config(
            RunMode::Conversation,
            tool_map(vec![local_fetch_tool(&fetches, true)]),
            &model,
            &collector,
        );
        // Current managed execution prepares definitions before actual model work. This
        // static fixture has no dynamic definitions, but still uses that native phase.
        let preparations = preparations.clone();
        config.prepare_dynamic_definitions = Some(StdArc::new(move |_| {
            preparations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }));
        config
    };
    let parked = adam_context::scoped(
        context.clone(),
        ToolLoopHarness::new(config()).run_step(
            search_session("anthropic/claude-opus-4.6"),
            Some(user_input("Approve reading the selected page.")),
        ),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(preparations.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(fetches.lock().is_empty());
    let batches =
        crate::pending_input_batches::get_pending_input_batches(parked.session.state.as_ref());
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].requests.len(), 1);
    let request_id = &batches[0].requests[0].request_id;
    assert_eq!(
        call_result_order(&batches[0].response_messages),
        [
            "call:search-1",
            "result:search-1",
            "call:search-2",
            "result:search-2",
            "call:fetch-1",
        ]
    );
    let tail = batches[0].response_messages.last().unwrap();
    let tail = serde_json::to_value(tail).unwrap();
    assert_eq!(tail["role"], "assistant");
    assert!(tail["content"].as_array().unwrap().iter().any(|part| {
        part["type"] == "tool-approval-request"
            && part["toolCallId"] == "fetch-1"
            && part["approvalId"] == *request_id
    }));
    let bytes = serde_json::to_vec(&parked.session).unwrap();
    let saved_context = adam_context::serialize_context(&context.lock()).unwrap();
    let mut cold = adam_context::deserialize_context(saved_context)
        .await
        .unwrap();
    cold.set_virtual_context(&adam_context::keys::SESSION_KEY, bound);
    let cold = adam_context::share(cold);
    let restored: HarnessSession = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        serde_json::to_value(crate::pending_input_batches::get_pending_input_batches(
            restored.state.as_ref()
        ))
        .unwrap(),
        serde_json::to_value(&batches).unwrap()
    );
    let harness = ToolLoopHarness::new(config());
    let accepted = adam_context::scoped(
        cold.clone(),
        harness.run_step(restored, Some(respond_to(request_id, "approve"))),
    )
    .await
    .unwrap();
    assert!(
        accepted.next.is_continue(),
        "{:?}; events={:?}",
        accepted.next,
        collector.events.lock()
    );
    assert_eq!(
        model.calls(),
        1,
        "Accepted work drains without a provider call"
    );
    assert_eq!(accepted.model_calls(), 0);
    assert_eq!(preparations.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(fetches.lock().len(), 1);
    let done = adam_context::scoped(cold, harness.run_step(accepted.session, None))
        .await
        .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls(), 2);
    assert_eq!(preparations.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(fetches.lock().len(), 1);
    assert_mixed_model_request(&model.requests.lock()[1], Some(request_id));
}
