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
