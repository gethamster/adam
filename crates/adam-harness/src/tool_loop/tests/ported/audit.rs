//! `harness/tool-loop.test.ts` titles that had no same-named adam test before the tool-loop
//! audit, ported 1:1 on the scripted model (eve mocks the AI SDK `ToolLoopAgent`; adam drives
//! the real step through [`ScriptedModel`]).

use super::*;
use crate::handles::store::AGENT_HANDLES_STATE_KEY;
use adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL;
use std::sync::atomic::{AtomicUsize, Ordering};

fn state(value: JsonValue) -> Option<crate::types::SessionStateMap> {
    Some(serde_json::from_value(value).unwrap())
}

fn request_messages(model: &ScriptedModel, index: usize) -> Vec<JsonValue> {
    model.requests.lock()[index]
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect()
}

fn request_tool_names(model: &ScriptedModel, index: usize) -> Vec<String> {
    model.requests.lock()[index]
        .tools
        .iter()
        .map(|tool| tool.name().to_string())
        .collect()
}

fn hello_reply() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)))
}

fn hello_assistant() -> JsonValue {
    json!({ "content": [{ "type": "text", "text": "Hello!" }], "role": "assistant" })
}

// --- history projection -------------------------------------------------------------------

#[tokio::test]
async fn uses_one_projected_history_view_for_step_consumers_while_preserving_raw_history() {
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Hello!");
        parts.push(finish(FinishReason::Stop, usage(123, 0)));
        Ok(parts)
    });
    let hidden = ModelMessage::user_text("HIDE_FROM_CONSUMERS");
    let projections = StdArc::new(AtomicUsize::new(0));
    let step_messages: StdArc<PlMutex<Vec<JsonValue>>> = StdArc::default();
    let dynamic_messages: StdArc<PlMutex<Vec<JsonValue>>> = StdArc::default();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    let step_log = StdArc::clone(&step_messages);
    config.handle_event = Some(Arc::new(move |event, messages| {
        if event.event_type() == "step.started" {
            step_log
                .lock()
                .push(serde_json::to_value(messages.unwrap_or_default()).unwrap());
        }
        Box::pin(async { Ok(()) })
    }));
    let dynamic_log = StdArc::clone(&dynamic_messages);
    config.dispatch_dynamic_model_event = Some(Arc::new(move |input| {
        dynamic_log
            .lock()
            .push(serde_json::to_value(&input.messages).unwrap());
        Box::pin(async { Ok(()) })
    }));
    let hidden_projection = hidden.clone();
    let counter = StdArc::clone(&projections);
    config.history_projector = Some(Arc::new(move |messages, _state| {
        counter.fetch_add(1, Ordering::SeqCst);
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.history = messages(json!([
        { "content": "first", "kind": "user", "role": "user" },
        { "content": "HIDE_FROM_CONSUMERS", "kind": "user", "role": "user" },
        { "content": "second", "role": "assistant" },
    ]));

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("third"))),
    )
    .await
    .unwrap();

    let expected_view = json!([
        { "content": "first", "kind": "user", "role": "user" },
        { "content": "second", "role": "assistant" },
        { "content": "third", "kind": "user", "role": "user" },
    ]);
    assert_eq!(*dynamic_messages.lock(), vec![expected_view.clone()]);
    assert_eq!(*step_messages.lock(), vec![expected_view.clone()]);
    assert_eq!(json!(request_messages(&model, 0)), expected_view);
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "first", "kind": "user", "role": "user" },
            { "content": "HIDE_FROM_CONSUMERS", "kind": "user", "role": "user" },
            { "content": "second", "role": "assistant" },
            { "content": "third", "kind": "user", "role": "user" },
            hello_assistant(),
        ])
    );
    assert_eq!(result.session.compaction.last_known_input_tokens, Some(123));
    assert_eq!(
        result.session.compaction.last_known_prompt_message_count,
        Some(3)
    );
    assert!(projections.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn removes_blank_text_blocks_from_persisted_history_before_the_provider_call() {
    let model = hello_reply();
    let mut session = test_session();
    session.history = messages(json!([
        { "content": " ", "role": "assistant" },
        {
            "content": [
                { "text": "", "type": "text" },
                { "text": "Previous reply", "type": "text" },
            ],
            "role": "assistant",
        },
    ]));

    ok_harness(RunMode::Conversation, &model)
        .run_step(session, Some(user_input("Continue")))
        .await
        .unwrap();

    assert_eq!(
        request_messages(&model, 0),
        vec![
            json!({ "content": [{ "text": "Previous reply", "type": "text" }], "role": "assistant" }),
            json!({ "content": "Continue", "kind": "user", "role": "user" }),
        ]
    );
}

// --- empty delivery sentinel --------------------------------------------------------------

async fn parks_without_delivery_on_a_sentinel_only_response(sentinel: &str) {
    let text = format!(" \n{sentinel}\t ");
    let collector = EventCollector::new();
    let model = ScriptedModel::new(move |_, _| Ok(reply(&text, FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        history_json(&result.session),
        json!([{ "content": "Hi", "kind": "user", "role": "user" }])
    );
    assert_eq!(model.calls(), 1);
    assert_eq!(
        event_json(&collector, "message.completed")["data"]["message"],
        JsonValue::Null
    );
}

/// eve: "parks without delivery when a terminal response is only the %s sentinel" (literal).
#[tokio::test]
async fn parks_without_delivery_when_a_terminal_response_is_only_the_literal_sentinel() {
    parks_without_delivery_on_a_sentinel_only_response(EMPTY_DELIVERY_SENTINEL).await;
}

/// eve: "parks without delivery when a terminal response is only the %s sentinel"
/// (HTML-escaped).
#[tokio::test]
async fn parks_without_delivery_when_a_terminal_response_is_only_the_html_escaped_sentinel() {
    parks_without_delivery_on_a_sentinel_only_response("&lt;eve-empty-delivery/&gt;").await;
}

/// eve: "delivers and persists explanations that quote %s" (both sentinel spellings).
#[tokio::test]
async fn delivers_and_persists_explanations_that_quote_the_sentinel() {
    for sentinel in [EMPTY_DELIVERY_SENTINEL, "&lt;eve-empty-delivery/&gt;"] {
        let message =
            format!("The pending-task instruction requires `{sentinel}` and no other text.");
        let collector = EventCollector::new();
        let reply_text = message.clone();
        let model = ScriptedModel::new(move |_, _| Ok(reply(&reply_text, FinishReason::Stop)));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert!(result.next.is_park(), "{:?}", result.next);
        assert_eq!(
            history_json(&result.session),
            json!([
                { "content": "Hi", "kind": "user", "role": "user" },
                { "content": [{ "type": "text", "text": message }], "role": "assistant" },
            ])
        );
        assert_eq!(model.calls(), 1);
        let completed = events_of(&collector, "message.completed");
        assert!(
            completed
                .iter()
                .any(|event| event["data"]["message"] == json!(message)),
            "{completed:?}"
        );
        assert!(
            !completed
                .iter()
                .any(|event| event["data"]["message"].is_null()),
            "{completed:?}"
        );
    }
}

// --- advertised tools -----------------------------------------------------------------------

#[tokio::test]
async fn keeps_executable_tools_directly_available_to_the_model() {
    let model = hello_reply();
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(test_session(), Some(user_input("Hi")))
    .await
    .unwrap();

    let names = request_tool_names(&model, 0);
    assert!(names.contains(&"add".to_string()), "{names:?}");
    assert!(!names.contains(&"Workflow".to_string()), "{names:?}");
}

// --- agent handle announcements -------------------------------------------------------------

fn parked_handle(last_status: &str) -> JsonValue {
    json!({
        "address": {
            "continuationToken": "private-token",
            "kind": "agent/local",
            "sessionId": "child-session-123456789012",
        },
        "identity": {
            "id": "ag_research:123456789012",
            "name": "research",
            "nodeId": "subagents/research",
        },
        "lastStatus": last_status,
        "phase": "parked",
    })
}

fn handles_state(handles: Vec<JsonValue>) -> Option<crate::types::SessionStateMap> {
    state(json!({ AGENT_HANDLES_STATE_KEY: { "handles": handles } }))
}

fn content_of(message: &JsonValue) -> String {
    message["content"].as_str().unwrap_or_default().to_string()
}

#[tokio::test]
async fn announces_parked_agents_as_user_role_content_before_the_user_message_outside_the_system_prompt()
 {
    let model = hello_reply();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.history_projector = Some(Arc::new(|messages, _| messages.to_vec()));
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.state = handles_state(vec![parked_handle("waiting")]);

    let result = ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    let system = system_contents(&model);
    assert_eq!(system, vec!["You are a test assistant.".to_string()]);
    let prompt = request_messages(&model, 0);
    assert!(
        prompt.iter().any(|message| message["role"] == json!("user")
            && message["kind"] == json!("context.state")
            && content_of(message).contains(
                "<agent id=\"ag_research:123456789012\" name=\"research\">waiting</agent>"
            )),
        "{prompt:?}"
    );
    assert_eq!(
        prompt.last().unwrap(),
        &json!({ "content": "Hi", "kind": "user", "role": "user" })
    );
    let announcement = &prompt[prompt.len() - 2];
    assert_eq!(announcement["kind"], json!("context.state"));
    assert_eq!(announcement["role"], json!("user"));
    assert!(content_of(announcement).contains("[Agents]"));
    assert!(
        !json!({ "system": system, "messages": prompt })
            .to_string()
            .contains("private-token")
    );
    let history = history_json(&result.session);
    assert!(
        history.as_array().unwrap().iter().any(|message| {
            message["kind"] == json!("context.state")
                && content_of(message).contains("<agent id=\"ag_research:123456789012\"")
        }),
        "{history}"
    );
}

#[tokio::test]
async fn skips_the_agents_snippet_when_no_handle_is_parked() {
    let model = hello_reply();
    let mut session = test_session();
    session.state = handles_state(vec![json!({
        "identity": {
            "id": "ag_research:123456789012",
            "name": "research",
            "nodeId": "subagents/research",
        },
        "operation": {
            "callId": "call-1",
            "id": "op-1",
            "kind": "start",
            "parentTurnId": "turn-1",
        },
        "phase": "starting",
        "target": { "continuationToken": "private-token", "kind": "agent/local" },
    })]);

    ok_harness(RunMode::Conversation, &model)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(!system_contents(&model).join("\n").contains("<agents>"));
    assert!(
        !json!(request_messages(&model, 0))
            .to_string()
            .contains("<agents>")
    );
}

#[tokio::test]
async fn keeps_a_no_input_resume_provider_valid_when_a_parked_handle_is_announced() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Done.", FinishReason::Stop)));
    let mut session = test_session();
    session.history = messages(json!([
        { "content": "Delegate this.", "kind": "user", "role": "user" },
        {
            "content": [{
                "input": { "message": "do it" },
                "toolCallId": "call-1",
                "toolName": "research",
                "type": "tool-call",
            }],
            "role": "assistant",
        },
        {
            "content": [{
                "output": { "type": "text", "value": "child answered" },
                "toolCallId": "call-1",
                "toolName": "research",
                "type": "tool-result",
            }],
            "role": "tool",
        },
    ]));
    session.state = handles_state(vec![parked_handle("child answered")]);

    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(session, None)
        .await
        .unwrap();

    let prompt = request_messages(&model, 0);
    let last = prompt.last().unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("context.state"));
    assert!(content_of(last).contains("<agent id=\"ag_research:123456789012\""));
    assert_eq!(
        prompt
            .iter()
            .filter(|message| message["role"] == json!("assistant"))
            .count(),
        1
    );
    assert!(!system_contents(&model).join("\n").contains("<agents>"));
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    let persisted = &history[history.len() - 2];
    assert_eq!(persisted["kind"], json!("context.state"));
    assert_eq!(persisted["role"], json!("user"));
    assert!(content_of(persisted).contains("[Agents]"));
}

// --- session limits -------------------------------------------------------------------------

/// eve: "fails fast after the $tokenKind limit when the session cannot request input" (the
/// input, output and model token-cost cases).
#[tokio::test]
async fn fails_fast_after_the_token_limit_when_the_session_cannot_request_input() {
    let cases = [
        (
            crate::types::SessionLimits {
                max_input_tokens_per_session: Some(12),
                ..Default::default()
            },
            json!({ "cacheReadTokens": 2, "cacheWriteTokens": 1, "costUsd": 0, "inputTokens": 12, "outputTokens": 3, "sawCost": false }),
            "SESSION_TOKEN_LIMIT_REACHED",
            json!({ "inputTokens": 12, "kind": "input", "limit": 12, "outputTokens": 3, "usedTokens": 12 }),
            "The session reached its configured input token limit.",
        ),
        (
            crate::types::SessionLimits {
                max_output_tokens_per_session: Some(3),
                ..Default::default()
            },
            json!({ "cacheReadTokens": 2, "cacheWriteTokens": 1, "costUsd": 0, "inputTokens": 7, "outputTokens": 3, "sawCost": false }),
            "SESSION_TOKEN_LIMIT_REACHED",
            json!({ "inputTokens": 7, "kind": "output", "limit": 3, "outputTokens": 3, "usedTokens": 3 }),
            "The session reached its configured output token limit.",
        ),
        (
            crate::types::SessionLimits {
                max_token_cost_usd_per_session: Some(1.5),
                ..Default::default()
            },
            json!({ "cacheReadTokens": 2, "cacheWriteTokens": 1, "costUsd": 1.51, "inputTokens": 7, "outputTokens": 3, "sawCost": true }),
            "SESSION_TOKEN_COST_LIMIT_REACHED",
            json!({ "costUsd": 1.51, "kind": "token-cost", "limitUsd": 1.5, "usedCostUsd": 1.51 }),
            "The session reached its configured model token-cost limit.",
        ),
    ];
    for (limits, totals, code, details, message) in cases {
        let collector = EventCollector::new();
        let model = hello_model();
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Task,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(
                reached_session(limits, totals),
                Some(user_input("Hi again")),
            )
            .await
            .unwrap();

        assert_eq!(model.calls(), 0, "{code}");
        let StepNext::Done(done) = &result.next else {
            panic!("expected done, got {:?}", result.next);
        };
        assert_eq!(done.output, json!(message));
        assert_eq!(done.is_error, Some(true));
        assert_eq!(
            collector.types(),
            vec![
                "session.started",
                "turn.started",
                "message.received",
                "step.started",
                "step.failed",
                "turn.failed",
                "session.failed",
            ]
        );
        let failed = event_json(&collector, "step.failed");
        assert_eq!(failed["data"]["code"], json!(code));
        assert_eq!(failed["data"]["details"], details);
        assert_eq!(failed["data"]["message"], json!(message));
    }
}

// --- authored tools named like provider tools -----------------------------------------------

#[tokio::test]
async fn preserves_a_user_authored_web_search_tool_instead_of_replacing_it_with_the_provider_tool()
{
    let model = ScriptedModel::new(|_, _| Ok(reply("result", FinishReason::Stop)));
    let mut session = session_with_model("openai/gpt-5.4", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![
        crate::types::SessionToolDefinition {
            name: "add".into(),
            description: "Adds numbers".into(),
            ..Default::default()
        },
        crate::types::SessionToolDefinition {
            name: "web_search".into(),
            description: "Custom search.".into(),
            ..Default::default()
        },
    ];
    let search = inline_tool("web_search", json!("custom search result"));

    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42")), search]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("search")))
    .await
    .unwrap();

    let request = last_request(&model);
    let search = request
        .tools
        .iter()
        .find(|tool| tool.name() == "web_search")
        .expect("web_search advertised");
    assert!(
        matches!(search, adam_model::ToolSpec::Function { .. }),
        "{search:?}"
    );
    assert!(!request.tools.iter().any(|tool| tool.name() == "Workflow"));
}

// --- scheduled task turns with background work --------------------------------------------

struct PendingExecutor {
    pending: bool,
}

impl crate::background_tools::BackgroundToolExecutor for PendingExecutor {
    fn has_pending_tasks(&self) -> bool {
        self.pending
    }
    fn execute(
        &self,
        _batch: crate::background_tools::BackgroundToolCallBatch,
        _definition: crate::background_tools::BackgroundExecutableTool,
        _options: crate::execute_tool::ToolExecuteOptions,
        _tool_input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        Box::pin(async { Ok(JsonValue::Null) })
    }
}

fn summary_schema() -> JsonObject {
    object(json!({
        "properties": { "summary": { "type": "string" } },
        "required": ["summary"],
        "type": "object",
    }))
}

fn final_output_reply(text: &str, output: JsonValue) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(tool_call("final-output-1", "final_output", output));
    parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
    parts
}

#[tokio::test]
async fn parks_a_scheduled_task_turn_while_its_launched_background_task_is_pending() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(final_output_reply(
            "Starting.",
            json!({ "summary": "Pending" }),
        ))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::keys::SCHEDULE_ID_KEY,
            "scheduled-report".into(),
        );
        ctx.set(
            &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
            StdArc::new(PendingExecutor { pending: true })
                as Arc<dyn crate::background_tools::BackgroundToolExecutor>,
        );
    });
    let mut session = test_session();
    session.output_schema = Some(summary_schema());

    let result = adam_context::scoped(
        ctx,
        harness.run_step(session, Some(user_input("Run the report"))),
    )
    .await
    .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn.map(|turn| (turn.output, turn.is_error)),
        Some((json!({ "summary": "Pending" }), None))
    );
    assert_eq!(result.session.output_schema, Some(summary_schema()));
    let types = collector.types();
    assert!(!types.contains(&"result.completed"), "{types:?}");
    assert_eq!(types.last(), Some(&"session.waiting"));
}

// --- steps that settle after tool work ------------------------------------------------------

fn weather_search_parts(narration: Option<&str>, answer: Option<&str>) -> Vec<ModelStreamPart> {
    let mut parts = narration.map(text_parts).unwrap_or_default();
    parts.push(ModelStreamPart::ToolCall {
        tool_call_id: "call-1".into(),
        tool_name: "web_search".into(),
        input: json!({ "query": "weather in ny" }),
        raw_input: "{\"query\":\"weather in ny\"}".into(),
        provider_executed: true,
        invalid: None,
        provider_metadata: None,
    });
    parts.push(ModelStreamPart::ToolResult {
        tool_call_id: "call-1".into(),
        tool_name: "web_search".into(),
        result: json!({ "temperature": "41 F" }),
        is_error: false,
    });
    if let Some(answer) = answer {
        parts.extend(text_block("t2", answer));
    }
    parts.push(finish(FinishReason::Stop, ModelUsage::default()));
    parts
}

fn weather_session() -> HarnessSession {
    let mut session = session_with_model("openai/gpt-5.4", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "web_search".into(),
        description: "Search the web".into(),
        ..Default::default()
    }];
    session
}

/// eve's mocked `ToolLoopAgent` result spans two SDK steps (the narrated tool call, then the
/// answer) and its `text` is the last step's. An adam harness step is one model call, so the
/// same turn is two harness steps: the narrated local `web_search` call continues, and the
/// task's output is the answer alone, without the earlier narration.
#[tokio::test]
async fn returns_only_the_final_assistant_reply_when_a_completed_task_step_includes_tool_work() {
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => {
                let mut parts = text_parts("I'll look that up.");
                parts.push(tool_call(
                    "call-1",
                    "web_search",
                    json!({ "query": "weather in ny" }),
                ));
                parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
                parts
            }
            _ => reply("It is 41 F in New York right now.", FinishReason::Stop),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        tool_map(vec![inline_tool(
            "web_search",
            json!({ "temperature": "41 F" }),
        )]),
        &model,
        &EventCollector::new(),
    ));

    let first = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let result = harness.run_step(first.session, None).await.unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!("It is 41 F in New York right now."));
}

/// eve's mocked step (finish reason `stop`) completes a `web_search` whose result the mock
/// supplies; an adam step only settles tool work inside one model call when the provider
/// executes it, so the search is provider-executed here. Adapted: adam keeps the
/// provider-owned call and result on the assistant message it streamed them in (eve's mock
/// splits them into an assistant call and a tool message), so the history is checked for the
/// call, the result and the final answer in that order.
#[tokio::test]
async fn parks_when_a_completed_step_also_includes_tool_calls_and_tool_results() {
    let model = ScriptedModel::new(|_, _| {
        Ok(weather_search_parts(
            None,
            Some("It is 41 F in New York right now."),
        ))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn.map(|turn| turn.output),
        Some(json!("It is 41 F in New York right now."))
    );
    let history = history_json(&result.session);
    assert_eq!(
        history[0],
        json!({ "content": "What's the weather in NY?", "kind": "user", "role": "user" })
    );
    let history = history.to_string();
    let call = history.find("\"tool-call\"").expect("call persisted");
    let tool_result = history.find("\"tool-result\"").expect("result persisted");
    let answer = history
        .find("It is 41 F in New York right now.")
        .expect("answer persisted");
    assert!(call < tool_result && tool_result < answer, "{history}");
}

#[tokio::test]
async fn continues_when_a_step_ends_on_a_tool_result_even_if_the_sdk_reports_stop() {
    let model = ScriptedModel::new(|_, _| Ok(weather_search_parts(None, None)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();

    assert!(result.next.is_continue(), "{:?}", result.next);
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    assert_eq!(
        history[0],
        json!({ "content": "What's the weather in NY?", "kind": "user", "role": "user" })
    );
    let persisted = json!(history[1..]).to_string();
    assert!(persisted.contains("\"tool-call\""), "{persisted}");
    assert!(persisted.contains("41 F"), "{persisted}");
}

#[tokio::test]
async fn normalizes_persisted_tool_call_messages_before_storing_them_on_the_session() {
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("call-1", "add", json!({ "a": 1, "b": 2 })),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Add 1 and 2")))
        .await
        .unwrap();

    let history = history_json(&result.session);
    let assistant = history
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == json!("assistant") && message["content"].is_array())
        .expect("assistant tool-call message");
    assert_eq!(
        assistant["content"][0],
        json!({
            "input": { "a": 1, "b": 2 },
            "toolCallId": "call-1",
            "toolName": "add",
            "type": "tool-call",
        })
    );
}

// --- content filter -------------------------------------------------------------------------

/// eve: "reports content-filter without retrying in %s mode (text: %j)", all four cases.
#[tokio::test]
async fn reports_content_filter_without_retrying_in_each_mode() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        for text in ["", "Alice's inventory list is"] {
            let collector = EventCollector::new();
            let model = ScriptedModel::new(move |_, _| {
                let mut parts = text_parts(text);
                parts.push(ModelStreamPart::Finish {
                    finish_reason: FinishReason::ContentFilter,
                    usage: usage(10, 0),
                    provider_metadata: Some(object(json!({
                        "gateway": { "generationId": "gen_filtered", "privateDetail": "not-for-clients" },
                    }))),
                });
                Ok(parts)
            });
            let harness = ToolLoopHarness::new(scripted_config(
                mode,
                HarnessToolMap::new(),
                &model,
                &collector,
            ));

            let result = harness
                .run_step(
                    test_session(),
                    Some(user_input("Help Alice prepare Bob's inventory list.")),
                )
                .await
                .unwrap();

            assert_eq!(model.calls(), 1, "{mode:?} {text:?}");
            let failed = event_json(&collector, "step.failed");
            assert_eq!(failed["data"]["code"], json!("MODEL_CALL_FAILED"));
            assert_eq!(
                failed["data"]["message"],
                json!("The model provider filtered this response.")
            );
            assert_eq!(
                failed["data"]["details"]["finishReason"],
                json!("content-filter")
            );
            assert_eq!(
                failed["data"]["details"]["generationId"],
                json!("gen_filtered")
            );
            assert_eq!(
                failed["data"]["details"]["semanticErrorId"],
                json!("model-response-content-filtered")
            );
            let types = collector.types();
            assert!(
                !types.iter().any(|t| matches!(
                    *t,
                    "step.completed" | "turn.completed" | "message.completed"
                )),
                "{mode:?} {text:?}: {types:?}"
            );
            assert!(
                !json!(events_of(&collector, "step.failed"))
                    .to_string()
                    .contains("not-for-clients")
            );
            if mode == RunMode::Task {
                let StepNext::Done(done) = &result.next else {
                    panic!("expected done, got {:?}", result.next);
                };
                assert_eq!(done.is_error, Some(true));
                assert!(
                    done.output
                        .as_str()
                        .unwrap_or_default()
                        .contains("filtered this response"),
                    "{:?}",
                    done.output
                );
            } else {
                assert!(result.next.is_park(), "{:?}", result.next);
                assert!(types.contains(&"session.waiting"), "{types:?}");
            }
        }
    }
}

// --- invalid tool calls ---------------------------------------------------------------------

fn invalid_call(id: &str, name: &str, raw: &str) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        input: JsonValue::Null,
        raw_input: raw.into(),
        provider_executed: false,
        invalid: Some("SyntaxError".into()),
        provider_metadata: None,
    }
}

#[tokio::test]
async fn only_emits_valid_tool_calls_when_a_step_mixes_valid_and_invalid_tool_calls() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Two tools.");
        parts.push(tool_call("call-ok", "add", json!({ "a": 1, "b": 2 })));
        parts.push(invalid_call("call-bad", "add", "{\"bad\":"));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("3"))]),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Add 1 and 2")))
        .await
        .unwrap();

    assert_eq!(
        event_json(&collector, "actions.requested")["data"],
        json!({
            "actions": [{ "callId": "call-ok", "input": { "a": 1, "b": 2 }, "kind": "tool-call", "toolName": "add" }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
    let results = events_of(&collector, "action.result");
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(
        results[0]["data"]["result"],
        json!({ "callId": "call-ok", "kind": "tool-result", "output": "3", "toolName": "add" })
    );
}

fn delegate_tool() -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        object(json!({ "type": "object" })),
    );
    tool.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    tool
}

#[tokio::test]
async fn skips_invalid_runtime_action_tool_calls_instead_of_parking_them_in_the_pending_batch() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index > 0 {
            return Ok(reply("Retrying.", FinishReason::Stop));
        }
        let mut parts = text_parts("Invoking subagent.");
        parts.push(invalid_call(
            "call-subagent-bad",
            "delegate",
            "{\"malformed",
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![delegate_tool()]),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Go")))
        .await
        .unwrap();

    assert!(
        result
            .session
            .state_value("eve.runtime.pendingActionBatch")
            .is_none()
    );
    let types = collector.types();
    assert!(!types.contains(&"actions.requested"), "{types:?}");
    assert!(!types.contains(&"turn.failed"), "{types:?}");
}

#[tokio::test]
async fn stamps_live_emission_state_onto_a_parked_coordination_batch_so_resume_is_a_continuation() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Delegating.");
        parts.push(tool_call(
            "call-subagent",
            "delegate",
            json!({ "task": "do it" }),
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![delegate_tool()]),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Go")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(
        result
            .session
            .state_value("eve.runtime.pendingCoordinationBatch")
            .is_some()
    );
    let emission = get_harness_emission_state(result.session.state.as_ref());
    assert_eq!(emission.turn_id, "turn_0");
    assert_eq!(emission.step_index, 1);
    assert!(emission.session_started);
    assert!(!crate::emission::is_harness_between_turns(&result.session));
}

// --- failed tool results --------------------------------------------------------------------

fn failing_tool(name: &str, message: &'static str) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        name,
        "A failing test tool.",
        object(json!({ "type": "object" })),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| async move { Err(adam_definitions::tool::ToolError::message(message)) },
    ));
    tool
}

/// eve's mocked stream and `toolResults` both omit the failed result, which only the response
/// messages carry; adam has a single result source (the execution itself), so the failure is
/// produced by the tool and must reach `action.result` in the same shape.
#[tokio::test]
async fn emits_failed_action_result_from_tool_response_messages_when_the_stream_and_tool_results_omit_it()
 {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Let me try that.");
        parts.push(tool_call("call-1", "add", json!({ "city": "Vienna" })));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![failing_tool("add", "Temporary E2E crash for Vienna")]),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Weather in Vienna")))
        .await
        .unwrap();

    assert_eq!(
        event_json(&collector, "action.result")["data"],
        json!({
            "error": { "code": "ACTION_RESULT_FAILED", "message": "Temporary E2E crash for Vienna" },
            "result": {
                "callId": "call-1",
                "isError": true,
                "kind": "tool-result",
                "output": "Temporary E2E crash for Vienna",
                "toolName": "add",
            },
            "sequence": 0,
            "stepIndex": 0,
            "status": "failed",
            "turnId": "turn_0",
        })
    );
}

#[tokio::test]
async fn continues_the_tool_loop_when_load_skill_fails_during_local_tool_execution() {
    const MISSING: &str =
        "No skill named \"missing-demo-skill\" at /workspace/skills/missing-demo-skill/SKILL.md.";
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call(
                "call-load-skill",
                "load_skill",
                json!({ "skill": "missing-demo-skill" }),
            ),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![failing_tool("load_skill", MISSING)]),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "load_skill".into(),
        description: "Load a skill.".into(),
        ..Default::default()
    }];

    let result = harness
        .run_step(session, Some(user_input("Use the missing demo skill.")))
        .await
        .unwrap();

    assert!(result.next.is_continue(), "{:?}", result.next);
    assert_eq!(
        event_json(&collector, "action.result")["data"],
        json!({
            "error": { "code": "ACTION_RESULT_FAILED", "message": MISSING },
            "result": {
                "callId": "call-load-skill",
                "isError": true,
                "kind": "tool-result",
                "output": MISSING,
                "toolName": "load_skill",
            },
            "sequence": 0,
            "stepIndex": 0,
            "status": "failed",
            "turnId": "turn_0",
        })
    );
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    assert_eq!(
        history[history.len() - 2..],
        [
            json!({
                "content": [{
                    "input": { "skill": "missing-demo-skill" },
                    "toolCallId": "call-load-skill",
                    "toolName": "load_skill",
                    "type": "tool-call",
                }],
                "role": "assistant",
            }),
            json!({
                "content": [{
                    "output": { "type": "error-text", "value": MISSING },
                    "toolCallId": "call-load-skill",
                    "toolName": "load_skill",
                    "type": "tool-result",
                }],
                "role": "tool",
            }),
        ]
    );
    let types = collector.types();
    assert!(!types.contains(&"turn.failed"), "{types:?}");
    assert!(!types.contains(&"session.failed"), "{types:?}");
}

// --- cancellation and transport retries -----------------------------------------------------

/// eve's stream yields an `abort` part and never settles its steps; adam's model stream has no
/// abort part, so the turn signal fires as the stream starts and the stream then never ends.
#[tokio::test]
async fn propagates_streamed_cancellation_without_waiting_for_on_step_end_or_emitting_failures() {
    let abort = CancelToken::new();
    let trigger = abort.clone();
    let model: SharedModel = StdArc::new(HangingModel {
        on_started: Box::new(move || trigger.cancel()),
    });
    let collector = EventCollector::new();
    let resolve: ResolveModelFn = Arc::new(move |_reference, _instance| {
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    });
    let mut config =
        ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolve);
    config.clock = Arc::new(TestClock);
    config.handle_event = Some(collector.emit_fn());
    config.abort = Some(abort);

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_no_failure_events(&collector);
}

/// eve's `UND_ERR_BODY_TIMEOUT` is undici's; adam's transport reports a dropped body as a
/// network error, which is the retryable class the same way.
#[tokio::test]
async fn retries_a_model_call_after_an_undici_body_timeout() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            return Err(ModelError::Network {
                provider: "eve-mock".into(),
                message: "terminated: Body Timeout Error".into(),
            });
        }
        Ok(reply("Recovered", FinishReason::Stop))
    });

    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "Hi", "kind": "user", "role": "user" },
            { "content": [{ "type": "text", "text": "Recovered" }], "role": "assistant" },
        ])
    );
}

// --- AI Gateway model-call errors -----------------------------------------------------------

/// An AI Gateway error response as adam's gateway provider surfaces it: one `ApiCall` from the
/// `gateway` provider carrying the gateway's JSON error body. eve's `@ai-sdk/gateway` wraps the
/// same response in a named `Gateway*Error` around the upstream `AI_APICallError`.
fn gateway_error(status: u16, message: &str, error_type: &str) -> ModelError {
    let body = json!({
        "error": { "message": message, "type": error_type },
        "generationId": "gen_tool_loop",
    });
    ModelError::ApiCall {
        provider: "gateway".into(),
        status,
        message: message.into(),
        body: body.to_string(),
        data: Some(body),
    }
}

/// eve: "parks the session for the recoverable AI Gateway error: $message", all three cases.
#[tokio::test]
async fn parks_the_session_for_the_recoverable_ai_gateway_error() {
    for (message, hint) in [
        (
            "AI Gateway requires a valid credit card on file to service requests.",
            "Add a valid credit card or credits",
        ),
        (
            "Model call failed: Free tier users do not have access to this model.",
            "Switch to a model available on the free tier",
        ),
        (
            "Model call failed: Free tier requests on this model are rate-limited.",
            "Wait for the free-tier limit to reset",
        ),
    ] {
        let collector = EventCollector::new();
        let model = failing_model(move || gateway_error(403, message, "invalid_request_error"));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert!(result.next.is_park(), "{message}: {:?}", result.next);
        let settled = result.settled_turn.expect("a settled turn");
        assert_eq!(settled.is_error, Some(true), "{message}");
        assert!(
            settled.output.as_str().unwrap_or_default().contains(hint),
            "{message}: {:?}",
            settled.output
        );
        let types = collector.types();
        assert!(types.contains(&"session.waiting"), "{message}: {types:?}");
        assert!(!types.contains(&"session.failed"), "{message}: {types:?}");
    }
}

#[tokio::test]
async fn parks_the_session_on_an_ambiguous_gateway_internal_server_error_400_model_call_error() {
    let collector = EventCollector::new();
    let model = failing_model(|| gateway_error(400, "Bad Request", "internal_server_error"));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
    let failed = event_json(&collector, "step.failed");
    assert_eq!(failed["data"]["code"], json!("MODEL_CALL_FAILED"));
    assert_eq!(
        failed["data"]["message"],
        json!("AI Gateway rejected the model request before the agent produced a response.")
    );
    let details = &failed["data"]["details"];
    assert_eq!(details["gatewayName"], json!("GatewayInternalServerError"));
    assert_eq!(details["gatewayType"], json!("internal_server_error"));
    assert_eq!(details["generationId"], json!("gen_tool_loop"));
    assert!(
        details["responseBodySnippet"]
            .as_str()
            .unwrap_or_default()
            .contains("internal_server_error"),
        "{details}"
    );
    assert_eq!(details["statusCode"], json!(400));
    assert_eq!(details["upstreamMessage"], json!("Bad Request"));
    assert_eq!(details["upstreamStatusCode"], json!(400));
    assert_eq!(details["upstreamType"], json!("internal_server_error"));
}

#[tokio::test]
async fn emits_the_full_terminal_failure_cascade_on_an_explicit_gateway_invalid_request_error() {
    let collector = EventCollector::new();
    let model = failing_model(|| gateway_error(400, "Bad Request", "invalid_request_error"));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!(""));
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.failed"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.waiting"), "{types:?}");
    let details = event_json(&collector, "step.failed")["data"]["details"].clone();
    assert_eq!(details["gatewayName"], json!("GatewayInvalidRequestError"));
    assert_eq!(details["gatewayType"], json!("invalid_request_error"));
    assert_eq!(details["statusCode"], json!(400));
    assert_eq!(details["upstreamType"], json!("invalid_request_error"));
}

// --- gateway routing and prompt caching -----------------------------------------------------

#[tokio::test]
async fn does_not_pin_gateway_routing_when_web_search_is_enabled() {
    let model = ScriptedModel::with_provider("gateway", |_, _| Ok(reply("ok", FinishReason::Stop)));
    let mut search = HarnessToolDefinition::new("web_search", "Web search.", object(json!({})));
    search.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        availability: Vec::new(),
        handling: Some(crate::execute_tool::PreparedToolHandling::ProviderTool {
            provider: adam_definitions::tool::WebSearchProvider::Parallel,
        }),
        presentation: None,
    });
    let mut session = session_with_model("anthropic/claude-opus-4.7", None);
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "web_search".into(),
        description: "Web search.".into(),
        ..Default::default()
    }];

    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![search]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("hi")))
    .await
    .unwrap();

    assert_eq!(
        last_request(&model).provider_options,
        Some(object(json!({ "gateway": { "caching": "auto" } })))
    );
}

#[tokio::test]
async fn preserves_the_gateway_cached_prompt_prefix_across_tool_steps_and_user_turns() {
    let model = ScriptedModel::with_provider("gateway", |_, index| {
        Ok(match index {
            0 => vec![
                tool_call("call-1", "add", json!({ "a": 1, "b": 2 })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            1 => reply("The answer is 3.", FinishReason::Stop),
            _ => reply("Confirmed.", FinishReason::Stop),
        })
    });
    let mut add = inline_tool("add", json!("3"));
    add.description = "Adds numbers".into();
    add.input_schema = object(json!({ "type": "object" }));
    let mut lookup = inline_tool("lookup", json!("saved"));
    lookup.description = "Looks up a saved result".into();
    lookup.input_schema = object(json!({ "type": "object" }));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add, lookup]),
        &model,
        &EventCollector::new(),
    ));
    let mut session = session_with_model("anthropic/claude-sonnet-4-5", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![
        crate::types::SessionToolDefinition {
            name: "add".into(),
            description: "Adds numbers".into(),
            ..Default::default()
        },
        crate::types::SessionToolDefinition {
            name: "lookup".into(),
            description: "Looks up a saved result".into(),
            ..Default::default()
        },
    ];

    let first = harness
        .run_step(session, Some(user_input("Add 1 and 2.")))
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);
    let next_turn = harness
        .run_step(second.session, Some(user_input("Can you confirm?")))
        .await
        .unwrap();
    assert!(next_turn.next.is_park(), "{:?}", next_turn.next);

    let requests = model.requests.lock().clone();
    assert_eq!(requests.len(), 3);
    let prompts: Vec<Vec<JsonValue>> = (0..3).map(|i| request_messages(&model, i)).collect();
    assert_eq!(prompts[1][..prompts[0].len()], prompts[0][..]);
    assert_eq!(prompts[2][..prompts[1].len()], prompts[1][..]);
    assert_eq!(
        prompts[0],
        vec![json!({ "content": "Add 1 and 2.", "kind": "user", "role": "user" })]
    );
    assert_eq!(prompts[1].len(), 3);
    assert_eq!(prompts[1][1]["role"], json!("assistant"));
    assert_eq!(prompts[1][2]["role"], json!("tool"));
    assert_eq!(
        prompts[2][3..],
        [
            json!({ "content": [{ "type": "text", "text": "The answer is 3." }], "role": "assistant" }),
            json!({ "content": "Can you confirm?", "kind": "user", "role": "user" }),
        ]
    );
    for request in &requests {
        assert_eq!(
            request
                .system
                .iter()
                .map(|message| message.content.clone())
                .collect::<Vec<_>>(),
            vec!["You are a test assistant.".to_string()]
        );
        assert_eq!(
            serde_json::to_value(&request.tools).unwrap(),
            serde_json::to_value(&requests[0].tools).unwrap()
        );
        assert_eq!(
            request.provider_options,
            Some(object(json!({ "gateway": { "caching": "auto" } })))
        );
    }
    assert_eq!(
        requests[0]
            .tools
            .iter()
            .map(|tool| tool.name().to_string())
            .collect::<Vec<_>>(),
        vec!["add".to_string(), "lookup".to_string()]
    );
}

// --- lifecycle resolvers ----------------------------------------------------------------------

/// eve dispatches a real `instructions/context.ts` resolver from `handleEvent`; that dispatcher
/// lives in adam-runtime (`dispatch_dynamic_instruction_event`), which adam-harness cannot
/// depend on, so the handler here does what it does for a user-role result: read the resolve
/// messages the harness prepared plus the results queued so far, then queue its own.
#[tokio::test]
async fn commits_dynamic_user_instructions_before_the_current_delivery_in_model_history() {
    use adam_context::keys::{
        DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY, PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY,
    };
    let model = ok_model();
    let snapshots: StdArc<PlMutex<Vec<Vec<String>>>> = StdArc::default();
    let log = StdArc::clone(&snapshots);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(Arc::new(move |event, messages| {
        let content = match event.event_type() {
            "session.started" => "Session context.",
            "turn.started" => "Turn context.",
            _ => return Box::pin(async { Ok(()) }),
        };
        let ctx = adam_context::current_context().expect("an active context");
        let mut guard = ctx.lock();
        let mut resolve = guard
            .get_cloned(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY)
            .unwrap_or_else(|| messages.unwrap_or_default());
        let mut pending = guard
            .get_cloned(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY)
            .unwrap_or_default();
        resolve.extend(pending.iter().cloned());
        log.lock().push(
            resolve
                .iter()
                .map(|message| serde_json::to_value(message).unwrap()["content"].to_string())
                .map(|content| content.trim_matches('"').to_string())
                .collect(),
        );
        pending.push(ModelMessage::framework_user(
            adam_protocol::UserMessageKind::ContextInstruction,
            content.to_string(),
        ));
        guard.set_virtual_context(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY, pending);
        Box::pin(async { Ok(()) })
    }));
    let hidden = ModelMessage::user_text("Hidden context.");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.history = vec![ModelMessage::user_text("Static context."), hidden];

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("Hello."))),
    )
    .await
    .unwrap();

    assert_eq!(
        *snapshots.lock(),
        vec![
            vec!["Static context.".to_string()],
            vec![
                "Static context.".to_string(),
                "Session context.".to_string()
            ],
        ]
    );
    assert_eq!(
        system_contents(&model),
        vec!["You are a test assistant.".to_string()]
    );
    assert_eq!(
        prompt_json(&model),
        vec![
            user_message("Static context."),
            framework_message("context.instruction", "Session context."),
            framework_message("context.instruction", "Turn context."),
            user_message("Hello."),
        ]
    );
    assert_eq!(
        history_json(&result.session),
        json!([
            user_message("Static context."),
            user_message("Hidden context."),
            framework_message("context.instruction", "Session context."),
            framework_message("context.instruction", "Turn context."),
            user_message("Hello."),
            { "content": [{ "type": "text", "text": "ok" }], "role": "assistant" },
        ])
    );
}

/// eve: "passes deferred input and history to turn resolvers while a session limit is open
/// (memory: false)". The `memory: true` case recalls through adam-runtime's memory lifecycle,
/// which adam-harness cannot drive (see the audit table).
#[tokio::test]
async fn passes_deferred_input_and_history_to_turn_resolvers_while_a_session_limit_is_open() {
    let model = hello_model();
    let snapshots: StdArc<PlMutex<Vec<Vec<JsonValue>>>> = StdArc::default();
    let log = StdArc::clone(&snapshots);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(Arc::new(move |event, messages| {
        if event.event_type() == "turn.started" {
            log.lock().push(
                messages
                    .unwrap_or_default()
                    .iter()
                    .map(|message| serde_json::to_value(message).unwrap())
                    .collect(),
            );
        }
        Box::pin(async { Ok(()) })
    }));
    let hidden = ModelMessage::user_text("Hidden history");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let harness = ToolLoopHarness::new(config);
    let mut session = create_limit_reached_session();
    session.history = vec![hidden];

    let first = adam_context::scoped(
        test_context(),
        harness.run_step(session, Some(user_input("Hi again"))),
    )
    .await
    .unwrap();
    let second = adam_context::scoped(
        test_context(),
        harness.run_step(
            first.session,
            Some(
                StepInput {
                    context: Some(vec!["Current context".into()]),
                    message: Some(UserContent::Text("Alice has a follow-up question.".into())),
                    ..StepInput::default()
                }
                .with_client_context(Some(vec!["Current page".into()])),
            ),
        ),
    )
    .await
    .unwrap();

    let snapshots = snapshots.lock().clone();
    assert_eq!(snapshots.len(), 2);
    assert!(snapshots[1].contains(&user_message("Hi again")));
    assert!(!snapshots[1].contains(&user_message("Hidden history")));
    assert_eq!(
        snapshots[1][snapshots[1].len() - 3..],
        [
            framework_message("context.instruction", "Current page"),
            framework_message("context.instruction", "Current context"),
            user_message("Alice has a follow-up question."),
        ]
    );
    assert!(
        !history_json(&second.session)
            .to_string()
            .contains("Alice has a follow-up question.")
    );
    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(model.calls(), 0);
}

// --- coordination and input batches in one step -----------------------------------------------

fn pending_bash_approval_session() -> HarnessSession {
    let mut session = session_with_model("anthropic/claude-opus-4.6", None);
    session.agent.system = "You are a test assistant.".into();
    crate::pending_input_batches::append_pending_input_batch(
        &session,
        None,
        None,
        vec![
            serde_json::from_value(json!({
                "action": {
                    "callId": "call-1",
                    "input": { "command": "pwd" },
                    "kind": "tool-call",
                    "toolName": "bash",
                },
                "allowFreeform": false,
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
                "prompt": "Approve tool call: bash",
                "requestId": "approval-1",
            }))
            .unwrap(),
        ],
        None,
        messages(json!([{
            "content": [
                { "input": { "command": "pwd" }, "toolCallId": "call-1", "toolName": "bash", "type": "tool-call" },
                { "approvalId": "approval-1", "toolCallId": "call-1", "type": "tool-approval-request" },
            ],
            "role": "assistant",
        }])),
    )
}

/// eve's mock hands the approved `bash` result back in the step's response messages; adam runs
/// the approved call itself, so the tool map also carries `bash`, and the gate's approval
/// request comes from an `always` policy on `add` rather than from the mocked step content.
#[tokio::test]
async fn parks_on_both_batches_when_one_step_carries_a_workflow_task_and_an_approval() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("gate-1", "add", json!({ "action": "run" })),
                tool_call("delegate-1", "delegate", json!({ "message": "probe" })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            _ => reply("Unexpected.", FinishReason::Stop),
        })
    });
    let mut add = inline_tool("add", json!("42"));
    add.approval = Some(Approval::always());
    let mut delegate = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        object(json!({ "type": "object" })),
    );
    delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![
            add,
            delegate,
            inline_tool("bash", json!("/workspace")),
        ]),
        &model,
        &collector,
    ));

    let parked = adam_context::scoped(
        test_context(),
        harness.run_step(
            pending_bash_approval_session(),
            Some(respond("approve", "approval-1")),
        ),
    )
    .await
    .unwrap();

    assert!(parked.next.is_park(), "{:?}", parked.next);
    let batch = crate::coordination::get_pending_coordination_batch(parked.session.state.as_ref())
        .expect("a coordination batch");
    let tasks = serde_json::to_value(&batch.tasks).unwrap();
    assert_eq!(tasks.as_array().unwrap().len(), 1, "{tasks}");
    assert_eq!(tasks[0]["callId"], json!("delegate-1"));
    assert_eq!(tasks[0]["kind"], json!("workflow-task"));
    assert!(crate::pending_input_batches::has_pending_input_batch(
        parked.session.state.as_ref()
    ));
    assert_eq!(events_of(&collector, "input.requested").len(), 1);
    let call_one_results = history_json(&parked.session)
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| {
            part["type"] == json!("tool-result") && part["toolCallId"] == json!("call-1")
        })
        .count();
    assert_eq!(call_one_results, 1);

    let mut running = parked.session.clone();
    let mut state = running.state.clone().unwrap_or_default();
    state.insert(
        crate::handles::store::AGENT_HANDLES_STATE_KEY.into(),
        json!({
            "handles": [{
                "address": {
                    "continuationToken": "delegate-token",
                    "kind": "agent/local",
                    "sessionId": "delegate-session",
                },
                "identity": { "id": "ag_delegate:delegate", "name": "delegate", "nodeId": "workers" },
                "operation": {
                    "callId": "delegate-1",
                    "id": "delegate-operation",
                    "kind": "start",
                    "parentTurnId": "turn_0",
                },
                "phase": "running",
            }],
        }),
    );
    running.state = Some(state);
    let input: StepInput = serde_json::from_value(json!({
        "runtimeActionResults": [{
            "callId": "delegate-1",
            "kind": "subagent-result",
            "origin": "child",
            "outcome": {
                "kind": "terminal",
                "result": { "kind": "succeeded", "output": "delegated-done" },
                "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 },
            },
            "output": "delegated-done",
            "subagentName": "delegate",
        }],
    }))
    .unwrap();

    let reparked = adam_context::scoped(test_context(), harness.run_step(running, Some(input)))
        .await
        .unwrap();

    assert!(reparked.next.is_park(), "{:?}", reparked.next);
    assert!(
        crate::coordination::get_pending_coordination_batch(reparked.session.state.as_ref())
            .is_none()
    );
    assert!(crate::pending_input_batches::has_pending_input_batch(
        reparked.session.state.as_ref()
    ));
    let tool_messages: Vec<JsonValue> = history_json(&reparked.session)
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == json!("tool"))
        .cloned()
        .collect();
    assert!(
        json!(tool_messages).to_string().contains("delegated-done"),
        "{tool_messages:?}"
    );
    assert_eq!(events_of(&collector, "subagent.completed").len(), 1);
    assert_eq!(collector.types().last(), Some(&"session.waiting"));
}

// --- compaction -------------------------------------------------------------------------------

/// eve mocks `shouldCompact`/`compactMessages` to return a summary whose tail trails with the
/// assistant answer plus the framework continuation; adam runs its real summarizer (the third
/// model call) over a long earlier reply that forces compaction, with a threshold and recent
/// window that keep the whole last turn verbatim, so the real compaction produces that tail.
#[tokio::test]
async fn compaction_appends_a_framework_continuation_when_recent_window_trails_with_assistant() {
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("call-1", "add", json!({})),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            1 => reply("The answer is 42.", FinishReason::Stop),
            2 => reply("summary", FinishReason::Stop),
            _ => reply("Sure.", FinishReason::Stop),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ));
    let mut session = test_session();
    session.history = vec![
        ModelMessage::user_text("old question"),
        ModelMessage::assistant_text("old answer ".repeat(400)),
    ];

    let first = harness
        .run_step(session, Some(user_input("add stuff")))
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    assert_eq!(
        history_json(&first.session)
            .as_array()
            .unwrap()
            .last()
            .unwrap()["role"],
        json!("tool")
    );
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(
        history_json(&second.session)
            .as_array()
            .unwrap()
            .last()
            .unwrap(),
        &json!({ "content": [{ "type": "text", "text": "The answer is 42." }], "role": "assistant" })
    );

    let mut compacting = second.session;
    compacting.compaction.threshold = 300;
    compacting.compaction.recent_window_size = 4;
    harness
        .run_step(compacting, Some(StepInput::default()))
        .await
        .unwrap();

    assert_eq!(model.calls(), 4);
    assert_eq!(
        request_messages(&model, 3).last().unwrap(),
        &framework_message("execution.continuation", "Continue.")
    );
}

// --- automatic approval decisions -------------------------------------------------------------

/// eve: "does not park on automatic $label records" (approval and denial). eve's mocked step
/// carries the AI SDK's `isAutomatic` approval request/response records; adam's approval policy
/// runs in the harness, so a policy that decides on its own (approved, or denied with a reason)
/// produces the same outcome: the step continues without an input request, announcing and
/// settling the one call.
#[tokio::test]
async fn does_not_park_on_automatic_approval_records() {
    for approved in [true, false] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(|_, _| {
            Ok(vec![
                tool_call("call-1", "bash", json!({ "command": "rm -rf /tmp/demo" })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        });
        let mut bash = inline_tool("bash", json!({ "ok": true }));
        bash.approval = Some(Approval::Policy(Arc::new(move |_| {
            Box::pin(async move {
                Ok(if approved {
                    adam_definitions::approval::ApprovalStatus::Approved { reason: None }
                } else {
                    adam_definitions::approval::ApprovalStatus::Denied {
                        reason: Some("Blocked by policy.".into()),
                    }
                })
            })
        })));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![bash]),
            &model,
            &collector,
        ));
        let mut session = test_session();
        session.agent.system = "You are a test assistant.".into();

        let result = adam_context::scoped(
            test_context(),
            harness.run_step(session, Some(user_input("Delete the temp directory."))),
        )
        .await
        .unwrap();

        assert!(result.next.is_continue(), "{approved}: {:?}", result.next);
        assert!(events_of(&collector, "input.requested").is_empty());
        assert_eq!(events_of(&collector, "actions.requested").len(), 1);
        assert_eq!(events_of(&collector, "action.result").len(), 1);
        let history = history_json(&result.session);
        let history = history.as_array().unwrap();
        assert_eq!(history[0], user_message("Delete the temp directory."));
        let last = history.last().unwrap();
        assert_eq!(last["role"], json!("tool"), "{approved}: {history:?}");
        let result_part = last["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == json!("tool-result"))
            .expect("a tool result");
        assert_eq!(result_part["toolCallId"], json!("call-1"));
        if approved {
            assert_eq!(
                result_part["output"],
                json!({ "type": "json", "value": { "ok": true } })
            );
        } else {
            assert_eq!(result_part["output"]["type"], json!("execution-denied"));
            assert_eq!(result_part["output"]["reason"], json!("Blocked by policy."));
        }
    }
}

// --- framework context across durable steps ---------------------------------------------------

fn is_summary_request(request: &ModelRequest) -> bool {
    serde_json::to_string(&request.system)
        .unwrap()
        .contains(&crate::compaction_prompt::COMPACTION_SYSTEM_PROMPT[..40])
}

/// eve: "persists framework context across durable steps ($scenario, changed: $changed)", all
/// eight cases. For the compaction scenario eve mocks `compactMessages` to drop the two earlier
/// messages; adam runs its real summarizer on the first step (a low threshold that the restored
/// session raises again), so the first prompt starts from the summary instead.
#[tokio::test]
async fn persists_framework_context_across_durable_steps() {
    const VERIFICATION_ANNOUNCEMENT: &str = "[Task state]\n{\"tasks\":[{\"name\":\"analysis\",\"status\":\"pending\",\"taskId\":\"analysis\"},{\"name\":\"verification\",\"status\":\"pending\",\"taskId\":\"verification\"}]}";
    for scenario in ["plain", "client context", "compaction", "projected history"] {
        for changed in [false, true] {
            let turn_calls = StdArc::new(AtomicUsize::new(0));
            let counter = StdArc::clone(&turn_calls);
            let summaries = StdArc::new(AtomicUsize::new(0));
            let summary_log = StdArc::clone(&summaries);
            let model = ScriptedModel::new(move |request, _| {
                if is_summary_request(request) {
                    summary_log.fetch_add(1, Ordering::SeqCst);
                    return Ok(reply("summary", FinishReason::Stop));
                }
                Ok(if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    vec![
                        tool_call("cache-call", "add", json!({ "a": 20, "b": 22 })),
                        finish(FinishReason::ToolCalls, ModelUsage::default()),
                    ]
                } else {
                    reply("ok", FinishReason::Stop)
                })
            });
            let mut config = scripted_config(
                RunMode::Conversation,
                tool_map(vec![inline_tool("add", json!("42"))]),
                &model,
                &EventCollector::new(),
            );
            if scenario == "projected history" {
                config.history_projector = Some(Arc::new(|messages, _| {
                    messages
                        .iter()
                        .filter(|message| {
                            !serde_json::to_string(message)
                                .unwrap()
                                .contains("Previous answer")
                        })
                        .cloned()
                        .collect()
                }));
            }
            let harness = ToolLoopHarness::new(config);
            let ctx = delivery_context(adam_tasks::TaskDeliveryPhase::Initiating);
            let mut initial = test_session();
            initial.history = vec![
                ModelMessage::user_text("Previous request"),
                ModelMessage::assistant_text(if scenario == "compaction" {
                    "Previous answer ".repeat(400)
                } else {
                    "Previous answer".into()
                }),
            ];
            if scenario == "compaction" {
                initial.compaction.threshold = 300;
                initial.compaction.recent_window_size = 1;
            }
            let initial = set_harness_emission_state(
                &initial,
                &HarnessEmissionState {
                    session_started: true,
                    sequence: 1,
                    step_index: 0,
                    turn_id: "turn_1".into(),
                    ..HarnessEmissionState::default()
                },
            );
            let mut input = StepInput {
                context: Some(vec!["Current channel context".into()]),
                message: Some(UserContent::Text("Add 20 and 22.".into())),
                ..StepInput::default()
            };
            if scenario == "client context" {
                input = input.with_client_context(Some(vec!["Client context".into()]));
            }

            let first = adam_context::scoped(
                ctx.clone(),
                harness.run_step(record_background_task(initial, "analysis"), Some(input)),
            )
            .await
            .unwrap();

            let label = format!("{scenario}, changed: {changed}");
            assert_eq!(
                summaries.load(Ordering::SeqCst) > 0,
                scenario == "compaction",
                "{label}"
            );
            assert!(first.next.is_continue(), "{label}: {:?}", first.next);
            let first_prompt = prompt_json(&model);
            assert!(
                history_json(&first.session)
                    .as_array()
                    .unwrap()
                    .contains(&framework_message(
                        "context.state",
                        ANALYSIS_TASK_ANNOUNCEMENT
                    )),
                "{label}"
            );
            let next_state = if changed {
                VERIFICATION_ANNOUNCEMENT
            } else {
                ANALYSIS_TASK_ANNOUNCEMENT
            };
            let serialized = adam_context::serialize_context(&ctx.lock()).unwrap();
            let next_ctx = adam_context::share(
                adam_context::deserialize_context(
                    serde_json::from_value(serde_json::to_value(serialized).unwrap()).unwrap(),
                )
                .await
                .unwrap(),
            );
            let mut restored: HarnessSession =
                serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
            restored.compaction.threshold = 100_000;
            let restored = if changed {
                record_background_task(restored, "verification")
            } else {
                restored
            };

            adam_context::scoped(next_ctx.clone(), harness.run_step(restored, None))
                .await
                .unwrap();

            let next_prompt = prompt_json(&model);
            assert_eq!(
                next_prompt[..first_prompt.len()],
                first_prompt[..],
                "{label}"
            );
            assert_eq!(
                next_prompt
                    .iter()
                    .filter(|message| message["content"] == json!(ANALYSIS_TASK_ANNOUNCEMENT))
                    .count(),
                1,
                "{label}"
            );
            assert_eq!(
                history_state(&next_ctx).and_then(|state| state.task_state),
                Some(next_state.to_string()),
                "{label}"
            );
            if changed {
                assert_eq!(
                    next_prompt.last().unwrap(),
                    &framework_message("context.state", next_state),
                    "{label}"
                );
            } else {
                assert_eq!(
                    next_prompt.last().unwrap()["role"],
                    json!("tool"),
                    "{label}"
                );
            }
        }
    }
}
