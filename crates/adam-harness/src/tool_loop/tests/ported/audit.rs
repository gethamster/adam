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
