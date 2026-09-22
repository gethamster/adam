//! Further `createToolLoopHarness` cases ported 1:1 from `harness/tool-loop.test.ts`, keeping
//! eve's titles (snake_cased). eve mocks the AI SDK `ToolLoopAgent` result; adam drives the real
//! step through [`ScriptedModel`], a [`LanguageModel`] that replays a scripted part stream per
//! call and records every request it was sent.

use super::*;
use adam_model::ModelRequest;
use adam_model::{
    FinishReason, LanguageModel, ModelError, ModelStream, ModelStreamPart, ModelUsage,
};

type Script =
    dyn Fn(&ModelRequest, usize) -> Result<Vec<ModelStreamPart>, ModelError> + Send + Sync;

/// A scripted model: `script(request, call_index)` produces the stream parts for each call.
struct ScriptedModel {
    provider: &'static str,
    script: Box<Script>,
    requests: PlMutex<Vec<ModelRequest>>,
}

impl ScriptedModel {
    fn new(
        script: impl Fn(&ModelRequest, usize) -> Result<Vec<ModelStreamPart>, ModelError>
        + Send
        + Sync
        + 'static,
    ) -> StdArc<Self> {
        Self::with_provider("eve-mock", script)
    }
    fn with_provider(
        provider: &'static str,
        script: impl Fn(&ModelRequest, usize) -> Result<Vec<ModelStreamPart>, ModelError>
        + Send
        + Sync
        + 'static,
    ) -> StdArc<Self> {
        StdArc::new(Self {
            provider,
            script: Box::new(script),
            requests: PlMutex::new(Vec::new()),
        })
    }
    fn calls(&self) -> usize {
        self.requests.lock().len()
    }
}

impl LanguageModel for ScriptedModel {
    fn provider(&self) -> &str {
        self.provider
    }
    fn model_id(&self) -> &str {
        "test-model"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let index = {
            let mut requests = self.requests.lock();
            requests.push(request.clone());
            requests.len() - 1
        };
        let parts = (self.script)(&request, index);
        Box::pin(async move {
            let parts = parts?;
            let stream: ModelStream = Box::pin(futures::stream::iter(parts.into_iter().map(Ok)));
            Ok(stream)
        })
    }
}

fn resolve_scripted(model: &StdArc<ScriptedModel>) -> ResolveModelFn {
    let model: SharedModel = model.clone();
    Arc::new(move |_reference, _instance| {
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    })
}

fn scripted_config(
    mode: RunMode,
    tools: HarnessToolMap,
    model: &StdArc<ScriptedModel>,
    collector: &StdArc<EventCollector>,
) -> ToolLoopHarnessConfig {
    let mut config = ToolLoopHarnessConfig::new(mode, tools, resolve_scripted(model));
    config.handle_event = Some(collector.emit_fn());
    config.clock = Arc::new(TestClock);
    config
}

fn usage(input: u64, output: u64) -> ModelUsage {
    ModelUsage {
        input_tokens: input,
        output_tokens: output,
        ..ModelUsage::default()
    }
}

fn finish(reason: FinishReason, usage: ModelUsage) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage,
        provider_metadata: None,
    }
}

fn text_parts(text: &str) -> Vec<ModelStreamPart> {
    if text.is_empty() {
        return Vec::new();
    }
    vec![
        ModelStreamPart::TextStart {
            id: "t".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "t".into(),
            delta: text.into(),
        },
        ModelStreamPart::TextEnd {
            id: "t".into(),
            provider_metadata: None,
        },
    ]
}

/// A text reply finishing with `reason`.
fn reply(text: &str, reason: FinishReason) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(finish(reason, ModelUsage::default()));
    parts
}

fn tool_call(id: &str, name: &str, input: JsonValue) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        raw_input: input.to_string(),
        input,
        provider_executed: false,
        invalid: None,
        provider_metadata: None,
    }
}

fn history_json(session: &HarnessSession) -> JsonValue {
    serde_json::to_value(&session.history).unwrap()
}

// --- park / continue decisions ----------------------------------------------------------------

#[tokio::test]
async fn parks_when_model_finishes_with_stop() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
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
            { "content": [{ "type": "text", "text": "Hello!" }], "role": "assistant" },
        ])
    );
}

#[tokio::test]
async fn omits_user_messages_with_no_model_visible_content() {
    let blank_messages = [
        UserContent::Text(String::new()),
        UserContent::Text(" \n\t".into()),
        serde_json::from_value(json!([{ "text": "", "type": "text" }])).unwrap(),
        serde_json::from_value(json!([{ "text": " \n\t", "type": "text" }])).unwrap(),
    ];
    for message in blank_messages {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));
        let result = harness
            .run_step(
                test_session(),
                Some(StepInput {
                    context: Some(vec!["channel context".into()]),
                    message: Some(message),
                    ..StepInput::default()
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            history_json(&result.session),
            json!([
                { "content": "channel context", "kind": "context.instruction", "role": "user" },
                { "content": [{ "type": "text", "text": "Hello!" }], "role": "assistant" },
            ])
        );
    }
}

#[tokio::test]
async fn returns_next_run_step_continue_when_model_makes_tool_calls() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Let me add those.");
        parts.push(tool_call("call-1", "add", json!({ "a": 1, "b": 2 })));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Add 1 and 2")))
        .await
        .unwrap();

    assert!(result.next.is_continue(), "{:?}", result.next);
    assert!(!result.session.history.is_empty());
    assert!(matches!(
        result.session.history.last(),
        Some(ModelMessage::Tool { .. })
    ));
}

#[tokio::test]
async fn parks_without_input_tool_continuation_on_stop() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("The result is 42.", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.history = vec![ModelMessage::user_text("prior message")];

    let result = harness.run_step(session, None).await.unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn,
        Some(SettledTurn {
            output: json!("The result is 42."),
            ..SettledTurn::default()
        })
    );
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "prior message", "kind": "user", "role": "user" },
            { "content": [{ "type": "text", "text": "The result is 42." }], "role": "assistant" },
        ])
    );
}

#[tokio::test]
async fn returns_park_next_null_when_model_finishes_with_non_stop_reason() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("I was cut off mid-", FinishReason::Length)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Tell me a story")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
}

#[tokio::test]
async fn emits_session_completed_instead_of_session_waiting_in_task_mode() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("done", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("run task")))
        .await
        .unwrap();

    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.completed",
        ]
    );
}

// --- task-mode delivery -----------------------------------------------------------------------

#[tokio::test]
async fn returns_an_empty_successful_result_when_a_task_chooses_not_to_deliver() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(reply(
            adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL,
            FinishReason::Stop,
        ))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Check for alerts.")))
        .await
        .unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!(""));
    assert_eq!(done.is_error, None);
    assert_eq!(model.calls(), 1);
    let StreamEventBody::MessageCompleted(completed) = collector.find("message.completed").unwrap()
    else {
        panic!("expected message.completed");
    };
    assert_eq!(completed.message, None);
}

#[tokio::test]
async fn fails_a_task_turn_as_an_error_when_structured_output_is_not_produced() {
    let collector = EventCollector::new();
    let model =
        ScriptedModel::new(|_, _| Ok(reply("Plain prose, no tool call.", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));

    let result = harness
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
}

#[tokio::test]
async fn treats_a_final_output_call_as_terminal_even_alongside_an_executing_tool() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("add-1", "add", json!({})),
            tool_call("final-output-1", "final_output", json!({ "title": "Done" })),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.output_schema = Some(object(json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    })));

    let result = harness
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!({ "title": "Done" }));
    assert_eq!(done.is_error, None);
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "Hi", "kind": "user", "role": "user" },
            { "content": "{\"title\":\"Done\"}", "role": "assistant" },
        ])
    );
    assert_eq!(result.session.output_schema, None);
}

#[tokio::test]
async fn parks_a_conversation_when_requested_structured_output_is_not_fulfilled() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));

    let result = harness
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn,
        Some(SettledTurn {
            is_error: Some(true),
            output: json!("The agent could not produce a result matching the requested schema."),
            ..SettledTurn::default()
        })
    );
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "step.completed",
            "step.failed",
            "turn.failed",
            "session.waiting",
        ]
    );
    let StreamEventBody::StepFailed(failed) = collector.find("step.failed").unwrap() else {
        panic!("expected step.failed");
    };
    assert_eq!(failed.code, "OUTPUT_SCHEMA_NOT_FULFILLED");
    assert_eq!(result.session.output_schema, None);
}

#[tokio::test]
async fn throws_a_distinct_content_filter_error_on_the_non_streaming_path_without_reissue() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![ModelStreamPart::Finish {
            finish_reason: FinishReason::ContentFilter,
            usage: ModelUsage::default(),
            provider_metadata: Some(object(
                json!({ "gateway": { "generationId": "gen_filtered" } }),
            )),
        }])
    });
    // No event handler: eve's non-streaming (`generate`) path.
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.handle_event = None;
    let harness = ToolLoopHarness::new(cfg);

    let error = harness
        .run_step(
            test_session(),
            Some(user_input("Help Alice prepare Bob's inventory list.")),
        )
        .await
        .unwrap_err();

    let HarnessError::ContentFiltered { generation_id } = &error else {
        panic!("expected a content-filter error, got {error:?}");
    };
    assert_eq!(generation_id.as_deref(), Some("gen_filtered"));
    assert_eq!(
        error.to_string(),
        "The model provider filtered this response."
    );
    assert_eq!(model.calls(), 1);
}

// --- usage accounting and session limits ------------------------------------------------------

#[tokio::test]
async fn accumulates_provider_reported_token_usage_and_cost_across_the_session() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Hello!");
        parts.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            // adam's `input_tokens` excludes cache reads/writes; eve's `inputTokens: 7` is the
            // total including the 2 read + 1 written.
            usage: ModelUsage {
                input_tokens: 4,
                cache_read_tokens: 2,
                cache_write_tokens: 1,
                output_tokens: 3,
                reasoning_tokens: 0,
            },
            provider_metadata: Some(object(json!({ "gateway": { "cost": "0.0123" } }))),
        });
        Ok(parts)
    });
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

    assert_eq!(
        crate::turn_tag_state::get_session_token_usage(&result.session),
        crate::turn_tag_state::TokenUsageTotals {
            cache_read_tokens: 2,
            cache_write_tokens: 1,
            cost_usd: 0.0123,
            input_tokens: 7,
            output_tokens: 3,
            saw_cost: true,
        }
    );
}

const LIMIT_REQUEST_ID: &str = "sess-test:limit:input:12";

fn reached_session(limits: crate::types::SessionLimits, totals: JsonValue) -> HarnessSession {
    let mut session = test_session();
    session.limits = Some(limits);
    let mut state = totals.clone();
    state["turnId"] = json!("turn_previous");
    state["session"] = totals;
    crate::turn_tag_state::set_turn_usage_state(&session, &serde_json::from_value(state).unwrap())
}

fn create_limit_reached_session() -> HarnessSession {
    reached_session(
        crate::types::SessionLimits {
            max_input_tokens_per_session: Some(12),
            ..Default::default()
        },
        json!({
            "cacheReadTokens": 0,
            "cacheWriteTokens": 0,
            "costUsd": 0,
            "inputTokens": 12,
            "outputTokens": 3,
            "sawCost": false,
        }),
    )
}

fn respond(option_id: &str, request_id: &str) -> StepInput {
    StepInput {
        input_responses: Some(vec![InputResponse {
            option_id: Some(option_id.into()),
            request_id: request_id.into(),
            text: None,
        }]),
        ..StepInput::default()
    }
}

fn hello_model() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Hello!");
        parts.push(finish(FinishReason::Stop, usage(7, 3)));
        Ok(parts)
    })
}

#[tokio::test]
async fn parks_on_a_deterministic_continuation_prompt_when_the_session_reaches_its_token_limit() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 0);
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(result.settled_turn, None);
    assert_eq!(
        collector.types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "input.requested",
            "turn.completed",
            "session.waiting",
        ]
    );
    let requested = serde_json::to_value(collector.find("input.requested").unwrap()).unwrap();
    let request = &requested["data"]["requests"][0];
    assert_eq!(request["requestId"], json!(LIMIT_REQUEST_ID));
    assert_eq!(request["kind"], json!("session-limit"));
    assert_eq!(request["display"], json!("confirmation"));
    assert_eq!(request["allowFreeform"], json!(false));
    // eve's `toMatchObject` ignores the options' extra `description` fields.
    let options: Vec<JsonValue> = request["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|option| json!({ "id": option["id"], "label": option["label"], "style": option["style"] }))
        .collect();
    assert_eq!(
        options,
        vec![
            json!({ "id": "continue", "label": "Approve", "style": "primary" }),
            json!({ "id": "stop", "label": "Stop", "style": "danger" }),
        ]
    );
    assert_eq!(request["action"]["callId"], json!(LIMIT_REQUEST_ID));
    assert_eq!(request["action"]["kind"], json!("tool-call"));
    assert_eq!(
        request["action"]["toolName"],
        json!("session_limit_continuation")
    );
    assert_eq!(
        request["action"]["input"],
        json!({ "kind": "input", "limit": 12, "usedTokens": 12 })
    );
}

#[tokio::test]
async fn parks_and_grants_a_fresh_model_token_cost_budget() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let reached = reached_session(
        crate::types::SessionLimits {
            max_token_cost_usd_per_session: Some(1.5),
            ..Default::default()
        },
        json!({
            "cacheReadTokens": 0,
            "cacheWriteTokens": 0,
            "costUsd": 1.51,
            "inputTokens": 12,
            "outputTokens": 3,
            "sawCost": true,
        }),
    );

    let parked = harness
        .run_step(reached, Some(user_input("Hi again")))
        .await
        .unwrap();
    let requested = serde_json::to_value(collector.find("input.requested").unwrap()).unwrap();
    let request = &requested["data"]["requests"][0];
    assert_eq!(
        request["action"]["input"],
        json!({ "kind": "token-cost", "limitUsd": 1.5, "usedCostUsd": 1.51 })
    );
    assert!(
        request["prompt"]
            .as_str()
            .unwrap()
            .contains("$1.5 model token-cost limit"),
        "{}",
        request["prompt"]
    );
    assert_eq!(
        request["requestId"],
        json!("sess-test:limit:token-cost:1.51")
    );

    let resumed = harness
        .run_step(
            parked.session,
            Some(respond("continue", "sess-test:limit:token-cost:1.51")),
        )
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert_eq!(
        crate::turn_tag_state::get_session_usage_limit_violation(&resumed.session),
        None
    );
}

#[tokio::test]
async fn grants_a_fresh_token_budget_when_the_user_continues_past_the_limit_prompt() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let parked = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 0);

    let resumed = harness
        .run_step(parked.session, Some(respond("continue", LIMIT_REQUEST_ID)))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert!(resumed.next.is_park(), "{:?}", resumed.next);
    assert_eq!(
        crate::turn_tag_state::get_session_usage_limit_violation(&resumed.session),
        None
    );
    assert!(
        resumed
            .session
            .history
            .contains(&ModelMessage::user_text("Hi again")),
        "{:?}",
        resumed.session.history
    );
    let types = collector.types();
    let resolution_index = types
        .iter()
        .position(|t| *t == "input.resolved")
        .expect("input.resolved emitted");
    let resolved = serde_json::to_value(collector.find("input.resolved").unwrap()).unwrap();
    let resolution = &resolved["data"]["resolutions"][0];
    assert_eq!(resolution["kind"], json!("session-limit"));
    assert_eq!(resolution["outcome"], json!("answered"));
    assert_eq!(resolution["requestId"], json!(LIMIT_REQUEST_ID));
    assert_eq!(resolution["response"]["optionId"], json!("continue"));
    assert!(
        types
            .iter()
            .enumerate()
            .any(|(index, t)| index > resolution_index && *t == "step.started"),
        "{types:?}"
    );
}

#[tokio::test]
async fn grants_the_budget_when_the_user_types_the_continue_option_as_plain_text() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let parked = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    let resumed = harness
        .run_step(parked.session, Some(user_input("continue")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert!(resumed.next.is_park(), "{:?}", resumed.next);
    assert_eq!(
        crate::turn_tag_state::get_session_usage_limit_violation(&resumed.session),
        None
    );
}

#[tokio::test]
async fn cancels_the_turn_when_the_user_declines_the_limit_continuation_prompt() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let parked = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    let error = harness
        .run_step(parked.session, Some(respond("stop", LIMIT_REQUEST_ID)))
        .await
        .unwrap_err();

    assert!(
        crate::turn_cancellation::is_session_limit_decline(&error),
        "{error:?}"
    );
    assert_eq!(model.calls(), 0);
    let types = collector.types();
    assert!(!types.iter().any(|t| t.ends_with(".failed")), "{types:?}");
    assert!(!types.contains(&"session.completed"), "{types:?}");
}

#[tokio::test]
async fn declines_with_the_same_cancellation_when_the_prompt_was_proxied_to_a_task_session() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut cfg = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    cfg.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(cfg);

    let parked = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    assert!(parked.next.is_park(), "{:?}", parked.next);

    let error = harness
        .run_step(parked.session, Some(respond("stop", LIMIT_REQUEST_ID)))
        .await
        .unwrap_err();

    assert!(
        crate::turn_cancellation::is_session_limit_decline(&error),
        "{error:?}"
    );
    assert_eq!(model.calls(), 0);
    assert!(
        !collector.types().iter().any(|t| t.ends_with(".failed")),
        "{:?}",
        collector.types()
    );
}

#[tokio::test]
async fn fails_a_zero_budget_task_instead_of_raising_a_continuation_that_cannot_grant_tokens() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut cfg = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    cfg.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(cfg);
    let mut session = test_session();
    session.limits = Some(crate::types::SessionLimits {
        max_input_tokens_per_session: Some(0),
        ..Default::default()
    });

    let result = harness
        .run_step(session, Some(user_input("Hi again")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 0);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert_eq!(
        done.output,
        json!("The session reached its configured input token limit.")
    );
    assert!(!collector.types().contains(&"input.requested"));
}

#[tokio::test]
async fn keeps_one_limit_prompt_pending_when_the_user_replies_without_answering_it() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let parked = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    let reparked = harness
        .run_step(parked.session, Some(user_input("also do this other thing")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 0);
    assert!(reparked.next.is_park(), "{:?}", reparked.next);
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|t| **t == "input.requested")
            .count(),
        1
    );

    let resumed = harness
        .run_step(
            reparked.session,
            Some(respond("continue", LIMIT_REQUEST_ID)),
        )
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert!(
        resumed
            .session
            .history
            .contains(&ModelMessage::user_text("also do this other thing")),
        "{:?}",
        resumed.session.history
    );
}

// --- content filtering (`tool-loop-content-filter.integration.test.ts`) -----------------------

fn filtered_parts(text: &str) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(ModelStreamPart::Finish {
        finish_reason: FinishReason::ContentFilter,
        usage: usage(10, 0),
        provider_metadata: Some(object(
            json!({ "gateway": { "generationId": "gen_filtered" } }),
        )),
    });
    parts
}

#[tokio::test]
async fn reports_a_filtered_stream_without_retry_or_successful_delivery() {
    for text in ["", "Alice's inventory list is"] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(move |_, _| Ok(filtered_parts(text)));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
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

        assert_eq!(model.calls(), 1, "{text:?}");
        assert!(result.next.is_park(), "{:?}", result.next);
        let failed =
            serde_json::to_value(collector.find("step.failed").expect("step.failed")).unwrap();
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
                "message.completed" | "step.completed" | "turn.completed"
            )),
            "{text:?}: {types:?}"
        );
        assert!(types.contains(&"session.waiting"), "{types:?}");
    }
}

#[tokio::test]
async fn rejects_a_filtered_generated_response_without_retry() {
    for text in ["", "Alice's inventory list is"] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(move |_, _| Ok(filtered_parts(text)));
        let mut cfg = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
        cfg.handle_event = None;
        let harness = ToolLoopHarness::new(cfg);

        let error = harness
            .run_step(
                test_session(),
                Some(user_input("Help Alice prepare Bob's inventory list.")),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(&error, HarnessError::ContentFiltered { generation_id } if generation_id.as_deref() == Some("gen_filtered")),
            "{text:?}: {error:?}"
        );
        assert_eq!(model.calls(), 1);
    }
}

// --- model-call failures ----------------------------------------------------------------------

fn failing_model(error: impl Fn() -> ModelError + Send + Sync + 'static) -> StdArc<ScriptedModel> {
    ScriptedModel::new(move |_, _| Err(error()))
}

fn api_error(status: u16, message: &str) -> ModelError {
    ModelError::ApiCall {
        provider: "eve-mock".into(),
        status,
        message: message.into(),
        body: String::new(),
        data: None,
    }
}

fn delegated_context() -> adam_context::SharedContext {
    let ctx = test_context();
    ctx.lock().set(
        &adam_context::keys::PARENT_SESSION_KEY,
        adam_protocol::SessionParent {
            call_id: "call-parent".into(),
            root_session_id: "session-root".into(),
            session_id: "session-parent".into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-parent".into(),
                sequence: 0,
            },
        },
    );
    ctx
}

#[tokio::test]
async fn emits_a_recoverable_failure_cascade_and_parks_the_session_on_a_non_terminal_model_call_error()
 {
    let collector = EventCollector::new();
    let model = failing_model(|| ModelError::other("Model blew up"));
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
        result.settled_turn,
        Some(SettledTurn {
            is_error: Some(true),
            output: json!("Model blew up"),
            ..SettledTurn::default()
        })
    );
    assert_eq!(result.session.output_schema, None);
    let types = collector.types();
    for expected in [
        "session.started",
        "step.failed",
        "turn.failed",
        "session.waiting",
    ] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
    let failed = serde_json::to_value(collector.find("step.failed").unwrap()).unwrap();
    assert_eq!(failed["data"]["code"], json!("MODEL_CALL_FAILED"));
    assert_eq!(failed["data"]["message"], json!("Model blew up"));
    assert!(failed["data"]["details"]["errorId"].is_string(), "{failed}");
}

#[tokio::test]
async fn rethrows_a_recoverable_task_mode_model_error_for_durable_step_retry() {
    let collector = EventCollector::new();
    let model = failing_model(|| ModelError::other("Model blew up"));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let error = harness
        .run_step(test_session(), Some(user_input("Delegated task")))
        .await
        .unwrap_err();

    assert!(error.to_string().contains("Model blew up"), "{error}");
    let types = collector.types();
    for absent in [
        "step.failed",
        "turn.failed",
        "session.failed",
        "session.waiting",
    ] {
        assert!(!types.contains(&absent), "{absent}: {types:?}");
    }
}

#[tokio::test]
async fn emits_the_full_terminal_failure_cascade_on_a_structural_4xx_model_call_error() {
    let collector = EventCollector::new();
    let model = failing_model(|| api_error(401, "invalid api key"));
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
    assert_eq!(done.is_error, None);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.failed"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.waiting"), "{types:?}");
}

async fn assert_terminal_error_reaches_delegated_caller(mode: RunMode, message: &str) {
    let collector = EventCollector::new();
    let model =
        failing_model(|| api_error(404, "No endpoints found for anthropic/claude-3.5-haiku"));
    let harness = ToolLoopHarness::new(scripted_config(
        mode,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = adam_context::scoped(
        delegated_context(),
        harness.run_step(test_session(), Some(user_input(message))),
    )
    .await
    .unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert!(
        done.output
            .as_str()
            .unwrap_or_default()
            .contains("No endpoints found for anthropic/claude-3.5-haiku"),
        "{:?}",
        done.output
    );
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.failed"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
}

#[tokio::test]
async fn surfaces_a_terminal_model_call_error_to_the_parent_as_a_failed_task_result() {
    assert_terminal_error_reaches_delegated_caller(RunMode::Task, "Delegated task").await;
}

#[tokio::test]
async fn surfaces_a_terminal_model_call_error_to_a_delegated_conversation_caller() {
    assert_terminal_error_reaches_delegated_caller(RunMode::Conversation, "Delegated turn").await;
}

#[tokio::test]
async fn does_not_start_a_model_call_when_the_turn_signal_is_already_aborted() {
    let collector = EventCollector::new();
    let model = hello_model();
    let abort = CancelToken::new();
    abort.cancel();
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.abort = Some(abort);
    let harness = ToolLoopHarness::new(cfg);

    let error = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_eq!(model.calls(), 0);
}

#[tokio::test]
async fn does_not_retry_or_recover_a_model_call_once_the_turn_signal_has_aborted() {
    let collector = EventCollector::new();
    let abort = CancelToken::new();
    let trigger = abort.clone();
    let model = ScriptedModel::new(move |_, _| {
        trigger.cancel();
        Err(ModelError::Network {
            provider: "eve-mock".into(),
            message: "socket hang up".into(),
        })
    });
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.abort = Some(abort);
    let harness = ToolLoopHarness::new(cfg);

    let error = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_eq!(model.calls(), 1);
    let types = collector.types();
    for absent in ["step.failed", "turn.failed", "session.failed"] {
        assert!(!types.contains(&absent), "{absent}: {types:?}");
    }
}

// --- empty model response recovery ------------------------------------------------------------

fn empty_then_success(first: Vec<ModelStreamPart>) -> StdArc<ScriptedModel> {
    ScriptedModel::new(move |_, index| {
        Ok(if index == 0 {
            first.clone()
        } else {
            reply("Here is your answer.", FinishReason::Stop)
        })
    })
}

fn answer_message() -> JsonValue {
    json!({ "content": [{ "type": "text", "text": "Here is your answer." }], "role": "assistant" })
}

#[tokio::test]
async fn reissues_an_empty_other_response_once_within_the_same_step_and_recovers() {
    let collector = EventCollector::new();
    let model = empty_then_success(reply("", FinishReason::Other));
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
    assert_eq!(model.calls(), 2);
    let history = history_json(&result.session);
    assert!(
        history.as_array().unwrap().contains(&answer_message()),
        "{history}"
    );
    let types = collector.types();
    assert!(!types.contains(&"turn.failed"), "{types:?}");
    assert_eq!(types.iter().filter(|t| **t == "step.started").count(), 1);
    assert_eq!(types.iter().filter(|t| **t == "step.completed").count(), 1);

    // The reissue appends the wire-only nudge as the trailing message and keeps it out of history.
    let retry = model.requests.lock()[1].clone();
    let last = serde_json::to_value(retry.messages.last().unwrap()).unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("execution.retry"));
    let nudge = last["content"].to_string();
    assert!(nudge.contains("was not delivered"), "{nudge}");
    assert!(
        !nudge.contains(adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL),
        "{nudge}"
    );
    assert!(
        !history.to_string().contains("was not delivered"),
        "{history}"
    );
}

#[tokio::test]
async fn reissues_a_blank_stop_response_instead_of_treating_it_as_intentional_silence() {
    let collector = EventCollector::new();
    let model = empty_then_success(reply(" \n", FinishReason::Stop));
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.handle_event = None;
    let harness = ToolLoopHarness::new(cfg);

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 2);
    assert!(
        history_json(&result.session)
            .as_array()
            .unwrap()
            .contains(&answer_message())
    );
}

#[tokio::test]
async fn surfaces_a_recoverable_failure_when_the_reissue_also_comes_back_empty() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("", FinishReason::Other)));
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

    assert_eq!(model.calls(), 2);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    let failed = serde_json::to_value(collector.find("step.failed").unwrap()).unwrap();
    assert!(
        failed["data"]["message"]
            .as_str()
            .unwrap()
            .contains("did not return a response"),
        "{failed}"
    );
}

#[tokio::test]
async fn fails_a_task_run_terminally_when_the_reissue_also_comes_back_empty() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("", FinishReason::Other)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert!(
        done.output
            .as_str()
            .unwrap_or_default()
            .contains("did not return a response"),
        "{:?}",
        done.output
    );
    let types = collector.types();
    assert!(!types.contains(&"session.waiting"), "{types:?}");
    assert!(types.contains(&"step.failed"), "{types:?}");
    assert!(types.contains(&"session.failed"), "{types:?}");
}

// --- invalid tool calls -----------------------------------------------------------------------

fn event_json(collector: &EventCollector, event_type: &str) -> JsonValue {
    serde_json::to_value(
        collector
            .find(event_type)
            .unwrap_or_else(|| panic!("{event_type} not emitted: {:?}", collector.types())),
    )
    .unwrap()
}

#[tokio::test]
async fn skips_ai_sdk_marked_invalid_tool_calls_so_a_malformed_json_payload_does_not_crash_the_harness()
 {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index > 0 {
            return Ok(reply("Fixed.", FinishReason::Stop));
        }
        let mut parts = text_parts("Let me finalize that.");
        parts.push(ModelStreamPart::ToolCall {
            tool_call_id: "call-bad".into(),
            tool_name: "add".into(),
            input: JsonValue::Null,
            raw_input: "{\"answer\": \"...\", \"keyObservations\": \n- bullet".into(),
            provider_executed: false,
            invalid: Some("SyntaxError: Unexpected token in JSON".into()),
            provider_metadata: None,
        });
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Do it")))
        .await
        .expect("a malformed tool call must not crash the step");

    let types = collector.types();
    assert!(!types.contains(&"actions.requested"), "{types:?}");
    assert!(!types.contains(&"action.result"), "{types:?}");
    assert!(!types.contains(&"turn.failed"), "{types:?}");
    assert_eq!(
        event_json(&collector, "step.completed")["data"]["finishReason"],
        json!("tool-calls")
    );
}

#[tokio::test]
async fn feeds_non_object_tool_call_input_back_to_the_model_as_a_failed_tool_result() {
    let invalid_input = "\"not an object\"";
    let error_message = "Failed to parse tool-call arguments for \"add\" (call-bad): Expected a JSON-serializable object.";
    let collector = EventCollector::new();
    let model = ScriptedModel::new(move |_, index| {
        if index > 0 {
            return Ok(reply(
                "I'll use object arguments next time.",
                FinishReason::Stop,
            ));
        }
        Ok(vec![
            ModelStreamPart::ToolCall {
                tool_call_id: "call-bad".into(),
                tool_name: "add".into(),
                input: json!(invalid_input),
                raw_input: invalid_input.into(),
                provider_executed: false,
                invalid: None,
                provider_metadata: None,
            },
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    // An unconstrained schema lets the non-object input past SDK validation, as in eve's mock.
    let mut add = inline_tool("add", json!("42"));
    add.input_schema = JsonObject::new();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add]),
        &model,
        &collector,
    ));

    let first = harness
        .run_step(test_session(), Some(user_input("Add these")))
        .await
        .unwrap();

    assert!(first.next.is_continue(), "{:?}", first.next);
    let history = history_json(&first.session);
    assert_eq!(
        history,
        json!([
            { "content": "Add these", "kind": "user", "role": "user" },
            {
                // AI SDK `toResponseMessages` replays an invalid call's non-object input as
                // `{}`; eve's mock skips the SDK and keeps the raw string.
                "content": [{
                    "input": {},
                    "toolCallId": "call-bad",
                    "toolName": "add",
                    "type": "tool-call",
                }],
                "role": "assistant",
            },
            {
                "content": [{
                    "output": { "type": "error-text", "value": error_message },
                    "toolCallId": "call-bad",
                    "toolName": "add",
                    "type": "tool-result",
                }],
                "role": "tool",
            },
        ])
    );

    harness.run_step(first.session.clone(), None).await.unwrap();
    let second = model.requests.lock()[1].clone();
    assert_eq!(
        serde_json::to_value(&second.messages).unwrap(),
        history,
        "the next call replays the committed history"
    );
}

// --- streamed deltas and step accounting ------------------------------------------------------

#[tokio::test]
async fn emits_reasoning_completed_when_reasoning_text_is_available() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = vec![
            ModelStreamPart::ReasoningStart {
                id: "r".into(),
                provider_metadata: None,
            },
            ModelStreamPart::ReasoningDelta {
                id: "r".into(),
                delta: "Need to check the known constraints first.".into(),
            },
            ModelStreamPart::ReasoningEnd {
                id: "r".into(),
                provider_metadata: None,
            },
        ];
        parts.extend(reply("Answer ready.", FinishReason::Stop));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(
        collector.types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "reasoning.appended",
            "reasoning.completed",
            "message.appended",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    assert_eq!(
        event_json(&collector, "reasoning.appended")["data"],
        json!({
            "reasoningDelta": "Need to check the known constraints first.",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
    assert_eq!(
        event_json(&collector, "reasoning.completed")["data"],
        json!({
            "reasoning": "Need to check the known constraints first.",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
    assert_eq!(
        event_json(&collector, "message.appended")["data"],
        json!({
            "messageDelta": "Answer ready.",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
}

#[tokio::test]
async fn emits_message_appended_deltas_while_preserving_message_completed_for_completed_only_consumers()
 {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            ModelStreamPart::TextStart {
                id: "text-1".into(),
                provider_metadata: None,
            },
            ModelStreamPart::TextDelta {
                id: "text-1".into(),
                delta: "Hello".into(),
            },
            ModelStreamPart::TextDelta {
                id: "text-1".into(),
                delta: " there.".into(),
            },
            ModelStreamPart::TextEnd {
                id: "text-1".into(),
                provider_metadata: None,
            },
            finish(FinishReason::Stop, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(
        collector.types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.appended",
            "message.appended",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    let appended: Vec<JsonValue> = collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "message.appended")
        .map(|event| serde_json::to_value(event).unwrap()["data"].clone())
        .collect();
    assert_eq!(
        appended,
        vec![
            json!({ "messageDelta": "Hello", "sequence": 0, "stepIndex": 0, "turnId": "turn_0" }),
            json!({ "messageDelta": " there.", "sequence": 0, "stepIndex": 0, "turnId": "turn_0" }),
        ]
    );
    assert_eq!(
        event_json(&collector, "message.completed")["data"],
        json!({
            "finishReason": "stop",
            "message": "Hello there.",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
}

#[tokio::test]
async fn stores_the_exact_input_token_count_from_the_completed_model_step() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Hello!");
        parts.push(finish(FinishReason::Stop, usage(321, 0)));
        Ok(parts)
    });
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.handle_event = None;
    let harness = ToolLoopHarness::new(cfg);

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(result.session.compaction.last_known_input_tokens, Some(321));
    assert_eq!(
        result.session.compaction.last_known_prompt_message_count,
        Some(1)
    );
}

#[tokio::test]
async fn step_completed_event_includes_usage_and_cache_stats() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("done");
        parts.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: ModelUsage {
                input_tokens: 0,
                cache_read_tokens: 800,
                cache_write_tokens: 200,
                output_tokens: 50,
                reasoning_tokens: 0,
            },
            provider_metadata: Some(object(json!({
                "gateway": { "cost": "0.0123", "generationId": "gen_test_gateway" },
            }))),
        });
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("hi")))
        .await
        .unwrap();

    let completed = event_json(&collector, "step.completed");
    assert_eq!(
        completed["data"]["usage"],
        json!({
            "costUsd": 0.0123,
            "inputTokens": 1000,
            "outputTokens": 50,
            "cacheReadTokens": 800,
            "cacheWriteTokens": 200,
        })
    );
    assert_eq!(
        completed["data"]["providerMetadata"],
        json!({ "gateway": { "generationId": "gen_test_gateway" } })
    );
}

#[tokio::test]
async fn step_completed_event_omits_usage_when_the_model_reports_none() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(reply("done", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("hi")))
        .await
        .unwrap();

    let completed = event_json(&collector, "step.completed");
    assert!(completed["data"].get("usage").is_none(), "{completed}");
}

#[tokio::test]
async fn step_completed_event_includes_gateway_cost_when_tokens_are_absent() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("done");
        parts.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: ModelUsage::default(),
            provider_metadata: Some(object(json!({
                "gateway": { "cost": 0.0042, "generationId": "gen_cost_only" },
            }))),
        });
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("hi")))
        .await
        .unwrap();

    let completed = event_json(&collector, "step.completed");
    assert_eq!(completed["data"]["usage"], json!({ "costUsd": 0.0042 }));
    assert_eq!(
        completed["data"]["providerMetadata"],
        json!({ "gateway": { "generationId": "gen_cost_only" } })
    );
}

// --- step hooks (`harness/step-hooks.test.ts`) ------------------------------------------------

/// eve: "emits step.started from onStepStart, not prepareStep". adam has no separate
/// `prepareStep`/`onStepStart` hooks; the observable contract is that `step.started` carries the
/// resolved model id and the emission coordinates, and fires before the model is called.
#[tokio::test]
async fn emits_step_started_from_on_step_start_not_prepare_step() {
    let collector = EventCollector::new();
    let seen = StdArc::new(PlMutex::new(Vec::new()));
    let seen_by_model = StdArc::clone(&seen);
    let observer = StdArc::clone(&collector);
    let model = ScriptedModel::new(move |_, _| {
        *seen_by_model.lock() = observer.types();
        Ok(reply("Hello!", FinishReason::Stop))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("hello")))
        .await
        .unwrap();

    assert_eq!(
        event_json(&collector, "step.started")["data"],
        json!({ "modelId": "test-model", "sequence": 0, "stepIndex": 0, "turnId": "turn_0" })
    );
    assert_eq!(seen.lock().last().copied(), Some("step.started"));
}

// --- compaction -------------------------------------------------------------------------------

fn compacting_session() -> HarnessSession {
    let mut session = test_session();
    session.compaction.threshold = 1;
    session.compaction.recent_window_size = 1;
    session.history = vec![
        ModelMessage::user_text("old message"),
        ModelMessage::assistant_text("old reply"),
    ];
    session
}

/// Call 0 is the compaction summarizer; later calls answer the turn.
fn summarizing_model(answer: &'static str) -> StdArc<ScriptedModel> {
    ScriptedModel::new(move |_, index| {
        Ok(if index == 0 {
            reply("summary", FinishReason::Stop)
        } else {
            reply(answer, FinishReason::Stop)
        })
    })
}

#[tokio::test]
async fn emits_compaction_requested_and_compaction_completed_when_compaction_triggers() {
    let collector = EventCollector::new();
    let model = summarizing_model("Got it.");
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    harness
        .run_step(compacting_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "compaction.requested",
            "compaction.completed",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    let requested = event_json(&collector, "compaction.requested")["data"].clone();
    // eve: `formatLanguageModelGatewayId(compaction.model)`, i.e. `provider/modelId`.
    assert_eq!(requested["modelId"], json!("eve-mock/test-model"));
    assert_eq!(requested["sequence"], json!(0));
    assert_eq!(requested["sessionId"], json!("sess-test"));
    assert_eq!(requested["turnId"], json!("turn_0"));
    assert!(requested["usageInputTokens"].is_u64(), "{requested}");
    assert_eq!(
        event_json(&collector, "compaction.completed")["data"],
        json!({
            "modelId": "eve-mock/test-model",
            "sequence": 0,
            "sessionId": "sess-test",
            "turnId": "turn_0",
        })
    );
}

#[tokio::test]
async fn invokes_on_compaction_callback_after_compaction() {
    let collector = EventCollector::new();
    let model = summarizing_model("Resuming.");
    let calls = StdArc::new(PlMutex::new(0u32));
    let counter = StdArc::clone(&calls);
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.handle_event = None;
    cfg.on_compaction = Some(Arc::new(move || {
        *counter.lock() += 1;
        vec![ModelMessage::framework_user(
            adam_protocol::UserMessageKind::ContextState,
            "[State preserved]",
        )]
    }));
    let harness = ToolLoopHarness::new(cfg);

    let result = harness
        .run_step(compacting_session(), Some(user_input("Continue")))
        .await
        .unwrap();

    assert_eq!(*calls.lock(), 1);
    let history = history_json(&result.session);
    let state_index = history
        .as_array()
        .unwrap()
        .iter()
        .position(|m| m["kind"] == json!("context.state"))
        .unwrap_or_else(|| panic!("no preserved state in {history}"));
    assert_eq!(history[state_index]["content"], json!("[State preserved]"));
    assert_eq!(
        history.as_array().unwrap().last().unwrap()["content"],
        json!([{ "type": "text", "text": "Resuming." }])
    );
}

#[tokio::test]
async fn does_not_call_on_compaction_when_compaction_does_not_trigger() {
    let collector = EventCollector::new();
    let model = hello_model();
    let calls = StdArc::new(PlMutex::new(0u32));
    let counter = StdArc::clone(&calls);
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.on_compaction = Some(Arc::new(move || {
        *counter.lock() += 1;
        Vec::new()
    }));
    let harness = ToolLoopHarness::new(cfg);

    harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(*calls.lock(), 0);
}

// --- ordered emission -------------------------------------------------------------------------

fn text_block(id: &str, text: &str) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: id.into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: id.into(),
            delta: text.into(),
        },
        ModelStreamPart::TextEnd {
            id: id.into(),
            provider_metadata: None,
        },
    ]
}

/// eve's "emits stream content before step actions" mocks a step whose provider search appears
/// only in the response messages, never on the stream; adam has no such split (every part is
/// streamed), so that case is unrepresentable. This is its real-stream sibling.
#[tokio::test]
async fn emits_assistant_tool_events_in_response_order_when_a_step_completes_after_tool_work() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_block("t1", "I'll search for that.");
        parts.extend([
            ModelStreamPart::ToolCall {
                tool_call_id: "call-1".into(),
                tool_name: "web_search".into(),
                input: json!({ "query": "answer to everything" }),
                raw_input: "{\"query\":\"answer to everything\"}".into(),
                provider_executed: true,
                invalid: None,
                provider_metadata: None,
            },
            ModelStreamPart::ToolResult {
                tool_call_id: "call-1".into(),
                tool_name: "web_search".into(),
                result: json!("42"),
                is_error: false,
            },
        ]);
        parts.extend(text_block("t2", "The answer is 42."));
        parts.push(finish(FinishReason::Stop, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Search for the answer")))
        .await
        .unwrap();
    assert!(result.next.is_park(), "{:?}", result.next);
    // The assistant message keeps the stream's text/tool interleaving.
    let kinds: Vec<JsonValue> = history_json(&result.session)[1]["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| part["type"].clone())
        .collect();
    assert_eq!(
        kinds,
        vec![
            json!("text"),
            json!("tool-call"),
            json!("tool-result"),
            json!("text")
        ]
    );

    assert_eq!(
        collector.compatibility_types(),
        vec![
            "session.started",
            "turn.started",
            "message.received",
            "step.started",
            "message.completed",
            "actions.requested",
            "action.result",
            "message.completed",
            "step.completed",
            "turn.completed",
            "session.waiting",
        ]
    );
    let completed: Vec<JsonValue> = collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == "message.completed")
        .map(|event| serde_json::to_value(event).unwrap()["data"].clone())
        .collect();
    assert_eq!(
        completed,
        vec![
            json!({
                "finishReason": "tool-calls",
                "message": "I'll search for that.",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_0",
            }),
            json!({
                "finishReason": "stop",
                "message": "The answer is 42.",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_0",
            }),
        ]
    );
}

// --- gateway app attribution headers ----------------------------------------------------------

async fn first_request_headers(
    provider: &'static str,
    identity: bool,
) -> std::collections::BTreeMap<String, String> {
    let collector = EventCollector::new();
    let model = ScriptedModel::with_provider(provider, |_, _| Ok(reply("hi", FinishReason::Stop)));
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.handle_event = None;
    if identity {
        cfg.runtime_identity = Some(adam_protocol::RuntimeIdentity {
            agent_id: "my-agent".into(),
            agent_name: Some("My Agent".into()),
            eve_version: "0.0.0".into(),
            build: None,
        });
    }
    let harness = ToolLoopHarness::new(cfg);
    harness
        .run_step(test_session(), Some(user_input("hi")))
        .await
        .unwrap();
    model.requests.lock()[0].headers.clone()
}

#[tokio::test]
async fn does_not_set_attribution_headers_for_non_gateway_model_objects() {
    let headers = first_request_headers("anthropic.messages", true).await;

    assert!(headers.is_empty(), "{headers:?}");
}

/// Also `internal/gateway.test.ts`'s "returns the eve user-agent for gateway model instances".
#[tokio::test]
async fn sets_the_eve_user_agent_for_explicit_gateway_model_objects() {
    let headers = first_request_headers("gateway", false).await;

    assert_eq!(headers.len(), 1, "{headers:?}");
    let user_agent = &headers["user-agent"];
    assert!(
        user_agent.starts_with("eve/") && user_agent.len() > 4,
        "{user_agent}"
    );
}

// --- appendMissingToolResultMessages ----------------------------------------------------------

fn messages(value: JsonValue) -> Vec<ModelMessage> {
    serde_json::from_value(value).unwrap()
}

fn tool_parts(value: JsonValue) -> Vec<ToolContentPart> {
    serde_json::from_value(value).unwrap()
}

fn search_result() -> JsonValue {
    json!({
        "type": "tool-result",
        "toolCallId": "toolu_1",
        "toolName": "web_search",
        "output": { "type": "json", "value": { "winner": "OKC" } },
    })
}

#[test]
fn skips_synthesized_results_for_provider_executed_calls_already_answered_inline() {
    let mut inline_result = search_result();
    inline_result["providerExecuted"] = json!(true);
    let assistant = json!({
        "role": "assistant",
        "content": [
            {
                "type": "tool-call",
                "toolCallId": "toolu_1",
                "toolName": "web_search",
                "input": { "query": "2025 NBA Finals" },
                "providerExecuted": true,
            },
            inline_result,
        ],
    });
    let result = append_missing_tool_result_messages(
        &tool_parts(json!([{
            "type": "tool-result",
            "toolCallId": "toolu_1",
            "toolName": "web_search",
            "output": { "type": "error-text", "value": "Failed to parse tool-call arguments" },
        }])),
        &messages(json!([assistant.clone()])),
    );
    assert_eq!(result, messages(json!([assistant])));
}

#[test]
fn still_backfills_calls_with_no_result_anywhere() {
    let assistant = json!({
        "role": "assistant",
        "content": [{ "type": "tool-call", "toolCallId": "toolu_2", "toolName": "web_search", "input": {} }],
    });
    let backfill = json!({
        "type": "tool-result",
        "toolCallId": "toolu_2",
        "toolName": "web_search",
        "output": { "type": "error-text", "value": "invalid input" },
    });
    let result = append_missing_tool_result_messages(
        &tool_parts(json!([backfill.clone()])),
        &messages(json!([assistant.clone()])),
    );
    assert_eq!(
        result,
        messages(json!([assistant, { "role": "tool", "content": [backfill] }]))
    );
}

#[test]
fn dedupes_against_results_already_in_tool_messages() {
    let tool_message = json!({ "role": "tool", "content": [search_result()] });
    let result = append_missing_tool_result_messages(
        &tool_parts(json!([search_result()])),
        &messages(json!([tool_message.clone()])),
    );
    assert_eq!(result, messages(json!([tool_message])));
}

// --- boundary event failures ------------------------------------------------------------------

type EmitHook = dyn Fn(&StreamEventBody) -> HarnessResult<()> + Send + Sync;

/// An emit function that records every event, then lets `hook` reject it.
fn hooked_emit(
    collector: &StdArc<EventCollector>,
    hook: impl Fn(&StreamEventBody) -> HarnessResult<()> + Send + Sync + 'static,
) -> HandleEventFn {
    let collector = StdArc::clone(collector);
    let hook: StdArc<EmitHook> = StdArc::new(hook);
    Arc::new(move |event, _messages| {
        let collector = StdArc::clone(&collector);
        let hook = StdArc::clone(&hook);
        Box::pin(async move {
            let verdict = hook(&event);
            collector.events.lock().push(event);
            verdict
        })
    })
}

fn boundary_denied(message: &str) -> HarnessError {
    HarnessError::boundary_hook(HarnessError::message(message))
}

fn events_of(collector: &EventCollector, event_type: &str) -> Vec<JsonValue> {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == event_type)
        .map(|event| serde_json::to_value(event).unwrap())
        .collect()
}

async fn parks_a_failed_boundary_and_accepts_the_next_turn(boundary: &'static str) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let collector = EventCollector::new();
    let denied = StdArc::new(AtomicBool::new(true));
    let model = ScriptedModel::new(|_, _| Ok(reply("recovered", FinishReason::Stop)));
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let gate = StdArc::clone(&denied);
    config.handle_event = Some(hooked_emit(&collector, move |event| {
        if gate.load(Ordering::SeqCst) && event.event_type() == boundary {
            return Err(boundary_denied("admission denied"));
        }
        Ok(())
    }));
    let harness = ToolLoopHarness::new(config);
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));

    let result = harness
        .run_step(session, Some(user_input("Denied request")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn,
        Some(SettledTurn {
            output: json!("admission denied"),
            is_error: Some(true),
            usage: None,
        })
    );
    assert_eq!(result.session.output_schema, None);
    assert_eq!(model.calls(), 0);
    let failed = events_of(&collector, "turn.failed");
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["data"]["turnId"], json!("turn_0"));
    assert_eq!(failed[0]["data"]["sequence"], json!(0));
    assert_eq!(failed[0]["data"]["code"], json!("EVENT_HANDLER_FAILED"));
    let types = collector.types();
    assert!(types.contains(&"session.waiting"), "{types:?}");
    assert!(!types.contains(&"session.failed"), "{types:?}");
    assert_eq!(
        get_harness_emission_state(result.session.state.as_ref()),
        HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 0,
            turn_id: String::new(),
        }
    );

    denied.store(false, Ordering::SeqCst);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
    let recovered = harness
        .run_step(restored, Some(user_input("Try again")))
        .await
        .unwrap();
    assert!(recovered.next.is_park(), "{:?}", recovered.next);
    let completed = events_of(&collector, "turn.completed");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["turnId"], json!("turn_1"));
    assert_eq!(completed[0]["data"]["sequence"], json!(1));
    assert_eq!(events_of(&collector, "session.started").len(), 1);
}

#[tokio::test]
async fn parks_a_failed_turn_started_and_accepts_the_next_turn() {
    parks_a_failed_boundary_and_accepts_the_next_turn("turn.started").await;
}

#[tokio::test]
async fn parks_a_failed_step_started_and_accepts_the_next_turn() {
    parks_a_failed_boundary_and_accepts_the_next_turn("step.started").await;
}

#[tokio::test]
async fn fails_the_current_later_step_without_invoking_another_model() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |event| {
        if event.event_type() == "step.started" {
            return Err(boundary_denied("step budget exhausted"));
        }
        Ok(())
    }));
    let session = set_harness_emission_state(
        &test_session(),
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 2,
            step_index: 3,
            turn_id: "turn_2".into(),
        },
    );

    let result = ToolLoopHarness::new(config)
        .run_step(session, None)
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    let second = serde_json::to_value(&collector.events.lock()[1]).unwrap();
    assert_eq!(second["type"], json!("step.failed"));
    assert_eq!(second["data"]["stepIndex"], json!(3));
    assert_eq!(second["data"]["turnId"], json!("turn_2"));
    assert_eq!(model.calls(), 0);
}

#[tokio::test]
async fn lets_a_failed_failure_handler_escalate() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |event| match event.event_type() {
        "turn.started" => Err(boundary_denied("admission denied")),
        "turn.failed" => Err(HarnessError::message("failure handler failed")),
        _ => Ok(()),
    }));

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("failure handler failed"),
        "{error}"
    );
}

#[tokio::test]
async fn keeps_task_failures_terminal() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    config.handle_event = Some(hooked_emit(&collector, |event| {
        if event.event_type() == "turn.started" {
            return Err(boundary_denied("task denied"));
        }
        Ok(())
    }));

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("task denied"), "{error}");
    assert!(!collector.types().contains(&"session.waiting"));
}

#[tokio::test]
async fn keeps_runtime_preamble_failures_terminal() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |event| {
        if event.event_type() == "turn.started" {
            return Err(HarnessError::message("memory recall failed"));
        }
        Ok(())
    }));

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, HarnessError::Message(message) if message == "memory recall failed"),
        "{error:?}"
    );
}

#[tokio::test]
async fn preserves_explicit_cancellation_from_a_boundary_handler() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |_| Err(HarnessError::turn_cancelled())));

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();
    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
}
