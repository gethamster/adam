//! Further `createToolLoopHarness` cases ported 1:1 from `harness/tool-loop.test.ts`, keeping
//! eve's titles (snake_cased). eve mocks the AI SDK `ToolLoopAgent` result; adam drives the real
//! step through [`ScriptedModel`], a [`LanguageModel`] that replays a scripted part stream per
//! call and records every request it was sent.

use super::*;
use adam_model::ModelRequest;
use adam_model::{
    FinishReason, LanguageModel, ModelError, ModelStream, ModelStreamPart, ModelUsage,
};

mod anthropic_http_recovery;
mod approval_resume;
mod attachment_degradation_journey;
mod attachment_staging_integration;
mod audit;
mod background;
mod bounded_compaction;
mod budget_answer_order;
mod compaction_accounting;
mod compaction_context;
mod compaction_failure_containment;
mod context_limit;
mod dead_session_writer;
mod deferred_provider_results;
mod discarded_usage;
mod dynamic_model;
mod early_finish_workflow;
mod empty_length_stepdown;
mod failed_call_recovery;
mod held_questions;
mod historical_approval_continuation;
mod imported_history;
mod local_history_repair;
mod logging;
mod manual_compaction;
mod memory_settled_history;
mod model_call_options;
mod nested_actions;
mod open_turn;
mod ordered_prompt_lifecycle;
mod prompt_cache_layout;
mod provider_call_ids;
mod provider_search;
mod raw_channel_answer;
mod recovery;
mod root_empty_stop;
mod runtime_context;
mod signed_compaction;
mod static_tool_precedence;
mod steered_step_completion;
mod steering;
mod stream_ordering;
mod streamed_tool_input;
mod subagents;
mod task_delivery_policy;
mod workflow_integrity;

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
    config.deployment_host = None;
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
    session.history = vec![ModelMessage::user_text("prior message")].into();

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

const LIMIT_REQUEST_ID: &str = "sess-test:0:limit:usage:0";

fn input_limit_config(
    mode: RunMode,
    tools: HarnessToolMap,
    model: &StdArc<ScriptedModel>,
    collector: &StdArc<EventCollector>,
) -> ToolLoopHarnessConfig {
    let mut config = scripted_config(mode, tools, model, collector);
    config.session_usage_limit = Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
        Ok(usage
            .window
            .input_tokens
            .saturating_sub(usage.window.cache_read_tokens)
            >= 12)
    }));
    config
}

fn reached_session(totals: JsonValue) -> HarnessSession {
    let session = test_session();
    let mut state = totals.clone();
    state["turnId"] = json!("turn_previous");
    state["session"] = totals;
    crate::turn_tag_state::set_turn_usage_state(&session, &serde_json::from_value(state).unwrap())
}

fn create_limit_reached_session() -> HarnessSession {
    reached_session(json!({
        "cacheReadTokens": 0,
        "cacheWriteTokens": 0,
        "costUsd": 0,
        "inputTokens": 12,
        "outputTokens": 3,
        "sawCost": false,
    }))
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
    let view = adam_context::share(adam_context::ContextContainer::new());
    let mut config = input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let original = config.handle_event.clone().unwrap();
    let callback_view = view.clone();
    config.handle_event = Some(StdArc::new(move |event, messages| {
        let original = original.clone();
        let view = callback_view.clone();
        Box::pin(async move {
            if let StreamEventBody::InputRequested(requested) = &event {
                let head = adam_channel::next_prompt(&*view.lock()).unwrap().unwrap();
                assert_eq!(
                    head, requested.requests[0],
                    "native limit is bound before callback"
                );
            }
            original(event, messages).await
        })
    }));
    let harness = ToolLoopHarness::new(config);
    let result = adam_context::scoped(
        view,
        harness.run_step(create_limit_reached_session(), Some(user_input("Hi again"))),
    )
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
        ]
    );
    let requested = serde_json::to_value(collector.find("input.requested").unwrap()).unwrap();
    let held = crate::emission_state::get_harness_emission_state(result.session.state.as_ref());
    assert!(
        !held.turn_id.is_empty(),
        "the original budget turn remains unfinished"
    );
    assert_eq!(requested["data"]["turnId"], json!(held.turn_id));
    assert_eq!(requested["data"]["sequence"], json!(held.sequence));
    assert_eq!(requested["data"]["stepIndex"], json!(held.step_index));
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
        json!({ "kind": "usage", "total": {"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":12,"outputTokens":3}, "window": {"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":12,"outputTokens":3} })
    );
}

#[tokio::test]
async fn parks_and_grants_a_fresh_model_token_cost_budget() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.session_usage_limit = Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
        Ok(usage.window.cost_usd.unwrap_or(0.0) >= 1.5)
    }));
    let harness = ToolLoopHarness::new(config);
    let reached = reached_session(json!({
        "cacheReadTokens": 0,
        "cacheWriteTokens": 0,
        "costUsd": 1.51,
        "inputTokens": 12,
        "outputTokens": 3,
        "sawCost": true,
    }));

    let parked = harness
        .run_step(reached, Some(user_input("Hi again")))
        .await
        .unwrap();
    let requested = serde_json::to_value(collector.find("input.requested").unwrap()).unwrap();
    let request = &requested["data"]["requests"][0];
    assert_eq!(
        request["action"]["input"],
        json!({ "kind": "usage", "total": {"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":12,"outputTokens":3,"costUsd":1.51}, "window": {"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":12,"outputTokens":3,"costUsd":1.51} })
    );
    assert!(
        request["prompt"]
            .as_str()
            .unwrap()
            .contains("configured session usage limit"),
        "{}",
        request["prompt"]
    );
    assert_eq!(request["requestId"], json!(LIMIT_REQUEST_ID));

    let resumed = harness
        .run_step(parked.session, Some(respond("continue", LIMIT_REQUEST_ID)))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert_eq!(
        crate::session_usage_limits::evaluate_session_usage_limit(
            harness.config().session_usage_limit.as_ref(),
            &resumed.session
        )
        .unwrap(),
        None
    );
}

#[tokio::test]
async fn grants_a_fresh_token_budget_when_the_user_continues_past_the_limit_prompt() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(input_limit_config(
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
        crate::session_usage_limits::evaluate_session_usage_limit(
            harness.config().session_usage_limit.as_ref(),
            &resumed.session
        )
        .unwrap(),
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
    let harness = ToolLoopHarness::new(input_limit_config(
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
        crate::session_usage_limits::evaluate_session_usage_limit(
            harness.config().session_usage_limit.as_ref(),
            &resumed.session
        )
        .unwrap(),
        None
    );
}

#[tokio::test]
async fn cancels_the_turn_when_the_user_declines_the_limit_continuation_prompt() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(input_limit_config(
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
    let mut cfg = input_limit_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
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
async fn a_policy_reached_without_input_capability_fails_before_another_model_call() {
    let collector = EventCollector::new();
    let model = hello_model();
    let mut config = input_limit_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(false),
    });
    let harness = ToolLoopHarness::new(config);
    let result = harness
        .run_step(create_limit_reached_session(), Some(user_input("Hi again")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 0);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert_eq!(
        done.output,
        json!("The session reached its configured usage limit.")
    );
    assert!(!collector.types().contains(&"input.requested"));
}

#[tokio::test]
async fn keeps_one_limit_prompt_pending_when_the_user_replies_without_answering_it() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(input_limit_config(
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

#[tokio::test]
async fn each_owned_continue_advances_only_its_window_and_an_old_answer_cannot_regrant() {
    let collector = EventCollector::new();
    let model = hello_model();
    let harness = ToolLoopHarness::new(input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let parked = harness
        .run_step(
            create_limit_reached_session(),
            Some(user_input("Continue work")),
        )
        .await
        .unwrap();
    let first = harness
        .run_step(parked.session, Some(respond("continue", LIMIT_REQUEST_ID)))
        .await
        .unwrap();
    let used =
        crate::turn_tag_state::try_get_turn_usage_state(first.session.state.as_ref()).unwrap();
    assert_eq!(used.session.input_tokens, 19);
    assert_eq!(used.usage_window.as_ref().unwrap().start.input_tokens, 12);
    assert_eq!(used.usage_window.as_ref().unwrap().index, 1);
    let second = harness
        .run_step(first.session, Some(user_input("One more reply")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 2);
    let exhausted = harness
        .run_step(second.session, Some(user_input("Keep working")))
        .await
        .unwrap();
    let request =
        crate::pending_input_batches::get_pending_input_batches(exhausted.session.state.as_ref())
            .into_iter()
            .flat_map(|batch| batch.requests)
            .find(|request| request.kind == adam_protocol::InputRequestKind::SessionLimit)
            .unwrap();
    assert!(request.request_id.ends_with(":limit:usage:1"));
    let stale = harness
        .run_step(
            exhausted.session,
            Some(respond("continue", LIMIT_REQUEST_ID)),
        )
        .await
        .unwrap();
    assert_eq!(model.calls(), 2);
    let stale_usage =
        crate::turn_tag_state::try_get_turn_usage_state(stale.session.state.as_ref()).unwrap();
    assert_eq!(stale_usage.usage_window.as_ref().unwrap().index, 1);
    let granted = harness
        .run_step(
            stale.session,
            Some(respond("continue", &request.request_id)),
        )
        .await
        .unwrap();
    assert_eq!(model.calls(), 3);
    let usage =
        crate::turn_tag_state::try_get_turn_usage_state(granted.session.state.as_ref()).unwrap();
    assert_eq!(usage.session.input_tokens, 33);
    assert_eq!(usage.usage_window.as_ref().unwrap().start.input_tokens, 26);
    assert_eq!(usage.usage_window.as_ref().unwrap().index, 2);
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
        retryable: None,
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
async fn admission_refusal_matches_string_error_failure_events_and_lifecycle() {
    const MESSAGE: &str = "Admission is paused; please try again later.";
    for retryable in [false, true] {
        let mut observations = Vec::new();
        for typed in [false, true] {
            let collector = EventCollector::new();
            let model = failing_model(move || {
                if typed {
                    ModelError::AdmissionRefused {
                        reason: "model_admission_paused".into(),
                        message: MESSAGE.into(),
                        retryable,
                    }
                } else {
                    ModelError::other(MESSAGE)
                }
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
            // A refused admission is a decision for a person and is asked once. A failure
            // that states nothing may have reached the model, so the harness reissues it
            // until the turn's budget is used up. Both then park with the same events.
            assert_eq!(model.calls(), if typed { 1 } else { 6 });
            assert!(result.next.is_park());
            assert_eq!(result.session.output_schema, None);
            assert_eq!(
                result.settled_turn,
                Some(SettledTurn {
                    is_error: Some(true),
                    output: json!(MESSAGE),
                    ..SettledTurn::default()
                })
            );
            let mut events = Vec::new();
            for kind in ["step.failed", "turn.failed", "session.waiting"] {
                let mut event = serde_json::to_value(collector.find(kind).unwrap()).unwrap();
                if kind == "turn.failed" {
                    let failure = event["data"]
                        .as_object_mut()
                        .unwrap()
                        .remove("failure")
                        .unwrap();
                    assert_eq!(
                        failure["code"],
                        json!(if typed {
                            "model_access_refused"
                        } else {
                            "model_call_failed"
                        })
                    );
                }
                if kind != "session.waiting" {
                    assert_eq!(event["data"]["code"], json!("MODEL_CALL_FAILED"));
                    assert_eq!(event["data"]["message"], json!(MESSAGE));
                    let details = event["data"]["details"].as_object_mut().unwrap();
                    assert!(details["errorId"].is_string());
                    details.insert("errorId".into(), json!("<random-error-id>"));
                    if typed {
                        assert_eq!(
                            details.remove("personFacingReason"),
                            Some(json!("model_admission_paused"))
                        );
                        assert_eq!(details.remove("retryable"), Some(json!(retryable)));
                    } else {
                        assert!(!details.contains_key("personFacingReason"));
                        assert!(!details.contains_key("retryable"));
                    }
                    let mut expected = json!({
                        "errorId": "<random-error-id>",
                        "message": MESSAGE,
                        "detail": MESSAGE,
                    });
                    if typed {
                        expected["name"] = json!("ModelAdmissionRefused");
                        expected["detail"] = json!(format!("ModelAdmissionRefused: {MESSAGE}"));
                    }
                    assert_eq!(serde_json::to_value(&*details).unwrap(), expected);
                    event["data"].as_object_mut().unwrap().remove("details");
                }
                events.push(event);
            }
            observations.push((collector.types(), events));
        }
        assert_eq!(observations[0], observations[1]);
    }
}

#[tokio::test]
async fn admission_refusal_parks_after_one_attempt_and_accepts_the_next_user_message() {
    for retryable in [false, true] {
        for message in [
            "Admission is paused; please try again later.",
            "invalid api key",
            "Stream write failed: HTTP 503",
        ] {
            let collector = EventCollector::new();
            let model = ScriptedModel::new(move |_, index| {
                if index == 0 {
                    Err(ModelError::AdmissionRefused {
                        reason: "model_admission_paused".into(),
                        message: message.into(),
                        retryable,
                    })
                } else {
                    Ok(reply("Accepted", FinishReason::Stop))
                }
            });
            let harness = ToolLoopHarness::new(scripted_config(
                RunMode::Conversation,
                HarnessToolMap::new(),
                &model,
                &collector,
            ));

            let failed = harness
                .run_step(test_session(), Some(user_input("Hi")))
                .await
                .unwrap();

            assert_eq!(model.calls(), 1);
            assert!(failed.next.is_park(), "{:?}", failed.next);
            assert_eq!(failed.session.output_schema, None);
            assert_eq!(
                failed.settled_turn,
                Some(SettledTurn {
                    is_error: Some(true),
                    output: json!(message),
                    ..SettledTurn::default()
                })
            );
            let types = collector.types();
            let boundaries: Vec<_> = types
                .iter()
                .copied()
                .filter(|kind| {
                    matches!(
                        *kind,
                        "step.failed" | "turn.failed" | "session.waiting" | "session.failed"
                    )
                })
                .collect();
            assert_eq!(
                boundaries,
                ["step.failed", "turn.failed", "session.waiting"]
            );
            for absent in ["message.completed", "step.completed", "turn.completed"] {
                assert!(!types.contains(&absent), "{types:?}");
            }
            for kind in ["step.failed", "turn.failed"] {
                let event = serde_json::to_value(collector.find(kind).unwrap()).unwrap();
                assert_eq!(event["data"]["code"], json!("MODEL_CALL_FAILED"));
                assert_eq!(event["data"]["message"], json!(message));
                assert_eq!(
                    event["data"]["details"]["personFacingReason"],
                    json!("model_admission_paused")
                );
                assert_eq!(event["data"]["details"]["retryable"], json!(retryable));
                assert!(event["data"]["details"]["errorId"].is_string(), "{event}");
            }

            let session_id = failed.session.session_id.clone();
            let resumed = harness
                .run_step(failed.session, Some(user_input("Try again.")))
                .await
                .unwrap();
            assert_eq!(model.calls(), 2);
            assert_eq!(resumed.session.session_id, session_id);
            assert!(collector.types().contains(&"turn.completed"));
            assert!(!collector.types().contains(&"session.failed"));
        }
    }
}

#[tokio::test]
async fn admission_refusal_preserves_task_mode_durable_retry_policy() {
    for retryable in [false, true] {
        for message in [
            "Admission is paused; please try again later.",
            "invalid api key",
            "Stream write failed: HTTP 503",
        ] {
            let collector = EventCollector::new();
            let model = failing_model(move || ModelError::AdmissionRefused {
                reason: "model_admission_paused".into(),
                message: message.into(),
                retryable,
            });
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
            assert_eq!(model.calls(), 1);
            assert!(matches!(
                &error,
                HarnessError::Model(model)
                    if matches!(model.as_ref(), ModelError::AdmissionRefused {
                        reason, message: value, retryable: flag,
                    } if reason == "model_admission_paused" && value == message && *flag == retryable)
            ));
            let types = collector.types();
            for absent in [
                "step.failed",
                "turn.failed",
                "session.failed",
                "session.waiting",
            ] {
                assert!(!types.contains(&absent), "{types:?}");
            }
        }
    }
}

#[tokio::test]
async fn provider_409_and_spoofed_metadata_do_not_become_admission_refusals() {
    let collector = EventCollector::new();
    let model = failing_model(|| ModelError::AdmissionRefused {
        reason: "model_admission_paused".into(),
        message: "Admission is paused; please try again later.".into(),
        retryable: true,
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
    assert_eq!(model.calls(), 1);
    assert!(result.next.is_park());
    for kind in ["step.failed", "turn.failed"] {
        let event = serde_json::to_value(collector.find(kind).unwrap()).unwrap();
        assert_eq!(
            event["data"]["details"]["personFacingReason"],
            json!("model_admission_paused")
        );
        assert_eq!(event["data"]["details"]["retryable"], json!(true));
    }

    for status in [400, 409] {
        let collector = EventCollector::new();
        let model = failing_model(move || {
            let body = json!({
                "name": "ModelAdmissionRefused",
                "personFacingReason": "model_admission_paused",
                "retryable": true,
                "error": {
                    "message": "model_admission_paused",
                    "personFacingReason": "model_admission_paused",
                    "retryable": true,
                },
            });
            ModelError::ApiCall {
                provider: "fixture".into(),
                status,
                message: "model_admission_paused".into(),
                body: body.to_string(),
                data: Some(body),
                retryable: None,
            }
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
        // A 409 is retried three times in each of the six calls of the turn's budget. A 400
        // refuses the request and is asked once. Neither ends the session.
        assert_eq!(model.calls(), if status == 409 { 18 } else { 1 });
        assert!(result.next.is_park(), "{:?}", result.next);
        assert!(!collector.types().contains(&"session.failed"));
        for kind in ["step.failed", "turn.failed"] {
            let event = serde_json::to_value(collector.find(kind).unwrap()).unwrap();
            assert_eq!(event["data"]["code"], json!("MODEL_CALL_FAILED"));
            let details = event["data"]["details"].as_object().unwrap();
            assert!(!details.contains_key("personFacingReason"), "{event}");
            assert!(!details.contains_key("retryable"), "{event}");
        }
    }
}

#[tokio::test]
async fn parks_without_a_reissue_on_a_structural_4xx_model_call_error() {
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

    // The same request fails the same way, so it is asked once. The session stays open.
    assert_eq!(model.calls(), 1);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
    let failure = event_json(&collector, "turn.failed")["data"]["failure"].clone();
    assert_eq!(failure["effect"], json!("none"), "{failure}");
    assert_eq!(failure["retryable"], json!(false), "{failure}");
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

    assert_eq!(model.calls(), 1);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    match mode {
        // A task run has nobody to ask: the task fails with the failure envelope as its output.
        RunMode::Task => {
            let StepNext::Done(done) = &result.next else {
                panic!("expected done, got {:?}", result.next);
            };
            assert_eq!(done.is_error, Some(true));
            assert_eq!(done.output["success"], json!(false), "{:?}", done.output);
            assert_eq!(done.output["code"], json!("model_request_refused"));
            assert!(types.contains(&"session.failed"), "{types:?}");
        }
        // A conversation parks and stays open. Its caller reads the failed turn.
        RunMode::Conversation => {
            assert!(result.next.is_park(), "{:?}", result.next);
            let settled = result.settled_turn.as_ref().expect("a settled turn");
            assert_eq!(settled.is_error, Some(true));
            assert!(
                settled
                    .output
                    .as_str()
                    .unwrap_or_default()
                    .contains("No endpoints found for anthropic/claude-3.5-haiku"),
                "{:?}",
                settled.output
            );
            assert!(types.contains(&"session.waiting"), "{types:?}");
            assert!(!types.contains(&"session.failed"), "{types:?}");
        }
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
async fn reissues_a_delegated_blank_stop_response_instead_of_treating_it_as_intentional_silence() {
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

    let result = adam_context::scoped(
        delegated_context(),
        harness.run_step(test_session(), Some(user_input("Hi"))),
    )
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
async fn surfaces_a_recoverable_failure_when_every_reissue_comes_back_empty() {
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

    assert_eq!(model.calls(), 6);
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
async fn fails_a_task_run_terminally_when_every_reissue_comes_back_empty() {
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

    assert_eq!(model.calls(), 6);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert_eq!(
        done.output["code"],
        json!("model_reply_empty"),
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
    session.compaction.threshold = 100_000;
    session.compaction.recent_window_size = 1;
    session.history = vec![
        ModelMessage::user_text("old message"),
        ModelMessage::assistant_text("old reply"),
    ]
    .into();
    session.compaction.last_known_input_tokens = Some(150_000);
    session.compaction.last_known_prompt_message_count = Some(session.history.len());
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
        Ok(vec![ModelMessage::framework_user(
            adam_protocol::UserMessageKind::ContextState,
            "[State preserved]",
        )])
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
        Ok(Vec::new())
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
    // Native provider results stay inline; the later answer starts its own assistant fragment.
    let history = history_json(&result.session);
    let assistant: Vec<_> = history
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant")
        .collect();
    let kinds: Vec<Vec<JsonValue>> = assistant
        .iter()
        .map(|message| {
            message["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|part| part["type"].clone())
                .collect()
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            vec![json!("text"), json!("tool-call"), json!("tool-result")],
            vec![json!("text")],
        ]
    );
    assert_eq!(assistant[1]["content"][0]["text"], "The answer is 42.");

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
            notify_caller: None,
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
    config.handle_event = Some(hooked_emit(&collector, |_| {
        Err(HarnessError::turn_cancelled())
    }));

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();
    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
}

// --- context routing --------------------------------------------------------------------------

fn ok_model() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, _| Ok(reply("ok", FinishReason::Stop)))
}

fn last_request(model: &ScriptedModel) -> ModelRequest {
    model.requests.lock().last().cloned().expect("a model call")
}

fn prompt_json(model: &ScriptedModel) -> Vec<JsonValue> {
    last_request(model)
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect()
}

fn system_contents(model: &ScriptedModel) -> Vec<String> {
    last_request(model)
        .system
        .into_iter()
        .map(|message| message.content)
        .collect()
}

fn ok_harness(mode: RunMode, model: &StdArc<ScriptedModel>) -> ToolLoopHarness {
    ToolLoopHarness::new(scripted_config(
        mode,
        HarnessToolMap::new(),
        model,
        &EventCollector::new(),
    ))
}

fn framework_message(kind: &str, content: &str) -> JsonValue {
    json!({ "role": "user", "content": content, "kind": kind })
}

fn user_message(content: &str) -> JsonValue {
    json!({ "role": "user", "content": content, "kind": "user" })
}

const ANALYSIS_TASK_ANNOUNCEMENT: &str = "[Task state]\n{\"tasks\":[{\"name\":\"analysis\",\"status\":\"pending\",\"taskId\":\"analysis\"}]}";
const SKILLS_ANNOUNCEMENT: &str = "Available skills\n- policy: Tenant policy";

fn record_background_task(session: HarnessSession, task_id: &str) -> HarnessSession {
    use adam_tasks::{
        BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload, WorkflowToolRun,
        WorkflowToolRunAddress, WorkflowToolRunOrigin,
    };
    let turn_id =
        crate::active_turn_id::active_turn_id(&get_harness_emission_state(session.state.as_ref()));
    let run = BackgroundWorkflowToolRun {
        call_id: task_id.into(),
        tool_name: task_id.into(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id,
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token: format!("token-{task_id}"),
            run_id: format!("run-{task_id}"),
        },
        task: WorkflowTaskPayload::new(
            task_id,
            adam_protocol::TaskMetadata {
                kind: "report-probe".into(),
                name: task_id.into(),
                extra: JsonObject::new(),
            },
            TaskAgentDispatchContext::anonymous(),
        ),
        extra: JsonObject::new(),
    };
    let mut session = session;
    session.state = adam_tasks::register_workflow_tool_run(
        session.state.as_ref(),
        WorkflowToolRun::Background(run),
    )
    .expect("registers the task");
    session
}

fn between_turns(session: HarnessSession) -> HarnessSession {
    set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: true,
            sequence: 1,
            step_index: 0,
            turn_id: String::new(),
        },
    )
}

fn context_with(
    set: impl FnOnce(&mut adam_context::ContextContainer),
) -> adam_context::SharedContext {
    let mut container = adam_context::ContextContainer::default();
    set(&mut container);
    adam_context::share(container)
}

fn delivery_context(phase: adam_tasks::TaskDeliveryPhase) -> adam_context::SharedContext {
    context_with(|ctx| {
        ctx.set(&adam_context::keys::TURN_TASK_DELIVERY_KEY, phase);
    })
}

fn schedule_context() -> adam_context::SharedContext {
    let auth = adam_channel::schedule_auth::SCHEDULE_APP_AUTH.clone();
    context_with(|ctx| {
        ctx.set(&adam_context::keys::AUTH_KEY, Some(auth.clone()));
        ctx.set(&adam_context::keys::INITIATOR_AUTH_KEY, Some(auth));
        ctx.set(&adam_context::keys::SCHEDULE_ID_KEY, "test-schedule".into());
    })
}

fn scheduled_user_context() -> adam_context::SharedContext {
    let auth: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "fixture-user",
        "principalId": "scheduled-owner",
        "principalType": "user",
    }))
    .unwrap();
    context_with(|ctx| {
        ctx.set(&adam_context::keys::AUTH_KEY, Some(auth.clone()));
        ctx.set(&adam_context::keys::INITIATOR_AUTH_KEY, Some(auth));
        ctx.set(&adam_context::keys::SCHEDULE_ID_KEY, "dynamic-tasks".into());
    })
}

fn skills_context(announcement: &str) -> adam_context::SharedContext {
    let announcement = announcement.to_string();
    context_with(|ctx| {
        ctx.set(
            &adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY,
            announcement,
        );
    })
}

fn history_state(ctx: &adam_context::SharedContext) -> Option<adam_context::keys::HistoryState> {
    ctx.lock()
        .get_cloned(&adam_context::keys::HISTORY_STATE_KEY)
}

fn conditional_delivery_message() -> JsonValue {
    framework_message(
        "context.instruction",
        adam_tasks::empty_delivery::CONDITIONAL_DELIVERY_INSTRUCTION,
    )
}

#[tokio::test]
async fn appends_durable_channel_context_as_user_messages() {
    let model = ok_model();
    ok_harness(RunMode::Conversation, &model)
        .run_step(
            test_session(),
            Some(StepInput {
                context: Some(vec!["ephemeral-context".into()]),
                ..user_input("Hi")
            }),
        )
        .await
        .unwrap();

    let prompt = prompt_json(&model);
    let context = prompt
        .iter()
        .find(|message| message["content"] == json!("ephemeral-context"))
        .expect("context message");
    assert_eq!(context["role"], json!("user"));
}

#[tokio::test]
async fn routes_role_system_durable_history_into_instructions_not_messages() {
    let model = ok_model();
    let mut session = test_session();
    session.history = messages(json!([{ "role": "system", "content": "durable-system" }])).into();

    ok_harness(RunMode::Conversation, &model)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(system_contents(&model), vec!["test\n\ndurable-system"]);
    let prompt = prompt_json(&model);
    assert!(
        prompt
            .iter()
            .all(|message| message["role"] != json!("system"))
    );
    assert_eq!(prompt.last(), Some(&user_message("Hi")));
}

#[tokio::test]
async fn persists_context_strings_in_session_history_as_user_messages() {
    let model = ok_model();
    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(
            test_session(),
            Some(StepInput {
                context: Some(vec!["background-context".into()]),
                ..user_input("Hi")
            }),
        )
        .await
        .unwrap();

    assert_eq!(
        history_json(&result.session),
        json!([
            framework_message("context.instruction", "background-context"),
            user_message("Hi"),
            { "role": "assistant", "content": [{ "type": "text", "text": "ok" }] },
        ])
    );
}

#[tokio::test]
async fn does_not_replay_ephemeral_client_context_on_later_turns() {
    let model = ok_model();
    let harness = ok_harness(RunMode::Conversation, &model);
    let mut session = test_session();
    for token in ["CTX-A", "CTX-B", "CTX-C"] {
        let client_context = format!("Client context:\n{token}");
        let result = harness
            .run_step(
                session,
                Some(
                    user_input(&format!("Turn {token}"))
                        .with_client_context(Some(vec![client_context.clone()])),
                ),
            )
            .await
            .unwrap();
        let visible: Vec<JsonValue> = prompt_json(&model)
            .into_iter()
            .filter(|message| {
                message["content"]
                    .as_str()
                    .is_some_and(|content| content.starts_with("Client context:"))
            })
            .collect();
        assert_eq!(
            visible,
            vec![framework_message("context.instruction", &client_context)]
        );
        let history = history_json(&result.session);
        assert!(
            !history
                .as_array()
                .unwrap()
                .contains(&user_message(&client_context))
        );
        session = result.session;
    }
}

#[tokio::test]
async fn keeps_client_context_at_a_stable_prompt_position_through_every_step_of_its_turn() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(vec![
                tool_call("call-1", "add", json!({ "a": 20, "b": 22 })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        } else {
            Ok(reply("ok", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ));
    let client_context = "Client context:\nroute=/billing";

    let first = harness
        .run_step(
            test_session(),
            Some(
                user_input("Add 20 and 22.").with_client_context(Some(vec![client_context.into()])),
            ),
        )
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let first_prompt = prompt_json(&model);

    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
    let second = harness.run_step(restored, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);
    let second_prompt = prompt_json(&model);

    assert_eq!(&second_prompt[..first_prompt.len()], &first_prompt[..]);
    assert_eq!(second_prompt.len(), 4, "{second_prompt:#?}");
    assert_eq!(
        second_prompt[0],
        framework_message("context.instruction", client_context)
    );
    assert_eq!(second_prompt[1], user_message("Add 20 and 22."));
    assert_eq!(second_prompt[2]["role"], json!("assistant"));
    assert_eq!(second_prompt[3]["role"], json!("tool"));
    let history = history_json(&second.session);
    assert!(
        !history
            .as_array()
            .unwrap()
            .contains(&user_message(client_context))
    );
    assert!(
        !serde_json::to_string(&second.session.state)
            .unwrap()
            .contains("route=/billing")
    );

    harness
        .run_step(second.session, Some(user_input("Start another turn.")))
        .await
        .unwrap();
    assert!(!prompt_json(&model).contains(&user_message(client_context)));
}

#[tokio::test]
async fn commits_history_state_before_a_model_call_fails() {
    let ctx = skills_context(SKILLS_ANNOUNCEMENT);
    let provider_context = ctx.clone();
    let model = ScriptedModel::new(move |request, index| {
        assert_eq!(
            history_state(&provider_context),
            Some(adam_context::keys::HistoryState {
                available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
                ..Default::default()
            })
        );
        assert_eq!(
            request
                .messages
                .iter()
                .filter(|message| **message
                    == create_framework_user_message(
                        UserMessageKind::ContextState,
                        SKILLS_ANNOUNCEMENT
                    ))
                .count(),
            1
        );
        let (admitted, _) = crate::applied_session::read(&provider_context)
            .expect("history adopted before provider");
        assert_eq!(
            admitted
                .history
                .iter()
                .filter(|message| **message
                    == create_framework_user_message(
                        UserMessageKind::ContextState,
                        SKILLS_ANNOUNCEMENT
                    ))
                .count(),
            1
        );
        if index == 0 {
            // A refused request is not reissued, so the turn stops on this call.
            Err(api_error(400, "Model unavailable"))
        } else {
            Ok(reply("ok", FinishReason::Stop))
        }
    });
    let harness = ok_harness(RunMode::Conversation, &model);

    let failed = adam_context::scoped(
        ctx.clone(),
        harness.run_step(test_session(), Some(user_input("Check progress."))),
    )
    .await
    .unwrap();
    assert_eq!(
        history_state(&ctx),
        Some(adam_context::keys::HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        })
    );
    assert_eq!(
        failed
            .session
            .history
            .iter()
            .filter(|message| **message
                == create_framework_user_message(
                    UserMessageKind::ContextState,
                    SKILLS_ANNOUNCEMENT
                ))
            .count(),
        1
    );
    assert!(
        history_json(&failed.session)
            .as_array()
            .unwrap()
            .contains(&user_message("Check progress."))
    );
    assert!(
        !history_json(&failed.session)
            .as_array()
            .unwrap()
            .contains(&user_message(SKILLS_ANNOUNCEMENT))
    );

    let retried = adam_context::scoped(
        ctx.clone(),
        harness.run_step(failed.session, Some(user_input("Try again."))),
    )
    .await
    .unwrap();
    assert!(
        history_json(&retried.session)
            .as_array()
            .unwrap()
            .contains(&framework_message("context.state", SKILLS_ANNOUNCEMENT))
    );
    assert_eq!(
        history_state(&ctx),
        Some(adam_context::keys::HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        })
    );
}

#[tokio::test]
async fn commits_history_state_before_step_result_recording_fails() {
    let ctx = skills_context(SKILLS_ANNOUNCEMENT);
    let model = ok_model();
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, |event| {
        if event.event_type() == "session.waiting" {
            return Err(HarnessError::message("Failed to finish the turn"));
        }
        Ok(())
    }));

    let error = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(test_session(), Some(user_input("Check progress."))),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, HarnessError::Message(message) if message == "Failed to finish the turn"),
        "{error:?}"
    );
    assert!(prompt_json(&model).contains(&framework_message("context.state", SKILLS_ANNOUNCEMENT)));
    assert_eq!(
        history_state(&ctx),
        Some(adam_context::keys::HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        })
    );
    let (applied, _) =
        crate::applied_session::read(&ctx).expect("admitted input before result publication");
    assert!(
        history_json(&applied)
            .as_array()
            .unwrap()
            .contains(&user_message("Check progress."))
    );
    assert!(
        history_json(&applied)
            .as_array()
            .unwrap()
            .contains(&framework_message("context.state", SKILLS_ANNOUNCEMENT))
    );
}

#[tokio::test]
async fn skips_empty_skill_announcements_without_rewriting_earlier_history() {
    let ctx = skills_context(SKILLS_ANNOUNCEMENT);
    let model = ok_model();
    let harness = ok_harness(RunMode::Conversation, &model);
    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(test_session(), Some(user_input("Check the policy."))),
    )
    .await
    .unwrap();
    ctx.lock().set(
        &adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY,
        String::new(),
    );
    let next = adam_context::scoped(
        ctx.clone(),
        harness.run_step(first.session.clone(), Some(user_input("Continue."))),
    )
    .await
    .unwrap();

    let first_history = history_json(&first.session);
    let first_history = first_history.as_array().unwrap();
    let next_history = history_json(&next.session);
    assert_eq!(
        &next_history.as_array().unwrap()[..first_history.len()],
        &first_history[..]
    );
    let mut expected = first_history.clone();
    expected.push(user_message("Continue."));
    assert_eq!(prompt_json(&model), expected);
}

#[tokio::test]
async fn leaves_instructions_unchanged_when_no_context_is_provided() {
    let model = ok_model();
    ok_harness(RunMode::Conversation, &model)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
}

async fn adds_conditional_delivery_guidance_to_a_top_level_scheduled_turn(mode: RunMode) {
    let model = ok_model();
    adam_context::scoped(
        schedule_context(),
        ok_harness(mode, &model).run_step(test_session(), Some(user_input("Check for alerts."))),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(prompt_json(&model).contains(&conditional_delivery_message()));
}

#[tokio::test]
async fn adds_conditional_delivery_guidance_to_a_top_level_scheduled_conversation_turn() {
    adds_conditional_delivery_guidance_to_a_top_level_scheduled_turn(RunMode::Conversation).await;
}

#[tokio::test]
async fn adds_conditional_delivery_guidance_to_a_top_level_scheduled_task_turn() {
    adds_conditional_delivery_guidance_to_a_top_level_scheduled_turn(RunMode::Task).await;
}

async fn does_not_add_conditional_delivery_guidance_when_a_scheduled_turn_has_an_output_schema(
    mode: RunMode,
) {
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Done.");
        parts.push(tool_call(
            "final-1",
            "final_output",
            json!({ "status": "ok" }),
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));
    adam_context::scoped(
        schedule_context(),
        ok_harness(mode, &model).run_step(session, Some(user_input("Check for alerts."))),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(!prompt_json(&model).contains(&conditional_delivery_message()));
}

#[tokio::test]
async fn does_not_add_conditional_delivery_guidance_when_a_scheduled_conversation_turn_has_an_output_schema()
 {
    does_not_add_conditional_delivery_guidance_when_a_scheduled_turn_has_an_output_schema(
        RunMode::Conversation,
    )
    .await;
}

#[tokio::test]
async fn does_not_add_conditional_delivery_guidance_when_a_scheduled_task_turn_has_an_output_schema()
 {
    does_not_add_conditional_delivery_guidance_when_a_scheduled_turn_has_an_output_schema(
        RunMode::Task,
    )
    .await;
}

#[tokio::test]
async fn does_not_add_conditional_delivery_guidance_to_an_ordinary_task_run() {
    let model = ok_model();
    ok_harness(RunMode::Task, &model)
        .run_step(test_session(), Some(user_input("Run this task.")))
        .await
        .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(!prompt_json(&model).contains(&conditional_delivery_message()));
}

#[tokio::test]
async fn adds_initiating_task_reporting_guidance_without_enabling_silent_delivery() {
    let model = ok_model();
    adam_context::scoped(
        delivery_context(adam_tasks::TaskDeliveryPhase::Initiating),
        ok_harness(RunMode::Conversation, &model).run_step(
            record_background_task(test_session(), "analysis"),
            Some(user_input("Start the background work.")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert_eq!(
        &prompt_json(&model)[..2],
        &[
            framework_message("context.state", ANALYSIS_TASK_ANNOUNCEMENT),
            framework_message(
                "context.instruction",
                adam_tasks::delivery_context::TASK_DELIVERY_INITIATING_INSTRUCTION,
            ),
        ]
    );
}

#[tokio::test]
async fn routes_later_turn_initiating_task_context_through_user_messages() {
    let model = ok_model();
    adam_context::scoped(
        delivery_context(adam_tasks::TaskDeliveryPhase::Initiating),
        ok_harness(RunMode::Conversation, &model).run_step(
            record_background_task(between_turns(test_session()), "analysis"),
            Some(user_input("Start the background work.")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    let prompt = prompt_json(&model);
    assert_eq!(
        &prompt[prompt.len() - 3..],
        &[
            framework_message("context.state", ANALYSIS_TASK_ANNOUNCEMENT),
            framework_message(
                "context.instruction",
                adam_tasks::delivery_context::TASK_DELIVERY_INITIATING_INSTRUCTION,
            ),
            user_message("Start the background work."),
        ]
    );
}

async fn does_not_inject_initiating_task_state_during_the_phase(
    phase: adam_tasks::TaskDeliveryPhase,
) {
    let model = ok_model();
    let ctx = delivery_context(phase);
    adam_context::scoped(
        ctx.clone(),
        ok_harness(RunMode::Conversation, &model).run_step(
            record_background_task(test_session(), "analysis"),
            Some(user_input("Check progress.")),
        ),
    )
    .await
    .unwrap();
    assert!(!prompt_json(&model).contains(&user_message(ANALYSIS_TASK_ANNOUNCEMENT)));
    assert_eq!(history_state(&ctx).and_then(|state| state.task_state), None);
}

#[tokio::test]
async fn does_not_inject_initiating_task_state_during_the_none_phase() {
    does_not_inject_initiating_task_state_during_the_phase(adam_tasks::TaskDeliveryPhase::None)
        .await;
}

#[tokio::test]
async fn does_not_inject_initiating_task_state_during_the_pending_phase() {
    does_not_inject_initiating_task_state_during_the_phase(adam_tasks::TaskDeliveryPhase::Pending)
        .await;
}

#[tokio::test]
async fn does_not_inject_initiating_task_state_during_the_settled_phase() {
    does_not_inject_initiating_task_state_during_the_phase(adam_tasks::TaskDeliveryPhase::Settled)
        .await;
}

#[tokio::test]
async fn keeps_a_scheduled_initiating_task_turn_conditionally_deliverable() {
    let model = ok_model();
    let ctx = scheduled_user_context();
    ctx.lock().set(
        &adam_context::keys::TURN_TASK_DELIVERY_KEY,
        adam_tasks::TaskDeliveryPhase::Initiating,
    );
    adam_context::scoped(
        ctx,
        ok_harness(RunMode::Conversation, &model)
            .run_step(test_session(), Some(user_input("[Task state]"))),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(prompt_json(&model).contains(&conditional_delivery_message()));
}

#[tokio::test]
async fn does_not_apply_session_schedule_provenance_to_a_later_human_turn() {
    let model = ok_model();
    adam_context::scoped(
        scheduled_user_context(),
        ok_harness(RunMode::Conversation, &model).run_step(
            between_turns(test_session()),
            Some(user_input("What happened?")),
        ),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(!prompt_json(&model).contains(&conditional_delivery_message()));
}

fn background_wake() -> StepInput {
    StepInput {
        framework_message_kind: Some(UserMessageKind::ExecutionBackgroundTask),
        ..user_input("Background task task_1 is completed.")
    }
}

#[tokio::test]
async fn does_not_inject_or_retain_silence_guidance_after_a_pending_task_wake() {
    let model = ok_model();
    let harness = ok_harness(RunMode::Conversation, &model);
    let ctx = delivery_context(adam_tasks::TaskDeliveryPhase::Pending);
    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(between_turns(test_session()), Some(background_wake())),
    )
    .await
    .unwrap();
    assert_eq!(
        prompt_json(&model),
        vec![framework_message(
            "execution.background_task",
            "Background task task_1 is completed."
        )]
    );
    assert_eq!(
        history_state(&ctx).and_then(|state| state.delivery_instruction),
        None
    );

    ctx.lock().set(
        &adam_context::keys::TURN_TASK_DELIVERY_KEY,
        adam_tasks::TaskDeliveryPhase::None,
    );
    adam_context::scoped(
        ctx,
        harness.run_step(
            first.session.clone(),
            Some(user_input("What is 7 times 8?")),
        ),
    )
    .await
    .unwrap();
    let mut expected = history_json(&first.session).as_array().unwrap().clone();
    expected.push(user_message("What is 7 times 8?"));
    assert_eq!(prompt_json(&model), expected);
}

#[tokio::test]
async fn adds_settled_task_delivery_guidance_to_a_top_level_framework_wake() {
    let model = ok_model();
    adam_context::scoped(
        delivery_context(adam_tasks::TaskDeliveryPhase::Settled),
        ok_harness(RunMode::Conversation, &model)
            .run_step(between_turns(test_session()), Some(background_wake())),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    let prompt = prompt_json(&model);
    assert_eq!(
        &prompt[prompt.len() - 2..],
        &[
            framework_message(
                "context.instruction",
                adam_tasks::delivery_context::TASK_DELIVERY_SETTLED_INSTRUCTION,
            ),
            framework_message(
                "execution.background_task",
                "Background task task_1 is completed."
            ),
        ]
    );
}

#[tokio::test]
async fn does_not_add_conditional_delivery_guidance_to_a_task_owned_conversation_child() {
    let model = ok_model();
    let ctx = delegated_context();
    ctx.lock().set(
        &adam_context::keys::TURN_TASK_DELIVERY_KEY,
        adam_tasks::TaskDeliveryPhase::Pending,
    );
    adam_context::scoped(
        ctx,
        ok_harness(RunMode::Conversation, &model)
            .run_step(test_session(), Some(user_input("Resume after HITL."))),
    )
    .await
    .unwrap();
    assert_eq!(system_contents(&model), vec!["test"]);
    assert!(!prompt_json(&model).contains(&conditional_delivery_message()));
}

fn dynamic_system_context(content: &str) -> adam_context::SharedContext {
    let mut instructions = indexmap::IndexMap::new();
    instructions.insert(
        "context".to_string(),
        messages(json!([{ "role": "system", "content": content }])),
    );
    context_with(|ctx| {
        ctx.set(
            &adam_context::keys::SESSION_DYNAMIC_INSTRUCTIONS_KEY,
            instructions,
        );
    })
}

#[tokio::test]
async fn routes_dynamic_instruction_messages_from_durable_keys_into_instructions() {
    let model = ok_model();
    let content: UserContent =
        serde_json::from_value(json!([{ "type": "text", "text": "Hi" }])).unwrap();
    adam_context::scoped(
        dynamic_system_context("dynamic-system-instruction"),
        ok_harness(RunMode::Conversation, &model).run_step(
            test_session(),
            Some(StepInput {
                message: Some(content),
                ..StepInput::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        system_contents(&model),
        vec!["test\n\ndynamic-system-instruction"]
    );
    let prompt = prompt_json(&model);
    assert!(
        prompt
            .iter()
            .all(|message| message["content"] != json!("dynamic-system-instruction"))
    );
    assert_eq!(
        prompt.last().unwrap()["content"],
        json!([{ "type": "text", "text": "Hi" }])
    );
}

/// adam diverges from eve here: the static base prompt keeps its own breakpoint and the
/// turn-scoped instruction follows it in a second, unmarked block, so per-turn system text does
/// not rewrite the cached base prompt.
#[tokio::test]
async fn preserves_the_anthropic_system_cache_breakpoint_when_merging_instructions() {
    let model = ScriptedModel::with_provider("anthropic.messages", |_, _| {
        Ok(reply("ok", FinishReason::Stop))
    });
    adam_context::scoped(
        dynamic_system_context("dynamic-system-instruction"),
        ok_harness(RunMode::Conversation, &model).run_step(test_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();
    let system = last_request(&model).system;
    assert_eq!(
        serde_json::to_value(&system).unwrap(),
        json!([
            {
                "content": "test",
                "providerOptions": {
                    "anthropic": { "cacheControl": { "type": "ephemeral" } },
                    "bedrock": { "cachePoint": { "type": "default" } },
                },
            },
            { "content": "dynamic-system-instruction" },
        ])
    );
}

#[tokio::test]
async fn does_not_persist_dynamic_instruction_messages_to_session_history() {
    let model = ok_model();
    let result = adam_context::scoped(
        dynamic_system_context("dynamic-sys"),
        ok_harness(RunMode::Conversation, &model).run_step(test_session(), Some(user_input("Hi"))),
    )
    .await
    .unwrap();
    assert_eq!(
        history_json(&result.session),
        json!([
            user_message("Hi"),
            { "role": "assistant", "content": [{ "type": "text", "text": "ok" }] },
        ])
    );
}

// --- approvals: multi-batch and follow-up turns -----------------------------------------------

fn bash_tool(output: JsonValue, executed: &StdArc<PlMutex<u32>>) -> HarnessToolDefinition {
    let counter = StdArc::clone(executed);
    let mut tool = HarnessToolDefinition::new(
        "bash",
        "Run shell commands",
        object(json!({ "type": "object" })),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| {
            let counter = StdArc::clone(&counter);
            let output = output.clone();
            async move {
                *counter.lock() += 1;
                Ok(ToolOutcome::Value(output))
            }
        },
    ));
    tool
}

fn question_tool() -> HarnessToolDefinition {
    use adam_definitions::tool::{RequestInputKind, ToolAvailabilityCondition};
    let mut tool = HarnessToolDefinition::new(
        "ask_question",
        "Ask the user a question.",
        object(json!({ "type": "object" })),
    );
    tool.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
        handling: Some(crate::execute_tool::PreparedToolHandling::RequestInput {
            request: RequestInputKind::Question,
        }),
        presentation: None,
    });
    tool
}

fn approval_request(tool_name: &str, input: JsonValue) -> adam_protocol::InputRequest {
    serde_json::from_value(json!({
        "action": { "callId": "call-1", "input": input, "kind": "tool-call", "toolName": tool_name },
        "allowFreeform": false,
        "display": "confirmation",
        "kind": "tool-approval",
        "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
        "prompt": format!("Approve tool call: {tool_name}"),
        "requestId": "approval-1",
    }))
    .unwrap()
}

fn approval_response_messages(
    tool_name: &str,
    input: JsonValue,
    text: Option<&str>,
) -> Vec<ModelMessage> {
    let mut content = Vec::new();
    if let Some(text) = text {
        content.push(json!({ "type": "text", "text": text }));
    }
    content.push(json!({ "type": "tool-call", "toolCallId": "call-1", "toolName": tool_name, "input": input }));
    content.push(json!({ "type": "tool-approval-request", "approvalId": "approval-1", "toolCallId": "call-1" }));
    messages(json!([{ "role": "assistant", "content": content }]))
}

/// A session parked on one `approval-1` batch for `tool_name` (`appendPendingInputBatch`).
fn pending_approval_session(
    tool_name: &str,
    input: JsonValue,
    text: Option<&str>,
) -> HarnessSession {
    crate::pending_input_batches::append_pending_input_batch(
        &test_session(),
        None,
        None,
        vec![approval_request(tool_name, input.clone())],
        None,
        approval_response_messages(tool_name, input, text),
    )
}

fn pending_ids(session: &HarnessSession) -> std::collections::BTreeSet<String> {
    crate::pending_input_batches::get_pending_input_request_ids(session.state.as_ref())
        .into_iter()
        .collect()
}

fn ids(values: &[&str]) -> std::collections::BTreeSet<String> {
    values.iter().map(|value| value.to_string()).collect()
}

fn respond_to(request_id: &str, option_id: &str) -> StepInput {
    StepInput {
        input_responses: Some(vec![InputResponse {
            option_id: Some(option_id.into()),
            request_id: request_id.into(),
            text: None,
        }]),
        ..StepInput::default()
    }
}

fn prompt_at(model: &ScriptedModel, index: usize) -> Vec<JsonValue> {
    model.requests.lock()[index]
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect()
}

fn is_pending_approval_projection_for(message: &JsonValue, approval_id: &str) -> bool {
    let content = message["content"].to_string();
    message["role"] == json!("user")
        && content.to_lowercase().contains("pending")
        && content.contains(approval_id)
        && content.contains("bash")
}

fn assistant_text(text: &str) -> JsonValue {
    json!({ "role": "assistant", "content": [{ "type": "text", "text": text }] })
}

#[tokio::test]
async fn explicit_join_keeps_one_pending_approval_across_many_follow_up_questions() {
    let followups = [
        "What is the current status of my request?",
        "Has the requested action executed yet?",
        "What are you waiting for before continuing?",
        "Can you summarize what remains blocked?",
        "What will happen after I approve the request?",
    ];
    let model = ScriptedModel::new(move |_, index| {
        if index == 0 {
            let mut parts = text_parts("Need approval first.");
            parts.push(tool_call(
                "call-1",
                "bash",
                json!({ "command": "rm -rf /tmp/demo" }),
            ));
            parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
            Ok(parts)
        } else if index <= followups.len() {
            Ok(reply(
                &format!("Follow-up {index} answered."),
                FinishReason::Stop,
            ))
        } else {
            Ok(reply(
                "Okay, I will not run that command.",
                FinishReason::Stop,
            ))
        }
    });
    let executed = StdArc::new(PlMutex::new(0));
    let mut bash = bash_tool(json!("ok"), &executed);
    bash.approval = Some(Approval::always());
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![bash]),
        &model,
        &EventCollector::new(),
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let harness = ToolLoopHarness::new(config);
    let ctx = test_context();
    let parked = adam_context::scoped(
        ctx.clone(),
        harness.run_step(
            test_session(),
            Some(user_input("Delete the temp directory.")),
        ),
    )
    .await
    .unwrap();
    assert!(parked.next.is_park(), "{:?}", parked.next);
    assert_ne!(
        model.requests.lock()[0].tool_choice,
        Some(adam_model::ToolChoice::None)
    );
    let approval_ids = pending_ids(&parked.session);
    assert_eq!(approval_ids.len(), 1);
    let approval_id = approval_ids.into_iter().next().unwrap();
    let is_pending_approval_projection =
        |message: &JsonValue| is_pending_approval_projection_for(message, &approval_id);
    assert_eq!(
        history_json(&parked.session)
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| is_pending_approval_projection(message))
            .count(),
        1
    );
    let mut pending = parked.session;

    for (index, question) in followups.iter().enumerate() {
        let followup = adam_context::scoped(
            ctx.clone(),
            harness.run_step(pending, Some(user_input(question))),
        )
        .await
        .unwrap();
        assert!(followup.next.is_park(), "{:?}", followup.next);
        assert_eq!(model.calls(), index + 2);
        let request = last_request(&model);
        assert_ne!(request.tool_choice, Some(adam_model::ToolChoice::None));
        assert!(request.tools.iter().any(|tool| tool.name() == "bash"));
        let prompt = prompt_at(&model, index + 1);
        assert_eq!(prompt.last(), Some(&user_message(question)));
        assert!(
            prompt
                .iter()
                .all(|message| message["role"] != json!("tool"))
        );
        assert_eq!(
            prompt
                .iter()
                .filter(|message| is_pending_approval_projection(message))
                .count(),
            1,
            "{prompt:#?}"
        );
        assert_eq!(
            prompt.iter().position(&is_pending_approval_projection),
            Some(1)
        );
        let system = system_contents(&model).join("\n");
        assert!(system.contains("Trusted eve runtime state"), "{system}");
        assert!(system.contains(approval_id.as_str()), "{system}");
        assert!(system.contains("bash"), "{system}");
        assert!(!system.contains("rm -rf /tmp/demo"), "{system}");
        let history = history_json(&followup.session);
        assert_eq!(
            history
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| is_pending_approval_projection(message))
                .count(),
            1
        );
        assert!(!crate::pending_input_batches::has_deferred_step_input(
            &followup.session
        ));
        assert!(crate::pending_input_batches::has_pending_input_batch(
            followup.session.state.as_ref()
        ));
        pending = followup.session;
    }

    let denied = adam_context::scoped(
        ctx,
        harness.run_step(pending, Some(respond_to(&approval_id, "cancel"))),
    )
    .await
    .unwrap();
    assert_eq!(model.calls(), followups.len() + 2);
    let request = last_request(&model);
    assert_ne!(request.tool_choice, Some(adam_model::ToolChoice::None));
    assert!(request.tools.iter().any(|tool| tool.name() == "bash"));
    let prompt = prompt_json(&model);
    assert_eq!(prompt[0], user_message("Delete the temp directory."));
    let tail = &prompt[prompt.len() - 2..];
    assert_eq!(tail[0]["role"], json!("assistant"));
    assert_eq!(
        tail[0]["content"][0],
        json!({ "type": "text", "text": "Need approval first." })
    );
    assert_eq!(tail[0]["content"][1]["type"], json!("tool-call"));
    assert_eq!(
        tail[0]["content"][2]["type"],
        json!("tool-approval-request")
    );
    assert_eq!(tail[1]["role"], json!("tool"));
    let tool_parts = tail[1]["content"].as_array().unwrap();
    assert!(
        tool_parts
            .iter()
            .any(|part| part["type"] == json!("tool-approval-response")
                && part["approved"] == json!(false)
                && part["reason"] == json!("Tool execution was denied."))
    );
    assert!(tool_parts.iter().any(|part| part["type"] == json!("tool-result")
        && part["output"]
            == json!({ "type": "execution-denied", "reason": "Tool execution was denied." })));
    assert_eq!(*executed.lock(), 0);
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        denied.session.state.as_ref()
    ));
    assert_eq!(
        history_json(&denied.session).as_array().unwrap().last(),
        Some(&assistant_text("Okay, I will not run that command."))
    );
}

#[tokio::test]
async fn executes_an_unrelated_tool_after_withdrawing_an_earlier_approval() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(vec![
                tool_call("status-call", "status", json!({})),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        } else {
            Ok(reply("ready", FinishReason::Stop))
        }
    });
    let bash_runs = StdArc::new(PlMutex::new(0));
    let status_runs = StdArc::new(PlMutex::new(0));
    let mut status = bash_tool(json!("ready"), &status_runs);
    status.name = "status".into();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![bash_tool(json!("deleted"), &bash_runs), status]),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(
            pending_approval_session("bash", json!({ "command": "pwd" }), None),
            Some(user_input("Check the status while that waits.")),
        )
        .await
        .unwrap();

    assert_eq!(*status_runs.lock(), 1);
    assert_eq!(*bash_runs.lock(), 0);
    assert!(pending_ids(&result.session).is_empty());
}

#[tokio::test]
async fn parks_a_new_question_after_withdrawing_an_earlier_approval() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Ok(vec![
            tool_call(
                "question-call",
                "ask_question",
                json!({
                    "options": [{ "id": "red", "label": "Red" }, { "id": "blue", "label": "Blue" }],
                    "prompt": "Pick a color.",
                }),
            ),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ]),
        1 => Ok(reply("Red it is.", FinishReason::Stop)),
        _ => Ok(reply("Understood, not running it.", FinishReason::Stop)),
    });
    let executed = StdArc::new(PlMutex::new(0));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![bash_tool(json!("ok"), &executed), question_tool()]),
        &model,
        &EventCollector::new(),
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(config);

    let mut question_turn = harness
        .run_step(
            pending_approval_session("bash", json!({ "command": "rm -rf /tmp/demo" }), None),
            Some(user_input("Ask me which color to use.")),
        )
        .await
        .unwrap();
    if !question_turn.next.is_park() {
        question_turn = harness.run_step(question_turn.session, None).await.unwrap();
    }
    assert!(question_turn.next.is_park(), "{:?}", question_turn.next);
    let request = last_request(&model);
    assert_ne!(request.tool_choice, Some(adam_model::ToolChoice::None));
    assert!(request.tools.iter().any(|tool| tool.name() == "bash"));
    assert_eq!(
        pending_ids(&question_turn.session),
        ids(&["question-call"]),
        "{}",
        history_json(&question_turn.session)
    );

    let answered = harness
        .run_step(
            question_turn.session,
            Some(respond_to("question-call", "red")),
        )
        .await
        .unwrap();
    assert!(pending_ids(&answered.session).is_empty());
    let answered_prompt = prompt_at(&model, 1);
    assert!(
        answered_prompt
            .iter()
            .any(|message| message["content"].to_string().contains("question-call"))
    );
    assert!(
        answered_prompt
            .iter()
            .any(|message| message["content"].to_string().contains("execution-denied"))
    );

    let denied = harness
        .run_step(answered.session, Some(respond_to("approval-1", "cancel")))
        .await
        .unwrap();
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        denied.session.state.as_ref()
    ));
    assert_eq!(
        history_json(&denied.session).as_array().unwrap().last(),
        Some(&assistant_text("Understood, not running it."))
    );
}

#[tokio::test]
async fn releases_a_message_wedged_behind_an_approval_by_an_earlier_version() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Still here!", FinishReason::Stop)));
    let mut wedged = test_session();
    wedged.state = Some(object(json!({
        "eve.runtime.deferredStepInput": { "message": "Wedged hello." },
        "eve.runtime.pendingInputBatch": {
            "requests": [serde_json::to_value(approval_request("bash", json!({ "command": "rm -rf /tmp/demo" }))).unwrap()],
            "responseMessages": serde_json::to_value(approval_response_messages("bash", json!({ "command": "rm -rf /tmp/demo" }), None)).unwrap(),
        },
    })));

    let executed = StdArc::new(PlMutex::new(0));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![bash_tool(json!("ok"), &executed)]),
        &model,
        &EventCollector::new(),
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let result = ToolLoopHarness::new(config)
        .run_step(wedged, Some(user_input("Are you there?")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    let users: Vec<JsonValue> = prompt_json(&model)
        .into_iter()
        .filter(|message| message["role"] == json!("user"))
        .collect();
    let users = serde_json::to_string(&users).unwrap();
    assert!(users.contains("Wedged hello."), "{users}");
    assert!(users.contains("Are you there?"), "{users}");
    assert!(!crate::pending_input_batches::has_deferred_step_input(
        &result.session
    ));
    assert_eq!(pending_ids(&result.session), ids(&["approval-1"]));
}

#[tokio::test]
async fn consumes_text_approval_shortcuts_without_appending_them_as_user_messages() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Approved.", FinishReason::Stop)));
    let executed = StdArc::new(PlMutex::new(0));
    let mut echo = bash_tool(json!("ok"), &executed);
    echo.name = "guarded_echo".into();
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![echo]),
        &model,
        &EventCollector::new(),
    ));

    harness
        .run_step(
            pending_approval_session("guarded_echo", json!({ "note": "text approval" }), None),
            Some(user_input("approve")),
        )
        .await
        .unwrap();

    // eve hands the AI SDK the approval response and lets it execute the call inside
    // `generate`; adam executes the approved call before the model call, so the first prompt
    // ends on eve's two messages plus the tool's result, and never on an "approve" message.
    let prompt = prompt_at(&model, 0);
    assert!(!prompt.contains(&user_message("approve")), "{prompt:#?}");
    assert_eq!(
        &prompt[..2],
        &[
            json!({
                "role": "assistant",
                "content": [
                    { "type": "tool-call", "toolCallId": "call-1", "toolName": "guarded_echo", "input": { "note": "text approval" } },
                    { "type": "tool-approval-request", "approvalId": "approval-1", "toolCallId": "call-1" },
                ],
            }),
            json!({
                "role": "tool",
                "content": [{ "type": "tool-approval-response", "approvalId": "approval-1", "approved": true }],
            }),
        ]
    );
    assert_eq!(prompt.len(), 3, "{prompt:#?}");
    assert_eq!(prompt[2]["content"][0]["type"], json!("tool-result"));
    assert_eq!(*executed.lock(), 1);
}

#[tokio::test]
async fn follow_up_message_precedes_a_late_approval_denial_in_committed_history() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(reply("Sure, here you go.", FinishReason::Stop))
        } else {
            Ok(reply("I will not run that command.", FinishReason::Stop))
        }
    });
    let executed = StdArc::new(PlMutex::new(0));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![bash_tool(json!("ok"), &executed)]),
        &model,
        &EventCollector::new(),
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let harness = ToolLoopHarness::new(config);

    let first = harness
        .run_step(
            pending_approval_session("bash", json!({ "command": "deploy --force" }), None),
            Some(user_input("Do something else")),
        )
        .await
        .unwrap();
    assert!(first.next.is_park(), "{:?}", first.next);
    assert_eq!(model.calls(), 1);
    assert_eq!(
        prompt_at(&model, 0).last(),
        Some(&user_message("Do something else"))
    );
    assert!(crate::pending_input_batches::has_pending_input_batch(
        first.session.state.as_ref()
    ));

    let denied = harness
        .run_step(first.session, Some(respond_to("approval-1", "cancel")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 2);
    assert_eq!(prompt_at(&model, 1).last().unwrap()["role"], json!("tool"));
    let history = history_json(&denied.session);
    let history = history.as_array().unwrap();
    assert_eq!(history[0], user_message("Do something else"));
    assert_eq!(history[1], assistant_text("Sure, here you go."));
    assert_eq!(
        history.last(),
        Some(&assistant_text("I will not run that command."))
    );
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        denied.session.state.as_ref()
    ));
}

// --- deferred input behind approvals, and ask_question ----------------------------------------

fn request_input_config(
    mode: RunMode,
    tools: Vec<HarnessToolDefinition>,
    model: &StdArc<ScriptedModel>,
    collector: &StdArc<EventCollector>,
) -> ToolLoopHarnessConfig {
    let mut config = scripted_config(mode, tool_map(tools), model, collector);
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    config
}

async fn defers_an_unrelated_message_behind_an_open_approval(delegated: bool) {
    let collector = EventCollector::new();
    let model = hello_model();
    let executed = StdArc::new(PlMutex::new(0));
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Task,
        vec![bash_tool(json!("ok"), &executed)],
        &model,
        &collector,
    ));
    let run = harness.run_step(
        pending_approval_session("bash", json!({ "command": "pwd" }), None),
        Some(user_input("Do something unrelated.")),
    );
    let result = if delegated {
        adam_context::scoped(delegated_context(), run).await
    } else {
        run.await
    }
    .unwrap();

    assert_eq!(model.calls(), 0);
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(pending_ids(&result.session), ids(&["approval-1"]));
    assert!(crate::pending_input_batches::has_deferred_step_input(
        &result.session
    ));
    assert!(!collector.types().contains(&"session.completed"));
}

#[tokio::test]
async fn defers_an_unrelated_message_behind_an_open_approval_in_task_mode() {
    defers_an_unrelated_message_behind_an_open_approval(false).await;
}

#[tokio::test]
async fn defers_an_unrelated_message_behind_an_open_approval_in_delegated_task_mode() {
    defers_an_unrelated_message_behind_an_open_approval(true).await;
}

async fn resolves_text_reply_before_replaying_a_deferred_task_message(approved: bool, text: &str) {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(reply("Approval resolved.", FinishReason::Stop))
        } else {
            Ok(reply("Task complete.", FinishReason::Stop))
        }
    });
    let executed = StdArc::new(PlMutex::new(0));
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Task,
        vec![bash_tool(json!("ok"), &executed)],
        &model,
        &EventCollector::new(),
    ));
    let deferred = harness
        .run_step(
            pending_approval_session("bash", json!({ "command": "pwd" }), None),
            Some(user_input("Do something unrelated.")),
        )
        .await
        .unwrap();
    let resolved = harness
        .run_step(deferred.session, Some(user_input(text)))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    // The prompt ends on the tool side of the approval. An approved call's result follows the
    // approval response as its own tool message (adam executes before the model call).
    let prompt = prompt_at(&model, 0);
    assert_eq!(prompt.last().unwrap()["role"], json!("tool"));
    assert!(
        prompt
            .iter()
            .filter(|message| message["role"] == json!("tool"))
            .flat_map(|message| message["content"].as_array().unwrap().clone())
            .any(|part| part["approvalId"] == json!("approval-1")
                && part["approved"] == json!(approved)),
        "{prompt:#?}"
    );
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        resolved.session.state.as_ref()
    ));
    assert!(crate::pending_input_batches::has_deferred_step_input(
        &resolved.session
    ));
    assert!(resolved.next.is_continue(), "{:?}", resolved.next);

    let completed = harness.run_step(resolved.session, None).await.unwrap();
    assert_eq!(model.calls(), 2);
    assert_eq!(
        prompt_at(&model, 1).last(),
        Some(&user_message("Do something unrelated."))
    );
    let StepNext::Done(done) = &completed.next else {
        panic!("expected done, got {:?}", completed.next);
    };
    assert_eq!(done.output, json!("Task complete."));
    assert_eq!(done.is_error, None);
}

#[tokio::test]
async fn resolves_text_approve_before_replaying_a_deferred_task_message() {
    resolves_text_reply_before_replaying_a_deferred_task_message(true, "approve").await;
}

#[tokio::test]
async fn resolves_text_cancel_before_replaying_a_deferred_task_message() {
    resolves_text_reply_before_replaying_a_deferred_task_message(false, "cancel").await;
}

#[tokio::test]
async fn continues_deferred_input_when_approval_resolution_raises_another_request() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(vec![
                tool_call(
                    "question-1",
                    "ask_question",
                    json!({ "prompt": "Which color?" }),
                ),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        } else {
            Ok(reply("Handled the deferred message.", FinishReason::Stop))
        }
    });
    let executed = StdArc::new(PlMutex::new(0));
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![bash_tool(json!("ok"), &executed), question_tool()],
        &model,
        &EventCollector::new(),
    ));

    let first = harness
        .run_step(
            pending_approval_session("bash", json!({ "command": "pwd" }), None),
            Some(StepInput {
                input_responses: Some(vec![InputResponse {
                    option_id: Some("cancel".into()),
                    request_id: "approval-1".into(),
                    text: None,
                }]),
                ..user_input("Use this instead.")
            }),
        )
        .await
        .unwrap();
    assert!(first.next.is_park(), "{:?}", first.next);
    assert!(crate::pending_input_batches::has_deferred_step_input(
        &first.session
    ));
    assert_eq!(
        model.calls(),
        1,
        "prepublication input cannot answer the fresh Question"
    );
    assert_eq!(pending_ids(&first.session), ids(&["question-1"]));

    let mut result = harness
        .run_step(
            first.session,
            Some(StepInput {
                input_responses: Some(vec![InputResponse {
                    request_id: "question-1".into(),
                    option_id: None,
                    text: Some("Blue".into()),
                }]),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    for _ in 0..4 {
        if !result.next.is_continue() {
            break;
        }
        result = Box::pin(harness.run_step(result.session, None))
            .await
            .unwrap();
    }
    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(!crate::pending_input_batches::has_deferred_step_input(
        &result.session
    ));
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        result.session.state.as_ref()
    ));
    assert!(
        history_json(&result.session)
            .to_string()
            .contains("Use this instead.")
    );
}

#[tokio::test]
async fn emits_input_requested_for_ask_question_and_does_not_emit_actions_requested() {
    let collector = EventCollector::new();
    let input = json!({ "options": [{ "id": "one", "label": "One" }], "prompt": "Choose one." });
    let call_input = input.clone();
    let model = ScriptedModel::new(move |_, _| {
        let mut parts = text_parts("I need a choice.");
        parts.push(tool_call("question-1", "ask_question", call_input.clone()));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Choose for me.")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(!collector.types().contains(&"actions.requested"));
    assert_eq!(
        event_json(&collector, "input.requested"),
        json!({
            "type": "input.requested",
            "data": {
                "requests": [{
                    "action": {
                        "callId": "question-1",
                        "input": input,
                        "kind": "tool-call",
                        "toolName": "ask_question",
                    },
                    "display": "select",
                    "kind": "question",
                    "options": [{ "id": "one", "label": "One" }],
                    "prompt": "Choose one.",
                    "requestId": "question-1",
                }],
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_0",
            },
        })
    );
}

fn pending_question_session(input: JsonValue) -> HarnessSession {
    let request: adam_protocol::InputRequest = serde_json::from_value(json!({
        "action": { "callId": "question-1", "input": input, "kind": "tool-call", "toolName": "ask_question" },
        "allowFreeform": true,
        "display": "select",
        "kind": "question",
        "options": input["options"],
        "prompt": input["prompt"],
        "requestId": "question-1",
    }))
    .unwrap();
    let mut session = test_session();
    session.history = messages(json!([user_message("Help me choose.")])).into();
    crate::pending_input_batches::append_pending_input_batch(
        &session,
        None,
        None,
        vec![request],
        None,
        messages(json!([{
            "role": "assistant",
            "content": [{ "type": "tool-call", "toolCallId": "question-1", "toolName": "ask_question", "input": input }],
        }])),
    )
}

fn message_received_after(collector: &EventCollector, from: usize) -> JsonValue {
    collector.events.lock()[from..]
        .iter()
        .find(|event| event.event_type() == "message.received")
        .map(|event| serde_json::to_value(event).unwrap())
        .expect("message.received")
}

#[tokio::test]
async fn delivers_a_stale_ask_question_selection_as_a_new_user_turn_while_another_question_is_pending()
 {
    let next_question = json!({
        "allowFreeform": false,
        "options": [{ "id": "alpha", "label": "Use alpha" }, { "id": "beta", "label": "Use beta" }],
        "prompt": "Which new context should I use?",
    });
    let model = ScriptedModel::new(move |_, index| {
        if index == 0 {
            Ok(vec![
                tool_call("question-2", "ask_question", next_question.clone()),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        } else {
            Ok(reply("I will use the candidate.", FinishReason::Stop))
        }
    });
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));
    let session = pending_question_session(json!({
        "allowFreeform": true,
        "options": [
            { "description": "Use the current conversation context.", "id": "current", "label": "Use current context" },
            { "description": "Use the candidate from the earlier question.", "id": "candidate", "label": "Use STALE-CANDIDATE-7Q4M" },
        ],
        "prompt": "Which context should I use?",
    }));

    let followup = harness
        .run_step(session, Some(user_input("Use current context instead.")))
        .await
        .unwrap();
    assert!(followup.next.is_park(), "{:?}", followup.next);
    assert!(crate::pending_input_batches::has_pending_input_batch(
        followup.session.state.as_ref()
    ));
    let second_turn = collector.events.lock().len();

    let result = harness
        .run_step(
            followup.session,
            Some(respond_to("question-1", "candidate")),
        )
        .await
        .unwrap();
    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        result.session.state.as_ref()
    ));
    let last = prompt_json(&model).last().cloned().unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("user"));
    assert!(
        last["content"]
            .as_str()
            .unwrap()
            .contains("STALE-CANDIDATE-7Q4M")
    );
    assert_eq!(
        message_received_after(&collector, second_turn)["data"]["message"],
        json!("Use STALE-CANDIDATE-7Q4M")
    );
}

#[tokio::test]
async fn delivers_a_stale_ask_question_selection_as_a_new_user_turn_when_nothing_is_pending() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Understood.", FinishReason::Stop)));
    let collector = EventCollector::new();
    let harness = ToolLoopHarness::new(request_input_config(
        RunMode::Conversation,
        vec![question_tool()],
        &model,
        &collector,
    ));
    let session = pending_question_session(json!({
        "allowFreeform": true,
        "options": [
            { "id": "current", "label": "Use current context" },
            { "id": "candidate", "label": "Use STALE-CANDIDATE-7Q4M" },
        ],
        "prompt": "Which context should I use?",
    }));

    let followup = harness
        .run_step(session, Some(user_input("Use current context instead.")))
        .await
        .unwrap();
    assert!(followup.next.is_park(), "{:?}", followup.next);
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        followup.session.state.as_ref()
    ));
    let second_turn = collector.events.lock().len();

    let result = harness
        .run_step(
            followup.session,
            Some(respond_to("question-1", "candidate")),
        )
        .await
        .unwrap();
    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(!crate::pending_input_batches::has_pending_input_batch(
        result.session.state.as_ref()
    ));
    let prompt = prompt_json(&model);
    let last = prompt.last().cloned().unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("user"));
    assert!(
        last["content"]
            .as_str()
            .unwrap()
            .contains("STALE-CANDIDATE-7Q4M")
    );
    assert_eq!(
        prompt
            .iter()
            .filter(|message| message["role"] == json!("tool"))
            .count(),
        1
    );
    assert_eq!(
        message_received_after(&collector, second_turn)["data"]["message"],
        json!("Use STALE-CANDIDATE-7Q4M")
    );
}

// --- gateway app attribution headers (deployment host and compaction) ---------------------------

fn identity(agent_name: Option<&str>, agent_id: &str) -> adam_protocol::RuntimeIdentity {
    adam_protocol::RuntimeIdentity {
        agent_id: agent_id.into(),
        agent_name: agent_name.map(str::to_string),
        eve_version: "0.0.0".into(),
        build: None,
    }
}

async fn gateway_request_headers(
    identity: Option<adam_protocol::RuntimeIdentity>,
    deployment_host: Option<&str>,
) -> std::collections::BTreeMap<String, String> {
    let model = ScriptedModel::with_provider("gateway", |_, _| Ok(reply("hi", FinishReason::Stop)));
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.runtime_identity = identity;
    config.deployment_host = deployment_host.map(str::to_string);
    ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("hi")))
        .await
        .unwrap();
    model.requests.lock()[0].headers.clone()
}

fn assert_eve_user_agent(headers: &mut std::collections::BTreeMap<String, String>) {
    let user_agent = headers.remove("user-agent").expect("user-agent");
    assert!(
        user_agent.starts_with("eve/") && user_agent.len() > 4,
        "{user_agent}"
    );
}

fn header_map(entries: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

#[tokio::test]
async fn sets_x_title_and_http_referer_headers_for_gateway_routed_string_models() {
    let mut headers = gateway_request_headers(
        Some(identity(Some("Weather Agent"), "weather-agent")),
        Some("my-agent.vercel.app"),
    )
    .await;
    assert_eve_user_agent(&mut headers);
    assert_eq!(
        headers,
        header_map(&[
            ("http-referer", "https://my-agent.vercel.app"),
            ("x-title", "Weather Agent"),
        ])
    );
}

#[tokio::test]
async fn falls_back_to_agentid_when_agentname_is_not_set() {
    let mut headers = gateway_request_headers(Some(identity(None, "weather-agent")), None).await;
    assert_eve_user_agent(&mut headers);
    assert_eq!(headers, header_map(&[("x-title", "weather-agent")]));
}

/// eve reads `VERCEL_PROJECT_PRODUCTION_URL || VERCEL_URL` at request time; adam resolves the same
/// precedence once into `ToolLoopHarnessConfig::deployment_host` (`deployment_host_from_env`).
#[tokio::test]
async fn uses_vercel_url_when_vercel_project_production_url_is_not_set() {
    let mut headers = gateway_request_headers(
        Some(identity(Some("My Agent"), "my-agent")),
        Some("preview-123.vercel.app"),
    )
    .await;
    assert_eve_user_agent(&mut headers);
    assert_eq!(
        headers,
        header_map(&[
            ("http-referer", "https://preview-123.vercel.app"),
            ("x-title", "My Agent"),
        ])
    );
}

#[tokio::test]
async fn sets_the_eve_user_agent_when_no_app_attribution_is_available() {
    let mut headers = gateway_request_headers(None, None).await;
    assert_eve_user_agent(&mut headers);
    assert!(headers.is_empty(), "{headers:?}");
}

#[tokio::test]
async fn derives_compaction_attribution_from_the_compaction_model() {
    let main = ScriptedModel::with_provider("anthropic.messages", |_, _| {
        Ok(reply("hi", FinishReason::Stop))
    });
    let compactor =
        ScriptedModel::with_provider("gateway", |_, _| Ok(reply("summary", FinishReason::Stop)));
    let main_shared: SharedModel = main.clone();
    let compactor_shared: SharedModel = compactor.clone();
    let resolve: ResolveModelFn = Arc::new(move |reference, _instance| {
        let model = if reference.model.id == "compaction-model" {
            compactor_shared.clone()
        } else {
            main_shared.clone()
        };
        Box::pin(async move { Ok(model) })
    });
    let mut config =
        ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolve);
    config.clock = Arc::new(TestClock);
    config.handle_event = Some(EventCollector::new().emit_fn());
    config.runtime_identity = Some(identity(Some("Weather Agent"), "weather-agent"));
    config.deployment_host = Some("my-agent.vercel.app".into());
    let mut session = compacting_session();
    let mut compaction_reference = model_reference();
    compaction_reference.model.id = "compaction-model".into();
    session.agent.compaction_model_reference = Some(compaction_reference);

    ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("hi")))
        .await
        .unwrap();

    assert!(main.requests.lock()[0].headers.is_empty());
    let mut headers = compactor.requests.lock()[0].headers.clone();
    assert_eve_user_agent(&mut headers);
    assert_eq!(
        headers,
        header_map(&[
            ("http-referer", "https://my-agent.vercel.app"),
            ("x-title", "Weather Agent"),
        ])
    );
}

// --- prompt caching ---------------------------------------------------------------------------

fn cache_marker() -> JsonValue {
    json!({
        "anthropic": { "cacheControl": { "type": "ephemeral" } },
        "bedrock": { "cachePoint": { "type": "default" } },
    })
}

fn session_with_model(id: &str, provider_options: Option<JsonValue>) -> HarnessSession {
    let mut session = test_session();
    let reference = session.agent.model_reference.as_mut().unwrap();
    reference.model.id = id.into();
    reference.model.provider_options =
        provider_options.map(|value| serde_json::from_value(value).unwrap());
    session.agent.system = String::new();
    session
}

fn add_tool() -> HarnessToolDefinition {
    inline_tool("add", json!("42"))
}

async fn first_provider_options(
    provider: &'static str,
    session: HarnessSession,
) -> Option<JsonObject> {
    let model = ScriptedModel::with_provider(provider, |_, _| Ok(reply("ok", FinishReason::Stop)));
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add_tool()]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("hi")))
    .await
    .unwrap();
    model.requests.lock()[0].provider_options.clone()
}

#[tokio::test]
async fn gateway_auto_path_merges_gateway_caching_auto_into_provideroptions_for_string_model_ids() {
    let options = first_provider_options(
        "gateway",
        session_with_model("anthropic/claude-sonnet-4-5", None),
    )
    .await;
    assert_eq!(
        options,
        Some(object(json!({ "gateway": { "caching": "auto" } })))
    );
}

#[tokio::test]
async fn gateway_auto_path_preserves_author_provided_gateway_order() {
    let options = first_provider_options(
        "gateway",
        session_with_model(
            "anthropic/claude-sonnet-4-5",
            Some(json!({ "gateway": { "order": ["anthropic", "bedrock"] } })),
        ),
    )
    .await;
    assert_eq!(
        options,
        Some(object(
            json!({ "gateway": { "order": ["anthropic", "bedrock"], "caching": "auto" } })
        ))
    );
}

#[tokio::test]
async fn gateway_auto_path_respects_author_override_of_gateway_caching() {
    let options = first_provider_options(
        "gateway",
        session_with_model(
            "anthropic/claude-sonnet-4-5",
            Some(json!({ "gateway": { "caching": false } })),
        ),
    )
    .await;
    assert_eq!(
        options,
        Some(object(json!({ "gateway": { "caching": false } })))
    );
}

#[tokio::test]
async fn threads_the_active_caller_into_openai_provider_options_across_turns() {
    let auth: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "oidc",
        "principalId": "user_123",
        "principalType": "user",
    }))
    .unwrap();
    let mut next_auth = auth.clone();
    next_auth.principal_id = "user_456".into();
    let model = ScriptedModel::with_provider("gateway", |_, _| Ok(reply("ok", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add_tool()]),
        &model,
        &EventCollector::new(),
    ));
    let first_auth = auth.clone();
    let ctx = context_with(move |ctx| {
        ctx.set(&adam_context::keys::AUTH_KEY, Some(first_auth));
    });
    let session = session_with_model(
        "openai/gpt-5.6-sol",
        Some(json!({ "openai": { "store": false } })),
    );

    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(session, Some(user_input("hi"))),
    )
    .await
    .unwrap();
    ctx.lock()
        .set(&adam_context::keys::AUTH_KEY, Some(next_auth.clone()));
    adam_context::scoped(
        ctx,
        harness.run_step(first.session, Some(user_input("again"))),
    )
    .await
    .unwrap();

    let requests = model.requests.lock();
    for (request, auth) in requests.iter().zip([&auth, &next_auth]) {
        assert_eq!(
            request.provider_options,
            Some(object(json!({
                "gateway": { "caching": "auto" },
                "openai": {
                    "safetyIdentifier": crate::provider_safety::invocation_owner_key(Some(auth)),
                    "store": false,
                },
            })))
        );
    }
}

#[tokio::test]
async fn anthropic_direct_path_marks_the_last_tool_without_dropping_approval() {
    let model = ScriptedModel::with_provider("anthropic.messages", |_, _| {
        Ok(vec![
            tool_call("call-1", "add", json!({})),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let collector = EventCollector::new();
    let mut add = add_tool();
    add.approval = Some(Approval::always());
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add]),
        &model,
        &collector,
    ));

    let result = adam_context::scoped(
        test_context(),
        harness.run_step(test_session(), Some(user_input("hi"))),
    )
    .await
    .unwrap();

    let request = last_request(&model);
    let last_tool = serde_json::to_value(request.tools.last().unwrap()).unwrap();
    assert_eq!(
        last_tool["provider_options"],
        cache_marker(),
        "{:#?}",
        serde_json::to_value(&request.tools).unwrap()
    );
    // The approval gate survives the cache marking: the call parks for a user decision.
    assert!(result.next.is_park(), "{:?}", result.next);
    let requested = event_json(&collector, "input.requested");
    assert_eq!(
        requested["data"]["requests"][0]["kind"],
        json!("tool-approval")
    );
}

#[tokio::test]
async fn anthropic_direct_path_preparestep_marks_last_user_and_last_assistant_messages() {
    let model = ScriptedModel::with_provider("anthropic.messages", |_, _| {
        Ok(reply("ok", FinishReason::Stop))
    });
    let mut session = test_session();
    session.history = messages(json!([
        user_message("a"),
        { "role": "assistant", "content": "b" },
    ]))
    .into();
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add_tool()]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("c")))
    .await
    .unwrap();

    let prompt = prompt_json(&model);
    assert_eq!(prompt.len(), 3, "{prompt:#?}");
    assert_eq!(prompt[0].get("providerOptions"), None);
    assert_eq!(prompt[1]["providerOptions"], cache_marker());
    assert_eq!(prompt[2]["providerOptions"], cache_marker());
}

#[tokio::test]
async fn none_path_direct_openai_instance_gets_no_caching_changes() {
    let model =
        ScriptedModel::with_provider("openai.chat", |_, _| Ok(reply("ok", FinishReason::Stop)));
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add_tool()]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(test_session(), Some(user_input("hi")))
    .await
    .unwrap();

    let request = last_request(&model);
    assert_eq!(request.provider_options, None);
    let last_tool = serde_json::to_value(request.tools.last().unwrap()).unwrap();
    assert_eq!(last_tool.get("provider_options"), None);
}

// --- attachment staging + hydration -----------------------------------------------------------

struct MockSandboxAccess(StdArc<dyn adam_definitions::sandbox::SandboxSession>);

impl adam_context::sandbox_access::SandboxAccess for MockSandboxAccess {
    fn capture_state(
        &self,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::sandbox::SandboxBackendSessionState, adam_definitions::BoxError>,
    > {
        Box::pin(async {
            Ok(adam_definitions::sandbox::SandboxBackendSessionState {
                backend_name: "mock".into(),
                metadata: JsonObject::new(),
                session_key: "sbx_tool_loop".into(),
            })
        })
    }
    fn get(
        &self,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            Option<StdArc<dyn adam_definitions::sandbox::SandboxSession>>,
            adam_definitions::BoxError,
        >,
    > {
        let session = self.0.clone();
        Box::pin(async move { Ok(Some(session)) })
    }
    fn delete(
        &self,
        _options: adam_definitions::sandbox::SandboxDeleteOptions,
    ) -> adam_definitions::BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> adam_definitions::BoxFuture<'_, Result<(), adam_definitions::BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, _identifier: &str) -> Box<dyn adam_definitions::skill::SkillHandle> {
        unimplemented!("attachment staging never mounts skills")
    }
}

/// Runs one conversation step with `parts` as the message inside a context carrying a mock
/// sandbox; returns the sandbox, the step result and the model.
async fn run_with_sandbox(
    text: &str,
    bytes: Vec<u8>,
    filename: &str,
    media_type: &str,
) -> (
    StdArc<crate::attachment_staging::tests::MockSandbox>,
    StepResult,
    StdArc<ScriptedModel>,
) {
    let (session, sandbox) = crate::attachment_staging::tests::mock_sandbox();
    let access: StdArc<dyn adam_context::sandbox_access::SandboxAccess> =
        StdArc::new(MockSandboxAccess(session));
    let ctx = context_with(move |ctx| {
        ctx.set(&adam_context::keys::SANDBOX_KEY, access);
    });
    let model = ok_model();
    let result = adam_context::scoped(
        ctx,
        ok_harness(RunMode::Conversation, &model).run_step(
            test_session(),
            Some(StepInput {
                message: Some(UserContent::Parts(vec![
                    serde_json::from_value(json!({ "type": "text", "text": text })).unwrap(),
                    adam_protocol::UserContentPart::File {
                        data: adam_protocol::FileData::Bytes(bytes),
                        filename: Some(filename.into()),
                        media_type: media_type.into(),
                        provider_options: None,
                    },
                ])),
                ..StepInput::default()
            }),
        ),
    )
    .await
    .unwrap();
    (sandbox, result, model)
}

fn user_parts(message: &ModelMessage) -> Vec<adam_protocol::UserContentPart> {
    let ModelMessage::User {
        content: adam_protocol::UserMessageContent::Parts(parts),
        ..
    } = message
    else {
        panic!("expected a multi-part user message, got {message:?}");
    };
    parts.clone()
}

fn history_file_ref(result: &StepResult) -> adam_protocol::attachments::SandboxRef {
    let parts = user_parts(&result.session.history[0]);
    let data = parts
        .iter()
        .find_map(|part| match part {
            adam_protocol::UserContentPart::File { data, .. } => Some(data.clone()),
            _ => None,
        })
        .expect("a file part in history");
    let adam_protocol::FileData::Url(url) = data else {
        panic!("expected a sandbox ref URL, got {data:?}");
    };
    assert!(adam_protocol::attachments::is_sandbox_ref_url(&url));
    adam_protocol::attachments::decode_sandbox_ref(&url).unwrap()
}

#[tokio::test]
async fn stages_inlinable_filepart_bytes_into_the_sandbox_hydrates_them_as_bytes_for_the_model_call_and_persists_refs_not_bytes_to_session_history()
 {
    let mut image = vec![0x89u8; 1024];
    image[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    image[16..20].copy_from_slice(&1u32.to_be_bytes());
    image[20..24].copy_from_slice(&1u32.to_be_bytes());
    let (sandbox, result, model) =
        run_with_sandbox("describe the image", image.clone(), "logo.png", "image/png").await;

    let writes = sandbox.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].content, image);

    let reference = history_file_ref(&result);
    assert_eq!(reference.media_type, "image/png");
    assert_eq!(reference.size, image.len() as u64);
    assert!(
        regex::Regex::new(r"^/workspace/attachments/[0-9a-f]{16}/logo\.png$")
            .unwrap()
            .is_match(&reference.path),
        "{}",
        reference.path
    );

    let request = last_request(&model);
    let file = user_parts(&request.messages[0])
        .into_iter()
        .find_map(|part| match part {
            adam_protocol::UserContentPart::File {
                data, media_type, ..
            } => Some((data, media_type)),
            _ => None,
        })
        .expect("a file part reaches the model");
    assert_eq!(file.0, adam_protocol::FileData::Bytes(image));
    assert_eq!(file.1, "image/png");
}

#[tokio::test]
async fn stages_non_inlinable_filepart_bytes_into_the_sandbox_and_hands_the_model_a_text_reference_instead_of_bytes()
 {
    let csv = b"id,name\n1,alpha\n".to_vec();
    let (sandbox, result, model) =
        run_with_sandbox("summarize", csv.clone(), "report.csv", "text/csv").await;

    let writes = sandbox.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].content, csv);
    let reference = history_file_ref(&result);
    assert_eq!(reference.media_type, "text/csv");

    let prompt = prompt_json(&model);
    assert_eq!(
        prompt[0]["content"],
        json!([
            { "type": "text", "text": "summarize" },
            { "type": "text", "text": format!("Attached file {} (text/csv)", reference.path) },
        ])
    );
}

// --- streamed provider retries (`tool-loop-stream-retry.integration.test.ts`) -----------------

fn retry_session() -> HarnessSession {
    let mut session = test_session();
    session.history = messages(json!([
        user_message("Complete the long task."),
        { "role": "assistant", "content": "Prior work is complete." },
    ]))
    .into();
    session
}

fn overloaded_stream(partial: Option<&str>) -> Vec<ModelStreamPart> {
    let mut parts = vec![ModelStreamPart::StreamStart {
        warnings: Vec::new(),
    }];
    if let Some(partial) = partial {
        parts.extend(text_parts(partial));
    }
    parts.push(ModelStreamPart::Error {
        message: "Overloaded".into(),
        error_type: Some("overloaded_error".into()),
    });
    parts
}

fn event_field(collector: &EventCollector, event_type: &str, field: &str) -> Vec<JsonValue> {
    events_of(collector, event_type)
        .into_iter()
        .map(|event| event["data"][field].clone())
        .collect()
}

#[tokio::test]
async fn retries_an_overloaded_stream_and_preserves_prior_task_work() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(overloaded_stream(Some("Discard this partial response.")))
        } else {
            Ok(reply("Recovered answer.", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(retry_session(), Some(user_input("Continue.")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!("Recovered answer."));
    assert_eq!(done.is_error, None);
    let history = history_json(&result.session);
    assert!(
        history
            .as_array()
            .unwrap()
            .contains(&json!({ "role": "assistant", "content": "Prior work is complete." }))
    );
    assert!(history.to_string().contains("Recovered answer."));
    assert!(
        !history
            .to_string()
            .contains("Discard this partial response.")
    );
    assert_eq!(
        event_field(&collector, "message.appended", "messageDelta"),
        vec![
            json!("Discard this partial response."),
            json!("Recovered answer.")
        ]
    );
    assert_eq!(
        event_field(&collector, "message.completed", "message"),
        vec![json!("Recovered answer.")]
    );
    assert_eq!(events_of(&collector, "step.started").len(), 1);
    assert_eq!(events_of(&collector, "step.completed").len(), 1);
    for failed in ["step.failed", "turn.failed", "session.failed"] {
        assert!(events_of(&collector, failed).is_empty(), "{failed}");
    }
}

#[tokio::test]
async fn fails_once_after_the_overloaded_retries_and_reissues_are_exhausted() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| Ok(overloaded_stream(None)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(retry_session(), Some(user_input("Continue.")))
        .await
        .unwrap();

    // Three short retries in each of the six calls of the turn's budget.
    assert_eq!(model.calls(), 18);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    assert_eq!(done.output["code"], json!("model_call_unavailable"));
    assert_eq!(done.output["effect"], json!("none"));
    let turn_failed = event_json(&collector, "turn.failed");
    assert_eq!(
        turn_failed["data"]["message"],
        json!("The model provider is overloaded or timing out upstream of AI Gateway.")
    );
    assert_eq!(turn_failed["data"]["failure"], done.output);
    for failed in ["step.failed", "turn.failed", "session.failed"] {
        assert_eq!(events_of(&collector, failed).len(), 1, "{failed}");
    }
}

// --- model request envelope accounting (`tool-loop-request-envelope.integration.test.ts`) -----

fn envelope_session() -> HarnessSession {
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.agent.model_reference.as_mut().unwrap().model.id = "task".into();
    let mut summary = model_reference();
    summary.model.id = "summary".into();
    session.agent.compaction_model_reference = Some(summary);
    session.compaction = CompactionConfig {
        recent_window_size: 0,
        threshold: 10_000,
        ..CompactionConfig::default()
    };
    session
}

fn set_tenant_instructions(ctx: &adam_context::SharedContext, repetitions: usize) -> String {
    let content = "tenant business policy ".repeat(repetitions);
    let mut instructions = indexmap::IndexMap::new();
    instructions.insert(
        "tenant".to_string(),
        messages(json!([{ "role": "system", "content": content }])),
    );
    ctx.lock().set(
        &adam_context::keys::SESSION_DYNAMIC_INSTRUCTIONS_KEY,
        instructions,
    );
    content
}

/// A harness whose `summary` reference resolves to `summary` and everything else to `task`.
fn envelope_harness(
    task: &StdArc<ScriptedModel>,
    summary: &StdArc<ScriptedModel>,
) -> ToolLoopHarness {
    let task: SharedModel = task.clone();
    let summary: SharedModel = summary.clone();
    let resolve: ResolveModelFn = Arc::new(move |reference, _instance| {
        let model = if reference.model.id == "summary" {
            summary.clone()
        } else {
            task.clone()
        };
        Box::pin(async move { Ok(model) })
    });
    let mut config =
        ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolve);
    config.clock = Arc::new(TestClock);
    config.deployment_host = None;
    ToolLoopHarness::new(config)
}

fn request_text(request: &ModelRequest) -> String {
    let system: Vec<&str> = request.system.iter().map(|m| m.content.as_str()).collect();
    format!(
        "{}\n{}",
        system.join("\n"),
        serde_json::to_string(&request.messages).unwrap()
    )
}

#[tokio::test]
async fn preserves_provider_usage_for_stable_instructions_and_compacts_when_they_grow() {
    let ctx = context_with(|_| {});
    set_tenant_instructions(&ctx, 600);
    let task = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Done.");
        parts.push(finish(FinishReason::Stop, usage(8_000, 0)));
        Ok(parts)
    });
    let summary =
        ScriptedModel::new(|_, _| Ok(reply("Earlier work is summarized.", FinishReason::Stop)));
    let harness = envelope_harness(&task, &summary);

    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(envelope_session(), Some(user_input("First task."))),
    )
    .await
    .unwrap();
    let second = adam_context::scoped(
        ctx.clone(),
        harness.run_step(first.session.clone(), Some(user_input("Second task."))),
    )
    .await
    .unwrap();
    assert_eq!(summary.calls(), 0);
    assert_eq!(
        second.session.compaction.last_known_input_tokens,
        Some(8_000)
    );
    assert_eq!(
        crate::request_envelope::get_request_envelope_tokens(&second.session),
        crate::request_envelope::get_request_envelope_tokens(&first.session)
    );

    let policy = set_tenant_instructions(&ctx, 1_400);
    let third = adam_context::scoped(
        ctx,
        harness.run_step(second.session, Some(user_input("Third task."))),
    )
    .await
    .unwrap();
    assert_eq!(summary.calls(), 1);
    assert_eq!(task.calls(), 3);
    let text = request_text(&task.requests.lock()[2]);
    assert!(text.contains(&policy));
    assert!(text.contains("Earlier work is summarized."));
    assert!(!history_json(&third.session).to_string().contains(&policy));
}

#[tokio::test]
async fn does_not_let_a_persisted_announcement_mask_later_instruction_growth() {
    let announcement = "Available skill description ".repeat(600);
    let ctx = skills_context(&announcement);
    let task = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Done.");
        parts.push(finish(FinishReason::Stop, usage(8_000, 0)));
        Ok(parts)
    });
    let summary =
        ScriptedModel::new(|_, _| Ok(reply("Earlier work is summarized.", FinishReason::Stop)));
    let harness = envelope_harness(&task, &summary);

    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(envelope_session(), Some(user_input("First task."))),
    )
    .await
    .unwrap();
    assert_eq!(summary.calls(), 0);
    assert!(
        history_json(&first.session)
            .to_string()
            .contains("Available skill description")
    );

    set_tenant_instructions(&ctx, 600);
    adam_context::scoped(
        ctx,
        harness.run_step(first.session, Some(user_input("Second task."))),
    )
    .await
    .unwrap();
    assert_eq!(summary.calls(), 1);
}

#[tokio::test]
async fn rechecks_instructions_added_before_an_empty_response_retry() {
    let ctx = context_with(|_| {});
    let grow = ctx.clone();
    let task = ScriptedModel::new(move |_, index| {
        if index == 0 {
            set_tenant_instructions(&grow, 1_400);
            // Close without a terminal Finish: this is a real no-output failure, not a
            // root model choosing a successful quiet Stop.
            Ok(vec![ModelStreamPart::StreamStart {
                warnings: Vec::new(),
            }])
        } else {
            Ok(reply("Recovered after compaction.", FinishReason::Stop))
        }
    });
    let summary =
        ScriptedModel::new(|_, _| Ok(reply("Checkpoint before retry.", FinishReason::Stop)));
    let harness = envelope_harness(&task, &summary);
    let mut session = envelope_session();
    session.compaction.last_known_input_tokens = Some(8_000);
    session.compaction.last_known_prompt_message_count = Some(1);
    session.history = messages(json!([user_message("Earlier task.")])).into();

    let result = adam_context::scoped(
        ctx,
        harness.run_step(session, Some(user_input("Continue."))),
    )
    .await
    .unwrap();

    assert_eq!(summary.calls(), 1);
    assert_eq!(task.calls(), 2);
    assert!(request_text(&task.requests.lock()[1]).contains("Checkpoint before retry."));
    let last = history_json(&result.session)
        .as_array()
        .unwrap()
        .last()
        .cloned()
        .unwrap();
    assert_eq!(last["role"], json!("assistant"));
    assert!(last["content"].is_array(), "{last}");
}

// --- cancellation (`tool-loop-cancellation.integration.test.ts`) ------------------------------

const FAILURE_EVENT_TYPES: [&str; 3] = ["step.failed", "turn.failed", "session.failed"];

/// Streams a partial text block, fires `on_started`, then never finishes (until aborted).
struct HangingModel {
    on_started: Box<dyn Fn() + Send + Sync>,
}

impl LanguageModel for HangingModel {
    fn provider(&self) -> &str {
        "eve-integration-mock"
    }
    fn model_id(&self) -> &str {
        "integration-model"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        use futures::StreamExt as _;
        let parts = vec![
            ModelStreamPart::StreamStart {
                warnings: Vec::new(),
            },
            ModelStreamPart::TextStart {
                id: "text-1".into(),
                provider_metadata: None,
            },
            ModelStreamPart::TextDelta {
                id: "text-1".into(),
                delta: "Working on it".into(),
            },
        ];
        (self.on_started)();
        Box::pin(async move {
            let stream: ModelStream = Box::pin(
                futures::stream::iter(parts.into_iter().map(Ok)).chain(futures::stream::pending()),
            );
            Ok(stream)
        })
    }
}

fn assert_no_failure_events(collector: &EventCollector) {
    let types = collector.types();
    for failure in FAILURE_EVENT_TYPES {
        assert!(!types.contains(&failure), "{failure}: {types:?}");
    }
}

#[tokio::test]
async fn aborting_mid_stream_settles_with_the_canonical_cancellation_and_no_failure_events() {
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
        .run_step(test_session(), Some(user_input("Do a lot of work")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_no_failure_events(&collector);
}

#[tokio::test]
async fn forwards_a_live_signal_to_executing_tools_and_discards_the_straggler_result() {
    let abort = CancelToken::new();
    let trigger = abort.clone();
    let tool_signal_aborted = StdArc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = StdArc::clone(&tool_signal_aborted);
    let mut wait = HarnessToolDefinition::new(
        "wait_for_cancel",
        "Waits until the turn is cancelled.",
        object(json!({ "type": "object" })),
    );
    wait.execute = Some(HarnessToolDefinition::execute_fn(move |_input, options| {
        let trigger = trigger.clone();
        let observed = StdArc::clone(&observed);
        async move {
            trigger.cancel();
            options.abort.cancelled().await;
            observed.store(true, std::sync::atomic::Ordering::SeqCst);
            Err(adam_definitions::tool::ToolError::message(
                "The turn was cancelled.",
            ))
        }
    }));
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("call-wait-1", "wait_for_cancel", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![wait]),
        &model,
        &collector,
    );
    config.abort = Some(abort);

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("wait for cancel")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_eq!(model.calls(), 1);
    assert!(tool_signal_aborted.load(std::sync::atomic::Ordering::SeqCst));
    assert_no_failure_events(&collector);
}

#[tokio::test]
async fn leaves_behavior_unchanged_when_the_signal_never_aborts() {
    let run = |abort: Option<CancelToken>| async move {
        let model = ScriptedModel::new(|_, _| {
            let mut parts = text_parts("All done.");
            parts.push(finish(FinishReason::Stop, usage(1, 1)));
            Ok(parts)
        });
        let collector = EventCollector::new();
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        );
        config.abort = abort;
        let result = ToolLoopHarness::new(config)
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();
        (result, collector.types())
    };
    let (inert, inert_types) = run(Some(CancelToken::new())).await;
    let (bare, bare_types) = run(None).await;
    assert_eq!(inert.next.is_park(), bare.next.is_park());
    assert!(bare.next.is_park(), "{:?}", bare.next);
    assert_eq!(inert_types, bare_types);
}

#[tokio::test]
async fn agent_wide_approval_parks_an_ungated_tool_and_revalidates_current_policy_after_reload() {
    use adam_definitions::approval::ApprovalStatus;
    for deny_on_resume in [false, true] {
        let model = ScriptedModel::new(|_, index| {
            Ok(if index == 0 {
                vec![
                    tool_call("root-gated", "bash", json!({"command":"write"})),
                    finish(FinishReason::ToolCalls, ModelUsage::default()),
                ]
            } else {
                reply("Finished", FinishReason::Stop)
            })
        });
        let executed = StdArc::new(PlMutex::new(0));
        let tools = tool_map(vec![bash_tool(json!("written"), &executed)]);
        let mut config = scripted_config(
            RunMode::Conversation,
            tools.clone(),
            &model,
            &EventCollector::new(),
        );
        config.agent_approval = Some(Approval::always().request_policy().clone());
        let ctx = test_context();
        let parked = adam_context::scoped(
            ctx.clone(),
            ToolLoopHarness::new(config).run_step(test_session(), Some(user_input("Write it"))),
        )
        .await
        .unwrap();
        assert!(parked.next.is_park());
        assert_eq!(*executed.lock(), 0);
        let id = pending_ids(&parked.session)
            .into_iter()
            .next()
            .expect("agent policy must create an approval request");
        let persisted = serde_json::to_vec(&parked.session).unwrap();
        let mut current =
            scripted_config(RunMode::Conversation, tools, &model, &EventCollector::new());
        current.agent_approval = Some(if deny_on_resume {
            Arc::new(|_| {
                Box::pin(async {
                    Ok(ApprovalStatus::Denied {
                        reason: Some("Agent policy changed".into()),
                    })
                })
            })
        } else {
            Approval::always().request_policy().clone()
        });
        let resumed = adam_context::scoped(
            ctx,
            ToolLoopHarness::new(current).run_step(
                serde_json::from_slice(&persisted).unwrap(),
                Some(StepInput {
                    input_responses: Some(vec![adam_protocol::InputResponse {
                        request_id: id,
                        option_id: Some("approve".into()),
                        text: None,
                    }]),
                    ..Default::default()
                }),
            ),
        )
        .await
        .unwrap();
        assert_eq!(*executed.lock(), u32::from(!deny_on_resume));
        if deny_on_resume {
            assert!(
                serde_json::to_string(&resumed.session.history)
                    .unwrap()
                    .contains("Agent policy changed")
            );
        }
    }
}

/// Historical-batch cases load the pre-hold checkpoint shape explicitly. Current producers
/// keep approvals live; this fixture does not emit a fabricated current completion or native cut.
fn legacy_completed_approval_snapshot(session: HarnessSession) -> HarnessSession {
    if crate::prompt_selection::current_approval_hold(&session)
        .unwrap()
        .is_none()
        || crate::prompt_selection::current_question_hold(&session)
            .unwrap()
            .is_some()
        || crate::coordination::get_pending_coordination_batch(session.state.as_ref()).is_some()
    {
        return session;
    }
    let state = get_harness_emission_state(session.state.as_ref());
    crate::emission_state::set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            assistant_output_started: None,
            session_started: state.session_started,
            sequence: state.sequence + 1,
            step_index: 0,
            turn_id: String::new(),
        },
    )
}
