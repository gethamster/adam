//! `tool-loop.test.ts` "unsupported provider tool recovery" and the remaining "empty model
//! response recovery" cases, ported 1:1 on the scripted model.

use super::*;
use crate::types::{HarnessInstrumentation, PrepareAttemptInput, RuntimeContextInput};

/// eve's `createGatewayUnsupportedToolError`: a gateway 400 whose routing attempts name the
/// provider tool types the upstream rejected.
pub(super) fn unsupported_tool_error() -> ModelError {
    let body = json!({
        "error": { "message": "Bad Request", "type": "AI_APICallError" },
        "providerMetadata": {
            "gateway": {
                "routing": {
                    "originalModelId": "anthropic/claude-opus-4.7",
                    "modelAttempts": [{
                        "canonicalSlug": "anthropic/claude-opus-4.7",
                        "success": false,
                        "providerAttempts": [
                            {
                                "provider": "anthropic",
                                "success": false,
                                "error": "Service temporarily unavailable",
                                "statusCode": 503,
                            },
                            {
                                "provider": "bedrock",
                                "success": false,
                                "error": "tool type 'web_search_20250305' is not supported for this model",
                                "statusCode": 400,
                            },
                        ],
                    }],
                },
            },
        },
    });
    ModelError::ApiCall {
        retryable: None,
        provider: "gateway".into(),
        status: 400,
        message: "Bad Request".into(),
        body: body.to_string(),
        data: Some(body),
    }
}

fn empty_other() -> Vec<ModelStreamPart> {
    vec![finish(FinishReason::Other, ModelUsage::default())]
}

pub(super) fn web_search_tool() -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new("web_search", "Web search.", object(json!({})));
    tool.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        availability: Vec::new(),
        handling: Some(crate::execute_tool::PreparedToolHandling::ProviderTool {
            provider: adam_definitions::tool::WebSearchProvider::Parallel,
        }),
        presentation: None,
    });
    tool
}

fn opus_session() -> HarnessSession {
    let mut session = session_with_model("anthropic/claude-opus-4.7", None);
    session.agent.system = "You are a test assistant.".into();
    session
}

fn tool_names(request: &ModelRequest) -> Vec<String> {
    request
        .tools
        .iter()
        .map(|tool| tool.name().to_string())
        .collect()
}

fn system_text(request: &ModelRequest) -> String {
    serde_json::to_string(&request.system).unwrap()
}

fn recovery_harness(
    model: &StdArc<ScriptedModel>,
    tools: Vec<HarnessToolDefinition>,
    collector: &StdArc<EventCollector>,
) -> ToolLoopHarness {
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(tools),
        model,
        collector,
    ))
}

/// Records every attempt scope and runtime-context resolution.
#[derive(Default)]
struct RecordingInstrumentation {
    attempts: PlMutex<Vec<PrepareAttemptInput>>,
    contexts: PlMutex<Vec<RuntimeContextInput>>,
    captures_model_input: bool,
}

impl HarnessInstrumentation for RecordingInstrumentation {
    fn prepare_attempt(
        &self,
        input: PrepareAttemptInput,
    ) -> Option<Arc<dyn crate::types::AttemptScope>> {
        self.attempts.lock().push(input);
        None
    }
    fn captures_model_input(&self) -> bool {
        self.captures_model_input
    }
    fn resolve_runtime_context(
        &self,
        input: &RuntimeContextInput,
    ) -> Result<JsonObject, adam_definitions::BoxError> {
        self.contexts.lock().push(input.clone());
        let attempt = if input
            .instructions
            .as_deref()
            .is_some_and(|text| text.contains("not available"))
        {
            "retry"
        } else {
            "original"
        };
        Ok(object(json!({ "test.attempt": attempt })))
    }
}

fn count(collector: &EventCollector, event_type: &str) -> usize {
    collector
        .types()
        .into_iter()
        .filter(|kind| *kind == event_type)
        .count()
}

// --- unsupported provider tool recovery -------------------------------------------------------

#[tokio::test]
async fn keeps_the_degraded_toolset_when_the_dropped_tool_retry_comes_back_empty() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Err(unsupported_tool_error()),
        1 => Ok(empty_other()),
        _ => Ok(reply("ok", FinishReason::Stop)),
    });
    let collector = EventCollector::new();
    let instrumentation = StdArc::new(RecordingInstrumentation::default());
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42")), web_search_tool()]),
        &model,
        &collector,
    );
    config.instrumentation = Some(instrumentation.clone());

    let result = ToolLoopHarness::new(config)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 3);
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(count(&collector, "turn.failed"), 0);
    let reissue = model.requests.lock()[2].clone();
    let tools = tool_names(&reissue);
    assert!(!tools.contains(&"web_search".to_string()), "{tools:?}");
    assert!(tools.contains(&"add".to_string()), "{tools:?}");
    assert!(system_text(&reissue).contains("web_search"));
    let attempts = instrumentation.attempts.lock();
    assert_eq!(
        attempts[2].runtime_context.get("eve.retry.reason"),
        Some(&json!("model_reply_empty"))
    );
}

#[tokio::test]
async fn parks_recoverably_when_the_dropped_tool_retry_and_every_reissue_come_back_empty() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Err(unsupported_tool_error()),
        _ => Ok(empty_other()),
    });
    let collector = EventCollector::new();

    let result = recovery_harness(&model, vec![web_search_tool()], &collector)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    // The rejected call, the call without the tool, and the five reissues of the turn's budget.
    assert_eq!(model.calls(), 7);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{types:?}");
    }
    assert!(
        event_json(&collector, "step.failed")["data"]["message"]
            .as_str()
            .unwrap()
            .contains("did not return a response")
    );
}

#[tokio::test]
async fn parks_without_another_reissue_when_a_tool_rejection_repeats_after_an_empty_reply() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Ok(empty_other()),
        _ => Err(unsupported_tool_error()),
    });
    let collector = EventCollector::new();

    let result = recovery_harness(&model, vec![web_search_tool()], &collector)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    // The empty reply, its reissue (rejected), and the call without the tool (rejected again).
    // The same request is refused each time, so it is not reissued, and the session stays open.
    assert_eq!(model.calls(), 3);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    assert!(types.contains(&"step.failed"), "{types:?}");
    assert!(types.contains(&"session.waiting"), "{types:?}");
    assert!(!types.contains(&"session.failed"), "{types:?}");
}

#[tokio::test]
async fn retries_with_the_offending_tool_dropped_and_a_one_shot_system_note() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Err(unsupported_tool_error()),
        _ => Ok(reply("ok", FinishReason::Stop)),
    });
    let collector = EventCollector::new();
    let instrumentation = StdArc::new(RecordingInstrumentation::default());
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42")), web_search_tool()]),
        &model,
        &collector,
    );
    config.instrumentation = Some(instrumentation.clone());

    let result = ToolLoopHarness::new(config)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    assert_eq!(instrumentation.contexts.lock().len(), 2);
    assert!(
        instrumentation
            .contexts
            .lock()
            .iter()
            .all(|context| context.model_input.is_none()),
        "the model input is not snapshotted unless a resolver can read it"
    );
    let attempts = instrumentation.attempts.lock();
    assert_eq!(
        attempts.iter().map(|a| a.attempt_index).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for absent in ["session.failed", "turn.failed", "step.failed"] {
        assert!(!types.contains(&absent), "{types:?}");
    }
    assert_eq!(count(&collector, "step.started"), 1);
    let retry = model.requests.lock()[1].clone();
    let tools = tool_names(&retry);
    assert!(!tools.contains(&"web_search".to_string()), "{tools:?}");
    assert!(tools.contains(&"add".to_string()), "{tools:?}");
    assert_eq!(
        attempts[0].runtime_context.get("test.attempt"),
        Some(&json!("original"))
    );
    assert_eq!(
        attempts[1].runtime_context.get("test.attempt"),
        Some(&json!("retry"))
    );
    let note = system_text(&retry);
    assert!(note.contains("web_search"), "{note}");
    assert!(note.contains("not available"), "{note}");
}

#[tokio::test]
async fn parks_without_a_reissue_when_the_recovery_retry_is_also_refused() {
    let model = failing_model(unsupported_tool_error);
    let collector = EventCollector::new();

    let result = recovery_harness(&model, vec![web_search_tool()], &collector)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
}

#[tokio::test]
async fn does_not_drop_tools_when_the_error_is_unrelated_to_unsupported_provider_tools() {
    let model = failing_model(|| ModelError::other("Model blew up"));
    let collector = EventCollector::new();

    recovery_harness(&model, vec![inline_tool("add", json!("42"))], &collector)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    // The first call and the five reissues of the turn's budget, each with every tool.
    assert_eq!(model.calls(), 6);
    for request in model.requests.lock().iter() {
        assert!(tool_names(request).contains(&"add".to_string()));
        assert!(!system_text(request).contains("not available"));
    }
    assert!(collector.types().contains(&"session.waiting"));
}

// --- empty model response recovery ------------------------------------------------------------

fn reissue_tail(model: &ScriptedModel) -> JsonValue {
    prompt_at(model, 1).last().unwrap().clone()
}

async fn run_empty_then_success(
    ctx: adam_context::SharedContext,
    mode: RunMode,
    session: HarnessSession,
    message: &str,
) -> StdArc<ScriptedModel> {
    let model = empty_then_success(empty_other());
    let harness = ToolLoopHarness::new(scripted_config(
        mode,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));
    adam_context::scoped(ctx, harness.run_step(session, Some(user_input(message))))
        .await
        .unwrap();
    model
}

fn assert_retry_nudge(tail: &JsonValue, offers_sentinel: bool) {
    assert_eq!(tail["kind"], json!("execution.retry"), "{tail}");
    assert_eq!(tail["role"], json!("user"), "{tail}");
    let content = tail["content"].to_string();
    assert_eq!(
        content.contains(adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL),
        offers_sentinel,
        "{content}"
    );
    if !offers_sentinel {
        assert!(content.contains("was not delivered"), "{content}");
    }
}

#[tokio::test]
async fn offers_conditional_delivery_on_an_empty_response_retry_for_a_scheduled_turn() {
    let model = run_empty_then_success(
        schedule_context(),
        RunMode::Conversation,
        test_session(),
        "Check for alerts.",
    )
    .await;
    assert_retry_nudge(&reissue_tail(&model), true);
}

#[tokio::test]
async fn does_not_offer_silent_delivery_on_an_initiating_task_retry() {
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::keys::TURN_TASK_DELIVERY_KEY,
            adam_tasks::TaskDeliveryPhase::Initiating,
        );
    });
    let model =
        run_empty_then_success(ctx, RunMode::Conversation, test_session(), "[Task state]").await;
    assert_retry_nudge(&reissue_tail(&model), false);
}

#[tokio::test]
async fn offers_silent_delivery_on_a_user_auth_scheduled_initiating_retry() {
    let ctx = scheduled_user_context();
    ctx.lock().set(
        &adam_context::keys::TURN_TASK_DELIVERY_KEY,
        adam_tasks::TaskDeliveryPhase::Initiating,
    );
    let model =
        run_empty_then_success(ctx, RunMode::Conversation, test_session(), "[Task state]").await;
    assert!(
        reissue_tail(&model)["content"]
            .to_string()
            .contains(adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL)
    );
}

#[tokio::test]
async fn does_not_offer_conditional_delivery_on_a_scheduled_retry_with_an_output_schema() {
    let mut session = test_session();
    session.output_schema = Some(object(json!({ "type": "object" })));
    let model = run_empty_then_success(
        schedule_context(),
        RunMode::Task,
        session,
        "Check for alerts.",
    )
    .await;
    assert_retry_nudge(&reissue_tail(&model), false);
}

/// eve: "permits fresh reads in the empty-response retry instruction". The nudge is one static
/// message covering both concerns (fresh reads, no repeat writes); this checks the read half and
/// that it no longer reads as an outright ban on every tool call, as adam's older wording did.
#[tokio::test]
async fn permits_fresh_reads_in_the_empty_response_retry_instruction() {
    let model = run_empty_then_success(
        context_with(|_| {}),
        RunMode::Conversation,
        test_session(),
        "Read the report again and tell me how many rows it has now.",
    )
    .await;
    let content = reissue_tail(&model)["content"].to_string();
    assert!(
        content.contains("use the appropriate read tools to get fresh results"),
        "{content}"
    );
    assert!(
        !content.to_lowercase().contains("do not re-run tools"),
        "{content}"
    );
}

/// eve: "warns the model not to repeat a completed write".
#[tokio::test]
async fn warns_the_model_not_to_repeat_a_completed_write() {
    let model = run_empty_then_success(
        context_with(|_| {}),
        RunMode::Conversation,
        test_session(),
        "Update the report.",
    )
    .await;
    let content = reissue_tail(&model)["content"].to_string();
    assert!(
        content.contains("Do not repeat writes or other side effects that already completed"),
        "{content}"
    );
}

/// The stream closes after metadata without any output (`NoOutputGeneratedError`).
fn no_output_stream() -> Vec<ModelStreamPart> {
    vec![ModelStreamPart::StreamStart {
        warnings: Vec::new(),
    }]
}

#[tokio::test]
async fn reissues_once_and_recovers_when_the_stream_rejects_with_no_output_generated_error() {
    let model = empty_then_success(no_output_stream());
    let collector = EventCollector::new();
    let instrumentation = StdArc::new(RecordingInstrumentation::default());
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.instrumentation = Some(instrumentation.clone());

    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 2);
    assert!(
        history_json(&result.session)
            .to_string()
            .contains("Here is your answer."),
    );
    assert_eq!(count(&collector, "turn.failed"), 0);
    assert_eq!(count(&collector, "step.started"), 1);
    assert_eq!(count(&collector, "step.completed"), 1);
    assert_eq!(
        instrumentation.attempts.lock()[1]
            .runtime_context
            .get("eve.retry.reason"),
        Some(&json!("model_reply_empty"))
    );
    assert_retry_nudge(&reissue_tail(&model), false);
}

#[tokio::test]
async fn surfaces_the_empty_response_failure_when_every_reissue_of_the_rejecting_stream_rejects() {
    let model = ScriptedModel::new(|_, _| Ok(no_output_stream()));
    let collector = EventCollector::new();

    let result = recovery_harness(&model, Vec::new(), &collector)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 6);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{types:?}");
    }
    assert!(
        event_json(&collector, "step.failed")["data"]["message"]
            .as_str()
            .unwrap()
            .contains("did not return a response")
    );
}

#[tokio::test]
async fn resolvers_receive_the_final_model_input_when_the_trace_captures_content() {
    let model = ScriptedModel::new(|_, index| match index {
        0 => Err(unsupported_tool_error()),
        _ => Ok(reply("ok", FinishReason::Stop)),
    });
    let collector = EventCollector::new();
    let instrumentation = StdArc::new(RecordingInstrumentation {
        captures_model_input: true,
        ..Default::default()
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42")), web_search_tool()]),
        &model,
        &collector,
    );
    config.instrumentation = Some(instrumentation.clone());

    ToolLoopHarness::new(config)
        .run_step(opus_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    let contexts = instrumentation.contexts.lock();
    assert_eq!(contexts.len(), 2);
    let requests = model.requests.lock();
    for (context, request) in contexts.iter().zip(requests.iter()) {
        let input = context.model_input.as_ref().expect("model input captured");
        let messages = input["messages"].as_array().expect("messages");
        assert_eq!(
            serde_json::to_value(&request.messages).unwrap(),
            input["messages"]
        );
        assert_eq!(messages.len(), context.message_count);
        assert_eq!(messages.last().unwrap()["role"], json!("user"));
        assert!(
            serde_json::to_string(messages).unwrap().contains("Hi"),
            "{messages:?}"
        );
        let instructions = input["instructions"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| {
                input["instructions"]["content"]
                    .as_str()
                    .expect("instruction text")
                    .to_owned()
            });
        assert_eq!(Some(instructions.as_str()), context.instructions.as_deref());
    }
    // The retry's one-shot system note is part of the input the resolver saw.
    assert!(
        contexts[1]
            .model_input
            .as_ref()
            .unwrap()
            .to_string()
            .contains("not available")
    );
}
