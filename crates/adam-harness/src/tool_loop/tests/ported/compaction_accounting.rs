//! `harness/tool-loop-compaction-accounting.test.ts`, ported 1:1. eve mocks `generateText` (the
//! summarizer) and `ToolLoopAgent`; adam routes both through one [`ScriptedModel`] and tells
//! them apart by the compaction system prompt.

use super::*;
use crate::compaction_prompt::COMPACTION_SYSTEM_PROMPT;
use crate::request_envelope::get_request_envelope_tokens;

fn is_summary(request: &ModelRequest) -> bool {
    serde_json::to_string(&request.system)
        .unwrap()
        .contains(&COMPACTION_SYSTEM_PROMPT[..40])
}

/// Summaries answer `summary`; turn calls replay `turns` in order (the last one repeats).
fn accounting_model(
    summary: &'static str,
    turns: Vec<Vec<ModelStreamPart>>,
) -> StdArc<ScriptedModel> {
    let turn_index = StdArc::new(PlMutex::new(0usize));
    ScriptedModel::new(move |request, _| {
        if is_summary(request) {
            return Ok(reply(summary, FinishReason::Stop));
        }
        let mut index = turn_index.lock();
        let parts = turns[(*index).min(turns.len() - 1)].clone();
        *index += 1;
        Ok(parts)
    })
}

fn summary_requests(model: &ScriptedModel) -> Vec<ModelRequest> {
    model
        .requests
        .lock()
        .iter()
        .filter(|request| is_summary(request))
        .cloned()
        .collect()
}

fn turn_requests(model: &ScriptedModel) -> Vec<ModelRequest> {
    model
        .requests
        .lock()
        .iter()
        .filter(|request| !is_summary(request))
        .cloned()
        .collect()
}

fn done(input_tokens: u64) -> Vec<ModelStreamPart> {
    let mut parts = text_parts("Done.");
    parts.push(finish(FinishReason::Stop, usage(input_tokens, 0)));
    parts
}

fn accounting_session(recent_window_size: usize, threshold: u64) -> HarnessSession {
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.continuation_token = "http:test-session".into();
    session.session_id = "test-session".into();
    session.compaction.recent_window_size = recent_window_size;
    session.compaction.threshold = threshold;
    session
}

fn accounting_harness(
    model: &StdArc<ScriptedModel>,
    tools: Vec<HarnessToolDefinition>,
) -> ToolLoopHarness {
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(tools),
        model,
        &EventCollector::new(),
    ))
}

fn assert_summary_head(session: &HarnessSession) {
    let history = history_json(session);
    assert_eq!(
        history[0],
        json!({
            "content": "Summary of our conversation so far:",
            "kind": "context.compaction",
            "role": "user",
        })
    );
    assert_eq!(history[1]["role"], json!("assistant"));
    assert!(
        history[1].to_string().contains("\"summary\""),
        "{}",
        history[1]
    );
}

fn tenant_context(repeat: usize) -> adam_context::SharedContext {
    context_with(|ctx| {
        let mut instructions = indexmap::IndexMap::new();
        instructions.insert(
            "tenant".to_string(),
            messages(json!([{ "role": "system", "content": "tenant policy ".repeat(repeat) }])),
        );
        ctx.set(
            &adam_context::keys::SESSION_DYNAMIC_INSTRUCTIONS_KEY,
            instructions,
        );
    })
}

#[tokio::test]
async fn keeps_private_memory_out_of_the_summary_while_retaining_its_attributed_record() {
    use adam_context::memory_state::{
        MemoryRecallBatch, apply_memory_recall_batches, create_memory_lock,
        project_memory_history_from_session_state, validate_memory_recall_result,
    };
    use adam_definitions::memory::{
        MemoryRecallMessage, MemoryScopeValue, MemoryTurnContext, MemoryVisibility,
    };
    let lock = create_memory_lock(
        "app",
        &MemoryScopeValue::One("user_1".into()),
        "profile",
        MemoryTurnContext {
            id: "turn_0".into(),
            input: Vec::new(),
            sequence: 0,
        },
        MemoryVisibility::Scope,
    )
    .unwrap();
    let recalled = apply_memory_recall_batches(
        &[MemoryRecallBatch {
            lock,
            messages: validate_memory_recall_result(
                Some(&[MemoryRecallMessage {
                    content: "PRIVATE_MEMORY_SENTINEL".into(),
                    id: Some("profile".into()),
                }]),
                "profile",
            )
            .unwrap(),
            operation_id: "recall_1".into(),
        }],
        &[],
        None,
    )
    .unwrap();
    let model = accounting_model("ordinary summary", vec![done(0)]);
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    );
    config.history_projector = Some(Arc::new(|messages, state| {
        project_memory_history_from_session_state(messages, state).unwrap()
    }));
    // Afford the protected request envelope while forcing actual public-history
    // summarization; an irreducible floor refusal cannot test memory privacy.
    let mut session = accounting_session(0, 2_000);
    session.history = recalled.history.into();
    session.history.push(ModelMessage::user_text(format!(
        "ordinary {}",
        "conversation ".repeat(2_000)
    )));
    assert!(crate::token_estimate::estimate_tokens(&session.history) > 2_000.0);
    session.state = Some(recalled.state);

    let result = ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("continue")))
        .await
        .unwrap();

    let summaries = summary_requests(&model);
    assert_eq!(summaries.len(), 1);
    let prompt = serde_json::to_string(&summaries[0].messages).unwrap();
    assert!(!prompt.contains("PRIVATE_MEMORY_SENTINEL"), "{prompt}");
    let history = history_json(&result.session).to_string();
    assert!(history.contains("PRIVATE_MEMORY_SENTINEL"), "{history}");
    assert!(history.contains("eve.memory"), "{history}");
}

#[tokio::test]
async fn compacts_before_the_continuation_step_when_structured_tool_results_were_appended() {
    let model = accounting_model(
        "summary",
        vec![
            vec![
                tool_call("call-1", "add", json!({ "value": "a".repeat(400) })),
                finish(FinishReason::ToolCalls, usage(100, 0)),
            ],
            done(0),
        ],
    );
    let harness = accounting_harness(
        &model,
        vec![inline_tool(
            "add",
            json!({ "nested": { "value": "b".repeat(400) } }),
        )],
    );

    let first = harness
        .run_step(
            accounting_session(10, 500),
            Some(user_input("Compute something")),
        )
        .await
        .unwrap();

    assert!(first.next.is_continue(), "{:?}", first.next);
    assert_eq!(first.session.compaction.last_known_input_tokens, Some(100));
    assert_eq!(
        first.session.compaction.last_known_prompt_message_count,
        Some(1)
    );

    let second = harness.run_step(first.session, None).await.unwrap();

    assert_eq!(summary_requests(&model).len(), 1);
    assert_summary_head(&second.session);
}

#[tokio::test]
async fn counts_synthesized_pending_input_tool_responses_when_checking_for_compaction() {
    let model = accounting_model("summary", vec![reply("Resolved.", FinishReason::Stop)]);
    let harness = accounting_harness(&model, vec![inline_tool("add", json!("42"))]);
    let mut base = accounting_session(10, 101);
    base.compaction.last_known_input_tokens = Some(100);
    base.compaction.last_known_prompt_message_count = Some(1);
    base.history = vec![ModelMessage::user_text("Previous exact prompt")].into();
    let request: adam_protocol::InputRequest = serde_json::from_value(json!({
        "action": {
            "callId": "question-call",
            "input": { "prompt": "Pick one." },
            "kind": "tool-call",
            "toolName": "ask_question",
        },
        "display": "select",
        "kind": "question",
        "prompt": "Pick one.",
        "requestId": "question-call",
    }))
    .unwrap();
    let session = crate::pending_input_batches::append_pending_input_batch(
        &base,
        None,
        None,
        vec![request],
        None,
        Vec::new(),
    );

    let result = harness
        .run_step(
            session,
            Some(StepInput {
                input_responses: Some(vec![
                    serde_json::from_value(
                        json!({ "optionId": "yes", "requestId": "question-call" }),
                    )
                    .unwrap(),
                ]),
                ..StepInput::default()
            }),
        )
        .await
        .unwrap();

    assert_eq!(summary_requests(&model).len(), 1);
    assert_summary_head(&result.session);
}

#[tokio::test]
async fn keeps_tool_results_verbatim_across_steps_so_history_is_append_only() {
    let large_output = json!({ "value": "x".repeat(200_000) });
    let model = accounting_model(
        "summary",
        vec![
            vec![
                tool_call("call-1", "add", json!({})),
                finish(FinishReason::ToolCalls, usage(100, 0)),
            ],
            done(0),
        ],
    );
    let harness = accounting_harness(&model, vec![inline_tool("add", large_output.clone())]);

    let first = harness
        .run_step(
            accounting_session(10, 100_000_000),
            Some(user_input("Read a big file")),
        )
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);

    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);

    let history = history_json(&second.session);
    let tool_result = history
        .as_array()
        .unwrap()
        .iter()
        .find(|message| {
            message["role"] == json!("tool") && message["content"][0]["toolCallId"] == "call-1"
        })
        .expect("the tool result survives");
    assert_eq!(tool_result["content"][0]["output"]["value"], large_output);
}

#[tokio::test]
async fn compacts_history_when_dynamic_instructions_grow_the_request_envelope() {
    let model = accounting_model("summary", vec![done(0)]);
    let harness = accounting_harness(&model, vec![inline_tool("add", json!("42"))]);
    let dynamic_instructions = "tenant business policy ".repeat(1000);
    let ctx = context_with(|ctx| {
        let mut instructions = indexmap::IndexMap::new();
        instructions.insert(
            "tenant".to_string(),
            messages(json!([{ "role": "system", "content": dynamic_instructions }])),
        );
        ctx.set(
            &adam_context::keys::SESSION_DYNAMIC_INSTRUCTIONS_KEY,
            instructions,
        );
    });
    let mut session = accounting_session(0, 10_000);
    session.compaction.last_known_input_tokens = Some(8000);
    session.compaction.last_known_prompt_message_count = Some(1);
    session.history = vec![ModelMessage::user_text(
        "earlier conversation ".repeat(1000),
    )]
    .into();

    adam_context::scoped(ctx, harness.run_step(session, Some(user_input("continue"))))
        .await
        .unwrap();

    let turn = turn_requests(&model);
    assert!(
        serde_json::to_string(&turn[0].system)
            .unwrap()
            .contains(dynamic_instructions.trim_end()),
    );
    assert_eq!(summary_requests(&model).len(), 1);
}

// --- final request envelope compaction ---------------------------------------------------------

#[tokio::test]
async fn does_not_double_count_stable_instructions_on_later_turns() {
    let model = accounting_model("summary", vec![done(8_000)]);
    let harness = accounting_harness(&model, vec![inline_tool("add", json!("42"))]);
    let ctx = tenant_context(1_000);

    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(accounting_session(0, 10_000), Some(user_input("First"))),
    )
    .await
    .unwrap();
    assert!(get_request_envelope_tokens(&first.session).unwrap() > 3_000.0);

    let second = adam_context::scoped(
        ctx.clone(),
        harness.run_step(first.session.clone(), Some(user_input("Second"))),
    )
    .await
    .unwrap();
    assert_eq!(summary_requests(&model).len(), 0);
    assert_eq!(
        get_request_envelope_tokens(&second.session),
        get_request_envelope_tokens(&first.session)
    );

    let grown = tenant_context(2_000);
    adam_context::scoped(
        grown,
        harness.run_step(second.session, Some(user_input("Third"))),
    )
    .await
    .unwrap();
    assert_eq!(summary_requests(&model).len(), 1);
}

#[tokio::test]
async fn counts_dynamic_schemas_resolved_by_step_started_before_calling_the_model() {
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::keys::SESSION_ID_KEY,
            "test-session".to_string(),
        );
    });
    let schema_description = "connector catalog field ".repeat(1_000);
    let metadata: Vec<adam_context::dynamic_tool_metadata::PersistedDynamicToolMetadata> =
        serde_json::from_value(json!([{
            "name": "catalog",
            "resolverSlug": "connector",
            "entryKey": "catalog",
            "description": "Connector catalog",
            "inputSchema": { "type": "object", "description": schema_description },
            "callbacks": { "execute": { "closure": {} } },
        }]))
        .unwrap();
    let model = accounting_model("summary", vec![done(8_000)]);
    let collector = EventCollector::new();
    let hook_ctx = ctx.clone();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &collector,
    );
    config.handle_event = Some(hooked_emit(&collector, move |event| {
        if event.event_type() == "step.started" {
            hook_ctx.lock().set(
                &adam_context::keys::SESSION_DYNAMIC_TOOL_METADATA_KEY,
                metadata.clone(),
            );
        }
        Ok(())
    }));
    let mut session = accounting_session(0, 10_000);
    session.compaction.last_known_input_tokens = Some(8_000);
    session.compaction.last_known_prompt_message_count = Some(1);
    session.history = vec![ModelMessage::user_text("earlier")].into();

    adam_context::scoped(
        ctx,
        ToolLoopHarness::new(config).run_step(session, Some(user_input("continue"))),
    )
    .await
    .unwrap();

    assert_eq!(summary_requests(&model).len(), 1);
    let types = collector.types();
    let position = |kind: &str| types.iter().position(|t| *t == kind).unwrap();
    assert!(
        position("compaction.requested") > position("step.started"),
        "{types:?}"
    );
    let turn = turn_requests(&model);
    assert!(
        turn[0].tools.iter().any(|tool| tool.name() == "catalog"),
        "{:?}",
        turn[0]
    );
}

#[tokio::test]
async fn does_not_count_a_capability_filtered_tool_that_the_provider_never_sees() {
    use adam_definitions::tool::ToolAvailabilityCondition;
    let model = accounting_model("summary", vec![done(8_000)]);
    let mut hidden = HarnessToolDefinition::new(
        "hidden",
        "private catalog ".repeat(10_000),
        object(json!({ "type": "object" })),
    );
    hidden.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
        handling: None,
        presentation: None,
    });
    let harness = accounting_harness(&model, vec![hidden]);
    let mut session = accounting_session(0, 10_000);
    session.compaction.last_known_input_tokens = Some(8_000);
    session.compaction.last_known_prompt_message_count = Some(1);
    session.history = vec![ModelMessage::user_text("earlier")].into();

    harness
        .run_step(session, Some(user_input("continue")))
        .await
        .unwrap();

    assert_eq!(summary_requests(&model).len(), 0);
    let turn = turn_requests(&model);
    assert!(!turn[0].tools.iter().any(|tool| tool.name() == "hidden"));
}

#[tokio::test]
async fn settles_a_compaction_callback_failure_without_reissuing_the_model() {
    let model = accounting_model("summary", vec![done(10)]);
    let calls = StdArc::new(PlMutex::new(0u32));
    let counter = StdArc::clone(&calls);
    let collector = EventCollector::new();
    let mut cfg = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    cfg.on_compaction = Some(Arc::new(move || {
        *counter.lock() += 1;
        Err(HarnessError::Message("memory recall failed".into()))
    }));
    let harness = ToolLoopHarness::new(cfg);
    let mut session = accounting_session(0, 100);
    session.history = vec![ModelMessage::user_text("history ".repeat(1_000))].into();
    session.compaction.threshold = 100_000;
    session.compaction.last_known_input_tokens = Some(150_000);
    session.compaction.last_known_prompt_message_count = Some(session.history.len());

    let failed = harness
        .run_step(session, Some(user_input("continue")))
        .await
        .unwrap();
    assert!(failed.next.is_park());
    assert!(
        failed
            .settled_turn
            .as_ref()
            .is_some_and(|turn| turn.is_error == Some(true))
    );
    assert!(collector.events.lock().iter().any(|event| matches!(event,
        StreamEventBody::StepFailed(data) if data.message == "memory recall failed"
    )));
    assert_eq!(events_of(&collector, "turn.failed").len(), 1);
    assert_eq!(*calls.lock(), 1);
    assert!(turn_requests(&model).is_empty());
}
