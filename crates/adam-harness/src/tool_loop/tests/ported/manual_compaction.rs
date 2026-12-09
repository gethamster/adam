//! `harness/tool-loop.test.ts` compaction cases that eve drives through mocked
//! `shouldCompact`/`compactMessages`: manual clear/compact, the authored compaction model, and the
//! pre-compaction model view. adam runs the real compaction against one scripted model and tells
//! the summarizer request apart by the compaction system prompt; a session whose last known input
//! is over its threshold stands in for `shouldCompact() === true`.

use super::*;
use crate::compaction_prompt::COMPACTION_SYSTEM_PROMPT;

pub(super) fn is_summary(request: &ModelRequest) -> bool {
    serde_json::to_string(&request.system)
        .unwrap()
        .contains(&COMPACTION_SYSTEM_PROMPT[..40])
}

fn prompt_text(request: &ModelRequest) -> String {
    serde_json::to_string(&request.messages).unwrap()
}

/// Summaries answer `summary` (or fail when `fail_summary`); turn calls answer `answer`.
fn compaction_model(answer: &'static str, fail_summary: bool) -> StdArc<ScriptedModel> {
    ScriptedModel::new(move |request, _| {
        if is_summary(request) {
            if fail_summary {
                return Err(ModelError::other("summary failed"));
            }
            return Ok(reply("summary", FinishReason::Stop));
        }
        Ok(reply(answer, FinishReason::Stop))
    })
}

pub(super) fn summary_requests(model: &ScriptedModel) -> Vec<ModelRequest> {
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

pub(super) fn user(content: &str) -> ModelMessage {
    serde_json::from_value(json!({ "content": content, "kind": "user", "role": "user" })).unwrap()
}

fn assistant(content: &str) -> ModelMessage {
    serde_json::from_value(json!({ "content": content, "role": "assistant" })).unwrap()
}

fn hiding_projector(hidden: &'static str) -> crate::history_view::HistoryViewProjector {
    Arc::new(move |messages: &[ModelMessage], _state| {
        messages
            .iter()
            .filter(|message| *message != &user(hidden))
            .cloned()
            .collect()
    })
}

fn manual_session(history: Vec<ModelMessage>) -> HarnessSession {
    let mut session = test_session();
    session.session_id = "test-session".into();
    session.compaction.last_known_input_tokens = Some(9_000);
    session.compaction.last_known_prompt_message_count = Some(2);
    session.compaction.recent_window_size = 10;
    session.compaction.threshold = 100_000;
    session.history = history.into();
    session
}

fn counting_resolver(
    model: &StdArc<ScriptedModel>,
    fail: bool,
) -> (ResolveModelFn, StdArc<PlMutex<Vec<String>>>) {
    let seen = StdArc::new(PlMutex::new(Vec::new()));
    let log = StdArc::clone(&seen);
    let model: SharedModel = model.clone();
    let resolve: ResolveModelFn = Arc::new(move |reference: RuntimeModelReference, _instance| {
        log.lock().push(reference.model.id.clone());
        let model = model.clone();
        Box::pin(async move {
            if fail {
                return Err(HarnessError::message("model unavailable"));
            }
            Ok(model)
        })
    });
    (resolve, seen)
}

fn cleared_compaction() -> crate::types::CompactionConfig {
    crate::types::CompactionConfig {
        recent_window_size: 10,
        threshold: 100_000,
        ..crate::types::CompactionConfig::default()
    }
}

#[tokio::test]
async fn clears_static_and_dynamic_user_instructions_without_rerunning_lifecycle_events() {
    let collector = EventCollector::new();
    let model = compaction_model("unused", false);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let (resolve, resolved) = counting_resolver(&model, false);
    config.resolve_model = resolve;
    config.clear_only = true;
    let mut session = manual_session(vec![
        user("Static user instructions."),
        user("Dynamic user instructions."),
        assistant("old reply"),
    ]);
    config.session_usage_limit = Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
        Ok(usage
            .window
            .input_tokens
            .saturating_sub(usage.window.cache_read_tokens)
            >= 1_000)
    }));
    session.output_schema = Some(object(json!({ "type": "string" })));
    session.state = Some(object(json!({ "retained": "yes" })));

    let result = ToolLoopHarness::new(config)
        .run_step(session.clone(), None)
        .await
        .unwrap();

    assert!(result.next.is_park());
    assert!(result.session.history.is_empty());
    assert_eq!(result.session.compaction, cleared_compaction());
    assert_eq!(result.session.agent, session.agent);
    assert_eq!(
        result.session.continuation_token,
        session.continuation_token
    );
    assert_eq!(result.session.limits, session.limits);
    assert_eq!(result.session.output_schema, session.output_schema);
    assert_eq!(result.session.session_id, session.session_id);
    assert_eq!(result.session.state_value("retained"), Some(&json!("yes")));
    assert_eq!(
        collector.compatibility_types(),
        vec!["context.cleared", "session.waiting"]
    );
    assert_eq!(
        event_json(&collector, "context.cleared")["data"],
        json!({ "sequence": 0, "sessionId": "test-session", "turnId": "turn_0" })
    );
    assert!(resolved.lock().is_empty());
    assert_eq!(model.calls(), 0);
}

#[tokio::test]
async fn compacts_user_instructions_as_ordinary_history_without_starting_a_model_turn() {
    let collector = EventCollector::new();
    let model = compaction_model("unused", false);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.compact_only = true;
    config.history_projector = Some(hiding_projector("Hidden internal context."));
    let compactions = StdArc::new(PlMutex::new(0u32));
    let counter = StdArc::clone(&compactions);
    config.on_compaction = Some(Arc::new(move || {
        *counter.lock() += 1;
        Ok(Vec::new())
    }));
    let session = manual_session(vec![
        user("Static user instructions."),
        user("Hidden internal context."),
        user("Dynamic user instructions."),
        assistant("old reply"),
    ]);

    let result = ToolLoopHarness::new(config)
        .run_step(session, None)
        .await
        .unwrap();

    assert!(result.next.is_park());
    // eve's mocked `compactMessages` returns only the summary head; the real one also keeps the
    // forced one-message recent window and replays the last real user message after it.
    let history = history_json(&result.session);
    assert_eq!(history.as_array().unwrap().len(), 4, "{history}");
    assert_eq!(
        history[2],
        json!({ "content": "old reply", "role": "assistant" })
    );
    assert_eq!(
        history[3],
        json!({ "content": "Dynamic user instructions.", "kind": "user", "role": "user" })
    );
    assert_eq!(
        history[0],
        json!({
            "content": "Summary of our conversation so far:",
            "kind": "context.compaction",
            "role": "user",
        })
    );
    assert!(history[1].to_string().contains("summary"), "{history}");
    assert_eq!(result.session.compaction, cleared_compaction());
    let summaries = summary_requests(&model);
    assert_eq!(summaries.len(), 1);
    let summarized = prompt_text(&summaries[0]);
    // `old reply` stays in the recent window rather than the summarized part.
    for visible in ["Static user instructions.", "Dynamic user instructions."] {
        assert!(summarized.contains(visible), "{summarized}");
    }
    assert!(!summarized.contains("Hidden internal context."));
    assert_eq!(*compactions.lock(), 1);
    assert!(turn_requests(&model).is_empty());
    assert_eq!(
        collector.compatibility_types(),
        vec![
            "compaction.requested",
            "compaction.completed",
            "session.waiting"
        ]
    );
}

#[tokio::test]
async fn returns_an_empty_session_to_its_waiting_boundary_after_manual_compaction() {
    let collector = EventCollector::new();
    let model = compaction_model("unused", false);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.compact_only = true;
    let session = manual_session(Vec::new());

    let result = ToolLoopHarness::new(config)
        .run_step(session.clone(), None)
        .await
        .unwrap();

    assert!(result.next.is_park());
    assert_eq!(result.session, session);
    assert_eq!(collector.compatibility_types(), vec!["session.waiting"]);
    assert_eq!(model.calls(), 0);
}

#[tokio::test]
async fn returns_a_failed_manual_compaction_to_its_waiting_boundary() {
    let collector = EventCollector::new();
    let model = compaction_model("unused", true);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.compact_only = true;
    let session = manual_session(vec![user("old message")]);

    let result = ToolLoopHarness::new(config)
        .run_step(session.clone(), None)
        .await
        .unwrap();

    assert!(result.next.is_park());
    assert_eq!(result.session, session);
    assert_eq!(
        collector.compatibility_types(),
        vec!["compaction.requested", "session.waiting"]
    );
    assert!(turn_requests(&model).is_empty());
}

#[tokio::test]
async fn returns_a_failed_manual_model_resolution_to_its_waiting_boundary() {
    let collector = EventCollector::new();
    let model = compaction_model("unused", false);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let (resolve, _) = counting_resolver(&model, true);
    config.resolve_model = resolve;
    config.compact_only = true;
    let session = manual_session(vec![user("old message")]);

    let result = ToolLoopHarness::new(config)
        .run_step(session.clone(), None)
        .await
        .unwrap();

    assert!(result.next.is_park());
    assert_eq!(result.session, session);
    assert_eq!(collector.compatibility_types(), vec!["session.waiting"]);
    assert_eq!(model.calls(), 0);
}

fn reference_with_id(id: &str) -> RuntimeModelReference {
    let mut reference = model_reference();
    reference.model.id = id.into();
    reference
}

#[tokio::test]
async fn uses_the_authored_compaction_model_when_one_is_configured() {
    let collector = EventCollector::new();
    let model = compaction_model("Got it.", false);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let (resolve, resolved) = counting_resolver(&model, false);
    config.resolve_model = resolve;
    let mut session = manual_session(vec![user("old message"), assistant("old reply")]);
    session.agent.compaction_model_reference = Some(reference_with_id("summary-model"));
    session.agent.model_reference = Some(reference_with_id("main-model"));
    // eve forces `shouldCompact`; adam crosses the threshold with the last known input.
    session.compaction.last_known_input_tokens = Some(200_000);

    ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    let resolved = resolved.lock().clone();
    assert!(
        resolved.contains(&"summary-model".to_string()),
        "{resolved:?}"
    );
    assert!(resolved.contains(&"main-model".to_string()), "{resolved:?}");
    let summaries = summary_requests(&model);
    assert_eq!(summaries.len(), 1);
    let summarized = prompt_text(&summaries[0]);
    // eve asserts the mocked `compactMessages` input; the real summarizer only sees the part
    // older than the recent window.
    assert!(summarized.contains("old message"), "{summarized}");
}

#[tokio::test]
async fn resolves_model_and_step_capabilities_before_compacting_the_final_request() {
    let model = compaction_model("done", false);
    let step_views = StdArc::new(PlMutex::new(Vec::<Vec<ModelMessage>>::new()));
    let model_views = StdArc::new(PlMutex::new(Vec::<Vec<ModelMessage>>::new()));
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    let views = StdArc::clone(&step_views);
    config.handle_event = Some(Arc::new(move |event, messages| {
        if matches!(event, StreamEventBody::StepStarted(_)) {
            views.lock().push(messages.unwrap_or_default());
        }
        Box::pin(async { Ok(()) })
    }));
    let dispatched = StdArc::clone(&model_views);
    config.dispatch_dynamic_model_event = Some(Arc::new(move |input| {
        dispatched.lock().push(input.messages);
        Box::pin(async { Ok(()) })
    }));
    config.history_projector = Some(hiding_projector("HIDE_FROM_COMPACTION"));
    let mut session = manual_session(vec![
        user("visible"),
        user("HIDE_FROM_COMPACTION"),
        assistant("reply"),
    ]);
    session.compaction.last_known_input_tokens = Some(200_000);

    adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("current"))),
    )
    .await
    .unwrap();

    let pre_compaction_view = vec![user("visible"), assistant("reply"), user("current")];
    assert_eq!(*model_views.lock(), vec![pre_compaction_view.clone()]);
    assert_eq!(*step_views.lock(), vec![pre_compaction_view]);
    let summaries = summary_requests(&model);
    assert_eq!(summaries.len(), 1);
    let summarized = prompt_text(&summaries[0]);
    assert!(summarized.contains("visible"), "{summarized}");
    assert!(!summarized.contains("HIDE_FROM_COMPACTION"), "{summarized}");
}
