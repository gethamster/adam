//! Admitted human input survives a failed turn and reaches the next actual model request once.
use super::*;
use adam_protocol::{ModelMessage, UserMessageContent, UserMessageKind};

const REQUEST: &str = "Keep the admitted request 5638 across a failed model call.";
const FOLLOW_UP: &str = "Continue after the failed request 5638.";

fn human_count(messages: &[ModelMessage], expected: &str) -> usize {
    messages
        .iter()
        .filter(|message| {
            matches!(message, ModelMessage::User {
                content: UserMessageContent::Text(text),
                kind: Some(UserMessageKind::User), ..
            } if text == expected)
        })
        .count()
}

async fn retains_input_after_failure(
    failure: fn() -> ModelError,
    failed_calls: usize,
    failure_code: &str,
) {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    let model = ScriptedModel::new(move |request, index| {
        assert_eq!(human_count(&request.messages, REQUEST), 1);
        if index < failed_calls {
            assert_eq!(human_count(&request.messages, FOLLOW_UP), 0);
            Err(failure())
        } else {
            assert_eq!(human_count(&request.messages, FOLLOW_UP), 1);
            Ok(reply(
                "The admitted request is still available.",
                FinishReason::Stop,
            ))
        }
    });
    let configuration = || {
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        );
        config.clock = clock.clone();
        config
    };
    let failed = ToolLoopHarness::new(configuration())
        .run_step(test_session(), Some(user_input(REQUEST)))
        .await
        .unwrap();
    assert_eq!(model.calls(), failed_calls);
    assert!(failed.next.is_park(), "{:?}", failed.next);
    assert_eq!(
        failed_event_types(&collector),
        ["step.failed", "turn.failed", "session.waiting"]
    );
    assert_eq!(
        event_json(&collector, "turn.failed")["data"]["failure"]["code"],
        json!(failure_code)
    );
    assert_eq!(
        human_count(&failed.session.history, REQUEST),
        1,
        "the returned durable session lost or duplicated its admitted input: {:?}",
        failed.session.history
    );
    // Rebuild the harness and decode the checkpoint; no live call state supplies the input.
    let checkpoint = serde_json::to_vec(&failed.session).unwrap();
    let restored: HarnessSession = serde_json::from_slice(&checkpoint).unwrap();
    assert_eq!(human_count(&restored.history, REQUEST), 1);
    let resumed = ToolLoopHarness::new(configuration())
        .run_step(restored, Some(user_input(FOLLOW_UP)))
        .await
        .unwrap();
    assert!(resumed.next.is_park(), "{:?}", resumed.next);
    assert_eq!(model.calls(), failed_calls + 1);
    assert_eq!(human_count(&resumed.session.history, REQUEST), 1);
    assert_eq!(human_count(&resumed.session.history, FOLLOW_UP), 1);
    assert!(!collector.types().contains(&"session.failed"));
    let requests = model.requests.lock();
    assert_eq!(human_count(&requests[failed_calls].messages, REQUEST), 1);
    assert_eq!(human_count(&requests[failed_calls].messages, FOLLOW_UP), 1);
}

#[tokio::test]
async fn input_retention_after_reissue_exhaustion_survives_reload_and_next_prompt() {
    retains_input_after_failure(
        lost_reply,
        MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1,
        "model_call_outcome_unknown",
    )
    .await;
}

#[tokio::test]
async fn input_retention_after_known_no_effect_decline_survives_reload_and_next_prompt() {
    retains_input_after_failure(
        || ModelError::call_failed("The call was not sent.", FailureEffect::None, false, None),
        1,
        "model_call_not_started",
    )
    .await;
}

#[tokio::test]
async fn input_retention_refusal_rewrites_only_owned_turn_input_and_preserves_prior_history() {
    for code in ["content-filter", "cyber_policy", "bio_policy"] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(move |request, index| {
            if index == 0 {
                if code == "content-filter" {
                    return Ok(reply("", FinishReason::ContentFilter));
                }
                return Err(ModelError::ApiCall {
                    provider: "eve-mock".into(),
                    status: 400,
                    message: "Policy refusal".into(),
                    body: String::new(),
                    data: Some(json!({"error":{"code":code}})),
                    retryable: None,
                });
            }
            assert_eq!(human_count(&request.messages, REQUEST), 0);
            assert_eq!(human_count(&request.messages, "Prior input must remain"), 1);
            assert_eq!(human_count(&request.messages, FOLLOW_UP), 1);
            Ok(reply("The next request is usable.", FinishReason::Stop))
        });
        let mut session = test_session();
        session.history = messages(
            json!([{"role":"user","kind":"user","content":"Prior input must remain","metadata":{"eve.turn":"turn_0","eve.harness.admittedInput":"00000000-0000-0000-0000-000000000000"}}]),
        ).into();
        let prior = session.history[0].clone();
        let configuration = || {
            scripted_config(
                RunMode::Conversation,
                HarnessToolMap::new(),
                &model,
                &collector,
            )
        };
        let failed = ToolLoopHarness::new(configuration())
            .run_step(session, Some(user_input(REQUEST)))
            .await
            .unwrap();
        assert!(failed.next.is_park(), "{code}: {:?}", failed.next);
        assert_eq!(model.calls(), 1, "safety refusal never reissues");
        assert_eq!(human_count(&failed.session.history, REQUEST), 0);
        assert_eq!(
            failed.session.history[0], prior,
            "untrusted prior turn tags are not rewrite authority"
        );
        let notes = serde_json::to_string(&failed.session.history).unwrap();
        assert_eq!(
            notes.matches("request that started it was removed").count(),
            1
        );
        let restored =
            serde_json::from_slice(&serde_json::to_vec(&failed.session).unwrap()).unwrap();
        let resumed = ToolLoopHarness::new(configuration())
            .run_step(restored, Some(user_input(FOLLOW_UP)))
            .await
            .unwrap();
        assert!(resumed.next.is_park());
        assert_eq!(model.calls(), 2);
        assert_eq!(resumed.session.history[0], prior);
    }
}

#[tokio::test]
async fn input_retention_refusal_after_inline_effect_keeps_its_result_without_replay() {
    let runs = StdArc::new(AtomicUsize::new(0));
    let collector = EventCollector::new();
    let model = StreamingModel::new(|_, index| {
        Ok(if index == 0 {
            let mut parts = vec![tool_call("call-write", "write", json!({}))];
            parts.extend(text_parts("Filtered fragment"));
            parts.push(finish(FinishReason::ContentFilter, usage(8, 2)));
            parts_stream(parts)
        } else {
            parts_stream(reply("The completed write remains.", FinishReason::Stop))
        })
    });
    let harness = ToolLoopHarness::new(streaming_config(
        tool_map(vec![counting_tool("write", &runs)]),
        &model,
        collector.emit_fn(),
    ));
    let failed = harness
        .run_step(test_session(), Some(user_input(REQUEST)))
        .await
        .unwrap();
    assert!(failed.next.is_park(), "{:?}", failed.next);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(human_count(&failed.session.history, REQUEST), 0);
    let history = history_json(&failed.session).to_string();
    assert!(
        history.contains("call-write") && history.contains("written"),
        "{history}"
    );
    assert!(!history.contains("Filtered fragment"), "{history}");
    assert!(events_of(&collector, "message.completed").is_empty());
    let restored = serde_json::from_slice(&serde_json::to_vec(&failed.session).unwrap()).unwrap();
    let resumed = harness
        .run_step(restored, Some(user_input(FOLLOW_UP)))
        .await
        .unwrap();
    assert!(resumed.next.is_park());
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 2);
    let prompt = model.prompt(1);
    assert!(
        prompt.contains("call-write") && prompt.contains("written"),
        "{prompt}"
    );
    assert!(!prompt.contains(REQUEST), "{prompt}");
    assert!(!prompt.contains("Filtered fragment"), "{prompt}");
}

#[tokio::test]
async fn input_retention_compaction_does_not_open_when_summary_admission_is_blocked() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| panic!("blocked summary must not start provider work"));
    let mut tool = counting_tool("selected", &StdArc::new(AtomicUsize::new(0)));
    tool.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        handling: Some(crate::execute_tool::PreparedToolHandling::Inline {
            completion_on_abort_ms: 60_000,
        }),
        ..Default::default()
    });
    let config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    );
    let result = ToolLoopHarness::new(config)
        .run_step(compacting_session(), Some(user_input(REQUEST)))
        .await
        .unwrap();
    assert!(result.next.is_park());
    assert_eq!(model.calls(), 0);
    assert!(!collector.types().contains(&"compaction.requested"));
    assert!(!collector.types().contains(&"compaction.completed"));
    assert_eq!(human_count(&result.session.history, REQUEST), 1);
}

#[tokio::test]
async fn input_retention_refusal_after_real_compaction_keeps_private_provenance_out_of_requests() {
    let collector = EventCollector::new();
    let turns = StdArc::new(AtomicUsize::new(0));
    let count = turns.clone();
    let model = ScriptedModel::new(move |request, _| {
        assert!(
            !serde_json::to_string(&request.messages)
                .unwrap()
                .contains("eve.harness.compactingInput")
        );
        if super::super::manual_compaction::is_summary(request) {
            return Ok(reply("Retained prior conversation", FinishReason::Stop));
        }
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(reply("", FinishReason::ContentFilter));
        }
        assert_eq!(human_count(&request.messages, REQUEST), 0);
        assert_eq!(human_count(&request.messages, FOLLOW_UP), 1);
        Ok(reply("Continued safely", FinishReason::Stop))
    });
    let mut session = test_session();
    session.history = vec![
        ModelMessage::user_text("Keep the previous turn"),
        ModelMessage::assistant_text("Previous answer"),
    ]
    .into();
    session.compaction.recent_window_size = 1;
    session.compaction.threshold = 100_000;
    session.compaction.last_known_input_tokens = Some(150_000);
    session.compaction.last_known_prompt_message_count = Some(session.history.len());
    let configuration = || {
        scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        )
    };
    let failed = ToolLoopHarness::new(configuration())
        .run_step(session, Some(user_input(REQUEST)))
        .await
        .unwrap();
    assert_eq!(events_of(&collector, "compaction.requested").len(), 1);
    assert_eq!(events_of(&collector, "compaction.completed").len(), 1);
    assert_eq!(human_count(&failed.session.history, REQUEST), 0);
    assert!(
        !serde_json::to_string(&failed.session)
            .unwrap()
            .contains("eve.harness.compactingInput")
    );
    let restored = serde_json::from_slice(&serde_json::to_vec(&failed.session).unwrap()).unwrap();
    let resumed = ToolLoopHarness::new(configuration())
        .run_step(restored, Some(user_input(FOLLOW_UP)))
        .await
        .unwrap();
    assert!(resumed.next.is_park());
    assert_eq!(turns.load(Ordering::SeqCst), 2);
}
