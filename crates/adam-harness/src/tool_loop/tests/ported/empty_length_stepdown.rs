//! Telemetry and adaptive reasoning step-down on `EmptyModelResponse` with `FinishReason::Length`.

use super::*;
use adam_definitions::agent::Reasoning;
use adam_protocol::JsonObject;

fn empty_reply(
    finish_reason: FinishReason,
    usage: ModelUsage,
    generation_id: Option<&str>,
) -> Vec<ModelStreamPart> {
    let provider_metadata = generation_id.map(|id| {
        let mut gateway = JsonObject::new();
        gateway.insert("generationId".into(), json!(id));
        let mut root = JsonObject::new();
        root.insert("gateway".into(), JsonValue::Object(gateway));
        root
    });
    vec![
        ModelStreamPart::StreamStart {
            warnings: Vec::new(),
        },
        ModelStreamPart::Finish {
            finish_reason,
            usage,
            provider_metadata,
        },
    ]
}

fn session_with_reasoning(
    reasoning: Option<Reasoning>,
    max_output_tokens: Option<u64>,
) -> HarnessSession {
    let mut session = test_session();
    session.agent.reasoning = reasoning;
    if let Some(reference) = session.agent.model_reference.as_mut() {
        reference.model.max_output_tokens = max_output_tokens;
    }
    session
}

fn trailing_retry_content(request: &ModelRequest) -> String {
    let last = serde_json::to_value(request.messages.last().unwrap()).unwrap();
    assert_eq!(last["role"], json!("user"), "{last}");
    assert_eq!(last["kind"], json!("execution.retry"), "{last}");
    last["content"].to_string()
}

#[test]
fn step_down_reasoning_covers_every_tier() {
    assert_eq!(step_down_reasoning(Reasoning::Max), Some(Reasoning::Xhigh));
    assert_eq!(step_down_reasoning(Reasoning::Xhigh), Some(Reasoning::High));
    assert_eq!(
        step_down_reasoning(Reasoning::High),
        Some(Reasoning::Medium)
    );
    assert_eq!(step_down_reasoning(Reasoning::Medium), Some(Reasoning::Low));
    assert_eq!(
        step_down_reasoning(Reasoning::Low),
        Some(Reasoning::Minimal)
    );
    assert_eq!(step_down_reasoning(Reasoning::Minimal), None);
    assert_eq!(step_down_reasoning(Reasoning::None), None);
    assert_eq!(step_down_reasoning(Reasoning::ProviderDefault), None);
}

#[tokio::test(flavor = "current_thread")]
async fn length_empty_response_logs_structured_telemetry_and_steps_down_reasoning() {
    let (_guard, events) = logging::capture_logs();
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(empty_reply(
                FinishReason::Length,
                ModelUsage {
                    input_tokens: 120,
                    output_tokens: 16_384,
                    reasoning_tokens: 16_384,
                    ..Default::default()
                },
                Some("gen_len_1"),
            ))
        } else {
            Ok(reply("Direct answer", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(
            session_with_reasoning(Some(Reasoning::High), Some(16_384)),
            Some(user_input("Solve this")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 2);

    let requests = model.requests.lock().clone();
    assert_eq!(requests[0].reasoning, Some(Reasoning::High));
    assert_eq!(requests[1].reasoning, Some(Reasoning::Medium));
    let nudge = trailing_retry_content(&requests[1]);
    assert!(
        nudge.contains(EMPTY_LENGTH_RESPONSE_NUDGE),
        "expected concise length nudge, got: {nudge}"
    );

    let entries = logging::logged(&events, "model returned an unusable empty response");
    assert_eq!(entries.len(), 1, "{entries:?}");
    let entry = &entries[0];
    assert_eq!(
        entry.get("finish_reason").map(String::as_str),
        Some("length")
    );
    assert_eq!(
        entry.get("reasoning_tokens").map(String::as_str),
        Some("16384")
    );
    assert_eq!(
        entry.get("output_tokens").map(String::as_str),
        Some("16384")
    );
    assert_eq!(
        entry.get("max_output_tokens").map(String::as_str),
        Some("16384")
    );
    assert_eq!(
        entry.get("generation_id").map(String::as_str),
        Some("gen_len_1")
    );
}

#[tokio::test]
async fn length_empty_response_steps_down_medium_to_low() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(empty_reply(
                FinishReason::Length,
                ModelUsage {
                    input_tokens: 50,
                    output_tokens: 4_096,
                    reasoning_tokens: 4_096,
                    ..Default::default()
                },
                None,
            ))
        } else {
            Ok(reply("Recovered at low", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(
            session_with_reasoning(Some(Reasoning::Medium), Some(4_096)),
            Some(user_input("Hi")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 2);
    let requests = model.requests.lock().clone();
    assert_eq!(requests[0].reasoning, Some(Reasoning::Medium));
    assert_eq!(requests[1].reasoning, Some(Reasoning::Low));
    assert!(trailing_retry_content(&requests[1]).contains(EMPTY_LENGTH_RESPONSE_NUDGE));
}

#[tokio::test(flavor = "current_thread")]
async fn stop_empty_response_does_not_step_down_reasoning_on_first_reissue() {
    let (_guard, events) = logging::capture_logs();
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(empty_reply(
                FinishReason::Stop,
                ModelUsage {
                    input_tokens: 80,
                    output_tokens: 0,
                    reasoning_tokens: 0,
                    ..Default::default()
                },
                Some("gen_blank_200"),
            ))
        } else {
            Ok(reply("Recovered without downgrade", FinishReason::Stop))
        }
    });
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
        harness.run_step(
            session_with_reasoning(Some(Reasoning::High), Some(16_384)),
            Some(user_input("Hi")),
        ),
    )
    .await
    .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 2);

    let requests = model.requests.lock().clone();
    assert_eq!(requests[0].reasoning, Some(Reasoning::High));
    assert_eq!(requests[1].reasoning, Some(Reasoning::High));
    let nudge = trailing_retry_content(&requests[1]);
    assert!(nudge.contains("was not delivered"), "{nudge}");
    assert!(!nudge.contains(EMPTY_LENGTH_RESPONSE_NUDGE), "{nudge}");

    let entries = logging::logged(&events, "model returned an unusable empty response");
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(
        entries[0].get("finish_reason").map(String::as_str),
        Some("stop")
    );
    assert_eq!(
        entries[0].get("reasoning_tokens").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        entries[0].get("output_tokens").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        entries[0].get("generation_id").map(String::as_str),
        Some("gen_blank_200")
    );
}

#[tokio::test]
async fn lowest_tier_and_none_reasoning_handle_length_without_panic() {
    for initial in [
        Some(Reasoning::Minimal),
        Some(Reasoning::None),
        Some(Reasoning::ProviderDefault),
        None,
    ] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(|_, index| {
            if index == 0 {
                Ok(empty_reply(
                    FinishReason::Length,
                    ModelUsage {
                        input_tokens: 40,
                        output_tokens: 1_024,
                        reasoning_tokens: 1_024,
                        ..Default::default()
                    },
                    None,
                ))
            } else {
                Ok(reply("Recovered", FinishReason::Stop))
            }
        });
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(
                session_with_reasoning(initial, Some(1_024)),
                Some(user_input("Hi")),
            )
            .await
            .unwrap();

        assert!(
            result.next.is_park(),
            "initial={initial:?}: {:?}",
            result.next
        );
        assert_eq!(model.calls(), 2, "initial={initial:?}");
        let requests = model.requests.lock().clone();
        assert_eq!(requests[0].reasoning, initial, "initial={initial:?}");
        assert_eq!(requests[1].reasoning, initial, "initial={initial:?}");
        assert!(
            trailing_retry_content(&requests[1]).contains(EMPTY_LENGTH_RESPONSE_NUDGE),
            "initial={initial:?}"
        );
    }
}

#[tokio::test]
async fn multi_failure_length_chain_steps_down_across_reissues_within_budget() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index < 2 {
            Ok(empty_reply(
                FinishReason::Length,
                ModelUsage {
                    input_tokens: 100,
                    output_tokens: 8_192,
                    reasoning_tokens: 8_192,
                    ..Default::default()
                },
                None,
            ))
        } else {
            Ok(reply("Final answer at low", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(
            session_with_reasoning(Some(Reasoning::High), Some(8_192)),
            Some(user_input("Hard question")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 3);
    let levels: Vec<Option<Reasoning>> = model
        .requests
        .lock()
        .iter()
        .map(|req| req.reasoning)
        .collect();
    assert_eq!(
        levels,
        vec![
            Some(Reasoning::High),
            Some(Reasoning::Medium),
            Some(Reasoning::Low),
        ]
    );
    assert!(
        history_json(&result.session)
            .to_string()
            .contains("Final answer at low")
    );
}

#[tokio::test]
async fn full_five_reissue_length_chain_steps_from_max_to_minimal_within_budget() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index < 5 {
            Ok(empty_reply(
                FinishReason::Length,
                ModelUsage {
                    input_tokens: 100,
                    output_tokens: 8_192,
                    reasoning_tokens: 8_192,
                    ..Default::default()
                },
                None,
            ))
        } else {
            Ok(reply("Succeeded at minimal", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(
            session_with_reasoning(Some(Reasoning::Max), Some(8_192)),
            Some(user_input("Very hard question")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(model.calls(), 6);
    let levels: Vec<Option<Reasoning>> = model
        .requests
        .lock()
        .iter()
        .map(|req| req.reasoning)
        .collect();
    assert_eq!(
        levels,
        vec![
            Some(Reasoning::Max),
            Some(Reasoning::Xhigh),
            Some(Reasoning::High),
            Some(Reasoning::Medium),
            Some(Reasoning::Low),
            Some(Reasoning::Minimal),
        ]
    );
    assert!(
        history_json(&result.session)
            .to_string()
            .contains("Succeeded at minimal")
    );
}
