//! #6253: every observed provider answer contributes once, including discarded attempts.
use super::steering::{StreamingModel, parts_stream, streaming_config};
use super::*;
use crate::turn_tag_state::{TokenUsageTotals, get_turn_usage_state};
use adam_protocol::FailureEffect;
use futures::StreamExt as _;

fn billed(reason: FinishReason, n: u64, cost: bool) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage: ModelUsage {
            input_tokens: n,
            cache_read_tokens: n + 1,
            cache_write_tokens: n + 2,
            output_tokens: n + 3,
            reasoning_tokens: 0,
        },
        provider_metadata: cost.then(|| object(json!({"gateway":{"cost":n as f64/8.0}}))),
    }
}

fn assert_totals(session: &HarnessSession, calls: usize, cost: bool) {
    let actual = get_turn_usage_state(session.state.as_ref())
        .unwrap()
        .session;
    let sum = (1..=calls as u64).sum::<u64>();
    assert_eq!(actual.cache_read_tokens, sum + calls as u64);
    assert_eq!(actual.cache_write_tokens, sum + 2 * calls as u64);
    assert_eq!(actual.input_tokens, 3 * sum + 3 * calls as u64);
    assert_eq!(actual.output_tokens, sum + 3 * calls as u64);
    assert_eq!(actual.saw_cost, cost);
    assert_eq!(actual.cost_usd, if cost { sum as f64 / 8.0 } else { 0.0 });
}

#[tokio::test]
async fn discarded_usage_counts_short_retry_and_outer_reissue_beside_only_the_kept_step_usage() {
    for discarded in [1, MODEL_CALL_MAX_ATTEMPTS as usize] {
        for emitted in [false, true] {
            let model = ScriptedModel::new(move |_, index| {
                let mut parts = if index < discarded {
                    vec![ModelStreamPart::ReasoningDelta {
                        id: "thought".into(),
                        delta: "A billed discarded thought.".into(),
                    }]
                } else {
                    text_parts("The kept answer.")
                };
                parts.push(billed(
                    if index < discarded {
                        FinishReason::Other
                    } else {
                        FinishReason::Stop
                    },
                    index as u64 + 1,
                    emitted,
                ));
                Ok(parts)
            });
            let collector = EventCollector::new();
            let mut config = scripted_config(
                RunMode::Conversation,
                HarnessToolMap::new(),
                &model,
                &collector,
            );
            if !emitted {
                config.handle_event = None;
            }
            let result = ToolLoopHarness::new(config)
                .run_step(test_session(), Some(user_input("Answer once.")))
                .await
                .unwrap();
            assert!(result.next.is_park());
            assert_eq!(model.calls(), discarded + 1);
            assert_totals(&result.session, discarded + 1, emitted);
            if emitted {
                let completed = events_of(&collector, "step.completed");
                assert_eq!(completed.len(), 1);
                assert_eq!(
                    completed[0]["data"]["usage"]["inputTokens"],
                    3 * (discarded as u64 + 1) + 3
                );
                assert_eq!(
                    completed[0]["data"]["usage"]["costUsd"],
                    (discarded as f64 + 1.0) / 8.0
                );
                assert!(collector.types().contains(&"reasoning.appended"));
            }
            let restored: HarnessSession =
                serde_json::from_slice(&serde_json::to_vec(&result.session).unwrap()).unwrap();
            assert_eq!(
                get_turn_usage_state(restored.state.as_ref()),
                get_turn_usage_state(result.session.state.as_ref())
            );
        }
    }
}

#[tokio::test]
async fn discarded_usage_survives_filtered_failure_and_exhausted_recovery_without_a_kept_answer() {
    for filtered in [false, true] {
        let model = ScriptedModel::new(move |_, index| {
            Ok(vec![billed(
                if filtered {
                    FinishReason::ContentFilter
                } else {
                    FinishReason::Other
                },
                index as u64 + 1,
                true,
            )])
        });
        let collector = EventCollector::new();
        let result = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ))
        .run_step(test_session(), Some(user_input("Try the answer.")))
        .await
        .unwrap();
        assert!(result.next.is_park());
        assert!(collector.types().contains(&"turn.failed"));
        assert!(events_of(&collector, "step.completed").is_empty());
        if filtered {
            assert_eq!(model.calls(), 1);
        } else {
            assert!(model.calls() > MODEL_CALL_MAX_ATTEMPTS as usize);
        }
        assert_totals(&result.session, model.calls(), true);
    }
}

#[tokio::test]
async fn discarded_usage_observes_finish_before_stream_failure_but_never_custom_or_absent_reports()
{
    for reported in [false, true] {
        let model = StreamingModel::new(move |_, _| {
            let mut parts = Vec::new();
            if reported {
                parts.push(Ok(billed(FinishReason::Stop, 1, true)));
            }
            parts.push(Err(ModelError::call_failed(
                "Fixture stream failure",
                FailureEffect::None,
                false,
                None,
            )));
            Ok(Box::pin(futures::stream::iter(parts)))
        });
        let collector = EventCollector::new();
        let result = ToolLoopHarness::new(streaming_config(
            HarnessToolMap::new(),
            &model,
            collector.emit_fn(),
        ))
        .run_step(test_session(), Some(user_input("Stream an answer.")))
        .await
        .unwrap();
        assert_eq!(model.calls(), 1);
        if reported {
            assert_totals(&result.session, 1, true);
        } else {
            assert_eq!(
                get_turn_usage_state(result.session.state.as_ref())
                    .map(|state| state.session)
                    .unwrap_or_default(),
                TokenUsageTotals::default()
            );
        }
    }
    for valid_finish in [false, true] {
        let model = ScriptedModel::new(move |_, _| {
            let mut parts = vec![ModelStreamPart::Custom {
                kind: "fixture.observation".into(),
                provider_metadata: Some(object(
                    json!({"gateway":{"cost":99999},"anthropic":{"usage":{"input_tokens":99999}}}),
                )),
            }];
            parts.extend(text_parts("Keep metadata observational."));
            if valid_finish {
                parts.push(billed(FinishReason::Stop, 1, true));
                parts.push(billed(FinishReason::Stop, 2, true));
            } else {
                parts.push(finish(FinishReason::Stop, ModelUsage::default()));
            }
            Ok(parts)
        });
        let collector = EventCollector::new();
        let result = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ))
        .run_step(
            test_session(),
            Some(user_input("Keep metadata observational.")),
        )
        .await
        .unwrap();
        let totals = get_turn_usage_state(result.session.state.as_ref())
            .map(|state| state.session)
            .unwrap_or_default();
        let completed = event_json(&collector, "step.completed");
        if valid_finish {
            assert_eq!(
                totals.input_tokens, 9,
                "The latest cumulative Finish replaces the earlier snapshot"
            );
            assert_eq!(totals.cost_usd, 0.25);
            assert_eq!(completed["data"]["usage"]["costUsd"], 0.25);
        } else {
            assert_eq!(totals, TokenUsageTotals::default());
            assert!(completed["data"].get("usage").is_none());
        }
    }
}

#[tokio::test]
async fn discarded_usage_preserves_reported_dimensions_across_omitted_and_cost_only_finishes() {
    for final_cost in [0.0, 0.5] {
        for final_output in [None, Some(0), Some(3)] {
            let model = StreamingModel::new(move |_, _| {
                let mut parts = vec![
                    Ok(ModelStreamPart::Finish {
                        finish_reason: FinishReason::Stop,
                        usage: ModelUsage {
                            input_tokens: 9,
                            cache_read_tokens: 4,
                            cache_write_tokens: 6,
                            output_tokens: 2,
                            ..Default::default()
                        },
                        provider_metadata: Some(object(json!({"gateway":{"cost":0.25}}))),
                    }),
                    Ok(finish(FinishReason::Stop, ModelUsage::default())),
                    Ok(ModelStreamPart::Finish {
                        finish_reason: FinishReason::Stop,
                        usage: ModelUsage::default(),
                        provider_metadata: Some(object(json!({"gateway":{"cost":final_cost}}))),
                    }),
                ];
                if let Some(output_tokens) = final_output {
                    parts.push(Ok(finish(
                        FinishReason::Stop,
                        ModelUsage {
                            input_tokens: 12,
                            output_tokens,
                            ..Default::default()
                        },
                    )));
                }
                parts.push(Err(ModelError::call_failed(
                    "Fixture error after partial usage reports",
                    FailureEffect::None,
                    false,
                    None,
                )));
                Ok(Box::pin(futures::stream::iter(parts)))
            });
            let collector = EventCollector::new();
            let ctx = test_context();
            let result = adam_context::scoped(
                ctx.clone(),
                ToolLoopHarness::new(streaming_config(
                    HarnessToolMap::new(),
                    &model,
                    collector.emit_fn(),
                ))
                .run_step(
                    test_session(),
                    Some(user_input("Preserve observed dimensions.")),
                ),
            )
            .await
            .unwrap();
            assert!(result.next.is_park());
            assert_eq!(model.calls(), 1);
            let totals = get_turn_usage_state(result.session.state.as_ref())
                .unwrap()
                .session;
            assert_eq!(
                totals.input_tokens,
                if final_output.is_some() { 12 } else { 19 },
                "Use the latest reported group, never sum frames"
            );
            assert_eq!(totals.output_tokens, final_output.unwrap_or(2));
            assert_eq!(
                totals.cache_read_tokens,
                if final_output.is_some() { 0 } else { 4 },
                "Zeros in a reported group replace older values"
            );
            assert_eq!(
                totals.cache_write_tokens,
                if final_output.is_some() { 0 } else { 6 }
            );
            assert_eq!(
                totals.cost_usd, final_cost,
                "A reported zero cost is authoritative too"
            );
            assert!(totals.saw_cost);
            for _ in 0..2 {
                let read = crate::applied_session::read(&ctx).unwrap().0;
                assert_eq!(
                    get_turn_usage_state(read.state.as_ref()).unwrap().session,
                    totals
                );
            }
            assert!(events_of(&collector, "step.completed").is_empty());
        }
    }
}

#[tokio::test]
async fn discarded_usage_limit_is_seen_at_the_existing_next_call_checkpoint() {
    let model = ScriptedModel::new(|_, index| {
        let mut parts = if index == 0 {
            vec![]
        } else {
            text_parts("Kept after retry.")
        };
        parts.push(billed(
            if index == 0 {
                FinishReason::Other
            } else {
                FinishReason::Stop
            },
            index as u64 + 1,
            false,
        ));
        Ok(parts)
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let session = test_session();
    config.session_usage_limit = Some(adam_definitions::agent::SessionUsageLimit::new(|usage| {
        Ok(usage
            .window
            .input_tokens
            .saturating_sub(usage.window.cache_read_tokens)
            >= 10)
    }));
    let harness = ToolLoopHarness::new(config);
    let first = harness
        .run_step(session, Some(user_input("Use the existing allowance.")))
        .await
        .unwrap();
    assert_eq!(
        model.calls(),
        2,
        "Retry timing and allowance policy are unchanged"
    );
    assert_totals(&first.session, 2, false);
    let stopped = harness
        .run_step(first.session, Some(user_input("Another answer.")))
        .await
        .unwrap();
    assert!(stopped.next.is_park());
    assert_eq!(model.calls(), 2);
    assert!(
        crate::pending_input_batches::get_pending_input_batches(stopped.session.state.as_ref())
            .iter()
            .flat_map(|batch| &batch.requests)
            .any(|request| request.kind == adam_protocol::InputRequestKind::SessionLimit)
    );
}

#[tokio::test]
async fn discarded_usage_after_gated_finish_survives_steering_or_cancellation_and_late_adoption() {
    use adam_definitions::context::CancelToken;
    for cancel in [false, true] {
        let observed = StdArc::new(tokio::sync::Notify::new());
        let signal = CancelToken::new();
        let ready = observed.clone();
        let model = StreamingModel::new(move |_, index| {
            if index == 0 {
                return Ok(parts_stream(vec![billed(FinishReason::Other, 1, true)]));
            }
            if index == 1 {
                let ready = ready.clone();
                return Ok(Box::pin(
                    futures::stream::iter(vec![Ok(billed(FinishReason::Stop, 2, true))]).chain(
                        futures::stream::once(async move {
                            ready.notify_one();
                            futures::future::pending::<adam_model::ModelResult<ModelStreamPart>>()
                                .await
                        }),
                    ),
                ));
            }
            let mut parts = text_parts("A fresh owned answer.");
            parts.push(billed(FinishReason::Stop, 3, true));
            Ok(parts_stream(parts))
        });
        let collector = EventCollector::new();
        let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
        if cancel {
            config.abort = Some(signal.clone());
        } else {
            config.steering = Some(signal.clone());
        }
        let ctx = test_context();
        let interrupted = adam_context::scoped(ctx.clone(), async {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let harness = ToolLoopHarness::new(config);
                let (result, ()) = tokio::join!(
                    harness.run_step(test_session(), Some(user_input("Original owner."))),
                    async {
                        observed.notified().await;
                        signal.cancel();
                    }
                );
                result
            })
            .await
            .expect("Gated Finish must settle on steering/cancellation")
        })
        .await;
        let session = if cancel {
            assert!(crate::turn_cancellation::is_turn_cancellation(
                &interrupted.unwrap_err()
            ));
            let applied = crate::applied_session::read(&ctx).unwrap().0;
            assert_eq!(crate::applied_session::read(&ctx).unwrap().0, applied);
            applied
        } else {
            let result = interrupted.unwrap();
            assert!(result.steered);
            result.session
        };
        assert_eq!(model.calls(), 2);
        assert_totals(&session, 2, true);
        if !cancel {
            let done = adam_context::scoped(
                ctx,
                ToolLoopHarness::new(streaming_config(
                    HarnessToolMap::new(),
                    &model,
                    collector.emit_fn(),
                ))
                .run_step(session, Some(user_input("A new delivery."))),
            )
            .await
            .unwrap();
            assert_eq!(model.calls(), 3);
            assert_totals(&done.session, 3, true);
        }
    }
}

#[tokio::test]
async fn discarded_usage_survives_native_cleanup_failure_adoption_without_replaying_the_effect() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let release = StdArc::new(tokio::sync::Notify::new());
    let ready = release.clone();
    let model = StreamingModel::new(move |_, index| {
        if index == 0 {
            let ready = ready.clone();
            return Ok(Box::pin(
                futures::stream::iter(vec![
                    Ok(tool_call("effect", "write", json!({}))),
                    Ok(billed(FinishReason::Stop, 1, true)),
                ])
                .chain(futures::stream::poll_fn(move |_| {
                    ready.notify_one();
                    std::task::Poll::Ready(None)
                })),
            ));
        }
        let mut parts = text_parts("The next turn does not repeat the effect.");
        parts.push(billed(FinishReason::Stop, 2, true));
        Ok(parts_stream(parts))
    });
    let effects = StdArc::new(AtomicUsize::new(0));
    let count = effects.clone();
    let mut tool =
        HarnessToolDefinition::new("write", "One effect", object(json!({"type":"object"})));
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let (release, count) = (release.clone(), count.clone());
        async move {
            count.fetch_add(1, Ordering::SeqCst);
            release.notified().await;
            Err(adam_definitions::tool::ToolError::Other(Box::new(
                HarnessError::boundary_hook(HarnessError::message(
                    "Fixture cleanup failed safely.",
                )),
            )))
        }
    }));
    let collector = EventCollector::new();
    let config = || streaming_config(tool_map(vec![tool.clone()]), &model, collector.emit_fn());
    let ctx = test_context();
    let first = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config()).run_step(test_session(), Some(user_input("Do one effect."))),
    )
    .await
    .unwrap();
    assert!(first.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_totals(&first.session, 1, true);
    let done = adam_context::scoped(
        ctx,
        ToolLoopHarness::new(config())
            .run_step(first.session, Some(user_input("Continue safely."))),
    )
    .await
    .unwrap();
    assert_eq!(model.calls(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_totals(&done.session, 2, true);
}

#[tokio::test]
async fn discarded_usage_is_retained_when_the_final_message_delivery_fails_after_finish() {
    let model = ScriptedModel::new(|_, index| {
        let mut parts = text_parts("An answer whose final event fails.");
        parts.push(billed(FinishReason::Stop, index as u64 + 1, true));
        Ok(parts)
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let emit = collector.emit_fn();
    config.handle_event = Some(StdArc::new(move |event, messages| {
        if matches!(event, StreamEventBody::MessageCompleted(_)) {
            return Box::pin(async {
                Err(HarnessError::message("Fixture final-event write failed."))
            });
        }
        emit(event, messages)
    }));
    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("An answer.")))
        .await
        .unwrap();
    assert!(result.next.is_park());
    let attempts = crate::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1;
    assert_eq!(
        model.calls(),
        attempts,
        "Sink failures keep the existing recovery budget"
    );
    assert_totals(&result.session, attempts, true);
    assert!(events_of(&collector, "step.completed").is_empty());
    assert!(collector.types().contains(&"turn.failed"));
}
