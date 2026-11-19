//! Real Finish reports survive the existing returned-session SQLite checkpoint and watermark.
use super::*;
use adam_definitions::context::CancelToken;
use adam_harness::turn_tag_state::{get_turn_usage_state, take_session_usage_delta};
use adam_harness::types::{StepDone, StepNext, StepResult};
use adam_model::{FinishReason, ModelStreamPart, ModelUsage};
use adam_session::cancelled_model_call_batch::{
    CompletedModelCallCheckpoint, create_cancelled_model_call_batch_result,
};
use adam_session::session::turn_step_result::resolve_session_step_result;
use futures::StreamExt;
use tokio::sync::Notify;

enum FirstAnswer {
    Failed,
    Steered,
    Kept,
}

struct UsageModel {
    calls: AtomicUsize,
    first: FirstAnswer,
    gate_at: Option<usize>,
    observed: Arc<Notify>,
}

fn finish(n: u64, reason: FinishReason) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage: ModelUsage {
            input_tokens: n * 10,
            output_tokens: n * 2,
            ..Default::default()
        },
        provider_metadata: Some(
            json!({"gateway":{"cost":n as f64/8.0}})
                .as_object()
                .unwrap()
                .clone(),
        ),
    }
}

impl LanguageModel for UsageModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "discarded-usage"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, _: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let failed = index == 0 && matches!(self.first, FirstAnswer::Failed);
        let gated = self.gate_at == Some(index);
        let observed = self.observed.clone();
        let mut parts = Vec::new();
        if !failed && !gated {
            parts.extend([
                ModelStreamPart::TextStart {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "reply".into(),
                    delta: "A kept owned answer.".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "reply".into(),
                    provider_metadata: None,
                },
            ]);
        }
        parts.push(finish(index as u64 + 1, FinishReason::Stop));
        let stream = futures::stream::iter(parts.into_iter().map(Ok));
        let stream: ModelStream = if failed {
            Box::pin(stream.chain(futures::stream::once(async {
                Err(ModelError::call_failed(
                    "Fixture failure after reported Finish",
                    FailureEffect::None,
                    false,
                    None,
                ))
            })))
        } else if gated {
            Box::pin(stream.chain(futures::stream::once(async move {
                observed.notify_one();
                futures::future::pending::<ModelResult<ModelStreamPart>>().await
            })))
        } else {
            Box::pin(stream)
        };
        Box::pin(async move { Ok(stream) })
    }
}

fn initial_session() -> HarnessSession {
    create_session(
        &CreateSessionInput {
            continuation_token: "retained-input-continuation".into(),
            session_id: "retained-input-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap()
    .with_state_entry("fixture.delegated", json!({"must":"survive"}))
}

fn usage_harness(
    model: Arc<UsageModel>,
    abort: Option<CancelToken>,
    steering: Option<CancelToken>,
) -> ToolLoopHarness {
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = model.clone() as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        }),
    );
    config.clock = Arc::new(ImmediateClock::default());
    config.handle_event = Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    config.abort = abort;
    config.steering = steering;
    ToolLoopHarness::new(config)
}

fn from_durable(template: &HarnessSession, state: &DurableSessionState) -> HarnessSession {
    let saved = read_durable_session(state).unwrap();
    HarnessSession {
        history: saved.history,
        state: saved.state,
        output_schema: saved.output_schema,
        ..template.clone()
    }
}

// Bounds this live native test driver, outside the SQLite workflow body.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn discarded_usage_failure_and_steering_survive_sqlite_reopen_and_report_only_new_deltas() {
    for steered in [false, true] {
        let model = Arc::new(UsageModel {
            calls: AtomicUsize::new(0),
            first: if steered {
                FirstAnswer::Steered
            } else {
                FirstAnswer::Failed
            },
            gate_at: steered.then_some(0),
            observed: Arc::new(Notify::new()),
        });
        let signal = CancelToken::new();
        let first_harness = usage_harness(model.clone(), None, steered.then(|| signal.clone()));
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (first, ()) = tokio::join!(
                advance(
                    &first_harness,
                    initial_session(),
                    Some(StepInput {
                        message: Some(UserContent::text(ORIGINAL)),
                        ..Default::default()
                    })
                ),
                async {
                    if steered {
                        model.observed.notified().await;
                        signal.cancel();
                    }
                }
            );
            first
        })
        .await
        .expect("Observed Finish must settle before checkpointing");
        assert_eq!(first.steered, steered);
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            get_turn_usage_state(first.session.state.as_ref())
                .unwrap()
                .session
                .input_tokens,
            10
        );
        let projected = resolve_session_step_result(
            &first,
            Default::default(),
            RunMode::Conversation,
            &Default::default(),
        )
        .unwrap();
        if !steered {
            assert_eq!(
                projected
                    .settled()
                    .unwrap()
                    .usage
                    .as_ref()
                    .unwrap()
                    .input_tokens,
                10
            );
        }
        let reported = from_durable(&first.session, &projected.fields.session_state);
        let restored = checkpoint_and_reopen(reported).await;
        assert_eq!(
            get_turn_usage_state(restored.state.as_ref())
                .unwrap()
                .session
                .input_tokens,
            10
        );
        assert_eq!(
            restored.state_value("fixture.delegated"),
            Some(&json!({"must":"survive"}))
        );
        let next_harness = usage_harness(model.clone(), None, None);
        let kept = advance(
            &next_harness,
            restored,
            Some(StepInput {
                message: Some(UserContent::text(FOLLOW_UP)),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(model.calls.load(Ordering::SeqCst), 2);
        let totals = get_turn_usage_state(kept.session.state.as_ref()).unwrap();
        assert_eq!(totals.session.input_tokens, 30);
        assert_eq!(totals.turn.input_tokens, if steered { 30 } else { 20 });
        let settled = resolve_session_step_result(
            &kept,
            Default::default(),
            RunMode::Conversation,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(
            settled
                .settled()
                .unwrap()
                .usage
                .as_ref()
                .unwrap()
                .input_tokens,
            if steered { 30 } else { 20 }
        );
        let reported = from_durable(&kept.session, &settled.fields.session_state);
        let reported = checkpoint_and_reopen(reported).await;
        assert_eq!(take_session_usage_delta(&reported).0.input_tokens, 0);
        let repeated = kept.with_session(reported.clone());
        assert_eq!(
            resolve_session_step_result(
                &repeated,
                Default::default(),
                RunMode::Conversation,
                &Default::default()
            )
            .unwrap()
            .settled()
            .unwrap()
            .usage
            .as_ref()
            .unwrap()
            .input_tokens,
            0
        );
        let done = StepResult::new(
            StepNext::Done(StepDone::output(json!("finished"))),
            reported,
        );
        let done = resolve_session_step_result(
            &done,
            Default::default(),
            RunMode::Task,
            &Default::default(),
        )
        .unwrap();
        match done.action {
            adam_session::session::turn_step_types::DurableStepAction::Done {
                usage,
                usage_delta,
                ..
            } => {
                assert_eq!(usage.unwrap().input_tokens, 30);
                assert_eq!(usage_delta.unwrap().input_tokens, 0);
            }
            other => panic!("{other:?}"),
        }
    }
}

// Bounds this live native test driver, outside the SQLite workflow body.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn discarded_usage_cancelled_batch_merges_only_new_invocation_usage_into_a_prior_checkpoint()
{
    for prior in [false, true] {
        let ctx = adam_context::share(adam_context::ContextContainer::default());
        let before = adam_context::serialize_context(&ctx.lock()).unwrap();
        let model = Arc::new(UsageModel {
            calls: AtomicUsize::new(0),
            first: FirstAnswer::Kept,
            gate_at: Some(usize::from(prior)),
            observed: Arc::new(Notify::new()),
        });
        let initial = initial_session();
        let checkpoint = if prior {
            let kept = adam_context::scoped(
                ctx.clone(),
                usage_harness(model.clone(), None, None).run_step(
                    initial.clone(),
                    Some(StepInput {
                        message: Some(UserContent::text(ORIGINAL)),
                        ..Default::default()
                    }),
                ),
            )
            .await
            .unwrap();
            let checkpoint = CompletedModelCallCheckpoint {
                result: kept.clone(),
                serialized_context: before.clone(),
            };
            adam_harness::applied_session::checkpoint_usage(&ctx, &kept.session);
            // Cancellation immediately after capture cannot add the captured call again.
            let captured = create_cancelled_model_call_batch_result(
                &before,
                Some(&checkpoint),
                &ctx,
                &initial,
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                get_turn_usage_state(
                    from_durable(&initial, &captured.fields.session_state)
                        .state
                        .as_ref()
                )
                .unwrap()
                .session
                .input_tokens,
                10
            );
            Some(checkpoint)
        } else {
            None
        };
        let baseline = checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.result.session.clone())
            .unwrap_or(initial.clone());
        let abort = CancelToken::new();
        let harness = usage_harness(model.clone(), Some(abort.clone()), None);
        let result = adam_context::scoped(ctx.clone(), async {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let (result, ()) = tokio::join!(
                    harness.run_step(
                        baseline,
                        Some(StepInput {
                            message: Some(UserContent::text("Cancelled delivery")),
                            ..Default::default()
                        })
                    ),
                    async {
                        model.observed.notified().await;
                        abort.cancel();
                    }
                );
                result
            })
            .await
            .unwrap()
        })
        .await;
        assert!(adam_harness::turn_cancellation::is_turn_cancellation(
            &result.unwrap_err()
        ));
        let cancelled = create_cancelled_model_call_batch_result(
            &before,
            checkpoint.as_ref(),
            &ctx,
            &initial,
            None,
        )
        .await
        .unwrap();
        let session = from_durable(&initial, &cancelled.fields.session_state);
        let expected = if prior { 30 } else { 10 };
        assert_eq!(
            get_turn_usage_state(session.state.as_ref())
                .unwrap()
                .session
                .input_tokens,
            expected
        );
        assert_eq!(
            session.state_value("fixture.delegated"),
            initial.state_value("fixture.delegated")
        );
        if prior {
            assert_eq!(
                adam_harness::applied_session::merge_uncheckpointed_usage(&ctx, &session),
                session
            );
        } else {
            let read = adam_harness::applied_session::read(&ctx).unwrap().0;
            assert_eq!(
                get_turn_usage_state(read.state.as_ref())
                    .unwrap()
                    .session
                    .input_tokens,
                expected
            );
            assert_eq!(adam_harness::applied_session::read(&ctx).unwrap().0, read);
        }
        assert_eq!(
            model.calls.load(Ordering::SeqCst),
            if prior { 2 } else { 1 }
        );
    }
}
