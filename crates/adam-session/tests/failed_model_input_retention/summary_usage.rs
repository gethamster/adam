//! Completed summaries retain their native receipt through validation failure and SQLite reopen.
use super::*;
use adam_context::ContextReaderExt;
use adam_definitions::context::CancelToken;
use adam_harness::turn_tag_state::{get_turn_usage_state, take_session_usage_delta};
use adam_harness::types::HarnessEmitFn;
use adam_model::{FinishReason, ModelStreamPart, ModelUsage};
use adam_session::cancelled_model_call_batch::create_cancelled_model_call_batch_result;
use adam_session::session::turn_step_result::resolve_session_step_result;

struct SummaryModel {
    calls: AtomicUsize,
    blank: bool,
    cancel: Option<CancelToken>,
}

impl LanguageModel for SummaryModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "summary-usage"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        assert!(
            serde_json::to_string(&request.system)
                .unwrap()
                .contains(&adam_harness::compaction_prompt::COMPACTION_SYSTEM_PROMPT[..40]),
            "failed summary must not dispatch the ordinary turn model"
        );
        assert_eq!(
            adam_context::current_context()
                .unwrap()
                .lock()
                .get(&adam_context::keys::AUTH_KEY)
                .cloned()
                .flatten()
                .unwrap()
                .principal_id,
            "alice"
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
        let mut parts = Vec::new();
        if !self.blank {
            parts.extend([
                ModelStreamPart::TextStart {
                    id: "summary".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "summary".into(),
                    delta: "A completed paid summary".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "summary".into(),
                    provider_metadata: None,
                },
            ]);
        }
        parts.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: ModelUsage {
                input_tokens: 11,
                output_tokens: 3,
                cache_read_tokens: 2,
                cache_write_tokens: 1,
                ..Default::default()
            },
            provider_metadata: Some(
                json!({"gateway":{"cost":0.25}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        });
        Box::pin(async move {
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

fn assert_summary_usage(session: &HarnessSession) {
    let usage = get_turn_usage_state(session.state.as_ref()).unwrap();
    assert_eq!(usage.session.input_tokens, 14);
    assert_eq!(usage.session.output_tokens, 3);
    assert_eq!(usage.session.cache_read_tokens, 2);
    assert_eq!(usage.session.cache_write_tokens, 1);
    assert_eq!(usage.session.cost_usd, 0.25);
}

#[tokio::test]
async fn completed_summary_usage_survives_blank_late_failure_cancellation_and_sqlite_reopen_once() {
    for case in ["blank", "late-validation", "cancel"] {
        let cancel = CancelToken::new();
        let model = Arc::new(SummaryModel {
            calls: AtomicUsize::new(0),
            blank: case != "late-validation",
            cancel: (case == "cancel").then(|| cancel.clone()),
        });
        let selected = model.clone();
        let resolver: ResolveModelFn = Arc::new(move |_, _| {
            let model = selected.clone() as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        });
        let events = Arc::new(Mutex::new(Vec::new()));
        let observed = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            observed.lock().unwrap().push(event);
            Box::pin(async { Ok(()) })
        });
        let mut config =
            ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolver);
        config.handle_event = Some(emit);
        config.clock = Arc::new(ImmediateClock::default());
        config.abort = (case == "cancel").then_some(cancel);
        if case == "late-validation" {
            // Exercise the existing callback API, whose error type is unboxed HarnessError.
            #[allow(clippy::result_large_err)]
            let fail_validation = || {
                Err(adam_harness::HarnessError::message(
                    "Late native compaction validation failed",
                ))
            };
            config.on_compaction = Some(Arc::new(fail_validation));
        }
        let mut initial = create_session(
            &CreateSessionInput {
                continuation_token: "summary-usage".into(),
                session_id: "retained-input-session".into(),
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap();
        initial.history.push(ModelMessage::user_text(
            "Old uncompacted evidence. ".repeat(10_000),
        ));
        initial.compaction.threshold = 5_000;
        initial.compaction.recent_window_size = 0;
        let original_history = initial.history.clone();
        let mut context = adam_context::ContextContainer::default();
        let actor: adam_protocol::SessionAuthContext = serde_json::from_value(json!({"authenticator":"fixture","principalId":"alice","principalType":"user","attributes":{}})).unwrap();
        context.set(&adam_context::keys::AUTH_KEY, Some(actor.clone()));
        context.set_virtual_context(
            &SESSION_KEY,
            Session {
                auth: adam_protocol::SessionAuth {
                    current: Some(actor),
                    initiator: None,
                },
                parent: None,
                session_id: initial.session_id.clone(),
                turn: SessionTurn {
                    id: "summary-owning-turn".into(),
                    sequence: 0,
                },
            },
        );
        let ctx = adam_context::share(context);
        let before = adam_context::serialize_context(&ctx.lock()).unwrap();
        let input = StepInput {
            message: Some(UserContent::text(ORIGINAL)),
            ..Default::default()
        };
        let result = adam_context::scoped(
            ctx.clone(),
            ToolLoopHarness::new(config).run_step(initial.clone(), Some(input.clone())),
        )
        .await;
        let session = if case == "cancel" {
            assert!(adam_harness::turn_cancellation::is_turn_cancellation(
                &result.unwrap_err()
            ));
            let cancelled = create_cancelled_model_call_batch_result(
                &before,
                None,
                &ctx,
                &initial,
                Some(&input),
            )
            .await
            .unwrap();
            let saved = read_durable_session(&cancelled.fields.session_state).unwrap();
            let session = HarnessSession {
                history: saved.history,
                state: saved.state,
                output_schema: saved.output_schema,
                ..initial.clone()
            };
            let again = adam_harness::applied_session::read(&ctx).unwrap().0;
            assert_summary_usage(&again);
            session
        } else {
            let failed = result.unwrap();
            assert!(failed.next.is_park());
            assert_eq!(
                events
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|event| matches!(event, adam_protocol::StreamEventBody::TurnFailed(_)))
                    .count(),
                1
            );
            failed.session
        };
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            &session.history[..original_history.len()],
            original_history.as_slice()
        );
        assert_eq!(human_count(&session.history, ORIGINAL), 1);
        assert_summary_usage(&session);
        let restored = checkpoint_and_reopen(session).await;
        assert_summary_usage(&restored);
        let (delta, reported) = take_session_usage_delta(&restored);
        assert_eq!(delta.input_tokens, 14);
        let (delta, reported_again) = take_session_usage_delta(&reported);
        assert_eq!(delta.input_tokens, 0);
        assert_eq!(reported_again, reported);
        let followup_calls = Arc::new(AtomicUsize::new(0));
        let observed_calls = followup_calls.clone();
        let followup = MockModel::respond(move |_| {
            observed_calls.fetch_add(1, Ordering::SeqCst);
            MockModelResponse {
                text: Some("Recovered without replaying the paid summary".into()),
                usage: Some(adam_model::mock::MockModelUsage {
                    input_tokens: Some(0),
                    output_tokens: Some(0),
                }),
                ..Default::default()
            }
        });
        let mut followup_config = ToolLoopHarnessConfig::new(
            RunMode::Conversation,
            HarnessToolMap::new(),
            Arc::new(move |_, _| {
                let model = Arc::new(followup.clone()) as adam_model::SharedModel;
                Box::pin(async move { Ok(model) })
            }),
        );
        followup_config.handle_event = Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
        let kept = advance(
            &ToolLoopHarness::new(followup_config),
            reported,
            Some(StepInput {
                message: Some(UserContent::text(FOLLOW_UP)),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(followup_calls.load(Ordering::SeqCst), 1);
        assert_summary_usage(&kept.session);
        let projected = resolve_session_step_result(
            &kept,
            Default::default(),
            RunMode::Conversation,
            &Default::default(),
        )
        .unwrap();
        assert_eq!(
            projected
                .settled()
                .unwrap()
                .usage
                .as_ref()
                .unwrap()
                .input_tokens,
            0,
            "completed summary is not billed again on follow-up settlement"
        );
    }
}
