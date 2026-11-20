//! An announced generation closes before the next correction, without becoming a success.
use super::steering::{StreamingModel, parts_stream, streaming_config};
use super::*;
use adam_definitions::context::CancelToken;
use adam_protocol::{
    AssistantStepFinishReason, StepCompletedData, StepFailedData, StepStartedData,
};
use futures::StreamExt as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

fn session() -> HarnessSession {
    HarnessSession {
        session_id: "steered-step-boundary".into(),
        continuation_token: "steered-step-boundary".into(),
        ..test_session()
    }
}

// Steering happens only when the actual producer is polled AFTER its supplied parts. In
// particular, a Finish must reach the native usage observer before this gate interrupts it.
fn cut_after(parts: Vec<ModelStreamPart>, steering: CancelToken) -> ModelStream {
    Box::pin(
        parts_stream(parts).chain(futures::stream::poll_fn(move |_| {
            steering.cancel();
            Poll::Pending
        })),
    )
}

fn completed(collector: &EventCollector) -> Vec<StepCompletedData> {
    collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::StepCompleted(end) => Some(end.clone()),
            _ => None,
        })
        .collect()
}

fn observed_finish() -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: FinishReason::Other,
        usage: ModelUsage {
            input_tokens: 31,
            output_tokens: 17,
            cache_read_tokens: 5,
            cache_write_tokens: 3,
            reasoning_tokens: 0,
        },
        provider_metadata: Some(object(json!({"gateway":{"cost":0.125}}))),
    }
}

struct TerminalTrace(StdArc<AtomicUsize>);
impl crate::types::HarnessInstrumentation for TerminalTrace {
    fn wrap_handle_event(&self, base: HarnessEmitFn, _turn_id: &str) -> HarnessEmitFn {
        let observed = self.0.clone();
        Arc::new(move |event, messages| {
            let (base, observed) = (base.clone(), observed.clone());
            Box::pin(async move {
                if matches!(&event, StreamEventBody::StepCompleted(end)
                    if end.finish_reason == AssistantStepFinishReason::Other)
                {
                    observed.fetch_add(1, Ordering::SeqCst);
                }
                base(event, messages).await
            })
        })
    }
}

#[tokio::test]
async fn closes_original_coordinates_before_correction_and_resumes_same_turn() {
    for observed in [false, true] {
        let steering = CancelToken::new();
        let trigger = steering.clone();
        let model = StreamingModel::new(move |_, index| {
            if index == 0 {
                Ok(cut_after(
                    if observed {
                        vec![observed_finish()]
                    } else {
                        vec![]
                    },
                    trigger.clone(),
                ))
            } else {
                Ok(parts_stream(reply("Corrected answer", FinishReason::Stop)))
            }
        });
        let collector = EventCollector::new();
        let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
        config.steering = Some(steering);
        let instrumented = StdArc::new(AtomicUsize::new(0));
        config.instrumentation = Some(StdArc::new(TerminalTrace(instrumented.clone())));
        let interrupted = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            ToolLoopHarness::new(config).run_step(session(), Some(user_input("Original request"))),
        )
        .await
        .expect("interruption must leave the open provider stream")
        .unwrap();
        assert!(interrupted.steered);
        assert_eq!(
            instrumented.load(Ordering::SeqCst),
            1,
            "closing retains instrumentation"
        );
        let terminal = completed(&collector);
        assert_eq!(terminal.len(), 1);
        assert_eq!(terminal[0].finish_reason, AssistantStepFinishReason::Other);
        assert_eq!((terminal[0].sequence, terminal[0].step_index), (0, 0));
        assert_eq!(terminal[0].turn_id, "turn_0");
        if observed {
            let usage = terminal[0].usage.as_ref().unwrap();
            assert_eq!(usage.input_tokens, Some(39));
            assert_eq!(usage.output_tokens, Some(17));
            assert_eq!(usage.cache_read_tokens, Some(5));
            assert_eq!(usage.cache_write_tokens, Some(3));
            assert_eq!(usage.cost_usd, Some(0.125));
        } else {
            assert_eq!(terminal[0].usage, None);
        }
        assert_eq!(terminal[0].provider_metadata, None);
        // Re-entry uses the serialized native result, not an in-memory publication guard.
        let restored =
            serde_json::from_slice(&serde_json::to_vec(&interrupted.session).unwrap()).unwrap();
        let corrected = ToolLoopHarness::new(streaming_config(
            HarnessToolMap::new(),
            &model,
            collector.emit_fn(),
        ))
        .run_step(restored, Some(user_input("Actually use the correction")))
        .await
        .unwrap();
        assert!(!corrected.steered);
        assert!(corrected.next.is_park());
        assert_eq!(model.calls(), 2);
        let events = collector.events.lock();
        let old_end = events
            .iter()
            .position(|event| {
                matches!(event,
            StreamEventBody::StepCompleted(end) if end.step_index == 0)
            })
            .unwrap();
        let correction = events
            .iter()
            .rposition(|event| matches!(event, StreamEventBody::MessageReceived(_)))
            .unwrap();
        let next_start = events
            .iter()
            .position(|event| {
                matches!(event,
            StreamEventBody::StepStarted(start) if start.step_index == 1)
            })
            .unwrap();
        assert!(old_end < correction && correction < next_start);
        drop(events);
        let ends = completed(&collector);
        assert_eq!(ends.len(), 2, "old closure is not replayed on re-entry");
        assert_eq!(ends[1].finish_reason, AssistantStepFinishReason::Stop);
        assert_eq!(ends[1].turn_id, ends[0].turn_id);
        assert_eq!(ends[1].step_index, 1);
        assert_eq!(
            collector
                .types()
                .iter()
                .filter(|kind| **kind == "turn.completed")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn retry_projection_uses_only_the_latest_actual_attempt_and_omits_unknown_cost() {
    for observed in [false, true] {
        let steering = CancelToken::new();
        let trigger = steering.clone();
        let model = StreamingModel::new(move |_, index| {
            if index == 0 {
                // Existing short-retry policy discards this empty answer, but bills its usage.
                return Ok(parts_stream(vec![observed_finish()]));
            }
            assert_eq!(index, 1);
            Ok(cut_after(
                if observed {
                    vec![finish(FinishReason::Other, usage(2, 3))]
                } else {
                    vec![]
                },
                trigger.clone(),
            ))
        });
        let collector = EventCollector::new();
        let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
        config.steering = Some(steering);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            ToolLoopHarness::new(config).run_step(session(), Some(user_input("Retry safely"))),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.steered);
        assert_eq!(model.calls(), 2);
        let terminal = completed(&collector);
        assert_eq!(terminal.len(), 1);
        if observed {
            let projected = terminal[0].usage.as_ref().unwrap();
            assert_eq!(projected.input_tokens, Some(2));
            assert_eq!(projected.output_tokens, Some(3));
            assert_eq!(projected.cost_usd, None);
            let wire = serde_json::to_value(&terminal[0]).unwrap();
            assert!(wire["usage"].get("costUsd").is_none());
        } else {
            assert_eq!(
                terminal[0].usage, None,
                "prior retry is not this attempt's usage"
            );
        }
        let billed = crate::turn_tag_state::get_turn_usage_state(result.session.state.as_ref())
            .unwrap()
            .session;
        assert_eq!(billed.input_tokens, 39 + if observed { 2 } else { 0 });
        assert_eq!(billed.output_tokens, 17 + if observed { 3 } else { 0 });
        assert_eq!(
            billed.cost_usd, 0.125,
            "projection does not charge usage again"
        );
    }
}

#[tokio::test]
async fn terminal_writer_failure_or_cancellation_cannot_return_a_corrected_continuation() {
    for stop in ["writer", "cancel-before", "cancel-during"] {
        let steering = CancelToken::new();
        let abort = CancelToken::new();
        let trigger = steering.clone();
        let cancel = abort.clone();
        let model = StreamingModel::new(move |_, _| {
            if stop == "cancel-before" {
                cancel.cancel();
            }
            Ok(cut_after(vec![], trigger.clone()))
        });
        let collector = EventCollector::new();
        let calls = StdArc::new(AtomicUsize::new(0));
        let terminal_calls = calls.clone();
        let cancel = abort.clone();
        let emit = hooked_emit(&collector, move |event| {
            if let StreamEventBody::StepCompleted(end) = event
                && end.finish_reason == AssistantStepFinishReason::Other
            {
                terminal_calls.fetch_add(1, Ordering::SeqCst);
                if stop == "writer" {
                    return Err(HarnessError::SessionStreamWrite(
                        crate::session_stream_write_error::SessionStreamWriteError::from_writer(
                            Box::new(std::io::Error::other("terminal physical writer failure")),
                        ),
                    ));
                }
                cancel.cancel();
            }
            Ok(())
        });
        let mut config = streaming_config(HarnessToolMap::new(), &model, emit);
        config.steering = Some(steering);
        config.abort = Some(abort);
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            ToolLoopHarness::new(config).run_step(session(), Some(user_input("Original"))),
        )
        .await
        .unwrap()
        .unwrap_err();
        if stop == "writer" {
            assert!(
                crate::session_stream_write_error::find_session_stream_write_error(&error)
                    .is_some()
            );
        } else {
            assert!(crate::turn_cancellation::is_turn_cancellation(&error));
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(stop != "cancel-before")
        );
        assert_eq!(model.calls(), 1);
        assert_eq!(
            collector
                .types()
                .iter()
                .filter(|kind| **kind == "step.started")
                .count(),
            1
        );
        assert!(!collector.types().contains(&"turn.completed"));
    }
}

#[test]
fn publication_guard_never_reopens_completed_failed_foreign_or_unannounced_frames() {
    let state = HarnessEmissionState {
        sequence: 4,
        step_index: 7,
        turn_id: "live".into(),
        ..Default::default()
    };
    let start = StreamEventBody::StepStarted(StepStartedData {
        model_id: "model".into(),
        sequence: 4,
        step_index: 7,
        turn_id: "live".into(),
    });
    let terminal = |turn_id: &str| {
        StreamEventBody::StepCompleted(StepCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            sequence: 4,
            step_index: 7,
            turn_id: turn_id.into(),
            usage: None,
            provider_metadata: None,
        })
    };
    let mut guard = crate::tool_loop::StepPublication::new(&state);
    assert!(
        !guard.open_for(&state),
        "no start, including accepted-work-only paths"
    );
    guard.observe(&terminal("live"));
    assert!(!guard.open_for(&state));
    guard.observe(&StreamEventBody::StepStarted(StepStartedData {
        model_id: "foreign-model".into(),
        sequence: 4,
        step_index: 7,
        turn_id: "foreign".into(),
    }));
    assert!(
        !guard.open_for(&state),
        "foreign start cannot announce our step"
    );
    guard.observe(&start);
    assert!(guard.open_for(&state));
    guard.observe(&terminal("foreign"));
    assert!(guard.open_for(&state));
    guard.observe(&terminal("live"));
    assert!(!guard.open_for(&state));
    guard.observe(&start);
    assert!(
        !guard.open_for(&state),
        "a repeated announcement cannot reopen a closed frame"
    );
    let mut failed = crate::tool_loop::StepPublication::new(&state);
    failed.observe(&start);
    failed.observe(&StreamEventBody::StepFailed(StepFailedData {
        code: "failed".into(),
        details: None,
        message: "Failure".into(),
        sequence: 4,
        step_index: 7,
        turn_id: "live".into(),
    }));
    assert!(!failed.open_for(&state));
    let mut rejected = crate::tool_loop::StepPublication::new(&state);
    let own = crate::tool_loop::StepPublicationBoundary::from_event(&terminal("live")).unwrap();
    let foreign =
        crate::tool_loop::StepPublicationBoundary::from_event(&terminal("foreign")).unwrap();
    rejected.reject_boundary(&own);
    assert!(
        !rejected.terminal_rejected,
        "unannounced failure grants no authority"
    );
    rejected.observe(&start);
    rejected.reject_boundary(&foreign);
    assert!(!rejected.terminal_rejected);
    rejected.reject_boundary(&own);
    assert!(rejected.terminal_rejected);
    assert!(
        !rejected.closed,
        "sink rejection is not a successful terminal acknowledgement"
    );
    assert!(!rejected.open_for(&state));
    rejected.observe(&start);
    assert!(
        !rejected.open_for(&state),
        "announcement cannot reopen a refused terminal"
    );
}

#[tokio::test]
async fn protected_local_input_keeps_its_normal_terminal_and_executes_once() {
    let model = StreamingModel::new(|_, _| {
        Ok(parts_stream(vec![
            ModelStreamPart::ToolInputStart {
                id: "save".into(),
                tool_name: "save".into(),
                provider_executed: false,
            },
            ModelStreamPart::ToolInputDelta {
                id: "save".into(),
                delta: "{\"value\":1}".into(),
            },
            ModelStreamPart::ToolInputEnd { id: "save".into() },
            tool_call("save", "save", json!({"value":1})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]))
    });
    let executions = StdArc::new(AtomicUsize::new(0));
    let called = executions.clone();
    let mut tool = HarnessToolDefinition::new("save", "Save", object(json!({"type":"object"})));
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |input, _| {
        let called = called.clone();
        async move {
            assert_eq!(input, json!({"value":1}));
            called.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!("saved")))
        }
    }));
    let steering = CancelToken::new();
    let trigger = steering.clone();
    let collector = EventCollector::new();
    let emit = hooked_emit(&collector, move |event| {
        if matches!(event, StreamEventBody::ActionInputAppended(_)) {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(tool_map(vec![tool]), &model, emit);
    config.steering = Some(steering);
    let result = ToolLoopHarness::new(config)
        .run_step(session(), Some(user_input("Save")))
        .await
        .unwrap();
    assert!(!result.steered);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 1);
    let terminal = completed(&collector);
    assert_eq!(terminal.len(), 1);
    assert_eq!(
        terminal[0].finish_reason,
        AssistantStepFinishReason::ToolCalls
    );
}

#[tokio::test]
async fn cost_only_finish_preserves_absent_token_dimensions() {
    let steering = CancelToken::new();
    let trigger = steering.clone();
    let model = StreamingModel::new(move |_, _| {
        let mut part = observed_finish();
        if let ModelStreamPart::Finish { usage, .. } = &mut part {
            *usage = ModelUsage::default();
        }
        Ok(cut_after(vec![part], trigger.clone()))
    });
    let collector = EventCollector::new();
    let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
    config.steering = Some(steering);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        ToolLoopHarness::new(config).run_step(session(), Some(user_input("Only cost observed"))),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.steered);
    let terminal = completed(&collector);
    assert_eq!(terminal.len(), 1);
    let projected = terminal[0].usage.as_ref().unwrap();
    assert_eq!(projected.cost_usd, Some(0.125));
    assert_eq!(projected.input_tokens, None);
    assert_eq!(projected.output_tokens, None);
    assert_eq!(projected.cache_read_tokens, None);
    assert_eq!(projected.cache_write_tokens, None);
    let wire = serde_json::to_value(&terminal[0]).unwrap();
    assert_eq!(wire["usage"], json!({"costUsd":0.125}));
}

struct SteerDuringBackoff(CancelToken);
impl crate::types::HarnessClock for SteerDuringBackoff {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }
    fn sleep(&self, _ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        self.0.cancel();
        Box::pin(futures::future::pending())
    }
    fn random_unit(&self) -> f64 {
        0.5
    }
}

#[tokio::test]
async fn closes_during_retry_backoff_with_only_the_completed_attempt_observation() {
    let steering = CancelToken::new();
    let model = StreamingModel::new(|_, _| Ok(parts_stream(vec![observed_finish()])));
    let collector = EventCollector::new();
    let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
    config.steering = Some(steering.clone());
    config.clock = StdArc::new(SteerDuringBackoff(steering));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        ToolLoopHarness::new(config).run_step(session(), Some(user_input("Steer in backoff"))),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(result.steered);
    assert_eq!(model.calls(), 1, "replacement attempt was never admitted");
    let terminal = completed(&collector);
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].usage.as_ref().unwrap().input_tokens, Some(39));
    assert_eq!(terminal[0].finish_reason, AssistantStepFinishReason::Other);
}

#[tokio::test]
async fn steering_before_model_admission_closes_only_a_successfully_announced_step() {
    for announced in [true, false] {
        let steering = CancelToken::new();
        steering.cancel();
        let model = StreamingModel::new(|_, _| panic!("already steered before model admission"));
        let collector = EventCollector::new();
        let emit = hooked_emit(&collector, move |event| {
            if !announced && matches!(event, StreamEventBody::StepStarted(_)) {
                return Err(HarnessError::SessionStreamWrite(
                    crate::session_stream_write_error::SessionStreamWriteError::from_writer(
                        Box::new(std::io::Error::other("initial physical writer failure")),
                    ),
                ));
            }
            Ok(())
        });
        let mut config = streaming_config(HarnessToolMap::new(), &model, emit);
        config.steering = Some(steering);
        let result = ToolLoopHarness::new(config)
            .run_step(session(), Some(user_input("Original")))
            .await;
        assert_eq!(model.calls(), 0);
        let ends = completed(&collector);
        if announced {
            assert!(result.unwrap().steered);
            let starts: Vec<_> = collector
                .events
                .lock()
                .iter()
                .filter_map(|event| match event {
                    StreamEventBody::StepStarted(data) => Some(data.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(starts.len(), 1);
            assert_eq!(ends.len(), 1);
            assert_eq!(ends[0].finish_reason, AssistantStepFinishReason::Other);
            assert!(ends[0].usage.is_none());
            assert_eq!(ends[0].turn_id, starts[0].turn_id);
            assert_eq!(ends[0].sequence, starts[0].sequence);
            assert_eq!(ends[0].step_index, starts[0].step_index);
        } else {
            assert!(
                crate::session_stream_write_error::find_session_stream_write_error(
                    &result.unwrap_err()
                )
                .is_some()
            );
            assert!(
                ends.is_empty(),
                "a refused announcement cannot authorize a terminal"
            );
        }
    }
}

#[tokio::test]
async fn normal_terminal_hook_error_cannot_be_replaced_by_steering_or_a_second_terminal() {
    let steering = CancelToken::new();
    let model =
        StreamingModel::new(|_, _| Ok(parts_stream(vec![finish(FinishReason::Stop, usage(1, 1))])));
    let collector = EventCollector::new();
    let recorded = collector.emit_fn();
    let trigger = steering.clone();
    let emit: HandleEventFn = Arc::new(move |event, messages| {
        let recorded = recorded.clone();
        let trigger = trigger.clone();
        Box::pin(async move {
            let ordinary_terminal = matches!(&event, StreamEventBody::StepCompleted(data)
                if data.finish_reason == AssistantStepFinishReason::Stop);
            recorded(event, messages).await?;
            if ordinary_terminal {
                trigger.cancel();
                tokio::task::yield_now().await;
                return Err(HarnessError::message(
                    "original normal terminal hook failure",
                ));
            }
            Ok(())
        })
    });
    let mut config = streaming_config(HarnessToolMap::new(), &model, emit);
    config.steering = Some(steering);
    let result = ToolLoopHarness::new(config)
        .run_step(session(), Some(user_input("Quiet root response")))
        .await;
    let ends = completed(&collector);
    assert_eq!(
        ends.len(),
        1,
        "a recorded normal terminal must not be followed by Other"
    );
    assert_eq!(ends[0].finish_reason, AssistantStepFinishReason::Stop);
    let error = result.expect_err("the original terminal error cannot authorize continuation");
    assert!(
        error
            .to_string()
            .contains("original normal terminal hook failure")
    );
    assert_eq!(model.calls(), 1);
    assert!(!collector.types().contains(&"turn.completed"));
}
