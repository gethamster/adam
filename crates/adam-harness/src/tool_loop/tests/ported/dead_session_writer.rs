//! Native writer ownership stops one invocation; arbitrary callback errors keep their policy.
use super::steering::{StreamingModel, streaming_config};
use super::*;
use crate::session_stream_write_error::{SessionStreamWriteError, find_session_stream_write_error};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn failure() -> HarnessError {
    HarnessError::SessionStreamWrite(SessionStreamWriteError::from_writer(Box::new(
        std::io::Error::other("fixture physical writer failure"),
    )))
}

fn failing_sink(
    dies_at: &'static str,
    native: bool,
    after_death: Arc<AtomicUsize>,
    on_death: Option<CancelToken>,
) -> HarnessEmitFn {
    let dead = Arc::new(AtomicBool::new(false));
    let original = failure();
    Arc::new(move |event, _| {
        if dead.load(Ordering::SeqCst) {
            after_death.fetch_add(1, Ordering::SeqCst);
            let error = if native {
                original.clone()
            } else {
                HarnessError::message("ordinary callback failure")
            };
            return Box::pin(async { Err(error) });
        }
        if event.event_type() == dies_at {
            dead.store(true, Ordering::SeqCst);
            if let Some(signal) = &on_death {
                signal.cancel();
            }
            let error = if native {
                original.clone()
            } else {
                HarnessError::message("ordinary callback failure")
            };
            return Box::pin(async { Err(error) });
        }
        Box::pin(async { Ok(()) })
    })
}

#[tokio::test]
async fn dead_session_writer_native_failure_does_not_reclassify_generic_callbacks() {
    for native in [true, false] {
        let model = ScriptedModel::new(|_, _| Ok(reply("A reply", FinishReason::Stop)));
        let after = Arc::new(AtomicUsize::new(0));
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &EventCollector::new(),
        );
        config.handle_event = Some(failing_sink(
            "message.appended",
            native,
            after.clone(),
            None,
        ));
        let error = ToolLoopHarness::new(config)
            .run_step(test_session(), Some(user_input("original request")))
            .await
            .unwrap_err();
        assert_eq!(find_session_stream_write_error(&error).is_some(), native);
        assert_eq!(model.calls(), if native { 1 } else { 6 });
        if native {
            assert_eq!(after.load(Ordering::SeqCst), 0);
        } else {
            assert!(after.load(Ordering::SeqCst) > 0);
        }
    }
}

#[tokio::test]
async fn dead_session_writer_preserves_native_identity_before_abort_steering_and_compaction() {
    for phase in [
        "step.started",
        "message.appended",
        "reasoning.appended",
        "compaction.requested",
        "compaction.completed",
    ] {
        for stop in ["none", "abort", "steer"] {
            let model = ScriptedModel::new(|request, _| {
                if !super::manual_compaction::is_summary(request) {
                    let mut parts = vec![
                        ModelStreamPart::ReasoningStart {
                            id: "r".into(),
                            provider_metadata: None,
                        },
                        ModelStreamPart::ReasoningDelta {
                            id: "r".into(),
                            delta: "Thinking before visible output".into(),
                        },
                        ModelStreamPart::ReasoningEnd {
                            id: "r".into(),
                            provider_metadata: None,
                        },
                    ];
                    parts.extend(reply("Reply", FinishReason::Stop));
                    return Ok(parts);
                }
                Ok(reply(
                    if super::manual_compaction::is_summary(request) {
                        "Summary"
                    } else {
                        "Reply"
                    },
                    FinishReason::Stop,
                ))
            });
            let parent = CancelToken::new();
            let steering = CancelToken::new();
            let on_death = match stop {
                "abort" => Some(parent.clone()),
                "steer" => Some(steering.clone()),
                _ => None,
            };
            let after = Arc::new(AtomicUsize::new(0));
            let mut config = scripted_config(
                RunMode::Conversation,
                HarnessToolMap::new(),
                &model,
                &EventCollector::new(),
            );
            config.abort = Some(parent.clone());
            config.steering = Some(steering);
            config.handle_event = Some(failing_sink(phase, true, after.clone(), on_death));
            let mut session = test_session();
            if phase.starts_with("compaction.") {
                session.history = vec![
                    ModelMessage::user_text("Earlier notes"),
                    ModelMessage::assistant_text("Earlier work"),
                ]
                .into();
                session.compaction.last_known_input_tokens = Some(150_000);
                session.compaction.last_known_prompt_message_count = Some(session.history.len());
                session.compaction.recent_window_size = 1;
            }
            let error = ToolLoopHarness::new(config)
                .run_step(session, Some(user_input("original request")))
                .await
                .unwrap_err();
            assert!(
                find_session_stream_write_error(&error).is_some(),
                "{phase}/{stop}: {error:?}"
            );
            assert!(!error.is_model_stream_stalled());
            assert_eq!(after.load(Ordering::SeqCst), 0, "{phase}/{stop}");
            assert_eq!(
                model.calls(),
                match phase {
                    "step.started" | "compaction.requested" => 0,
                    _ => 1,
                }
            );
            assert_eq!(
                parent.is_cancelled(),
                stop == "abort",
                "local writer stop must not cancel the parent"
            );
        }
    }
}

#[tokio::test]
async fn dead_session_writer_during_recovery_does_not_add_provider_retries() {
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![finish(FinishReason::Other, ModelUsage::default())]
        } else {
            reply("Recovered reply", FinishReason::Stop)
        })
    });
    let after = Arc::new(AtomicUsize::new(0));
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(failing_sink("message.appended", true, after.clone(), None));
    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("original request")))
        .await
        .unwrap_err();
    assert!(find_session_stream_write_error(&error).is_some());
    assert_eq!(model.calls(), 2);
    assert_eq!(after.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn dead_session_writer_tool_result_write_does_not_settle_twice_or_replay_the_effect() {
    let effects = Arc::new(AtomicUsize::new(0));
    let executed = effects.clone();
    let mut tool = inline_tool("work", json!("finished"));
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        executed.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("finished"))) }
    }));
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("work-1", "work", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ])
    });
    let after = Arc::new(AtomicUsize::new(0));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(failing_sink("action.result", true, after.clone(), None));
    let error = adam_context::scoped(
        test_context(),
        ToolLoopHarness::new(config).run_step(test_session(), Some(user_input("work"))),
    )
    .await
    .unwrap_err();
    assert!(find_session_stream_write_error(&error).is_some());
    assert_eq!(model.calls(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(after.load(Ordering::SeqCst), 0);
}

struct Dropped(Arc<tokio::sync::Notify>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

// Bounds the live detached-driver fixture, outside any durable workflow.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn dead_session_writer_local_stop_fences_gated_detached_driver_without_cancelling_parent() {
    let parent = CancelToken::new();
    let dropped = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let observed = Arc::new(PlMutex::new(None));
    let seen = observed.clone();
    let notice = dropped.clone();
    let gate = release.clone();
    let model = StreamingModel::new(move |request, _| {
        *seen.lock() = request.abort.clone();
        let guard = Dropped(notice.clone());
        let gate = gate.clone();
        Ok(Box::pin(futures::stream::unfold(
            (0, guard),
            move |(index, guard)| {
                let gate = gate.clone();
                async move {
                    let part = match index {
                        0 => ModelStreamPart::TextStart {
                            id: "reply".into(),
                            provider_metadata: None,
                        },
                        1 => ModelStreamPart::TextDelta {
                            id: "reply".into(),
                            delta: "Reply before writer death".into(),
                        },
                        2 => {
                            gate.notified().await;
                            tool_call("too-late", "work", json!({}))
                        }
                        _ => return None,
                    };
                    Some((Ok(part), (index + 1, guard)))
                }
            },
        )) as ModelStream)
    });
    let effects = Arc::new(AtomicUsize::new(0));
    let count = effects.clone();
    let mut tool = inline_tool("work", json!("must not execute"));
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("late"))) }
    }));
    let after = Arc::new(AtomicUsize::new(0));
    let mut config = streaming_config(
        tool_map(vec![tool]),
        &model,
        failing_sink("message.appended", true, after.clone(), None),
    );
    config.abort = Some(parent.clone());
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ToolLoopHarness::new(config).run_step(test_session(), Some(user_input("work"))),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(find_session_stream_write_error(&error).is_some());
    assert!(!parent.is_cancelled());
    assert!(observed.lock().as_ref().unwrap().is_cancelled());
    tokio::time::timeout(std::time::Duration::from_secs(5), dropped.notified())
        .await
        .expect("detached model driver must release the gated provider stream");
    release.notify_one();
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(model.calls(), 1);
    assert_eq!(after.load(Ordering::SeqCst), 0);
}
