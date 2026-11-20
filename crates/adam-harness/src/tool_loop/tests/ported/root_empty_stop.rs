//! Actual empty Stop streams distinguish root quiet success from an unanswered delegated call.
use super::*;
use crate::model_call_recovery::MODEL_CALL_RECOVERY_MAX_FAILURES;
use crate::types::HarnessClock;
use adam_context::ContextReaderExt;
use adam_context::keys::{PARENT_SESSION_KEY, SESSION_CALLBACK_KEY};

/// Same recording-clock seam as failed_call_recovery; retries never wait on wall time here.
#[derive(Default)]
struct RecordingClock {
    sleeps: PlMutex<Vec<u64>>,
}
impl HarnessClock for RecordingClock {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }
    fn sleep(&self, ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        self.sleeps.lock().push(ms);
        Box::pin(async {})
    }
    fn random_unit(&self) -> f64 {
        0.5
    }
}

fn empty_stop() -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::StreamStart {
            warnings: Vec::new(),
        },
        finish(FinishReason::Stop, usage(11, 3)),
    ]
}

#[derive(Clone, Copy, Debug)]
enum Caller {
    Root,
    Parent,
    Callback,
}
impl Caller {
    fn context(self) -> adam_context::SharedContext {
        match self {
            Self::Root => test_context(),
            Self::Parent => delegated_context(),
            Self::Callback => {
                let ctx = test_context();
                ctx.lock().set(
                    &SESSION_CALLBACK_KEY,
                    adam_protocol::SessionCallback {
                        call_id: "callback-call".into(),
                        subagent_name: "callback-only".into(),
                        task_id: None,
                        token: "fixture-callback-token".into(),
                        url: "https://callback.invalid/fixture".into(),
                    },
                );
                assert!(
                    !ctx.lock().has(&PARENT_SESSION_KEY),
                    "callback-only must not accidentally use the parent distinction"
                );
                ctx
            }
        }
    }
}

fn configuration(
    mode: RunMode,
    emit: bool,
    model: &StdArc<ScriptedModel>,
    collector: &StdArc<EventCollector>,
    clock: &StdArc<RecordingClock>,
) -> ToolLoopHarnessConfig {
    let mut cfg = scripted_config(mode, HarnessToolMap::new(), model, collector);
    cfg.clock = clock.clone();
    if !emit {
        cfg.handle_event = None;
    }
    cfg
}

fn assert_success(result: &StepResult, mode: RunMode, output: &str) {
    match mode {
        RunMode::Conversation => {
            assert!(result.next.is_park(), "{:?}", result.next);
            let settled = result
                .settled_turn
                .as_ref()
                .expect("root conversation settles quietly");
            assert_eq!(settled.output, json!(output));
            assert_eq!(settled.is_error, None);
        }
        RunMode::Task => {
            let StepNext::Done(done) = &result.next else {
                panic!("expected completed task: {:?}", result.next)
            };
            assert_eq!(done.output, json!(output));
            assert_eq!(done.is_error, None);
        }
    }
}

#[tokio::test]
async fn root_conversation_and_task_accept_one_empty_stop_with_and_without_emission() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        for emit in [true, false] {
            let collector = EventCollector::new();
            let clock = StdArc::new(RecordingClock::default());
            let model = ScriptedModel::new(|_, index| {
                assert_eq!(index, 0, "successful empty Stop must not reissue");
                Ok(empty_stop())
            });
            let harness =
                ToolLoopHarness::new(configuration(mode, emit, &model, &collector, &clock));
            let result = adam_context::scoped(
                Caller::Root.context(),
                harness.run_step(test_session(), Some(user_input("No reply is needed"))),
            )
            .await
            .unwrap();
            assert_success(&result, mode, "");
            assert_eq!(model.calls(), 1);
            assert!(clock.sleeps.lock().is_empty());
            assert_eq!(
                history_json(&result.session),
                json!([{"role":"user","kind":"user","content":"No reply is needed"}])
            );
            let totals = crate::turn_tag_state::get_session_token_usage(&result.session);
            assert_eq!(totals.input_tokens, 11);
            assert_eq!(totals.output_tokens, 3);
            assert_eq!(totals.cache_read_tokens, 0);
            assert_eq!(totals.cache_write_tokens, 0);
            assert!(!totals.saw_cost);
            let types = collector.types();
            if emit {
                let terminal = if mode == RunMode::Conversation {
                    "session.waiting"
                } else {
                    "session.completed"
                };
                assert_eq!(
                    types,
                    vec![
                        "session.started",
                        "turn.started",
                        "message.received",
                        "step.started",
                        "step.completed",
                        "turn.completed",
                        terminal
                    ]
                );
            } else {
                assert!(types.is_empty());
            }
            for absent in [
                "message.appended",
                "message.completed",
                "step.failed",
                "turn.failed",
                "session.failed",
            ] {
                assert!(!types.contains(&absent), "{mode:?} emit={emit}: {types:?}");
            }
        }
    }
}

#[tokio::test]
async fn parent_and_callback_only_empty_stop_exhaust_the_existing_recovery_budget() {
    for caller in [Caller::Parent, Caller::Callback] {
        for mode in [RunMode::Conversation, RunMode::Task] {
            for emit in [true, false] {
                let collector = EventCollector::new();
                let clock = StdArc::new(RecordingClock::default());
                let model = ScriptedModel::new(|_, _| Ok(empty_stop()));
                let harness =
                    ToolLoopHarness::new(configuration(mode, emit, &model, &collector, &clock));
                let outcome = adam_context::scoped(
                    caller.context(),
                    harness.run_step(
                        test_session(),
                        Some(user_input("The parent awaits a response")),
                    ),
                )
                .await;
                assert_eq!(model.calls(), MODEL_CALL_RECOVERY_MAX_FAILURES as usize + 1);
                assert_eq!(*clock.sleeps.lock(), [2_000, 4_000, 8_000, 16_000, 32_000]);
                if !emit {
                    let error = outcome
                        .expect_err("non-emitting delegated exhaustion must remain an error");
                    assert!(
                        error.to_string().contains("did not return a response"),
                        "{caller:?}: {error:?}"
                    );
                    assert!(collector.types().is_empty());
                    continue;
                }
                let result = outcome.unwrap();
                match mode {
                    RunMode::Conversation => {
                        assert!(result.next.is_park());
                        let settled = result.settled_turn.as_ref().unwrap();
                        assert_eq!(settled.is_error, Some(true));
                        assert!(
                            settled
                                .output
                                .as_str()
                                .unwrap()
                                .contains("did not return a response")
                        );
                        assert!(collector.types().contains(&"turn.failed"));
                    }
                    RunMode::Task => {
                        let StepNext::Done(done) = result.next else {
                            panic!("delegated task must settle its error")
                        };
                        assert_eq!(done.is_error, Some(true));
                        assert_eq!(done.output["code"], json!("model_reply_empty"));
                        assert!(collector.types().contains(&"session.failed"));
                    }
                }
                let failed = serde_json::to_value(collector.find("step.failed").unwrap()).unwrap();
                assert!(
                    failed["data"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("did not return a response")
                );
                assert!(!collector.types().contains(&"message.completed"));
            }
        }
    }
}

#[tokio::test]
async fn delegated_first_empty_stop_then_real_text_recovers_for_each_caller_and_path() {
    for caller in [Caller::Parent, Caller::Callback] {
        for mode in [RunMode::Conversation, RunMode::Task] {
            for emit in [true, false] {
                let collector = EventCollector::new();
                let clock = StdArc::new(RecordingClock::default());
                let model = ScriptedModel::new(|request, index| {
                    if index == 0 {
                        return Ok(empty_stop());
                    }
                    assert_eq!(index, 1);
                    let tail = serde_json::to_value(request.messages.last().unwrap()).unwrap();
                    assert_eq!(tail["kind"], json!("execution.retry"));
                    assert!(
                        tail["content"]
                            .as_str()
                            .unwrap()
                            .contains("was not delivered")
                    );
                    Ok(reply("The delegated answer is ready.", FinishReason::Stop))
                });
                let harness =
                    ToolLoopHarness::new(configuration(mode, emit, &model, &collector, &clock));
                let result = adam_context::scoped(
                    caller.context(),
                    harness.run_step(test_session(), Some(user_input("Answer the parent"))),
                )
                .await
                .unwrap();
                assert_success(&result, mode, "The delegated answer is ready.");
                assert_eq!(model.calls(), 2);
                assert_eq!(*clock.sleeps.lock(), [2_000]);
                assert!(
                    !history_json(&result.session)
                        .to_string()
                        .contains("was not delivered")
                );
                assert!(collector.types().iter().all(|kind| !matches!(
                    *kind,
                    "step.failed" | "turn.failed" | "session.failed"
                )));
            }
        }
    }
}

#[tokio::test]
async fn root_empty_stop_still_requires_the_existing_output_schema_to_be_fulfilled() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        for emit in [true, false] {
            let collector = EventCollector::new();
            let clock = StdArc::new(RecordingClock::default());
            let model = ScriptedModel::new(|_, index| {
                assert_eq!(index, 0);
                Ok(empty_stop())
            });
            let harness =
                ToolLoopHarness::new(configuration(mode, emit, &model, &collector, &clock));
            let mut session = test_session();
            session.output_schema = Some(object(json!({"type":"object"})));
            let result = adam_context::scoped(
                Caller::Root.context(),
                harness.run_step(session, Some(user_input("Produce the schema result"))),
            )
            .await
            .unwrap();
            assert_eq!(model.calls(), 1);
            assert!(clock.sleeps.lock().is_empty());
            assert_eq!(result.session.output_schema, None);
            match mode {
                RunMode::Conversation => {
                    assert!(result.next.is_park());
                    assert_eq!(result.settled_turn.as_ref().unwrap().is_error, Some(true));
                }
                RunMode::Task => {
                    let StepNext::Done(done) = result.next else {
                        panic!("unfulfilled schema must end task")
                    };
                    assert_eq!(done.is_error, Some(true));
                }
            }
            if emit {
                let StreamEventBody::StepFailed(failed) = collector.find("step.failed").unwrap()
                else {
                    panic!("expected schema failure")
                };
                assert_eq!(failed.code, "OUTPUT_SCHEMA_NOT_FULFILLED");
            } else {
                assert!(collector.types().is_empty());
            }
        }
    }
}
