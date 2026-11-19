//! A failed model call does not end a turn: the harness reissues the step inside the turn's
//! recovery budget, stops the turn (and never the session) when the budget is used up, and
//! keeps the results of inline tools a failed call already ran.
//!
//! These cases are adam's own. eve has no counterpart.

use super::steering::{StreamingModel, parts_stream, streaming_config};
use super::*;
use crate::model_call_recovery::{MODEL_CALL_RECOVERY_MAX_FAILURES, MODEL_CALL_RECOVERY_STATE_KEY};
use crate::types::{HarnessInstrumentation, PrepareAttemptInput};
use adam_definitions::context::CancelToken;
use adam_protocol::FailureEffect;

mod abandoned_calls;
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "failed_call_recovery/input_retention.rs"]
mod input_retention;

/// The provider may have received the call, and its reply did not arrive.
fn lost_reply() -> ModelError {
    ModelError::call_failed(
        "the reply stopped before it finished",
        FailureEffect::Unknown,
        true,
        None,
    )
}

/// A clock that records every sleep and returns at once.
#[derive(Default)]
struct RecordingClock {
    sleeps: PlMutex<Vec<u64>>,
}

impl crate::types::HarnessClock for RecordingClock {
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

/// A clock whose sleeps never end on their own. It signals when one starts.
struct StalledClock {
    sleeping: StdArc<tokio::sync::Notify>,
}

impl crate::types::HarnessClock for StalledClock {
    fn now_ms(&self) -> u64 {
        1_767_225_600_000
    }
    fn sleep(&self, _ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
        self.sleeping.notify_one();
        Box::pin(futures::future::pending())
    }
    fn random_unit(&self) -> f64 {
        0.5
    }
}

#[derive(Default)]
struct RecordingAttempts {
    attempts: PlMutex<Vec<PrepareAttemptInput>>,
}

impl HarnessInstrumentation for RecordingAttempts {
    fn prepare_attempt(
        &self,
        input: PrepareAttemptInput,
    ) -> Option<Arc<dyn crate::types::AttemptScope>> {
        self.attempts.lock().push(input);
        None
    }
}

fn recovery_state(session: &HarnessSession) -> JsonValue {
    session
        .state
        .as_ref()
        .and_then(|state| state.get(MODEL_CALL_RECOVERY_STATE_KEY))
        .cloned()
        .unwrap_or(JsonValue::Null)
}

fn failed_event_types(collector: &EventCollector) -> Vec<&'static str> {
    collector
        .types()
        .into_iter()
        .filter(|kind| {
            matches!(
                *kind,
                "step.failed" | "turn.failed" | "session.waiting" | "session.failed"
            )
        })
        .collect()
}

/// An inline tool that counts how many times it ran.
fn counting_tool(name: &str, runs: &StdArc<AtomicUsize>) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        name,
        "A test tool with a side effect.",
        object(json!({ "type": "object", "properties": {} })),
    );
    let runs = StdArc::clone(runs);
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| {
            let runs = StdArc::clone(&runs);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!("written")))
            }
        },
    ));
    tool
}

// --- the reissue --------------------------------------------------------------------------------

#[tokio::test]
async fn a_reissue_after_an_unknown_outcome_completes_the_turn() {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    let instrumentation = StdArc::new(RecordingAttempts::default());
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Err(lost_reply())
        } else {
            Ok(reply("Here is your answer.", FinishReason::Stop))
        }
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.clock = clock.clone();
    config.instrumentation = Some(instrumentation.clone());

    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    assert!(types.contains(&"turn.completed"), "{types:?}");
    assert_eq!(failed_event_types(&collector), ["session.waiting"]);
    assert_eq!(types.iter().filter(|t| **t == "step.started").count(), 1);
    assert_eq!(types.iter().filter(|t| **t == "step.completed").count(), 1);

    // The reissue is a new call on the same conversation. It ends with a framework note that
    // the wire carries and the history does not.
    let history = history_json(&result.session);
    assert!(history.to_string().contains("Here is your answer."));
    let reissue = model.requests.lock()[1].clone();
    let last = serde_json::to_value(reissue.messages.last().unwrap()).unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("execution.retry"));
    let note = last["content"].to_string();
    assert!(note.contains("gave no reply"), "{note}");
    assert!(note.contains("The work before it stands"), "{note}");
    assert!(!history.to_string().contains("gave no reply"), "{history}");

    // One pause of two seconds, recorded with the failure's code.
    assert_eq!(*clock.sleeps.lock(), [2_000]);
    let attempts = instrumentation.attempts.lock();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].runtime_context.get("eve.retry.reason"), None);
    assert_eq!(
        attempts[1].runtime_context.get("eve.retry.reason"),
        Some(&json!("model_call_outcome_unknown"))
    );
}

#[tokio::test]
async fn the_failure_after_five_recovered_failures_parks_the_turn_and_keeps_the_session() {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    // Six calls fail: the first and the five reissues of the budget. The call after that
    // belongs to the next turn.
    let model = ScriptedModel::new(|_, index| {
        if index <= MODEL_CALL_RECOVERY_MAX_FAILURES as usize {
            Err(lost_reply())
        } else {
            Ok(reply("Here is your answer.", FinishReason::Stop))
        }
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.clock = clock.clone();
    let harness = ToolLoopHarness::new(config);

    let failed = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 6);
    assert!(failed.next.is_park(), "{:?}", failed.next);
    assert_eq!(
        failed_event_types(&collector),
        ["step.failed", "turn.failed", "session.waiting"]
    );
    assert_eq!(*clock.sleeps.lock(), [2_000, 4_000, 8_000, 16_000, 32_000]);

    // `turn.failed` keeps the fields readers use today and adds the envelope.
    let turn_failed = event_json(&collector, "turn.failed");
    assert_eq!(turn_failed["data"]["code"], json!("MODEL_CALL_FAILED"));
    assert_eq!(
        turn_failed["data"]["message"],
        json!("the reply stopped before it finished")
    );
    assert!(turn_failed["data"]["details"]["errorId"].is_string());
    assert_eq!(
        turn_failed["data"]["failure"],
        json!({
            "success": false,
            "code": "model_call_outcome_unknown",
            "reason": "The reply to a model call did not arrive.",
            "effect": "unknown",
            "retryable": true,
            "next": "The work done before the call stands. Send a message to continue.",
        })
    );
    assert_eq!(
        event_json(&collector, "step.failed")["data"].get("failure"),
        None
    );

    // The session is open: the next message starts a turn with a new budget.
    let session_id = failed.session.session_id.clone();
    let resumed = harness
        .run_step(failed.session, Some(user_input("continue")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 7);
    assert_eq!(resumed.session.session_id, session_id);
    assert!(collector.types().contains(&"turn.completed"));
    assert!(!collector.types().contains(&"session.failed"));
}

#[tokio::test]
async fn a_refused_request_parks_without_a_reissue() {
    for error in [
        || ModelError::call_failed("the request is not valid", FailureEffect::None, false, None),
        || api_error(400, "the request is not valid"),
        || ModelError::config("no key for this provider"),
    ] {
        let collector = EventCollector::new();
        let clock = StdArc::new(RecordingClock::default());
        let model = failing_model(error);
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        );
        config.clock = clock.clone();

        let result = ToolLoopHarness::new(config)
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert_eq!(model.calls(), 1);
        assert!(clock.sleeps.lock().is_empty());
        assert!(result.next.is_park(), "{:?}", result.next);
        assert_eq!(
            failed_event_types(&collector),
            ["step.failed", "turn.failed", "session.waiting"]
        );
        let failure = event_json(&collector, "turn.failed")["data"]["failure"].clone();
        assert!(
            matches!(
                failure["code"].as_str(),
                Some(
                    "model_call_not_started"
                        | "model_request_refused"
                        | "model_configuration_invalid"
                )
            ),
            "{failure}"
        );
        assert_eq!(failure["effect"], json!("none"));
        assert_eq!(failure["retryable"], json!(false));
    }
}

#[tokio::test]
async fn a_call_that_was_done_is_not_made_again() {
    let collector = EventCollector::new();
    let model = failing_model(|| {
        ModelError::call_failed("the reply cannot be read", FailureEffect::Done, true, None)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert!(result.next.is_park(), "{:?}", result.next);
    let failure = event_json(&collector, "turn.failed")["data"]["failure"].clone();
    assert_eq!(failure["code"], json!("model_reply_unusable"));
    assert_eq!(failure["effect"], json!("done"));
    assert_eq!(failure["retryable"], json!(false));
}

#[tokio::test]
async fn short_retries_come_first_for_a_call_that_did_nothing() {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    let model = ScriptedModel::new(|_, index| {
        if index < 3 {
            Err(ModelError::call_failed(
                "the route did not answer",
                FailureEffect::None,
                true,
                None,
            ))
        } else {
            Ok(reply("Here is your answer.", FinishReason::Stop))
        }
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.clock = clock.clone();

    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    // Three attempts of the same call, then one reissue.
    assert_eq!(model.calls(), 4);
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(failed_event_types(&collector), ["session.waiting"]);
    let sleeps = clock.sleeps.lock().clone();
    assert_eq!(sleeps.len(), 3, "{sleeps:?}");
    assert!(sleeps[0] < 2_000 && sleeps[1] < 2_000, "{sleeps:?}");
    assert_eq!(sleeps[2], 2_000);
    let requests = model.requests.lock();
    for request in requests.iter().take(3) {
        assert!(
            !serde_json::to_string(&request.messages)
                .unwrap()
                .contains("gave no reply")
        );
    }
    assert!(
        serde_json::to_string(&requests[3].messages)
            .unwrap()
            .contains("gave no reply")
    );
}

#[tokio::test]
async fn a_pause_follows_the_hint_and_stops_when_the_wait_is_used_up() {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    let model = failing_model(|| {
        ModelError::call_failed(
            "the reply stopped before it finished",
            FailureEffect::Unknown,
            true,
            Some(100_000),
        )
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.clock = clock.clone();

    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    // The first pause follows the hint. A second one would pass three minutes in total.
    assert_eq!(model.calls(), 2);
    assert_eq!(*clock.sleeps.lock(), [100_000]);
    assert!(result.next.is_park(), "{:?}", result.next);
    let failure = event_json(&collector, "turn.failed")["data"]["failure"].clone();
    assert_eq!(failure["retryAfterMs"], json!(100_000));
}

#[tokio::test]
async fn the_steps_of_one_turn_share_the_budget() {
    let collector = EventCollector::new();
    // Step one: three failures, then a tool call. Step two: every call fails.
    let model = ScriptedModel::new(|_, index| match index {
        0..=2 => Err(lost_reply()),
        3 => Ok(vec![
            tool_call("call-1", "add", json!({})),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ]),
        _ => Err(lost_reply()),
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &collector,
    ));

    let first = harness
        .run_step(test_session(), Some(user_input("Add the numbers.")))
        .await
        .unwrap();
    assert_eq!(model.calls(), 4);
    assert!(matches!(first.next, StepNext::Continue), "{:?}", first.next);
    assert_eq!(recovery_state(&first.session)["failures"], json!(3));
    assert_eq!(recovery_state(&first.session)["waitedMs"], json!(14_000));

    let second = harness.run_step(first.session, None).await.unwrap();

    // Two more recovered failures use up the budget of five. The next failure parks the turn.
    assert_eq!(model.calls(), 7);
    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(
        failed_event_types(&collector),
        ["step.failed", "turn.failed", "session.waiting"]
    );
}

// --- cancellation and steering ------------------------------------------------------------------

async fn wakes_the_reissue_pause_at_once_on(kind: &str) {
    let steering = CancelToken::new();
    let cancellation = CancelToken::new();
    let sleeping = StdArc::new(tokio::sync::Notify::new());
    // An unknown outcome has no short retries, so the first sleep is the reissue pause.
    let model = failing_model(lost_reply);
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.abort = Some(cancellation.clone());
    config.steering = Some(steering.clone());
    config.clock = Arc::new(StalledClock {
        sleeping: StdArc::clone(&sleeping),
    });
    let harness = ToolLoopHarness::new(config);

    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            harness.run_step(test_session(), Some(user_input("Hi"))),
            async {
                sleeping.notified().await;
                if kind == "cancel" {
                    cancellation.cancel();
                }
                steering.cancel();
            }
        )
    })
    .await
    .expect("the reissue pause must wake on cancellation and on steering");

    if kind == "cancel" {
        let error = result.expect_err("cancellation rejects the step");
        assert!(
            crate::turn_cancellation::is_turn_cancellation(&error),
            "{error:?}"
        );
    } else {
        assert!(result.unwrap().steered);
    }
    // No call is made after the pause was woken, and the turn did not fail.
    assert_eq!(model.calls(), 1);
    assert!(failed_event_types(&collector).is_empty());
}

#[tokio::test]
async fn cancellation_during_a_reissue_pause_ends_the_wait() {
    wakes_the_reissue_pause_at_once_on("cancel").await;
}

#[tokio::test]
async fn steering_during_a_reissue_pause_ends_the_wait() {
    wakes_the_reissue_pause_at_once_on("steer").await;
}

// --- task runs ----------------------------------------------------------------------------------

#[tokio::test]
async fn a_task_run_fails_with_the_envelope_when_the_budget_is_used_up() {
    let collector = EventCollector::new();
    let clock = StdArc::new(RecordingClock::default());
    let model = failing_model(lost_reply);
    let mut config = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
    config.clock = clock.clone();

    // The failure is the task's result. It is not thrown to the durable step, which would
    // send the call again above the harness.
    let result = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Delegated task")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 6);
    assert_eq!(*clock.sleeps.lock(), [2_000, 4_000, 8_000, 16_000, 32_000]);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, Some(true));
    let envelope = json!({
        "success": false,
        "code": "model_call_outcome_unknown",
        "reason": "The reply to a model call did not arrive.",
        "effect": "unknown",
        "retryable": true,
        "next": "The work done before the call stands. Send a message to continue.",
    });
    assert_eq!(done.output, envelope);
    assert_eq!(
        event_json(&collector, "turn.failed")["data"]["failure"],
        envelope
    );
    for failed in ["step.failed", "turn.failed", "session.failed"] {
        assert_eq!(events_of(&collector, failed).len(), 1, "{failed}");
    }
}

#[tokio::test]
async fn a_task_run_recovers_from_an_unknown_outcome_without_the_durable_step() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Err(lost_reply())
        } else {
            Ok(reply("Task result.", FinishReason::Stop))
        }
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Delegated task")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.is_error, None);
    assert_eq!(done.output, json!("Task result."));
    assert!(failed_event_types(&collector).is_empty());
}

// --- inline tools of a failed call --------------------------------------------------------------

/// One call's stream: a tool call the harness runs inline, then the way the call ends.
fn tool_call_then(end: Option<ModelError>) -> ModelStream {
    let mut items: Vec<Result<ModelStreamPart, ModelError>> = vec![
        Ok(ModelStreamPart::StreamStart {
            warnings: Vec::new(),
        }),
        Ok(tool_call("call-write", "write", json!({}))),
    ];
    items.extend(end.map(Err));
    Box::pin(futures::stream::iter(items))
}

async fn keeps_the_result_of_an_inline_tool_when_the_call_then_fails(
    end: fn() -> Option<ModelError>,
) {
    let runs = StdArc::new(AtomicUsize::new(0));
    let collector = EventCollector::new();
    let model = StreamingModel::new(move |_, index| {
        Ok(if index == 0 {
            tool_call_then(end())
        } else {
            parts_stream(reply("The file is written.", FinishReason::Stop))
        })
    });
    let harness = ToolLoopHarness::new(streaming_config(
        tool_map(vec![counting_tool("write", &runs)]),
        &model,
        collector.emit_fn(),
    ));

    let first = harness
        .run_step(test_session(), Some(user_input("Write the file.")))
        .await
        .unwrap();

    // The failed call is kept as a step that holds the tool call and its result.
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(matches!(first.next, StepNext::Continue), "{:?}", first.next);
    let history = history_json(&first.session).to_string();
    assert!(history.contains("call-write"), "{history}");
    assert!(history.contains("written"), "{history}");
    assert_eq!(recovery_state(&first.session)["failures"], json!(1));
    assert!(failed_event_types(&collector).is_empty());

    let second = harness.run_step(first.session, None).await.unwrap();

    // The next call reads the result, so the model does not ask for the tool again.
    assert_eq!(model.calls(), 2);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let prompt = model.prompt(1);
    assert!(prompt.contains("call-write"), "{prompt}");
    assert!(prompt.contains("written"), "{prompt}");
    assert!(second.next.is_park(), "{:?}", second.next);
    assert!(
        history_json(&second.session)
            .to_string()
            .contains("The file is written.")
    );
    assert_eq!(failed_event_types(&collector), ["session.waiting"]);
}

#[tokio::test]
async fn an_inline_tool_does_not_run_twice_when_the_reply_is_lost_after_it_ran() {
    keeps_the_result_of_an_inline_tool_when_the_call_then_fails(|| Some(lost_reply())).await;
}

#[tokio::test]
async fn an_inline_tool_does_not_run_twice_when_the_connection_drops_after_it_ran() {
    // A retryable failure: before this change the short retry sent the same call again and
    // the model asked for the tool a second time.
    keeps_the_result_of_an_inline_tool_when_the_call_then_fails(|| {
        Some(ModelError::Network {
            provider: "eve-mock".into(),
            message: "connection reset".into(),
        })
    })
    .await;
}

#[tokio::test]
async fn an_inline_tool_does_not_run_twice_when_the_stream_ends_without_a_finish() {
    // Before this change this was read as an empty reply and reissued without the result.
    keeps_the_result_of_an_inline_tool_when_the_call_then_fails(|| None).await;
}

#[tokio::test]
async fn a_call_that_fails_after_its_tool_ran_stops_the_turn_when_the_budget_is_used_up() {
    let runs = StdArc::new(AtomicUsize::new(0));
    let collector = EventCollector::new();
    // Five lost replies use up the budget. The sixth call runs a tool and then fails.
    let model = StreamingModel::new(|_, index| {
        if index < MODEL_CALL_RECOVERY_MAX_FAILURES as usize {
            Err(lost_reply())
        } else {
            Ok(tool_call_then(Some(lost_reply())))
        }
    });
    let harness = ToolLoopHarness::new(streaming_config(
        tool_map(vec![counting_tool("write", &runs)]),
        &model,
        collector.emit_fn(),
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Write the file.")))
        .await
        .unwrap();

    // The turn stops, and the result of the tool that ran is in the history for the next turn.
    assert_eq!(model.calls(), 6);
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(result.next.is_park(), "{:?}", result.next);
    let history = history_json(&result.session).to_string();
    assert!(history.contains("call-write"), "{history}");
    assert!(history.contains("written"), "{history}");
    assert_eq!(
        failed_event_types(&collector),
        ["step.failed", "turn.failed", "session.waiting"]
    );
}
