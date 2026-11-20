//! Local input publication protects one generation, not every later call in the turn.
use super::steering::{StreamingModel, parts_stream, streaming_config};
use super::*;
use adam_definitions::context::CancelToken;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use std::sync::atomic::{AtomicUsize, Ordering};

const PREFIX: &str = "{\"contents\":\"#!/bin/sh";
const SUFFIX: &str = "\\necho done\"}";
fn session() -> HarnessSession {
    HarnessSession {
        session_id: "streamed-input".into(),
        continuation_token: "streamed-input".into(),
        ..test_session()
    }
}
fn start(provider: bool) -> ModelStreamPart {
    ModelStreamPart::ToolInputStart {
        id: "save-1".into(),
        tool_name: "save".into(),
        provider_executed: provider,
    }
}
fn delta() -> ModelStreamPart {
    ModelStreamPart::ToolInputDelta {
        id: "save-1".into(),
        delta: PREFIX.into(),
    }
}
fn end() -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::ToolInputDelta {
            id: "save-1".into(),
            delta: SUFFIX.into(),
        },
        ModelStreamPart::ToolInputEnd {
            id: "save-1".into(),
        },
        tool_call("save-1", "save", json!({"contents":"#!/bin/sh\necho done"})),
        finish(FinishReason::ToolCalls, usage(1, 1)),
    ]
}
fn reasoning() -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::ReasoningStart {
            id: "r".into(),
            provider_metadata: None,
        },
        ModelStreamPart::ReasoningDelta {
            id: "r".into(),
            delta: "Thinking".into(),
        },
    ]
}
fn save_tool(
    executions: &StdArc<AtomicUsize>,
    inputs: &StdArc<PlMutex<Vec<JsonValue>>>,
) -> HarnessToolDefinition {
    let mut save =
        HarnessToolDefinition::new("save", "Save script", object(json!({"type":"object"})));
    let (executions, inputs) = (executions.clone(), inputs.clone());
    save.execute = Some(HarnessToolDefinition::execute_fn(move |input, _| {
        let (executions, inputs) = (executions.clone(), inputs.clone());
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            inputs.lock().push(input);
            Ok(ToolOutcome::Value(json!("saved once")))
        }
    }));
    save
}
fn count(collector: &EventCollector, kind: &str) -> usize {
    collector
        .types()
        .into_iter()
        .filter(|value| *value == kind)
        .count()
}

#[tokio::test]
async fn keeps_streamed_local_input_once_then_allows_steering_of_a_later_unstarted_generation() {
    let pending: StdArc<PlMutex<Option<UnboundedSender<Result<ModelStreamPart, ModelError>>>>> =
        StdArc::default();
    let slot = pending.clone();
    let model = StreamingModel::new(move |_, index| {
        if index == 2 {
            return Ok(parts_stream(reply(
                "Saved corrected script",
                FinishReason::Stop,
            )));
        }
        let (sender, receiver) = unbounded();
        let initial = if index == 0 {
            vec![start(false), delta()]
        } else {
            reasoning()
        };
        for part in initial {
            sender.unbounded_send(Ok(part)).unwrap();
        }
        *slot.lock() = Some(sender);
        Ok(Box::pin(receiver) as ModelStream)
    });
    let executions = StdArc::new(AtomicUsize::new(0));
    let inputs = StdArc::new(PlMutex::new(Vec::new()));
    let tools = tool_map(vec![save_tool(&executions, &inputs)]);
    let collector = EventCollector::new();
    let published = StdArc::new(tokio::sync::Notify::new());
    let visible = published.clone();
    let emit = hooked_emit(&collector, move |event| {
        if matches!(event, StreamEventBody::ActionInputAppended(_)) {
            visible.notify_one();
        }
        Ok(())
    });
    let steering = CancelToken::new();
    let mut config = streaming_config(tools.clone(), &model, emit);
    config.steering = Some(steering.clone());
    let harness = ToolLoopHarness::new(config);
    let (first, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            harness.run_step(session(), Some(user_input("Write a long script"))),
            async {
                published.notified().await;
                steering.cancel();
                // Let the existing steering listener observe the correction while input is held.
                for _ in 0..10 {
                    tokio::task::yield_now().await;
                }
                assert!(
                    !model.requests.lock()[0]
                        .abort
                        .as_ref()
                        .unwrap()
                        .is_cancelled()
                );
                let sender = pending.lock().take().unwrap();
                for part in end() {
                    sender.unbounded_send(Ok(part)).unwrap();
                }
            }
        )
    })
    .await
    .expect("protected input finishes");
    let first = first.unwrap();
    assert!(!first.steered);
    assert!(matches!(first.next, StepNext::Continue));
    assert_eq!(model.calls(), 1);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(
        *inputs.lock(),
        vec![json!({"contents":"#!/bin/sh\necho done"})]
    );
    let emission = crate::emission_state::get_harness_emission_state(first.session.state.as_ref());
    assert_ne!(emission.assistant_output_started, Some(true));
    assert_eq!(emission.turn_id, "turn_0");
    assert_eq!(count(&collector, "turn.completed"), 0);
    let visible: String = collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionInputAppended(data) => Some(data.input_text_delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(visible, format!("{PREFIX}{SUFFIX}"));

    let later_steering = CancelToken::new();
    let trigger = later_steering.clone();
    let emit = hooked_emit(&collector, move |event| {
        if matches!(event, StreamEventBody::ReasoningAppended(_)) {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(tools.clone(), &model, emit);
    config.steering = Some(later_steering);
    let later = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        ToolLoopHarness::new(config)
            .run_step(first.session, Some(user_input("Also add a comment"))),
    )
    .await
    .expect("a later unstarted generation remains interruptible")
    .unwrap();
    assert!(later.steered);
    assert!(
        model.requests.lock()[1]
            .abort
            .as_ref()
            .unwrap()
            .is_cancelled()
    );
    assert!(model.prompt(1).contains("Also add a comment"));
    assert!(model.prompt(1).contains("saved once"));
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    drop(pending.lock().take());
    let final_step = ToolLoopHarness::new(streaming_config(tools, &model, collector.emit_fn()))
        .run_step(later.session, Some(user_input("Use the corrected comment")))
        .await
        .unwrap();
    assert!(!final_step.steered);
    assert_eq!(model.calls(), 3);
    assert!(model.prompt(2).contains("Use the corrected comment"));
    assert!(model.prompt(2).contains("saved once"));
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(count(&collector, "turn.started"), 1);
    assert_eq!(count(&collector, "turn.completed"), 1);
    assert_eq!(count(&collector, "action.result"), 1);
}

#[tokio::test]
async fn identifiers_and_provider_executed_input_do_not_protect_generation() {
    for provider in [false, true] {
        let pending = StdArc::new(PlMutex::new(None));
        let slot = pending.clone();
        let model = StreamingModel::new(move |_, _| {
            let (sender, receiver) = unbounded();
            sender.unbounded_send(Ok(start(provider))).unwrap();
            if provider {
                sender.unbounded_send(Ok(delta())).unwrap();
            }
            for part in reasoning() {
                sender.unbounded_send(Ok(part)).unwrap();
            }
            *slot.lock() = Some(sender);
            Ok(Box::pin(receiver) as ModelStream)
        });
        let steering = CancelToken::new();
        let trigger = steering.clone();
        let collector = EventCollector::new();
        let emit = hooked_emit(&collector, move |event| {
            if matches!(event, StreamEventBody::ReasoningAppended(_)) {
                trigger.cancel();
            }
            Ok(())
        });
        let executions = StdArc::new(AtomicUsize::new(0));
        let inputs = StdArc::new(PlMutex::new(Vec::new()));
        let mut config = streaming_config(
            tool_map(vec![save_tool(&executions, &inputs)]),
            &model,
            emit,
        );
        config.steering = Some(steering);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            ToolLoopHarness::new(config).run_step(session(), Some(user_input("Start"))),
        )
        .await
        .expect("unpublished local input/provider progress remains interruptible")
        .unwrap();
        assert!(result.steered);
        assert!(
            model.requests.lock()[0]
                .abort
                .as_ref()
                .unwrap()
                .is_cancelled()
        );
        assert_eq!(count(&collector, "action.input.appended"), 0);
        assert_eq!(executions.load(Ordering::SeqCst), 0);
        drop(pending.lock().take());
    }
}

#[tokio::test]
async fn explicit_turn_cancel_still_stops_after_the_local_input_prefix() {
    let executions = StdArc::new(AtomicUsize::new(0));
    let inputs = StdArc::new(PlMutex::new(Vec::new()));
    let pending = StdArc::new(PlMutex::new(None));
    let slot = pending.clone();
    let model = StreamingModel::new(move |_, _| {
        let (sender, receiver) = unbounded();
        for part in [start(false), delta()] {
            sender.unbounded_send(Ok(part)).unwrap();
        }
        *slot.lock() = Some(sender);
        Ok(Box::pin(receiver) as ModelStream)
    });
    let cancellation = CancelToken::new();
    let trigger = cancellation.clone();
    let collector = EventCollector::new();
    let emit = hooked_emit(&collector, move |event| {
        if matches!(event, StreamEventBody::ActionInputAppended(_)) {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(
        tool_map(vec![save_tool(&executions, &inputs)]),
        &model,
        emit,
    );
    config.abort = Some(cancellation);
    config.steering = Some(CancelToken::new());
    let error = ToolLoopHarness::new(config)
        .run_step(session(), Some(user_input("Start")))
        .await
        .unwrap_err();
    assert!(crate::turn_cancellation::is_turn_cancellation(&error));
    let sender = pending.lock().take().unwrap();
    for part in end() {
        let _ = sender.unbounded_send(Ok(part));
    }
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    assert!(inputs.lock().is_empty());
    let results: Vec<_> = collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(data) => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].status, adam_protocol::ActionResultStatus::Failed);
    assert_eq!(
        results[0].error.as_ref().unwrap().code,
        "MODEL_CALL_ATTEMPT_ABANDONED"
    );
    let adam_protocol::RuntimeActionResult::ToolResult(result) = &results[0].result else {
        panic!("the admitted local tool call must retain its failed audit result");
    };
    assert_eq!(result.call_id, "save-1");
    assert_eq!(result.tool_name, "save");
    assert_eq!(result.is_error, Some(true));
}
