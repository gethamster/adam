//! `harness/tool-loop-steering.integration.test.ts`, ported 1:1: generation steering against a
//! model whose stream the test drives part by part.

use super::*;
use adam_definitions::context::CancelToken;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use std::sync::atomic::{AtomicUsize, Ordering};

type StreamScript = dyn Fn(&ModelRequest, usize) -> Result<ModelStream, ModelError> + Send + Sync;

/// A model whose every call hands back a caller-built stream (`MockLanguageModelV3.doStream`).
pub(super) struct StreamingModel {
    script: Box<StreamScript>,
    pub(super) requests: PlMutex<Vec<ModelRequest>>,
}

impl StreamingModel {
    pub(super) fn new(
        script: impl Fn(&ModelRequest, usize) -> Result<ModelStream, ModelError> + Send + Sync + 'static,
    ) -> StdArc<Self> {
        StdArc::new(Self {
            script: Box::new(script),
            requests: PlMutex::new(Vec::new()),
        })
    }
    pub(super) fn calls(&self) -> usize {
        self.requests.lock().len()
    }
    pub(super) fn prompt(&self, index: usize) -> String {
        serde_json::to_string(&self.requests.lock()[index].messages).unwrap()
    }
}

impl LanguageModel for StreamingModel {
    fn provider(&self) -> &str {
        "eve-mock"
    }
    fn model_id(&self) -> &str {
        "steering-model"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let index = {
            let mut requests = self.requests.lock();
            requests.push(request.clone());
            requests.len() - 1
        };
        let stream = (self.script)(&request, index);
        Box::pin(async move { stream })
    }
}

pub(super) fn parts_stream(parts: Vec<ModelStreamPart>) -> ModelStream {
    Box::pin(futures::stream::iter(parts.into_iter().map(Ok)))
}

pub(super) fn streaming_config(
    tools: HarnessToolMap,
    model: &StdArc<StreamingModel>,
    emit: HandleEventFn,
) -> ToolLoopHarnessConfig {
    let shared: SharedModel = model.clone();
    let resolve: ResolveModelFn = Arc::new(move |_reference, _instance| {
        let model = shared.clone();
        Box::pin(async move { Ok(model) })
    });
    let mut config = ToolLoopHarnessConfig::new(RunMode::Conversation, tools, resolve);
    config.handle_event = Some(emit);
    config.clock = Arc::new(TestClock);
    config.deployment_host = None;
    config
}

fn steering_session() -> HarnessSession {
    let mut session = test_session();
    session.agent.system = "Test assistant".into();
    session.continuation_token = "steering-session".into();
    session.session_id = "steering-session".into();
    session
}

fn answer(text: &str) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(finish(FinishReason::Stop, usage(1, 1)));
    parts
}

fn count(collector: &EventCollector, event_type: &str) -> usize {
    collector
        .types()
        .into_iter()
        .filter(|kind| *kind == event_type)
        .count()
}

/// A clock whose backoff sleeps never elapse on their own; it signals when one starts.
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

async fn wakes_retry_backoff_immediately_on(kind: &str) {
    let steering = CancelToken::new();
    let cancellation = CancelToken::new();
    let sleeping = StdArc::new(tokio::sync::Notify::new());
    let model = StreamingModel::new(|_, _| {
        Ok(parts_stream(vec![ModelStreamPart::Error {
            message: "Connection interrupted".into(),
            error_type: Some("overloaded_error".into()),
        }]))
    });
    let collector = EventCollector::new();
    let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
    config.abort = Some(cancellation.clone());
    config.steering = Some(steering.clone());
    config.clock = Arc::new(StalledClock {
        sleeping: StdArc::clone(&sleeping),
    });
    let harness = ToolLoopHarness::new(config);

    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            harness.run_step(
                steering_session(),
                Some(user_input("Prepare Alice's report"))
            ),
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
    .expect("the retry backoff must wake on steering");

    if kind == "cancel" {
        let error = result.expect_err("cancellation rejects the step");
        assert!(
            crate::turn_cancellation::is_turn_cancellation(&error),
            "{error:?}"
        );
    } else {
        assert!(result.unwrap().steered);
    }
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn wakes_retry_backoff_immediately_on_steer() {
    wakes_retry_backoff_immediately_on("steer").await;
}

#[tokio::test]
async fn wakes_retry_backoff_immediately_on_cancel() {
    wakes_retry_backoff_immediately_on("cancel").await;
}

async fn finishes_committing_when_a_correction_arrives_during_publication(boundary: &'static str) {
    let steering = CancelToken::new();
    let model = StreamingModel::new(move |_, _| {
        if boundary == "step.failed" {
            return Err(ModelError::other("Model unavailable"));
        }
        Ok(parts_stream(vec![
            tool_call(
                "question-1",
                "ask_question",
                json!({ "prompt": "Which year should Alice use?" }),
            ),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]))
    });
    let collector = EventCollector::new();
    let trigger = steering.clone();
    let emit = hooked_emit(&collector, move |event| {
        if event.event_type() == boundary {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(tool_map(vec![question_tool()]), &model, emit);
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    config.steering = Some(steering);

    let result = ToolLoopHarness::new(config)
        .run_step(
            steering_session(),
            Some(user_input("Report only if there is a new update")),
        )
        .await
        .unwrap();

    assert!(!result.steered);
    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(count(&collector, boundary), 1, "{:?}", collector.types());
    assert_eq!(count(&collector, "session.waiting"), 1);
    assert_eq!(count(&collector, "message.appended"), 0);
}

#[tokio::test]
async fn finishes_committing_input_requested_when_a_correction_arrives_during_publication() {
    finishes_committing_when_a_correction_arrives_during_publication("input.requested").await;
}

#[tokio::test]
async fn finishes_committing_turn_completed_when_a_correction_arrives_during_publication() {
    finishes_committing_when_a_correction_arrives_during_publication("turn.completed").await;
}

#[tokio::test]
async fn finishes_committing_step_failed_when_a_correction_arrives_during_publication() {
    finishes_committing_when_a_correction_arrives_during_publication("step.failed").await;
}

#[tokio::test]
async fn commits_the_original_input_and_turn_preamble_when_steering_precedes_model_startup() {
    let steering = CancelToken::new();
    steering.cancel();
    let model = StreamingModel::new(|_, _| Ok(parts_stream(answer("unreachable"))));
    let collector = EventCollector::new();
    let mut config = streaming_config(HarnessToolMap::new(), &model, collector.emit_fn());
    config.steering = Some(steering);

    let result = ToolLoopHarness::new(config)
        .run_step(steering_session(), Some(user_input("Original request")))
        .await
        .unwrap();

    assert!(result.steered);
    assert_eq!(model.calls(), 0);
    assert!(
        history_json(&result.session)
            .to_string()
            .contains("Original request")
    );
    assert_eq!(count(&collector, "turn.started"), 1);
    assert_eq!(count(&collector, "turn.completed"), 0);
    assert_eq!(count(&collector, "turn.cancelled"), 0);
}

#[tokio::test]
async fn interrupts_before_provider_search_drops_late_output_and_resumes_the_same_turn() {
    let steering = CancelToken::new();
    let first_stream: StdArc<
        PlMutex<Option<UnboundedSender<adam_model::ModelResult<ModelStreamPart>>>>,
    > = StdArc::new(PlMutex::new(None));
    let slot = StdArc::clone(&first_stream);
    let model = StreamingModel::new(move |_, index| {
        if index > 0 {
            return Ok(parts_stream(answer("Corrected 2025 answer")));
        }
        let (sender, receiver) = unbounded();
        for part in [
            ModelStreamPart::StreamStart {
                warnings: Vec::new(),
            },
            ModelStreamPart::ReasoningStart {
                id: "thinking".into(),
                provider_metadata: None,
            },
            ModelStreamPart::ReasoningDelta {
                id: "thinking".into(),
                delta: "Checking the year".into(),
            },
        ] {
            sender.unbounded_send(Ok(part)).unwrap();
        }
        *slot.lock() = Some(sender);
        Ok(Box::pin(receiver) as ModelStream)
    });
    let collector = EventCollector::new();
    let trigger = steering.clone();
    let emit = hooked_emit(&collector, move |event| {
        if event.event_type() == "reasoning.appended" {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(HarnessToolMap::new(), &model, emit.clone());
    config.steering = Some(steering);

    let interrupted = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        ToolLoopHarness::new(config)
            .run_step(steering_session(), Some(user_input("Who won in 2026?"))),
    )
    .await
    .expect("steering interrupts the open stream")
    .unwrap();

    let provider_signal = model.requests.lock()[0].abort.clone().unwrap();
    assert!(provider_signal.is_cancelled());
    assert!(interrupted.steered);
    assert_eq!(
        crate::emission_state::get_harness_emission_state(interrupted.session.state.as_ref())
            .turn_id,
        "turn_0"
    );
    // The provider ignores abort and finishes its obsolete request anyway.
    if let Some(sender) = first_stream.lock().take() {
        let mut late = vec![ModelStreamPart::ToolCall {
            tool_call_id: "search".into(),
            tool_name: "web_search".into(),
            input: json!({}),
            raw_input: "{}".into(),
            provider_executed: true,
            invalid: None,
            provider_metadata: None,
        }];
        late.extend(answer("Stale 2026 answer"));
        for part in late {
            let _ = sender.unbounded_send(Ok(part));
        }
    }

    let result = ToolLoopHarness::new(streaming_config(HarnessToolMap::new(), &model, emit))
        .run_step(interrupted.session, Some(user_input("Actually 2025")))
        .await
        .unwrap();

    assert!(!result.steered);
    assert_eq!(count(&collector, "turn.started"), 1);
    assert_eq!(count(&collector, "turn.completed"), 1);
    assert_eq!(count(&collector, "message.received"), 2);
    assert_eq!(count(&collector, "turn.cancelled"), 0);
    assert_eq!(count(&collector, "turn.failed"), 0);
    let answers: String = collector
        .events
        .lock()
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::MessageAppended(data) => Some(data.message_delta.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(answers, "Corrected 2025 answer");
    let prompt = model.prompt(1);
    assert!(prompt.contains("Who won in 2026?"), "{prompt}");
    assert!(prompt.contains("Actually 2025"), "{prompt}");
    assert!(!prompt.contains("Stale"), "{prompt}");
}

#[tokio::test]
async fn finishes_a_local_tool_once_and_preserves_its_result_for_the_corrected_model_call() {
    let steering = CancelToken::new();
    let executing = StdArc::new(tokio::sync::Notify::new());
    let release = StdArc::new(tokio::sync::Notify::new());
    let executions = StdArc::new(AtomicUsize::new(0));
    let mut save =
        HarnessToolDefinition::new("save", "Save once", object(json!({ "type": "object" })));
    {
        let executing = StdArc::clone(&executing);
        let release = StdArc::clone(&release);
        let executions = StdArc::clone(&executions);
        save.execute = Some(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let executing = StdArc::clone(&executing);
                let release = StdArc::clone(&release);
                let executions = StdArc::clone(&executions);
                async move {
                    executions.fetch_add(1, Ordering::SeqCst);
                    executing.notify_one();
                    release.notified().await;
                    Ok(ToolOutcome::Value(json!("saved")))
                }
            },
        ));
    }
    let model = StreamingModel::new(|_, index| {
        Ok(parts_stream(if index == 0 {
            vec![
                tool_call("save-1", "save", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            answer("Corrected")
        }))
    });
    let collector = EventCollector::new();
    let tools = tool_map(vec![save]);
    let mut config = streaming_config(tools.clone(), &model, collector.emit_fn());
    config.steering = Some(steering.clone());
    let harness = ToolLoopHarness::new(config);

    let (completed, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            harness.run_step(steering_session(), Some(user_input("Save this"))),
            async {
                executing.notified().await;
                steering.cancel();
                release.notify_one();
            }
        )
    })
    .await
    .expect("the tool finishes");
    let completed = completed.unwrap();
    assert!(!completed.steered);

    ToolLoopHarness::new(streaming_config(tools, &model, collector.emit_fn()))
        .run_step(
            completed.session,
            Some(user_input("Use the corrected year")),
        )
        .await
        .unwrap();

    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let prompt = model.prompt(1);
    assert!(prompt.contains("saved"), "{prompt}");
    assert!(prompt.contains("Use the corrected year"), "{prompt}");
}

#[tokio::test]
async fn does_not_interrupt_after_assistant_text_has_been_published() {
    let steering = CancelToken::new();
    let model = StreamingModel::new(|_, _| Ok(parts_stream(answer("Already streaming"))));
    let collector = EventCollector::new();
    let trigger = steering.clone();
    let emit = hooked_emit(&collector, move |event| {
        if event.event_type() == "message.appended" {
            trigger.cancel();
        }
        Ok(())
    });
    let mut config = streaming_config(HarnessToolMap::new(), &model, emit);
    config.steering = Some(steering);

    let result = ToolLoopHarness::new(config)
        .run_step(steering_session(), Some(user_input("Start")))
        .await
        .unwrap();

    assert!(!result.steered);
    let provider_signal = model.requests.lock()[0].abort.clone().unwrap();
    assert!(!provider_signal.is_cancelled());
    assert_eq!(count(&collector, "turn.completed"), 1);
}
