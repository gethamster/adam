//! Trusted cleanup boundaries cross the real session sink and native tool-loop harness.
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_channel::{
    AdapterBehavior, AdapterContext, BoxError, BoxFuture, ChannelAdapter, ChannelBoundaryError,
};
use adam_context::keys::{SESSION_ID_KEY, TURN_DELIVERY_IDS_KEY};
use adam_context::{ContextContainer, ContextReaderExt, share};
use adam_definitions::tool::ToolOutcome;
use adam_harness::ToolLoopHarness;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_harness::types::{
    CompactionConfig, HarnessSession, HarnessToolMap, SessionAgent, SessionToolDefinition,
    StepInput, ToolLoopHarnessConfig,
};
use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_protocol::{JsonObject, JsonValue, RunMode, StreamEventBody, UserContent};
use adam_runtime::hook_registry::create_runtime_hook_registry;
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
use futures::StreamExt;
use serde_json::json;

struct CleanupBoundary {
    denied: Arc<AtomicBool>,
    boundary: &'static str,
    reply_attempts: AtomicUsize,
}

impl AdapterBehavior for CleanupBoundary {
    fn event_types(&self) -> Vec<&'static str> {
        vec![self.boundary, "message.completed"]
    }

    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            if event.event_type() == self.boundary {
                ctx.state
                    .lock()
                    .insert("cleanupAttempted".into(), true.into());
                if self.denied.load(Ordering::SeqCst) {
                    return Err(Box::new(ChannelBoundaryError::new(
                        "Credential cleanup could not be confirmed.",
                    )) as BoxError);
                }
            }
            if event.event_type() == "message.completed" {
                self.reply_attempts.fetch_add(1, Ordering::SeqCst);
                return Err("ordinary reply delivery failed".into());
            }
            Ok(())
        })
    }
}

fn fixture_harness(
    handle_event: adam_harness::types::HarnessEmitFn,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
) -> ToolLoopHarness {
    fixture_harness_with_execute(
        handle_event,
        model_calls,
        RunMode::Conversation,
        false,
        None,
        HarnessToolDefinition::execute_fn(move |_, _| {
            tool_calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(ToolOutcome::Value(json!({"worked":true}))) }
        }),
    )
}

// Exercises a provider error arriving after the tool was admitted in the same stream.
struct FailOnceAfterTool {
    model: MockModel,
    failed: AtomicBool,
}

impl adam_model::LanguageModel for FailOnceAfterTool {
    fn provider(&self) -> &str {
        "mock"
    }
    fn model_id(&self) -> &str {
        "cleanup-failure"
    }
    fn is_mock(&self) -> bool {
        true
    }
    #[expect(
        clippy::result_large_err,
        reason = "the native ModelStream contract carries the owning ModelError type"
    )]
    fn stream(
        &self,
        request: adam_model::ModelRequest,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::ModelStream>> {
        Box::pin(async move {
            let stream = adam_model::LanguageModel::stream(&self.model, request).await?;
            if self.failed.swap(true, Ordering::SeqCst) {
                return Ok(stream);
            }
            Ok(Box::pin(stream.map(|part| match part {
                Ok(adam_model::ModelStreamPart::Finish { .. }) => {
                    Err(adam_model::ModelError::ApiCall {
                        retryable: Some(true),
                        provider: "mock".into(),
                        status: 503,
                        message: "Transient provider failure".into(),
                        body: String::new(),
                        data: None,
                    })
                }
                other => other,
            })) as adam_model::ModelStream)
        })
    }
}

fn fixture_harness_with_execute(
    handle_event: adam_harness::types::HarnessEmitFn,
    model_calls: Arc<AtomicUsize>,
    mode: RunMode,
    fail_finish: bool,
    abort: Option<adam_definitions::context::CancelToken>,
    execute: adam_harness::execute_tool::HarnessExecuteFn,
) -> ToolLoopHarness {
    let count = model_calls.clone();
    let model = MockModel::respond(move |request: MockModelRequest| {
        count.fetch_add(1, Ordering::SeqCst);
        if request.tool_results.is_empty() {
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "work".into(),
                    input: Some(json!({})),
                    id: Some("call-work".into()),
                }],
                usage: None,
            }
        } else {
            MockModelResponse::from("Recovered successfully")
        }
    });
    let model: adam_model::SharedModel = if fail_finish {
        Arc::new(FailOnceAfterTool {
            model,
            failed: AtomicBool::new(false),
        })
    } else {
        Arc::new(model)
    };
    let tool = HarnessToolDefinition::new(
        "work",
        "Run work",
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )
    .with_execute(execute);
    let mut tools = HarnessToolMap::new();
    tools.insert("work".into(), tool);
    let mut config = ToolLoopHarnessConfig::new(
        mode,
        tools,
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    config.handle_event = Some(handle_event);
    config.abort = abort;
    ToolLoopHarness::new(config)
}

fn cold_recovery_harness(
    handle_event: adam_harness::types::HarnessEmitFn,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
) -> ToolLoopHarness {
    let model = MockModel::respond(move |_| {
        model_calls.fetch_add(1, Ordering::SeqCst);
        MockModelResponse::from("Recovered safely without replaying the old tool")
    });
    let mut tools = HarnessToolMap::new();
    tools.insert(
        "work".into(),
        HarnessToolDefinition::new("work", "Run work", JsonObject::new()).with_execute(
            HarnessToolDefinition::execute_fn(move |_, _| {
                tool_calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(ToolOutcome::Value(json!({"unexpectedReplay":true}))) }
            }),
        ),
    );
    let mut config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tools,
        Arc::new(move |_, _| {
            let model = model.clone();
            Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
        }),
    );
    config.handle_event = Some(handle_event);
    ToolLoopHarness::new(config)
}

fn fixture_session(session_id: String) -> HarnessSession {
    HarnessSession {
        session_id,
        continuation_token: "cleanup-test:resume".into(),
        compaction: CompactionConfig {
            recent_window_size: 10,
            threshold: 100_000,
            ..Default::default()
        },
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("mock/test"),
                reasoning: None,
            }),
            tools: vec![SessionToolDefinition {
                name: "work".into(),
                description: "Run work".into(),
                input_schema: Some(
                    json!({"type":"object","properties":{}})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            }],
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn exercise_native_boundary(
    workflow: adam_workflow::WorkflowCtx,
    session_id: String,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
    denied: Arc<AtomicBool>,
    behavior: Arc<CleanupBoundary>,
) -> Result<JsonValue, adam_workflow::StepError> {
    let adapter = ChannelAdapter::new("cleanup-test", None, behavior.clone());
    let mut context = ContextContainer::new();
    context.set(&SESSION_ID_KEY, session_id.clone());
    context.set(&TURN_DELIVERY_IDS_KEY, vec!["delivery-1".into()]);
    let context = share(context);
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter,
        ctx: context.clone(),
        agent_id: "test-agent".into(),
        agent_name: None,
        hook_registry: Arc::new(create_runtime_hook_registry(&[])),
        session_writable: workflow.writable(None),
        session_id: session_id.clone(),
        extensions: Arc::new(NoSessionEventSinkExtensions),
        is_first_turn: true,
    });
    let harness = fixture_harness(
        sink.handle_event.clone(),
        model_calls.clone(),
        tool_calls.clone(),
    );
    let session = fixture_session(session_id);
    let first = harness
        .run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("work")),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        first.next.is_park(),
        "failed boundary parks the conversation"
    );
    assert_eq!(first.settled_turn.as_ref().unwrap().is_error, Some(true));
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        context
            .lock()
            .get(&CHANNEL_KEY)
            .unwrap()
            .state
            .as_ref()
            .unwrap()["cleanupAttempted"],
        true
    );
    denied.store(false, Ordering::SeqCst);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    let mut recovered = harness
        .run_step(
            restored,
            Some(StepInput {
                message: Some(UserContent::text("try again")),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    for _ in 0..3 {
        if recovered.next.is_park() {
            break;
        }
        recovered = harness.run_step(recovered.session, None).await.unwrap();
    }
    assert!(recovered.next.is_park());
    assert_ne!(
        recovered.settled_turn.as_ref().unwrap().is_error,
        Some(true)
    );
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(model_calls.load(Ordering::SeqCst), 2);
    assert!(
        behavior.reply_attempts.load(Ordering::SeqCst) > 0,
        "ordinary reply failure was exercised"
    );
    Ok(JsonValue::Null)
}

async fn failed_boundary_recovers(boundary: &'static str) {
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let denied = Arc::new(AtomicBool::new(true));
    let behavior = Arc::new(CleanupBoundary {
        denied: denied.clone(),
        boundary,
        reply_attempts: AtomicUsize::new(0),
    });
    let run_id = format!("channel-boundary-{boundary}");
    let session_id = run_id.clone();
    let counters = (model_calls.clone(), tool_calls.clone(), behavior.clone());
    let (engine, outcome) = support::run_ctx(&run_id, move |workflow| {
        let counters = counters.clone();
        let denied = denied.clone();
        let session_id = session_id.clone();
        async move {
            let step_workflow = workflow.clone();
            workflow
                .step("nativeHarness", JsonValue::Null, move |_step, _payload| {
                    let (model_calls, tool_calls, behavior) = counters.clone();
                    exercise_native_boundary(
                        step_workflow.clone(),
                        session_id.clone(),
                        model_calls,
                        tool_calls,
                        denied.clone(),
                        behavior,
                    )
                })
                .await
        }
    })
    .await;
    outcome.expect("native harness workflow completes");
    let mut events = Vec::<JsonValue>::new();
    for stream in engine.store().list_streams(&run_id).await.unwrap() {
        let chunks = engine
            .store()
            .stream_chunks(&run_id, &stream, 0, 1000)
            .await
            .unwrap();
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                if !line.is_empty() {
                    events.push(serde_json::from_str(line).unwrap());
                }
            }
        }
    }
    let started = events
        .iter()
        .position(|event| event["type"] == boundary)
        .expect("boundary event persisted");
    let failed = events
        .iter()
        .position(|event| event["type"] == "turn.failed")
        .expect("turn failure persisted");
    assert!(started < failed);
    assert_eq!(
        events[started]["meta"]["deliveryIds"],
        json!(["delivery-1"])
    );
    assert!(
        events[started]["meta"]["id"].is_string(),
        "normal stamped event"
    );
    assert_eq!(events[failed]["data"]["code"], "EVENT_HANDLER_FAILED");
    assert_eq!(
        events[failed]["data"]["message"],
        "Credential cleanup could not be confirmed."
    );
    assert!(!events.iter().any(|event| event["type"] == "session.failed"));
    assert!(events.iter().any(|event| event["type"] == "turn.completed"));
}

#[tokio::test]
async fn critical_turn_start_stops_model_and_tools_then_accepts_the_next_turn() {
    failed_boundary_recovers("turn.started").await;
}

#[tokio::test]
async fn critical_step_start_stops_model_and_tools_then_accepts_the_next_turn() {
    failed_boundary_recovers("step.started").await;
}

#[derive(Debug)]
struct PrivateToolError(adam_harness::HarnessError);

impl std::fmt::Display for PrivateToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("private backend credential details")
    }
}

impl std::error::Error for PrivateToolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

fn tool_cleanup_failure() -> adam_definitions::tool::ToolError {
    adam_definitions::tool::ToolError::Other(Box::new(PrivateToolError(
        adam_harness::HarnessError::BoundaryHook {
            message: "Credential cleanup could not be confirmed.".into(),
            // A retryable backend cause must neither reissue the model nor leak its details.
            cause: Some(Box::new(adam_harness::HarnessError::Shape(
                adam_harness::ErrorShape {
                    message: "private retryable backend credential details".into(),
                    status_code: Some(503),
                    ..Default::default()
                },
            ))),
        },
    )))
}

struct AbortAfterFailedTool(adam_definitions::context::CancelToken);

impl adam_session::session::event_sink::SessionEventSinkExtensions for AbortAfterFailedTool {
    fn observe<'a>(
        &'a self,
        _ctx: &'a adam_context::SharedContext,
        event: &'a adam_protocol::StreamEvent,
        _messages: Option<&'a [adam_protocol::ModelMessage]>,
    ) -> BoxFuture<'a, adam_session::error::SessionResult<()>> {
        if let StreamEventBody::ActionResult(data) = &event.body
            && data.status == adam_protocol::ActionResultStatus::Failed
        {
            self.0.cancel();
        }
        Box::pin(async { Ok(()) })
    }
}

async fn exercise_tool_boundary(
    workflow: adam_workflow::WorkflowCtx,
    streamed: bool,
    ordinary: bool,
    fail_finish: bool,
    abort_after_cleanup: bool,
) -> Result<JsonValue, adam_workflow::StepError> {
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let denied = Arc::new(AtomicBool::new(true));
    let mut context = ContextContainer::new();
    context.set(&SESSION_ID_KEY, "tool-cleanup-test".into());
    let context = share(context);
    let abort = adam_definitions::context::CancelToken::new();
    let extensions: Arc<dyn adam_session::session::event_sink::SessionEventSinkExtensions> =
        if abort_after_cleanup {
            Arc::new(AbortAfterFailedTool(abort.clone()))
        } else {
            Arc::new(NoSessionEventSinkExtensions)
        };
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter: ChannelAdapter::bare("tool-cleanup-test"),
        ctx: context,
        agent_id: "test-agent".into(),
        agent_name: None,
        hook_registry: Arc::new(create_runtime_hook_registry(&[])),
        session_writable: workflow.writable(None),
        session_id: "tool-cleanup-test".into(),
        extensions,
        is_first_turn: true,
    });
    let count = tool_calls.clone();
    let refusal = denied.clone();
    let harness = fixture_harness_with_execute(
        sink.handle_event.clone(),
        model_calls.clone(),
        RunMode::Conversation,
        fail_finish,
        abort_after_cleanup.then_some(abort.clone()),
        HarnessToolDefinition::execute_fn(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            let refusal = refusal.clone();
            async move {
                if refusal.load(Ordering::SeqCst) {
                    if ordinary {
                        return Err(adam_definitions::tool::ToolError::message(
                            r#"{"name":"BoundaryHookError","code":"EVENT_HANDLER_FAILED","message":"Credential cleanup could not be confirmed."}"#,
                        ));
                    }
                    if streamed {
                        return Ok(ToolOutcome::Stream(Box::pin(futures::stream::iter(vec![
                            Ok(json!({"partial":true})),
                            Err(tool_cleanup_failure()),
                        ]))));
                    }
                    return Err(tool_cleanup_failure());
                }
                Ok(ToolOutcome::Value(json!({"worked":true})))
            }
        }),
    );
    let session = fixture_session("tool-cleanup-test".into());
    let first = harness
        .run_step(
            session,
            Some(StepInput {
                message: Some(UserContent::text("work")),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        model_calls.load(Ordering::SeqCst),
        1,
        "no automatic next-model call after execution"
    );
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    if ordinary {
        assert!(
            first.next.is_continue(),
            "ordinary tool error remains model-visible data"
        );
        let completed = harness.run_step(first.session, None).await.unwrap();
        assert!(completed.next.is_park());
        assert_ne!(completed.settled_turn.unwrap().is_error, Some(true));
        assert_eq!(model_calls.load(Ordering::SeqCst), 2);
        return Ok(JsonValue::Null);
    }
    assert!(
        first.next.is_park(),
        "trusted cleanup failure must settle the turn"
    );
    assert_eq!(first.settled_turn.as_ref().unwrap().is_error, Some(true));
    assert_eq!(
        first.settled_turn.unwrap().output,
        "Credential cleanup could not be confirmed."
    );
    denied.store(false, Ordering::SeqCst);
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    if abort_after_cleanup {
        assert!(abort.is_cancelled(), "parent abort race was exercised");
    }
    if fail_finish || abort_after_cleanup {
        let cold =
            cold_recovery_harness(sink.handle_event, model_calls.clone(), tool_calls.clone());
        let recovered = cold
            .run_step(
                restored,
                Some(StepInput {
                    message: Some(UserContent::text("safe retry")),
                    ..Default::default()
                }),
            )
            .await
            .expect("cold restored session accepts a safe new turn");
        assert!(recovered.next.is_park());
        assert_ne!(recovered.settled_turn.unwrap().is_error, Some(true));
        assert_eq!(model_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            tool_calls.load(Ordering::SeqCst),
            1,
            "cold recovery must not replay the old credentialed call"
        );
        return Ok(JsonValue::Null);
    }
    let retry = harness
        .run_step(
            restored,
            Some(StepInput {
                message: Some(UserContent::text("safe retry")),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(retry.next.is_continue());
    let completed = harness.run_step(retry.session, None).await.unwrap();
    assert!(completed.next.is_park());
    assert_ne!(completed.settled_turn.unwrap().is_error, Some(true));
    assert_eq!(model_calls.load(Ordering::SeqCst), 3);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 2);
    Ok(JsonValue::Null)
}

async fn tool_boundary_case(
    streamed: bool,
    ordinary: bool,
    fail_finish: bool,
    abort_after_cleanup: bool,
) {
    let run_id = format!("tool-boundary-{streamed}-{ordinary}-{fail_finish}-{abort_after_cleanup}");
    let (engine, outcome) = support::run_ctx(&run_id, move |workflow| async move {
        let step_workflow = workflow.clone();
        workflow
            .step("nativeToolBoundary", JsonValue::Null, move |_, _| {
                exercise_tool_boundary(
                    step_workflow.clone(),
                    streamed,
                    ordinary,
                    fail_finish,
                    abort_after_cleanup,
                )
            })
            .await
    })
    .await;
    outcome.expect("native tool boundary workflow completes");
    let mut events = Vec::<JsonValue>::new();
    for stream in engine.store().list_streams(&run_id).await.unwrap() {
        for chunk in engine
            .store()
            .stream_chunks(&run_id, &stream, 0, 1000)
            .await
            .unwrap()
            .chunks
        {
            for line in String::from_utf8_lossy(&chunk).lines() {
                if !line.is_empty() {
                    events.push(serde_json::from_str(line).unwrap());
                }
            }
        }
    }
    assert!(!events.iter().any(|event| event["type"] == "session.failed"));
    assert!(events.iter().any(|event| event["type"] == "turn.completed"));
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "turn.failed")
        .collect();
    if ordinary {
        assert!(
            failures.is_empty(),
            "JSON error text never controls admission"
        );
    } else {
        assert_eq!(failures.len(), 1);
        assert_eq!(
            failures[0]["data"]["message"],
            "Credential cleanup could not be confirmed."
        );
        let encoded = serde_json::to_string(&events).unwrap();
        assert!(
            !encoded.contains("private"),
            "backend wrapper/cause details must not reach durable events"
        );
        // The existing provider-error policy suppresses later content, including action
        // results. The trusted control still persists the safe turn failure above.
        if !fail_finish {
            let failed_action = events
                .iter()
                .find(|event| {
                    event["type"] == "action.result" && event["data"]["result"]["isError"] == true
                })
                .expect("failed tool result is durable");
            assert_eq!(
                failed_action["data"]["result"]["output"],
                "Credential cleanup could not be confirmed."
            );
        }
    }
}

#[tokio::test]
async fn critical_tool_cleanup_stops_the_next_model_and_accepts_a_safe_retry_turn() {
    tool_boundary_case(false, false, false, false).await;
}

#[tokio::test]
async fn critical_streamed_tool_cleanup_stops_the_next_model_and_accepts_a_safe_retry_turn() {
    tool_boundary_case(true, false, false, false).await;
}

#[tokio::test]
async fn ordinary_tool_error_json_does_not_control_model_admission() {
    tool_boundary_case(false, true, false, false).await;
}

#[tokio::test]
async fn critical_task_tool_cleanup_finishes_without_retrying_the_durable_step() {
    let (_, outcome) = support::run_ctx("task-tool-boundary", move |workflow| async move {
        let step_workflow = workflow.clone();
        workflow
            .step("nativeTaskToolBoundary", JsonValue::Null, move |_, _| {
                let workflow = step_workflow.clone();
                async move {
                    let model_calls = Arc::new(AtomicUsize::new(0));
                    let sink = create_session_event_sink(SessionEventSinkInput {
                        adapter: ChannelAdapter::bare("task-cleanup-test"),
                        ctx: share(ContextContainer::new()),
                        agent_id: "test-agent".into(),
                        agent_name: None,
                        hook_registry: Arc::new(create_runtime_hook_registry(&[])),
                        session_writable: workflow.writable(None),
                        session_id: "task-cleanup-test".into(),
                        extensions: Arc::new(NoSessionEventSinkExtensions),
                        is_first_turn: true,
                    });
                    let harness = fixture_harness_with_execute(
                        sink.handle_event,
                        model_calls.clone(),
                        RunMode::Task,
                        false,
                        None,
                        HarnessToolDefinition::execute_fn(|_, _| async {
                            Err(tool_cleanup_failure())
                        }),
                    );
                    let result = harness
                        .run_step(
                            fixture_session("task-cleanup-test".into()),
                            Some(StepInput {
                                message: Some(UserContent::text("work")),
                                ..Default::default()
                            }),
                        )
                        .await
                        .expect("cleanup failure settles instead of requesting durable retry");
                    let adam_harness::types::StepNext::Done(done) = result.next else {
                        panic!("failed task must finish");
                    };
                    assert_eq!(done.is_error, Some(true));
                    assert_eq!(model_calls.load(Ordering::SeqCst), 1);
                    Ok(JsonValue::Null)
                }
            })
            .await
    })
    .await;
    outcome.expect("native task boundary settles without workflow retry");
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native provider/cleanup overlap regression outside workflow bodies"
)]
async fn critical_tool_cleanup_overrides_a_simultaneous_retryable_provider_failure() {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tool_boundary_case(false, false, true, false),
    )
    .await
    .expect("provider/cleanup overlap must settle without automatic retry");
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native cleanup/parent-abort race outside workflow bodies"
)]
async fn observed_tool_cleanup_failure_wins_over_parent_abort_without_cold_replay() {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tool_boundary_case(false, false, false, true),
    )
    .await
    .expect("observed cleanup failure must settle despite parent abort");
}
