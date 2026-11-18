//! A channel cleanup boundary crosses the real session sink and native tool-loop harness.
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
use adam_protocol::{JsonValue, RunMode, StreamEventBody, UserContent};
use adam_runtime::hook_registry::create_runtime_hook_registry;
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};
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
    let count = tool_calls.clone();
    let tool = HarnessToolDefinition::new(
        "work",
        "Run work",
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )
    .with_execute(HarnessToolDefinition::execute_fn(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!({"worked":true}))) }
    }));
    let mut tools = HarnessToolMap::new();
    tools.insert("work".into(), tool);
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
