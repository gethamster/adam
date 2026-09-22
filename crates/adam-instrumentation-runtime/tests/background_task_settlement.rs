//! Background-task action settlement.
//!
//! The first half is a 1:1 port of eve's `instrumentation/native-events-background-tasks.test.ts`:
//! an admitted background-task receipt keeps its `action.started` open, and the terminal task view
//! later settles it through `publish_background_task_settlements` as `action.completed` /
//! `action.failed`.
//!
//! The second half drives the same settlement end to end through the session seam
//! (`RuntimeSessionInstrumentationInstaller::publish_background_task_settlements`, what
//! `record_terminal_task_views` calls in `adam-session`) against the installed process runtime and
//! an in-memory OTel exporter, asserting the settled `agent.action` span eve's tracing produces.

// A test asserting span content legitimately reads the clock through the OTel SDK; the workspace
// lint exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::Arc;

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::{CONVERSATION_CONTEXT_KEY, SESSION_ID_KEY};
use adam_context::{SharedContext, deserialize_context, serialize_context};
use adam_harness::types::{
    HandleEventFn, HarnessInstrumentation, PrepareAttemptInput, PreparePreambleInput,
};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, InstrumentationHooks, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationAttemptScope, InstrumentationEvent, InstrumentationEventHandler,
    InstrumentationEventKind, InstrumentationProviderDefinition, action_idempotency_key,
};
use adam_instrumentation::trace_policy::{
    TraceCaptureContext, TraceCapturePolicy, TracePolicyDecision,
};
use adam_instrumentation_runtime::{
    ActiveAttempt, CreateInstrumentationHandleEventInput, InstallInstrumentationRuntimeInput,
    RuntimeSessionInstrumentationInstaller, StepInstrumentationInput, bind_session_instrumentation,
    create_instrumentation_handle_event, install_instrumentation_runtime,
    publish_background_task_settlements, reset_instrumentation_runtime,
};
use adam_protocol::action_types::{
    RuntimeActionRequest, RuntimeActionResult, ToolResultActionResult, ToolResultKind,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::{
    ActionResultData, ActionResultStatus, ActionsRequestedData, AssistantStepFinishReason,
    ChannelAudience, RunMode, SessionStartedData, StepCompletedData, StepStartedData,
    StreamEventBody, TaskView, TurnCompletedData, TurnStartedData,
};
use adam_session::session::instrumentation::{
    PublishBackgroundTaskSettlementsInput, SessionInstrumentationInstaller,
};
use adam_tasks::task_id::{DeriveTaskIdInput, derive_task_id};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SimpleSpanProcessor, SpanData};
use parking_lot::Mutex;
use serde_json::json;

/// Tests that install the process runtime must not interleave.
static PROCESS_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn scope() -> InstrumentationAttemptScope {
    InstrumentationAttemptScope {
        attempt_id: "session-1:turn-1:0:0".into(),
        attempt_index: 0,
        channel_audience: None,
        function_id: None,
        root_session_id: None,
        session_id: "session-1".into(),
        step_index: 0,
        turn_id: "turn-1".into(),
    }
}

type Recorded = Arc<Mutex<Vec<InstrumentationEvent>>>;

/// eve's `recordingHooks`: a bound trace whose one provider records every event, content
/// included (`capturesContent: true`).
fn recording_hooks(events: &Recorded) -> InstrumentationHooks {
    let captured = events.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _ctx| {
        let captured = captured.clone();
        Box::pin(async move {
            captured.lock().push(event);
        })
    });
    let events: HashMap<InstrumentationEventKind, InstrumentationEventHandler> =
        InstrumentationEventKind::ALL
            .iter()
            .map(|kind| (*kind, handler.clone()))
            .collect();
    let record_everything: TraceCapturePolicy = Arc::new(|_trace| {
        Ok(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: true,
        })
    });
    let provider = InstrumentationProviderDefinition {
        name: "recording".into(),
        trace_policy: Some(record_everything),
        events,
        ..Default::default()
    };
    create_instrumentation_hooks(
        vec![provider].into(),
        CreateInstrumentationHooksOptions::default(),
    )
    .for_trace(TraceCaptureContext {
        agent_name: "agent".into(),
        audience: ChannelAudience::Private,
        environment: ConversationEnvironment::Development,
    })
    .expect("root hooks bind to a trace")
}

fn event_types(events: &Recorded) -> Vec<String> {
    events
        .lock()
        .iter()
        .map(|event| event.kind().as_str().to_string())
        .collect()
}

/// eve's `emitBackgroundReceipt`: a workflow tool call whose result is an admitted
/// background-task receipt, remembered against its task.
async fn emit_background_receipt(ctx: &SharedContext, events: &Recorded) -> String {
    let scope = scope();
    let task_id = derive_task_id(DeriveTaskIdInput {
        call_id: "workflow-1",
        parent_session_id: &scope.session_id,
        parent_turn_id: &scope.turn_id,
    });
    let noop: HandleEventFn = Arc::new(|_event, _messages| Box::pin(async { Ok(()) }));
    let attempt = scope.clone();
    let handle_event = create_instrumentation_handle_event(CreateInstrumentationHandleEventInput {
        agent_name: None,
        channel_kind: None,
        channel_audience: None,
        ctx: ctx.clone(),
        environment: ConversationEnvironment::Development,
        get_attempt_scope: Some(Arc::new(move || {
            Some(ActiveAttempt {
                scope: attempt.clone(),
                runtime_context: Default::default(),
            })
        })),
        handle_event: Some(noop),
        hooks: Some(recording_hooks(events)),
        parent_lineage: None,
        parent_trace_context: None,
        root_session_id: None,
        schedule_id: None,
        session_id: scope.session_id.clone(),
        title: None,
        turn_id: None,
    })
    .expect("hooks wrap the handler");
    let receipt_task_id = task_id.clone();
    scoped(ctx.clone(), async move {
        handle_event(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: vec![RuntimeActionRequest::WorkflowToolCall {
                    call_id: "workflow-1".into(),
                    input: json!({ "report": "weekly" })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    tool_name: "publish".into(),
                    workflow_id: "publish-workflow".into(),
                }],
                presentation: None,
                sequence: 0,
                step_index: 0,
                turn_id: scope.turn_id.clone(),
            }),
            None,
        )
        .await
        .expect("actions.requested");
        handle_event(
            StreamEventBody::ActionResult(ActionResultData {
                error: None,
                presentation: None,
                result: RuntimeActionResult::ToolResult(ToolResultActionResult {
                    call_id: "workflow-1".into(),
                    is_error: None,
                    kind: ToolResultKind,
                    output: json!({ "status": "working", "taskId": receipt_task_id }),
                    tool_name: "publish".into(),
                }),
                sequence: 0,
                status: ActionResultStatus::Completed,
                step_index: 0,
                turn_id: scope.turn_id.clone(),
            }),
            None,
        )
        .await
        .expect("action.result");
        adam_instrumentation::state::remember_instrumentation_background_task_for_call(
            &scope.session_id,
            "workflow-1",
            &receipt_task_id,
        );
    })
    .await;
    task_id
}

fn view(value: serde_json::Value) -> TaskView {
    serde_json::from_value(value).expect("a task view")
}

/// eve: "keeps the action open until its terminal task view arrives".
#[tokio::test]
async fn keeps_the_action_open_until_its_terminal_task_view_arrives() {
    let events: Recorded = Arc::default();
    let context = share(ContextContainer::new());
    let task_id = emit_background_receipt(&context, &events).await;
    assert_eq!(event_types(&events), vec!["action.started"]);

    // The correlation survives the durable boundary with the rest of the context.
    let serialized = serialize_context(&context.lock()).expect("serializes");
    let restored = share(deserialize_context(serialized).await.expect("deserializes"));
    let hooks = recording_hooks(&events);
    let settled = view(json!({
        "lastOutput": { "data": { "reportId": "report-1" }, "type": "result" },
        "metadata": { "kind": "tool", "name": "publish" },
        "status": "completed",
        "taskId": task_id,
        "usage": {
            "cacheReadTokens": 3,
            "cacheWriteTokens": 4,
            "inputTokens": 10,
            "outputTokens": 5,
        },
    }));
    scoped(restored, async {
        publish_background_task_settlements(&hooks, Some(1_234.0), &[settled]).await;
    })
    .await;

    let events = events.lock();
    // eve's `InstrumentationActionCompletedEvent` also carries the literal `outcome: "completed"`;
    // adam's `adam_instrumentation::lifecycle::InstrumentationActionCompletedEvent` does not
    // serialize it (the variant tag already says so). Everything else matches eve's shape.
    assert_eq!(
        serde_json::to_value(&events[1]).expect("serializes"),
        json!({
            "acceptedAtMs": 1_234.0,
            "idempotencyKey": action_idempotency_key("session-1", "turn-1", "workflow-1"),
            "output": { "output": { "reportId": "report-1" }, "type": "result" },
            "scope": serde_json::to_value(scope()).expect("serializes"),
            "type": "action.completed",
            "usage": {
                "inputTokenDetails": { "cacheReadTokens": 3, "cacheWriteTokens": 4 },
                "inputTokens": 10,
                "outputTokens": 5,
            },
        })
    );
}

/// eve: "settles the action when its task is $status" (`it.each`).
#[tokio::test]
async fn settles_the_action_when_its_task_is_failed_or_cancelled() {
    let cases = [
        (
            Some(json!("publish failed")),
            "BACKGROUND_TASK_FAILED",
            "failed",
            json!({
                "lastOutput": { "data": "publish failed", "type": "error" },
                "metadata": { "kind": "tool", "name": "publish" },
                "status": "failed",
            }),
        ),
        (
            // eve: `expect.any(Error)`; adam carries the cancellation as its JSON error body.
            None,
            "BACKGROUND_TASK_CANCELLED",
            "cancelled",
            json!({
                "metadata": { "kind": "tool", "name": "publish" },
                "status": "cancelled",
            }),
        ),
    ];
    for (error, error_code, status, mut input_view) in cases {
        let events: Recorded = Arc::default();
        let context = share(ContextContainer::new());
        let task_id = emit_background_receipt(&context, &events).await;
        input_view["taskId"] = json!(task_id);
        let hooks = recording_hooks(&events);
        scoped(context, async {
            publish_background_task_settlements(&hooks, Some(1_234.0), &[view(input_view)]).await;
        })
        .await;

        let events = events.lock();
        let settled = serde_json::to_value(&events[1]).expect("serializes");
        assert_eq!(settled["acceptedAtMs"], json!(1_234.0), "{status}");
        assert_eq!(settled["errorCode"], json!(error_code), "{status}");
        assert_eq!(settled["outcome"], json!(status), "{status}");
        assert_eq!(settled["type"], json!("action.failed"), "{status}");
        match error {
            Some(error) => assert_eq!(settled["error"], error, "{status}"),
            None => assert!(settled["error"].is_object(), "{status}: {settled}"),
        }
    }
}

// --- the session seam, end to end ---------------------------------------------------------------

const MODEL_ID: &str = "anthropic/claude-sonnet-4";
const SESSION_ID: &str = "sess_background_task";
const TURN_ID: &str = "turn_1";
const CALL_ID: &str = "call_1";

fn conversation() -> ConversationContext {
    ConversationContext {
        audience: ChannelAudience::Public,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("http")),
            name: None,
        },
        environment: ConversationEnvironment::Development,
        mode: RunMode::Conversation,
        principal_type: "anonymous".into(),
    }
}

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

fn action_spans(exporter: &InMemorySpanExporter) -> Vec<SpanData> {
    exporter
        .get_finished_spans()
        .expect("exported spans")
        .into_iter()
        .filter(|span| span.name == "agent.action")
        .collect()
}

fn install_recording_runtime() -> InMemorySpanExporter {
    reset_instrumentation_runtime();
    let exporter = InMemorySpanExporter::default();
    let processor = Arc::new(SimpleSpanProcessor::new(exporter.clone()));
    let record_everything: TraceCapturePolicy = Arc::new(|_trace| {
        Ok(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: true,
        })
    });
    let collected = collect_otel_pipeline(&[
        otel(OtelOptions {
            trace_policy: Some(record_everything),
            ..Default::default()
        }),
        otel_integration(
            "test",
            OtelIntegrationOptions {
                span_processors: vec![processor],
                ..Default::default()
            },
        ),
    ])
    .expect("one otel() declaration");
    install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected,
        framework_version: "0.1.0".into(),
        providers: Vec::new(),
        runtime_context_resolvers: Vec::new(),
        service_name: "hello".into(),
        conversation_release: Vec::new(),
    });
    exporter
}

/// A background workflow tool call's `agent.action` span stays open past its receipt and is
/// closed by the parent's settlement through the session seam, as eve's
/// `recordTerminalTaskViewsStep` -> `publishBackgroundTaskSettlements` does.
#[tokio::test(flavor = "current_thread")]
async fn a_settlement_through_the_session_seam_closes_the_background_action_span() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let exporter = install_recording_runtime();

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, SESSION_ID.to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);
    let task_id = derive_task_id(DeriveTaskIdInput {
        call_id: CALL_ID,
        parent_session_id: SESSION_ID,
        parent_turn_id: TURN_ID,
    });

    // The turn that admits the background task.
    let receipt_task_id = task_id.clone();
    scoped(ctx.clone(), async {
        let execution = bind_session_instrumentation(&ctx, "hello", SESSION_ID, SESSION_ID)
            .expect("the installed runtime binds");
        let step = execution.prepare_execution();
        let scope = step
            .begin_step(StepInstrumentationInput {
                environment: "development".into(),
                adam_version: "0.1.0".into(),
                has_input: true,
                session_id: SESSION_ID.into(),
                session_state: None,
            })
            .await;
        let publisher = scope.event_publisher();
        let harness = adam_instrumentation_runtime::HarnessStepInstrumentation::new(scope.clone());
        let trace = harness
            .prepare_preamble(PreparePreambleInput {
                sequence: 1,
                session_started: false,
                turn_id: TURN_ID.into(),
            })
            .await
            .expect("preamble");
        publisher(
            StreamEventBody::SessionStarted(SessionStartedData {
                invocation: None,
                runtime: None,
                trace: trace.clone(),
            }),
            None,
        )
        .await
        .expect("session.started");
        publisher(
            StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 1,
                turn_id: TURN_ID.into(),
                trace,
            }),
            None,
        )
        .await
        .expect("turn.started");
        let attempt = harness
            .prepare_attempt(PrepareAttemptInput {
                attempt_index: 0,
                runtime_context: Default::default(),
                step_index: 0,
                turn_id: TURN_ID.into(),
            })
            .expect("an installed runtime prepares the attempt");
        publisher(
            StreamEventBody::StepStarted(StepStartedData {
                model_id: MODEL_ID.into(),
                sequence: 1,
                step_index: 0,
                turn_id: TURN_ID.into(),
            }),
            None,
        )
        .await
        .expect("step.started");
        publisher(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: vec![RuntimeActionRequest::WorkflowToolCall {
                    call_id: CALL_ID.into(),
                    input: json!({ "report": "weekly" })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    tool_name: "publish".into(),
                    workflow_id: "publish-workflow".into(),
                }],
                presentation: None,
                sequence: 2,
                step_index: 0,
                turn_id: TURN_ID.into(),
            }),
            None,
        )
        .await
        .expect("actions.requested");
        publisher(
            StreamEventBody::ActionResult(ActionResultData {
                error: None,
                presentation: None,
                result: RuntimeActionResult::ToolResult(ToolResultActionResult {
                    call_id: CALL_ID.into(),
                    is_error: None,
                    kind: ToolResultKind,
                    output: json!({ "status": "working", "taskId": receipt_task_id }),
                    tool_name: "publish".into(),
                }),
                sequence: 3,
                status: ActionResultStatus::Completed,
                step_index: 0,
                turn_id: TURN_ID.into(),
            }),
            None,
        )
        .await
        .expect("action.result");
        execution.remember_background_tasks(&[(Some(CALL_ID.into()), receipt_task_id.clone())]);
        publisher(
            StreamEventBody::StepCompleted(StepCompletedData {
                finish_reason: AssistantStepFinishReason::ToolCalls,
                sequence: 4,
                step_index: 0,
                turn_id: TURN_ID.into(),
                usage: None,
                provider_metadata: None,
            }),
            None,
        )
        .await
        .expect("step.completed");
        attempt.complete().await;
        publisher(
            StreamEventBody::TurnCompleted(TurnCompletedData {
                sequence: 5,
                turn_id: TURN_ID.into(),
            }),
            None,
        )
        .await
        .expect("turn.completed");
        scope.finish();
    })
    .await;

    // The receipt is not a settlement: the action is still open.
    assert!(
        action_spans(&exporter).is_empty(),
        "a background receipt leaves the action open"
    );

    // The parent later accepts the terminal view.
    let settled = view(json!({
        "lastOutput": { "data": { "reportId": "report-1" }, "type": "result" },
        "metadata": { "kind": "tool", "name": "publish" },
        "status": "completed",
        "taskId": task_id,
    }));
    let bound = RuntimeSessionInstrumentationInstaller
        .publish_background_task_settlements(PublishBackgroundTaskSettlementsInput {
            ctx: &ctx,
            agent_name: "hello",
            root_session_id: SESSION_ID,
            session_id: SESSION_ID,
            accepted_at_ms: None,
            views: std::slice::from_ref(&settled),
        })
        .await;
    assert!(bound, "the installed runtime binds to the parent session");

    let spans = action_spans(&exporter);
    assert_eq!(spans.len(), 1, "the settlement closes exactly one action");
    assert_eq!(
        attribute(&spans[0], "agent.action.name").as_deref(),
        Some("publish")
    );
    assert_eq!(
        attribute(&spans[0], "agent.action.outcome").as_deref(),
        Some("completed")
    );

    reset_instrumentation_runtime();
}

/// With no process runtime installed the seam has nothing to bind to.
#[tokio::test(flavor = "current_thread")]
async fn the_session_seam_binds_nothing_without_an_installed_runtime() {
    let _guard = PROCESS_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = share(ContextContainer::new());
    let bound = RuntimeSessionInstrumentationInstaller
        .publish_background_task_settlements(PublishBackgroundTaskSettlementsInput {
            ctx: &ctx,
            agent_name: "hello",
            root_session_id: SESSION_ID,
            session_id: SESSION_ID,
            accepted_at_ms: None,
            views: &[],
        })
        .await;
    assert!(!bound);
}
