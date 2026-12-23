//! The eve span tree, end to end through the installed process runtime.
//!
//! This drives the exact path a durable turn step drives -- `bind_session_instrumentation` ->
//! `prepare_execution` -> `begin_step` -> the session event sink's publisher -> the OTel provider
//! -> the registered pipeline -- with an in-memory span exporter standing in for a destination,
//! and asserts the span names and key attributes eve produces for one turn with one tool call.
//!
//! The same tree over a *real* session (MemoryStore + the mock model, over HTTP) is asserted by
//! `e2e/fixtures/hello/tests/http_session.rs::dev_writes_the_eve_span_tree_to_the_local_store`,
//! which reads it back out of the local `.adam/traces` store.

// A test asserting span content legitimately reads the clock through the OTel SDK; the workspace
// lint exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::{CONVERSATION_CONTEXT_KEY, SESSION_ID_KEY};
use adam_harness::types::{HarnessInstrumentation, PrepareAttemptInput, PreparePreambleInput};
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    BootInstrumentationInput, HarnessStepInstrumentation, InstallInstrumentationRuntimeInput,
    StepInstrumentationInput, bind_session_instrumentation, boot_instrumentation,
    install_instrumentation_runtime, reset_instrumentation_runtime,
};
use adam_protocol::action_types::{
    RuntimeActionRequest, RuntimeActionResult, ToolResultActionResult,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::{
    ActionResultData, ActionResultStatus, ActionsRequestedData, AssistantStepFinishReason,
    ChannelAudience, RunMode, SessionStartedData, StepCompletedData, StepStartedData, StepUsage,
    StreamEventBody, TurnCompletedData, TurnStartedData, create_session_waiting_event,
};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SimpleSpanProcessor, SpanData};

/// Both tests install and reset the one process-global instrumentation runtime; without this
/// lock one test's reset can land between the other's install and bind.
static GLOBAL_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const MODEL_ID: &str = "anthropic/claude-sonnet-4";
const SESSION_ID: &str = "sess_span_tree";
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

fn attribute<'a>(span: &'a SpanData, key: &str) -> Option<&'a opentelemetry::Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

fn find<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name == name)
        .unwrap_or_else(|| {
            panic!(
                "no span named {name:?}; saw {:?}",
                spans.iter().map(|s| s.name.as_ref()).collect::<Vec<_>>()
            )
        })
}

#[tokio::test(flavor = "current_thread")]
async fn one_turn_with_one_tool_call_produces_the_eve_span_tree() {
    let _global = GLOBAL_RUNTIME.lock().await;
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

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, SESSION_ID.to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);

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
        let harness = HarnessStepInstrumentation::new(scope.clone());

        // The preamble mints the session and turn trace, exactly as `runTurn` does before it
        // emits `session.started`/`turn.started`.
        let trace = harness
            .prepare_preamble(PreparePreambleInput {
                sequence: 1,
                session_started: false,
                turn_id: TURN_ID.into(),
            })
            .await
            .expect("preamble");
        assert!(trace.is_some(), "the preamble mints a trace context");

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

        let mut runtime_context = adam_protocol::JsonObject::new();
        runtime_context.insert(
            "eve.retry.reason".into(),
            serde_json::Value::String("empty-response".into()),
        );
        let attempt = harness
            .prepare_attempt(PrepareAttemptInput {
                attempt_index: 0,
                runtime_context,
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
        // A child may reuse an actual call's wire ID; unsupported telemetry must neither
        // claim its correlation nor settle the real call from that observational result.
        for wire in [
            serde_json::json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":CALL_ID,"parentCallId":"outer","input":{},"toolName":"child-only"}],"sequence":2,"stepIndex":0,"turnId":TURN_ID}}),
            serde_json::json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":CALL_ID,"parentCallId":"outer","output":"child-only","toolName":"child-only"},"status":"completed","sequence":2,"stepIndex":0,"turnId":TURN_ID}}),
        ] {
            let event: adam_protocol::StreamEvent = serde_json::from_value(wire).unwrap();
            publisher(event.body, None).await.expect("child observation");
        }
        publisher(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: vec![RuntimeActionRequest::ToolCall {
                    parent_call_id: None,
                    call_id: CALL_ID.into(),
                    input: serde_json::json!({ "text": "pong" })
                        .as_object()
                        .cloned()
                        .expect("object"),
                    tool_name: "echo".into(),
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
                task: None,
                error: None,
                presentation: None,
                result: RuntimeActionResult::ToolResult(ToolResultActionResult {
                    parent_call_id: None,
                    call_id: CALL_ID.into(),
                    is_error: None,
                    kind: adam_protocol::action_types::ToolResultKind,
                    output: serde_json::json!({ "text": "pong" }),
                    tool_name: "echo".into(),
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
        publisher(
            StreamEventBody::StepCompleted(StepCompletedData {
                finish_reason: AssistantStepFinishReason::ToolCalls,
                sequence: 4,
                step_index: 0,
                turn_id: TURN_ID.into(),
                usage: Some(StepUsage {
                    cost_usd: None,
                    input_tokens: Some(120),
                    output_tokens: Some(34),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                }),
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
        publisher(StreamEventBody::SessionCompleted, None)
            .await
            .expect("session.completed");
        scope.finish();
    })
    .await;

    let spans = exporter.get_finished_spans().expect("exported spans");
    let names: Vec<&str> = spans.iter().map(|span| span.name.as_ref()).collect();

    // --- the tree ---------------------------------------------------------------------------
    let invocation = find(&spans, "invoke_agent hello");
    let step_span = find(&spans, "agent.step");
    let model_span = find(&spans, &format!("chat {MODEL_ID}"));
    let action_span = find(&spans, "agent.action");
    assert_eq!(
        names.len(),
        4,
        "exactly the four eve spans for one turn with one tool call; saw {names:?}"
    );

    // One trace, parented invocation -> step -> {model, action}.
    assert_eq!(
        invocation.span_context.trace_id(),
        step_span.span_context.trace_id()
    );
    assert_eq!(step_span.parent_span_id, invocation.span_context.span_id());
    assert_eq!(model_span.parent_span_id, step_span.span_context.span_id());
    assert_eq!(action_span.parent_span_id, step_span.span_context.span_id());

    // --- key attributes ----------------------------------------------------------------------
    assert_eq!(
        attribute(step_span, "agent.framework.name").map(|v| v.to_string()),
        Some("eve".to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.turn.id").map(|v| v.to_string()),
        Some(TURN_ID.to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.step.index").map(|v| v.to_string()),
        Some("0".to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.run.id").map(|v| v.to_string()),
        Some(SESSION_ID.to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.trace.schema.version").map(|v| v.to_string()),
        Some("4".to_string())
    );
    // `eve.retry.reason` rides the attempt's runtime context onto the step span.
    assert_eq!(
        attribute(step_span, "ai.settings.context.eve.retry.reason").map(|v| v.to_string()),
        Some("empty-response".to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.model.id").map(|v| v.to_string()),
        Some(MODEL_ID.to_string())
    );
    assert_eq!(
        attribute(step_span, "agent.usage.input_tokens").map(|v| v.to_string()),
        Some("120".to_string())
    );

    assert_eq!(
        attribute(model_span, "gen_ai.operation.name").map(|v| v.to_string()),
        Some("chat".to_string())
    );
    assert_eq!(
        attribute(model_span, "gen_ai.request.model").map(|v| v.to_string()),
        Some(MODEL_ID.to_string())
    );
    assert_eq!(
        attribute(model_span, "gen_ai.provider.name").map(|v| v.to_string()),
        Some("anthropic".to_string())
    );
    assert_eq!(
        attribute(model_span, "gen_ai.usage.output_tokens").map(|v| v.to_string()),
        Some("34".to_string())
    );

    assert_eq!(
        attribute(action_span, "agent.action.name").map(|v| v.to_string()),
        Some("echo".to_string())
    );
    assert_eq!(
        attribute(action_span, "agent.action.outcome").map(|v| v.to_string()),
        Some("completed".to_string())
    );

    assert_eq!(
        attribute(invocation, "agent.turn.outcome").map(|v| v.to_string()),
        Some("completed".to_string())
    );
    assert_eq!(
        attribute(invocation, "agent.turn.id").map(|v| v.to_string()),
        Some(TURN_ID.to_string())
    );

    // The step span records its own lifecycle events, as eve's does.
    let step_events: Vec<&str> = step_span
        .events
        .iter()
        .map(|event| event.name.as_ref())
        .collect();
    assert_eq!(step_events, vec!["step.started", "step.completed"]);

    reset_instrumentation_runtime();
}

#[test]
fn a_production_process_with_no_declared_instrumentation_installs_nothing() {
    let _global = GLOBAL_RUNTIME.blocking_lock();
    reset_instrumentation_runtime();
    let installed = boot_instrumentation(BootInstrumentationInput {
        exports: Vec::new(),
        framework_version: "0.1.0".into(),
        service_name: "hello".into(),
        app_root: std::env::temp_dir(),
        development: false,
        env: Default::default(),
    });
    assert!(installed.is_none());
    reset_instrumentation_runtime();
}

/// Port of `instrumentation/providers-local.scenario.test.ts`'s "registers default local traces
/// and an authored destination in one pipeline": eve's `seedInstrumentationProviders` seeds a
/// `"local"` registry slot whenever the dev worker app root env var is set, and
/// `finalizeInstrumentationProviders` folds it into the same OTel pipeline as whatever else was
/// registered (there `getInstrumentationProviders().map(slot)` comes back `["backend", "local"]`).
/// adam has no such registry (see `installer.rs`'s module doc), so this drives
/// [`boot_instrumentation`] directly with one authored destination and `development: true`, and
/// checks the pipeline-merge behavior it stands in for: both the authored exporter and the local
/// `.adam/traces` store receive the same span.
#[tokio::test(flavor = "multi_thread")]
async fn combines_local_traces_with_an_authored_destination_in_development() {
    use adam_tracing::local_trace_reader::list_local_trace_ids;

    let _global = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let app_root = tempfile::tempdir().expect("temp dir");
    let exporter = InMemorySpanExporter::default();
    let processor = Arc::new(SimpleSpanProcessor::new(exporter.clone()));
    let backend = otel_integration(
        "backend",
        OtelIntegrationOptions {
            span_processors: vec![processor],
            ..Default::default()
        },
    );

    let installed = boot_instrumentation(BootInstrumentationInput {
        exports: vec![backend],
        framework_version: "0.1.0".into(),
        service_name: "weather".into(),
        app_root: app_root.path().to_path_buf(),
        development: true,
        env: Default::default(),
    })
    .expect("an authored destination in development still installs a runtime");

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, SESSION_ID.to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);

    // A minimal turn (no tool call): just enough for the harness to mint and close the
    // `invoke_agent`/`agent.step` spans this test needs to observe on both destinations.
    scoped(ctx.clone(), async {
        let execution = bind_session_instrumentation(&ctx, "weather", SESSION_ID, SESSION_ID)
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
        let harness = HarnessStepInstrumentation::new(scope.clone());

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
                runtime_context: adam_protocol::JsonObject::new(),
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
            StreamEventBody::StepCompleted(StepCompletedData {
                finish_reason: AssistantStepFinishReason::Stop,
                sequence: 2,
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
                sequence: 3,
                turn_id: TURN_ID.into(),
            }),
            None,
        )
        .await
        .expect("turn.completed");
        publisher(StreamEventBody::SessionCompleted, None)
            .await
            .expect("session.completed");
        scope.finish();
    })
    .await;
    (installed.force_flush)().await;

    assert!(
        !exporter
            .get_finished_spans()
            .expect("exporter spans")
            .is_empty(),
        "the authored destination should still receive spans"
    );
    let trace_ids = list_local_trace_ids(app_root.path())
        .await
        .expect("reads the local trace store");
    assert_eq!(
        trace_ids.len(),
        1,
        "the zero-config local store should receive the same span"
    );

    reset_instrumentation_runtime();
}

/// A turn that calls a tool ends in a later durable step than the one that emitted `turn.started`.
/// That step binds a fresh publisher, which must still settle the turn it resumed.
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_ends_in_a_later_step_still_exports_its_invocation_span() {
    for session_event in [
        StreamEventBody::SessionCompleted,
        create_session_waiting_event("http:token"),
    ] {
        a_later_step_exports_its_invocation_span(session_event).await;
    }
}

async fn a_later_step_exports_its_invocation_span(session_event: StreamEventBody) {
    let _global = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let exporter = InMemorySpanExporter::default();
    let installed = boot_instrumentation(BootInstrumentationInput {
        exports: vec![otel_integration(
            "backend",
            OtelIntegrationOptions {
                span_processors: vec![Arc::new(SimpleSpanProcessor::new(exporter.clone()))],
                ..Default::default()
            },
        )],
        framework_version: "0.1.0".into(),
        service_name: "weather".into(),
        app_root: std::env::temp_dir(),
        development: false,
        env: Default::default(),
    })
    .expect("a destination installs a runtime");

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, SESSION_ID.to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);

    scoped(ctx.clone(), async {
        let execution = bind_session_instrumentation(&ctx, "weather", SESSION_ID, SESSION_ID)
            .expect("the installed runtime binds");
        let begin = |has_input: bool, session_state| StepInstrumentationInput {
            environment: "development".into(),
            adam_version: "0.1.0".into(),
            has_input,
            session_id: SESSION_ID.into(),
            session_state,
        };

        let first = execution
            .prepare_execution()
            .begin_step(begin(true, None))
            .await;
        let trace = HarnessStepInstrumentation::new(first.clone())
            .prepare_preamble(PreparePreambleInput {
                sequence: 1,
                session_started: false,
                turn_id: TURN_ID.into(),
            })
            .await
            .expect("preamble");
        first.event_publisher()(
            StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 1,
                turn_id: TURN_ID.into(),
                trace,
            }),
            None,
        )
        .await
        .expect("turn.started");
        first.finish();

        let in_flight = serde_json::json!({
            adam_context::emission_state::HARNESS_EMISSION_STATE_KEY: {
                "sessionStarted": true, "sequence": 1, "stepIndex": 1, "turnId": TURN_ID,
            }
        });
        let last = execution
            .prepare_execution()
            .begin_step(begin(false, in_flight.as_object().cloned()))
            .await;
        let publisher = last.event_publisher();
        let attempt = HarnessStepInstrumentation::new(last.clone())
            .prepare_attempt(PrepareAttemptInput {
                attempt_index: 0,
                runtime_context: Default::default(),
                step_index: 1,
                turn_id: TURN_ID.into(),
            })
            .expect("attempt");
        for event in [
            StreamEventBody::StepStarted(StepStartedData {
                model_id: MODEL_ID.into(),
                sequence: 1,
                step_index: 1,
                turn_id: TURN_ID.into(),
            }),
            StreamEventBody::StepCompleted(StepCompletedData {
                finish_reason: AssistantStepFinishReason::Stop,
                sequence: 1,
                step_index: 1,
                turn_id: TURN_ID.into(),
                usage: None,
                provider_metadata: None,
            }),
        ] {
            publisher(event, None).await.expect("step event");
        }
        attempt.complete().await;
        for event in [
            StreamEventBody::TurnCompleted(TurnCompletedData {
                sequence: 2,
                turn_id: TURN_ID.into(),
            }),
            session_event,
        ] {
            publisher(event, None).await.expect("terminal event");
        }
        last.finish();
    })
    .await;
    (installed.force_flush)().await;

    let spans = exporter.get_finished_spans().expect("exported spans");
    let invocation = find(&spans, "invoke_agent weather");
    assert_eq!(
        attribute(invocation, "agent.turn.outcome").map(|v| v.to_string()),
        Some("completed".to_string())
    );
    assert_eq!(
        find(&spans, "agent.step").parent_span_id,
        invocation.span_context.span_id()
    );
    reset_instrumentation_runtime();
}
