//! Port of eve's `tracing/local-instrumentation-runtime.scenario.test.ts`.
//!
//! eve's first case exercises the AI SDK telemetry bridge (`instrumentation/ai-sdk-hook-
//! bridge.ts`), whose `execute_tool`/`chat` spans exist specifically to wrap the AI SDK's own
//! callback hooks around a model/tool call, letting *user*-authored code nest further spans
//! inside them (`user.tool-work`, `user.model-work`). adam has no AI SDK and no such bridge: the
//! harness reports a model/tool call directly on the durable stream
//! (`step.started`/`actions.requested`/`action.result`/`step.completed`, see
//! `native_events.rs`'s "Model-call boundaries" comment), and `agent.action`/`chat <model>` are
//! themselves the spans that time the call -- there is no further wrapper for user code to nest
//! into. This port therefore exercises adam's actual four-span tree (`invoke_agent` ->
//! `agent.step` -> {`agent.action`, `chat <model>`}), reusing the same harness path as
//! `span_tree.rs`, plus:
//! - persistence to the on-disk local trace store (`LocalTraceSpanProcessor`, read back through
//!   `adam_tracing::local_trace_reader`), asserting the same span names/parentage/attributes eve
//!   checks against its OTLP segments (adam's own segment schema, not eve's OTLP/JSON -- see
//!   `local_trace_span_processor.rs`'s module doc for why);
//! - discovery through `list_local_traces`, matching eve's `listLocalTraces` assertion;
//! - the cross-trace `eve.link.type=workflow.delivery` link on `agent.step`, checked through an
//!   in-memory exporter added to the same pipeline, since adam's on-disk segment schema does not
//!   persist span links.
//!
//! The second case ports directly: two independent `LocalTraceSpanProcessor`s writing to the same
//! `app_root` under the same trace id never collide, because adam names each segment file for its
//! span id rather than batching a process's spans into one file the way eve's OTLP exporter does.
//! eve's `.eve/traces` conversation/indexed marker-file assertions have no adam equivalent: adam
//! discovers a trace's conversation purely from span attributes (see `local_trace_reader.rs`'s
//! `assemble_local_trace`), with no marker-file bookkeeping to assert against.

use std::sync::Arc;

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::{CONVERSATION_CONTEXT_KEY, SESSION_ID_KEY};
use adam_harness::types::{HarnessInstrumentation, PrepareAttemptInput, PreparePreambleInput};
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    HarnessStepInstrumentation, InstallInstrumentationRuntimeInput, StepInstrumentationInput,
    bind_session_instrumentation, install_instrumentation_runtime, reset_instrumentation_runtime,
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
    StreamEventBody, TurnCompletedData, TurnStartedData,
};
use adam_tracing::local_trace_reader::{list_local_trace_ids, list_local_traces, read_local_trace};
use adam_tracing::local_trace_span_processor::LocalTraceSpanProcessor;
use adam_tracing::local_traces::create_local_traces_processor;
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};
use opentelemetry::Context as OtelContext;
use opentelemetry::trace::{Span as _, TraceContextExt, Tracer, TracerProvider as _};
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor, SpanData, SpanProcessor,
};

/// Both tests install and reset the one process-global instrumentation runtime; without this
/// lock one test's reset can land between the other's install and bind.
static GLOBAL_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

// `LocalTraceSpanProcessor::force_flush` blocks on its pending writes with
// `tokio::task::block_in_place`, which only a multi-threaded runtime supports; a single worker
// thread keeps the OTel `Context` thread-local (`delivery_context.attach()`) intact across every
// `.await` the same way `flavor = "current_thread"` does in `span_tree.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn persists_the_agent_trace_hierarchy_in_local_trace_segments() {
    let _global = GLOBAL_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let app_root = tempfile::tempdir().expect("tempdir");

    let exporter = InMemorySpanExporter::default();
    let memory_processor = Arc::new(SimpleSpanProcessor::new(exporter.clone()));
    let spool = Arc::new(create_local_traces_processor(
        Some(app_root.path().to_path_buf()),
        &std::collections::HashMap::new(),
    ));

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
            "local",
            OtelIntegrationOptions {
                span_processors: vec![
                    spool.clone() as Arc<dyn SpanProcessor>,
                    memory_processor as Arc<dyn SpanProcessor>,
                ],
                ..Default::default()
            },
        ),
    ])
    .expect("one otel() declaration");

    let runtime = install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected,
        framework_version: "test".into(),
        providers: Vec::new(),
        runtime_context_resolvers: Vec::new(),
        service_name: "test-agent".into(),
        conversation_release: vec![spool.clone()],
    });

    // An independent-trace "workflow.delivery" span, standing in for the ambient active span a
    // workflow delivery leaves behind: `agent_otel_provider::on_step_started` reads it off
    // `OtelContext::current()` to attach the cross-trace link.
    let delivery_provider = SdkTracerProvider::builder().build();
    let delivery_span = delivery_provider
        .tracer("workflow")
        .start("workflow.delivery");
    let delivery_context = OtelContext::new().with_span(delivery_span);
    let delivery_span_context = delivery_context.span().span_context().clone();

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, "session-1".to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);

    {
        let _guard = delivery_context.clone().attach();
        scoped(ctx.clone(), async {
            let execution = bind_session_instrumentation(&ctx, "weather", "session-1", "session-1")
                .expect("the installed runtime binds");
            let step = execution.prepare_execution();
            let scope = step
                .begin_step(StepInstrumentationInput {
                    environment: "development".into(),
                    adam_version: "test".into(),
                    has_input: true,
                    session_id: "session-1".into(),
                    session_state: None,
                })
                .await;
            let publisher = scope.event_publisher();
            let harness = HarnessStepInstrumentation::new(scope.clone());

            let trace = harness
                .prepare_preamble(PreparePreambleInput {
                    sequence: 1,
                    session_started: false,
                    turn_id: "turn-1".into(),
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
                    turn_id: "turn-1".into(),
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
                    turn_id: "turn-1".into(),
                })
                .expect("an installed runtime prepares the attempt");

            publisher(
                StreamEventBody::StepStarted(StepStartedData {
                    model_id: "test/model-1".into(),
                    sequence: 1,
                    step_index: 0,
                    turn_id: "turn-1".into(),
                }),
                None,
            )
            .await
            .expect("step.started");
            publisher(
                StreamEventBody::ActionsRequested(ActionsRequestedData {
                    actions: vec![RuntimeActionRequest::ToolCall {
                        parent_call_id: None,
                        call_id: "tool-1".into(),
                        input: serde_json::json!({}).as_object().cloned().expect("object"),
                        tool_name: "weather".into(),
                    }],
                    presentation: None,
                    sequence: 2,
                    step_index: 0,
                    turn_id: "turn-1".into(),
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
                        parent_call_id: None,
                        call_id: "tool-1".into(),
                        is_error: None,
                        kind: adam_protocol::action_types::ToolResultKind,
                        output: serde_json::json!({ "temperature": 72 }),
                        tool_name: "weather".into(),
                    }),
                    sequence: 3,
                    status: ActionResultStatus::Completed,
                    step_index: 0,
                    turn_id: "turn-1".into(),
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
                    turn_id: "turn-1".into(),
                    usage: Some(StepUsage {
                        cost_usd: None,
                        input_tokens: Some(1),
                        output_tokens: Some(1),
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
                    turn_id: "turn-1".into(),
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
    }
    delivery_context.span().end();
    (runtime.force_flush)().await;

    // --- the in-memory tree, and the cross-trace link ------------------------------------------
    let spans = exporter.get_finished_spans().expect("exported spans");
    let names: Vec<&str> = spans.iter().map(|span| span.name.as_ref()).collect();
    assert_eq!(
        names.len(),
        4,
        "exactly adam's four spans for one turn with one tool call; saw {names:?}"
    );
    let invocation = find(&spans, "invoke_agent weather");
    let step_span = find(&spans, "agent.step");
    let action_span = find(&spans, "agent.action");
    let model_span = find(&spans, "chat test/model-1");
    assert_eq!(
        invocation.span_context.trace_id(),
        step_span.span_context.trace_id()
    );
    assert_eq!(step_span.parent_span_id, invocation.span_context.span_id());
    assert_eq!(model_span.parent_span_id, step_span.span_context.span_id());
    assert_eq!(action_span.parent_span_id, step_span.span_context.span_id());
    assert_eq!(
        attribute(step_span, "agent.turn.id").map(|v| v.to_string()),
        Some("turn-1".to_string())
    );

    assert_eq!(step_span.links.len(), 1, "one cross-trace delivery link");
    let link = &step_span.links[0];
    assert_eq!(
        link.span_context.trace_id(),
        delivery_span_context.trace_id()
    );
    assert_eq!(link.span_context.span_id(), delivery_span_context.span_id());
    assert!(link.attributes.iter().any(
        |kv| kv.key.as_str() == "eve.link.type" && kv.value.to_string() == "workflow.delivery"
    ));

    // --- the on-disk local trace store, and discovery -------------------------------------------
    let ids = list_local_trace_ids(app_root.path())
        .await
        .expect("trace ids");
    assert_eq!(ids.len(), 1, "exactly one trace directory; saw {ids:?}");
    let trace_id = &ids[0];
    assert!(
        trace_id.len() == 32 && trace_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "trace id is 32 lowercase hex characters: {trace_id}"
    );
    let persisted = read_local_trace(app_root.path(), trace_id)
        .await
        .expect("read trace")
        .expect("trace on disk");
    let persisted_names: Vec<&str> = persisted.spans.iter().map(|s| s.name.as_str()).collect();
    for expected in [
        "invoke_agent weather",
        "agent.step",
        "agent.action",
        "chat test/model-1",
    ] {
        assert!(
            persisted_names.contains(&expected),
            "missing {expected:?} in persisted spans {persisted_names:?}"
        );
    }
    assert_eq!(persisted.conversation_id.as_deref(), Some("session-1"));

    let listed = list_local_traces(app_root.path())
        .await
        .expect("list traces");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].trace_id, *trace_id);
    assert_eq!(listed[0].conversation_id.as_deref(), Some("session-1"));

    reset_instrumentation_runtime();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn keeps_segments_from_overlapping_worker_writers() {
    let app_root = tempfile::tempdir().expect("tempdir");
    let first_processor = LocalTraceSpanProcessor::new(app_root.path());
    let second_processor = LocalTraceSpanProcessor::new(app_root.path());
    let first_provider = SdkTracerProvider::builder()
        .with_span_processor(first_processor)
        .build();
    let second_provider = SdkTracerProvider::builder()
        .with_span_processor(second_processor)
        .build();

    let trace_id = "a".repeat(32);
    let span_id = "b".repeat(16);
    let parent =
        OtelContext::new().with_remote_span_context(opentelemetry::trace::SpanContext::new(
            opentelemetry::trace::TraceId::from_hex(&trace_id).expect("trace id"),
            opentelemetry::trace::SpanId::from_hex(&span_id).expect("span id"),
            opentelemetry::trace::TraceFlags::SAMPLED,
            false,
            opentelemetry::trace::TraceState::default(),
        ));

    let attributes = [opentelemetry::KeyValue::new(
        "gen_ai.conversation.id",
        "conversation-1",
    )];
    {
        let _guard = parent.clone().attach();
        first_provider
            .tracer("worker-1")
            .span_builder("worker.one")
            .with_attributes(attributes.clone())
            .start(&first_provider.tracer("worker-1"))
            .end();
        second_provider
            .tracer("worker-2")
            .span_builder("worker.two")
            .with_attributes(attributes)
            .start(&second_provider.tracer("worker-2"))
            .end();
    }
    first_provider.force_flush().expect("flush worker one");
    second_provider.force_flush().expect("flush worker two");

    let segments = list_local_trace_ids(app_root.path())
        .await
        .expect("trace ids");
    assert_eq!(segments, vec![trace_id.clone()]);
    let trace = read_local_trace(app_root.path(), &trace_id)
        .await
        .expect("read trace")
        .expect("trace on disk");
    assert_eq!(
        trace.spans.len(),
        2,
        "each worker's span lands in its own segment file"
    );
}
