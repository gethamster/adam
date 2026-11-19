//! 1:1 ports of eve's `tracing/install-instrumentation-runtime.test.ts`.
//!
//! eve mocks `registerOtelPipeline` and `createAgentOtelInstrumentation`; adam installs the real
//! pipeline, so the exporter-drain counts eve reads from its mock are not observable here and the
//! internal provider is the real `eve.otel` hook. "releases conversation traces after %s for %s"
//! is ported separately, as a unit test in
//! `adam-instrumentation-runtime/src/install_instrumentation_runtime.rs`
//! (`releases_conversation_traces_after_session_completed_or_failed_for_the_matching_conversation`):
//! adam hands conversation release an explicit list of local-trace processors
//! (`conversation_release`) rather than probing authored span processors for
//! `releaseConversation`, so that test exercises the private `session_release_provider` helper
//! directly with a fake processor instead of going through `install_instrumentation_runtime`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::container::{ContextContainer, scoped, share};
use adam_definitions::BoxFuture;
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationEventHandler, InstrumentationEventKind,
    InstrumentationHandlerContext, InstrumentationProviderDefinition, turn_idempotency_key,
};
use adam_instrumentation::trace_policy::TraceCaptureContext;
use adam_instrumentation_runtime::runtime::InstrumentationRuntime;
use adam_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, install_instrumentation_runtime,
    reset_instrumentation_runtime,
};
use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, collect_otel_pipeline, otel_integration,
};
use parking_lot::Mutex;
use serde_json::{Value, json};

/// Tests that install the process runtime must not interleave.
static PROCESS_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Drain = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

fn counter() -> (Arc<AtomicUsize>, Drain) {
    let count = Arc::new(AtomicUsize::new(0));
    let sink = count.clone();
    (
        count,
        Arc::new(move || {
            sink.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        }),
    )
}

fn install(
    with_otel: bool,
    providers: Vec<InstrumentationProviderDefinition>,
) -> Arc<InstrumentationRuntime> {
    reset_instrumentation_runtime();
    let exports = if with_otel {
        vec![otel_integration("test", OtelIntegrationOptions::default())]
    } else {
        Vec::new()
    };
    install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected: collect_otel_pipeline(&exports).expect("pipeline"),
        framework_version: "test".into(),
        providers,
        runtime_context_resolvers: Vec::new(),
        service_name: "weather".into(),
        conversation_release: Vec::new(),
    })
}

fn noop(kind: InstrumentationEventKind) -> (InstrumentationEventKind, InstrumentationEventHandler) {
    (kind, Arc::new(|_event, _ctx| Box::pin(async {})))
}

fn handler(
    f: impl Fn(InstrumentationHandlerContext) + Send + Sync + 'static,
) -> InstrumentationEventHandler {
    Arc::new(move |_event, ctx| {
        f(ctx);
        Box::pin(async {})
    })
}

#[tokio::test]
async fn flushes_and_shuts_down_the_registered_tracer_provider() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let (flushed, flush) = counter();
    let (shut_down, shutdown) = counter();
    let runtime = install(
        true,
        vec![InstrumentationProviderDefinition {
            name: "test".into(),
            flush: Some(flush),
            shutdown: Some(shutdown),
            ..Default::default()
        }],
    );

    (runtime.force_flush)().await;
    (runtime.shutdown)().await;
    (runtime.shutdown)().await;

    assert_eq!(flushed.load(Ordering::SeqCst), 1);
    assert!(runtime.memory_operations);
    assert!(runtime.owns_agent_spans);
    let settings = runtime.otel_settings().expect("otel settings");
    assert!(settings.record_inputs);
    assert!(settings.record_outputs);
    assert_eq!(shut_down.load(Ordering::SeqCst), 1);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn materializes_settled_invocations_without_draining_authored_providers_or_the_exporter() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let (flushed, flush) = counter();
    let runtime = install(
        true,
        vec![InstrumentationProviderDefinition {
            name: "test".into(),
            flush: Some(flush),
            ..Default::default()
        }],
    );

    let settle = runtime
        .flush_settled_invocations
        .clone()
        .expect("otel materializes settled invocations");
    settle().await;

    assert_eq!(flushed.load(Ordering::SeqCst), 0);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn enables_memory_operations_only_for_otel_or_a_provider_that_handles_them() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let without_memory = install(
        false,
        vec![InstrumentationProviderDefinition {
            name: "turns".into(),
            events: [noop(InstrumentationEventKind::TurnStarted)]
                .into_iter()
                .collect(),
            ..Default::default()
        }],
    );
    let with_memory = install(
        false,
        vec![InstrumentationProviderDefinition {
            name: "memory".into(),
            events: [noop(InstrumentationEventKind::MemoryOperationStarted)]
                .into_iter()
                .collect(),
            ..Default::default()
        }],
    );

    assert!(!without_memory.memory_operations);
    assert!(with_memory.memory_operations);
    reset_instrumentation_runtime();
}

#[tokio::test]
async fn isolates_authored_state_from_an_internal_provider_with_the_same_name() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let authored_terminal: Arc<Mutex<Vec<Option<Value>>>> = Arc::default();
    let sink = authored_terminal.clone();
    let runtime = install(
        true,
        vec![InstrumentationProviderDefinition {
            name: "eve.otel".into(),
            state_namespace: Some("authored:eve.otel".into()),
            events: [
                (
                    InstrumentationEventKind::TurnCompleted,
                    handler(move |ctx| sink.lock().push(ctx.state.get())),
                ),
                (
                    InstrumentationEventKind::TurnStarted,
                    handler(|ctx| ctx.state.set(Some(json!("authored")))),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        }],
    );
    let hooks = runtime
        .hooks
        .for_trace(
            TraceCaptureContext {
                agent_name: "weather".into(),
                audience: ChannelAudience::Unknown,
                environment: ConversationEnvironment::Production,
                ..Default::default()
            },
            Default::default(),
        )
        .expect("binds");
    let key = turn_idempotency_key("session-1", "turn-1");
    let event =
        |value: Value| -> InstrumentationEvent { serde_json::from_value(value).expect("event") };

    scoped(share(ContextContainer::new()), async {
        hooks
            .publish(event(json!({
                "idempotencyKey": key,
                "rootSessionId": "session-1",
                "sequence": 0,
                "sessionId": "session-1",
                "turnId": "turn-1",
                "type": "turn.started",
            })))
            .await;
        hooks
            .publish(event(json!({
                "idempotencyKey": key,
                "sessionId": "session-1",
                "turnId": "turn-1",
                "type": "turn.completed",
            })))
            .await;
    })
    .await;

    assert_eq!(*authored_terminal.lock(), vec![Some(json!("authored"))]);
    reset_instrumentation_runtime();
}
