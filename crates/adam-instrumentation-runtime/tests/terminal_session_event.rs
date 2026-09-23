//! Out-of-turn terminal events through the session seam.
//!
//! eve's `emitTerminalSessionEvent` binds the session's instrumentation
//! (`bindSessionInstrumentation(...).createHandleEvent({ handleEvent, turnId })`), hands the
//! terminal `session.completed`/`session.failed` to the wrapped handler inside the session's
//! context, then flushes. adam-session reaches the process runtime through
//! `SessionInstrumentationInstaller::bind_terminal_session_event`; these tests drive
//! `RuntimeSessionInstrumentationInstaller`'s implementation of it against the installed runtime
//! and an in-memory OTel pipeline, asserting the terminal span and the flush.

// A test asserting span content legitimately reads the clock through the OTel SDK; the workspace
// lint exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::{CONVERSATION_CONTEXT_KEY, SESSION_ID_KEY};
use adam_harness::types::{HandleEventFn, HarnessInstrumentation, PreparePreambleInput};
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, RuntimeSessionInstrumentationInstaller,
    StepInstrumentationInput, bind_session_instrumentation, install_instrumentation_runtime,
    reset_instrumentation_runtime,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::{
    ChannelAudience, RunMode, SessionFailedData, SessionStartedData, StreamEventBody,
    TurnStartedData,
};
use adam_session::session::instrumentation::{
    BindTerminalSessionEventInput, SessionInstrumentationInstaller,
};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};
use opentelemetry::trace::Status;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use parking_lot::Mutex;

/// Tests that install the process runtime must not interleave.
static PROCESS_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const SESSION_ID: &str = "sess_terminal";
const TURN_ID: &str = "turn_1";

/// Records every ended span and counts `force_flush` calls.
#[derive(Debug, Default)]
struct RecordingProcessor {
    ended: Mutex<Vec<SpanData>>,
    flushes: AtomicUsize,
}

impl SpanProcessor for RecordingProcessor {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, span: SpanData) {
        self.ended.lock().push(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

impl RecordingProcessor {
    fn spans_named(&self, name: &str) -> Vec<SpanData> {
        self.ended
            .lock()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }

    fn flushes(&self) -> usize {
        self.flushes.load(Ordering::SeqCst)
    }
}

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

fn install_recording_runtime() -> Arc<RecordingProcessor> {
    reset_instrumentation_runtime();
    let processor = Arc::new(RecordingProcessor::default());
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
                span_processors: vec![processor.clone()],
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
    processor
}

/// The terminal event's own handler (the adapter + durable stream write in adam-session).
fn recording_handler() -> (HandleEventFn, Arc<Mutex<Vec<StreamEventBody>>>) {
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let sink = delivered.clone();
    let handler: HandleEventFn = Arc::new(move |event, _messages| {
        sink.lock().push(event);
        Box::pin(async { Ok(()) })
    });
    (handler, delivered)
}

/// A terminal `session.failed` for a turn the workflow loop abandoned (no `turn.completed`) goes
/// through the runtime's handle-event path: the turn's `invoke_agent` span ends failed, the
/// event still reaches the terminal handler, and the runtime is flushed.
#[tokio::test(flavor = "current_thread")]
async fn a_terminal_failure_through_the_session_seam_ends_the_turn_span_and_flushes() {
    let _guard = PROCESS_RUNTIME.lock().await;
    let processor = install_recording_runtime();

    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, SESSION_ID.to_string());
    container.set(&CONVERSATION_CONTEXT_KEY, conversation());
    let ctx = share(container);

    // The turn that was running when the workflow loop threw.
    scoped(ctx.clone(), async {
        let execution = bind_session_instrumentation(&ctx, "hello", SESSION_ID, SESSION_ID)
            .expect("the installed runtime binds");
        let scope = execution
            .prepare_execution()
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
        scope.finish();
    })
    .await;
    assert!(
        processor.spans_named("invoke_agent hello").is_empty(),
        "the abandoned turn's span is still open"
    );
    let flushes_before = processor.flushes();

    let (handler, delivered) = recording_handler();
    let bound = RuntimeSessionInstrumentationInstaller
        .bind_terminal_session_event(BindTerminalSessionEventInput {
            ctx: &ctx,
            agent_name: "hello",
            root_session_id: SESSION_ID,
            session_id: SESSION_ID,
            turn_id: Some(TURN_ID),
            handle_event: handler,
        })
        .expect("the installed runtime binds to the terminal event");
    let failed = StreamEventBody::SessionFailed(SessionFailedData {
        code: "Error".into(),
        details: None,
        message: "workflow loop threw".into(),
        session_id: SESSION_ID.into(),
    });
    scoped(ctx.clone(), (bound.handle_event)(failed.clone(), None))
        .await
        .expect("the wrapped handler handles the terminal event");
    (bound.flush)().await;

    assert_eq!(
        delivered.lock().clone(),
        vec![failed],
        "the terminal handler still receives the event"
    );
    let turn_spans = processor.spans_named("invoke_agent hello");
    assert_eq!(turn_spans.len(), 1, "the terminal event ends the turn span");
    assert!(
        matches!(turn_spans[0].status, Status::Error { .. }),
        "{:?}",
        turn_spans[0].status
    );
    assert!(
        processor.flushes() > flushes_before,
        "the runtime is flushed after the terminal event"
    );

    reset_instrumentation_runtime();
}

/// With no process runtime installed the seam has nothing to bind a terminal event to.
#[tokio::test(flavor = "current_thread")]
async fn the_terminal_seam_binds_nothing_without_an_installed_runtime() {
    let _guard = PROCESS_RUNTIME.lock().await;
    reset_instrumentation_runtime();
    let ctx = share(ContextContainer::new());
    let (handler, _delivered) = recording_handler();
    let bound = RuntimeSessionInstrumentationInstaller.bind_terminal_session_event(
        BindTerminalSessionEventInput {
            ctx: &ctx,
            agent_name: "hello",
            root_session_id: SESSION_ID,
            session_id: SESSION_ID,
            turn_id: None,
            handle_event: handler,
        },
    );
    assert!(bound.is_none());
}
