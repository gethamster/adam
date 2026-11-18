//! The `createSession trace seed allocation` cases of eve's `execution/workflow-runtime.test.ts`.
//!
//! eve's `createSession` calls `initializeSessionInstrumentation` before starting the session
//! workflow; adam's [`SessionRuntime`] reaches this crate's `initialize_session_instrumentation`
//! through the installed session instrumentation installer. Each case registers a process
//! instrumentation runtime (eve's `registerInstrumentationRuntime`), creates a session against a
//! real in-memory engine whose `workflowEntry` is a stub, and inspects the started run's input and
//! attributes (eve's `startMock` call). The process runtime is global, so the cases run one at a
//! time.

#[path = "../../adam-session/tests/support/bundle.rs"]
mod bundle;

#[path = "create_session_trace_seed_eve_ports/retention_policy.rs"]
mod retention_policy;

use std::sync::{Arc, Mutex};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_context::keys::ChannelInstrumentationProjection;
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::InstrumentationTraceSeed;
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::installer::install_runtime_session_instrumentation;
use adam_instrumentation_runtime::{
    InstrumentationRuntime, NoInstrumentationContextRunner, register_instrumentation_runtime,
    reset_instrumentation_runtime,
};
use adam_protocol::stable_workflow_names::workflow_entry_workflow_id;
use adam_protocol::{RunMode, UserContent};
use adam_session::session::instrumentation::reset_session_instrumentation;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::otel_declaration::OtelHarnessSettings;
use adam_workflow::{Engine, EngineConfig, MemoryStore};
use serde_json::{Value as JsonValue, json};

/// The process instrumentation runtime and installer are global: one case at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// eve's `installAgentOtelRuntime(idGenerator, tracePolicy)`; `prepare_session_trace: false`
/// models a runtime without `prepareSessionTrace`.
fn install_runtime(policy: TraceCapturePolicy, prepare_session_trace: bool) {
    let prepare: Option<adam_instrumentation_runtime::PrepareSessionTraceFn> =
        prepare_session_trace.then(|| {
            let prepare: adam_instrumentation_runtime::PrepareSessionTraceFn = Arc::new(|_event| {
                Box::pin(async {
                    InstrumentationTraceSeed {
                        span_id: String::new(),
                        trace_flags: 0,
                        trace_id: String::new(),
                        decision: None,
                    }
                })
            });
            prepare
        });
    register_instrumentation_runtime(Arc::new(InstrumentationRuntime::new(
        None,
        Arc::new(|| Box::pin(async {})),
        create_instrumentation_hooks(
            Vec::new().into(),
            CreateInstrumentationHooksOptions::default(),
        ),
        Some(Arc::new(AgentSpanIdGenerator::new())),
        false,
        false,
        prepare,
        None,
        Some(OtelHarnessSettings {
            function_id: None,
            trace_channel_requests: false,
            trace_policy: Some(policy),
            record_inputs: false,
            record_outputs: false,
        }),
        Vec::new(),
        Arc::new(NoInstrumentationContextRunner),
        None,
        Arc::new(|| Box::pin(async {})),
    )));
}

fn reset() {
    reset_instrumentation_runtime();
    reset_session_instrumentation();
}

/// A policy that answers `sampled` and counts its calls.
fn counting_policy(sampled: bool) -> (TraceCapturePolicy, Arc<Mutex<usize>>) {
    let calls = Arc::new(Mutex::new(0usize));
    let counted = calls.clone();
    let policy: TraceCapturePolicy = Arc::new(move |_trace| {
        *counted.lock().unwrap() += 1;
        Ok(TracePolicyDecision::from(sampled))
    });
    (policy, calls)
}

fn channel_metadata(kind: &str, metadata: JsonValue) -> ChannelInstrumentationProjection {
    serde_json::from_value(json!({ "kind": kind, "metadata": metadata })).unwrap()
}

fn run_input(adapter_kind: &str, mode: RunMode) -> RunInput {
    RunInput::new(
        ChannelAdapter::bare(adapter_kind),
        None,
        RunInputMessage {
            message: Some(UserContent::text("hello")),
            ..Default::default()
        },
        mode,
    )
}

/// Creates one session and returns the started `workflowEntry` run.
async fn create_session(input: RunInput) -> adam_workflow::WorkflowRun {
    bundle::install_bundle().await;
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        adam_workflow::WorkflowRegistry::new(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("dpl_current")
        },
    );
    engine
        .registry()
        .register_fn(workflow_entry_workflow_id(), |_ctx, _input| {
            Box::pin(async { Ok(JsonValue::Null) })
        });
    let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    runtime.create_session(input).await.unwrap();
    let mut runs = engine
        .store()
        .list_runs(adam_workflow::store::ListRunsParams {
            workflow_name: Some(workflow_entry_workflow_id()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    assert_eq!(runs.len(), 1);
    runs.remove(0)
}

fn serialized(run: &adam_workflow::WorkflowRun) -> JsonValue {
    run.input["serializedContext"].clone()
}

fn otel_attribute(run: &adam_workflow::WorkflowRun) -> JsonValue {
    serde_json::to_value(&run.attributes).unwrap()["$eve.is_otel_trace_enabled"].clone()
}

fn is_hex(value: &JsonValue, len: usize) -> bool {
    value
        .as_str()
        .is_some_and(|text| text.len() == len && text.chars().all(|c| c.is_ascii_hexdigit()))
}

#[tokio::test]
async fn allocates_a_sampled_trace_seed_when_the_policy_is_sampled() {
    let _serial = SERIAL.lock().await;
    let (policy, calls) = counting_policy(true);
    install_runtime(policy, true);
    install_runtime_session_instrumentation();
    let mut input = run_input("http", RunMode::Conversation);
    input.channel_metadata = Some(channel_metadata("http", json!({})));

    let run = create_session(input).await;
    reset();

    let context = serialized(&run);
    let seed = &context["eve.sessionTraceSeed"];
    // eve's suite runs as a development environment, where an audience-aware `true` records
    // content; this binary runs as production, where content of an unknown audience is withheld.
    assert_eq!(
        seed["decision"],
        json!({ "action": "record", "recordInputs": false, "recordOutputs": false })
    );
    assert_eq!(seed["traceFlags"], 1);
    assert!(is_hex(&seed["traceId"], 32), "{seed}");
    assert_eq!(context["eve.otelTraceEnabled"], true);
    assert_eq!(otel_attribute(&run), "true");
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn passes_the_conversation_channel_to_the_policy() {
    let _serial = SERIAL.lock().await;
    let captured = Arc::new(Mutex::new(None));
    let seen = captured.clone();
    let policy: TraceCapturePolicy = Arc::new(move |trace| {
        *seen.lock().unwrap() = serde_json::to_value(&trace.channel.kind)
            .ok()
            .and_then(|kind| kind.as_str().map(str::to_string));
        Ok(TracePolicyDecision::from(true))
    });
    install_runtime(policy, true);
    install_runtime_session_instrumentation();
    let mut input = run_input("slack", RunMode::Conversation);
    input.channel_metadata = Some(channel_metadata("slack", json!({})));

    create_session(input).await;
    reset();

    assert_eq!(captured.lock().unwrap().as_deref(), Some("channel:slack"));
}

#[tokio::test]
async fn allocates_an_unsampled_trace_seed_when_the_policy_is_unsampled() {
    let _serial = SERIAL.lock().await;
    let (policy, _) = counting_policy(false);
    install_runtime(policy, true);
    install_runtime_session_instrumentation();
    let mut input = run_input("http", RunMode::Conversation);
    input.channel_metadata = Some(channel_metadata("http", json!({ "audience": "private" })));

    let run = create_session(input).await;
    reset();

    let seed = &serialized(&run)["eve.sessionTraceSeed"];
    assert_eq!(seed["decision"], json!({ "action": "drop" }));
    assert_eq!(seed["traceFlags"], 0);
}

#[tokio::test]
async fn inherits_parent_policy_while_allocating_an_independent_delegated_trace() {
    let _serial = SERIAL.lock().await;
    let (policy, calls) = counting_policy(false);
    install_runtime(policy, true);
    install_runtime_session_instrumentation();
    let parent_trace = json!({
        "decision": { "action": "record", "recordInputs": true, "recordOutputs": false },
        "spanId": "c".repeat(16),
        "traceFlags": 1,
        "traceId": "d".repeat(32),
    });
    let mut input = run_input("subagent", RunMode::Task);
    input.parent = Some(
        serde_json::from_value(json!({
            "callId": "call-1",
            "rootSessionId": "root-session",
            "sessionId": "parent-session",
            "turn": { "id": "turn-1", "sequence": 1 },
        }))
        .unwrap(),
    );
    input.parent_trace_context = Some(serde_json::from_value(parent_trace.clone()).unwrap());

    let run = create_session(input).await;
    reset();

    let context = serialized(&run);
    let seed = &context["eve.sessionTraceSeed"];
    assert_eq!(seed["decision"], parent_trace["decision"]);
    assert_eq!(seed["traceFlags"], parent_trace["traceFlags"]);
    assert_ne!(seed["traceId"], parent_trace["traceId"]);
    assert_ne!(seed["spanId"], parent_trace["spanId"]);
    assert_eq!(context["eve.parentTraceContext"], parent_trace);
    assert_eq!(context["eve.otelTraceEnabled"], true);
    assert_eq!(otel_attribute(&run), "true");
    assert_eq!(*calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn does_not_allocate_a_seed_when_no_instrumentation_runtime_is_installed() {
    let _serial = SERIAL.lock().await;
    reset();
    install_runtime_session_instrumentation();

    let run = create_session(run_input("http", RunMode::Conversation)).await;
    reset();

    let context = serialized(&run);
    assert!(context.get("eve.sessionTraceSeed").is_none(), "{context}");
    assert_eq!(context["eve.otelTraceEnabled"], false);
}

#[tokio::test]
async fn does_not_allocate_a_seed_when_the_runtime_has_no_prepare_session_trace() {
    let _serial = SERIAL.lock().await;
    let (policy, _) = counting_policy(true);
    install_runtime(policy, false);
    install_runtime_session_instrumentation();
    let mut input = run_input("http", RunMode::Conversation);
    input.channel_metadata = Some(channel_metadata("http", json!({ "audience": "public" })));

    let run = create_session(input).await;
    reset();

    let context = serialized(&run);
    assert!(context.get("eve.sessionTraceSeed").is_none(), "{context}");
    assert_eq!(context["eve.otelTraceEnabled"], false);
    assert_eq!(otel_attribute(&run), "false");
}
