//! `execution/session/turn-step.test.ts` (`describe("turnStep")`).
//!
//! eve mocks `createExecutionNodeStep` (the harness model call), `readDurableSession` and the
//! compiled-bundle cache. Here each case runs the real [`run_session_step`] against a real compiled
//! bundle inside a real workflow run; only the harness model call is scripted, through the
//! [`TurnStepDependencies::harness_step`] seam, and it runs inside the step's own context scope
//! (eve's `loadContext()` inside the mocked step is [`adam_context::current_context`] here).
//! eve's test channel adapters are registered as framework adapters so the bundle's adapter
//! registry rehydrates them from the serialized context, like eve's stub `adapterRegistry`.

#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SESSION_ID_KEY, TURN_DELIVERY_IDS_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::types::{HarnessSession, StepDone, StepInput, StepNext, StepResult};
use adam_protocol::{DeliverPayload, JsonObject, JsonValue, RunMode, SessionAuthContext};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::turn_step::{
    HarnessStepRunner, TurnStepDependencies, run_session_step,
};
use adam_session::session::turn_step_types::{
    DurableStepAction, DurableStepResult, TurnStepInput, TurnStepPayload,
};
use parking_lot::Mutex;
use serde_json::json;

adam_context::context_key!(static THREAD_KEY: String = "test.workflow.thread");

// ---------------------------------------------------------------------------------------------
// Fixtures (eve: `createTurnStepTestBundle`, `threadContextAdapter`, `createStubSession`, ...)
// ---------------------------------------------------------------------------------------------

/// eve's `threadContextAdapter`: stamps the thread key from `seed:` messages and prefixes every
/// message with the thread it saw.
struct ThreadContext;

impl AdapterBehavior for ThreadContext {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move {
            let message = payload
                .message
                .as_ref()
                .and_then(|message| serde_json::to_value(message).ok())
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_default();
            let mut guard = ctx.ctx.lock();
            if let Some(seed) = message.strip_prefix("seed:") {
                guard.set(&THREAD_KEY, seed.to_string());
            }
            let thread = match guard.get(&THREAD_KEY).cloned() {
                Some(thread) => thread,
                None => {
                    guard.set(&THREAD_KEY, "unset".to_string());
                    "unset".to_string()
                }
            };
            drop(guard);
            if let Some(rest) = message.strip_prefix("attach:") {
                return Ok(Some(serde_json::from_value(json!({
                    "message": [
                        { "text": format!("thread={thread}; user={rest}"), "type": "text" },
                        {
                            "data": "https://files.example/diagram.png",
                            "filename": "diagram.png",
                            "mediaType": "image/png",
                            "type": "file",
                        },
                    ],
                }))?));
            }
            Ok(Some(serde_json::from_value(
                json!({ "message": format!("thread={thread}; user={message}") }),
            )?))
        })
    }
}

/// eve's `ignore-correction` adapter: flips the reply recipient and returns nothing.
struct IgnoreCorrection {
    expected_auth: Mutex<Option<SessionAuthContext>>,
}

impl AdapterBehavior for IgnoreCorrection {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        _payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move {
            let seen = ctx.ctx.lock().get(&AUTH_KEY).cloned().flatten();
            assert_eq!(seen, self.expected_auth.lock().clone());
            ctx.state
                .lock()
                .insert("reply".into(), json!({ "recipient": "bob" }));
            Ok(None)
        })
    }
}

fn adapter(kind: &str, behavior: Arc<dyn AdapterBehavior>, state: Option<JsonObject>) -> ChannelAdapter {
    ChannelAdapter {
        kind: kind.into(),
        state,
        behavior,
        activity_presentation: None,
    }
}

fn thread_context_adapter() -> ChannelAdapter {
    adapter("thread-context", Arc::new(ThreadContext), None)
}

fn original_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "issuer": "test",
        "principalId": "alice",
        "principalType": "user",
        "subject": "alice",
    }))
    .expect("auth")
}

fn correction_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "test",
        "issuer": "test",
        "principalId": "bob",
        "principalType": "user",
        "subject": "bob",
    }))
    .expect("auth")
}

static IGNORE_CORRECTION: std::sync::LazyLock<Arc<IgnoreCorrection>> =
    std::sync::LazyLock::new(|| {
        Arc::new(IgnoreCorrection {
            expected_auth: Mutex::new(None),
        })
    });

/// One compiled bundle for the whole binary: the bundle cache is process-wide, so every test
/// adapter is registered before the first load (eve: `createTurnStepTestBundle`).
async fn bundle() -> CompiledBundle {
    static BUNDLE: tokio::sync::OnceCell<CompiledBundle> = tokio::sync::OnceCell::const_new();
    BUNDLE
        .get_or_init(|| async {
            adam_runtime::compiled_agent_cache::register_framework_adapter(
                thread_context_adapter(),
            );
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "ignore-correction",
                IGNORE_CORRECTION.clone(),
                None,
            ));
            adam_session::node_step::install_default_model_resolver(Arc::new(NoModels));
            test_agent_bundle().await
        })
        .await
        .clone()
}

/// The harness model call is scripted, so nothing ever resolves a model.
struct NoModels;

impl adam_model::resolve::ModelResolver for NoModels {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&adam_definitions::agent::ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        unreachable!("the scripted harness step never resolves a model")
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        unreachable!("the scripted harness step never resolves a model")
    }
}

/// A single-agent compiled bundle whose turn agent is `test-agent`.
async fn test_agent_bundle() -> CompiledBundle {
    use adam_compiler::manifest::{
        CompiledAgentCompactionDefinition, CompiledAgentDefinition,
        CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
    };
    let config = CompiledAgentDefinition {
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: None,
        dynamic_model: None,
    };
    let binding = |logical_path: &str, runtime_entry: bool| {
        adam_compiler::source_graph::CompiledModuleBinding {
            backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: logical_path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: logical_path.into(),
            owner: adam_compiler::source_graph::AgentSourceOwner::Application,
            usage: adam_compiler::source_graph::CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        }
    };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".to_string(), binding("agent.rs", false));
    bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "test".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "sandbox".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Sandbox(
            Arc::new(adam_definitions::sandbox::SandboxDefinition::Own(
                adam_definitions::sandbox::OwnSandboxDefinition {
                    backend: None,
                    description: None,
                    on_session: None,
                    bootstrap: None,
                    revalidation_key: None,
                },
            )),
        )),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        adam_compiler::module_map::CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(
        adam_runtime::runtime_session::BundledCompiledArtifacts {
            manifest: Arc::new(manifest),
            metadata: None,
            module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap { nodes }),
        },
    );
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::Bundled,
        None,
    )
    .await
    .expect("the bundled agent resolves")
}

/// eve's `createStubSession`.
fn stub_session() -> HarnessSession {
    HarnessSession {
        continuation_token: "test-token".into(),
        session_id: "sess-test".into(),
        ..Default::default()
    }
}

/// eve's `createStubSessionState` over a prepared session (`installSessionStoreMocks`).
fn durable_state(session: &HarnessSession) -> DurableSessionState {
    create_durable_session_state(session)
}

fn emission(sequence: u64, session_started: bool, step_index: u64, turn_id: &str) -> adam_context::emission_state::HarnessEmissionState {
    serde_json::from_value(json!({
        "sequence": sequence,
        "sessionStarted": session_started,
        "stepIndex": step_index,
        "turnId": turn_id,
    }))
    .expect("emission state")
}

/// eve's `createSerializedContext(mode)`.
async fn serialized_context(mode: RunMode) -> JsonObject {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle().await);
    ctx.set(&CHANNEL_KEY, thread_context_adapter());
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:thread-context".to_string());
    ctx.set(&MODE_KEY, mode);
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    adam_context::serialize_context(&ctx).expect("serializes the context")
}

fn deliver(value: JsonValue) -> TurnStepPayload {
    let mut value = value;
    value["kind"] = json!("deliver");
    TurnStepPayload::delivery(serde_json::from_value(value).expect("deliver payload"))
}

fn assistant(text: &str) -> adam_protocol::ModelMessage {
    serde_json::from_value(json!({ "content": text, "role": "assistant" })).expect("message")
}

fn history_json(state: &DurableSessionState) -> JsonValue {
    serde_json::to_value(&state.snapshot.session.history).expect("history")
}

/// Scripts one harness model call; the closure sees the live step context.
fn script<F>(f: F) -> HarnessStepRunner
where
    F: Fn(HarnessSession, Option<StepInput>) -> Result<StepResult, BoxError> + Send + Sync + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |session, input| {
        let f = f.clone();
        Box::pin(async move { f(session, input) })
    })
}

/// The live step context inside a scripted model call (eve's `loadContext()`).
fn live<R>(read: impl FnOnce(&mut ContextContainer) -> R) -> R {
    let ctx = adam_context::current_context().expect("the step runs inside a context scope");
    let mut guard = ctx.lock();
    read(&mut guard)
}

struct Step {
    input: Option<TurnStepPayload>,
    serialized_context: JsonObject,
    session_state: DurableSessionState,
    abort: Option<adam_definitions::context::CancelToken>,
    model_calls_per_step: u32,
    harness_step: HarnessStepRunner,
}

impl Step {
    fn new(
        serialized_context: JsonObject,
        session_state: DurableSessionState,
        harness_step: HarnessStepRunner,
    ) -> Self {
        Step {
            input: None,
            serialized_context,
            session_state,
            abort: None,
            model_calls_per_step: 1,
            harness_step,
        }
    }
}

/// Runs one real `turnStep` inside a workflow run (eve: `turnStep({ ... })`).
async fn turn_step(step: Step) -> SessionResult<DurableStepResult> {
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    let run_id = format!("turn-step-{}", RUNS.fetch_add(1, Ordering::SeqCst));
    let result: Arc<Mutex<Option<SessionResult<DurableStepResult>>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let slot = result.clone();
    let (_engine, outcome) = support::run_ctx(&run_id, move |ctx| {
        let step = step.clone();
        let slot = slot.clone();
        async move {
            let workflow_ctx = ctx.clone();
            ctx.step("turnStep", JsonValue::Null, move |_step, _payload| {
                let (step, slot, ctx) = (step.clone(), slot.clone(), workflow_ctx.clone());
                async move {
                    let mut deps = TurnStepDependencies::new(ctx.writable(None));
                    deps.model_calls_per_step = step.model_calls_per_step;
                    deps.harness_step = Some(step.harness_step.clone());
                    let input = TurnStepInput {
                        abort: step.abort.clone(),
                        steering: None,
                        input: step.input.clone(),
                        serialized_context: step.serialized_context.clone(),
                        session_state: step.session_state.clone(),
                    };
                    let result = run_session_step(&input, &deps, &ctx).await;
                    *slot.lock() = Some(result);
                    Ok(JsonValue::Null)
                }
            })
            .await?;
            Ok(JsonValue::Null)
        }
    })
    .await;
    outcome.expect("the harness run completes");
    result.lock().take().expect("the step ran")
}

fn done_output(result: &DurableStepResult) -> Option<JsonValue> {
    match &result.action {
        DurableStepAction::Done { output, .. } => output.clone(),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// describe("turnStep")
// ---------------------------------------------------------------------------------------------

/// eve: "resumes an interrupted turn when the channel ignores the correction".
#[tokio::test]
async fn resumes_an_interrupted_turn_when_the_channel_ignores_the_correction() {
    *IGNORE_CORRECTION.expected_auth.lock() = Some(correction_auth());
    let bundle = bundle().await;
    let emission_state = emission(0, true, 1, "turn_0");
    let session = set_harness_emission_state(
        &HarnessSession {
            history: vec![serde_json::from_value(json!({ "role": "user", "kind": "user", "content": "Original request" })).unwrap()],
            ..stub_session()
        },
        &emission_state,
    );
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, Some(original_auth()));
    ctx.set(&TURN_DELIVERY_IDS_KEY, vec!["original-delivery".to_string()]);
    ctx.set(&BUNDLE_KEY, bundle);
    let mut reply = JsonObject::new();
    reply.insert("reply".into(), json!({ "recipient": "alice" }));
    ctx.set(
        &CHANNEL_KEY,
        adapter("ignore-correction", IGNORE_CORRECTION.clone(), Some(reply.clone())),
    );
    ctx.set(&CONTINUATION_TOKEN_KEY, "ignore-correction".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "sess-test".to_string());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen_history = Arc::new(Mutex::new(None));
    let (counter, history) = (calls.clone(), seen_history.clone());
    let expected_reply = reply.clone();
    let mut step = Step::new(
        adam_context::serialize_context(&ctx).unwrap(),
        durable_state(&session),
        script(move |current, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            live(|ctx| {
                assert_eq!(ctx.get(&AUTH_KEY).cloned().flatten(), Some(original_auth()));
                assert_eq!(
                    ctx.get(&TURN_DELIVERY_IDS_KEY).cloned(),
                    Some(vec!["original-delivery".to_string()])
                );
                assert_eq!(
                    ctx.get(&CHANNEL_KEY).and_then(|adapter| adapter.state.clone()),
                    Some(expected_reply.clone())
                );
            });
            *history.lock() = Some(current.history.clone());
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("Original answer")),
                current,
            ))
        }),
    );
    step.input = Some(deliver(json!({
        "auth": correction_auth(),
        "payloads": [{ "message": "Ignored correction" }],
        "deliveryMetadata": [{
            "channelKind": "ignore-correction",
            "channelName": "ignore-correction",
            "deliveryId": "ignored-delivery",
            "payloadIndex": 0,
        }],
    })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(done_output(&result), Some(json!("Original answer")));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(seen_history.lock().clone(), Some(session.history.clone()));
    assert_eq!(result.fields.session_state.emission_state.turn_id, "turn_0");
    assert_eq!(
        result.fields.serialized_context.get("eve.auth"),
        Some(&serde_json::to_value(original_auth()).unwrap())
    );
    assert_eq!(
        result.fields.serialized_context.get("eve.turnDeliveryIds"),
        Some(&json!(["original-delivery"]))
    );
}

/// eve: "runs the configured number of model calls inside one Workflow step".
#[tokio::test]
async fn runs_the_configured_number_of_model_calls_inside_one_workflow_step() {
    let inputs: Arc<Mutex<Vec<Option<StepInput>>>> = Arc::default();
    let count = Arc::new(AtomicUsize::new(0));
    let (seen, counter) = (inputs.clone(), count.clone());
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, input| {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            seen.lock().push(input);
            let mut next = session.clone();
            next.history.push(assistant(&format!("model call {n}")));
            Ok(StepResult::new(
                if n == 3 {
                    StepNext::Done(StepDone::output("three calls complete"))
                } else {
                    StepNext::Continue
                },
                next,
            ))
        }),
    );
    step.model_calls_per_step = 3;
    step.input = Some(deliver(json!({ "payloads": [{ "message": "run the chain" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(done_output(&result), Some(json!("three calls complete")));
    assert_eq!(count.load(Ordering::SeqCst), 3);
    let inputs: Vec<JsonValue> = inputs
        .lock()
        .iter()
        .map(|input| serde_json::to_value(input).unwrap())
        .collect();
    assert_eq!(
        inputs,
        vec![
            json!({ "message": "thread=unset; user=run the chain" }),
            JsonValue::Null,
            JsonValue::Null,
        ]
    );
    assert_eq!(
        history_json(&result.fields.session_state),
        json!([
            { "content": "model call 1", "role": "assistant" },
            { "content": "model call 2", "role": "assistant" },
            { "content": "model call 3", "role": "assistant" },
        ])
    );
}

/// eve: "checkpoints completed batched model calls when explicit cancellation aborts the active
/// call".
#[tokio::test]
async fn checkpoints_completed_batched_model_calls_when_explicit_cancellation_aborts_the_active_call()
 {
    let abort = adam_definitions::context::CancelToken::new();
    let count = Arc::new(AtomicUsize::new(0));
    let (counter, token) = (count.clone(), abort.clone());
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            let mut next = session.clone();
            if n == 51 {
                live(|ctx| {
                    ctx.set(&THREAD_KEY, "discarded call 51".to_string());
                });
                token.cancel();
                next.history.push(assistant("discarded model call 51"));
                return Ok(StepResult::new(StepNext::Continue, next));
            }
            live(|ctx| {
                    ctx.set(&THREAD_KEY, format!("completed call {n}"));
                });
            next.history.push(assistant(&format!("model call {n}")));
            Ok(StepResult::new(StepNext::Continue, next))
        }),
    );
    step.model_calls_per_step = 100;
    step.abort = Some(abort);
    step.input = Some(deliver(json!({ "payloads": [{ "message": "run a long chain" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Cancelled);
    assert_eq!(count.load(Ordering::SeqCst), 51);
    assert_eq!(
        result.fields.serialized_context.get("test.workflow.thread"),
        Some(&json!("completed call 50"))
    );
    let history = result.fields.session_state.snapshot.session.history.clone();
    assert_eq!(history.len(), 50);
    assert_eq!(history.last(), Some(&assistant("model call 50")));
}

/// eve: "keeps one model call per Workflow step by default".
#[tokio::test]
async fn keeps_one_model_call_per_workflow_step_by_default() {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(StepResult::new(StepNext::Continue, session))
        }),
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "one call" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Continue);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// eve: "checkpoints before continuing past a pending input request".
#[tokio::test]
async fn checkpoints_before_continuing_past_a_pending_input_request() {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            let request = serde_json::from_value(json!({
                "action": { "callId": "call-confirm", "input": {}, "kind": "tool-call", "toolName": "confirm" },
                "kind": "question",
                "prompt": "Continue?",
                "requestId": "request-confirm",
            }))?;
            let next = adam_harness::pending_input_batches::append_pending_input_batch(
                &session,
                None,
                None,
                vec![request],
                None,
                Vec::new(),
            );
            Ok(StepResult::new(StepNext::Continue, next))
        }),
    );
    step.model_calls_per_step = 3;
    step.input = Some(deliver(json!({ "payloads": [{ "message": "ask first" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Continue);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// eve: "checkpoints before persisting a background-task state transition".
#[tokio::test]
async fn checkpoints_before_persisting_a_background_task_state_transition() {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            let mut result = StepResult::new(StepNext::Continue, session.clone());
            result.background_tasks = Some(Vec::new());
            result.background_task_session = Some(session);
            Ok(result)
        }),
    );
    step.model_calls_per_step = 3;
    step.input = Some(deliver(json!({ "payloads": [{ "message": "delegate" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Continue);
    assert_eq!(result.fields.background_tasks, Some(Vec::new()));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
