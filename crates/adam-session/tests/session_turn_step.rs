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

#[path = "session_turn_step/connection_recovery.rs"]
mod connection_recovery;
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "session_turn_step/interrupted_retry.rs"]
mod interrupted_retry;
#[path = "session_turn_step/output_schema.rs"]
mod output_schema;
#[path = "session_turn_step/signin_requester.rs"]
mod signin_requester;
#[path = "session_turn_step/signin_resume.rs"]
mod signin_resume;
mod support;
#[path = "session_turn_step/task_prompt_receipts.rs"]
mod task_prompt_receipts;
#[path = "session_turn_step/typed_channel_delivery.rs"]
mod typed_channel_delivery;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SESSION_ID_KEY, TURN_DELIVERY_IDS_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::types::{HarnessSession, StepDone, StepInput, StepNext, StepResult};
use adam_protocol::{
    DeliverPayload, InputRequest, InputRequestedData, JsonObject, JsonValue, RunMode,
    SessionAuthContext, StreamEventBody,
};
use adam_runtime::hook_registry::{RuntimeHookRegistry, create_runtime_hook_registry};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
use adam_runtime::types::ResolvedHookDefinition;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::turn_step::{
    HarnessStepCall, HarnessStepRunner, TurnStepDependencies, run_session_step,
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
                json!({ "message": format!("thread={thread}; user={message}"), "outputSchema": payload.output_schema }),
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

/// A channel may observe the responder while execution keeps its original owner.
struct ResponderAnswer;

impl AdapterBehavior for ResponderAnswer {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move {
            assert_eq!(
                ctx.ctx.lock().get(&AUTH_KEY).cloned().flatten(),
                Some(correction_auth())
            );
            ctx.state
                .lock()
                .insert("reply".into(), json!({ "recipient": "bob" }));
            Ok(Some(StepInput {
                input_responses: payload.input_responses.clone(),
                message: Some(adam_protocol::UserContent::text(
                    "adapter text must not steer",
                )),
                ..Default::default()
            }))
        })
    }
}

/// eve's `input-hook-parity` adapter: its `input.requested` handler records that the channel ran,
/// for "dispatches the parent input hook once after %s channel delivery".
struct InputHookParity {
    order: Mutex<Vec<&'static str>>,
}

impl AdapterBehavior for InputHookParity {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["input.requested"]
    }
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        self.order.lock().push("channel");
        Box::pin(async { Ok(()) })
    }
}

/// eve's `scheduled-output-capture` adapter: records every `message.appended` delta and
/// `message.completed` message it sees, for "keeps one task stream open while hiding a scheduled
/// fallback from delivery hooks".
struct ScheduledOutputCapture {
    appended: Mutex<Vec<String>>,
    delivered: Mutex<Vec<Option<String>>>,
}

impl AdapterBehavior for ScheduledOutputCapture {
    fn event_types(&self) -> Vec<&'static str> {
        vec!["message.appended", "message.completed"]
    }
    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        match event {
            StreamEventBody::MessageAppended(data) => {
                self.appended.lock().push(data.message_delta.clone());
            }
            StreamEventBody::MessageCompleted(data) => {
                self.delivered.lock().push(data.message.clone());
            }
            _ => {}
        }
        Box::pin(async { Ok(()) })
    }
}

/// eve's `deliver-failure` adapter: its deliver hook throws.
struct DeliverFailure;

impl AdapterBehavior for DeliverFailure {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        _payload: &'a DeliverPayload,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async { Err("deliver failed".into()) })
    }
}

fn adapter(
    kind: &str,
    behavior: Arc<dyn AdapterBehavior>,
    state: Option<JsonObject>,
) -> ChannelAdapter {
    ChannelAdapter {
        kind: kind.into(),
        state,
        behavior,
        upload_policy: None,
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

static INPUT_HOOK_PARITY: std::sync::LazyLock<Arc<InputHookParity>> =
    std::sync::LazyLock::new(|| {
        Arc::new(InputHookParity {
            order: Mutex::new(Vec::new()),
        })
    });

static INPUT_HOOK_CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

static SCHEDULED_OUTPUT_CAPTURE: std::sync::LazyLock<Arc<ScheduledOutputCapture>> =
    std::sync::LazyLock::new(|| {
        Arc::new(ScheduledOutputCapture {
            appended: Mutex::new(Vec::new()),
            delivered: Mutex::new(Vec::new()),
        })
    });

static SCHEDULED_HOOK_EVENTS: std::sync::LazyLock<Mutex<Vec<String>>> =
    std::sync::LazyLock::new(|| Mutex::new(Vec::new()));

/// One compiled bundle for the whole binary: the bundle cache is process-wide, so every test
/// adapter is registered before the first load (eve: `createTurnStepTestBundle`).
async fn bundle() -> CompiledBundle {
    static BUNDLE: tokio::sync::OnceCell<CompiledBundle> = tokio::sync::OnceCell::const_new();
    BUNDLE
        .get_or_init(|| async {
            typed_channel_delivery::register_adapters();
            adam_runtime::compiled_agent_cache::register_framework_adapter(
                thread_context_adapter(),
            );
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "responder-answer",
                Arc::new(ResponderAnswer),
                None,
            ));
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "ignore-correction",
                IGNORE_CORRECTION.clone(),
                None,
            ));
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "input-hook-parity",
                INPUT_HOOK_PARITY.clone(),
                None,
            ));
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "deliver-failure",
                Arc::new(DeliverFailure),
                None,
            ));
            adam_runtime::compiled_agent_cache::register_framework_adapter(adapter(
                "scheduled-output-capture",
                SCHEDULED_OUTPUT_CAPTURE.clone(),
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
        has_approval: false,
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
        adam_compiler::namespace::ModuleNamespace::default_export(
            adam_definitions::Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            )),
        ),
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

fn emission(
    sequence: u64,
    session_started: bool,
    step_index: u64,
    turn_id: &str,
) -> adam_context::emission_state::HarnessEmissionState {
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

/// Like [`serialized_context`], with a caller-supplied channel adapter in place of
/// `thread_context_adapter()` (eve's `buildSerializedContextForAdapter(adapter, ...)`).
async fn serialized_context_with_channel(channel: ChannelAdapter) -> JsonObject {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle().await);
    ctx.set(&CHANNEL_KEY, channel);
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:proxy-test".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "parent-session".to_string());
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
    F: Fn(HarnessSession, Option<StepInput>) -> Result<StepResult, BoxError>
        + Send
        + Sync
        + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |call: HarnessStepCall| {
        let f = f.clone();
        Box::pin(async move { f(call.session, call.input) })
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
    /// eve's per-test `vi.mocked(getCompiledRuntimeAgentBundle).mockResolvedValue(bundle)`
    /// (`TurnStepDependencies::bundle_override`, the `test-seams` feature).
    bundle_override: Option<CompiledBundle>,
    history_identity_stage: Option<adam_session::history_view::HistoryIdentityStage>,
    extensions: Option<Arc<dyn adam_session::session::event_sink::SessionEventSinkExtensions>>,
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
            abort: Some(adam_definitions::context::CancelToken::new()),
            model_calls_per_step: 1,
            harness_step,
            bundle_override: None,
            history_identity_stage: None,
            extensions: None,
        }
    }
}

/// Runs one real `turnStep` inside a workflow run (eve: `turnStep({ ... })`).
async fn turn_step(step: Step) -> SessionResult<DurableStepResult> {
    turn_step_with_events(step).await.0
}

/// Like [`turn_step`], also returning every event the step wrote to its session stream (eve:
/// `workflowWritesByNamespace`).
async fn turn_step_with_events(step: Step) -> (SessionResult<DurableStepResult>, Vec<JsonValue>) {
    // Each invocation has an independent store. The real native owner is the session whose
    // checkpoint is being exercised; an invented run ID fails provider identity admission.
    let run_id = step.session_state.session_id.clone();
    assert!(!run_id.is_empty());
    let result: Arc<Mutex<Option<SessionResult<DurableStepResult>>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let slot = result.clone();
    let (engine, outcome) = support::run_ctx(&run_id, move |ctx| {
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
                    deps.bundle_override = step.bundle_override.clone();
                    deps.history_identity_stage = step.history_identity_stage.clone();
                    if let Some(extensions) = &step.extensions {
                        deps.extensions = extensions.clone();
                    }
                    let input = TurnStepInput {
                        abort: step.abort.clone(),
                        steering: None,
                        input: step.input.clone(),
                        serialized_context: step.serialized_context.clone(),
                        session_state: step.session_state.clone(),
                    };
                    let result = Box::pin(run_session_step(&input, &deps, &ctx)).await;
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
    let mut events = Vec::new();
    let store = engine.store();
    for stream in store.list_streams(&run_id).await.expect("streams") {
        let chunks = store
            .stream_chunks(&run_id, &stream, 0, 10_000)
            .await
            .expect("chunks");
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                if !line.trim().is_empty() {
                    events.push(serde_json::from_str(line).expect("an NDJSON event"));
                }
            }
        }
    }
    (result.lock().take().expect("the step ran"), events)
}

/// Scripts one harness model call with full access to the call (event sink, history view).
fn script_call<F, Fut>(f: F) -> HarnessStepRunner
where
    F: Fn(HarnessStepCall) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<StepResult, BoxError>> + Send + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |call: HarnessStepCall| {
        let f = f.clone();
        Box::pin(async move { f(call).await })
    })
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
            history: vec![
                serde_json::from_value(
                    json!({ "role": "user", "kind": "user", "content": "Original request" }),
                )
                .unwrap(),
            ]
            .into(),
            ..stub_session()
        },
        &emission_state,
    );
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, Some(original_auth()));
    ctx.set(
        &TURN_DELIVERY_IDS_KEY,
        vec!["original-delivery".to_string()],
    );
    ctx.set(&BUNDLE_KEY, bundle);
    let mut reply = JsonObject::new();
    reply.insert("reply".into(), json!({ "recipient": "alice" }));
    ctx.set(
        &CHANNEL_KEY,
        adapter(
            "ignore-correction",
            IGNORE_CORRECTION.clone(),
            Some(reply.clone()),
        ),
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
                    ctx.get(&CHANNEL_KEY)
                        .and_then(|adapter| adapter.state.clone()),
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
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "run the chain" }] }),
    ));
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
            json!({ "message": "thread=unset; user=run the chain", "messageAuth": null }),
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
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "run a long chain" }] }),
    ));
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

/// A cancelled first call restores history from before delivery, but retains the delivered
/// caller, including an explicitly anonymous caller. The resumed step reads a fresh context.
#[tokio::test]
async fn cancellation_before_first_checkpoint_retains_the_delivered_caller_after_cold_resume() {
    for auth in [Some(correction_auth()), None] {
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert("eve.auth".into(), json!(original_auth()));
        context.insert("eve.initiatorAuth".into(), json!(original_auth()));
        let abort = adam_definitions::context::CancelToken::new();
        let token = abort.clone();
        let expected = auth.clone();
        let mut step = Step::new(
            context,
            durable_state(&stub_session()),
            script(move |session, _| {
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned()),
                    Some(expected.clone())
                );
                token.cancel();
                Ok(StepResult::new(StepNext::Continue, session))
            }),
        );
        step.abort = Some(abort);
        step.input = Some(deliver(json!({
            "auth": auth, "payloads": [{"message": "cancel this call"}]
        })));
        let result = turn_step(step).await.expect("cancelled turn");
        assert_eq!(result.action, DurableStepAction::Cancelled);
        assert_eq!(
            result.fields.serialized_context.get("eve.auth"),
            Some(&json!(auth))
        );
        assert_eq!(
            result.fields.serialized_context.get("eve.initiatorAuth"),
            Some(&json!(original_auth()))
        );
        assert_eq!(
            result.fields.session_state.snapshot.session.history.len(),
            1
        );
        let roundtrip: DurableStepResult =
            serde_json::from_value(serde_json::to_value(result).unwrap()).unwrap();
        let expected = auth.clone();
        let resumed = turn_step(Step::new(
            roundtrip.fields.serialized_context,
            roundtrip.fields.session_state,
            script(move |session, _| {
                let current = adam_context::current_context().expect("resumed step context");
                let projection = adam_context::session_provider::derive_session(
                    &current,
                    session.state.as_ref(),
                )
                .unwrap();
                assert_eq!(projection.auth.current, expected);
                assert_eq!(projection.auth.initiator, Some(original_auth()));
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("resumed")),
                    session,
                ))
            }),
        ))
        .await
        .expect("safe resumed turn");
        assert_eq!(done_output(&resumed), Some(json!("resumed")));
    }
}

#[tokio::test]
async fn cancellation_keeps_refreshed_caller_claims_from_the_interrupted_call() {
    let current = SessionAuthContext {
        attributes: serde_json::from_value(json!({"refreshed": "yes"})).unwrap(),
        ..original_auth()
    };
    let expected = current.clone();
    let abort = adam_definitions::context::CancelToken::new();
    let token = abort.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            let call = counter.fetch_add(1, Ordering::SeqCst);
            let mut next = session;
            if call == 0 {
                next.history.push(assistant("completed call"));
            } else {
                live(|ctx| {
                    ctx.set(&AUTH_KEY, Some(expected.clone()));
                });
                token.cancel();
                next.history.push(assistant("uncommitted call"));
            }
            Ok(StepResult::new(StepNext::Continue, next))
        }),
    );
    step.abort = Some(abort);
    step.model_calls_per_step = 3;
    step.input = Some(deliver(json!({
        "auth": original_auth(), "payloads": [{"message": "run the chain"}]
    })));
    let result = turn_step(step).await.expect("checkpointed cancellation");
    assert_eq!(result.action, DurableStepAction::Cancelled);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        history_json(&result.fields.session_state),
        json!([
            {"content": "completed call", "role": "assistant"}
        ])
    );
    let context = adam_context::deserialize_context(result.fields.serialized_context)
        .await
        .expect("rehydrated caller context");
    assert_eq!(context.get(&AUTH_KEY), Some(&Some(current)));
    assert_eq!(
        context.get(&adam_context::keys::INITIATOR_AUTH_KEY),
        Some(&Some(original_auth()))
    );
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

/// Sets one entry on a session's state map.
fn with_state(session: HarnessSession, key: &str, value: JsonValue) -> HarnessSession {
    let mut state = session.state.clone().unwrap_or_default();
    state.insert(key.to_string(), value);
    session.with_state(Some(state))
}

fn pending_question(call_id: &str, request_id: &str, kind: &str) -> adam_protocol::InputRequest {
    serde_json::from_value(json!({
        "action": { "callId": call_id, "input": {}, "kind": "tool-call", "toolName": "confirm" },
        "kind": kind,
        "prompt": if kind == "question" { "Continue?" } else { "Approve?" },
        "requestId": request_id,
    }))
    .expect("input request")
}

fn with_pending_batch(
    session: &HarnessSession,
    request: adam_protocol::InputRequest,
) -> HarnessSession {
    adam_harness::pending_input_batches::append_pending_input_batch(
        session,
        None,
        None,
        vec![request],
        None,
        Vec::new(),
    )
}

fn settled(output: &str) -> adam_harness::types::SettledTurn {
    serde_json::from_value(json!({ "output": output })).expect("settled turn")
}

fn park_settled(result: &DurableStepResult) -> Option<JsonValue> {
    match &result.action {
        DurableStepAction::Park { settled, .. } => settled
            .as_ref()
            .map(|settled| serde_json::to_value(settled).unwrap()),
        other => panic!("expected park, got {other:?}"),
    }
}

fn cancelled() -> BoxError {
    Box::new(adam_session::error::SessionError::TurnCancelled)
}

/// eve: "retains coalesced delivery ownership when a message steers the active turn".
#[tokio::test]
async fn retains_coalesced_delivery_ownership_when_a_message_steers_the_active_turn() {
    let session = with_state(
        stub_session(),
        "eve.harness.emission",
        json!({ "sequence": 1, "sessionStarted": true, "stepIndex": 0, "turnId": "turn_1" }),
    );
    let waiting = || {
        script_call(|call: HarnessStepCall| async move {
            (call.handle_event)(
                adam_protocol::message::create_session_waiting_event("continuation_test"),
                None,
            )
            .await?;
            Ok(StepResult::new(StepNext::Park, call.session))
        })
    };
    let delivery = |ids: &[&str]| {
        deliver(json!({
            "payloads": ids.iter().map(|id| json!({ "message": id })).collect::<Vec<_>>(),
            "deliveryMetadata": ids.iter().enumerate().map(|(index, id)| json!({
                "channelKind": "eve",
                "channelName": "eve",
                "deliveryId": id,
                "payloadIndex": index,
            })).collect::<Vec<_>>(),
        }))
    };
    let mut first = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&session),
        waiting(),
    );
    first.input = Some(delivery(&["delivery-a", "delivery-b"]));
    let (first, first_events) = turn_step_with_events(first).await;
    let first = first.expect("first step");
    assert_eq!(
        first.fields.serialized_context.get("eve.turnDeliveryIds"),
        Some(&json!(["delivery-a", "delivery-b"]))
    );
    let resumed = Step::new(
        first.fields.serialized_context.clone(),
        first.fields.session_state.clone(),
        waiting(),
    );
    let (resumed, resumed_events) = turn_step_with_events(resumed).await;
    let resumed = resumed.expect("resumed step");
    assert_eq!(
        resumed.fields.serialized_context.get("eve.turnDeliveryIds"),
        Some(&json!(["delivery-a", "delivery-b"]))
    );
    let mut next = Step::new(
        resumed.fields.serialized_context.clone(),
        resumed.fields.session_state.clone(),
        waiting(),
    );
    next.input = Some(delivery(&["delivery-c"]));
    let (next, next_events) = turn_step_with_events(next).await;
    let next = next.expect("next step");
    assert_eq!(
        next.fields.serialized_context.get("eve.turnDeliveryIds"),
        Some(&json!(["delivery-a", "delivery-b", "delivery-c"]))
    );
    for (events, ids) in [
        (first_events, json!(["delivery-a", "delivery-b"])),
        (resumed_events, json!(["delivery-a", "delivery-b"])),
        (
            next_events,
            json!(["delivery-a", "delivery-b", "delivery-c"]),
        ),
    ] {
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["type"], "session.waiting");
        assert_eq!(events[0]["meta"]["deliveryIds"], ids);
    }
}

#[tokio::test]
async fn observed_cleanup_boundary_is_not_rolled_back_as_a_cancelled_batch() {
    let abort = adam_definitions::context::CancelToken::new();
    let signal = abort.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |_, _| {
            signal.cancel();
            Err(Box::new(adam_harness::HarnessError::boundary_hook(
                adam_harness::HarnessError::message("Credential cleanup could not be confirmed."),
            )) as BoxError)
        }),
    );
    step.abort = Some(abort);
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let error = turn_step(step)
        .await
        .expect_err("observed cleanup must not return a cancelled batch to replay later");
    assert!(error.is_boundary_hook());
    assert!(!error.is_turn_cancellation());
    assert_eq!(
        error.to_string(),
        "Credential cleanup could not be confirmed."
    );
}

/// eve: "releases the parent stream writer when the deliver hook throws". adam's writable is not
/// a locked web stream, so what is observable is that the deliver failure propagates and nothing
/// was written to the session stream.
#[tokio::test]
async fn releases_the_parent_stream_writer_when_the_deliver_hook_throws() {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle().await);
    ctx.set(
        &CHANNEL_KEY,
        adapter("deliver-failure", Arc::new(DeliverFailure), None),
    );
    ctx.set(&CONTINUATION_TOKEN_KEY, "deliver-failure".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    let mut step = Step::new(
        adam_context::serialize_context(&ctx).unwrap(),
        durable_state(&stub_session()),
        script(|_, _| unreachable!("the model is never called")),
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let (result, events) = turn_step_with_events(step).await;
    let error = result.expect_err("the deliver hook failure propagates");
    assert!(error.to_string().contains("deliver failed"), "{error}");
    assert_eq!(events, Vec::<JsonValue>::new());
}

async fn deliver_time_auth(expected: Option<SessionAuthContext>) {
    let previous: SessionAuthContext = serde_json::from_value(json!({
        "attributes": { "user_id": "U123" },
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U123",
        "principalType": "user",
        "subject": "U123",
    }))
    .unwrap();
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, Some(previous));
    ctx.set(&BUNDLE_KEY, bundle().await);
    ctx.set(&CHANNEL_KEY, thread_context_adapter());
    ctx.set(&CONTINUATION_TOKEN_KEY, "http:auth-replacement".to_string());
    ctx.set(&MODE_KEY, RunMode::Conversation);
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    let mut step = Step::new(
        adam_context::serialize_context(&ctx).unwrap(),
        durable_state(&stub_session()),
        script(move |session, _| {
            *seen.lock() = Some(live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()));
            Ok(StepResult::new(StepNext::Park, session))
        }),
    );
    step.input = Some(deliver(json!({
        "auth": expected,
        "payloads": [{ "message": "follow up" }],
    })));
    turn_step(step).await.expect("turn step");
    assert_eq!(observed.lock().clone(), Some(expected));
}

/// eve: "replaces the previous caller from deliver-time auth".
#[tokio::test]
async fn replaces_the_previous_caller_from_deliver_time_auth() {
    deliver_time_auth(Some(
        serde_json::from_value(json!({
            "attributes": { "user_id": "U456" },
            "authenticator": "slack-webhook",
            "issuer": "slack",
            "principalId": "slack:U456",
            "principalType": "user",
            "subject": "U456",
        }))
        .unwrap(),
    ))
    .await;
}

/// eve: "clears the previous caller from deliver-time auth".
#[tokio::test]
async fn clears_the_previous_caller_from_deliver_time_auth() {
    deliver_time_auth(None).await;
}

/// eve: "keeps a session-scoped dynamic model selection when the first turn is cancelled".
#[tokio::test]
async fn keeps_a_session_scoped_dynamic_model_selection_when_the_first_turn_is_cancelled() {
    let announcement = "Available skills\n- policy: Tenant policy";
    let session = HarnessSession {
        history: vec![
            serde_json::from_value(
                json!({ "role": "user", "content": announcement, "kind": "user" }),
            )
            .unwrap(),
        ]
        .into(),
        ..stub_session()
    };
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert("eve.turnDeliveryIds".into(), json!(["previous-delivery"]));
    context.insert(
        "eve.historyState".into(),
        json!({ "availableSkills": announcement }),
    );
    let mut step = Step::new(
        context,
        durable_state(&session),
        script(|_, _| {
            live(|ctx| {
                ctx.set(
                    &adam_context::keys::SESSION_DYNAMIC_MODEL_REFERENCE_KEY,
                    Some(
                        serde_json::from_value(json!({
                            "id": "anthropic/claude-opus-4.6",
                            "contextWindowTokens": 1_000_000,
                            "routing": { "kind": "gateway", "target": "anthropic" },
                        }))
                        .unwrap(),
                    ),
                );
                ctx.set(&THREAD_KEY, "discard this turn-scoped mutation".to_string());
                ctx.delete(&adam_context::keys::HISTORY_STATE_KEY);
            });
            Err(cancelled())
        }),
    );
    step.input = Some(deliver(json!({
        "payloads": [{ "message": "cancel this turn" }],
        "deliveryMetadata": [{
            "channelKind": "eve",
            "channelName": "eve",
            "deliveryId": "cancelled-delivery",
            "payloadIndex": 0,
        }],
    })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Cancelled);
    let context = &result.fields.serialized_context;
    assert_eq!(
        context.get("eve.turnDeliveryIds"),
        Some(&json!(["cancelled-delivery"]))
    );
    assert_eq!(
        context.get("eve.historyState"),
        Some(&json!({ "availableSkills": announcement }))
    );
    assert_eq!(
        context.get("eve.sessionDynamicModelReference"),
        Some(&json!({
            "id": "anthropic/claude-opus-4.6",
            "contextWindowTokens": 1_000_000,
            "routing": { "kind": "gateway", "target": "anthropic" },
        }))
    );
    assert!(!context.contains_key("test.workflow.thread"));
    assert_eq!(
        history_json(&result.fields.session_state),
        json!([
            { "role": "user", "content": announcement, "kind": "user" },
            { "content": "thread=unset; user=cancel this turn", "kind": "user", "role": "user" },
        ])
    );
}

/// eve: "preserves a cancelled turn message that carries an attachment".
#[tokio::test]
async fn preserves_a_cancelled_turn_message_that_carries_an_attachment() {
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(|_, _| Err(cancelled())),
    );
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "attach:look at this" }] }),
    ));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(result.action, DurableStepAction::Cancelled);
    let history = history_json(&result.fields.session_state);
    assert_eq!(history.as_array().map(Vec::len), Some(1));
    assert_eq!(history[0]["role"], "user");
    assert_eq!(history[0]["kind"], "user");
    assert_eq!(
        history[0]["content"][0],
        json!({ "text": "thread=unset; user=look at this", "type": "text" })
    );
    assert_eq!(history[0]["content"][1]["type"], "text");
    let note = history[0]["content"][1]["text"]
        .as_str()
        .expect("unstored attachment note");
    assert!(note.contains("diagram.png") && note.contains("no sandbox"));
    assert!(
        !serde_json::to_string(&history)
            .unwrap()
            .contains("https://files.example")
    );
}

/// eve: "rejects task completion while input requests remain pending".
#[tokio::test]
async fn rejects_task_completion_while_input_requests_remain_pending() {
    let session = with_pending_batch(
        &stub_session(),
        pending_question(
            "call-pending-approval",
            "request-pending-approval",
            "tool-approval",
        ),
    );
    let mut step = Step::new(
        serialized_context(RunMode::Task).await,
        durable_state(&session),
        script(|session, _| {
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("must not complete")),
                session,
            ))
        }),
    );
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "unrelated message" }] }),
    ));
    let error = turn_step(step)
        .await
        .expect_err("task completion is rejected");
    assert!(
        error
            .to_string()
            .contains("Task mode cannot complete while input requests remain pending."),
        "{error}"
    );
}

/// eve: "refreshes the session before execution without a task-owned agent projection".
#[tokio::test]
async fn refreshes_the_session_before_execution_without_a_task_owned_agent_projection() {
    let executed = Arc::new(Mutex::new(None));
    let seen = executed.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            *seen.lock() = Some(session.clone());
            Ok(StepResult::new(StepNext::Park, session))
        }),
    );
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "check background work" }] }),
    ));
    turn_step(step).await.expect("turn step");
    let executed = executed.lock().clone().expect("the step executed");
    assert_eq!(executed.continuation_token, "test-token");
    assert_eq!(executed.session_id, "sess-test");
}

/// eve: "carries a settled turn through the typed park action when no work remains pending".
#[tokio::test]
async fn carries_a_settled_turn_through_the_typed_park_action_when_no_work_remains_pending() {
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(|session, _| {
            Ok(StepResult::new(StepNext::Park, session)
                .with_settled_turn(settled("settled answer")))
        }),
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(
        park_settled(&result).map(|settled| settled["output"].clone()),
        Some(json!("settled answer"))
    );
}

/// eve: "keeps a settled turn when cancellation arrives after its waiting boundary".
#[tokio::test]
async fn keeps_a_settled_turn_when_cancellation_arrives_after_its_waiting_boundary() {
    let abort = adam_definitions::context::CancelToken::new();
    let token = abort.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| {
            token.cancel();
            Ok(StepResult::new(StepNext::Park, session)
                .with_settled_turn(settled("settled answer")))
        }),
    );
    step.abort = Some(abort);
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(
        park_settled(&result).map(|settled| settled["output"].clone()),
        Some(json!("settled answer"))
    );
}

fn usage_state_after_turn(
    session: HarnessSession,
    input_tokens: u64,
    output_tokens: u64,
) -> HarnessSession {
    with_state(
        session,
        "eve.harness.turnUsage",
        json!({
            "cacheReadTokens": 0,
            "cacheWriteTokens": 0,
            "costUsd": 0,
            "sawCost": false,
            "inputTokens": 0,
            "outputTokens": 0,
            "session": {
                "cacheReadTokens": 0,
                "cacheWriteTokens": 0,
                "costUsd": 0,
                "sawCost": false,
                "inputTokens": input_tokens,
                "outputTokens": output_tokens,
            },
            "turnId": "turn_usage",
        }),
    )
}

/// eve: "reports each settled turn's usage as a delta, not the cumulative session totals".
#[tokio::test]
async fn reports_each_settled_turn_s_usage_as_a_delta_not_the_cumulative_session_totals() {
    let mut first = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(|session, _| {
            Ok(
                StepResult::new(StepNext::Park, usage_state_after_turn(session, 100, 40))
                    .with_settled_turn(settled("first answer")),
            )
        }),
    );
    first.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let first = turn_step(first).await.expect("first turn");
    let settled_first = park_settled(&first).expect("settled");
    assert_eq!(settled_first["output"], "first answer");
    assert_eq!(
        settled_first["usage"],
        json!({ "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 100, "outputTokens": 40 })
    );
    let mut second = Step::new(
        serialized_context(RunMode::Conversation).await,
        first.fields.session_state.clone(),
        script(|session, _| {
            Ok(
                StepResult::new(StepNext::Park, usage_state_after_turn(session, 150, 60))
                    .with_settled_turn(settled("second answer")),
            )
        }),
    );
    second.input = Some(deliver(json!({ "payloads": [{ "message": "again" }] })));
    let second = turn_step(second).await.expect("second turn");
    let settled_second = park_settled(&second).expect("settled");
    assert_eq!(settled_second["output"], "second answer");
    assert_eq!(
        settled_second["usage"],
        json!({ "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 50, "outputTokens": 20 })
    );
}

/// eve: "carries a settled turn while an older input batch remains pending".
#[tokio::test]
async fn carries_a_settled_turn_while_an_older_input_batch_remains_pending() {
    let session = with_pending_batch(
        &stub_session(),
        pending_question("call-existing-input", "request-existing-input", "question"),
    );
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&session),
        script(|session, _| {
            Ok(StepResult::new(StepNext::Park, session)
                .with_settled_turn(settled("settled while approval remains open")))
        }),
    );
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "unrelated message" }] }),
    ));
    let result = turn_step(step).await.expect("turn step");
    let value = serde_json::to_value(&result).unwrap();
    assert_eq!(value["action"], "park");
    assert_eq!(value["hasPendingInputBatch"], true);
    assert_eq!(
        park_settled(&result).map(|settled| settled["output"].clone()),
        Some(json!("settled while approval remains open"))
    );
}

async fn does_not_infer_settled_output_from_a_pending(
    with_pending: fn(HarnessSession) -> HarnessSession,
) {
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script(move |session, _| Ok(StepResult::new(StepNext::Park, with_pending(session)))),
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hello" }] })));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(park_settled(&result), None);
}

/// eve: "does not infer settled output from a pending authorization".
#[tokio::test]
async fn does_not_infer_settled_output_from_a_pending_authorization() {
    does_not_infer_settled_output_from_a_pending(|session| {
        let challenge: adam_definitions::authorization::AuthorizationChallenge =
            serde_json::from_value(json!({
                "attemptId": "attempt-statuspage",
                "challenge": {
                    "instructions": "Sign in to continue",
                    "url": "https://idp.example/authorize",
                },
                "hookUrl": "https://app.example/callback",
                "name": "statuspage",
                "principal": { "type": "app" },
            }))
            .expect("challenge");
        let state = adam_harness::authorization::set_pending_authorization(
            session.state.as_ref(),
            &[challenge],
        );
        session.with_state(Some(state))
    })
    .await;
}

/// eve: "does not infer settled output from a pending input batch".
#[tokio::test]
async fn does_not_infer_settled_output_from_a_pending_input_batch() {
    does_not_infer_settled_output_from_a_pending(|session| {
        with_pending_batch(
            &session,
            pending_question("call-input", "request-input", "question"),
        )
    })
    .await;
}

/// eve: "does not infer settled output from a pending runtime action".
#[tokio::test]
async fn does_not_infer_settled_output_from_a_pending_runtime_action() {
    does_not_infer_settled_output_from_a_pending(|session| {
        adam_harness::coordination::set_pending_coordination_batch(
            vec![
                serde_json::from_value(json!({
                    "callId": "call-runtime",
                    "input": {},
                    "kind": "tool-call",
                    "toolName": "runtime-tool",
                }))
                .expect("runtime action"),
            ],
            Vec::new(),
            adam_harness::coordination::PendingCoordinationEventMetadata {
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
            None,
            Vec::new(),
            &session,
        )
        .expect("pending coordination batch")
    })
    .await;
}

/// eve: "reads the durable session from normalized turn-step input". eve spies on
/// `readDurableSession`/`createDurableSessionState`; here the observable contract is that the
/// step reads the session embedded in its input state and builds the result state from it.
#[tokio::test]
async fn reads_the_durable_session_from_normalized_turn_step_input() {
    let session = HarnessSession {
        continuation_token: "http:turn-step".into(),
        session_id: "turn-step-session".into(),
        ..stub_session()
    };
    let executed = Arc::new(Mutex::new(None));
    let seen = executed.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&session),
        script(move |session, _| {
            *seen.lock() = Some(session.session_id.clone());
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                session,
            ))
        }),
    );
    step.input = Some(deliver(
        json!({ "payloads": [{ "message": "hello from turn step" }] }),
    ));
    let result = turn_step(step).await.expect("turn step");
    assert_eq!(
        executed.lock().clone(),
        Some("turn-step-session".to_string())
    );
    assert_eq!(
        result.fields.session_state.snapshot.session.session_id,
        "turn-step-session"
    );
}

fn report_probe_run(turn_id: &str, outcome: Option<JsonValue>) -> JsonValue {
    let mut task = json!({
        "dispatchContext": { "auth": { "current": null, "initiator": null } },
        "metadata": { "kind": "report-probe", "name": "report_probe" },
        "taskId": "task_1",
    });
    if let Some(outcome) = outcome {
        task["outcome"] = outcome;
    }
    json!({
        "version": 3,
        "runs": [{
            "callId": "task_1",
            "toolName": "report_probe",
            "lifetime": "session",
            "origin": { "turnId": turn_id, "stepIndex": 0 },
            "address": { "runId": "run_1", "hookToken": "task-token" },
            "task": task,
        }],
    })
}

fn task_phase() -> Option<JsonValue> {
    live(|ctx| {
        ctx.get(&adam_context::keys::TURN_TASK_DELIVERY_KEY)
            .map(|phase| serde_json::to_value(phase).unwrap())
    })
}

/// eve: "marks task-owned deliveries even when task state is unavailable". The activity-root
/// half failed until `activity_cohort::update_activity_root_for_delivery` was ported (adam never
/// wrote `ActivityRootTurnIdKey`).
#[tokio::test]
async fn marks_task_owned_deliveries_even_when_task_state_is_unavailable() {
    let session = with_state(
        stub_session(),
        "eve.workflowTool",
        report_probe_run(
            "turn-parent",
            Some(json!({
                "lastOutput": { "data": { "result": "done" }, "type": "result" },
                "status": "completed",
            })),
        ),
    );
    // (task phase, step input, activity root) per model call.
    type Observed = Arc<Mutex<Vec<(Option<JsonValue>, JsonValue, Option<String>)>>>;
    let observed: Observed = Arc::default();
    let harness = || {
        let observed = observed.clone();
        script(move |session, input| {
            let root = live(|ctx| {
                ctx.get(&adam_context::keys::ACTIVITY_ROOT_TURN_ID_KEY)
                    .cloned()
            });
            observed
                .lock()
                .push((task_phase(), serde_json::to_value(&input).unwrap(), root));
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                session,
            ))
        })
    };
    let mut initial_context = serialized_context(RunMode::Conversation).await;
    initial_context.insert(
        "eve.activityObserver".into(),
        json!({
            "sink": {
                "url": "https://agent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz",
                "version": 1,
            },
        }),
    );
    let mut first = Step::new(initial_context, durable_state(&session), harness());
    first.input = Some(deliver(json!({
        "payloads": [{ "message": "Background task task_1 is completed." }],
        "taskDeliveryId": "task_1:ready:completed",
    })));
    let first = turn_step(first).await.expect("first step");
    let mut second = Step::new(
        first.fields.serialized_context.clone(),
        durable_state(&session),
        harness(),
    );
    second.input = Some(deliver(json!({
        "payloads": [{ "message": "Background task task_unknown is completed." }],
        "taskDeliveryId": "task_unknown:ready:completed",
    })));
    let second = turn_step(second).await.expect("second step");
    let mut third = Step::new(
        second.fields.serialized_context.clone(),
        durable_state(&session),
        harness(),
    );
    third.input = Some(deliver(
        json!({ "payloads": [{ "message": "What happened?" }] }),
    ));
    turn_step(third).await.expect("third step");

    let observed = observed.lock().clone();
    let phases: Vec<Option<JsonValue>> =
        observed.iter().map(|(phase, _, _)| phase.clone()).collect();
    assert_eq!(
        phases,
        vec![
            Some(json!("settled")),
            Some(json!("none")),
            Some(json!("none"))
        ]
    );
    let roots: Vec<Option<String>> = observed.iter().map(|(_, _, root)| root.clone()).collect();
    assert_eq!(
        roots,
        vec![
            Some("turn-parent".to_string()),
            Some("turn-parent".to_string()),
            Some("turn_0".to_string())
        ]
    );
    assert_eq!(
        observed[0].1["frameworkMessageKind"],
        "execution.background_task"
    );
    assert_eq!(
        observed[1].1["frameworkMessageKind"],
        "execution.background_task"
    );
    assert!(observed[2].1.get("frameworkMessageKind").is_none());
}

async fn sets_initiating_task_phase(phase: &str) {
    let emission_state =
        json!({ "sequence": 0, "sessionStarted": true, "stepIndex": 1, "turnId": "turn_0" });
    let session = with_state(
        with_state(stub_session(), "eve.harness.emission", emission_state),
        "eve.workflowTool",
        report_probe_run("turn_0", None),
    );
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert("eve.turnTaskDelivery".into(), json!(phase));
    let step = Step::new(
        context,
        durable_state(&session),
        script(move |session, input| {
            *seen.lock() = Some((task_phase(), input));
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                session,
            ))
        }),
    );
    turn_step(step).await.expect("turn step");
    let (phase, input) = observed.lock().clone().expect("the step executed");
    assert_eq!(phase, Some(json!("initiating")));
    assert_eq!(input, None);
}

/// eve: "sets initiating task phase (none)".
#[tokio::test]
async fn sets_initiating_task_phase_none() {
    sets_initiating_task_phase("none").await;
}

/// eve: "sets initiating task phase (initiating)".
#[tokio::test]
async fn sets_initiating_task_phase_initiating() {
    sets_initiating_task_phase("initiating").await;
}

/// eve: "updates stored policy %s from explicit send policy %s to %s" (all nine rows). A
/// delivery's explicit policy replaces the stored one, an omitted one keeps it, and a session
/// with neither resolves to `auto`; the cohort's phase is `pending` either way.
#[tokio::test]
async fn updates_stored_policy_from_explicit_send_policy() {
    let rows = [
        (None, None, "auto"),
        (Some("cohort"), None, "cohort"),
        (Some("auto"), None, "auto"),
        (None, Some("cohort"), "cohort"),
        (Some("auto"), Some("cohort"), "cohort"),
        (Some("cohort"), Some("cohort"), "cohort"),
        (None, Some("auto"), "auto"),
        (Some("auto"), Some("auto"), "auto"),
        (Some("cohort"), Some("auto"), "auto"),
    ];
    for (stored_policy, send_policy, expected) in rows {
        let runs: Vec<JsonValue> = ["A", "B"]
            .into_iter()
            .map(|task_id| {
                let mut task = json!({
                    "taskId": task_id,
                    "cohortId": "A",
                    "dispatchContext": { "auth": { "current": null, "initiator": null } },
                    "metadata": { "kind": "report-probe", "name": "report_probe" },
                });
                if task_id == "A" {
                    task["outcome"] = json!({
                        "status": "completed",
                        "lastOutput": { "type": "result", "data": "Report A" },
                    });
                }
                json!({
                    "callId": task_id,
                    "toolName": "report_probe",
                    "lifetime": "session",
                    "origin": { "turnId": "turn-parent", "stepIndex": 0 },
                    "address": { "runId": format!("run-{task_id}"), "hookToken": format!("inbox-{task_id}") },
                    "task": task,
                })
            })
            .collect();
        let session = with_state(
            stub_session(),
            "eve.workflowTool",
            json!({ "version": 3, "runs": runs }),
        );
        let phases: Arc<Mutex<Vec<Option<JsonValue>>>> = Arc::default();
        let seen = phases.clone();
        let mut context = serialized_context(RunMode::Conversation).await;
        if let Some(stored_policy) = stored_policy {
            context.insert(
                "eve.runtime.taskDeliveryPolicy".into(),
                json!(stored_policy),
            );
        }
        let mut step = Step::new(
            context,
            durable_state(&session),
            script(move |session, _input| {
                seen.lock().push(task_phase());
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("ok")),
                    session,
                ))
            }),
        );
        let mut delivery = json!({
            "taskDeliveryId": "A:ready:completed",
            "payloads": [{ "message": "A completed." }],
        });
        if let Some(send_policy) = send_policy {
            delivery["taskDeliveryPolicy"] = json!(send_policy);
        }
        step.input = Some(deliver(delivery));
        let result = turn_step(step).await.expect("turn step");
        let row = format!("{stored_policy:?} + {send_policy:?}");
        assert_eq!(
            result.fields.serialized_context["eve.runtime.taskDeliveryPolicy"],
            json!(expected),
            "{row}"
        );
        assert_eq!(phases.lock().clone(), vec![Some(json!("pending"))], "{row}");
    }
}

/// eve: "persists onDeliver context into the next durable step".
#[tokio::test]
async fn persists_ondeliver_context_into_the_next_durable_step() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let messages = seen.clone();
    let count = Arc::new(AtomicUsize::new(0));
    let harness = script(move |session, input| {
        let n = count.fetch_add(1, Ordering::SeqCst) + 1;
        let text = input
            .and_then(|input| input.message)
            .and_then(|message| serde_json::to_value(message).ok())
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_default();
        messages.lock().push(text.clone());
        Ok(if n == 1 {
            StepResult::new(StepNext::Park, session)
        } else {
            StepResult::new(StepNext::Done(StepDone::output(text)), session)
        })
    });
    let mut first = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        harness.clone(),
    );
    first.input = Some(deliver(
        json!({ "payloads": [{ "message": "seed:alpha" }] }),
    ));
    let first = turn_step(first).await.expect("first step");
    assert!(first.is_park(), "{:?}", first.action);
    assert_eq!(seen.lock()[0], "thread=alpha; user=seed:alpha");
    assert_eq!(
        first.fields.serialized_context.get("test.workflow.thread"),
        Some(&json!("alpha"))
    );
    let mut second = Step::new(
        first.fields.serialized_context.clone(),
        first.fields.session_state.clone(),
        harness,
    );
    second.input = Some(deliver(json!({ "payloads": [{ "message": "follow up" }] })));
    let second = turn_step(second).await.expect("second step");
    assert_eq!(seen.lock()[1], "thread=alpha; user=follow up");
    assert_eq!(
        done_output(&second),
        Some(json!("thread=alpha; user=follow up"))
    );
    assert_eq!(
        second.fields.serialized_context.get("test.workflow.thread"),
        Some(&json!("alpha"))
    );
}

/// eve: "carries session-total usage on the done result, not the final turn's". eve's fixture
/// omits `costUsd`/`sawCost` (eve reads the state entry unchecked); adam's typed read needs the
/// full shape every writer produces.
#[tokio::test]
async fn carries_session_total_usage_on_the_done_result_not_the_final_turn_s() {
    let session = with_state(
        stub_session(),
        "eve.harness.turnUsage",
        json!({
            "turnId": "turn_1",
            "inputTokens": 10,
            "outputTokens": 5,
            "cacheReadTokens": 1,
            "cacheWriteTokens": 0,
            "costUsd": 0,
            "sawCost": false,
            "session": {
                "inputTokens": 100,
                "outputTokens": 50,
                "cacheReadTokens": 10,
                "cacheWriteTokens": 5,
                "costUsd": 0,
                "sawCost": false,
            },
        }),
    );
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&session),
        script(|session, _| {
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("final")),
                session,
            ))
        }),
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "finish up" }] })));
    let result = turn_step(step).await.expect("turn step");
    let DurableStepAction::Done { usage, .. } = &result.action else {
        panic!("expected done, got {:?}", result.action);
    };
    assert_eq!(
        serde_json::to_value(usage).unwrap(),
        json!({ "cacheReadTokens": 10, "cacheWriteTokens": 5, "inputTokens": 100, "outputTokens": 50 })
    );
}

// ---------------------------------------------------------------------------------------------
// turnStep cases with a per-test compiled bundle (`TurnStepDependencies::bundle_override`)
// ---------------------------------------------------------------------------------------------

/// The shared bundle with its root turn agent's instructions replaced: eve's per-test
/// `compiledBundle` whose `turnAgent` is `{ ...TestTurnAgent, instructions }`.
async fn bundle_with_instructions(instructions: &[&str]) -> CompiledBundle {
    let base = bundle().await;
    let root = &base.node;
    let mut turn_agent = root.turn_agent.read().clone();
    turn_agent.instructions = instructions.iter().map(|line| line.to_string()).collect();
    let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: root.session_usage_limit.clone(),
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(turn_agent),
    });
    let mut graph = base.graph.clone();
    graph.root = node.clone();
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph,
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node,
        },
    )
}

/// eve: "refreshes the system prompt from the current bundled deployment".
#[tokio::test]
async fn refreshes_the_system_prompt_from_the_current_bundled_deployment() {
    let mut session = stub_session();
    session.agent.system = "Original instructions.".into();
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&session),
        script(move |session, _| {
            *seen.lock() = Some(session.agent.system.clone());
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("ok")),
                session,
            ))
        }),
    );
    step.bundle_override = Some(
        bundle_with_instructions(&["Updated instructions.", "Updated runtime context."]).await,
    );
    step.input = Some(deliver(json!({ "payloads": [{ "message": "follow up" }] })));
    let result = turn_step(step).await.expect("turn step");
    let expected = "Updated instructions.\n\nUpdated runtime context.";
    assert_eq!(observed.lock().as_deref(), Some(expected));
    assert_eq!(
        result.fields.session_state.snapshot.session.agent.system,
        expected
    );
}

/// The shared bundle with its hook registry replaced.
async fn bundle_with_hook_registry(registry: RuntimeHookRegistry) -> CompiledBundle {
    let base = bundle().await;
    let root = &base.node;
    let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: root.session_usage_limit.clone(),
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: registry,
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    });
    let mut graph = base.graph.clone();
    graph.root = node.clone();
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph,
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node,
        },
    )
}

fn input_hook_parity_requests() -> Vec<InputRequest> {
    vec![pending_question("tool-call-1", "req-1", "tool-approval")]
}

/// The hook subscriber for "dispatches the parent input hook once after %s channel delivery":
/// asserts the parent session identity and the exact event data, then records its own call.
fn input_hook_parity_hook() -> HookHandler {
    Arc::new(move |event, hook_ctx| {
        Box::pin(async move {
            assert_eq!(hook_ctx.session.session().id, "parent-session");
            match &event.body {
                StreamEventBody::InputRequested(data) => {
                    assert_eq!(data.requests, input_hook_parity_requests());
                    assert_eq!(data.sequence, 0);
                    assert_eq!(data.step_index, 0);
                    assert_eq!(data.turn_id, "child-turn");
                }
                other => panic!("expected input.requested, got {other:?}"),
            }
            INPUT_HOOK_CALL_COUNT.fetch_add(1, Ordering::SeqCst);
            INPUT_HOOK_PARITY.order.lock().push("hook");
            Ok(())
        })
    })
}

fn input_hook_parity_registry() -> RuntimeHookRegistry {
    let mut events: std::collections::BTreeMap<HookEventKey, HookHandler> = Default::default();
    events.insert(
        HookEventKey::Event("input.requested"),
        input_hook_parity_hook(),
    );
    create_runtime_hook_registry(&[ResolvedHookDefinition {
        slug: "audit".into(),
        definition: Arc::new(HookDefinition { events }),
        source: ModuleSourceRef::new("hooks/audit.ts", "hooks/audit.ts"),
    }])
}

/// eve: "dispatches the parent input hook once after %s channel delivery" (direct delivery
/// through `turnStep`). The shared event sink (`create_session_event_sink`) calls the channel
/// adapter's own event handler before dispatching to the authored hook registry for every path
/// that emits through it; this exercises that guarantee for a real `turnStep` call. The proxied
/// half of this `it.each` is
/// `dispatches_the_parent_input_hook_once_after_proxied_channel_delivery` in
/// `adam-subagents/src/event_proxy_step/tests.rs`, since both paths funnel through the same sink.
#[tokio::test]
async fn dispatches_the_parent_input_hook_once_after_direct_channel_delivery() {
    INPUT_HOOK_PARITY.order.lock().clear();
    INPUT_HOOK_CALL_COUNT.store(0, Ordering::SeqCst);
    let event = StreamEventBody::InputRequested(InputRequestedData {
        requests: input_hook_parity_requests(),
        sequence: 0,
        step_index: 0,
        turn_id: "child-turn".into(),
    });
    let mut step = Step::new(
        serialized_context_with_channel(adapter(
            "input-hook-parity",
            INPUT_HOOK_PARITY.clone(),
            None,
        ))
        .await,
        durable_state(&stub_session()),
        script_call(move |call: HarnessStepCall| {
            let event = event.clone();
            async move {
                (call.handle_event)(event, None).await?;
                Ok(StepResult::new(StepNext::Park, call.session))
            }
        }),
    );
    step.bundle_override = Some(bundle_with_hook_registry(input_hook_parity_registry()).await);
    step.input = Some(deliver(json!({ "payloads": [{ "message": "hi" }] })));
    turn_step(step).await.expect("turn step");
    assert_eq!(*INPUT_HOOK_PARITY.order.lock(), vec!["channel", "hook"]);
    assert_eq!(
        INPUT_HOOK_CALL_COUNT.load(Ordering::SeqCst),
        1,
        "the hook fires exactly once"
    );
}

// ---------------------------------------------------------------------------------------------
// eve: "keeps one task stream open while hiding a scheduled fallback from delivery hooks"
// ---------------------------------------------------------------------------------------------

fn scheduled_wildcard_hook() -> HookHandler {
    Arc::new(move |event, _hook_ctx| {
        Box::pin(async move {
            SCHEDULED_HOOK_EVENTS
                .lock()
                .push(serde_json::to_string(&event).expect("serializes"));
            Ok(())
        })
    })
}

fn scheduled_hook_registry() -> RuntimeHookRegistry {
    let mut events: std::collections::BTreeMap<HookEventKey, HookHandler> = Default::default();
    events.insert(HookEventKey::Wildcard, scheduled_wildcard_hook());
    create_runtime_hook_registry(&[ResolvedHookDefinition {
        slug: "audit".into(),
        definition: Arc::new(HookDefinition { events }),
        source: ModuleSourceRef::new("hooks/audit.ts", "hooks/audit.ts"),
    }])
}

async fn scheduled_serialized_context() -> JsonObject {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(
        &BUNDLE_KEY,
        bundle_with_hook_registry(scheduled_hook_registry()).await,
    );
    ctx.set(
        &CHANNEL_KEY,
        adapter(
            "scheduled-output-capture",
            SCHEDULED_OUTPUT_CAPTURE.clone(),
            None,
        ),
    );
    ctx.set(
        &CONTINUATION_TOKEN_KEY,
        "http:scheduled-output-capture".to_string(),
    );
    ctx.set(
        &adam_context::keys::SCHEDULE_ID_KEY,
        "daily-report".to_string(),
    );
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    adam_context::serialize_context(&ctx).expect("serializes the context")
}

fn scheduled_session(state: JsonValue) -> HarnessSession {
    HarnessSession {
        continuation_token: "http:scheduled-output-capture".into(),
        session_id: "session-1".into(),
        state: state.as_object().cloned(),
        ..Default::default()
    }
}

/// The `eve.workflowTool` registry entry for the `daily_report` background task, launched on
/// `turn_0`. `outcome` is `None` until the task settles.
fn scheduled_task_json(outcome: Option<JsonValue>) -> JsonValue {
    let mut task = json!({
        "callId": "task_report",
        "toolName": "daily_report",
        "lifetime": "session",
        "origin": { "turnId": "turn_0", "stepIndex": 0 },
        "address": { "runId": "task-run", "hookToken": "task-token" },
        "task": {
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
            "metadata": { "kind": "report", "name": "daily_report" },
            "taskId": "task_report",
        },
    });
    if let Some(outcome) = outcome {
        task["task"]["outcome"] = outcome;
    }
    task
}

fn scheduled_pending_state() -> JsonValue {
    json!({
        "eve.harness.emission": {
            "sequence": 0,
            "sessionStarted": true,
            "stepIndex": 0,
            "turnId": "turn_0",
        },
        "eve.workflowTool": { "version": 3, "runs": [scheduled_task_json(None)] },
    })
}

fn scheduled_settled_state() -> JsonValue {
    json!({
        "eve.harness.emission": {
            "sequence": 1,
            "sessionStarted": true,
            "stepIndex": 0,
            "turnId": "turn_1",
        },
        "eve.workflowTool": {
            "version": 3,
            "runs": [scheduled_task_json(Some(json!({
                "lastOutput": { "data": "report complete", "type": "result" },
                "status": "completed",
            })))],
        },
    })
}

/// The launch turn's scripted model call: emits a message the schedule has not been asked to
/// deliver yet (the task it just launched has not settled), then parks with a settled turn.
fn premature_fallback_step() -> HarnessStepRunner {
    script_call(|call: HarnessStepCall| async move {
        let message = "Premature fallback";
        (call.handle_event)(
            StreamEventBody::MessageAppended(adam_protocol::MessageAppendedData {
                message_delta: message.into(),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        (call.handle_event)(
            StreamEventBody::MessageCompleted(adam_protocol::MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some(message.into()),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        (call.handle_event)(
            StreamEventBody::ResultCompleted(adam_protocol::ResultCompletedData {
                result: json!({ "report": message }),
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        let settled: adam_harness::types::SettledTurn =
            serde_json::from_value(json!({ "output": { "report": message } }))
                .expect("settled turn");
        Ok(StepResult::new(StepNext::Park, call.session).with_settled_turn(settled))
    })
}

/// The task-completion turn's scripted model call: the same task stream now delivers the real
/// report, and the turn completes normally.
fn final_report_step() -> HarnessStepRunner {
    script_call(|call: HarnessStepCall| async move {
        let message = "Final report";
        (call.handle_event)(
            StreamEventBody::MessageAppended(adam_protocol::MessageAppendedData {
                message_delta: message.into(),
                sequence: 1,
                step_index: 0,
                turn_id: "turn_1".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        (call.handle_event)(
            StreamEventBody::MessageCompleted(adam_protocol::MessageCompletedData {
                finish_reason: adam_protocol::AssistantStepFinishReason::Stop,
                message: Some(message.into()),
                sequence: 1,
                step_index: 0,
                turn_id: "turn_1".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        (call.handle_event)(
            StreamEventBody::ResultCompleted(adam_protocol::ResultCompletedData {
                result: json!({ "report": message }),
                sequence: 1,
                step_index: 0,
                turn_id: "turn_1".into(),
            }),
            Some(call.session.history.to_vec()),
        )
        .await?;
        Ok(StepResult::new(
            StepNext::Done(StepDone::output(json!({ "report": message }))),
            call.session,
        ))
    })
}

/// Runs one real `turnStep` as its own workflow run, writing to the caller's `writable` (a
/// fixed-namespace stream addressed independently of this run, standing in for eve's shared task
/// stream that outlives any one `turnStep` call). Returns its durable result.
async fn run_one_scheduled_turn_step(
    ctx: &adam_workflow::WorkflowCtx,
    serialized_context: JsonObject,
    session_state: DurableSessionState,
    harness_step: HarnessStepRunner,
    payload: JsonValue,
) -> SessionResult<DurableStepResult> {
    let workflow = ctx.clone();
    let value = ctx
        .step("turnStep", JsonValue::Null, move |step, _| {
            let (ctx, serialized_context, session_state, harness_step, payload) = (
                workflow.clone(),
                serialized_context.clone(),
                session_state.clone(),
                harness_step.clone(),
                payload.clone(),
            );
            async move {
                let mut deps = TurnStepDependencies::new(step.writable(None)?);
                deps.harness_step = Some(harness_step);
                let input = TurnStepInput {
                    abort: Some(adam_definitions::context::CancelToken::new()),
                    steering: None,
                    input: Some(TurnStepPayload::delivery(
                        serde_json::from_value(payload).unwrap(),
                    )),
                    serialized_context,
                    session_state,
                };
                let result = run_session_step(&input, &deps, &ctx)
                    .await
                    .map_err(|e| adam_workflow::StepError::fatal(e.to_string()))?;
                serde_json::to_value(result)
                    .map_err(|e| adam_workflow::StepError::fatal(e.to_string()))
            }
        })
        .await?;
    Ok(serde_json::from_value(value)?)
}

async fn scheduled_stream_events(engine: &adam_workflow::Engine, run_id: &str) -> Vec<JsonValue> {
    let mut events = Vec::new();
    let chunks = engine
        .store()
        .stream_chunks(run_id, "default", 0, 10_000)
        .await
        .expect("chunks");
    for chunk in chunks.chunks {
        for line in String::from_utf8_lossy(&chunk).lines() {
            if !line.trim().is_empty() {
                events.push(serde_json::from_str(line).expect("an NDJSON event"));
            }
        }
    }
    events
}

/// eve: "keeps one task stream open while hiding a scheduled fallback from delivery hooks".
#[tokio::test]
async fn keeps_one_task_stream_open_while_hiding_a_scheduled_fallback_from_delivery_hooks() {
    SCHEDULED_OUTPUT_CAPTURE.appended.lock().clear();
    SCHEDULED_OUTPUT_CAPTURE.delivered.lock().clear();
    SCHEDULED_HOOK_EVENTS.lock().clear();

    let serialized_context = scheduled_serialized_context().await;
    let pending_state = create_durable_session_state(&scheduled_session(scheduled_pending_state()));
    // Both durable turns run inside their real Session owner and its default stream.
    let task_stream_run_id = "session-1";
    let launch_payload = json!({"payloads":[{"message":"Run the daily report","outputSchema":{"properties":{"report":{"type":"string"}},"required":["report"],"type":"object"}}]});
    let (engine,finished)=support::run_ctx(task_stream_run_id,move|ctx| {
        let serialized_context=serialized_context.clone();let pending_state=pending_state.clone();let payload=launch_payload.clone();
        async move {
            let launch=run_one_scheduled_turn_step(&ctx,serialized_context,pending_state,premature_fallback_step(),payload).await.map_err(|e|adam_workflow::WorkflowError::failed(e.to_string()))?;
            let first=json!({"appended":SCHEDULED_OUTPUT_CAPTURE.appended.lock().clone(),"delivered":SCHEDULED_OUTPUT_CAPTURE.delivered.lock().clone(),"hooks":SCHEDULED_HOOK_EVENTS.lock().join("\n")});
            let launch_events=ctx.step("captureScheduledLaunch",JsonValue::Null,|step,_|async move {
                let page=step.writable(None)?.read_chunks(0,128).await?;
                let events=page.chunks.iter().flat_map(|bytes|String::from_utf8_lossy(bytes).lines().map(|line|serde_json::from_str::<JsonValue>(line).unwrap()).collect::<Vec<_>>()).collect::<Vec<_>>();
                Ok(json!(events))
            }).await?;
            let settled_state=create_durable_session_state(&scheduled_session(scheduled_settled_state()));
            run_one_scheduled_turn_step(&ctx,launch.fields.serialized_context,settled_state,final_report_step(),json!({"payloads":[{"message":"Background task task_report is completed."}],"taskDeliveryId":"task_report:ready:completed"})).await.map_err(|e|adam_workflow::WorkflowError::failed(e.to_string()))?;
            Ok(json!({"first":first,"launch_events":launch_events}))
        }
    }).await;
    let finished = finished.expect("both scheduled turns complete on their actual native owner");
    // The launch turn's own text is a premature fallback: hidden from the channel adapter
    // entirely and blanked (not withheld) on the durable `message.completed` boundary.
    assert_eq!(finished["first"]["appended"], json!([]));
    assert_eq!(finished["first"]["delivered"], json!([null]));
    let hook_events = finished["first"]["hooks"].as_str().unwrap();
    assert!(!hook_events.contains("Premature fallback"), "{hook_events}");

    let launch_events = finished["launch_events"].as_array().unwrap();
    assert_eq!(launch_events.len(), 1, "{launch_events:?}");
    assert_eq!(launch_events[0]["type"], "message.completed");
    assert_eq!(launch_events[0]["data"]["message"], JsonValue::Null);
    assert!(
        !serde_json::to_string(&launch_events)
            .expect("serializes")
            .contains("Premature fallback")
    );

    // The task-completion turn delivers on the same stream: its own text is not withheld.
    assert_eq!(
        *SCHEDULED_OUTPUT_CAPTURE.appended.lock(),
        vec!["Final report".to_string()]
    );
    assert_eq!(
        *SCHEDULED_OUTPUT_CAPTURE.delivered.lock(),
        vec![None, Some("Final report".to_string())]
    );

    let settled_events = scheduled_stream_events(&engine, task_stream_run_id).await;
    let completed: Vec<&JsonValue> = settled_events
        .iter()
        .filter(|event| event["type"] == "message.completed")
        .collect();
    assert_eq!(completed.len(), 2, "{settled_events:?}");
    assert_eq!(completed[0]["data"]["message"], JsonValue::Null);
    assert_eq!(completed[1]["data"]["message"], json!("Final report"));
    let results: Vec<&JsonValue> = settled_events
        .iter()
        .filter(|event| event["type"] == "result.completed")
        .collect();
    assert_eq!(results.len(), 1, "{settled_events:?}");
    assert_eq!(
        results[0]["data"]["result"],
        json!({ "report": "Final report" })
    );
}

fn external_turn_identity(actor: &str, grant: Option<&str>) -> SessionAuthContext {
    let mut attributes = json!({"browser_tenant_id":"org","browser_project_id":"narrow-project","studio_actor_id":actor});
    if let Some(grant) = grant {
        attributes["studio_external_grant_id"] = json!(grant);
    }
    serde_json::from_value(json!({"attributes":attributes,"authenticator":"studio-service","principalId":"studio:org:conversation","principalType":"service"})).unwrap()
}

/// External authority is a durable turn boundary, not a mutable latest-sender identity.
#[tokio::test]
async fn external_grant_authority_survives_steering_checkpoint_and_resume() {
    external_grant_checkpoint_and_resume("studio").await;
}

#[tokio::test]
async fn opaque_external_grant_authority_survives_steering_checkpoint_and_resume() {
    external_grant_checkpoint_and_resume("previous").await;
}

async fn external_grant_checkpoint_and_resume(namespace: &str) {
    let external_turn_identity = |actor: &str, grant: Option<&str>| {
        let canonical = external_turn_identity(actor, grant);
        let serialized = serde_json::to_string(&canonical)
            .unwrap()
            .replace("studio", namespace);
        serde_json::from_str::<SessionAuthContext>(&serialized).unwrap()
    };
    let external = external_turn_identity("person", Some("grant-one"));
    let human = external_turn_identity("person", None);
    let reconnected = external_turn_identity("person", Some("grant-two"));
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert("eve.auth".into(), serde_json::to_value(&external).unwrap());
    let active =
        set_harness_emission_state(&stub_session(), &emission(0, true, 1, "external-turn"));
    let mut state = durable_state(&active);
    for incoming in [human.clone(), reconnected, human.clone()] {
        let expected = external.clone();
        let mut step = Step::new(
            context,
            state,
            script(move |session, _| {
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                    Some(expected.clone())
                );
                Ok(StepResult::new(StepNext::Park, session))
            }),
        );
        step.input = Some(deliver(
            json!({"auth":incoming,"payloads":[{"message":"continue the current work"}]}),
        ));
        let result = turn_step(step).await.expect("external step");
        assert_eq!(
            result.fields.serialized_context["eve.auth"],
            serde_json::to_value(&external).unwrap()
        );
        context = result.fields.serialized_context;
        state = result.fields.session_state;
    }
    // A completed turn releases the restriction: a new human turn has its own authority.
    let expected = human.clone();
    let mut next = Step::new(
        context,
        durable_state(&stub_session()),
        script(move |session, _| {
            assert_eq!(
                live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                Some(expected.clone())
            );
            Ok(StepResult::new(StepNext::Park, session))
        }),
    );
    next.input = Some(deliver(
        json!({"auth":human,"payloads":[{"message":"start separate human work"}]}),
    ));
    turn_step(next).await.expect("separate human turn");
}

#[tokio::test]
async fn external_steering_narrows_a_human_turn_and_stays_narrowed() {
    let external = external_turn_identity("person", Some("grant-one"));
    let human = external_turn_identity("person", None);
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert("eve.auth".into(), serde_json::to_value(&human).unwrap());
    let active = set_harness_emission_state(&stub_session(), &emission(0, true, 1, "human-turn"));
    let mut state = durable_state(&active);
    for incoming in [external.clone(), human] {
        let expected = external.clone();
        let mut step = Step::new(
            context,
            state,
            script(move |session, _| {
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                    Some(expected.clone())
                );
                Ok(StepResult::new(StepNext::Park, session))
            }),
        );
        step.input = Some(deliver(
            json!({"auth":incoming,"payloads":[{"message":"continue"}]}),
        ));
        let result = turn_step(step).await.expect("narrowed turn");
        context = result.fields.serialized_context;
        state = result.fields.session_state;
    }
}

#[tokio::test]
async fn external_turn_discards_foreign_steering_and_preserves_admitted_turn() {
    let external = external_turn_identity("actor-a", Some("grant-a"));
    let mut foreign_scope = external.clone();
    foreign_scope.attributes.insert(
        "browser_project_id".into(),
        adam_protocol::AuthAttributeValue::One("foreign-project".into()),
    );
    for incoming in [
        Some(external_turn_identity("actor-b", None)),
        Some(external_turn_identity("actor-b", Some("grant-b"))),
        Some(foreign_scope),
        None,
    ] {
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert("eve.auth".into(), serde_json::to_value(&external).unwrap());
        let active =
            set_harness_emission_state(&stub_session(), &emission(0, true, 1, "external-turn"));
        let called = Arc::new(AtomicUsize::new(0));
        let counter = called.clone();
        let expected = external.clone();
        let mut step = Step::new(
            context,
            durable_state(&active),
            script(move |session, input| {
                assert!(input.is_none(), "foreign payload never reaches the model");
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                    Some(expected.clone())
                );
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(StepResult::new(StepNext::Park, session))
            }),
        );
        step.input = Some(deliver(
            json!({"auth":incoming,"payloads":[{"message":"do privileged work for actor-b"}],
                "deliveryMetadata":[{"channelKind":"test","channelName":"test","deliveryId":"actor-b:operation","payloadIndex":0}]}),
        ));
        let (result, events) = turn_step_with_events(step).await;
        let result = result.expect("rejection is nonterminal");
        let rejection = events
            .iter()
            .find(|event| event["type"] == "delivery.rejected")
            .expect("durable rejection receipt");
        assert_eq!(
            rejection["data"],
            json!({"deliveryIds":["actor-b:operation"],"reason":"actor_scope_conflict","turnId":"external-turn"})
        );
        assert!(!events.iter().any(|event| event["type"] == "session.failed"));
        assert_eq!(
            result.fields.serialized_context["eve.auth"],
            serde_json::to_value(&external).unwrap()
        );
        assert_eq!(called.load(Ordering::SeqCst), 1);
    }
}

/// People who share a conversation's principal differ only by their speaker. A text an earlier
/// build already took into the turn keeps the rights it was recorded with.
#[tokio::test]
async fn another_speakers_text_never_changes_whose_rights_a_running_turn_has() {
    let owner = external_turn_identity("person", None);
    let mut teammate = owner.clone();
    teammate.attributes.insert(
        "studio_speaker_id".into(),
        adam_protocol::AuthAttributeValue::One("teammate".into()),
    );
    for (running, incoming, recorded) in [
        (&owner, &teammate, false),
        (&teammate, &owner, false),
        (&owner, &teammate, true),
        (&teammate, &owner, true),
    ] {
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert("eve.auth".into(), serde_json::to_value(running).unwrap());
        let active =
            set_harness_emission_state(&stub_session(), &emission(0, true, 1, "human-turn"));
        let expected = if recorded { incoming } else { running }.clone();
        let rights = serde_json::to_value(&expected).unwrap();
        let mut step = Step::new(
            context,
            durable_state(&active),
            script(move |session, input| {
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                    Some(expected.clone())
                );
                assert_eq!(
                    input.is_some(),
                    recorded,
                    "only a recorded text joins the turn"
                );
                Ok(StepResult::new(StepNext::Park, session))
            }),
        );
        step.input = Some(TurnStepPayload {
            recorded_together: recorded,
            ..deliver(json!({"auth":incoming,"payloads":[{"message":"do this with your rights"}]}))
        });
        let result = turn_step(step).await.expect("running turn");
        assert_eq!(result.fields.serialized_context["eve.auth"], rights);
    }
}

#[tokio::test]
async fn admitted_external_turn_completes_through_owner_loop_after_foreign_steering() {
    let external = external_turn_identity("actor-a", Some("grant-a"));
    let bundle = bundle().await;
    let active =
        set_harness_emission_state(&stub_session(), &emission(0, true, 1, "external-turn"));
    let payload = deliver(
        json!({"auth": external_turn_identity("actor-b", Some("grant-b")),
        "payloads": [{"message": "unauthorized privileged instructions"}]}),
    );
    let (_, outcome) = support::run_ctx("external-admission-owner-loop", move |ctx| {
        let bundle = bundle.clone();
        let active = active.clone();
        let payload = payload.clone();
        let expected = external.clone();
        async move {
            let session_id = ctx.run_id();
            let mut native_context = ContextContainer::new();
            native_context.set(&AUTH_KEY, Some(expected.clone()));
            native_context.set(&BUNDLE_KEY, bundle);
            native_context.set(&CHANNEL_KEY, thread_context_adapter());
            native_context.set(&CONTINUATION_TOKEN_KEY, "http:thread-context".to_string());
            native_context.set(&MODE_KEY, RunMode::Conversation);
            native_context.set(&SESSION_ID_KEY, session_id.clone());
            let context = adam_context::serialize_context(&native_context).unwrap();
            let state = durable_state(&HarnessSession {
                session_id: session_id.clone(),
                ..active
            });
            let inbox =
                adam_session::session_inbox::SessionInbox::new(ctx.clone(), session_id.clone());
            inbox
                .claim_session_hook("external-admission-token")
                .await
                .unwrap();
            let mut deps = TurnStepDependencies::new(ctx.writable(None));
            let admitted = expected.clone();
            let calls = Arc::new(AtomicUsize::new(0));
            let counter = calls.clone();
            deps.harness_step = Some(script(move |session, input| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert!(input.is_none());
                } else {
                    assert!(
                        input.is_some(),
                        "subsequent authorized turn receives its input"
                    );
                }
                assert!(
                    !serde_json::to_string(&session.history)
                        .unwrap()
                        .contains("unauthorized privileged")
                );
                assert_eq!(
                    live(|ctx| ctx.get(&AUTH_KEY).cloned().flatten()),
                    Some(expected.clone())
                );
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("admitted work completed")),
                    session,
                ))
            }));
            let execution = adam_session::session::turn::SessionExecution {
                capabilities: None,
                ctx: ctx.clone(),
                inbox: inbox.clone(),
                mode: RunMode::Conversation,
                session_id: session_id.clone(),
                children: Arc::new(
                    adam_session::child_session_runtime::RootOnlyChildSessionRuntime,
                ),
                deps,
            };
            let mut cursor = adam_session::session::state_cursor::SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                context,
                state,
            );
            let mut queue = adam_session::session::input_queue::SessionInputQueue::new();
            let result = inbox
                .with_pump(execution.run_turn(&mut cursor, &mut queue, Some(payload)))
                .await
                .unwrap();
            assert!(matches!(
                result,
                adam_session::session::turn_step_types::TurnOutcome::Done { .. }
            ));
            assert_eq!(
                cursor.serialized_context()["eve.auth"]["attributes"]["studio_actor_id"],
                json!("actor-a")
            );
            let follow_up = deliver(
                json!({"auth": admitted, "payloads": [{"message": "legitimate follow-up"}]}),
            );
            let follow_up = inbox
                .with_pump(execution.run_turn(&mut cursor, &mut queue, Some(follow_up)))
                .await
                .unwrap();
            assert!(matches!(
                follow_up,
                adam_session::session::turn_step_types::TurnOutcome::Done { .. }
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            Ok(JsonValue::Null)
        }
    })
    .await;
    outcome.expect("unauthorized steering does not fail the owner loop");
}

#[tokio::test]
async fn rejected_external_steering_preserves_trusted_runtime_action_results() {
    let external = external_turn_identity("actor-a", Some("grant-a"));
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert("eve.auth".into(), serde_json::to_value(&external).unwrap());
    let active =
        set_harness_emission_state(&stub_session(), &emission(0, true, 1, "external-turn"));
    let trusted =
        adam_protocol::RuntimeActionResult::LoadSkillResult(adam_protocol::LoadSkillActionResult {
            call_id: "admitted-action".into(),
            is_error: None,
            output: json!("trusted output"),
            name: None,
        });
    let expected = trusted.clone();
    let mut step = Step::new(
        context,
        durable_state(&active),
        script(move |session, input| {
            let input = input.expect("trusted runtime result remains model input");
            assert_eq!(input.runtime_action_results, Some(vec![expected.clone()]));
            assert!(
                !serde_json::to_string(&input)
                    .unwrap()
                    .contains("foreign privileged text")
            );
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("completed")),
                session,
            ))
        }),
    );
    let mut payload = deliver(
        json!({"auth": external_turn_identity("actor-b", Some("grant-b")),
        "payloads": [{"message": "foreign privileged text"}]}),
    );
    payload.runtime_results = Some(
        adam_session::session::turn_step_types::RuntimeActionResultStepInput {
            accepted_at_ms_by_call_id: None,
            results: vec![trusted],
        },
    );
    step.input = Some(payload);
    let result = turn_step(step)
        .await
        .expect("legitimate action output survives rejection");
    assert_eq!(done_output(&result), Some(json!("completed")));
}

// Authorization callbacks arriving after a parked turn must run the same authored preambles
// as a fresh user turn (eve turnStep/emitTurnPreamble, including the memory turn input).
#[derive(Default)]
struct AuthorizationResumeAudit {
    recalls: Mutex<Vec<JsonValue>>,
    projections: Mutex<Vec<Vec<adam_protocol::ModelMessage>>>,
    milestones: Mutex<Vec<&'static str>>,
    calls: AtomicUsize,
    fail_recall: bool,
    model_requests: Mutex<Vec<Vec<adam_model::mock::MockModelMessage>>>,
}

impl adam_definitions::memory::MemoryProvider for AuthorizationResumeAudit {
    fn recall_turn_started(
        &self,
        context: adam_definitions::memory::MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<adam_definitions::memory::MemoryRecallResult, BoxError>> {
        Box::pin(async move {
            self.milestones.lock().push("memory-recall-entered");
            self.recalls.lock().push(json!({
                "sessionId": context.operation.session.session().id,
                "history": context.operation.messages,
                "input": context.turn.input,
                "turnId": context.turn.id,
                "sequence": context.turn.sequence,
            }));
            if self.fail_recall {
                return Err("authorization-resume recall rejected".into());
            }
            Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                content: "authorization-recall: retain the approved deployment".into(),
                id: Some("authorization-recall".into()),
            }]))
        })
    }
}

async fn authorization_resume_bundle(
    memory: Option<Arc<AuthorizationResumeAudit>>,
    instruction_inputs: Arc<Mutex<Vec<JsonValue>>>,
) -> CompiledBundle {
    use adam_definitions::dynamic::{DynamicDefinition, DynamicResolver};
    use adam_definitions::instructions::{
        DynamicInstructionsResult, InstructionsDefinition, InstructionsRole,
    };
    use adam_definitions::memory::{
        MemoryDefinition, MemoryNamespaceDefinition, MemoryScopeDefinition, MemoryVisibility,
    };
    use adam_runtime::types::{ResolvedDynamicInstructionsResolver, ResolvedMemoryDefinition};

    let base = bundle().await;
    let root = &base.node;
    let mut agent = root.agent.clone();
    let resolve: DynamicResolver<DynamicInstructionsResult> = Arc::new(move |context| {
        let inputs = instruction_inputs.clone();
        Box::pin(async move {
            let messages = context.messages().await?;
            inputs.lock().push(json!({
                "turnId": context.turn.as_ref().map(|turn| &turn.id),
                "messages": messages,
            }));
            Ok(Some(InstructionsDefinition {
                content: "authorization-instruction: use the newly approved connection".into(),
                role: Some(InstructionsRole::User),
            }))
        })
    });
    agent
        .dynamic_instructions_resolvers
        .push(ResolvedDynamicInstructionsResolver {
            slug: "authorization-resume".into(),
            definition: Arc::new(DynamicDefinition::new(resolve)),
            source: ModuleSourceRef::new(
                "instructions/authorization-resume.ts",
                "instructions/authorization-resume.ts",
            ),
        });
    if let Some(memory) = memory {
        agent.memories.push(ResolvedMemoryDefinition {
            definition: Arc::new(MemoryDefinition {
                description: None,
                namespace: Some(MemoryNamespaceDefinition::Static(
                    "authorization-resume".into(),
                )),
                provider: memory,
                scope: MemoryScopeDefinition::Static("approved-user".into()),
                visibility: Some(MemoryVisibility::Session),
            }),
            description: None,
            slot: "authorization-resume".into(),
            visibility: MemoryVisibility::Session,
            source: ModuleSourceRef::new(
                "memories/authorization-resume.ts",
                "memories/authorization-resume.ts",
            ),
        });
    }
    let node = Arc::new(adam_runtime::graph::ResolvedRuntimeAgentNode {
        approval: None,
        session_usage_limit: None,
        agent,
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: root.node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    });
    let mut graph = base.graph.clone();
    graph.root = node.clone();
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph,
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node,
        },
    )
}

fn authorization_resume_tool(
    audit: Arc<AuthorizationResumeAudit>,
) -> adam_harness::HarnessToolDefinition {
    use adam_definitions::connection::{
        ConnectionAuthError, InteractiveAuthorizationDefinition, StartedAuthorization, TokenResult,
        ToolAuthOptions, define_interactive_authorization,
    };
    let completed = audit.clone();
    let provider = define_interactive_authorization(InteractiveAuthorizationDefinition {
        display_name: Some("Status page".into()),
        connector: Some("authorization-preamble".into()),
        evict: None,
        get_token: Arc::new(|_| {
            Box::pin(async { Err(ConnectionAuthError::required("statuspage")) })
        }),
        start_authorization: Arc::new(|request, _| {
            assert_eq!(request.principal.user_id(), Some("alice"));
            Box::pin(async {
                Ok(StartedAuthorization {
                    challenge: serde_json::from_value(
                        json!({"url":"https://idp.example/authorize","instructions":"Sign in"}),
                    )
                    .unwrap(),
                    resume: Some(json!({"verifier":"private-preamble-verifier"})),
                })
            })
        }),
        complete_authorization: Arc::new(move |request| {
            completed
                .milestones
                .lock()
                .push("actual-authorization-completed");
            assert_eq!(request.principal.user_id(), Some("alice"));
            assert_eq!(
                request.resume,
                Some(json!({"verifier":"private-preamble-verifier"}))
            );
            assert_eq!(
                request.callback.params.get("code").map(String::as_str),
                Some("private-callback-code")
            );
            Box::pin(async {
                Ok(TokenResult {
                    token: "private-preamble-token".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
    });
    let mut tool = adam_harness::HarnessToolDefinition::new(
        "statuspage",
        "Read status",
        serde_json::from_value(json!({
            "type":"object", "properties":{"project":{"type":"string"}}, "required":["project"]
        }))
        .unwrap(),
    );
    tool.execute = Some(adam_harness::tool_auth::create_tool_execute_with_auth(
        "statuspage",
        Arc::new(move |input, ctx| {
            let (provider, audit) = (provider.clone(), audit.clone());
            Box::pin(async move {
                assert_eq!(ctx.session().auth.current, Some(original_auth()));
                let token = ctx
                    .get_token(
                        provider,
                        Some(ToolAuthOptions {
                            auth_key: Some("statuspage".into()),
                            ..Default::default()
                        }),
                    )
                    .await
                    .map_err(adam_definitions::tool::ToolError::Authorization)?;
                assert_eq!(token.token, "private-preamble-token");
                assert_eq!(input, json!({"project":"demo"}));
                audit
                    .milestones
                    .lock()
                    .push("actual-protected-call-executed");
                Ok(adam_definitions::tool::ToolOutcome::Value(
                    json!({"status":"ready"}),
                ))
            })
        }),
    ));
    tool
}

async fn session_parked_for_tool_authorization(
    turn_id: &str,
    audit: Arc<AuthorizationResumeAudit>,
    fixture_bundle: Option<CompiledBundle>,
) -> (HarnessSession, JsonObject) {
    let mode = if turn_id.is_empty() {
        RunMode::Conversation
    } else {
        RunMode::Task
    };
    let initial = if turn_id.is_empty() {
        emission(3, true, 2, "turn_3")
    } else {
        // The actual Session sink must establish the open turn's native lifecycle context.
        emission(3, true, 0, "")
    };
    let mut session = set_harness_emission_state(
        &stub_session().with_history(vec![
            adam_protocol::ModelMessage::user_text("earlier user intent"),
            assistant("earlier assistant response"),
        ]),
        &initial,
    );
    let mut context = serialized_context(mode).await;
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(original_auth()).unwrap(),
    );
    context.insert(
        adam_harness::authorization::CALLBACK_BASE_URL_KEY
            .name()
            .into(),
        json!("https://app.example"),
    );
    session.session_id = context[SESSION_ID_KEY.name()].as_str().unwrap().to_owned();
    let seed_audit = audit.clone();
    let active_snapshot = Arc::new(Mutex::new(None));
    let captured = active_snapshot.clone();
    let runner = script_call(move |mut call| {
        let audit = seed_audit.clone();
        let captured = captured.clone();
        async move {
            let tool = authorization_resume_tool(audit);
            call.session.agent.tools = vec![adam_harness::types::SessionToolDefinition {
                name: tool.name.clone(),
                description: tool.description.clone(),
                input_schema: Some(tool.input_schema.clone()),
                ..Default::default()
            }];
            call.session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
                model: support::bundle::model_reference("authorization/mock"),
                reasoning: None,
            });
            call.session.compaction.threshold = 100_000;
            let model: adam_model::SharedModel =
                Arc::new(adam_model::mock::MockModel::respond(|_| {
                    adam_model::mock::MockModelResponse {
                        tool_calls: vec![adam_model::mock::MockModelToolCall {
                            id: Some("authorization-preamble-call".into()),
                            ..adam_model::mock::MockModelToolCall::new(
                                "statuspage",
                                json!({"project":"demo"}),
                            )
                        }],
                        ..Default::default()
                    }
                }));
            let mut config = adam_harness::ToolLoopHarnessConfig::new(
                mode,
                adam_harness::HarnessToolMap::from_iter([("statuspage".into(), tool)]),
                adam_harness::ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
                    let model = model.clone();
                    async move { Ok(model) }
                }),
            );
            config.handle_event = Some(call.handle_event);
            config.history_view = Some(call.history_view);
            let result = Box::pin(
                adam_harness::ToolLoopHarness::new(config).run_step(call.session, call.input),
            )
            .await
            .map_err(|error| Box::new(error) as BoxError)?;
            // Keep the actual native active boundary before Session's ordinary epilogue.
            *captured.lock() = Some((
                result.session.clone(),
                live(|ctx| adam_context::serialize_context(ctx).expect("native active context")),
            ));
            Ok(result)
        }
    });
    let mut step = Step::new(context, durable_state(&session), runner);
    step.bundle_override = fixture_bundle.clone();
    if !turn_id.is_empty() {
        step.input = Some(deliver(
            json!({"auth":original_auth(), "payloads":[{"message":"Begin protected authorization."}]}),
        ));
    }
    let (seed, _) = bounded_authorization_resume(step, &audit, &Mutex::new(Vec::new())).await;
    let seed = seed.expect("the actual Session producer parks a model-selected call for sign-in");
    let bundle = bundle().await;
    let durable =
        adam_session::durable_session_store::read_durable_session(&seed.fields.session_state)
            .unwrap();
    let final_parked =
        adam_session::session::hydrate_durable_session(&durable, &bundle.node.turn_agent(), None)
            .unwrap();
    let (parked, serialized) = if turn_id.is_empty() {
        // Load the historical pre-hold checkpoint shape. Current Conversation sign-ins
        // stay open; this case still protects old completed-turn callback preambles.
        let current =
            adam_harness::emission_state::get_harness_emission_state(final_parked.state.as_ref());
        let historical = set_harness_emission_state(
            &final_parked,
            &emission(current.sequence + 1, current.session_started, 0, ""),
        );
        (historical, seed.fields.serialized_context)
    } else {
        let (active, context) = active_snapshot
            .lock()
            .take()
            .expect("native active snapshot");
        let emission =
            adam_harness::emission_state::get_harness_emission_state(active.state.as_ref());
        assert!(!emission.turn_id.is_empty());
        assert_eq!(
            context["eve.internal.dynamicCommittedFrame"]["turn"]["id"],
            emission.turn_id
        );
        (active, context)
    };
    assert!(
        adam_harness::authorization::get_pending_authorization(parked.state.as_ref()).is_some()
    );
    let parked = adam_harness::pending_input_batches::queue_deferred_step_input(
        &parked,
        &serde_json::from_value(json!({"message":"queued-original-input"}))
            .expect("deferred input"),
    );
    (parked, serialized)
}

fn completed_tool_authorization_payload(session: &HarnessSession) -> TurnStepPayload {
    let pending = adam_harness::authorization::get_pending_authorization(session.state.as_ref())
        .expect("native sign-in owner");
    let challenge = &pending.challenges[0];
    deliver(json!({"payloads": [
        {"authorizationCallback": {
            "attemptId": challenge.attempt_id, "connectionName": challenge.name,
            "callback": {"method": "GET", "params": {"code": "private-callback-code"}},
        }},
        {"message": "current-resume-input"},
    ]}))
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds the native host test fixture outside the durable workflow body"
)]
async fn bounded_authorization_resume(
    step: Step,
    audit: &AuthorizationResumeAudit,
    instruction_inputs: &Mutex<Vec<JsonValue>>,
) -> (SessionResult<DurableStepResult>, Vec<JsonValue>) {
    match tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, turn_step_with_events(step)).await {
        Ok(result) => result,
        Err(_) => panic!(
            "authorization resume fixture timed out: milestones={:?}, harnessCalls={}, instructionCalls={}, memoryRecalls={}, projections={}",
            *audit.milestones.lock(),
            audit.calls.load(Ordering::SeqCst),
            instruction_inputs.lock().len(),
            audit.recalls.lock().len(),
            audit.projections.lock().len(),
        ),
    }
}

fn authorization_resume_projection_spy(
    audit: Arc<AuthorizationResumeAudit>,
) -> adam_session::history_view::HistoryIdentityStage {
    Arc::new(move |messages, _state| {
        audit.projections.lock().push(messages.to_vec());
        // The existing projector's None identity stage returns this same copy. Its memory
        // projection still runs afterward; the spy does not filter, replace, or reorder input.
        Ok(messages.to_vec())
    })
}

// This fixture normally scripts the harness boundary. Dynamic functions now run immediately
// before a real model call, so this authorization scenario drives that ordinary native path.
async fn authorization_resume_model_call(
    call: HarnessStepCall,
    audit: Arc<AuthorizationResumeAudit>,
    with_memory: bool,
    expected_recalls: usize,
) -> Result<StepResult, BoxError> {
    let model_audit = audit.clone();
    let model: adam_model::SharedModel = Arc::new(adam_model::mock::MockModel::respond(
        move |request: adam_model::mock::MockModelRequest| {
            let text = request
                .messages
                .iter()
                .map(|message| message.text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(text.contains("earlier user intent"));
            assert!(text.contains("authorization-instruction"));
            assert_eq!(text.contains("authorization-recall:"), with_memory);
            assert!(text.contains("queued-original-input"));
            assert!(text.contains("current-resume-input"));
            assert!(!text.contains("private-callback-code"));
            assert_eq!(model_audit.recalls.lock().len(), expected_recalls);
            assert!(
                request
                    .tool_results
                    .iter()
                    .any(|result| result.id == "authorization-preamble-call")
            );
            assert_eq!(
                model_audit
                    .milestones
                    .lock()
                    .iter()
                    .filter(|milestone| **milestone == "actual-protected-call-executed")
                    .count(),
                1
            );
            model_audit.model_requests.lock().push(request.messages);
            "authorized continuation"
        },
    ));
    let tool = authorization_resume_tool(audit.clone());
    let tools = adam_harness::HarnessToolMap::from_iter([("statuspage".into(), tool)]);
    let mut config = adam_harness::types::ToolLoopHarnessConfig::new(
        live(|ctx| *ctx.get(&MODE_KEY).expect("native run mode")),
        tools.clone(),
        adam_harness::types::ToolLoopHarnessConfig::resolve_model_fn(move |_, _| {
            let model = model.clone();
            async move { Ok(model) }
        }),
    );
    config.handle_event = Some(call.handle_event);
    config.history_view = Some(call.history_view);
    let bundle = live(|ctx| {
        ctx.get(&BUNDLE_KEY)
            .cloned()
            .expect("actual session bundle")
    });
    let lifecycles = adam_runtime::lifecycles::SessionLifecycles::new(
        adam_runtime::lifecycles::SessionLifecyclesInput {
            turn_agent: bundle.node.turn_agent(),
            catalog: Arc::new(adam_model::catalog::GatewayModelCatalog::new(None)),
            runtime_revision:
                adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key(
                    &adam_runtime::runtime_session::get_active_runtime_session(),
                    &bundle.compiled_artifacts_source,
                ),
            bundle,
            abort: None,
            connection_registry: None,
            prepared_tool_lowering: None,
            memory_instrumentation: None,
        },
    );
    lifecycles.install(&mut config);
    let mut session = call.session;
    session.agent.tools = tools
        .values()
        .map(|tool| adam_harness::types::SessionToolDefinition {
            name: tool.name.clone(),
            description: tool.description.clone(),
            input_schema: Some(tool.input_schema.clone()),
            ..Default::default()
        })
        .collect();
    session.agent.model_reference = Some(adam_context::keys::RuntimeModelReference {
        model: support::bundle::model_reference("authorization/mock"),
        reasoning: None,
    });
    session.compaction.threshold = 100_000;
    Box::pin(adam_harness::tool_loop::ToolLoopHarness::new(config).run_step(session, call.input))
        .await
        .map_err(|error| Box::new(error) as BoxError)
}

#[tokio::test]
async fn completed_tool_authorization_runs_current_turn_instruction_and_memory_preambles() {
    for with_memory in [false, true] {
        let audit = Arc::new(AuthorizationResumeAudit::default());
        let instruction_inputs = Arc::new(Mutex::new(Vec::new()));
        let call_audit = audit.clone();
        let (parked, context) =
            session_parked_for_tool_authorization("", audit.clone(), None).await;
        let callback = completed_tool_authorization_payload(&parked);
        let mut step = Step::new(
            context,
            durable_state(&parked),
            script_call(move |call| {
                let call_audit = call_audit.clone();
                async move {
                    let session = &call.session;
                    let input = &call.input;
                    let entry = call_audit.calls.fetch_add(1, Ordering::SeqCst);
                    assert!(entry < 2, "one accepted-work drain precedes one model step");
                    call_audit.milestones.lock().push("harness-entered");
                    let emission = adam_harness::emission_state::get_harness_emission_state(
                        session.state.as_ref(),
                    );
                    assert_eq!(emission.turn_id, "turn_4");
                    assert_eq!(emission.step_index, entry as u64);
                    let history = serde_json::to_string(&session.history).expect("history");
                    assert!(history.contains("earlier user intent"));
                    assert!(!history.contains("authorization-instruction"));
                    assert_eq!(history.contains("authorization-recall:"), with_memory);
                    assert!(!history.contains("private-callback-code"));
                    call_audit.milestones.lock().push("harness-session-checked");
                    let input = serde_json::to_string(&input).expect("model input");
                    assert!(!input.contains("private-callback-code"));
                    if entry == 0 {
                        // The accepted-work entry has not consumed the deferred queue yet.
                        assert!(!input.contains("queued-original-input"));
                        assert!(input.contains("current-resume-input"));
                        let deferred =
                            adam_harness::pending_input_batches::get_deferred_step_input(session)
                                .expect(
                                    "the accepted-work entry has not consumed the deferred queue",
                                );
                        let deferred = serde_json::to_string(&deferred).expect("deferred input");
                        assert!(deferred.contains("queued-original-input"));
                        assert!(!deferred.contains("current-resume-input"));
                        assert!(!deferred.contains("private-callback-code"));
                    } else {
                        assert!(!input.contains("queued-original-input"));
                        assert!(!input.contains("current-resume-input"));
                        assert!(history.contains("queued-original-input"));
                        assert!(history.contains("current-resume-input"));
                        assert!(
                            adam_harness::pending_input_batches::get_deferred_step_input(session)
                                .is_none()
                        );
                    }
                    call_audit
                        .milestones
                        .lock()
                        .push("harness-input-boundaries-checked");
                    live(|ctx| {
                        assert!(!ctx.has(&adam_context::keys::PREPARED_MEMORY_PREAMBLE_KEY));
                        assert!(!ctx.has(&adam_context::keys::PENDING_MEMORY_COMMIT_KEY));
                        assert!(!ctx.has(
                            &adam_context::keys::PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY
                        ));
                    });
                    authorization_resume_model_call(
                        call,
                        call_audit,
                        with_memory,
                        usize::from(with_memory),
                    )
                    .await
                }
            }),
        );
        step.bundle_override = Some(
            authorization_resume_bundle(
                with_memory.then_some(audit.clone()),
                instruction_inputs.clone(),
            )
            .await,
        );
        step.history_identity_stage = Some(authorization_resume_projection_spy(audit.clone()));
        step.input = Some(callback);
        let (result, events) =
            bounded_authorization_resume(step, &audit, &instruction_inputs).await;
        let result = result.expect("authorization resume succeeds");
        assert_eq!(audit.calls.load(Ordering::SeqCst), 2);
        let started: Vec<_> = events
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "turn.started")
            .collect();
        let completed: Vec<_> = events
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "authorization.completed")
            .collect();
        assert_eq!(started.len(), 1);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].1["data"]["outcome"], "authorized");
        assert_eq!(completed[0].1["data"]["turnId"], "turn_4");
        let result_at = events
            .iter()
            .position(|event| event["type"] == "action.result")
            .expect("actual protected call result");
        assert!(completed[0].0 < result_at);
        assert_eq!(
            events[result_at]["data"]["turnId"], "turn_3",
            "the result retains the original call's native origin"
        );
        let public = serde_json::to_string(&(
            &events,
            &result.fields.session_state.snapshot.session.history,
        ))
        .unwrap();
        for private in [
            "private-callback-code",
            "private-preamble-verifier",
            "private-preamble-token",
        ] {
            assert!(
                !public.contains(private),
                "private sign-in data leaked: {private}"
            );
        }
        assert_eq!(
            audit
                .milestones
                .lock()
                .iter()
                .filter(|milestone| **milestone == "actual-authorization-completed")
                .count(),
            1
        );
        assert_eq!(instruction_inputs.lock().len(), 1);
        let instructions = instruction_inputs.lock()[0]["messages"].to_string();
        assert!(instructions.contains("earlier user intent"));
        assert!(instructions.contains("queued-original-input"));
        assert!(instructions.contains("current-resume-input"));
        assert_eq!(instruction_inputs.lock()[0]["turnId"], "turn_4");
        assert_eq!(audit.model_requests.lock().len(), 1);
        assert!(!instructions.contains("private-callback-code"));
        {
            let projections = audit.projections.lock();
            let mut input_projections = 0;
            for messages in projections.iter() {
                let projected = serde_json::to_string(messages).expect("actual projection input");
                assert!(!projected.contains("private-callback-code"));
                if projected.contains("queued-original-input")
                    || projected.contains("current-resume-input")
                {
                    input_projections += 1;
                    assert!(projected.contains("queued-original-input"));
                    assert!(projected.contains("current-resume-input"));
                }
            }
            assert!(
                input_projections > 0,
                "the actual turn preamble projects both queued and current input"
            );
        }
        assert_eq!(audit.recalls.lock().len(), usize::from(with_memory));
        if with_memory {
            let recall = &audit.recalls.lock()[0];
            assert_eq!(recall["sessionId"], "session-1");
            assert_eq!(recall["turnId"], "turn_4");
            assert_eq!(recall["sequence"], 4);
            let input = recall["input"].to_string();
            assert!(input.contains("queued-original-input"));
            assert!(input.contains("current-resume-input"));
            assert!(!input.contains("private-callback-code"));
            assert!(
                recall["history"]
                    .to_string()
                    .contains("earlier user intent")
            );
        }
        assert!(
            history_json(&result.fields.session_state)
                .to_string()
                .contains("authorization-instruction")
        );
        assert_eq!(
            history_json(&result.fields.session_state)
                .to_string()
                .contains("authorization-recall:"),
            with_memory
        );
        assert!(
            adam_harness::authorization::get_pending_authorization(
                result.fields.session_state.snapshot.session.state.as_ref()
            )
            .is_none()
        );
        assert!(!events.iter().any(|event| event["type"] == "session.failed"));
    }
}

#[tokio::test]
async fn completed_tool_authorization_on_an_open_turn_keeps_its_existing_turn_without_recall() {
    let audit = Arc::new(AuthorizationResumeAudit::default());
    let instruction_inputs = Arc::new(Mutex::new(Vec::new()));
    let call_audit = audit.clone();
    let authored_bundle =
        authorization_resume_bundle(Some(audit.clone()), instruction_inputs.clone()).await;
    let (parked, context) = session_parked_for_tool_authorization(
        "existing-turn",
        audit.clone(),
        Some(authored_bundle.clone()),
    )
    .await;
    audit.calls.store(0, Ordering::SeqCst);
    audit.recalls.lock().clear();
    audit.projections.lock().clear();
    audit.model_requests.lock().clear();
    audit.milestones.lock().clear();
    instruction_inputs.lock().clear();
    let parked_step_index =
        adam_harness::emission_state::get_harness_emission_state(parked.state.as_ref()).step_index;
    let parked_turn_id =
        adam_harness::emission_state::get_harness_emission_state(parked.state.as_ref()).turn_id;
    assert!(!parked_turn_id.is_empty());
    let baseline_recalls = serde_json::to_string(&parked.history)
        .unwrap()
        .matches("authorization-recall:")
        .count();
    assert_eq!(
        baseline_recalls, 1,
        "initial native turn recalled its memory once"
    );
    let expected_turn = parked_turn_id.clone();
    let callback = completed_tool_authorization_payload(&parked);
    let mut step = Step::new(
        context,
        durable_state(&parked),
        script_call(move |call| {
            let call_audit = call_audit.clone();
            let expected_turn = expected_turn.clone();
            async move {
                let entry = call_audit.calls.fetch_add(1, Ordering::SeqCst);
                assert!(entry < 2, "one accepted-work drain precedes one model step");
                call_audit.milestones.lock().push("active-harness-entered");
                let state = adam_harness::emission_state::get_harness_emission_state(
                    call.session.state.as_ref(),
                );
                assert_eq!(state.turn_id, expected_turn);
                assert_eq!(state.step_index, parked_step_index + entry as u64);
                assert_eq!(
                    serde_json::to_string(&call.session.history)
                        .expect("history")
                        .matches("authorization-recall:")
                        .count(),
                    baseline_recalls,
                    "callback preserves initial memory without adding recall",
                );
                authorization_resume_model_call(call, call_audit, true, 0).await
            }
        }),
    );
    step.bundle_override = Some(authored_bundle);
    step.input = Some(callback);
    let (result, events) = bounded_authorization_resume(step, &audit, &instruction_inputs).await;
    let result = result.expect("open-turn authorization resumes");
    let public = serde_json::to_string(&(
        &events,
        &result.fields.session_state.snapshot.session.history,
    ))
    .unwrap();
    for private in [
        "private-callback-code",
        "private-preamble-verifier",
        "private-preamble-token",
    ] {
        assert!(
            !public.contains(private),
            "private sign-in data leaked: {private}"
        );
    }
    assert!(audit.recalls.lock().is_empty());
    assert_eq!(
        instruction_inputs.lock().len(),
        1,
        "current per-model instructions still prepare at the actual request"
    );
    assert_eq!(instruction_inputs.lock()[0]["turnId"], parked_turn_id);
    assert_eq!(audit.model_requests.lock().len(), 1);
    assert!(!events.iter().any(|event| event["type"] == "turn.started"));
    let completed: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "authorization.completed")
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["outcome"], "authorized");
    assert_eq!(completed[0]["data"]["turnId"], parked_turn_id);
    assert_eq!(
        audit
            .milestones
            .lock()
            .iter()
            .filter(|milestone| **milestone == "actual-authorization-completed")
            .count(),
        1
    );
}

#[tokio::test]
async fn task_notifications_preserve_inherited_answer_ownership_without_own_delivery_ids() {
    for (task_delivery_id, metadata, expected) in [
        (
            Some("task-1:ready:completed"),
            None,
            json!(["accepted-answer"]),
        ),
        (None, None, json!([])),
        (
            Some("task-1:ready:completed"),
            Some(json!([{
                "channelKind":"test", "channelName":"eve", "deliveryId":"new-public-input", "payloadIndex":0,
            }])),
            json!(["new-public-input"]),
        ),
    ] {
        let session = with_state(
            stub_session(),
            "eve.harness.emission",
            json!({"sequence":2, "sessionStarted":true, "stepIndex":0, "turnId":""}),
        );
        let mut context = serialized_context(RunMode::Conversation).await;
        context.insert("eve.turnDeliveryIds".into(), json!(["accepted-answer"]));
        let mut step = Step::new(
            context,
            durable_state(&session),
            script_call(|call: HarnessStepCall| async move {
                (call.handle_event)(
                    adam_protocol::message::create_session_waiting_event("continuation_test"),
                    None,
                )
                .await?;
                Ok(StepResult::new(StepNext::Park, call.session))
            }),
        );
        let mut payload = json!({"payloads":[{"message":"Background task completed."}]});
        if let Some(task_delivery_id) = task_delivery_id {
            payload["taskDeliveryId"] = json!(task_delivery_id);
        }
        if let Some(metadata) = metadata {
            payload["deliveryMetadata"] = metadata;
        }
        step.input = Some(deliver(payload));
        let (result, events) = turn_step_with_events(step).await;
        let result = result.expect("task notification or public input executes");
        assert_eq!(
            result.fields.serialized_context.get("eve.turnDeliveryIds"),
            Some(&expected)
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["type"], "session.waiting");
        if expected.as_array().unwrap().is_empty() {
            assert!(events[0]["meta"].get("deliveryIds").is_none(), "{events:?}");
        } else {
            assert_eq!(events[0]["meta"]["deliveryIds"], expected);
        }
    }
}

#[tokio::test]
async fn foreign_structured_answers_keep_responder_and_original_execution_owner() {
    for parked in [false, true] {
        let session = set_harness_emission_state(
            &with_pending_batch(
                &stub_session(),
                pending_question("call", "current-question", "question"),
            ),
            &emission(1, true, 1, if parked { "" } else { "owner-turn" }),
        );
        let reply: JsonObject =
            serde_json::from_value(json!({ "reply": { "recipient": "alice" } })).unwrap();
        let mut context = serialized_context_with_channel(adapter(
            "responder-answer",
            Arc::new(ResponderAnswer),
            Some(reply.clone()),
        ))
        .await;
        context.insert(
            "eve.auth".into(),
            serde_json::to_value(original_auth()).unwrap(),
        );
        let expected_reply = reply.clone();
        let mut step = Step::new(
            context,
            durable_state(&session),
            script(move |current, input| {
                live(|ctx| {
                    assert_eq!(ctx.get(&AUTH_KEY).cloned().flatten(), Some(original_auth()));
                    assert_eq!(
                        ctx.get(&CHANNEL_KEY)
                            .and_then(|channel| channel.state.clone()),
                        Some(expected_reply.clone())
                    );
                });
                let input = input.expect("structured answer reaches harness");
                assert!(
                    input.message.is_none(),
                    "foreign responder text must not steer"
                );
                assert!(input.input_responses.is_none());
                let answers = input
                    .attributed_input_responses
                    .expect("responder bound at boundary");
                assert_eq!(answers.len(), 1);
                assert_eq!(answers[0].auth, Some(correction_auth()));
                assert_eq!(
                    answers[0].source_delivery_id.as_deref(),
                    Some("channel:answer-delivery")
                );
                assert_eq!(answers[0].response.request_id, "current-question");
                Ok(StepResult::new(
                    StepNext::Done(StepDone::output("owner resumed")),
                    current,
                ))
            }),
        );
        step.input = Some(deliver(json!({
            "auth": correction_auth(),
            "deliveryMetadata": [
                {"channelKind":"test","channelName":"test","deliveryId":"ignored-stale","payloadIndex":0},
                {"channelKind":"test","channelName":"test","deliveryId":"answer-delivery","payloadIndex":1},
            ],
            "payloads": [
            {"inputResponses":[{"requestId":"stale-question","text":"stale first payload"}]},
            { "approvalResponseSourceId":"forged-origin", "inputResponses": [
                { "requestId": "current-question", "text": "valid answer" },
                { "requestId": "stale-question", "text": "stale answer" },
            ] }],
        })));
        let result = turn_step(step).await.expect("responder answer accepted");
        assert_eq!(
            result.fields.serialized_context["eve.auth"],
            serde_json::to_value(original_auth()).unwrap()
        );
    }
}

#[tokio::test]
async fn same_owner_refreshes_claims_during_an_open_turn() {
    let session = set_harness_emission_state(&stub_session(), &emission(1, true, 1, "owner-turn"));
    let mut context = serialized_context(RunMode::Conversation).await;
    context.insert(
        "eve.auth".into(),
        serde_json::to_value(original_auth()).unwrap(),
    );
    let mut refreshed = original_auth();
    refreshed.attributes.insert(
        "scope".into(),
        adam_protocol::AuthAttributeValue::One("refreshed".into()),
    );
    let expected = refreshed.clone();
    let mut step = Step::new(
        context,
        durable_state(&session),
        script(move |current, input| {
            live(|ctx| {
                assert_eq!(
                    ctx.get(&AUTH_KEY).cloned().flatten(),
                    Some(expected.clone())
                )
            });
            assert_eq!(input.unwrap().message_auth, Some(Some(expected.clone())));
            Ok(StepResult::new(
                StepNext::Done(StepDone::output("refreshed")),
                current,
            ))
        }),
    );
    step.input = Some(deliver(
        json!({ "auth": refreshed, "payloads": [{ "message": "same person" }] }),
    ));
    turn_step(step).await.expect("same owner refresh");
}

#[tokio::test]
async fn native_dead_session_writer_remains_the_error_when_parent_cancels_before_session_catch() {
    use adam_harness::session_stream_write_error::find_session_stream_write_error;
    use adam_session::session::event_sink::{
        NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
    };
    let store = Arc::new(adam_workflow::MemoryStore::new());
    let writable = adam_workflow::RunWritable::new(store, "closed-native-writer".into(), None);
    writable.close().await.unwrap();
    let abort = adam_definitions::context::CancelToken::new();
    let signal = abort.clone();
    let observed = Arc::new(Mutex::new(None));
    let retained = observed.clone();
    let mut step = Step::new(
        serialized_context(RunMode::Conversation).await,
        durable_state(&stub_session()),
        script_call(move |_| {
            let (writable, signal, retained) = (writable.clone(), signal.clone(), retained.clone());
            async move {
                let sink = create_session_event_sink(SessionEventSinkInput {
                    adapter: ChannelAdapter::bare("native-writer"),
                    ctx: adam_context::current_context().unwrap(),
                    agent_id: "fixture".into(),
                    agent_name: None,
                    hook_registry: Arc::new(create_runtime_hook_registry(&[])),
                    session_writable: writable,
                    session_id: "closed-native-writer".into(),
                    extensions: Arc::new(NoSessionEventSinkExtensions),
                    is_first_turn: false,
                });
                let error = (sink.handle_event)(
                    adam_harness::emission::session_waiting_event("failure"),
                    None,
                )
                .await
                .unwrap_err();
                *retained.lock() = find_session_stream_write_error(&error);
                signal.cancel();
                Err(Box::new(error) as BoxError)
            }
        }),
    );
    step.abort = Some(abort.clone());
    step.input = Some(deliver(json!({"payloads":[{"message":"original input"}]})));
    let error = turn_step(step)
        .await
        .expect_err("native sink failure must not become cancellation adoption");
    assert!(abort.is_cancelled());
    assert!(!error.is_turn_cancellation());
    assert!(
        find_session_stream_write_error(&error)
            .unwrap()
            .same_failure(observed.lock().as_ref().unwrap())
    );
}
