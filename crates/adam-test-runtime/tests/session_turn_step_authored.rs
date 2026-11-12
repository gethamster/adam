//! `execution/session/turn-step.test.ts` (`describe("turnStep")`): the cases whose mocked bundle
//! carries authored dynamic resolvers or memory providers, or that mock the history projector.
//!
//! The other `turnStep` cases live in `adam-session/tests/session_turn_step.rs` over a hand-built
//! bundle. These need real authored modules, so the bundle here is a [`TestApp`] compiled from
//! memory by [`TestRuntime`], handed to the real [`run_session_step`] as a per-step override
//! (eve's `vi.mocked(getCompiledRuntimeAgentBundle).mockResolvedValue(bundle)`). As in the
//! sibling file only the harness model call is scripted (eve mocks `createExecutionNodeStep`),
//! and eve's `identityHistoryViewProjector` mock is the `history_identity_stage` seam.

#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::keys::{AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, ContextReaderExt as _};
use adam_definitions::dynamic::{DynamicEvent, DynamicResolveContext, DynamicResolver};
use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolOutcome};
use adam_harness::types::{HarnessSession, StepDone, StepInput, StepNext, StepResult};
use adam_protocol::{DeliverPayload, JsonObject, JsonValue, ModelMessage, RunMode};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::history_view::HistoryIdentityStage;
use adam_session::session::turn_step::{
    HarnessStepCall, HarnessStepRunner, TurnStepDependencies, run_session_step,
};
use adam_session::session::turn_step_types::{
    DurableStepAction, DurableStepResult, TurnStepInput, TurnStepPayload,
};
use adam_test_runtime::authored::{
    dynamic_instructions_module, dynamic_tools_module, recall_memory_module,
    with_dynamic_subagent_resolver,
};
use adam_test_runtime::{TestApp, TestRuntime};
use adam_workflow::RunStatus;
use parking_lot::Mutex;
use serde_json::json;

adam_context::context_key!(static THREAD_KEY: String = "test.workflow.thread");

/// What a scripted harness call recorded, read back after the step.
type Observed<T> = Arc<Mutex<Option<T>>>;

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

/// eve's `threadContextAdapter`: prefixes every message with the thread it saw.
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
            let thread = {
                let mut guard = ctx.ctx.lock();
                match guard.get(&THREAD_KEY).cloned() {
                    Some(thread) => thread,
                    None => {
                        guard.set(&THREAD_KEY, "unset".to_string());
                        "unset".to_string()
                    }
                }
            };
            Ok(Some(serde_json::from_value(
                json!({ "message": format!("thread={thread}; user={message}") }),
            )?))
        })
    }
}

/// eve's `projection-failure` adapter: counts its deliver calls.
static PROJECTION_FAILURE_DELIVERS: AtomicUsize = AtomicUsize::new(0);

struct ProjectionFailure;

impl AdapterBehavior for ProjectionFailure {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        _payload: &'a DeliverPayload,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        PROJECTION_FAILURE_DELIVERS.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(Some(serde_json::from_value(
                json!({ "message": "delivered" }),
            )?))
        })
    }
}

fn adapter(kind: &str, behavior: Arc<dyn AdapterBehavior>) -> ChannelAdapter {
    ChannelAdapter {
        kind: kind.into(),
        state: None,
        behavior,
        activity_presentation: None,
    }
}

fn thread_context_adapter() -> ChannelAdapter {
    adapter("thread-context", Arc::new(ThreadContext))
}

fn projection_failure_adapter() -> ChannelAdapter {
    adapter("projection-failure", Arc::new(ProjectionFailure))
}

/// The test adapters join the framework adapter set before any test bundle loads, like eve's
/// stub `adapterRegistry`.
fn register_adapters() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        adam_runtime::compiled_agent_cache::register_framework_adapter(thread_context_adapter());
        adam_runtime::compiled_agent_cache::register_framework_adapter(
            projection_failure_adapter(),
        );
    });
}

/// Boots a test app named after eve's `TestTurnAgent`.
async fn start(app: TestApp) -> TestRuntime {
    register_adapters();
    TestRuntime::start(app).await
}

/// eve's `createStubSession`.
fn stub_session() -> HarnessSession {
    HarnessSession {
        continuation_token: "test-token".into(),
        session_id: "sess-test".into(),
        ..Default::default()
    }
}

fn with_state(session: HarnessSession, key: &str, value: JsonValue) -> HarnessSession {
    let mut state = session.state.clone().unwrap_or_default();
    state.insert(key.into(), value);
    session.with_state(Some(state))
}

/// A resumed session: eve's `"eve.harness.emission"` with `sessionStarted: true`.
fn started(session: HarnessSession) -> HarnessSession {
    with_state(
        session,
        "eve.harness.emission",
        json!({ "sequence": 1, "sessionStarted": true, "stepIndex": 0, "turnId": "" }),
    )
}

fn message(value: JsonValue) -> ModelMessage {
    serde_json::from_value(value).expect("a model message")
}

/// The `{ content, kind, role }` shape eve's assertions compare messages by.
fn shape(messages: &[ModelMessage]) -> Vec<JsonValue> {
    messages
        .iter()
        .map(|message| {
            let value = serde_json::to_value(message).expect("serializes");
            let mut shaped = json!({ "content": value["content"], "role": value["role"] });
            if let Some(kind) = value.get("kind") {
                shaped["kind"] = kind.clone();
            }
            shaped
        })
        .collect()
}

fn content_of(message: &ModelMessage) -> JsonValue {
    serde_json::to_value(message).expect("serializes")["content"].clone()
}

/// eve's per-test serialized context over `bundle`.
fn serialized_context(
    bundle: &CompiledBundle,
    channel: ChannelAdapter,
    continuation_token: &str,
    mode: RunMode,
    extra: &[(&str, JsonValue)],
) -> JsonObject {
    let mut ctx = ContextContainer::new();
    ctx.set(&AUTH_KEY, None);
    ctx.set(&BUNDLE_KEY, bundle.clone());
    ctx.set(&CHANNEL_KEY, channel);
    ctx.set(&CONTINUATION_TOKEN_KEY, continuation_token.to_string());
    ctx.set(&MODE_KEY, mode);
    ctx.set(&SESSION_ID_KEY, "session-1".to_string());
    let mut serialized = adam_context::serialize_context(&ctx).expect("serializes the context");
    for (key, value) in extra {
        serialized.insert((*key).to_string(), value.clone());
    }
    serialized
}

fn deliver(value: JsonValue) -> TurnStepPayload {
    let mut value = value;
    value["kind"] = json!("deliver");
    TurnStepPayload::delivery(serde_json::from_value(value).expect("deliver payload"))
}

/// Scripts one harness model call with full access to the call.
fn script<F>(f: F) -> HarnessStepRunner
where
    F: Fn(HarnessStepCall) -> Result<StepResult, BoxError> + Send + Sync + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |call: HarnessStepCall| {
        let f = f.clone();
        Box::pin(async move { f(call) })
    })
}

fn done(session: HarnessSession) -> Result<StepResult, BoxError> {
    Ok(StepResult::new(
        StepNext::Done(StepDone::output("ok")),
        session,
    ))
}

struct Step {
    bundle: CompiledBundle,
    input: Option<TurnStepPayload>,
    serialized_context: JsonObject,
    session_state: DurableSessionState,
    harness_step: HarnessStepRunner,
    history_identity_stage: Option<HistoryIdentityStage>,
}

/// Runs one real `turnStep` inside a workflow run on `runtime`, returning its result and every
/// event it wrote to its session stream (eve: `workflowWritesByNamespace`).
async fn turn_step(
    runtime: &TestRuntime,
    step: Step,
) -> (SessionResult<DurableStepResult>, Vec<JsonValue>) {
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    let run_id = format!("turn-step-authored-{}", RUNS.fetch_add(1, Ordering::SeqCst));
    let result: Arc<Mutex<Option<SessionResult<DurableStepResult>>>> = Arc::new(Mutex::new(None));
    let step = Arc::new(step);
    let slot = result.clone();
    let run = runtime
        .run_workflow(&run_id, move |ctx| {
            let step = step.clone();
            let slot = slot.clone();
            async move {
                let workflow_ctx = ctx.clone();
                ctx.step("turnStep", JsonValue::Null, move |step_ctx, _payload| {
                    let (step, slot, ctx) = (step.clone(), slot.clone(), workflow_ctx.clone());
                    async move {
                        let mut deps = TurnStepDependencies::new(ctx.writable(None));
                        deps.harness_step = Some(step.harness_step.clone());
                        deps.bundle_override = Some(step.bundle.clone());
                        deps.history_identity_stage = step.history_identity_stage.clone();
                        let input = TurnStepInput {
                            abort: None,
                            steering: None,
                            input: step.input.clone(),
                            serialized_context: step.serialized_context.clone(),
                            session_state: step.session_state.clone(),
                        };
                        let result = run_session_step(&input, &deps, &ctx, step_ctx.engine()).await;
                        *slot.lock() = Some(result);
                        Ok(JsonValue::Null)
                    }
                })
                .await?;
                Ok(JsonValue::Null)
            }
        })
        .await;
    assert_eq!(run.status, RunStatus::Completed, "{run:?}");
    let mut events = Vec::new();
    let store = runtime.engine.store();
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

/// A dynamic resolver that records the messages it saw and resolves to `value`.
fn recording<R: Clone + Send + Sync + 'static>(
    seen: Arc<Mutex<Vec<Vec<ModelMessage>>>>,
    value: R,
) -> DynamicResolver<R> {
    Arc::new(move |_event: JsonValue, ctx: DynamicResolveContext| {
        seen.lock().push(ctx.messages.clone());
        let value = value.clone();
        Box::pin(async move { Ok(value) })
    })
}

/// eve's `identityHistoryViewProjector` mock that hides every message whose content is `hidden`.
fn hiding(hidden: &'static str) -> HistoryIdentityStage {
    Arc::new(move |messages, _state| {
        Ok(messages
            .iter()
            .filter(|message| content_of(message) != json!(hidden))
            .cloned()
            .collect())
    })
}

/// eve's `stampDurableDynamicCallback(async () => ({ ok: true }), …)` tool.
fn replayable_tool(description: &str) -> Arc<ToolDefinition> {
    use adam_definitions::durable_callbacks::{
        LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
    };
    let mut definition = ToolDefinition::new(
        description,
        json!({ "type": "object" }).as_object().cloned().unwrap(),
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })),
    );
    let execute: adam_harness::dynamic_tools::DurableExecuteCallback =
        Arc::new(|_closure, _input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(json!({ "ok": true }))) })
        });
    definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
        execute: Some(StampedDurableDynamicCallback::new(
            execute,
            JsonObject::new(),
        )),
        ..Default::default()
    });
    Arc::new(definition)
}

/// The revision a session-scoped dynamic resolution records for the installed test bundle
/// (adam's analog of eve's `deployment:${VERCEL_DEPLOYMENT_ID}`).
fn current_runtime_revision(bundle: &CompiledBundle) -> String {
    adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key(
        &adam_runtime::runtime_session::get_active_runtime_session(),
        &bundle.compiled_artifacts_source,
    )
}

// ---------------------------------------------------------------------------------------------
// describe("turnStep")
// ---------------------------------------------------------------------------------------------

/// eve: "prepares resumed-session history before dynamic runtime refresh".
#[tokio::test(flavor = "multi_thread")]
async fn prepares_resumed_session_history_before_dynamic_runtime_refresh() {
    let tool_seen: Arc<Mutex<Vec<Vec<ModelMessage>>>> = Arc::default();
    let subagent_seen: Arc<Mutex<Vec<Vec<ModelMessage>>>> = Arc::default();
    let runtime = start(
        TestApp::named("test-agent").with_module(dynamic_tools_module(
            "tools/runtime.rs",
            &[DynamicEvent::SessionStarted],
            recording(tool_seen.clone(), DynamicToolResult::None),
        )),
    )
    .await;
    let bundle = with_dynamic_subagent_resolver(
        &runtime.bundle().await,
        "runtime-agent",
        &[DynamicEvent::SessionStarted],
        recording(
            subagent_seen.clone(),
            adam_definitions::subagent::DynamicSubagentResult::None,
        ),
    );
    let hidden =
        message(json!({ "content": "HIDE_FROM_RUNTIME_REFRESH", "kind": "user", "role": "user" }));
    let mut session = started(stub_session());
    session.history = vec![
        message(json!({ "content": "first", "kind": "user", "role": "user" })),
        hidden.clone(),
        message(json!({ "content": "second", "role": "assistant" })),
    ];
    let observed: Observed<(Vec<ModelMessage>, Vec<ModelMessage>)> = Arc::default();
    let seen = observed.clone();
    let (result, _) = turn_step(
        &runtime,
        Step {
            serialized_context: serialized_context(
                &bundle,
                thread_context_adapter(),
                "http:thread-context",
                RunMode::Conversation,
                &[
                    (
                        "eve.sessionDynamicSubagentRuntimeRevision",
                        json!("deployment:dpl_old"),
                    ),
                    (
                        "eve.sessionDynamicToolRuntimeRevision",
                        json!("deployment:dpl_old"),
                    ),
                ],
            ),
            bundle,
            input: Some(deliver(json!({ "payloads": [{ "message": "follow up" }] }))),
            session_state: create_durable_session_state(&session),
            harness_step: script(move |call| {
                *seen.lock() = Some((
                    call.history_view.messages.clone(),
                    call.session.history.clone(),
                ));
                done(call.session)
            }),
            history_identity_stage: Some(hiding("HIDE_FROM_RUNTIME_REFRESH")),
        },
    )
    .await;
    result.expect("turn step");

    let expected_view = vec![
        json!({ "content": "first", "kind": "user", "role": "user" }),
        json!({ "content": "second", "role": "assistant" }),
    ];
    assert_eq!(shape(&tool_seen.lock()[0]), expected_view);
    assert_eq!(shape(&subagent_seen.lock()[0]), expected_view);
    let (harness_history, raw_history) = observed.lock().clone().expect("the harness ran");
    assert_eq!(shape(&harness_history), expected_view);
    assert_eq!(raw_history, session.history);
    assert!(raw_history.contains(&hidden));
    runtime.shutdown().await;
}

/// eve: "fails history projection before authored delivery or runtime callbacks run".
#[tokio::test(flavor = "multi_thread")]
async fn fails_history_projection_before_authored_delivery_or_runtime_callbacks_run() {
    let resolved = Arc::new(AtomicUsize::new(0));
    let counter = resolved.clone();
    let handler: DynamicResolver<DynamicToolResult> = Arc::new(move |_event, _ctx| {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(DynamicToolResult::None) })
    });
    let runtime = start(
        TestApp::named("test-agent").with_module(dynamic_tools_module(
            "tools/failure.rs",
            &[DynamicEvent::SessionStarted],
            handler,
        )),
    )
    .await;
    let bundle = runtime.bundle().await;
    let mut session = stub_session();
    session.history = vec![message(
        json!({ "content": "raw", "kind": "user", "role": "user" }),
    )];
    let executed = Arc::new(AtomicUsize::new(0));
    let ran = executed.clone();
    let delivers_before = PROJECTION_FAILURE_DELIVERS.load(Ordering::SeqCst);
    let (result, events) = turn_step(
        &runtime,
        Step {
            serialized_context: serialized_context(
                &bundle,
                projection_failure_adapter(),
                "projection-failure",
                RunMode::Conversation,
                &[],
            ),
            bundle,
            input: Some(deliver(json!({ "payloads": [{ "message": "hello" }] }))),
            session_state: create_durable_session_state(&session),
            harness_step: script(move |call| {
                ran.fetch_add(1, Ordering::SeqCst);
                done(call.session)
            }),
            history_identity_stage: Some(Arc::new(|_messages, _state| {
                Err("projection failed".into())
            })),
        },
    )
    .await;

    let error = result.expect_err("the projection failure fails the step");
    assert!(error.to_string().contains("projection failed"), "{error}");
    assert_eq!(
        PROJECTION_FAILURE_DELIVERS.load(Ordering::SeqCst),
        delivers_before
    );
    assert_eq!(resolved.load(Ordering::SeqCst), 0);
    assert_eq!(executed.load(Ordering::SeqCst), 0);
    assert_eq!(events, Vec::<JsonValue>::new());
    runtime.shutdown().await;
}

/// eve: "uses the selected dynamic subagent model for execution identity". eve asserts the
/// effective node reaches `buildRuntimeIdentity` and `createExecutionNodeStep`; here the effective
/// model is what the scripted harness call's session runs under, and the instrumentation binding
/// is observed through an installed spy.
#[tokio::test(flavor = "multi_thread")]
async fn uses_the_selected_dynamic_subagent_model_for_execution_identity() {
    use adam_session::session::instrumentation::{
        BindSessionInstrumentationInput, BoundSessionInstrumentation,
        SessionInstrumentationInstaller, install_session_instrumentation,
        reset_session_instrumentation,
    };

    struct Spy(Arc<Mutex<Vec<String>>>);
    impl SessionInstrumentationInstaller for Spy {
        fn bind<'a>(
            &'a self,
            input: BindSessionInstrumentationInput<'a>,
        ) -> adam_definitions::BoxFuture<'a, BoundSessionInstrumentation> {
            self.0.lock().push(input.agent_name.to_string());
            Box::pin(async { BoundSessionInstrumentation::default() })
        }
    }
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            reset_session_instrumentation();
        }
    }

    let runtime = start(TestApp::named("test-agent")).await;
    let bundle = runtime.bundle().await;
    let bound: Arc<Mutex<Vec<String>>> = Arc::default();
    install_session_instrumentation(Arc::new(Spy(bound.clone())));
    let _reset = Reset;
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    let (result, _) = turn_step(
        &runtime,
        Step {
            serialized_context: serialized_context(
                &bundle,
                thread_context_adapter(),
                "dynamic-subagent",
                RunMode::Task,
                &[(
                    "eve.dynamicSubagentAgentConfig",
                    json!({
                        "description": "Perform deep research.",
                        "model": { "id": "anthropic/claude-opus-4.6", "routing": { "kind": "gateway", "target": "anthropic" } },
                    }),
                )],
            ),
            bundle,
            input: Some(deliver(
                json!({ "payloads": [{ "message": "research this" }] }),
            )),
            session_state: create_durable_session_state(&stub_session()),
            harness_step: script(move |call| {
                *seen.lock() = call
                    .session
                    .agent
                    .model_reference
                    .as_ref()
                    .map(|reference| reference.id().to_string());
                done(call.session)
            }),
            history_identity_stage: None,
        },
    )
    .await;
    result.expect("turn step");
    assert_eq!(
        observed.lock().as_deref(),
        Some("anthropic/claude-opus-4.6")
    );
    assert_eq!(bound.lock().clone(), vec!["test-agent".to_string()]);
    runtime.shutdown().await;
}

/// eve: "refreshes session-scoped dynamic tools from the current deployment". eve also spies
/// on `ContextContainer.prototype.clearVirtualContext` to order the context scope's clear between
/// the refresh and the execution; adam's scope clear has no spy seam, so the observable order is
/// refresh before execution. Failed until the turn step ran the runtime-revision refresh at all
/// (`SessionLifecycles::refresh_for_runtime_revision` had no caller).
#[tokio::test(flavor = "multi_thread")]
async fn refreshes_session_scoped_dynamic_tools_from_the_current_deployment() {
    let order: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let handler: DynamicResolver<DynamicToolResult> = {
        let (order, calls) = (order.clone(), calls.clone());
        Arc::new(move |_event, _ctx| {
            order.lock().push("refresh");
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(DynamicToolResult::Map(BTreeMap::from([(
                    "current_tool".to_string(),
                    replayable_tool("Current deployment tool"),
                )])))
            })
        })
    };
    let runtime = start(
        TestApp::named("test-agent").with_module(dynamic_tools_module(
            "tools/current.rs",
            &[DynamicEvent::SessionStarted],
            handler,
        )),
    )
    .await;
    let bundle = runtime.bundle().await;
    let session = started(stub_session());
    let executed = order.clone();
    let (result, _) = turn_step(
        &runtime,
        Step {
            serialized_context: serialized_context(
                &bundle,
                thread_context_adapter(),
                "http:thread-context",
                RunMode::Conversation,
                &[(
                    "eve.sessionDynamicToolRuntimeRevision",
                    json!("deployment:dpl_old"),
                )],
            ),
            bundle: bundle.clone(),
            input: Some(deliver(json!({ "payloads": [{ "message": "follow up" }] }))),
            session_state: create_durable_session_state(&session),
            harness_step: script(move |call| {
                executed.lock().push("execute");
                done(call.session)
            }),
            history_identity_stage: None,
        },
    )
    .await;
    let result = result.expect("turn step");

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(order.lock().clone(), vec!["refresh", "execute"]);
    let serialized = &result.fields.serialized_context;
    assert_eq!(
        serialized.get("eve.sessionDynamicToolRuntimeRevision"),
        Some(&json!(current_runtime_revision(&bundle)))
    );
    let metadata = serialized
        .get("eve.sessionDynamicToolMetadata")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    assert_eq!(metadata.len(), 1, "{metadata:?}");
    assert_eq!(metadata[0]["name"], "current_tool");
    assert_eq!(metadata[0]["resolverSlug"], "current");
    runtime.shutdown().await;
}

#[derive(Clone, Copy, Debug)]
enum AuthInput {
    None,
    Current,
    Deferred,
}

/// eve: `it.each(...)("auth resume (%s, %s)")`. eve's callback payload is `{ code }`; adam's
/// typed `AuthorizationCallback` carries the request's `params` and `method`. Failed until the
/// authorization-resume preamble ran eve's instruction and memory preambles over the projected
/// history and the turn's (current or deferred) input.
async fn auth_resume(with_memory: bool, input_kind: AuthInput) {
    let challenge: adam_definitions::authorization::AuthorizationChallenge =
        serde_json::from_value(json!({
            "attemptId": "attempt-statuspage",
            "challenge": {
                "instructions": "Sign in to continue",
                "url": "https://idp.example/authorize",
            },
            "hookUrl": "https://app.example/eve/v1/connections/statuspage/callback/sess-test:auth",
            "name": "statuspage",
            "principal": { "type": "app" },
            "resume": { "nonce": "n1" },
        }))
        .expect("challenge");
    let hidden = message(
        json!({ "content": "HIDE_FROM_AUTH_CONTINUATION", "kind": "user", "role": "user" }),
    );
    let instruction_seen: Arc<Mutex<Vec<Vec<ModelMessage>>>> = Arc::default();
    let tool_seen: Arc<Mutex<Vec<Vec<ModelMessage>>>> = Arc::default();
    let recalled: Arc<Mutex<Vec<Vec<ModelMessage>>>> = Arc::default();

    let mut app = TestApp::named("test-agent")
        .with_module(dynamic_tools_module(
            "tools/auth.rs",
            &[DynamicEvent::TurnStarted],
            recording(tool_seen.clone(), DynamicToolResult::None),
        ))
        .with_module(dynamic_instructions_module(
            "instructions/auth.rs",
            &[DynamicEvent::SessionStarted, DynamicEvent::TurnStarted],
            recording(instruction_seen.clone(), None),
        ));
    if with_memory {
        let recalled = recalled.clone();
        app = app.with_module(recall_memory_module(
            "memory/profile.rs",
            "test",
            "alice",
            Arc::new(move |context| {
                recalled.lock().push(context.turn.input.clone());
                Box::pin(async {
                    Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                        content: "Recalled context".into(),
                        id: Some("item".into()),
                    }]))
                })
            }),
        ));
    }
    let runtime = start(app).await;
    let bundle = runtime.bundle().await;

    let mut session = stub_session();
    session.history = vec![
        message(json!({ "content": "visible", "kind": "user", "role": "user" })),
        hidden.clone(),
    ];
    let mut state = JsonObject::new();
    state.insert("retained".into(), json!("yes"));
    let state = adam_harness::authorization::set_pending_authorization(Some(&state), &[challenge]);
    session = session.with_state(Some(state));
    let turn_input: StepInput = serde_json::from_value(json!({
        "context": ["Current context"],
        "message": "Alice follows up after signing in.",
    }))
    .expect("step input");
    if matches!(input_kind, AuthInput::Deferred) {
        session =
            adam_harness::pending_input_batches::queue_deferred_step_input(&session, &turn_input);
    }
    let mut payloads = Vec::new();
    if matches!(input_kind, AuthInput::Current) {
        payloads.push(json!({
            "context": ["Current context"],
            "message": "Alice follows up after signing in.",
        }));
    }
    payloads.push(json!({
        "authorizationCallback": {
            "attemptId": "attempt-statuspage",
            "callback": { "params": { "code": "oauth-code" }, "method": "GET" },
            "connectionName": "statuspage",
        },
    }));

    let observed: Observed<(bool, Option<StepInput>)> = Arc::default();
    let seen = observed.clone();
    let (result, _) = turn_step(
        &runtime,
        Step {
            serialized_context: serialized_context(
                &bundle,
                thread_context_adapter(),
                "http:thread-context",
                RunMode::Conversation,
                &[],
            ),
            bundle,
            input: Some(deliver(json!({ "payloads": payloads }))),
            session_state: create_durable_session_state(&session),
            harness_step: script(move |call| {
                let pending = adam_harness::authorization::get_pending_authorization(
                    call.session.state.as_ref(),
                )
                .is_some();
                *seen.lock() = Some((pending, call.input.clone()));
                Ok(StepResult::new(StepNext::Park, call.session))
            }),
            history_identity_stage: Some(hiding("HIDE_FROM_AUTH_CONTINUATION")),
        },
    )
    .await;
    let result = result.expect("turn step");

    let (observed_pending, observed_input) = observed.lock().clone().expect("the harness ran");
    assert!(!observed_pending);
    let expected_step_input = match input_kind {
        AuthInput::Current => Some(json!({
            "message": "thread=unset; user=Alice follows up after signing in.",
        })),
        _ => None,
    };
    assert_eq!(
        observed_input.map(|input| serde_json::to_value(input).unwrap()),
        expected_step_input
    );
    let DurableStepAction::Park { pending, .. } = &result.action else {
        panic!("expected park, got {:?}", result.action);
    };
    assert!(!pending.has_pending_authorization);
    assert_eq!(pending.authorization_attempt_ids, None);
    let persisted = &result.fields.session_state.snapshot.session;
    let persisted_state = persisted.state.clone().unwrap_or_default();
    assert_eq!(persisted_state.get("retained"), Some(&json!("yes")));
    assert!(
        adam_harness::authorization::get_pending_authorization(persisted.state.as_ref()).is_none()
    );
    let visible = json!({ "content": "visible", "kind": "user", "role": "user" });
    let instruction_calls = instruction_seen.lock().clone();
    assert_eq!(instruction_calls.len(), 2);
    for call in &instruction_calls {
        assert_eq!(shape(call), vec![visible.clone()]);
    }
    assert!(persisted.history.contains(&hidden));
    let expected_input = match input_kind {
        AuthInput::None => vec![],
        AuthInput::Current => vec![json!({
            "content": "thread=unset; user=Alice follows up after signing in.",
            "kind": "user",
            "role": "user",
        })],
        AuthInput::Deferred => vec![
            json!({ "content": "Current context", "kind": "context.instruction", "role": "user" }),
            json!({ "content": "Alice follows up after signing in.", "kind": "user", "role": "user" }),
        ],
    };
    let tool_calls = tool_seen.lock().clone();
    assert_eq!(tool_calls.len(), 1);
    let mut expected_tool_messages = vec![visible.clone()];
    if with_memory {
        expected_tool_messages
            .push(json!({ "content": "Recalled context", "kind": "memory.load", "role": "user" }));
    }
    expected_tool_messages.extend(expected_input.iter().cloned());
    assert_eq!(shape(&tool_calls[0]), expected_tool_messages);
    if with_memory {
        let recalled = recalled.lock().clone();
        assert_eq!(recalled.len(), 1);
        assert_eq!(shape(&recalled[0]), expected_input);
        assert!(
            persisted
                .history
                .iter()
                .any(|message| content_of(message) == json!("Recalled context"))
        );
        assert!(persisted_state.contains_key("eve.memory"));
    }
    runtime.shutdown().await;
}

/// eve: "auth resume (false, none)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_false_none() {
    auth_resume(false, AuthInput::None).await;
}

/// eve: "auth resume (true, none)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_true_none() {
    auth_resume(true, AuthInput::None).await;
}

/// eve: "auth resume (false, current)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_false_current() {
    auth_resume(false, AuthInput::Current).await;
}

/// eve: "auth resume (true, current)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_true_current() {
    auth_resume(true, AuthInput::Current).await;
}

/// eve: "auth resume (false, deferred)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_false_deferred() {
    auth_resume(false, AuthInput::Deferred).await;
}

/// eve: "auth resume (true, deferred)".
#[tokio::test(flavor = "multi_thread")]
async fn auth_resume_true_deferred() {
    auth_resume(true, AuthInput::Deferred).await;
}
