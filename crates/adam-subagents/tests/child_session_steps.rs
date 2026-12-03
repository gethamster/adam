//! The session tier reaches the installed subagent tier only through journaled steps.
//!
//! eve runs every parent-side child call (`terminateChildSessionsStep`,
//! `resolveInitialTurnCallerStep`, `cancelDescendantTurnsStep`, ...) as a `"use step"` function.
//! adam used to call the [`ChildSessionRuntime`] inline in the session workflow body, so:
//!
//! * every replay of the body re-executed the call (a duplicate hook resume, child reset or
//!   callback per replay), and
//! * a call that rehydrated the run context (the subagent tier's `terminate_child_sessions`
//!   deserializes it, compiled bundle included) suspended the body on a non-durable future when
//!   the process-wide bundle cache was cold and another caller's load was in flight: the executor
//!   reports that as `REPLAY_DIVERGENCE` and fails the session.
//!
//! Both tests run the real session workflow on the real subagent tier
//! ([`install_subagent_runtime`]), wrapped in a decorator that counts every call per session.

// The cold-cache test holds a bundle load in flight while a driven run waits on it: a bounded
// wall-clock wait is the only way to let the run reach that load before it is released.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::BoxFuture;
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_harness::proxy_input_requests::AnswerHookRoute;
use adam_model::mock::MockModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverHookPayload, DeliverPayload, GetEventStreamOptions, JsonObject, JsonValue, RunMode,
    RuntimeActionResult, SendCommand, SessionCommand, StreamEvent, SubagentInputRequestHookPayload,
    TokenUsage, TurnCaller, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    clear_compiled_runtime_agent_bundle_cache, get_compiled_runtime_agent_bundle,
};
use adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, get_active_runtime_session, install_bundled_compiled_artifacts,
};
use adam_session::child_session_runtime::{
    ChildSessionRuntime, NotifyTurnCallerInput, RoutedDelivery, SessionStateTransition,
    set_default_child_session_runtime,
};
use adam_session::durable_session_store::DurableSessionState;
use adam_session::error::SessionResult;
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::runtime::install_subagent_runtime;
use adam_workflow::{Engine, EngineConfig, MemoryStore, RunStatus, WorkflowRegistry};
use futures::StreamExt;

#[path = "child_session_steps/workflow_ask.rs"]
mod workflow_ask;

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

// ---------------------------------------------------------------------------------------------
// A counting decorator over the real subagent tier
// ---------------------------------------------------------------------------------------------

/// Calls per `(method, session id)`.
static CALLS: Mutex<Option<HashMap<(&'static str, String), usize>>> = Mutex::new(None);

fn record(method: &'static str, serialized_context: &JsonObject) {
    let session_id = serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    *CALLS
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry((method, session_id))
        .or_default() += 1;
}

fn calls(method: &'static str, session_id: &str) -> usize {
    CALLS
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|calls| calls.get(&(method, session_id.to_string())).copied())
        .unwrap_or_default()
}

/// Delegates every call to the installed subagent tier, counting the ones a session body makes.
struct Counting(Arc<dyn ChildSessionRuntime>);

impl ChildSessionRuntime for Counting {
    fn route_deliver_to_children<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
        receipt_evidence: &'a [adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
        publication: adam_session::child_session_runtime::SessionEventPublication,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        record("route_deliver_to_children", serialized_context);
        self.0.route_deliver_to_children(
            serialized_context,
            session_state,
            delivery,
            receipt_evidence,
            publication,
        )
    }
    fn cancel_descendant_turns<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        record("cancel_descendant_turns", serialized_context);
        self.0
            .cancel_descendant_turns(serialized_context, session_state)
    }
    fn terminate_child_sessions<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        record("terminate_child_sessions", serialized_context);
        self.0
            .terminate_child_sessions(serialized_context, session_state)
    }
    fn resolve_initial_turn_caller<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
    ) -> BoxFuture<'a, SessionResult<Option<TurnCaller>>> {
        record("resolve_initial_turn_caller", serialized_context);
        self.0.resolve_initial_turn_caller(serialized_context)
    }
    fn bind_turn_caller_context<'a>(
        &'a self,
        caller: &'a TurnCaller,
        serialized_context: JsonObject,
    ) -> BoxFuture<'a, SessionResult<JsonObject>> {
        self.0.bind_turn_caller_context(caller, serialized_context)
    }
    fn notify_turn_caller<'a>(
        &'a self,
        input: NotifyTurnCallerInput,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.0.notify_turn_caller(input)
    }
    fn notify_cancelled_task_caller<'a>(
        &'a self,
        caller: Option<TurnCaller>,
        session_id: &'a str,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.0
            .notify_cancelled_task_caller(caller, session_id, usage)
    }
    fn proxy_subagent_input_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a SubagentInputRequestHookPayload,
        answer_hook: Option<&'a AnswerHookRoute>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        self.0
            .proxy_subagent_input_request(serialized_context, session_state, payload, answer_hook)
    }
    fn accepts_subagent_result(
        &self,
        session_state: &DurableSessionState,
        result: &RuntimeActionResult,
    ) -> bool {
        self.0.accepts_subagent_result(session_state, result)
    }
    fn accepts_proxy_payload(
        &self,
        session_state: &DurableSessionState,
        call_id: &str,
        subagent_name: &str,
        child_session_id: &str,
    ) -> bool {
        self.0
            .accepts_proxy_payload(session_state, call_id, subagent_name, child_session_id)
    }
}

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

/// Installs a single-agent compiled bundle as this process's bundled snapshot, once.
fn install_bundle_snapshot() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            // These reset/replay controls inspect terminal history after actual finalization.
            experimental: Some(
                serde_json::from_value(serde_json::json!({
                    "workflow": {"retention": "default"}
                }))
                .unwrap(),
            ),
            name: "test-agent".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: Some(CompiledRuntimeModelReference {
                id: "anthropic/claude-test".into(),
                routing: ModelRouting::Gateway {
                    target: "anthropic".into(),
                    byok: None,
                },
                context_window_tokens: Some(200_000),
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            }),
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
        bindings.insert("ask_person".into(), binding("tools/ask_person.rs", true));
        bindings.insert(
            "ask_background".into(),
            binding("tools/ask_background.rs", true),
        );
        bindings.insert(
            "nested_person".into(),
            binding("tools/nested_person.rs", true),
        );
        bindings.insert(
            "signin_background".into(),
            binding("tools/signin_background.rs", true),
        );
        bindings.insert(
            "signin_person".into(),
            binding("tools/signin_person.rs", true),
        );
        bindings.insert(
            "approve_person".into(),
            binding("tools/approve_person.rs", true),
        );
        for name in ["task_wait", "wait_work"] {
            bindings.insert(name.into(), binding(&format!("tools/{name}.rs"), true));
        }
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                tools: vec![
                    workflow_ask::compiled_tool(),
                    workflow_ask::compiled_background_tool(),
                    workflow_ask::compiled_approval_tool(),
                    workflow_ask::compiled_signin_tool(),
                    workflow_ask::compiled_background_signin_tool(),
                    workflow_ask::compiled_nested_tool(),
                    workflow_ask::compiled_task_wait(),
                    workflow_ask::compiled_wait_work(),
                ],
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
            "ask_person".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::tool())),
            ),
        );
        modules.insert(
            "ask_background".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::background_tool())),
            ),
        );
        modules.insert(
            "signin_background".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::background_signin_tool())),
            ),
        );
        modules.insert(
            "signin_person".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::signin_tool())),
            ),
        );
        modules.insert(
            "nested_person".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::nested_tool())),
            ),
        );
        modules.insert(
            "approve_person".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(workflow_ask::approval_tool())),
            ),
        );
        for (name, tool) in [
            ("task_wait", adam_tools::tools::task_wait::task_wait()),
            ("wait_work", workflow_ask::wait_work()),
        ] {
            modules.insert(
                name.into(),
                adam_compiler::namespace::ModuleNamespace::default_export(
                    adam_definitions::Export::Tool(Arc::new(tool)),
                ),
            );
        }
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
            CompiledModuleNodeScope { modules },
        );
        install_bundled_compiled_artifacts(BundledCompiledArtifacts {
            manifest: Arc::new(manifest),
            metadata: None,
            module_map: Arc::new(CompiledModuleMap { nodes }),
        });
    });
}

/// The tests share process-wide state (the default child-session runtime, the compiled-bundle
/// cache one of them deliberately empties), so within one process they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const ISOLATED_TEST: &str = "ADAM_CHILD_SESSION_STEPS_ISOLATED";
/// Each test runs in its own process, so its process-wide state is its own and a few of them
/// can run at once; run one after another, the binary took the sum of all of them.
static ISOLATED_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(3);

/// In the test harness's process, runs the named test in a child process of this binary and
/// returns `true`; in that child, returns `false` so the test body runs.
async fn run_isolated(module: &str, test: &str) -> bool {
    if std::env::var_os(ISOLATED_TEST).is_some() {
        return false;
    }
    let name = match module.split_once("::") {
        Some((_, path)) => format!("{path}::{test}"),
        None => test.to_owned(),
    };
    let _slot = ISOLATED_SLOTS.acquire().await.unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--test-threads=1"])
            .env(ISOLATED_TEST, "1")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap_or_else(|_| panic!("{name} did not finish within 120 s in its own process"))
    .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{name}:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

/// One engine + session runtime with the real subagent tier installed behind [`Counting`].
async fn harness() -> (Arc<Engine>, Arc<SessionRuntime>) {
    harness_with_store(Arc::new(MemoryStore::new())).await
}
async fn harness_with_store(
    store: adam_workflow::store::SharedStore,
) -> (Arc<Engine>, Arc<SessionRuntime>) {
    install_bundle_snapshot();
    install_default_model_resolver(Arc::new(MockResolver(MockModel::respond(|_| {
        "Hello from the mock".to_string()
    }))));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            // Every drive below starts from a parked run, so the body replays from its journal.
            park_after: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let source = RuntimeCompiledArtifactsSource::bundled();
    let tier = install_subagent_runtime(SubagentTierConfig::new(engine.clone(), source.clone()));
    set_default_child_session_runtime(Arc::new(Counting(tier)));
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: source.clone(),
            ..Default::default()
        },
    );
    // Warm the bundle cache outside any workflow body.
    get_compiled_runtime_agent_bundle(&source, None)
        .await
        .expect("the bundled agent resolves");
    (engine, runtime)
}

fn run_input(message: &str, token: &str) -> RunInput {
    RunInput {
        continuation_token: Some(token.into()),
        ..RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text(message)),
                ..Default::default()
            },
            RunMode::Conversation,
        )
    }
}

async fn event_types(runtime: &Arc<SessionRuntime>, session_id: &str) -> Vec<&'static str> {
    let tail = runtime
        .get_stream_tail_index(session_id)
        .await
        .expect("tail index");
    if tail < 0 {
        return Vec::new();
    }
    let mut stream = runtime
        .get_event_stream(session_id, GetEventStreamOptions::default())
        .await
        .expect("stream");
    let mut events: Vec<StreamEvent> = Vec::new();
    while events.len() as i64 <= tail {
        match stream.next().await {
            Some(Ok(event)) => events.push(event),
            _ => break,
        }
    }
    events.iter().map(StreamEvent::event_type).collect()
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// Three drives of one session (boot, a second turn, a reset) replay the workflow body from its
/// journal each time; every child call still runs exactly once.
#[tokio::test]
async fn a_replayed_session_body_does_not_re_execute_its_child_calls() {
    if crate::run_isolated(
        module_path!(),
        "a_replayed_session_body_does_not_re_execute_its_child_calls",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime) = harness().await;
    let handle = runtime
        .create_session(run_input("first", "http:replay"))
        .await
        .expect("create session");
    let session_id = handle.session_id.clone();
    engine
        .drive(&session_id)
        .await
        .expect("drive the first turn");

    runtime
        .dispatch_session(
            &session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text("second")),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("send");
    engine
        .drive(&session_id)
        .await
        .expect("drive the second turn");

    reset_while_driving(&engine, &runtime, &session_id).await;

    let types = event_types(&runtime, &session_id).await;
    assert_eq!(
        types
            .iter()
            .filter(|kind| **kind == "turn.completed")
            .count(),
        2,
        "{types:?}"
    );
    assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");

    // `resolveInitialTurnCallerStep` ran at boot; the two later drives replayed it.
    assert_eq!(calls("resolve_initial_turn_caller", &session_id), 1);
    // `terminateChildSessionsStep` ran once, at finalization.
    assert_eq!(calls("terminate_child_sessions", &session_id), 1);
}

/// A session ends while the process-wide compiled-bundle cache is cold and another caller's load
/// is in flight. The subagent tier's `terminate_child_sessions` rehydrates the run context, which
/// awaits that load: inside a step it simply waits; inline in the body it suspended the body on a
/// non-durable future (a replay divergence to the executor) and the session never completed.
#[tokio::test]
async fn a_session_ends_while_the_compiled_bundle_is_still_loading() {
    if crate::run_isolated(
        module_path!(),
        "a_session_ends_while_the_compiled_bundle_is_still_loading",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    let (engine, runtime) = harness().await;
    let handle = runtime
        .create_session(run_input("hi", "http:cold-cache"))
        .await
        .expect("create session");
    let session_id = handle.session_id.clone();
    engine
        .drive(&session_id)
        .await
        .expect("drive the first turn");
    // A reset answers only once the retiring session released its inbox (eve's
    // `waitForHookRelease`), so the dispatch stays pending until the drive below finalizes the
    // session.
    let reset = spawn_reset(&runtime, &session_id);
    wait_for_reset_delivery(&engine, &session_id).await;

    // The cache goes cold and one caller starts reloading it; the load stays in flight until
    // `release` fires.
    let source = RuntimeCompiledArtifactsSource::bundled();
    let bundle = get_compiled_runtime_agent_bundle(&source, None)
        .await
        .expect("the bundled agent resolves");
    clear_compiled_runtime_agent_bundle_cache();
    let active = get_active_runtime_session();
    let slot = active.bundle_slot(
        &source.cache_key(),
        &resolve_runtime_compiled_artifacts_versioned_cache_key(&active, &source),
    );
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (started, in_flight) = tokio::sync::oneshot::channel::<()>();
    let loader = tokio::spawn(async move {
        slot.get_or_init(|| async move {
            let _ = started.send(());
            let _ = released.await;
            bundle
        })
        .await;
    });
    in_flight.await.expect("the bundle load is in flight");

    // The reset replays the body into finalization while the load is held.
    let driver = tokio::spawn({
        let engine = engine.clone();
        let session_id = session_id.clone();
        async move { engine.drive(&session_id).await.expect("drive the reset") }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let run = engine.get_run(&session_id).get().await.expect("run");
    assert_ne!(
        run.status,
        RunStatus::Failed,
        "the session failed while the bundle was loading: {:?}",
        run.error
    );
    let _ = release.send(());
    loader.await.expect("loader");
    tokio::time::timeout(Duration::from_secs(10), driver)
        .await
        .expect("the reset settles once the load does")
        .expect("driver");

    tokio::time::timeout(Duration::from_secs(10), reset)
        .await
        .expect("the reset answers once the session released its inbox")
        .expect("join")
        .expect("reset");

    let run = engine.get_run(&session_id).get().await.expect("run");
    assert_eq!(run.status, RunStatus::Completed, "{:?}", run.error);
    let types = event_types(&runtime, &session_id).await;
    assert_eq!(types.last(), Some(&"session.completed"), "{types:?}");
    assert_eq!(calls("terminate_child_sessions", &session_id), 1);
}

/// Dispatches a reset without awaiting it: the dispatch answers only after the session drives
/// to its release (`dispatchWorkflowCommand` + `waitForHookRelease` in eve).
fn spawn_reset(
    runtime: &Arc<SessionRuntime>,
    session_id: &str,
) -> tokio::task::JoinHandle<Result<adam_protocol::SessionCommandResult, adam_channel::BoxError>> {
    let runtime = runtime.clone();
    let session_id = session_id.to_string();
    tokio::spawn(async move {
        runtime
            .dispatch_session(&session_id, SessionCommand::Reset(Default::default()))
            .await
    })
}

/// Waits until the reset reached the session's inbox (its run has a pending hook event to
/// deliver), so the next drive replays into finalization.
async fn wait_for_reset_delivery(engine: &Arc<Engine>, session_id: &str) {
    let before = engine
        .store()
        .list_events(session_id, 0, 100_000)
        .await
        .map(|events| events.len())
        .unwrap_or_default();
    for _ in 0..500 {
        let now = engine
            .store()
            .list_events(session_id, 0, 100_000)
            .await
            .map(|events| events.len())
            .unwrap_or_default();
        if now > before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the reset never reached the session inbox");
}

/// Resets the session and drives it until the reset answers.
async fn reset_while_driving(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    session_id: &str,
) {
    let reset = spawn_reset(runtime, session_id);
    for _ in 0..500 {
        if reset.is_finished() {
            break;
        }
        engine.drive(session_id).await.expect("drive the reset");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    reset.await.expect("join").expect("reset");
}

#[path = "child_session_steps/current_task_questions.rs"]
mod current_task_questions;
