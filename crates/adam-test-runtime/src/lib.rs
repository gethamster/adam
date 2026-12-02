//! A reusable in-process test runtime: eve's `createTestRuntime`
//! (`internal/testing/app-harness.ts`) together with the shared workflow world eve's integration
//! tests run in (`getWorld()`, `start(workflowEntry, …)`, `captureTurnEvents`).
//!
//! [`TestRuntime::start`] compiles a [`TestApp`] from memory against the real framework registry
//! (`adam_compiler::compile_from_memory`, like eve's `compileFromMemory`), installs it as this
//! process's bundled compiled artifacts, answers every model call with the deterministic authored
//! mock model eve's test tier uses (`MockAuthoredModel`, eve's `NODE_ENV=test` adapter), and boots
//! the same pieces `adam::serve::build_deployment` does minus HTTP: a real [`Engine`] over an
//! in-memory [`SqliteStore`] with a live worker, the session workflows and framework workflow
//! tools, every authored workflow tool body in the tool registry, the subagent tier, and a
//! deployment origin for framework callback URLs.
//!
//! The compiled bundle, the model resolver and the subagent tier are process-wide in adam (as
//! they are in a served deployment), so one [`TestRuntime`] holds a process-wide lock for its
//! lifetime: tests of one binary that use it run one at a time, as eve's do within a file.
//!
//! `internal/testing/unit-guard.test.ts` self-tests eve's Vitest global setup guard, which
//! monkey-patches `node:fs`, `node:fs/promises`, `node:child_process`, `process.chdir`, and
//! `fetch` at runtime to throw inside unit tests, allowing only reads. Rust has no equivalent:
//! `std::fs`/`std::process` are free functions, not a mutable global object a harness can
//! monkey-patch the way Vitest replaces Node's built-ins, and idiomatic Rust hermeticity instead
//! comes from per-call trait injection at each call site (as adam already does elsewhere, e.g.
//! `SandboxEnv`, `PrewarmLockClock`), not a blanket runtime guard. All 6 cases are adapted, not
//! ported: "blocks fs/promises write operations"; "blocks synchronous fs write operations";
//! "blocks child_process operations"; "blocks process.chdir"; "blocks real network fetch";
//! "allows fs reads so setup helpers and package metadata loaders still work".

// The runtime executes on a live worker: bounded wall-clock polling is the only way a test can
// observe it (eve's `waitForHook` / `waitForWorkflowToolRunTerminal` poll the same way).
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::runtime::{EventStream, RunHandle, RunInput, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::agent::{Limits, ModelInstance};
use adam_definitions::tool::{ToolDefinition, ToolExecution, WorkflowToolExecuteFn};
use adam_definitions::{BoxFuture, Export};
use adam_model::SharedModel;
use adam_model::mock_authored::MockAuthoredModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{JsonObject, JsonValue, StreamEvent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::store::{ListRunsParams, SharedStore};
use adam_workflow::worker::WorkerHandle;
use adam_workflow::{Engine, EngineConfig, RunStatus, SqliteStore, WorkflowRegistry};
use futures::StreamExt;

pub mod authored;
pub mod memory_sandbox;
pub mod mocks;
mod run_diagnostics;
pub mod slow_stream_store;
mod worker_cleanup;

pub use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
pub use memory_sandbox::MemorySandboxBackend;
pub use slow_stream_store::SlowStreamStore;

/// eve's `TEST_DEFAULT_MODEL_ID`.
pub const TEST_DEFAULT_MODEL_ID: &str = "openai/gpt-5.4";

/// The deployment the test engine runs as (eve's tests start runs on `dpl_inline`).
pub const TEST_DEPLOYMENT_ID: &str = "dpl_inline";

/// The origin framework callback URLs (sign-in callbacks, workflow webhooks) are minted against.
pub const TEST_DEPLOYMENT_ORIGIN: &str = "https://adam-test.local";

/// How long [`TurnCapture`] and the wait helpers poll before failing (eve's `withTimeout`).
pub const DEFAULT_WAIT: Duration = Duration::from_secs(30);

/// How long a stream must stay quiet after a held request before the held turn counts as paused.
const HELD_PAUSE_QUIET: Duration = Duration::from_millis(750);

/// Serializes every [`TestRuntime`] of one process (see the crate docs).
static PROCESS_LOCK: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

/// Declarative description of a test app (eve's `TestAppDescriptor`).
pub struct TestApp {
    pub name: String,
    pub model: String,
    /// Optional authored root configuration; absent keeps the standard model/limits defaults.
    pub agent: Option<adam_definitions::agent::AgentDefinition>,
    pub limits: Option<Limits>,
    pub output_schema: Option<JsonObject>,
    /// Authored tools, compiled as `tools/<name>` modules.
    pub tools: Vec<(String, Arc<ToolDefinition>)>,
    /// Additional authored modules (hooks, connections, …).
    pub modules: Vec<ProgrammaticAgentModule>,
    /// Answers every model call; defaults to eve's deterministic authored mock model.
    pub model_override: Option<SharedModel>,
    /// Wraps the world's store (eve's `vi.spyOn(world.streams, …)` seams).
    pub store_wrapper: Option<StoreWrapper>,
}

/// Wraps the SQLite store a [`TestRuntime`] runs on.
pub type StoreWrapper = Box<dyn FnOnce(SharedStore) -> SharedStore + Send>;

impl TestApp {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            model: TEST_DEFAULT_MODEL_ID.to_string(),
            agent: None,
            limits: None,
            output_schema: None,
            tools: Vec::new(),
            modules: Vec::new(),
            model_override: None,
            store_wrapper: None,
        }
    }

    pub fn with_store(
        mut self,
        wrap: impl FnOnce(SharedStore) -> SharedStore + Send + 'static,
    ) -> Self {
        self.store_wrapper = Some(Box::new(wrap));
        self
    }

    pub fn with_tool(mut self, name: impl Into<String>, definition: ToolDefinition) -> Self {
        self.tools.push((name.into(), Arc::new(definition)));
        self
    }

    pub fn with_module(mut self, module: ProgrammaticAgentModule) -> Self {
        self.modules.push(module);
        self
    }

    pub fn with_output_schema(mut self, schema: JsonValue) -> Self {
        self.output_schema = schema.as_object().cloned();
        self
    }

    pub fn with_agent(mut self, agent: adam_definitions::agent::AgentDefinition) -> Self {
        self.agent = Some(agent);
        self
    }

    pub fn with_model(mut self, model: SharedModel) -> Self {
        self.model_override = Some(model);
        self
    }
}

/// A workflow tool definition whose body is `execute` (eve's `defineWorkflowTool`). The workflow
/// id is derived from `name` so every test app registers its own body.
pub fn workflow_tool(
    name: &str,
    description: &str,
    input_schema: JsonValue,
    background: bool,
    execute: WorkflowToolExecuteFn,
) -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        description,
        input_schema.as_object().cloned().unwrap_or_default(),
        Arc::new(|_input, _ctx| {
            Box::pin(async {
                Err(adam_definitions::tool::ToolError::message(
                    "workflow tools execute through their workflow body",
                ))
            })
        }),
    );
    let workflow_id = format!("workflow//adam-test-runtime/tools/{name}//execute");
    definition.execution = if background {
        ToolExecution::Background {
            workflow_id,
            execute,
        }
    } else {
        ToolExecution::Workflow {
            workflow_id,
            execute,
        }
    };
    definition
}

/// Resolves every model reference to one model.
struct FixedModelResolver(Option<SharedModel>);

impl FixedModelResolver {
    fn model(&self, id: &str) -> SharedModel {
        self.0
            .clone()
            .unwrap_or_else(|| Arc::new(MockAuthoredModel::new(id)) as SharedModel)
    }
}

impl ModelResolver for FixedModelResolver {
    fn resolve(
        &self,
        reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<SharedModel>> {
        let model = self.model(reference.id());
        Box::pin(async move { Ok(model) })
    }
    fn resolve_id(&self, id: &str) -> BoxFuture<'_, adam_model::ModelResult<SharedModel>> {
        let model = self.model(id);
        Box::pin(async move { Ok(model) })
    }
}

/// The framework's `channels/eve` and `channels/home` slots, as plain routes: the test runtime
/// serves no HTTP, it only needs the compiled graph to resolve.
fn framework_channels(slot: &str) -> Option<Export> {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::get;
    let path = match slot {
        "channels/eve" => "/eve/v1/health",
        "channels/home" => "/",
        _ => return None,
    };
    Some(Export::Channel(define_channel(
        ChannelDefinition::<()>::new(vec![get(path, |_, _| async {
            Ok(ChannelResponse::ok_json(&serde_json::json!({})))
        })]),
    )))
}

/// A materialized test app on a live in-process deployment.
pub struct TestRuntime {
    pub engine: Arc<Engine>,
    /// The app's in-memory sandbox backend (eve's `TEST_SANDBOX_BACKEND`).
    pub sandbox: Arc<MemorySandboxBackend>,
    pub runtime: Arc<SessionRuntime>,
    pub artifacts: BundledCompiledArtifacts,
    worker: Option<WorkerHandle>,
    _lock: tokio::sync::OwnedMutexGuard<()>,
}

impl TestRuntime {
    /// Compiles `app`, installs it, and boots a fresh engine and session runtime for it.
    pub async fn start(app: TestApp) -> Self {
        let lock = PROCESS_LOCK.clone().lock_owned().await;
        worker_cleanup::join_retired().await;
        let grammar = adam_discover::module_grammar::ModuleGrammar::rust();
        let framework =
            adam_tools::framework_registry(grammar.primary_extension, &framework_channels)
                .expect("framework registry");
        let mut input = CompileFromMemoryInput::model(app.model.clone());
        input.name = Some(app.name.clone());
        input.app_root = Some("/virtual/adam-test-app".into());
        input.agent_root = Some("/virtual/adam-test-app/agent".into());
        input.agent = Some(retain_runs_by_default(app.agent.unwrap_or_else(|| {
            // `compile_from_memory`'s own default agent, built here so retention can be set.
            let mut agent = adam_definitions::agent::AgentDefinition::new(app.model.as_str());
            agent.limits = app.limits.clone();
            agent.output_schema = app.output_schema.clone();
            agent
        })));
        input.limits = app.limits;
        input.output_schema = app.output_schema.clone();
        input.grammar = Some(grammar.clone());
        let ext = grammar.primary_extension;
        for (name, definition) in &app.tools {
            let definition = definition.clone();
            input.modules.push(ProgrammaticAgentModule::default_export(
                format!("tools/{name}{ext}"),
                move || Ok(Export::Tool(definition.clone())),
            ));
        }
        // eve's harness installs an in-memory sandbox so no test depends on a host backend.
        let sandbox = MemorySandboxBackend::new();
        {
            let backend: Arc<dyn adam_definitions::sandbox::SandboxBackend> = sandbox.clone();
            input.modules.push(ProgrammaticAgentModule::default_export(
                format!("sandbox{ext}"),
                move || {
                    Ok(Export::Sandbox(Arc::new(
                        adam_definitions::sandbox::SandboxDefinition::Own(
                            adam_definitions::sandbox::OwnSandboxDefinition {
                                backend: Some(
                                    adam_definitions::sandbox::SandboxBackendSource::Value(
                                        backend.clone(),
                                    ),
                                ),
                                description: None,
                                on_session: None,
                                bootstrap: None,
                                revalidation_key: None,
                            },
                        ),
                    )))
                },
            ));
        }
        input.modules.extend(app.modules);
        let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input)
            .expect("the test app compiles");
        let artifacts = BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(compiled.module_map),
        };
        install_bundled_compiled_artifacts(artifacts.clone());
        adam_session::install_default_model_resolver(Arc::new(FixedModelResolver(
            app.model_override,
        )));
        adam_session::workflow_callback_url::install_deployment_origin(TEST_DEPLOYMENT_ORIGIN);

        let mut store: SharedStore =
            Arc::new(SqliteStore::in_memory().await.expect("sqlite store"));
        if let Some(wrap) = app.store_wrapper {
            store = wrap(store);
        }
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        adam_session::register_framework_workflow_tools();
        let engine = Engine::new(
            store,
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(20),
                park_after: Duration::from_millis(200),
                step_retry_delay: Duration::from_millis(20),
                ..EngineConfig::for_deployment(TEST_DEPLOYMENT_ID)
            },
        );
        let source = RuntimeCompiledArtifactsSource::bundled();
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: source.clone(),
                ..Default::default()
            },
        );
        let config =
            adam_subagents::child_runtime::SubagentTierConfig::new(engine.clone(), source.clone())
                .with_callback_base_url(TEST_DEPLOYMENT_ORIGIN);
        adam_subagents::runtime::install_subagent_runtime(config);
        adam_session::install_default_prepared_tool_lowering(
            adam_subagents::dynamic_tools::prepared_tool_lowering_fn(),
        );
        // Loaded after the subagent tier registered its adapter, as `build_deployment` does.
        let bundle =
            adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(&source, None)
                .await
                .expect("the test bundle resolves");
        let definitions = std::iter::once(&bundle.graph.root)
            .chain(bundle.graph.nodes_by_node_id.values())
            .flat_map(|node| node.tool_registry.tools_by_name.values())
            .filter_map(|registered| registered.definition.definition.as_ref());
        adam_session::register_workflow_tools(definitions);
        let worker = engine.spawn_worker();
        Self {
            engine,
            sandbox,
            runtime,
            artifacts,
            worker: Some(worker),
            _lock: lock,
        }
    }

    /// Starts a session (eve's `start(workflowEntry, [...])`) and returns its live event stream.
    pub async fn create_session(&self, input: RunInput) -> TestSession {
        let RunHandle { session_id, events } = self
            .runtime
            .create_session(input)
            .await
            .expect("create session");
        let mut capture = TurnCapture::new(events);
        capture.diagnostics = Some(run_diagnostics::RunDiagnostics {
            engine: self.engine.clone(),
            session_id: session_id.clone(),
        });
        TestSession {
            engine: self.engine.clone(),
            session_id,
            capture,
        }
    }

    /// Resumes one logical session inbox token (eve's `resumeSessionInbox`).
    pub async fn resume_session_inbox(&self, token: &str, payload: JsonValue) {
        let physical = session_inbox_hook_token(token);
        let deadline = tokio::time::Instant::now() + DEFAULT_WAIT;
        loop {
            match self.engine.resume_hook(&physical, payload.clone()).await {
                Ok(_) => return,
                Err(error) if tokio::time::Instant::now() >= deadline => {
                    panic!("resuming session inbox {token}: {error}")
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    /// Delivers one sign-in callback (eve's `handleConnectionCallbackRequest`), with `url` the
    /// callback URL and `params` the matched route parameters.
    pub async fn connection_callback(
        &self,
        url: &str,
        params: BTreeMap<String, String>,
    ) -> ChannelResponse {
        let request = ChannelRequest::new(
            http::Method::GET,
            url::Url::parse(url).expect("callback url"),
        );
        adam_connections::callback_route::handle_connection_callback_request(
            request,
            &params,
            adam_session::SessionResumeAuthorizationCallback::new(self.engine.clone()),
        )
        .await
    }

    /// Ids of every run of `workflow_name` in the world.
    pub async fn run_ids_of(&self, workflow_name: &str) -> Vec<String> {
        let page = self
            .engine
            .store()
            .list_runs(ListRunsParams {
                limit: 1_000,
                ..Default::default()
            })
            .await
            .expect("list runs");
        page.data
            .into_iter()
            .filter(|run| run.workflow_name == workflow_name)
            .map(|run| run.run_id)
            .collect()
    }

    /// Polls until exactly one run of `workflow_name` exists that is not in `before`.
    pub async fn wait_for_new_run(&self, workflow_name: &str, before: &[String]) -> String {
        let deadline = tokio::time::Instant::now() + DEFAULT_WAIT;
        loop {
            let started: Vec<String> = self
                .run_ids_of(workflow_name)
                .await
                .into_iter()
                .filter(|run_id| !before.contains(run_id))
                .collect();
            match started.len() {
                1 => return started[0].clone(),
                0 if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                count => panic!("expected one new {workflow_name} run, found {count}"),
            }
        }
    }

    /// Polls one run until it is terminal, returning its status.
    pub async fn wait_for_terminal(&self, run_id: &str) -> RunStatus {
        let deadline = tokio::time::Instant::now() + DEFAULT_WAIT;
        loop {
            let status = self.engine.get_run(run_id).status().await.expect("status");
            if status.is_terminal() {
                return status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "run {run_id} did not reach a terminal status (last: {status:?})"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits for the run's return value (eve's `run.returnValue`).
    pub async fn return_value(&self, run_id: &str) -> JsonValue {
        let run = self
            .engine
            .get_run(run_id)
            .wait_for_terminal(DEFAULT_WAIT)
            .await
            .expect("the run settles");
        assert_eq!(run.status, RunStatus::Completed, "{run:?}");
        run.output.unwrap_or(JsonValue::Null)
    }

    /// Polls until `run_id` owns a live hook `token` (eve's `waitForHook`).
    pub async fn wait_for_hook(&self, run_id: &str, token: Option<&str>) {
        let deadline = tokio::time::Instant::now() + DEFAULT_WAIT;
        loop {
            let hooks = self
                .engine
                .store()
                .list_hooks(run_id)
                .await
                .unwrap_or_default();
            if hooks
                .iter()
                .any(|hook| token.is_none_or(|token| hook.token == token))
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "run {run_id} never created hook {token:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Every received hook payload of one run, in order.
    pub async fn received_hook_payloads(&self, run_id: &str) -> Vec<JsonValue> {
        let events = adam_workflow::store::load_all_events(self.engine.store().as_ref(), run_id)
            .await
            .unwrap_or_default();
        events
            .into_iter()
            .filter_map(|event| match event.data {
                adam_workflow::EventData::HookReceived { payload, .. } => Some(payload),
                _ => None,
            })
            .collect()
    }

    /// One run's whole event log, serialized (for failure diagnostics).
    pub async fn event_log(&self, run_id: &str) -> Vec<JsonValue> {
        adam_workflow::store::load_all_events(self.engine.store().as_ref(), run_id)
            .await
            .unwrap_or_default()
            .iter()
            .map(|event| serde_json::to_value(event).unwrap_or(JsonValue::Null))
            .collect()
    }

    /// The steps one run journaled.
    pub async fn steps(&self, run_id: &str) -> Vec<adam_workflow::Step> {
        self.engine
            .store()
            .list_steps(run_id)
            .await
            .unwrap_or_default()
    }

    /// The compiled bundle this runtime installed (eve's `getCompiledRuntimeAgentBundle()` over
    /// the test app), for tests that hand it to a turn step directly.
    pub async fn bundle(&self) -> adam_runtime::runtime_context_keys::CompiledBundle {
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &RuntimeCompiledArtifactsSource::bundled(),
            None,
        )
        .await
        .expect("the test bundle resolves")
    }

    /// Runs `body` as a one-off workflow on this runtime's engine and waits for it to settle:
    /// eve's unit tests call a `"use step"` function straight inside their workflow world, and a
    /// Rust step only runs inside a live [`adam_workflow::WorkflowCtx`].
    pub async fn run_workflow<F, Fut>(&self, run_id: &str, body: F) -> adam_workflow::WorkflowRun
    where
        F: Fn(adam_workflow::WorkflowCtx) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<JsonValue, adam_workflow::WorkflowError>>
            + Send
            + 'static,
    {
        let workflow_id = format!("workflow//adam-test-runtime//{run_id}");
        self.engine
            .registry()
            .register_fn(workflow_id.clone(), move |ctx, _input| Box::pin(body(ctx)));
        let handle = self
            .engine
            .start(
                &workflow_id,
                JsonValue::Null,
                adam_workflow::StartOptions {
                    run_id: Some(run_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("start the workflow");
        self.engine
            .get_run(handle.run_id())
            .wait_for_terminal(DEFAULT_WAIT)
            .await
            .expect("the workflow settles")
    }

    /// Stops the worker. Dropping the runtime stops it too, without waiting.
    pub async fn shutdown(mut self) {
        if let Some(worker) = self.worker.take() {
            worker.shutdown().await;
        }
    }
}

impl Drop for TestRuntime {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            worker_cleanup::retire(worker);
        }
    }
}

/// One started session and its live stream.
pub struct TestSession {
    engine: Arc<Engine>,
    pub session_id: String,
    pub capture: TurnCapture,
}

impl TestSession {
    /// The session's stable command inbox token (`sessionCommandHookToken(run.runId)`).
    pub fn command_token(&self) -> String {
        session_command_hook_token(&self.session_id)
    }

    /// eve's `stream.nextTurn()`.
    pub async fn next_turn(&mut self) -> Vec<JsonValue> {
        self.capture.next_turn().await
    }

    /// eve's `stream.nextUntil(label, predicate)`.
    pub async fn next_until(
        &mut self,
        label: &str,
        predicate: impl Fn(&JsonValue) -> bool,
    ) -> Vec<JsonValue> {
        self.capture.next_until(label, predicate).await
    }

    /// eve's `run.cancel()`.
    pub async fn cancel(&self) {
        let _ = self.engine.cancel_run(&self.session_id, None).await;
    }
}

/// eve's `captureTurnEvents`: one contiguous read over a run's stream.
pub struct TurnCapture {
    events: EventStream,
    disposed: bool,
    diagnostics: Option<run_diagnostics::RunDiagnostics>,
}

impl TurnCapture {
    pub fn new(events: EventStream) -> Self {
        Self {
            events,
            disposed: false,
            diagnostics: None,
        }
    }

    /// Reads until the next turn-boundary event (`session.waiting`, `session.completed`,
    /// `session.failed`) and returns every event of that turn, serialized.
    ///
    /// # Panics
    ///
    /// Panics if called after [`dispose`](Self::dispose) (eve's `CapturedTurnStream: stream
    /// already disposed.`).
    pub async fn next_turn(&mut self) -> Vec<JsonValue> {
        assert!(!self.disposed, "stream already disposed");
        self.read_with_pause(
            "the next turn boundary",
            StreamEvent::is_current_turn_boundary_event,
            &|_| false,
            true,
        )
        .await
    }

    /// Reads until `predicate` matches an event.
    pub async fn next_until(
        &mut self,
        label: &str,
        predicate: impl Fn(&JsonValue) -> bool,
    ) -> Vec<JsonValue> {
        self.read(label, |_| false, &predicate).await
    }

    /// Releases the capture (eve's `CapturedTurnStream.dispose()`). Idempotent.
    pub fn dispose(&mut self) {
        self.disposed = true;
    }

    async fn read(
        &mut self,
        label: &str,
        boundary: impl Fn(&StreamEvent) -> bool,
        predicate: &dyn Fn(&JsonValue) -> bool,
    ) -> Vec<JsonValue> {
        self.read_with_pause(label, boundary, predicate, false)
            .await
    }

    /// With `pause_ends_turn`, a held approval, question or sign-in also ends the turn: it stays
    /// inside its owning turn and no `session.waiting` follows, so the stream goes quiet.
    async fn read_with_pause(
        &mut self,
        label: &str,
        boundary: impl Fn(&StreamEvent) -> bool,
        predicate: &dyn Fn(&JsonValue) -> bool,
        pause_ends_turn: bool,
    ) -> Vec<JsonValue> {
        let mut events = Vec::new();
        let read = async {
            let mut paused = false;
            loop {
                let next = if paused {
                    match tokio::time::timeout(HELD_PAUSE_QUIET, self.events.next()).await {
                        Ok(next) => next,
                        Err(_) => return,
                    }
                } else {
                    self.events.next().await
                };
                match next {
                    Some(Ok(event)) => {
                        let value = serde_json::to_value(&event).expect("serializes");
                        let done = boundary(&event) || predicate(&value);
                        paused = pause_ends_turn
                            && matches!(
                                event.body,
                                adam_protocol::StreamEventBody::InputRequested(_)
                                    | adam_protocol::StreamEventBody::AuthorizationRequired(_)
                            );
                        events.push(value);
                        if done {
                            return;
                        }
                    }
                    Some(Err(error)) => panic!("stream error while waiting for {label}: {error}"),
                    None => panic!("the stream closed before {label}"),
                }
            }
        };
        if tokio::time::timeout(DEFAULT_WAIT, read).await.is_err() {
            let diagnostics = match &self.diagnostics {
                Some(diagnostics) => diagnostics.describe().await,
                None => "run diagnostics unavailable".into(),
            };
            panic!("timed out waiting for {label}; saw {events:#?}; lifecycle: {diagnostics}");
        }
        events
    }
}

/// eve's `filterEventsByType`.
pub fn events_of<'a>(events: &'a [JsonValue], kind: &str) -> Vec<&'a JsonValue> {
    events
        .iter()
        .filter(|event| event["type"] == kind)
        .collect()
}

/// eve's `containsEventSequence`: true when `events` contains `types`, in order, as an ordered
/// subsequence of `event["type"]` values (unrelated events between matches are skipped; despite
/// eve's docstring the match need not be contiguous — see eve's own "matches interleaved
/// sub-sequences" case). An empty `types` always matches.
pub fn contains_event_sequence(events: &[JsonValue], types: &[&str]) -> bool {
    if types.is_empty() {
        return true;
    }

    let mut cursor = 0;
    for event in events {
        if event["type"] == types[cursor] {
            cursor += 1;
            if cursor == types.len() {
                return true;
            }
        }
    }

    false
}

/// Ports `internal/testing/events.test.ts`'s cases onto [`contains_event_sequence`],
/// [`events_of`] and [`TurnCapture`]. All 8 cases have a working Rust port; none are adapted.
///
/// eve's "preserves turns and UTF-8 at every two-chunk split" exercises its own incremental
/// `TextDecoder` buffering inside `readUntilBoundary`, which only exists because eve decodes raw
/// stream bytes. [`TurnCapture`] wraps [`EventStream`], which yields already-decoded typed
/// events, so there is no byte/newline framing here to split — that framing (and its
/// mid-character-split guard) lives in `adam_protocol::ndjson::NdjsonDecoder`, covered by its own
/// `splits_lines_across_chunk_boundaries_and_skips_heartbeats` test. This test instead folds that
/// case's parity intent (non-ASCII content survives turn capture) into the multi-turn capture
/// test below, using "café" as message content.
#[cfg(test)]
mod tests {
    use futures::stream::StreamExt;

    use super::*;

    fn test_event_stream(events: Vec<StreamEvent>) -> EventStream {
        futures::stream::iter(events.into_iter().map(Ok::<_, adam_channel::BoxError>)).boxed()
    }

    fn turn_events(message: &str, index: u64) -> Vec<StreamEvent> {
        adam_protocol::stamp_test_events(vec![
            adam_protocol::create_message_completed_event(
                None,
                Some(message.to_string()),
                index,
                0,
                format!("turn_{index}"),
            ),
            adam_protocol::create_session_waiting_event("session-1"),
        ])
    }

    fn as_json(events: &[StreamEvent]) -> Vec<JsonValue> {
        events
            .iter()
            .map(|event| serde_json::to_value(event).expect("serializes"))
            .collect()
    }

    // contains_event_sequence

    #[test]
    fn contains_event_sequence_returns_true_for_an_empty_type_list() {
        assert!(contains_event_sequence(&[], &[]));
    }

    #[test]
    fn contains_event_sequence_matches_a_contiguous_sub_sequence() {
        let events = [
            serde_json::json!({"type": "turn.started"}),
            serde_json::json!({"type": "message.completed", "data": {"message": "ok"}}),
            serde_json::json!({"type": "turn.completed"}),
        ];

        assert!(contains_event_sequence(
            &events,
            &["turn.started", "message.completed", "turn.completed"],
        ));
    }

    #[test]
    fn contains_event_sequence_matches_interleaved_sub_sequences() {
        let events = [
            serde_json::json!({"type": "turn.started"}),
            serde_json::json!({"type": "step.started"}),
            serde_json::json!({"type": "message.completed", "data": {"message": "ok"}}),
            serde_json::json!({"type": "step.completed"}),
            serde_json::json!({"type": "turn.completed"}),
        ];

        assert!(contains_event_sequence(
            &events,
            &["turn.started", "message.completed", "turn.completed"],
        ));
    }

    #[test]
    fn contains_event_sequence_returns_false_when_the_order_is_wrong() {
        let events = [
            serde_json::json!({"type": "message.completed", "data": {"message": "ok"}}),
            serde_json::json!({"type": "turn.started"}),
        ];

        assert!(!contains_event_sequence(
            &events,
            &["turn.started", "message.completed"],
        ));
    }

    // events_of (eve's filterEventsByType)

    #[test]
    fn events_of_returns_only_matching_events_with_narrow_typing() {
        let events = [
            serde_json::json!({"type": "turn.started"}),
            serde_json::json!({"type": "message.completed", "data": {"message": "hello"}}),
            serde_json::json!({"type": "message.completed", "data": {"message": "world"}}),
            serde_json::json!({"type": "turn.completed"}),
        ];

        let messages = events_of(&events, "message.completed");

        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["data"]["message"], "hello");
    }

    // TurnCapture (eve's captureTurnEvents)

    #[tokio::test]
    async fn turn_capture_reads_every_buffered_turn_before_requesting_another_chunk() {
        let turn0 = turn_events("café", 0);
        let turn1 = turn_events("done", 1);
        let mut all = turn0.clone();
        all.extend(turn1.clone());

        let mut capture = TurnCapture::new(test_event_stream(all));

        assert_eq!(capture.next_turn().await, as_json(&turn0));
        assert_eq!(capture.next_turn().await, as_json(&turn1));

        capture.dispose();
    }

    #[tokio::test]
    #[should_panic(expected = "stream already disposed")]
    async fn turn_capture_panics_when_next_turn_is_called_after_dispose() {
        let mut all = turn_events("café", 0);
        all.extend(turn_events("done", 1));

        let mut capture = TurnCapture::new(test_event_stream(all));
        capture.next_turn().await;
        capture.dispose();
        capture.dispose(); // idempotent

        capture.next_turn().await;
    }
}

/// Keeps each test run's record after it ends unless the app chose a retention itself.
///
/// The test runtime installs no tracing, and an untraced session defaults to zero retention,
/// which purges a run's output as soon as it ends: the harness could then never read a
/// result (`RunExpired`). Tests of zero retention still opt in explicitly.
fn retain_runs_by_default(
    mut agent: adam_definitions::agent::AgentDefinition,
) -> adam_definitions::agent::AgentDefinition {
    let experimental = agent.experimental.get_or_insert_with(Default::default);
    let workflow = experimental.workflow.get_or_insert_with(Default::default);
    workflow
        .retention
        .get_or_insert(adam_definitions::agent::WorkflowRetention::Default);
    agent
}
