//! One conversation on a file database that a test can stop at an exact point of its journal and
//! continue in a freshly opened host, as after a crash.
//!
//! Each turn asks for `TOOL_CALLS` file reads, one model step each, and then answers.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::{AgentDefinition, ModelInstance};
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_definitions::{BoxFuture, Export};
use adam_model::resolve::ModelResolver;
use adam_model::{
    FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart, ModelUsage,
};
use adam_protocol::{
    DeliverPayload, RunMode, SendCommand, SessionAuthContext, SessionCommand, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, ExecutionOutcome, RunStatus, SessionDeliveryView, SharedStore,
    SqliteStore, WorkflowRegistry, WorldError, WorldStore,
};
use serde_json::{Value, json};

use crate::drive_limit::DRIVE_LIMIT;

pub const TOOL_CALLS: usize = 2;
/// The model and the compiled agent are process-wide, so tests of one binary take turns, unless
/// they install the agent once and give every session a name: see [`Seen::session`].
pub static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Which step an event about to be written belongs to, for [`Host::stop_when`].
pub const STEP: &str = "COALESCE(json_extract(NEW.data,'$.stepName'),(SELECT json_extract(data,'$.stepName') FROM steps WHERE run_id=NEW.run_id AND step_id=NEW.correlation_id))";

/// What the model and the tool saw; it outlives a stopped host.
#[derive(Default)]
pub struct Seen {
    pub requests: Mutex<Vec<Value>>,
    pub tools: Mutex<Vec<String>>,
    /// The file reads the model asked for, each with the number of its call. An answer that a new
    /// message replaces is dropped before its read runs, and the model is asked again.
    pub asked: Mutex<Vec<(usize, String)>>,
    /// The session's current state, read during each model call.
    pub views: Mutex<Vec<SessionDeliveryView>>,
    /// The tool call that starts and never returns.
    pub hanging_tool: Mutex<Option<String>>,
    watched: OnceLock<Arc<SqliteStore>>,
    /// What belongs to the named sessions.
    named: Mutex<BTreeMap<String, Arc<Seen>>>,
    /// Set for a named session: how many file reads still have to run.
    reads: Option<Mutex<usize>>,
}

/// How the messages and the paths of a named session spell its name.
fn folder(name: &str) -> String {
    format!("{name}/")
}

impl Seen {
    /// What the model and the tool see of the session whose first message names it: it has to
    /// contain [`Self::first_message`]. Such sessions can run side by side. Their model asks for
    /// file reads only after [`Self::ask_for_reads`], and answers at once otherwise.
    pub fn session(&self, name: &str) -> Arc<Seen> {
        let seen = Arc::new(Seen {
            reads: Some(Mutex::new(0)),
            ..Seen::default()
        });
        let before = self.named.lock().unwrap().insert(name.into(), seen.clone());
        assert!(before.is_none(), "{name} is used once");
        seen
    }

    pub fn first_message(name: &str) -> String {
        format!("Please look through {} soon.", folder(name))
    }

    /// From now on the model of this named session asks for one file at a time, until `count`
    /// reads really ran.
    pub fn ask_for_reads(&self, count: usize) {
        *self.reads.as_ref().unwrap().lock().unwrap() = count;
    }

    /// The named session this text belongs to, with its folder; otherwise this one.
    fn of(self: &Arc<Self>, text: &str) -> (Arc<Seen>, String) {
        let named = self.named.lock().unwrap();
        named
            .iter()
            .map(|(name, seen)| (seen.clone(), folder(name)))
            .find(|(_, folder)| text.contains(folder))
            .unwrap_or_else(|| (self.clone(), "src/".into()))
    }

    /// Whether the model asks for a file in its call number `call`.
    fn asks_for_a_read(&self, call: usize) -> bool {
        let Some(reads) = &self.reads else {
            return call % (TOOL_CALLS + 1) < TOOL_CALLS;
        };
        *reads.lock().unwrap() > 0
    }

    /// Notes that the tool runs.
    fn runs(&self, path: &str) {
        self.tools.lock().unwrap().push(path.into());
        if let Some(reads) = &self.reads {
            let mut reads = reads.lock().unwrap();
            *reads = reads.saturating_sub(1);
        }
    }

    /// Every model call and every tool call of `turns` turns ran exactly once.
    pub fn turns_ran_once(&self, turns: usize) {
        let requests = self.requests.lock().unwrap().len();
        assert_eq!(requests, turns * (TOOL_CALLS + 1));
        let tools = self.tools.lock().unwrap().clone();
        assert_eq!(tools.len(), turns * TOOL_CALLS);
        assert_eq!(tools.iter().collect::<BTreeSet<_>>().len(), tools.len());
    }
}

struct Model(Arc<Seen>);

fn text(text: String) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: "text".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "text".into(),
            delta: text,
        },
        ModelStreamPart::TextEnd {
            id: "text".into(),
            provider_metadata: None,
        },
    ]
}

impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "stopped-session"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let messages = serde_json::to_value(&request.messages).unwrap();
        let (seen, folder) = self.0.of(&messages.to_string());
        let call = {
            let mut requests = seen.requests.lock().unwrap();
            requests.push(messages);
            requests.len() - 1
        };
        let tool = seen.asks_for_a_read(call);
        let mut output = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
        output.extend(text(format!(
            "Step {call}. {}",
            "Looking at the code. ".repeat(40)
        )));
        if tool {
            let path = format!("{folder}file_{call}.rs");
            seen.asked.lock().unwrap().push((call, path.clone()));
            output.push(ModelStreamPart::ToolCall {
                tool_call_id: format!("call-{call}"),
                tool_name: "read_file".into(),
                input: json!({"path": path}),
                raw_input: json!({"path": path}).to_string(),
                provider_executed: false,
                invalid: None,
                provider_metadata: None,
            });
        }
        output.push(ModelStreamPart::Finish {
            finish_reason: if tool {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage: ModelUsage {
                input_tokens: 10,
                output_tokens: 5,
                ..Default::default()
            },
            provider_metadata: None,
        });
        Box::pin(async move {
            if let Some(store) = seen.watched.get() {
                let run: String = sqlx::query_scalar("SELECT run_id FROM runs LIMIT 1")
                    .fetch_one(store.pool())
                    .await
                    .unwrap();
                let view = store.session_delivery_view(&run, &[], true).await.unwrap();
                seen.views.lock().unwrap().extend(view);
            }
            Ok(Box::pin(futures::stream::iter(output.into_iter().map(Ok))) as ModelStream)
        })
    }
}

struct Resolver(Arc<Model>);

impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
}

/// Installs the agent for this process and returns what it will see.
pub async fn install() -> Arc<Seen> {
    let seen = Arc::new(Seen::default());
    adam_session::install_default_model_resolver(Arc::new(Resolver(Arc::new(Model(seen.clone())))));
    let framework = adam_tools::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("stopped-session".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        model_context_window_tokens: Some(10_000_000),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    let executed = seen.clone();
    let read_file = Arc::new(ToolDefinition::new(
        "Read a file",
        json!({"type":"object","properties":{"path":{"type":"string"}}})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(move |input, _| {
            let executed = executed.clone();
            Box::pin(async move {
                let path = input["path"].as_str().unwrap_or_default().to_owned();
                let (executed, _) = executed.of(&path);
                let hangs = executed.hanging_tool.lock().unwrap().as_ref() == Some(&path);
                executed.runs(&path);
                if hangs {
                    futures::future::pending::<()>().await;
                }
                Ok(ToolOutcome::Value(json!({
                    "path": path,
                    "content": format!("// {path}\n{}", "fn handler() {}\n".repeat(100)),
                })))
            })
        }),
    ));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/read_file.ts",
        move || Ok(Export::Tool(read_file.clone())),
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    seen
}

fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "fixture",
        "principalId": "alice",
        "principalType": "user",
    }))
    .unwrap()
}

pub struct Host {
    pub database: Arc<SqliteStore>,
    pub engine: Arc<Engine>,
    runtime: Arc<SessionRuntime>,
}

impl Host {
    pub async fn open(path: &Path) -> Self {
        Self::open_through(path, |database| database).await
    }

    /// Opens the database with `wrap` between the host and it.
    pub async fn open_through(
        path: &Path,
        wrap: impl FnOnce(Arc<SqliteStore>) -> SharedStore,
    ) -> Self {
        let database = Arc::new(SqliteStore::open(path).await.unwrap());
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        let engine = Engine::new(
            wrap(database.clone()),
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(1),
                park_after: Duration::ZERO,
                step_retry_delay: Duration::from_millis(1),
                ..EngineConfig::for_deployment("stopped-session")
            },
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                session_timeout_ms: Some(None),
                ..Default::default()
            },
        );
        Self {
            database,
            engine,
            runtime,
        }
    }

    /// Reads the session's current state during every later model call.
    pub fn watch(&self, seen: &Seen) {
        assert!(seen.watched.set(self.database.clone()).is_ok());
    }

    /// Starts the conversation and finishes its first turn.
    pub async fn start(&self) -> String {
        self.start_with("Please look through the code.").await
    }

    pub async fn start_with(&self, message: &str) -> String {
        let handle = self
            .runtime
            .create_session(RunInput::new(
                adam_channel::ChannelAdapter::bare("http"),
                Some(actor()),
                RunInputMessage {
                    message: Some(UserContent::text(message)),
                    ..Default::default()
                },
                RunMode::Conversation,
            ))
            .await
            .unwrap();
        let id = handle.session_id;
        drop(handle.events);
        self.finish(&id).await;
        id
    }

    pub async fn deliver(&self, id: &str, message: &str) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(actor())),
                    payload: DeliverPayload {
                        message: Some(UserContent::text(message)),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }

    /// Drives the run for at most `limit`; `None` when it was still working then. A stopped
    /// owner's lease counts as run out, so nothing here waits for it.
    pub async fn drive(
        &self,
        id: &str,
        limit: Duration,
    ) -> Option<Result<ExecutionOutcome, WorldError>> {
        sqlx::query(
            "UPDATE runs SET lease_expires_at='1970-01-01T00:00:00.000Z' WHERE run_id=? AND lease_expires_at IS NOT NULL",
        )
        .bind(id)
        .execute(self.database.pool())
        .await
        .unwrap();
        tokio::time::timeout(limit, self.engine.drive(id))
            .await
            .ok()
    }

    /// Drives the run until it waits for the next message, and checks that it did not fail.
    pub async fn finish(&self, id: &str) {
        self.drive(id, DRIVE_LIMIT)
            .await
            .expect("the drive finished")
            .unwrap();
        let run = self.database.get_run(id).await.unwrap();
        assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
    }

    /// Drives the run until `reached` holds, then drops its owner there. The journal must not be
    /// able to move past that point on its own: see [`Self::stop_when`].
    pub async fn stop_after<F: Future<Output = bool>>(
        self,
        id: &str,
        reached: impl Fn(Arc<SqliteStore>) -> F,
    ) {
        let engine = self.engine.clone();
        let run = id.to_string();
        let owner = tokio::spawn(async move { engine.drive(&run).await });
        tokio::time::timeout(DRIVE_LIMIT, async {
            while !reached(self.database.clone()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the run reached the point to stop at");
        owner.abort();
        // Either the owner was stopped here, or the refused write had already ended it.
        let _ = owner.await;
        self.allow_everything().await;
        self.close().await;
    }

    /// From now on the database refuses every event for which `condition` holds; it names the new
    /// row `NEW`. This holds the journal at one exact point.
    pub async fn stop_when(&self, condition: &str) {
        sqlx::raw_sql(&format!(
            "CREATE TRIGGER stop_here BEFORE INSERT ON events WHEN {condition} BEGIN SELECT RAISE(ABORT, 'stopped here'); END;"
        ))
        .execute(self.database.pool())
        .await
        .unwrap();
    }

    async fn allow_everything(&self) {
        sqlx::raw_sql("DROP TRIGGER IF EXISTS stop_here;")
            .execute(self.database.pool())
            .await
            .unwrap();
    }

    pub async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        self.database.pool().close().await;
    }
}

/// The newest step of this name, without reading its content.
pub async fn last_step_id(store: &SqliteStore, id: &str, name: &str) -> Option<(String, String)> {
    sqlx::query_as(
        "SELECT s.step_id, json_extract(s.data,'$.status') FROM steps AS s JOIN events AS e ON e.run_id=s.run_id AND e.correlation_id=s.step_id AND e.event_type='step_created' WHERE s.run_id=? AND json_extract(s.data,'$.stepName')=? ORDER BY e.slot DESC LIMIT 1",
    )
    .bind(id)
    .bind(name)
    .fetch_optional(store.pool())
    .await
    .unwrap()
}
