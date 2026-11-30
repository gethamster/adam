//! Bytes the SQLite workflow store writes per model step of a real native Session, and replay of
//! the same history after the store is reopened.
//!
//! Each user turn makes one tool call and one final answer, one model call per turn step, so a
//! session of `TURNS` turns runs `4 * TURNS` turn steps over a growing history. The store must
//! keep the bytes added per step roughly flat (only the new messages), not proportional to the
//! history, and a fresh pool/Engine over the same file must hand the model the same history.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::sync::{Arc, Mutex};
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
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry, WorldStore};
use serde_json::{Value, json};
use sqlx::Row;

const TURNS: usize = 6;
const TOOL_CALLS_PER_TURN: usize = 1;
const STEPS_PER_TURN: usize = TOOL_CALLS_PER_TURN + 1;

/// Records every request the model receives and answers with tool calls, then a final answer.
#[derive(Default)]
struct Model {
    requests: Mutex<Vec<Value>>,
}

fn text(id: &str, text: String) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: id.into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: id.into(),
            delta: text,
        },
        ModelStreamPart::TextEnd {
            id: id.into(),
            provider_metadata: None,
        },
    ]
}

impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "session-store-growth"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let call = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(serde_json::to_value(&request.messages).unwrap());
            requests.len() - 1
        };
        let tool = call % STEPS_PER_TURN < TOOL_CALLS_PER_TURN;
        let mut output = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
        output.extend(text(
            "text",
            format!(
                "Step {call} narration. {}",
                "Looking at the code. ".repeat(40)
            ),
        ));
        if tool {
            output.push(ModelStreamPart::ToolCall {
                tool_call_id: format!("call-{call}"),
                tool_name: "read_file".into(),
                input: json!({"path": format!("src/file_{call}.rs")}),
                raw_input: format!("{{\"path\":\"src/file_{call}.rs\"}}"),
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

async fn install(model: Arc<Model>) {
    adam_session::install_default_model_resolver(Arc::new(Resolver(model)));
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
    input.name = Some("session-store-growth".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        model_context_window_tokens: Some(10_000_000),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    // A file read of about 3 KB, typical of a coding agent's tool results.
    let read_file = Arc::new(ToolDefinition::new(
        "Read a file",
        json!({"type":"object","properties":{"path":{"type":"string"}}})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(|input, _| {
            Box::pin(async move {
                let path = input["path"].as_str().unwrap_or_default().to_owned();
                Ok(ToolOutcome::Value(json!({
                    "path": path,
                    "content": format!("// {path}\n{}", "fn handler() -> Result<(), Error> { Ok(()) }\n".repeat(70)),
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
}

fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalId":"alice","principalType":"user"})).unwrap()
}

struct Host {
    database: Arc<SqliteStore>,
    engine: Arc<Engine>,
    runtime: Arc<SessionRuntime>,
}

impl Host {
    async fn open(path: &Path) -> Self {
        let database = Arc::new(SqliteStore::open(path).await.unwrap());
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        let engine = Engine::new(
            database.clone(),
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(1),
                park_after: Duration::ZERO,
                step_retry_delay: Duration::from_millis(1),
                ..EngineConfig::for_deployment("session-store-growth")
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

    async fn drive(&self, id: &str) {
        // Each publication re-reads the session's delivery journal, so later steps take longer
        // in a debug build; the bound only catches a stuck drive.
        tokio::time::timeout(Duration::from_secs(180), self.engine.drive(id))
            .await
            .expect("session drive")
            .unwrap();
    }

    async fn start(&self, message: &str) -> String {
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
        self.drive(&id).await;
        id
    }

    async fn send(&self, id: &str, message: &str) {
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
        self.drive(id).await;
    }

    /// Bytes the store holds for the journal: event and step rows plus any stored pieces.
    async fn journal_bytes(&self) -> u64 {
        let mut total = 0u64;
        for table in ["events", "steps", "step_payloads"] {
            let exists: Option<String> =
                sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table' AND name=?")
                    .bind(table)
                    .fetch_optional(self.database.pool())
                    .await
                    .unwrap();
            if exists.is_none() {
                continue;
            }
            let row = sqlx::query(&format!(
                "SELECT COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) AS bytes FROM {table}"
            ))
            .fetch_one(self.database.pool())
            .await
            .unwrap();
            total += row.get::<i64, _>("bytes") as u64;
        }
        total
    }

    async fn turn_steps(&self, id: &str) -> usize {
        self.database
            .list_steps(id)
            .await
            .unwrap()
            .into_iter()
            .filter(|step| step.step_name == "turnStep")
            .count()
    }

    async fn journal(&self, id: &str) -> (Value, Value) {
        let steps = self.database.list_steps(id).await.unwrap();
        let events = self.database.list_events(id, 0, usize::MAX).await.unwrap();
        (
            serde_json::to_value(steps).unwrap(),
            serde_json::to_value(events).unwrap(),
        )
    }

    async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        self.database.pool().close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_bytes_per_model_step_stay_flat_and_reopen_replays_the_same_history() {
    let model = Arc::new(Model::default());
    install(model.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");

    let host = Host::open(&path).await;
    let mut per_turn = Vec::new();
    let mut before = host.journal_bytes().await;
    let id = host.start("Turn 0: please look through the code.").await;
    let mut steps_before = 0;
    for turn in 0..TURNS {
        if turn > 0 {
            host.send(&id, &format!("Turn {turn}: keep going.")).await;
        }
        let after = host.journal_bytes().await;
        let steps = host.turn_steps(&id).await;
        let new_steps = steps - steps_before;
        assert!(
            new_steps >= STEPS_PER_TURN,
            "turn {turn} ran {new_steps} steps"
        );
        per_turn.push((after - before) / new_steps as u64);
        before = after;
        steps_before = steps;
    }
    let total_steps = steps_before;
    let total = host.journal_bytes().await;
    eprintln!(
        "session-store-growth: {total_steps} turn steps, {total} journal bytes, bytes per step by turn: {per_turn:?}"
    );
    let journal = host.journal(&id).await;
    let requests_before = model.requests.lock().unwrap().len();
    let last_request = model.requests.lock().unwrap().last().cloned().unwrap();
    host.close().await;

    // A fresh pool and Engine over the same file read the identical journal, and the next model
    // call continues from exactly the history the model saw before the reopen.
    let host = Host::open(&path).await;
    assert_eq!(
        host.journal(&id).await,
        journal,
        "reopened journal reads identically"
    );
    host.send(&id, "After reopen: one more turn.").await;
    let resumed = model.requests.lock().unwrap()[requests_before].clone();
    let before_messages = last_request.as_array().unwrap();
    let resumed_messages = resumed.as_array().unwrap();
    assert!(resumed_messages.len() > before_messages.len());
    assert_eq!(
        &resumed_messages[..before_messages.len()],
        &before_messages[..],
        "the model sees the same history after the store reopens"
    );
    host.close().await;

    // History grows every turn; the bytes added per step must not grow with it. The last turn's
    // steps may cost at most twice the first turn's.
    let first = per_turn[0];
    let last = *per_turn.last().unwrap();
    assert!(
        last <= first * 2,
        "bytes per step grew with history: first turn {first}, last turn {last} ({per_turn:?})"
    );
}
