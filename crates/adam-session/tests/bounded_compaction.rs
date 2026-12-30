//! Actual bounded compaction through a compiled native Session, paid usage checkpoints and SQLite.
//! Reopen uses a fresh pool/Engine in this process; no restored history is manufactured.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::ContextReaderExt;
use adam_context::keys::{AUTH_KEY, RuntimeModelReference, SESSION_ID_KEY};
use adam_definitions::agent::{AgentDefinition, Compaction, ModelInstance};
use adam_definitions::sandbox::{
    OwnSandboxDefinition, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSource,
    SandboxDefinition,
};
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_harness::compaction_prompt::COMPACTION_SYSTEM_PROMPT;
use adam_harness::token_estimate::estimate_tokens;
use adam_harness::turn_tag_state::{TurnUsageState, get_turn_usage_state};
use adam_model::resolve::ModelResolver;
use adam_model::{
    FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart, ModelUsage,
};
use adam_protocol::{
    DeliverPayload, FileData, RunMode, SendCommand, SessionAuthContext, SessionCommand,
    TaggedFileData, UserContent, UserContentPart,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::durable_session_store::DurableSessionState;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StepStatus, WorkflowRegistry, WorldStore,
};
use futures::FutureExt;
use serde_json::{Value, json};

const WINDOW: u64 = 8_192;
const START: &str = "CURRENT-REQUEST-START-😀";
const END: &str = "CURRENT-REQUEST-END-🦀";
const MIDDLE: &str = "CUT-MIDDLE-EVIDENCE";
const EFFECT: &str = "TOOL-EVIDENCE-COMMITTED";
const OMIT_FILE: &str = "a file in this message was omitted during context compaction";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    TextClip,
    TextShort,
    Multipart,
    Tool,
    Floor,
}

#[derive(Clone)]
struct Observation {
    scenario: Scenario,
    summaries: Vec<ModelRequest>,
    ordinary: Vec<ModelRequest>,
    effects: usize,
    principals: Vec<String>,
}
#[derive(Default)]
struct Model(Mutex<BTreeMap<String, Observation>>);
impl Model {
    fn register(&self, id: &str, scenario: Scenario) {
        assert!(
            self.0
                .lock()
                .unwrap()
                .insert(
                    id.into(),
                    Observation {
                        scenario,
                        summaries: vec![],
                        ordinary: vec![],
                        effects: 0,
                        principals: vec![],
                    }
                )
                .is_none()
        );
    }
    fn observation(&self, id: &str) -> Observation {
        self.0.lock().unwrap()[id].clone()
    }
    fn effect(&self, id: &str) {
        self.0.lock().unwrap().get_mut(id).unwrap().effects += 1;
    }
}

fn parts(text: String) -> Vec<ModelStreamPart> {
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
fn body(request: &ModelRequest) -> String {
    serde_json::to_string(&request.messages).unwrap()
}
fn estimated_request(request: &ModelRequest) -> f64 {
    estimate_tokens(&request.system)
        + estimate_tokens(&request.messages)
        + estimate_tokens(&request.tools)
}
impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "bounded-compaction-paid"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let context = adam_context::current_context().unwrap();
        let (id, principal) = {
            let context = context.lock();
            (
                context.get(&SESSION_ID_KEY).cloned().unwrap(),
                context
                    .get(&AUTH_KEY)
                    .cloned()
                    .flatten()
                    .unwrap()
                    .principal_id,
            )
        };
        let summary = request
            .system
            .iter()
            .any(|system| system.content.starts_with(&COMPACTION_SYSTEM_PROMPT[..40]));
        let observed = {
            let mut state = self.0.lock().unwrap();
            let observed = state
                .get_mut(&id)
                .expect("register actual native session before driving it");
            observed.principals.push(principal);
            if summary {
                observed.summaries.push(request.clone());
            } else {
                observed.ordinary.push(request.clone());
            }
            observed.clone()
        };
        let tool = !summary && observed.scenario == Scenario::Tool && observed.ordinary.len() == 1;
        let mut output = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
        if summary {
            let prompt = body(&request);
            let text = match observed.scenario {
                Scenario::TextClip => {
                    assert!(
                        prompt.contains(MIDDLE),
                        "actual cut-out request middle reaches the paid summarizer"
                    );
                    format!(
                        "SUMMARY-MIDDLE-PRESERVED {} SUMMARY-END",
                        "bounded summary 😀 ".repeat(30_000)
                    )
                }
                Scenario::TextShort => {
                    assert!(prompt.contains(MIDDLE));
                    "Short summary of the actual cut-out middle evidence.".into()
                }
                Scenario::Tool => {
                    assert!(
                        prompt.contains(EFFECT),
                        "summary receives actual executed tool evidence"
                    );
                    format!("Summary of actual {EFFECT}, prior narration and the original request.")
                }
                Scenario::Multipart => {
                    assert!(prompt.contains(MIDDLE));
                    "Summary of actual multipart middle evidence.".into()
                }
                Scenario::Floor => panic!("irreducible protected input must not open a summary"),
            };
            output.extend(parts(text));
        } else {
            assert!(
                estimated_request(&request) <= WINDOW as f64,
                "actual ordinary provider request includes fixed system/tool envelope and must fit: {}",
                estimated_request(&request)
            );
            if tool {
                output.extend(parts("Actual pre-tool narration. ".repeat(5_000)));
                output.push(ModelStreamPart::ToolCall {
                    tool_call_id: "bounded-effect-call".into(),
                    tool_name: "effect".into(),
                    input: json!({}),
                    raw_input: "{}".into(),
                    provider_executed: false,
                    invalid: None,
                    provider_metadata: None,
                });
            } else {
                output.extend(parts(format!("ACTUAL-FINAL-{}", observed.ordinary.len())));
            }
        }
        output.push(ModelStreamPart::Finish {
            finish_reason: if tool {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage: if summary {
                ModelUsage {
                    input_tokens: 11,
                    output_tokens: 3,
                    cache_read_tokens: 2,
                    cache_write_tokens: 1,
                    ..Default::default()
                }
            } else {
                ModelUsage {
                    input_tokens: 7,
                    output_tokens: 2,
                    ..Default::default()
                }
            },
            provider_metadata: Some(
                json!({"gateway":{"cost":if summary {0.25} else {0.125}}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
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

/// Attachment staging can probe availability but cannot reach a host sandbox/provider.
struct UnavailableSandbox;
impl SandboxBackend for UnavailableSandbox {
    fn name(&self) -> &str {
        "bounded-compaction-unavailable"
    }
    fn create(
        &self,
        _: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async { Err("No resource exists in this fixture sandbox.".into()) })
    }
    fn prewarm(
        &self,
        _: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async { Err("No prewarm resource exists in this fixture sandbox.".into()) })
    }
}
async fn install(model: Arc<Model>) {
    adam_session::install_default_model_resolver(Arc::new(Resolver(model.clone())));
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
    input.name = Some("bounded-compaction".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        model_context_window_tokens: Some(WINDOW),
        compaction: Some(Compaction {
            threshold_percent: Some(0.6),
            ..Default::default()
        }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    let effect = Arc::new(ToolDefinition::new(
        "Record actual evidence once",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(move |_, ctx| {
            let model = model.clone();
            Box::pin(async move {
                assert_eq!(
                    ctx.session().auth.current.as_ref().unwrap().principal_id,
                    "alice"
                );
                model.effect(&ctx.session().id);
                Ok(ToolOutcome::Value(
                    json!({"evidence":EFFECT.repeat(20_000)}),
                ))
            })
        }),
    ));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/effect.ts",
        move || Ok(Export::Tool(effect.clone())),
    ));
    let sandbox = Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
        backend: Some(SandboxBackendSource::Value(Arc::new(UnavailableSandbox))),
        description: None,
        on_session: None,
        bootstrap: None,
        revalidation_key: None,
    }));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "sandbox.ts",
        move || Ok(Export::Sandbox(sandbox.clone())),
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
                ..EngineConfig::for_deployment("bounded-compaction")
            },
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                session_timeout_ms: Some(None),
                model_calls_per_step: 5,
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
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, self.engine.drive(id))
            .await
            .expect("bounded native drive")
            .unwrap();
    }
    async fn start(
        &self,
        model: &Model,
        scenario: Scenario,
        message: UserContent,
        client: Option<Vec<String>>,
    ) -> String {
        let handle = self
            .runtime
            .create_session(RunInput::new(
                adam_channel::ChannelAdapter::bare("http"),
                Some(actor()),
                RunInputMessage {
                    message: Some(message),
                    client_context: client,
                    ..Default::default()
                },
                RunMode::Conversation,
            ))
            .await
            .unwrap();
        let id = handle.session_id;
        drop(handle.events);
        model.register(&id, scenario);
        self.drive(&id).await;
        id
    }
    async fn send(&self, id: &str, text: &str, context: Option<Vec<String>>) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(actor())),
                    payload: DeliverPayload {
                        message: Some(UserContent::text(text)),
                        context,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        self.drive(id).await;
    }
    async fn checkpoint_result(&self, id: &str) -> DurableStepResult {
        self.database
            .list_steps(id)
            .await
            .unwrap()
            .into_iter()
            .rev()
            .find_map(|step| {
                if step.step_name != "turnStep" || step.status != StepStatus::Completed {
                    return None;
                }
                let result: DurableStepResult = serde_json::from_value(step.output?).unwrap();
                Some(result)
            })
            .expect("real completed native turn checkpoint")
    }
    async fn checkpoint(&self, id: &str) -> DurableSessionState {
        self.checkpoint_result(id).await.fields.session_state
    }
    async fn chunks(&self, id: &str, stream: &str) -> Vec<Value> {
        let tail = self
            .database
            .stream_info(id, stream)
            .await
            .unwrap()
            .tail_index;
        if tail < 0 {
            return vec![];
        }
        self.database
            .stream_chunks(id, stream, 0, (tail + 1) as usize)
            .await
            .unwrap()
            .chunks
            .into_iter()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .collect()
    }
    async fn events(&self, id: &str) -> Vec<Value> {
        self.chunks(id, "default").await
    }
    async fn receipts(&self, id: &str) -> Vec<Value> {
        let mut rows = vec![];
        for stream in self.database.list_streams(id).await.unwrap() {
            if stream.contains("eve.internal.session-usage-handoff") {
                rows.extend(self.chunks(id, &stream).await);
            }
        }
        rows
    }
    async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        self.database.pool().close().await;
    }
}

fn text_part(text: impl Into<String>) -> UserContentPart {
    UserContentPart::Text {
        text: text.into(),
        provider_options: None,
    }
}
fn huge_text() -> String {
    format!(
        "{START} {} {END}",
        format!("{MIDDLE} multilingual-😀🦀 ").repeat(12_000)
    )
}
fn multipart() -> UserContent {
    let parts = vec![
        text_part(START),
        UserContentPart::File {
            // This is opaque provider reference JSON, not fetched bytes, a sandbox path or an external URL.
            data: FileData::Tagged(TaggedFileData::Reference {
                reference: json!({"opaque-bulk":"REF-NOT-FOR-FINAL-MODEL".repeat(15_000)}),
            }),
            filename: Some("oversized.pdf".into()),
            media_type: "application/pdf".into(),
            provider_options: None,
        },
        text_part(format!("{MIDDLE} 😀 ").repeat(12_000)),
        text_part(END),
    ];
    assert!(
        estimate_tokens(&parts) > WINDOW as f64,
        "the native typed reference consumes serialized request budget"
    );
    UserContent::Parts(parts)
}
fn usage(state: &DurableSessionState) -> TurnUsageState {
    get_turn_usage_state(state.session_state()).unwrap()
}
fn count(events: &[Value], name: &str) -> usize {
    events.iter().filter(|event| event["type"] == name).count()
}
fn assert_one_turn(events: &[Value]) {
    assert_eq!(count(events, "turn.started"), 1);
    assert_eq!(count(events, "turn.completed"), 1);
    assert_eq!(count(events, "turn.failed"), 0);
    assert_eq!(count(events, "session.failed"), 0);
    let started = events
        .iter()
        .find(|event| event["type"] == "turn.started")
        .unwrap();
    let completed = events
        .iter()
        .find(|event| event["type"] == "turn.completed")
        .unwrap();
    assert_eq!(started["data"]["turnId"], completed["data"]["turnId"]);
}
fn assert_summary_usage(state: &DurableSessionState, ordinary: usize) {
    let totals = usage(state).session;
    assert_eq!(totals.input_tokens, 14 + ordinary as u64 * 7);
    assert_eq!(totals.output_tokens, 3 + ordinary as u64 * 2);
    assert_eq!(totals.cache_read_tokens, 2);
    assert_eq!(totals.cache_write_tokens, 1);
    assert_eq!(totals.cost_usd, 0.25 + ordinary as f64 * 0.125);
}
fn assert_replay(request: &ModelRequest) {
    let rendered = body(request);
    assert!(rendered.contains(START) && rendered.contains(END));
    assert!(
        rendered.contains(
            "characters from the middle of this message were cut during context compaction"
        )
    );
    assert!(estimated_request(request) <= WINDOW as f64);
}

async fn compact_and_reopen(model: &Model, scenario: Scenario, message: UserContent) {
    let mut directory = tempfile::tempdir().unwrap();
    directory.disable_cleanup(true);
    eprintln!(
        "BOUNDED_COMPACTION_SQLITE {scenario:?} {}",
        directory.path().display()
    );
    let path = directory.path().join("session.sqlite");
    let host = Host::open(&path).await;
    let id = host.start(model, scenario, message, None).await;
    let observed = model.observation(&id);
    assert_eq!(
        observed.summaries.len(),
        1,
        "one actual summary generate, never one for every fitting-tail retry"
    );
    let ordinary = if scenario == Scenario::Tool { 2 } else { 1 };
    assert_eq!(observed.ordinary.len(), ordinary);
    assert!(
        observed
            .principals
            .iter()
            .all(|principal| principal == "alice")
    );
    let events = host.events(&id).await;
    assert_one_turn(&events);
    assert_eq!(count(&events, "compaction.completed"), 1);
    let state = host.checkpoint(&id).await;
    assert_summary_usage(&state, ordinary);
    if scenario == Scenario::Tool {
        assert_eq!(observed.effects, 1);
        assert_eq!(count(&events, "action.result"), 1);
        assert!(body(observed.ordinary.last().unwrap()).contains(EFFECT));
    } else {
        assert_replay(&observed.ordinary[0]);
        if scenario == Scenario::Multipart {
            let final_request = body(&observed.ordinary[0]);
            assert!(final_request.contains(OMIT_FILE));
            assert!(!final_request.contains("REF-NOT-FOR-FINAL-MODEL"));
            for message in &observed.ordinary[0].messages {
                let value = serde_json::to_value(message).unwrap();
                if let Some(parts) = value["content"].as_array() {
                    assert!(
                        parts
                            .iter()
                            .all(|part| !matches!(part["type"].as_str(), Some("file" | "image")))
                    );
                }
            }
        }
    }
    let checkpoint = host.checkpoint_result(&id).await;
    assert_eq!(
        serde_json::to_value(checkpoint.settled().unwrap().usage.as_ref().unwrap()).unwrap(),
        json!({
            "inputTokens": 14 + ordinary * 7,
            "outputTokens": 3 + ordinary * 2,
            "cacheReadTokens": 2,
            "cacheWriteTokens": 1,
            "costUsd": 0.25 + ordinary as f64 * 0.125,
        }),
        "successful automatic compaction commits typed summary and ordinary usage in the native settled checkpoint"
    );
    let receipts = host.receipts(&id).await;
    // A successful step still keeps its known usage before the native checkpoint, so a lost
    // checkpoint cannot drop paid spend. Successful work leaves only first-attempt receipts
    // whose every reserved model call was observed.
    assert!(
        !receipts.is_empty()
            && receipts.iter().all(|receipt| {
                receipt["run_id"] == id.as_str()
                    && receipt["attempt"] == 1
                    && receipt["reserved"].as_u64()
                        == receipt["observations"]
                            .as_array()
                            .map(|observations| observations.len() as u64)
            }),
        "successful automatic work keeps only complete first-attempt usage: {receipts:#?}"
    );
    host.close().await;
    let host = Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(host.checkpoint_result(&id).await, checkpoint);
    assert_eq!(usage(&host.checkpoint(&id).await), usage(&state));
    assert_eq!(host.events(&id).await, events);
    assert_eq!(host.receipts(&id).await, receipts);
    assert_eq!(model.observation(&id).summaries.len(), 1);
    assert_eq!(
        model.observation(&id).ordinary.len(),
        ordinary,
        "adoption is not a new provider call"
    );
    if matches!(scenario, Scenario::Tool | Scenario::TextShort) {
        host.send(
            &id,
            "A real small follow-up after the original result",
            Some(vec!["CORRECTION-CONTEXT-AFTER-REOPEN".into()]),
        )
        .await;
        let after = model.observation(&id);
        assert_eq!(
            after.summaries.len(),
            1,
            "unchanged compacted work is not summarized again for a small follow-up"
        );
        assert_eq!(after.ordinary.len(), ordinary + 1);
        assert_eq!(after.effects, usize::from(scenario == Scenario::Tool));
        let prompt = body(after.ordinary.last().unwrap());
        assert!(prompt.contains("CORRECTION-CONTEXT-AFTER-REOPEN"));
        assert!(prompt.contains("A real small follow-up"));
        if scenario == Scenario::Tool {
            assert!(prompt.contains(EFFECT));
        } else {
            assert!(prompt.contains(START) && prompt.contains(END));
        }
        assert!(
            after
                .principals
                .iter()
                .all(|principal| principal == "alice")
        );
        assert_summary_usage(&host.checkpoint(&id).await, ordinary + 1);
    }
    assert_eq!(
        host.database.get_run(&id).await.unwrap().status,
        RunStatus::Running
    );
    host.close().await;
}

async fn floor_and_later_input(model: &Model) {
    let mut directory = tempfile::tempdir().unwrap();
    directory.disable_cleanup(true);
    eprintln!(
        "BOUNDED_COMPACTION_SQLITE Floor {}",
        directory.path().display()
    );
    let host = Host::open(&directory.path().join("session.sqlite")).await;
    let id = host
        .start(
            model,
            Scenario::Floor,
            UserContent::text("FLOOR-ORIGINAL-OWNED-INPUT"),
            Some(vec!["EPHEMERAL-PROTECTED-CLIENT-CONTEXT ".repeat(10_000)]),
        )
        .await;
    let observed = model.observation(&id);
    assert!(observed.summaries.is_empty() && observed.ordinary.is_empty());
    let events = host.events(&id).await;
    assert_eq!(count(&events, "turn.failed"), 1);
    assert_eq!(count(&events, "session.failed"), 0);
    assert_eq!(count(&events, "compaction.requested"), 0);
    let checkpoint = host.checkpoint(&id).await;
    let history = serde_json::to_string(&checkpoint.session().history).unwrap();
    assert!(history.contains("FLOOR-ORIGINAL-OWNED-INPUT"));
    assert!(!history.contains("EPHEMERAL-PROTECTED-CLIENT-CONTEXT"));
    host.send(&id, "A smaller real follow-up retains this session", None)
        .await;
    let observed = model.observation(&id);
    assert!(observed.summaries.is_empty());
    assert_eq!(observed.ordinary.len(), 1);
    assert!(body(&observed.ordinary[0]).contains("A smaller real follow-up"));
    assert_eq!(count(&host.events(&id).await, "turn.failed"), 1);
    assert_eq!(
        host.database.get_run(&id).await.unwrap().status,
        RunStatus::Running
    );
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_bounded_compaction_replays_current_input_caps_once_and_adopts_paid_checkpoints_after_sqlite_reopen()
 {
    let model = Arc::new(Model::default());
    install(model.clone()).await;
    let outcome = std::panic::AssertUnwindSafe(async {
        compact_and_reopen(&model, Scenario::TextShort, UserContent::text(huge_text())).await;
        compact_and_reopen(&model, Scenario::TextClip, UserContent::text(huge_text())).await;
        compact_and_reopen(&model, Scenario::Multipart, multipart()).await;
        compact_and_reopen(
            &model,
            Scenario::Tool,
            UserContent::text("Run the actual inline evidence tool once"),
        )
        .await;
        floor_and_later_input(&model).await;
    })
    .catch_unwind()
    .await;
    if let Err(error) = outcome {
        std::panic::resume_unwind(error);
    }
}
