//! A session's delivery state reuses its already verified journal prefix between loads, and
//! rebuilds from the start whenever that prefix can no longer be trusted: a purged run, a
//! reopened store, a rewritten or truncated journal. A journal extended by another writer is
//! reused and matches a full rebuild.
#![allow(clippy::disallowed_methods)]
#[allow(dead_code)]
mod support;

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
use adam_session::session::delivery_state::{cache, forget_for_test, load_for_test};
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::store::PUBLICATION_RECEIPTS_STREAM;
use adam_workflow::{Engine, EngineConfig, SharedStore, SqliteStore, WorkflowRegistry};
use serde_json::{Value, json};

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
        Self::open_with(path, |database| database).await
    }

    /// Opens the host with the engine's store wrapped by `wrap`, such as a fault-injecting store.
    async fn open_with(path: &Path, wrap: impl FnOnce(SharedStore) -> SharedStore) -> Self {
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
        self.deliver(id, message).await;
        self.drive(id).await;
    }

    /// Delivers `message` to the session without driving its run.
    async fn deliver(&self, id: &str, message: &str) {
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

    async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        self.database.pool().close().await;
    }
}

impl Host {
    /// The store as sessions see it, through the engine.
    fn shared(&self) -> SharedStore {
        self.engine.store().clone()
    }

    /// Loads the delivery state and reports whether that load rebuilt from the start.
    async fn load(
        &self,
        id: &str,
    ) -> (
        bool,
        Option<(adam_workflow::store::SessionTerminalState, usize)>,
    ) {
        let before = cache::full_rebuilds();
        let loaded = load_for_test(&self.shared(), id).await.ok().flatten();
        (cache::full_rebuilds() > before, loaded)
    }

    /// The same load from scratch, for comparison.
    async fn rebuilt(
        &self,
        id: &str,
    ) -> Option<(adam_workflow::store::SessionTerminalState, usize)> {
        forget_for_test(id);
        load_for_test(&self.shared(), id).await.ok().flatten()
    }

    async fn receipts(&self, id: &str) -> i64 {
        sqlx::query_scalar("SELECT chunk_count FROM streams WHERE run_id = ? AND name = ?")
            .bind(id)
            .bind(PUBLICATION_RECEIPTS_STREAM)
            .fetch_one(self.database.pool())
            .await
            .unwrap()
    }

    async fn receipt(&self, id: &str, index: i64) -> Vec<u8> {
        sqlx::query_scalar(
            "SELECT bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx = ?",
        )
        .bind(id)
        .bind(PUBLICATION_RECEIPTS_STREAM)
        .bind(index)
        .fetch_one(self.database.pool())
        .await
        .unwrap()
    }

    async fn set_receipt(&self, id: &str, index: i64, bytes: &[u8]) {
        sqlx::query("UPDATE stream_chunks SET bytes = ? WHERE run_id = ? AND name = ? AND idx = ?")
            .bind(bytes)
            .bind(id)
            .bind(PUBLICATION_RECEIPTS_STREAM)
            .bind(index)
            .execute(self.database.pool())
            .await
            .unwrap();
    }

    async fn set_receipt_count(&self, id: &str, count: i64) {
        sqlx::query("UPDATE streams SET chunk_count = ? WHERE run_id = ? AND name = ?")
            .bind(count)
            .bind(id)
            .bind(PUBLICATION_RECEIPTS_STREAM)
            .execute(self.database.pool())
            .await
            .unwrap();
    }

    async fn set_expired(&self, id: &str, expired: bool) {
        sqlx::query("UPDATE runs SET expired_at = ? WHERE run_id = ?")
            .bind(expired.then(|| chrono::Utc::now().to_rfc3339()))
            .bind(id)
            .execute(self.database.pool())
            .await
            .unwrap();
    }
}

/// One test: the rebuild counter is process-wide.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_verified_prefix_is_reused_only_while_the_journal_still_holds_it() {
    let model = Arc::new(Model::default());
    install(model.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");
    let host = Host::open(&path).await;
    let id = host.start("Turn 0: please look through the code.").await;
    host.send(&id, "Turn 1: keep going.").await;

    // Turn steps reuse the prefix: a whole turn needs no rebuild. Between turns the run keeps
    // only its compact prefix, and the next load reads just the records written since.
    let rebuilds = cache::full_rebuilds();
    host.send(&id, "Turn 2: keep going.").await;
    assert_eq!(
        cache::full_rebuilds(),
        rebuilds,
        "a turn reuses the verified prefix"
    );
    let (runs, kept) = cache::kept_runs();
    assert_eq!(runs, 1, "the waiting run keeps its compact prefix");
    assert!(kept < 4 << 20, "the compact prefix is small ({kept} bytes)");
    // The kept prefix holds turn records compacted (input replaced by its digest). The next load
    // validates the new records against that compacted prefix, and matches a full rebuild.
    let (compacted, _) = cache::kept_bindings(&id);
    assert!(compacted > 0, "turn records are kept compacted");
    let (rebuilt, loaded) = host.load(&id).await;
    assert!(!rebuilt);
    assert_eq!(
        loaded,
        host.rebuilt(&id).await,
        "reuse matches a full rebuild"
    );

    // The byte budgets count events by their parsed size, estimated from each event's JSON
    // text without building its tree: for a real run's events it stays at or a little above
    // the tree's size.
    let events = host.shared().list_events(&id, 0, 500).await.unwrap();
    assert!(events.len() > 10);
    let trees: usize = events
        .iter()
        .map(|event| {
            adam_workflow::retained::json_value_bytes(&serde_json::to_value(event).unwrap())
        })
        .sum();
    let estimate = adam_workflow::retained::parsed_json_bytes(&events);
    assert!(
        trees <= estimate && estimate <= trees + trees / 5,
        "{estimate} for trees of {trees}"
    );

    // A rewritten last record is never reused: the rebuild checks it and refuses it.
    let last = host.receipts(&id).await - 1;
    let original = host.receipt(&id, last).await;
    host.load(&id).await;
    let mut tampered = original.clone();
    let position = tampered.iter().position(|byte| *byte == b'1').unwrap();
    tampered[position] = b'2';
    host.set_receipt(&id, last, &tampered).await;
    let (rebuilt, loaded) = host.load(&id).await;
    assert!(rebuilt, "a rewritten record forces a full rebuild");
    assert_eq!(loaded, None, "the rewritten journal fails verification");
    host.set_receipt(&id, last, &original).await;
    let (rebuilt, restored) = host.load(&id).await;
    assert!(rebuilt);
    assert!(restored.is_some());

    // A truncated journal is rebuilt from the start, not served from the longer prefix.
    host.load(&id).await;
    host.set_receipt_count(&id, last).await;
    let (rebuilt, truncated) = host.load(&id).await;
    assert!(rebuilt, "a truncated journal forces a full rebuild");
    assert_eq!(
        truncated.as_ref().map(|(_, count)| *count),
        Some(last as usize)
    );
    host.set_receipt_count(&id, last + 1).await;

    // A purged run is not served from the prefix, and its prefix is dropped.
    host.load(&id).await;
    host.set_expired(&id, true).await;
    let (_, purged) = host.load(&id).await;
    assert_eq!(purged, None, "a purged run has no delivery state");
    host.set_expired(&id, false).await;
    let (rebuilt, _) = host.load(&id).await;
    assert!(rebuilt, "the purge dropped the prefix");

    // Another writer extends the journal: the prefix still matches, so only the new records
    // are checked, and the result equals a full rebuild.
    let (_, before) = host.load(&id).await;
    let other = Host::open(&path).await;
    other.send(&id, "Turn 3: from another writer.").await;
    other.close().await;
    let (rebuilt, extended) = host.load(&id).await;
    assert!(!rebuilt, "an extended journal reuses its verified prefix");
    assert!(extended.as_ref().unwrap().1 > before.unwrap().1);
    assert_eq!(extended, host.rebuilt(&id).await);
    host.close().await;

    // A conversation reopened from the database continues: a new store instance rebuilds on its
    // first load, takes a new turn that sees the whole earlier history, and its state equals a
    // full rebuild.
    let reopened = Host::open(&path).await;
    let (rebuilt, loaded) = reopened.load(&id).await;
    assert!(rebuilt, "a reopened store rebuilds");
    let before = loaded.unwrap().1;
    let requests = model.requests.lock().unwrap().len();
    reopened.send(&id, "Turn 4: after reopening.").await;
    let (_, continued) = reopened.load(&id).await;
    assert!(
        continued.as_ref().unwrap().1 > before,
        "the reopened turn published"
    );
    assert_eq!(continued, reopened.rebuilt(&id).await);
    let prompt = model.requests.lock().unwrap()[requests].to_string();
    for earlier in ["Turn 0", "Turn 1", "Turn 2", "Turn 3", "Turn 4"] {
        assert!(prompt.contains(earlier), "the reopened turn sees {earlier}");
    }
    reopened.close().await;

    old_format_journal_loads_and_continues().await;
    lost_acknowledgement_recovers_a_committed_turn_publication().await;
    an_interrupted_run_that_resumes_reads_only_new_records().await;
    a_session_that_ends_rebuilds_its_journal_once().await;
}

/// A session's finalization runs after its loop returned, and loads the delivery state again.
/// The run is not ended until that finalization commits, so those loads reuse the verified
/// prefix: the whole session rebuilds its journal once, on its first load.
async fn a_session_that_ends_rebuilds_its_journal_once() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(&dir.path().join("ending.sqlite")).await;
    let rebuilds = cache::full_rebuilds();
    let handle = host
        .runtime
        .create_session(RunInput::new(
            adam_channel::ChannelAdapter::bare("http"),
            Some(actor()),
            RunInputMessage {
                message: Some(UserContent::text("Task: look through the code.")),
                ..Default::default()
            },
            RunMode::Task,
        ))
        .await
        .unwrap();
    let id = handle.session_id;
    drop(handle.events);
    host.drive(&id).await;
    assert_eq!(
        cache::full_rebuilds() - rebuilds,
        1,
        "finalization reuses the prefix the turn verified"
    );
    assert_eq!(
        cache::kept_bindings(&id),
        (0, 0),
        "the ended run keeps nothing"
    );
    host.close().await;
}

/// A run interrupted before a terminal state is not an ended run: here its store is unreachable
/// in the middle of a turn, and its execution fails. When the store is back the same process
/// resumes the run, which still keeps its verified prefix, so the next turn reads only the
/// records written since instead of rebuilding the journal.
async fn an_interrupted_run_that_resumes_reads_only_new_records() {
    use adam_workflow::WorldStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interrupted-run.sqlite");
    let observed = std::sync::OnceLock::new();
    let host = Host::open_with(&path, |database| {
        let store = support::observed_store::ObservedStore::new(database);
        observed.set(store.clone()).ok();
        store
    })
    .await;
    let store = observed.get().unwrap();
    let id = host.start("Turn 0: please look through the code.").await;
    host.send(&id, "Turn 1: keep going.").await;

    // The store goes away during turn 2: journal reads and every append of the run fail.
    host.deliver(&id, "Turn 2: keep going.").await;
    store.fail_stream_reads("store outage");
    store.fail_when("store outage", |_| true);
    let outage = host.engine.drive(&id).await;
    assert!(outage.is_err(), "the run's execution failed: {outage:?}");
    let run = host.database.get_run(&id).await.unwrap();
    assert!(!run.is_terminal(), "the interrupted run did not end");

    // The store is back: the run resumes in the same process and finishes the turn.
    store.disarm();
    host.drive(&id).await;
    let (_, resumed) = host.load(&id).await;
    assert!(resumed.is_some(), "the resumed run's journal verifies");

    let rebuilds = cache::full_rebuilds();
    let before = host.receipts(&id).await;
    host.send(&id, "Turn 3: keep going.").await;
    assert!(host.receipts(&id).await > before, "turn 3 published");
    assert_eq!(
        cache::full_rebuilds(),
        rebuilds,
        "the turn after an interruption and a resume reads only new records"
    );
    let (compacted, _) = cache::kept_bindings(&id);
    assert!(compacted > 0, "the resumed run keeps its compact prefix");
    let (rebuilt, loaded) = host.load(&id).await;
    assert!(!rebuilt, "a load after the turn reuses the prefix");
    assert_eq!(loaded, host.rebuilt(&id).await);
    host.close().await;
}

/// A turn publication that committed before its acknowledgement was lost is recovered from its
/// stored record, although loaded records are compacted in memory: the step completes in the
/// same attempt, and the journal holds each publication once.
async fn lost_acknowledgement_recovers_a_committed_turn_publication() {
    use adam_workflow::WorldStore;
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lost-ack.sqlite");
    let observed = std::sync::OnceLock::new();
    let host = Host::open_with(&path, |database| {
        let store = support::observed_store::ObservedStore::new(database);
        observed.set(store.clone()).ok();
        store
    })
    .await;
    // Lose the acknowledgement of the first publication of turn 1.
    let fired = Arc::new(AtomicBool::new(false));
    observed
        .get()
        .unwrap()
        .observe_stream_writes_with_after_fault("lost acknowledgement", move |entry| {
            entry.token.as_deref() == Some("default")
                && entry
                    .payload
                    .as_ref()
                    .is_some_and(|payload| payload.to_string().contains("\"turnId\":\"turn_1\""))
                && !fired.swap(true, Ordering::SeqCst)
        });
    let id = host.start("Turn 0: please look through the code.").await;
    host.send(&id, "Turn 1: keep going.").await;
    assert!(
        observed
            .get()
            .unwrap()
            .log()
            .iter()
            .any(|entry| entry.faulted),
        "one committed publication lost its acknowledgement"
    );
    let run = host.database.get_run(&id).await;
    assert!(
        run.is_ok_and(|run| run.status != adam_workflow::RunStatus::Failed),
        "the turn recovered and its run is still live"
    );
    // Recovery happens inside the same attempt: no step failed and ran again.
    for step in host.database.list_steps(&id).await.unwrap() {
        assert_eq!(
            step.attempt, 1,
            "{} recovered without a retry",
            step.step_name
        );
    }
    let (_, loaded) = host.load(&id).await;
    let (_, records) = loaded.expect("the journal verifies");
    assert_eq!(records as i64, host.receipts(&id).await);
    let mut keys = std::collections::HashSet::new();
    for index in 0..host.receipts(&id).await {
        let bytes = host.receipt(&id, index).await;
        if let Ok(record) = adam_workflow::store::PublicationRecord::decode(&bytes, index as u64) {
            assert!(
                keys.insert(format!("{:?}", record.key)),
                "each publication is stored once"
            );
        }
    }
    host.close().await;
}

/// The session in the fixture: written by the code before this change, so each of its
/// publication records carries the turn's whole input.
const OLD_FORMAT_SESSION: &str = "wrun_01M96Q3B3P6JBANJCVZDW4N56B";

/// A publication record's source binding, as stored.
fn stored_binding(bytes: &[u8], index: i64) -> Option<Value> {
    let record = adam_workflow::store::PublicationRecord::decode(bytes, index as u64).ok()?;
    serde_json::from_slice(&record.binding).ok()
}

/// A journal written before this change still loads and verifies, and its conversation
/// continues in the same record format, with the old records exactly as stored.
async fn old_format_journal_loads_and_continues() {
    use std::io::Read;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old-format.sqlite");
    let mut database = Vec::new();
    flate2::read::GzDecoder::new(&include_bytes!("fixtures/old-format-journal.sqlite.gz")[..])
        .read_to_end(&mut database)
        .unwrap();
    std::fs::write(&path, database).unwrap();
    let host = Host::open(&path).await;
    let id = OLD_FORMAT_SESSION;
    let old_count = host.receipts(id).await;
    let mut old = Vec::new();
    for index in 0..old_count {
        old.push(host.receipt(id, index).await);
    }
    let old_bindings: Vec<Value> = old
        .iter()
        .enumerate()
        .filter_map(|(index, bytes)| stored_binding(bytes, index as i64))
        .collect();
    assert!(
        old_bindings
            .iter()
            .any(|binding| binding["schema"] == 1 && binding.get("original_input").is_some()),
        "the fixture holds whole-input records"
    );
    let (_, loaded) = host.load(id).await;
    assert!(loaded.is_some(), "an old-format journal verifies");
    assert_eq!(loaded, host.rebuilt(id).await);

    host.send(id, "Turn 2: after the upgrade.").await;
    let count = host.receipts(id).await;
    assert!(count > old_count, "the old conversation continued");
    for index in 0..old_count {
        assert_eq!(
            host.receipt(id, index).await,
            old[index as usize],
            "old records stay exactly as stored"
        );
    }
    // Old receipts stay byte-identical; new snapshot publishers use native source identities.
    for index in old_count..count {
        let bytes = host.receipt(id, index).await;
        if let Some(binding) = stored_binding(&bytes, index) {
            match binding["schema"].as_u64() {
                Some(1) => assert!(binding.get("original_input").is_some()),
                Some(2) => {
                    assert!(binding.get("original_input").is_none());
                    assert!(
                        binding["input_digest"]
                            .as_str()
                            .unwrap()
                            .starts_with("shared-v1:")
                    );
                }
                other => panic!("unexpected source schema: {other:?}"),
            }
        }
    }
    let (_, continued) = host.load(id).await;
    assert!(continued.is_some());
    assert_eq!(continued, host.rebuilt(id).await);
    host.close().await;
}
