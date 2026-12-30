//! Repro and regression test for the SQLite per-run cache cliff and O(N^2) slowdown/RSS spike
//! on long single-turn sessions with large tool outputs, followed by an `ask_question` park and
//! resume.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
    DeliverPayload, InputResponse, RunMode, SendCommand, SessionAuthContext, SessionCommand,
    UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry, WorldStore};
use serde_json::{Value, json};

// Count live Rust allocations separately from RSS, which includes SQLite and allocator pages.
struct MeasuredAllocator;
static SESSION_FIXTURE_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static LIVE_BYTES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
#[global_allocator]
static ALLOCATOR: MeasuredAllocator = MeasuredAllocator;
unsafe impl std::alloc::GlobalAlloc for MeasuredAllocator {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        // SAFETY: forwards the allocator's exact layout without changing the allocation.
        let ptr = unsafe { std::alloc::System.alloc(layout) };
        if !ptr.is_null() {
            LIVE_BYTES.fetch_add(layout.size(), std::sync::atomic::Ordering::Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), std::sync::atomic::Ordering::Relaxed);
        // SAFETY: ptr and layout are the unchanged arguments from the allocating caller.
        unsafe { std::alloc::System.dealloc(ptr, layout) };
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: std::alloc::Layout, new_size: usize) -> *mut u8 {
        // SAFETY: forwards the valid allocation and requested new size.
        let next = unsafe { std::alloc::System.realloc(ptr, layout, new_size) };
        if !next.is_null() {
            if new_size >= layout.size() {
                LIVE_BYTES.fetch_add(
                    new_size - layout.size(),
                    std::sync::atomic::Ordering::Relaxed,
                );
            } else {
                LIVE_BYTES.fetch_sub(
                    layout.size() - new_size,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }
        next
    }
}

fn current_rss_kb() -> u64 {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok();
    out.and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

#[derive(Clone, Debug)]
struct StepSample {
    call: usize,
    gap_ms: u128,
    cached_entries: usize,
    cached_bytes: usize,
    rss_mb: f64,
    live_bytes: usize,
    context_bytes: usize,
    written_bytes: u64,
    read_bytes: u64,
}

struct Model {
    tool_steps: usize,
    bounded_context: bool,
    evict_each_step: bool,
    run_id: Mutex<Option<String>>,
    kill_on_model_request: Mutex<Option<(String, std::path::PathBuf)>>,
    database: Mutex<Arc<SqliteStore>>,
    state: Mutex<ModelState>,
}

struct ModelState {
    calls: usize,
    last_call_at: Option<Instant>,
    last_written_bytes: u64,
    samples: Vec<StepSample>,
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
        "sqlite-cache-cliff-repro"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        // Summary calls are real Harness compaction, with a deterministic external response.
        // They do not advance the investigation's tool-step counter.
        if request.system.iter().any(|message| {
            message
                .content
                .starts_with("You are performing a CONTEXT CHECKPOINT COMPACTION.")
        }) {
            let mut output=text("summary","Continue inspecting artifacts; completed output remains in the immutable transcript.".into());
            output.push(ModelStreamPart::Finish {
                finish_reason: FinishReason::Stop,
                usage: ModelUsage {
                    input_tokens: 100,
                    output_tokens: 20,
                    ..Default::default()
                },
                provider_metadata: None,
            });
            return Box::pin(async move {
                Ok(Box::pin(futures::stream::iter(output.into_iter().map(Ok))) as ModelStream)
            });
        }
        let context_bytes = serde_json::to_vec(&request.messages).unwrap().len();
        let reported_input_tokens = if self.bounded_context {
            adam_harness::token_estimate::estimate_tokens(&request.messages).ceil() as u64 + 2000
        } else {
            100
        };
        if self.evict_each_step
            && let Some(run) = self.run_id.lock().unwrap().as_deref()
        {
            self.database.lock().unwrap().release_run_caches(run);
            adam_session::session::delivery_state::forget_for_test(run);
        }
        let database = self.database.lock().unwrap().clone();
        let total_written: u64 = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let count: i64 =
                    sqlx::query_scalar("SELECT written FROM repro_byte_count WHERE id=1")
                        .fetch_one(database.pool())
                        .await
                        .unwrap();
                count as u64
            })
        });
        let now = Instant::now();
        let (cached_entries, cached_bytes) = self.database.lock().unwrap().cached_runs();
        let rss_mb = current_rss_kb() as f64 / 1024.0;
        assert!(
            rss_mb < 4096.0,
            "baseline exceeded the 4 GiB measurement safety bound"
        );
        let live_mb =
            LIVE_BYTES.load(std::sync::atomic::Ordering::Relaxed) as f64 / (1024.0 * 1024.0);
        let call = {
            let mut state = self.state.lock().unwrap();
            let call = state.calls;
            let gap_ms = state
                .last_call_at
                .map(|prev| now.duration_since(prev).as_millis())
                .unwrap_or(0);
            state.last_call_at = Some(now);
            state.calls += 1;
            let sample = StepSample {
                call,
                gap_ms,
                cached_entries,
                cached_bytes,
                rss_mb,
                live_bytes: LIVE_BYTES.load(std::sync::atomic::Ordering::Relaxed),
                context_bytes,
                written_bytes: total_written - state.last_written_bytes,
                read_bytes: database.take_stream_read_bytes_for_test(),
            };
            state.last_written_bytes = total_written;
            eprintln!(
                "REPRO step={:02} gap_ms={:6} cached_entries={} cached_mb={:6.2} rss_mb={:7.1} live_mb={live_mb:7.1} context_bytes={} written_bytes={} read_bytes={}",
                sample.call,
                sample.gap_ms,
                sample.cached_entries,
                sample.cached_bytes as f64 / (1024.0 * 1024.0),
                sample.rss_mb,
                sample.context_bytes,
                sample.written_bytes,
                sample.read_bytes,
            );
            state.samples.push(sample);
            call
        };

        if let Some((run_id, marker)) = self.kill_on_model_request.lock().unwrap().take() {
            let temporary = marker.with_extension("tmp");
            std::fs::write(
                &temporary,
                serde_json::to_vec(&json!({"runId":run_id,"modelCalls":call+1})).unwrap(),
            )
            .unwrap();
            std::fs::rename(temporary, marker).unwrap();
            return Box::pin(futures::future::pending());
        }
        if call == self.tool_steps + 1 && !self.bounded_context {
            let history = serde_json::to_string(&request.messages).unwrap();
            assert!(
                history.contains("step=000 line="),
                "first tool output survives cold resume"
            );
            assert!(
                history.contains(&format!("step={:03} line=", self.tool_steps - 1)),
                "last tool output survives cold resume"
            );
            eprintln!(
                "REPRO resumed_history_bytes={} first_and_last_tool_output_present=true",
                history.len()
            );
        }
        let mut output = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
        if call < self.tool_steps {
            output.extend(text("text", format!("Inspecting artifact {call}.")));
            output.push(ModelStreamPart::ToolCall {
                tool_call_id: format!("call-{call}"),
                tool_name: "read_large".into(),
                input: json!({"index": call}),
                raw_input: format!("{{\"index\":{call}}}"),
                provider_executed: false,
                invalid: None,
                provider_metadata: None,
            });
            output.push(ModelStreamPart::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: ModelUsage {
                    input_tokens: reported_input_tokens,
                    output_tokens: 20,
                    ..Default::default()
                },
                provider_metadata: None,
            });
        } else if call == self.tool_steps {
            output.extend(text("text", "Research complete. Asking user.".into()));
            output.push(ModelStreamPart::ToolCall {
                tool_call_id: format!("call-ask-{call}"),
                tool_name: "ask_question".into(),
                input: json!({
                    "prompt": "Want a delivery thread for this?",
                    "options": [
                        {"id": "yes", "label": "Yes"},
                        {"id": "no", "label": "No"}
                    ]
                }),
                raw_input: r#"{"prompt":"Want a delivery thread for this?","options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}]}"#.into(),
                provider_executed: false,
                invalid: None,
                provider_metadata: None,
            });
            output.push(ModelStreamPart::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: ModelUsage {
                    input_tokens: reported_input_tokens,
                    output_tokens: 20,
                    ..Default::default()
                },
                provider_metadata: None,
            });
        } else {
            output.extend(text("text", "Done after answer.".into()));
            output.push(ModelStreamPart::Finish {
                finish_reason: FinishReason::Stop,
                usage: ModelUsage {
                    input_tokens: reported_input_tokens,
                    output_tokens: 20,
                    ..Default::default()
                },
                provider_metadata: None,
            });
        }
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

async fn install(model: Arc<Model>, payload_bytes: usize) {
    install_counted(model, payload_bytes, None).await;
}

async fn install_counted(
    model: Arc<Model>,
    payload_bytes: usize,
    effects: Option<std::path::PathBuf>,
) {
    let bounded_context = model.bounded_context;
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
    input.name = Some("sqlite-cache-cliff-repro".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        model_context_window_tokens: Some(if bounded_context { 32_768 } else { 100_000_000 }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    let read_large = Arc::new(ToolDefinition::new(
        "Read a large payload",
        json!({"type":"object","properties":{"index":{"type":"integer"}}})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(move |input, _| {
            let effects = effects.clone();
            Box::pin(async move {
                let idx = input["index"].as_u64().unwrap_or(0);
                if let Some(path) = effects {
                    use std::io::Write;
                    let mut log = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .unwrap();
                    writeln!(log, "{idx}").unwrap();
                    log.sync_data().unwrap();
                }
                // Unique-per-step ~1 MB payload so each step adds new content.
                let line = format!("step={idx:03} line=0123456789abcdef0123456789abcdef\n");
                let repeats = (payload_bytes / line.len()).max(1);
                let content = line.repeat(repeats);
                Ok(ToolOutcome::Value(json!({
                    "index": idx,
                    "content": content,
                })))
            })
        }),
    ));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/read_large.ts",
        move || Ok(Export::Tool(read_large.clone())),
    ));
    let ask_question = Arc::new(adam_tools::tools::ask_question());
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/ask_question.ts",
        move || Ok(Export::Tool(ask_question.clone())),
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
        Self::open_with_crash(path, None).await
    }

    async fn open_legacy(path: &Path) -> Self {
        Self::open_mode(path, None, true, None).await
    }

    async fn open_with_crash(path: &Path, marker: Option<std::path::PathBuf>) -> Self {
        Self::open_mode(path, marker, false, None).await
    }

    async fn open_mode(
        path: &Path,
        marker: Option<std::path::PathBuf>,
        legacy: bool,
        cursor_loss: Option<u64>,
    ) -> Self {
        let database = Arc::new(SqliteStore::open(path).await.unwrap());
        // Test-only counters charge every written payload, including rewritten snapshots.
        // INSERT OR IGNORE of an existing immutable digest is not a write. No audit scan is
        // added to the timed path: each model admission reads one counter row.
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS repro_byte_count(id INTEGER PRIMARY KEY,written INTEGER NOT NULL); INSERT OR IGNORE INTO repro_byte_count VALUES(1,0);")
            .execute(database.pool()).await.unwrap();
        for (table, column) in [
            ("events", "data"),
            ("steps", "data"),
            ("journal_values", "data"),
            ("stream_chunks", "bytes"),
            ("session_cursors", "data"),
            ("session_effects", "data"),
            ("session_cursor_commits", "data"),
            ("session_effect_commits", "data"),
            ("session_terminal_projection", "data"),
            ("session_execution_projection", "data"),
            ("session_publication_keys", "publication_key"),
            ("session_native_publication_keys", "event_id"),
            ("session_pending_turn_sources", "step_id"),
            ("session_call_names", "name"),
            ("session_call_suffixes", "raw"),
            ("session_call_name_imports", "run_id"),
        ] {
            for operation in ["INSERT", "UPDATE"] {
                let trigger = format!(
                    "CREATE TRIGGER IF NOT EXISTS repro_{table}_{operation} AFTER {operation} ON {table} BEGIN UPDATE repro_byte_count SET written=written+length(CAST(NEW.{column} AS BLOB)) WHERE id=1; END;"
                );
                sqlx::query(&trigger)
                    .execute(database.pool())
                    .await
                    .unwrap();
            }
        }
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        let store: Arc<dyn WorldStore> = if let Some(marker) = marker {
            let chaos = adam_workflow::testing::ChaosStore::new(
                database.clone(),
                usize::MAX,
                adam_workflow::testing::ChaosMode::AfterCommit,
            )
            .with_session_cursor()
            .with_effect_ordinal(u64::MAX);
            if std::env::var("ADAM_CRASH_POINT").as_deref() == Ok("before_admitted") {
                chaos.arm_before_admitted_effect(move |run_id, commit| {
                    Box::pin(async move {
                        let value =
                            json!({"runId":run_id,"effect":commit.effects[0].key,"modelCalls":0});
                        let temporary = marker.with_extension("tmp");
                        std::fs::write(&temporary, serde_json::to_vec(&value).unwrap()).unwrap();
                        std::fs::rename(temporary, &marker).unwrap();
                        futures::future::pending::<()>().await;
                    })
                });
            } else if std::env::var("ADAM_CRASH_POINT").as_deref() == Ok("before_completed") {
                chaos.arm_before_completed_effect(move |run_id, commit| {
                    Box::pin(async move {
                        let value =
                            json!({"runId":run_id,"effect":commit.effects[0].key,"modelCalls":1});
                        let temporary = marker.with_extension("tmp");
                        std::fs::write(&temporary, serde_json::to_vec(&value).unwrap()).unwrap();
                        std::fs::rename(temporary, &marker).unwrap();
                        futures::future::pending::<()>().await;
                    })
                });
            } else {
                chaos.arm_after_completed_effect(move |run_id, receipt| {
                    Box::pin(async move {
                        let marker_value =
                            json!({"runId":run_id,"effect":receipt.commit.effects[0].key});
                        let temporary = marker.with_extension("tmp");
                        std::fs::write(&temporary, serde_json::to_vec(&marker_value).unwrap())
                            .unwrap();
                        std::fs::rename(temporary, &marker).unwrap();
                        // The parent kills the process here. No executor ACK or destructor can run.
                        futures::future::pending::<()>().await;
                    })
                });
            }
            Arc::new(chaos)
        } else if let Some(revision) = cursor_loss {
            Arc::new(
                adam_workflow::testing::ChaosStore::new(
                    database.clone(),
                    usize::MAX,
                    adam_workflow::testing::ChaosMode::AfterCommit,
                )
                .with_session_cursor()
                .with_cursor_loss_at_revision(revision),
            )
        } else if legacy {
            // Same public Session journey through the retained schema-1 writer/replay path.
            Arc::new(adam_workflow::testing::ChaosStore::new(
                database.clone(),
                usize::MAX,
                adam_workflow::testing::ChaosMode::AfterCommit,
            ))
        } else {
            database.clone()
        };
        let engine = Engine::new(
            store,
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(1),
                park_after: Duration::ZERO,
                step_retry_delay: Duration::from_millis(1),
                ..EngineConfig::for_deployment("sqlite-cache-cliff-repro")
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

    async fn drive(&self, id: &str) -> adam_workflow::ExecutionOutcome {
        sqlx::query("UPDATE runs SET retention = '\"default\"' WHERE run_id = ?")
            .bind(id)
            .execute(self.database.pool())
            .await
            .unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(7200), self.engine.drive(id))
            .await
            .expect("session drive timed out")
            .unwrap();
        let row: (String, Option<String>) =
            sqlx::query_as("SELECT status, error FROM runs WHERE run_id = ?")
                .bind(id)
                .fetch_one(self.database.pool())
                .await
                .unwrap();
        assert_ne!(row.0, "failed", "run failed: {:?}", row.1);
        outcome
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "heavy repro benchmark; run explicitly with --ignored --nocapture"]
async fn repro_long_session_cache_cliff_and_resume() {
    let tool_steps: usize = std::env::var("REPRO_STEPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    let payload_bytes: usize = std::env::var("REPRO_PAYLOAD_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1024 * 1024);

    run_long_session(tool_steps, payload_bytes, false, false, None, false, false).await;
}

// The process still grows by 4.7 to 9.4 MB between the early and late steps, so 16 leaves room.
// It levels off after about 200 steps; live allocations, held to 2 MB below, would show a leak.
const LEVELLING_RSS_MB: f64 = 16.0;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_session_100_steps_bound_working_state() {
    run_long_session(100, 8192, true, false, Some(LEVELLING_RSS_MB), false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_session_100_steps_bound_working_state_without_caches() {
    run_long_session(100, 8192, true, true, Some(8.0), false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_session_imports_a_verified_legacy_question_and_preserves_exact_reply() {
    run_long_session(5, 8192, false, false, None, true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_session_100_steps_bound_working_state_with_periodic_reopen() {
    run_long_session(100, 8192, true, true, Some(LEVELLING_RSS_MB), false, true).await;
}

async fn run_long_session(
    tool_steps: usize,
    payload_bytes: usize,
    bounded_context: bool,
    evict_each_step: bool,
    resident_growth_mb: Option<f64>,
    legacy: bool,
    periodic_reopen: bool,
) {
    let _serial = SESSION_FIXTURE_SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repro.sqlite");
    let mut next_cursor_stop = 21;
    let mut host = if legacy {
        Host::open_legacy(&path).await
    } else if periodic_reopen {
        Host::open_mode(&path, None, false, Some(next_cursor_stop)).await
    } else {
        Host::open(&path).await
    };

    let model = Arc::new(Model {
        tool_steps,
        bounded_context,
        evict_each_step,
        run_id: Mutex::new(None),
        kill_on_model_request: Mutex::new(None),
        database: Mutex::new(host.database.clone()),
        state: Mutex::new(ModelState {
            calls: 0,
            last_call_at: None,
            last_written_bytes: 0,
            samples: Vec::new(),
        }),
    });
    install(model.clone(), payload_bytes).await;

    let start_rss = current_rss_kb() as f64 / 1024.0;
    let t0 = Instant::now();
    eprintln!(
        "REPRO START tool_steps={tool_steps} payload_bytes={payload_bytes} start_rss_mb={start_rss:.1}"
    );

    let mut run_input = RunInput::new(
        adam_channel::ChannelAdapter::bare("http"),
        Some(actor()),
        RunInputMessage {
            message: Some(UserContent::text("Please investigate all files.")),
            ..Default::default()
        },
        RunMode::Conversation,
    );
    run_input.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let handle = host.runtime.create_session(run_input).await.unwrap();
    let id = handle.session_id;
    *model.run_id.lock().unwrap() = Some(id.clone());
    drop(handle.events);
    loop {
        let outcome = host.drive(&id).await;
        if outcome != adam_workflow::ExecutionOutcome::LeaseLost {
            break;
        }
        assert!(periodic_reopen, "unexpected owner loss");
        let cursor = host
            .database
            .load_session_cursor(&id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cursor.revision, next_cursor_stop);
        let calls = model.state.lock().unwrap().calls;
        eprintln!(
            "REPRO REOPEN revision={} calls={calls} elapsed_ms={}",
            cursor.revision,
            t0.elapsed().as_millis()
        );
        next_cursor_stop += 20;
        host.database.pool().close().await;
        drop(host);
        host = Host::open_mode(&path, None, false, Some(next_cursor_stop)).await;
        *model.database.lock().unwrap() = host.database.clone();
    }

    if legacy {
        assert!(
            host.database
                .load_session_cursor(&id)
                .await
                .unwrap()
                .is_none(),
            "fixture must actually write the retained schema-1 path"
        );
    }
    let parked_at = t0.elapsed();
    let (parked_entries, parked_bytes) = host.database.cached_runs();
    let parked_rss = current_rss_kb() as f64 / 1024.0;
    let parked_live = LIVE_BYTES.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!(
        "REPRO PARKED elapsed_ms={} cached_entries={} cached_mb={:.2} rss_mb={:.1}",
        parked_at.as_millis(),
        parked_entries,
        parked_bytes as f64 / (1024.0 * 1024.0),
        parked_rss,
    );

    // The question is at the current stream tail. Reading the entire audit here would
    // charge historical inspection's allocator/SQLite pages to the cold-resume RSS sample.
    // Exact historical content is checked separately, in pages, after that measurement.
    let tail = host
        .database
        .stream_info(&id, "default")
        .await
        .unwrap()
        .tail_index;
    let start = u64::try_from(tail + 1).unwrap().saturating_sub(32);
    let stream = host
        .database
        .stream_chunks(&id, "default", start, 32)
        .await
        .unwrap();
    let request_id = stream
        .chunks
        .iter()
        .rev()
        .find_map(|chunk| {
            let text = std::str::from_utf8(chunk).ok()?;
            for line in text.lines().rev() {
                let v: Value = serde_json::from_str(line).ok()?;
                if v.get("type").and_then(Value::as_str) == Some("input.requested")
                    && let Some(req_id) = v
                        .get("data")
                        .and_then(|d| d.get("requests"))
                        .and_then(Value::as_array)
                        .and_then(|arr| arr.first())
                        .and_then(|r| r.get("requestId"))
                        .and_then(Value::as_str)
                {
                    return Some(req_id.to_string());
                }
            }
            None
        })
        .unwrap_or_else(|| {
            for (i, chunk) in stream.chunks.iter().enumerate() {
                if let Ok(text) = std::str::from_utf8(chunk) {
                    eprintln!("STREAM[{i}]: {}", &text[..text.len().min(300)]);
                }
            }
            panic!("expected input.requested event while parked on ask_question");
        });

    drop(stream);
    // A cold process cannot retain the old SQLite connection/page caches. Close them before
    // reopening here as well; the fixture model holds a diagnostic database Arc across hosts.
    host.database.pool().close().await;
    drop(host);
    let host = Host::open(&path).await;
    *model.database.lock().unwrap() = host.database.clone();
    let resume_t0 = Instant::now();
    host.runtime
        .dispatch_session(
            &id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    input_responses: Some(vec![InputResponse {
                        request_id,
                        option_id: Some("yes".into()),
                        text: None,
                    }]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    host.drive(&id).await;

    if legacy {
        assert!(
            host.database
                .load_session_cursor(&id)
                .await
                .unwrap()
                .is_some(),
            "verified legacy boundary must import once into native current state"
        );
    }
    let resume_ms = resume_t0.elapsed().as_millis();
    let total_ms = t0.elapsed().as_millis();
    let end_rss = current_rss_kb() as f64 / 1024.0;
    let end_live = LIVE_BYTES.load(std::sync::atomic::Ordering::Relaxed);
    let samples = model.state.lock().unwrap().samples.clone();
    let peak_rss = samples
        .iter()
        .map(|s| s.rss_mb)
        .fold(start_rss.max(parked_rss).max(end_rss), f64::max);

    eprintln!(
        "REPRO DONE total_ms={total_ms} resume_ms={resume_ms} end_rss_mb={end_rss:.1} peak_rss_mb={peak_rss:.1} total_calls={}",
        samples.len()
    );
    // Print SQLite table counts and byte sizes for root-cause attribution.
    for (label, sql) in [
        (
            "events",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM events",
        ),
        (
            "steps",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM steps",
        ),
        (
            "journal_values",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM journal_values",
        ),
        (
            "stream_chunks_all",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks",
        ),
        (
            "stream_chunks_receipts",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks WHERE name = '__adam_delivery_receipts_v1'",
        ),
        (
            "stream_chunks_default",
            "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks WHERE name = 'default'",
        ),
    ] {
        if let Ok(row) = sqlx::query(sql).fetch_one(host.database.pool()).await {
            let count: i64 = sqlx::Row::get(&row, 0);
            let bytes: i64 = sqlx::Row::get(&row, 1);
            eprintln!(
                "REPRO SQLITE {label:24} rows={count:5} mb={:7.2}",
                bytes as f64 / (1024.0 * 1024.0)
            );
        }
    }
    assert_eq!(samples.len(), tool_steps + 2);
    // Audit exact output separately from the bounded model context. Compaction may replace
    // selected context, never the immutable transcript. Read a fixed-size page at a time.
    let mut expected = 0usize;
    let mut index = 0;
    loop {
        let page = host
            .database
            .stream_chunks(&id, "default", index, 16)
            .await
            .unwrap();
        if page.chunks.is_empty() {
            break;
        }
        index += page.chunks.len() as u64;
        for bytes in page.chunks {
            let event: adam_protocol::StreamEvent = serde_json::from_slice(&bytes).unwrap();
            if let adam_protocol::StreamEventBody::ActionResult(data) = event.body
                && let adam_protocol::RuntimeActionResult::ToolResult(tool) = data.result
                && tool.tool_name == "read_large"
            {
                let line = format!("step={expected:03} line=0123456789abcdef0123456789abcdef\n");
                let content = line.repeat((payload_bytes / line.len()).max(1));
                assert_eq!(
                    tool.output,
                    json!({"index":expected,"content":content}),
                    "paged audit must preserve every byte, order, and exactly one result per tool"
                );
                expected += 1;
            }
        }
    }
    assert_eq!(
        expected, tool_steps,
        "every tool's output survives exact paged audit"
    );
    let mut replies = Vec::new();
    let mut next = 0;
    loop {
        let page = host
            .database
            .stream_chunks(&id, adam_workflow::store::SESSION_LINES_STREAM, next, 16)
            .await
            .unwrap();
        if page.chunks.is_empty() {
            break;
        }
        next += page.chunks.len() as u64;
        for bytes in page.chunks {
            if let adam_protocol::StoredSessionLine::Commit(commit) =
                serde_json::from_slice(&bytes).unwrap()
            {
                for fact in commit.facts {
                    if fact["type"] == "content.completed"
                        && fact["data"]["kind"] == "text"
                        && fact["data"]["phase"] == "reply"
                    {
                        replies.push(fact["data"]["value"].as_str().unwrap().to_owned());
                    }
                }
            }
        }
    }
    // The retained schema-1 publisher emitted only the final preface. Import preserves
    // those existing transcript bytes; it must not fabricate new historical reply parts.
    let mut expected_replies = if legacy {
        Vec::new()
    } else {
        (0..tool_steps)
            .map(|index| format!("Inspecting artifact {index}."))
            .collect::<Vec<_>>()
    };
    expected_replies.extend([
        "Research complete. Asking user.".into(),
        "Done after answer.".into(),
    ]);
    assert_eq!(
        replies, expected_replies,
        "incremental settlement preserves every reply part exactly once and in order"
    );
    if let Some(resident_growth_mb) = resident_growth_mb {
        let boundary_rss = peak_rss;
        let early = &samples[10..30];
        let late = &samples[80..100];
        let median = |group: &[StepSample]| {
            let mut v = group.iter().map(|s| s.gap_ms).collect::<Vec<_>>();
            v.sort();
            v[v.len() / 2]
        };
        let peak_live = |group: &[StepSample]| group.iter().map(|s| s.live_bytes).max().unwrap();
        let peak_rss = |group: &[StepSample]| group.iter().map(|s| s.rss_mb).fold(0.0, f64::max);
        let max_context = samples.iter().map(|s| s.context_bytes).max().unwrap();
        eprintln!(
            "SESSION GUARD evict={evict_each_step} early_ms={} late_ms={} early_live={} late_live={} early_rss={} late_rss={} max_context={max_context}",
            median(early),
            median(late),
            peak_live(early),
            peak_live(late),
            peak_rss(early),
            peak_rss(late)
        );
        let max_write = |group: &[StepSample]| group.iter().map(|s| s.written_bytes).max().unwrap();
        eprintln!(
            "SESSION WRITE GUARD early={} late={}",
            max_write(early),
            max_write(late)
        );
        let max_read = |group: &[StepSample]| group.iter().map(|s| s.read_bytes).max().unwrap();
        eprintln!(
            "SESSION READ GUARD early={} late={}",
            max_read(early),
            max_read(late)
        );
        assert!(
            max_read(late) <= max_read(early) * 11 / 10 + 1024,
            "execution reread historical audit bytes"
        );
        assert!(
            max_write(late) <= max_write(early) * 11 / 10 + 1024,
            "written payload grew with historical steps"
        );
        assert!(
            max_context < 256 * 1024,
            "selected model context must remain bounded"
        );
        assert!(
            peak_live(late) <= peak_live(early) + 2 * 1024 * 1024,
            "live execution state grew with historical steps"
        );
        assert!(
            peak_rss(late) <= peak_rss(early) + resident_growth_mb,
            "resident working set grew with historical steps"
        );
        eprintln!(
            "SESSION BOUNDARY GUARD parked_live={parked_live} end_live={end_live} boundary_rss={boundary_rss}"
        );
        assert!(
            parked_live.max(end_live) <= peak_live(early) + 2 * 1024 * 1024,
            "settlement/reopen retained execution state proportional to prior steps"
        );
        assert!(
            boundary_rss <= peak_rss(early) + resident_growth_mb,
            "settlement/reopen resident memory grew with historical steps"
        );
        assert!(
            median(late) <= median(early) * 3 / 2 + 5,
            "late steps exceeded the steady-state time bound"
        );
    }
}

fn crash_model(database: Arc<SqliteStore>, calls: usize) -> Arc<Model> {
    Arc::new(Model {
        tool_steps: 2,
        bounded_context: false,
        evict_each_step: false,
        run_id: Mutex::new(None),
        kill_on_model_request: Mutex::new(None),
        database: Mutex::new(database),
        state: Mutex::new(ModelState {
            calls,
            last_call_at: None,
            last_written_bytes: 0,
            samples: Vec::new(),
        }),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "subprocess entry point for the real SIGKILL recovery test"]
async fn native_session_crash_child() {
    let Some(directory) = std::env::var_os("ADAM_CRASH_FIXTURE_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let host = Host::open_with_crash(
        &directory.join("run.sqlite"),
        Some(directory.join("committed.json")),
    )
    .await;
    let model = crash_model(host.database.clone(), 0);
    install_counted(model.clone(), 4096, Some(directory.join("effects.log"))).await;
    let mut input = RunInput::new(
        adam_channel::ChannelAdapter::bare("http"),
        Some(actor()),
        RunInputMessage {
            message: Some(UserContent::text(
                "Inspect both files, then ask whether to continue.",
            )),
            ..Default::default()
        },
        RunMode::Conversation,
    );
    input.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let handle = host.runtime.create_session(input).await.unwrap();
    drop(handle.events);
    if std::env::var("ADAM_CRASH_POINT").as_deref() == Ok("provider_started") {
        *model.kill_on_model_request.lock().unwrap() =
            Some((handle.session_id.clone(), directory.join("committed.json")));
    }
    host.drive(&handle.session_id).await;
    panic!("the owner must be killed while its durable completion ACK is suspended");
}

struct CrashChild(std::process::Child);
impl Drop for CrashChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_session_adopts_completed_turn_after_sigkill() {
    resume_verified_boundary_after_kill("completed_before_ack").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_session_resumes_a_never_admitted_attempt_after_sigkill() {
    resume_verified_boundary_after_kill("before_admitted").await;
}

#[cfg(unix)]
async fn resume_verified_boundary_after_kill(point: &str) {
    let _serial = SESSION_FIXTURE_SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let log = std::fs::File::create(directory.path().join("child.log")).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "native_session_crash_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ADAM_CRASH_FIXTURE_DIR", directory.path())
        .env("ADAM_CRASH_POINT", point)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut child = CrashChild(child);
    let marker_path = directory.path().join("committed.json");
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
        loop {
            if marker_path.exists() {
                break;
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                panic!(
                    "child exited {status}: {}",
                    std::fs::read_to_string(directory.path().join("child.log")).unwrap()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child did not reach the durable effect boundary");
    child.0.kill().unwrap();
    let status = child.0.wait().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(9),
        "the original owner died from SIGKILL"
    );
    let marker: Value = serde_json::from_slice(&std::fs::read(marker_path).unwrap()).unwrap();
    let run_id = marker["runId"].as_str().unwrap();
    let effect_key: adam_workflow::SessionEffectKey =
        serde_json::from_value(marker["effect"].clone()).unwrap();
    let host = Host::open(&directory.path().join("run.sqlite")).await;
    let effect = host
        .database
        .load_session_effect(run_id, &effect_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        effect.phase,
        if point == "before_admitted" {
            adam_workflow::SessionEffectPhase::Prepared
        } else {
            adam_workflow::SessionEffectPhase::Completed
        }
    );
    assert_eq!(
        host.database
            .get_step(run_id, &effect_key.step_id)
            .await
            .unwrap()
            .status,
        adam_workflow::StepStatus::Running
    );
    // Only the test clock's lease deadline advances. Keep generation and all effect evidence.
    sqlx::query("UPDATE runs SET lease_expires_at='1970-01-01T00:00:00.000Z' WHERE run_id=?")
        .bind(run_id)
        .execute(host.database.pool())
        .await
        .unwrap();
    let model = crash_model(
        host.database.clone(),
        usize::from(point != "before_admitted"),
    );
    install_counted(
        model.clone(),
        4096,
        Some(directory.path().join("effects.log")),
    )
    .await;
    host.drive(run_id).await;
    let transcript = host
        .database
        .stream_chunks(run_id, "default", 0, 1000)
        .await
        .unwrap();
    let request_id = transcript
        .chunks
        .iter()
        .flat_map(|chunk| std::str::from_utf8(chunk).unwrap().lines())
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|line| {
            (line["type"] == "input.requested").then(|| {
                line["data"]["requests"][0]["requestId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
        })
        .expect("recovered Session reached its question");
    host.runtime
        .dispatch_session(
            run_id,
            SessionCommand::Send(SendCommand {
                auth: Some(Some(actor())),
                payload: DeliverPayload {
                    input_responses: Some(vec![InputResponse {
                        request_id,
                        option_id: Some("yes".into()),
                        text: None,
                    }]),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    host.drive(run_id).await;
    assert_eq!(
        std::fs::read_to_string(directory.path().join("effects.log")).unwrap(),
        "0\n1\n",
        "each external tool executes once across SIGKILL"
    );
    assert_eq!(
        model.state.lock().unwrap().calls,
        4,
        "only the remaining model calls execute"
    );
    if point == "before_admitted" {
        let prior = host
            .database
            .load_session_effect(run_id, &effect_key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prior.phase, adam_workflow::SessionEffectPhase::Abandoned);
        assert!(prior.result.is_none());
        assert!(
            !host
                .database
                .pending_session_effects(run_id, None, 100)
                .await
                .unwrap()
                .iter()
                .any(|effect| effect.key == effect_key),
            "retired unadmitted preparations must not accumulate in pending work"
        );
    }
    eprintln!(
        "KILL_PROOF phase={point} signal=SIGKILL tools=2 repeated_tools=0 history=exact question_answer=resumed"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_session_does_not_replay_an_unproven_model_effect_after_sigkill() {
    unproven_effect_after_kill("provider_started").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_session_usage_receipt_does_not_authorize_replay_after_sigkill() {
    unproven_effect_after_kill("before_completed").await;
}

#[cfg(unix)]
async fn unproven_effect_after_kill(point: &str) {
    let _serial = SESSION_FIXTURE_SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let log = std::fs::File::create(directory.path().join("child.log")).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "native_session_crash_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ADAM_CRASH_FIXTURE_DIR", directory.path())
        .env("ADAM_CRASH_POINT", point)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let mut child = CrashChild(child);
    let marker_path = directory.path().join("committed.json");
    tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
        loop {
            if marker_path.exists() {
                break;
            }
            if let Some(status) = child.0.try_wait().unwrap() {
                panic!(
                    "child exited {status}: {}",
                    std::fs::read_to_string(directory.path().join("child.log")).unwrap()
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child did not reach the admitted provider boundary");
    child.0.kill().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    let marker: Value = serde_json::from_slice(&std::fs::read(marker_path).unwrap()).unwrap();
    let run_id = marker["runId"].as_str().unwrap();
    assert_eq!(marker["modelCalls"], 1);
    let host = Host::open(&directory.path().join("run.sqlite")).await;
    let before = host
        .database
        .load_session_cursor(run_id)
        .await
        .unwrap()
        .unwrap();
    let pending = host
        .database
        .pending_session_effects(run_id, None, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].phase,
        adam_workflow::SessionEffectPhase::Admitted
    );
    assert!(pending[0].result.is_none());
    let checkpoint_name = format!(
        "eve.internal.session-attempt-checkpoint.v2.{}.1",
        pending[0].key.step_id
    );
    assert_eq!(
        host.database
            .stream_info(run_id, &checkpoint_name)
            .await
            .unwrap()
            .tail_index,
        -1,
        "native usage evidence must have no parallel checkpoint journal"
    );
    let evidence = pending[0]
        .evidence
        .as_ref()
        .expect("admission evidence belongs to the authoritative effect");
    let usage = host
        .database
        .get_journal_value(run_id, evidence)
        .await
        .unwrap();
    assert_eq!(usage["observation"]["reserved"], 1);
    if point == "provider_started" {
        assert_eq!(
            usage["observation"]["observations"],
            json!([]),
            "unknown usage cannot become a zero-valued receipt"
        );
    } else {
        assert_eq!(
            usage["observation"]["observations"]
                .as_array()
                .unwrap()
                .len(),
            1,
            "the killed attempt already has real usage evidence"
        );
        assert_eq!(
            std::fs::read_to_string(directory.path().join("effects.log")).unwrap(),
            "0\n"
        );
    }
    sqlx::query("UPDATE runs SET lease_expires_at='1970-01-01T00:00:00.000Z' WHERE run_id=?")
        .bind(run_id)
        .execute(host.database.pool())
        .await
        .unwrap();
    let model = crash_model(host.database.clone(), 1);
    install_counted(
        model.clone(),
        4096,
        Some(directory.path().join("effects.log")),
    )
    .await;
    host.engine.drive(run_id).await.unwrap();
    assert_eq!(
        model.state.lock().unwrap().calls,
        1,
        "unknown provider effect must not repeat"
    );
    if point == "provider_started" {
        assert!(
            !directory.path().join("effects.log").exists(),
            "no unproven tool may execute"
        );
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.path().join("effects.log")).unwrap(),
            "0\n",
            "no completed or unproven tool may execute again"
        );
    }
    let run = host.database.get_run(run_id).await.unwrap();
    let error = run.error.expect("unknown outcome must be reported");
    assert_eq!(
        error.code.as_deref(),
        Some("SESSION_EFFECT_OUTCOME_UNKNOWN"),
        "{error:?}"
    );
    assert!(
        error
            .message
            .contains("Ask an administrator to check the interrupted request")
    );
    let public_events = host
        .database
        .stream_chunks(run_id, "default", 0, 500)
        .await
        .unwrap();
    assert!(
        public_events.chunks.iter().any(|bytes| {
            let event: Value = serde_json::from_slice(bytes).unwrap();
            event["type"] == "session.failed"
                && event["data"]["code"] == "SESSION_EFFECT_OUTCOME_UNKNOWN"
        }),
        "the original channel must receive the typed, non-retryable interruption"
    );
    let events: Vec<Value> = public_events
        .chunks
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).unwrap())
        .collect();
    let turn_failure = events
        .iter()
        .rev()
        .find(|event| event["type"] == "turn.failed")
        .expect("older Studio readers must receive an existing typed turn-failure envelope");
    assert_eq!(
        turn_failure["data"]["failure"]["code"],
        "session_effect_outcome_unknown"
    );
    assert_eq!(turn_failure["data"]["failure"]["retryable"], false);
    assert_eq!(turn_failure["data"]["failure"]["effect"], "unknown");
    if let Ok(directory) = std::env::var("REPRO_RECOVERY_EVENTS_DIR") {
        std::fs::write(
            std::path::Path::new(&directory).join(format!("{point}.json")),
            serde_json::to_vec_pretty(&events).unwrap(),
        )
        .unwrap();
    }
    let after = host
        .database
        .load_session_cursor(run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        before.state, after.state,
        "the last verified conversation state remains available"
    );
    let unresolved = host
        .database
        .pending_session_effects(run_id, None, 10)
        .await
        .unwrap();
    assert_eq!(
        unresolved.len(),
        1,
        "refusing a retry creates no newly admitted effect"
    );
    assert_eq!(
        unresolved[0].phase,
        adam_workflow::SessionEffectPhase::Interrupted
    );
    assert!(unresolved[0].result.is_none());
    eprintln!(
        "KILL_PROOF phase={point} signal=SIGKILL repeated_models=0 repeated_tools=0 conversation=preserved recovery=explicit"
    );
}
