//! Repro and regression test for the SQLite per-run cache cliff and O(N^2) slowdown/RSS spike
//! on long single-turn sessions with large tool outputs, followed by an `ask_question` park and
//! resume.
#![allow(clippy::disallowed_methods)]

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
}

struct Model {
    tool_steps: usize,
    database: Arc<SqliteStore>,
    state: Mutex<ModelState>,
}

struct ModelState {
    calls: usize,
    last_call_at: Option<Instant>,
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
    fn stream(&self, _request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let now = Instant::now();
        let (cached_entries, cached_bytes) = self.database.cached_runs();
        let rss_mb = current_rss_kb() as f64 / 1024.0;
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
            };
            eprintln!(
                "REPRO step={:02} gap_ms={:6} cached_entries={} cached_mb={:6.2} rss_mb={:7.1}",
                sample.call,
                sample.gap_ms,
                sample.cached_entries,
                sample.cached_bytes as f64 / (1024.0 * 1024.0),
                sample.rss_mb,
            );
            state.samples.push(sample);
            call
        };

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
                    input_tokens: 100,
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
                    input_tokens: 100,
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
                    input_tokens: 100,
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
        model_context_window_tokens: Some(100_000_000),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    let read_large = Arc::new(ToolDefinition::new(
        "Read a large payload",
        json!({"type":"object","properties":{"index":{"type":"integer"}}})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(move |input, _| {
            Box::pin(async move {
                let idx = input["index"].as_u64().unwrap_or(0);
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

    async fn drive(&self, id: &str) {
        tokio::time::timeout(Duration::from_secs(300), self.engine.drive(id))
            .await
            .expect("session drive timed out")
            .unwrap();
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

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repro.sqlite");
    let host = Host::open(&path).await;

    let model = Arc::new(Model {
        tool_steps,
        database: host.database.clone(),
        state: Mutex::new(ModelState {
            calls: 0,
            last_call_at: None,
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
        ..Default::default()
    });
    let handle = host.runtime.create_session(run_input).await.unwrap();
    let id = handle.session_id;
    drop(handle.events);
    host.drive(&id).await;

    let parked_at = t0.elapsed();
    let (parked_entries, parked_bytes) = host.database.cached_runs();
    let parked_rss = current_rss_kb() as f64 / 1024.0;
    eprintln!(
        "REPRO PARKED elapsed_ms={} cached_entries={} cached_mb={:.2} rss_mb={:.1}",
        parked_at.as_millis(),
        parked_entries,
        parked_bytes as f64 / (1024.0 * 1024.0),
        parked_rss,
    );

    // Find the pending input request from the session's default event stream.
    let stream = host
        .database
        .stream_chunks(&id, "default", 0, 10_000)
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
                if v.get("type").and_then(Value::as_str) == Some("input.requested") {
                    if let Some(req_id) = v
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

    let resume_ms = resume_t0.elapsed().as_millis();
    let total_ms = t0.elapsed().as_millis();
    let end_rss = current_rss_kb() as f64 / 1024.0;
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
        ("events", "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM events"),
        ("steps", "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM steps"),
        ("journal_values", "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(data AS BLOB))), 0) FROM journal_values"),
        ("stream_chunks_all", "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks"),
        ("stream_chunks_receipts", "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks WHERE name = '__adam_delivery_receipts_v1'"),
        ("stream_chunks_default", "SELECT COUNT(*), COALESCE(SUM(LENGTH(bytes)), 0) FROM stream_chunks WHERE name = 'default'"),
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
}
