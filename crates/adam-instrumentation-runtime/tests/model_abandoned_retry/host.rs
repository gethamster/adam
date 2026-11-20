//! Real compiled Session workflow, SQLite storage and existing fault-injection store.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationEventHandler, InstrumentationEventKind,
    InstrumentationProviderDefinition,
};
use adam_instrumentation::trace_policy::TracePolicyDecision;
use adam_instrumentation_runtime::installer::install_runtime_session_instrumentation;
use adam_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, install_instrumentation_runtime,
    reset_instrumentation_runtime,
};
use adam_protocol::{RunMode, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::session::instrumentation::reset_session_instrumentation;
use adam_session::{SessionRuntime, SessionRuntimeConfig, register_session_workflows};
use adam_tracing::otel_declaration::collect_otel_pipeline;
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry, WorldStore};
use parking_lot::Mutex;
use serde_json::Value;

use super::model::{PaidModel, Resolver};

#[derive(Clone, Copy)]
pub enum Capture {
    Registered,
    Retained,
    Filtered,
    Unregistered,
}

pub fn install_capture(mode: Capture) -> Arc<Mutex<Vec<InstrumentationEvent>>> {
    reset_instrumentation_runtime();
    reset_session_instrumentation();
    let events = Arc::new(Mutex::new(Vec::new()));
    let observed = events.clone();
    let handler: InstrumentationEventHandler = Arc::new(move |event, _| {
        observed.lock().push(event);
        Box::pin(async {})
    });
    let definitions = if matches!(mode, Capture::Unregistered) {
        std::collections::HashMap::new()
    } else {
        InstrumentationEventKind::ALL
            .into_iter()
            .map(|kind| (kind, handler.clone()))
            .collect()
    };
    install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected: collect_otel_pipeline(&[]).unwrap(),
        framework_version: "model-abandoned-fixture".into(),
        providers: vec![InstrumentationProviderDefinition {
            name: "native-capture".into(),
            events: definitions,
            trace_policy: Some(Arc::new(move |_| {
                Ok(if matches!(mode, Capture::Filtered) {
                    TracePolicyDecision::Drop
                } else {
                    TracePolicyDecision::Emit {
                        record_inputs: matches!(mode, Capture::Retained),
                        record_outputs: matches!(mode, Capture::Retained),
                    }
                })
            })),
            ..Default::default()
        }],
        runtime_context_resolvers: Vec::new(),
        service_name: "native-abandoned-retry".into(),
        conversation_release: Vec::new(),
    });
    install_runtime_session_instrumentation();
    events
}

pub fn engine(store: adam_workflow::SharedStore) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    Engine::new(
        store,
        registry,
        EngineConfig {
            step_retry_delay: Duration::from_millis(1),
            park_after: Duration::ZERO,
            ..EngineConfig::for_deployment("native-abandoned-retry")
        },
    )
}

pub struct Case {
    pub database: Arc<SqliteStore>,
    pub chaos: Arc<ChaosStore>,
    pub engine: Arc<Engine>,
    pub runtime: Arc<SessionRuntime>,
    pub model: Arc<PaidModel>,
    pub events: Arc<Mutex<Vec<InstrumentationEvent>>>,
    pub session_id: String,
}

pub async fn run(path: &Path, fault_event: Option<&str>, capture: Capture) -> Case {
    run_faults(path, fault_event, None, capture).await
}

pub async fn run_repeated(path: &Path, failures: usize) -> Case {
    run_faults(path, None, Some(failures), Capture::Retained).await
}

async fn run_faults(
    path: &Path,
    fault_event: Option<&str>,
    repeated: Option<usize>,
    capture: Capture,
) -> Case {
    let events = install_capture(capture);
    let model = Arc::new(PaidModel::default());
    adam_session::install_default_model_resolver(Arc::new(Resolver(model.clone())));
    let database = Arc::new(SqliteStore::open(path).await.unwrap());
    let chaos = ChaosStore::new(database.clone(), usize::MAX, ChaosMode::BeforeCommit);
    let chaos = Arc::new(match repeated {
        Some(count) => chaos.with_stream_event_failures("default", "message.appended", count),
        None => match fault_event {
            Some(event_type) => chaos.with_stream_event_failures("default", event_type, 1),
            None => chaos,
        },
    });
    let engine = engine(chaos.clone());
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
            session_timeout_ms: Some(None),
            ..Default::default()
        },
    );
    let handle = runtime
        .create_session(RunInput::new(
            ChannelAdapter::bare("http"),
            None,
            RunInputMessage {
                message: Some(UserContent::text("Answer the native request.")),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await
        .unwrap();
    let session_id = handle.session_id;
    drop(handle.events);
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host wait, outside workflow bodies"
    )]
    tokio::time::timeout(Duration::from_secs(20), engine.drive(&session_id))
        .await
        .unwrap()
        .unwrap();
    Case {
        database,
        chaos,
        engine,
        runtime,
        model,
        events,
        session_id,
    }
}

pub async fn chunks(store: &SqliteStore, session_id: &str, name: &str) -> Vec<Value> {
    let info = store.stream_info(session_id, name).await.unwrap();
    let count = usize::try_from(info.tail_index + 1).unwrap();
    if count == 0 {
        return Vec::new();
    }
    let read = store
        .stream_chunks(session_id, name, 0, count)
        .await
        .unwrap();
    assert_eq!(read.chunks.len(), count);
    read.chunks
        .into_iter()
        .map(|bytes| {
            serde_json::from_slice(&bytes).expect("one actual event/receipt per physical append")
        })
        .collect()
}

pub async fn failed_receipts(case: &Case) -> Vec<Value> {
    let names = case.database.list_streams(&case.session_id).await.unwrap();
    let mut records = Vec::new();
    for name in names {
        if name.contains("eve.internal.session-usage-handoff") {
            records.extend(chunks(&case.database, &case.session_id, &name).await);
        }
    }
    records
}
