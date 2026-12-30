//! File-backed SessionRuntime; faults cut actual physical appends, never synthetic ownership.
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_protocol::{
    DeliverPayload, InputResponse, RunMode, SendCommand, SessionCapabilities, SessionCommand,
    UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::durable_session_store::DurableSessionState;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StepStatus, WorkflowRegistry, WorldStore,
};
use serde_json::Value;

#[path = "../support/observed_store.rs"]
#[allow(dead_code)]
mod observed_store;

pub struct Host {
    pub database: Arc<SqliteStore>,
    pub store: Arc<observed_store::ObservedStore>,
    pub engine: Arc<Engine>,
    pub runtime: Arc<SessionRuntime>,
}
impl Host {
    pub async fn open(path: &Path) -> Self {
        let database = Arc::new(SqliteStore::open(path).await.unwrap());
        let store = observed_store::ObservedStore::new(database.clone());
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone(),
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(1),
                park_after: Duration::ZERO,
                step_retry_delay: Duration::from_millis(1),
                ..EngineConfig::for_deployment("provider-call-identities")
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
            store,
            engine,
            runtime,
        }
    }
    pub async fn drive(&self, id: &str) {
        self.drive_result(id).await.unwrap();
    }
    // This test host bounds the Engine externally; it is not a durable workflow body.
    #[allow(clippy::disallowed_methods)]
    pub async fn drive_result(
        &self,
        id: &str,
    ) -> Result<adam_workflow::ExecutionOutcome, adam_workflow::WorldError> {
        // The longest step computes for about 12 seconds in a debug build and for more than 20
        // on a busy machine. The test is about the order of events, not about speed.
        tokio::time::timeout(Duration::from_secs(60), self.engine.drive(id))
            .await
            .expect("bounded actual Session drive")
    }
    pub async fn start(&self, scenario: &str) -> String {
        let mut input = RunInput::new(
            adam_channel::ChannelAdapter::bare("http"),
            Some(super::actor("alice")),
            RunInputMessage {
                message: Some(UserContent::text(format!("CASE:{scenario}"))),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.capabilities = Some(SessionCapabilities {
            request_input: Some(true),
        });
        let handle = self.runtime.create_session(input).await.unwrap();
        let id = handle.session_id;
        drop(handle.events);
        self.drive(&id).await;
        id
    }
    pub async fn send(&self, id: &str, text: &str) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(super::actor("alice"))),
                    payload: DeliverPayload {
                        message: Some(UserContent::text(text)),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        self.drive(id).await;
    }
    pub async fn answer(&self, id: &str, responses: &[(&str, &str)], principal: &str) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(super::actor(principal))),
                    payload: DeliverPayload {
                        input_responses: Some(
                            responses
                                .iter()
                                .map(|(id, option)| InputResponse {
                                    request_id: (*id).into(),
                                    option_id: Some((*option).into()),
                                    text: None,
                                })
                                .collect(),
                        ),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }
    pub async fn compact(&self, id: &str) {
        self.runtime
            .dispatch_session(id, SessionCommand::Compact)
            .await
            .unwrap();
        self.drive(id).await;
    }
    pub async fn checkpoint(&self, id: &str) -> DurableSessionState {
        self.turn_result(id).await.fields.session_state
    }
    pub async fn turn_result(&self, id: &str) -> DurableStepResult {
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
            .expect("actual completed turnStep checkpoint")
    }
    pub async fn chunks(&self, id: &str, name: &str) -> Vec<Value> {
        let end = self
            .database
            .stream_info(id, name)
            .await
            .unwrap()
            .tail_index;
        if end < 0 {
            return vec![];
        }
        self.database
            .stream_chunks(id, name, 0, (end + 1) as usize)
            .await
            .unwrap()
            .chunks
            .into_iter()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .collect()
    }
    pub async fn events(&self, id: &str) -> Vec<Value> {
        self.chunks(id, "default").await
    }
    pub async fn receipts(&self, id: &str) -> Vec<Value> {
        let mut records = vec![];
        for stream in self.database.list_streams(id).await.unwrap() {
            if stream.contains("eve.internal.session-usage-handoff") {
                records.extend(self.chunks(id, &stream).await);
            }
        }
        records
    }
    pub async fn inline_records(&self, id: &str) -> Vec<Value> {
        let mut records = vec![];
        for stream in self.database.list_streams(id).await.unwrap() {
            if stream.contains("eve.internal.inline-completion.v1") {
                records.extend(self.chunks(id, &stream).await);
            }
        }
        records
    }
    pub fn refuse_once(&self, event_type: &'static str) {
        let first = Arc::new(AtomicBool::new(true));
        self.store.observe_stream_writes_with_fault(
            "actual provider-ID physical publication cut",
            move |entry| {
                entry.token.as_deref() == Some("default")
                    && entry.payload.as_ref().is_some_and(|payload| {
                        payload.as_array().is_some_and(|chunks| {
                            chunks.iter().any(|chunk| chunk["type"] == event_type)
                        })
                    })
                    && first.swap(false, Ordering::SeqCst)
            },
        );
    }
    pub async fn status(&self, id: &str) -> RunStatus {
        self.database.get_run(id).await.unwrap().status
    }
    pub async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        drop(self.store);
        self.database.pool().close().await;
    }
}
