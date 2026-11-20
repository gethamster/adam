//! Real compiled SessionRuntime and fresh SQLite pools. Faults target real owned appends.
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_protocol::{DeliverPayload, RunMode, SendCommand, SessionCommand, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::durable_session_store::DurableSessionState;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, RunStatus, SqliteStore, StepStatus, WorkflowRegistry, WorldStore,
};
use serde_json::{Value, json};

use super::model::Scenario;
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
                ..EngineConfig::for_deployment("manual-compaction-usage")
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
        tokio::time::timeout(Duration::from_secs(20), self.engine.drive(id))
            .await
            .expect("bounded actual native Session drive")
            .unwrap();
    }
    pub async fn start(&self, scenario: Scenario) -> String {
        let actor = serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
            "principalId":"alice","principalType":"user"}))
        .unwrap();
        let mut input = RunInput::new(
            adam_channel::ChannelAdapter::bare("http"),
            Some(actor),
            RunInputMessage {
                message: Some(UserContent::text(format!(
                    "CASE:{} earlier real conversation",
                    scenario.name()
                ))),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        if scenario == Scenario::ApprovedRetry {
            // This journey retains and answers a real human budget prompt across reopen.
            input.capabilities = Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            });
        }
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
                    auth: Some(Some(
                        serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
                "principalId":"alice","principalType":"user"}))
                        .unwrap(),
                    )),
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
    /// Sends an exact structured answer through the real Session command ingress. The caller
    /// arms faults only after this native delivery has been accepted, before driving its step.
    pub async fn answer(&self, id: &str, request_id: &str, principal: &str) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(
                        serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
                "principalId":principal,"principalType":"user"}))
                        .unwrap(),
                    )),
                    payload: DeliverPayload {
                        input_responses: Some(vec![adam_protocol::InputResponse {
                            request_id: request_id.into(),
                            option_id: Some("continue".into()),
                            text: None,
                        }]),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }
    pub fn fault_ordinary_completed(&self) {
        let first = Arc::new(AtomicBool::new(true));
        self.store.observe_stream_writes_with_fault(
            "actual paid approved-window publication cut",
            move |entry| {
                entry.token.as_deref() == Some("default")
                    && entry.payload.as_ref().is_some_and(|payload| {
                        payload.as_array().is_some_and(|chunks| {
                            chunks.iter().any(|chunk| chunk["type"] == "step.completed")
                        })
                    })
                    && first.swap(false, Ordering::SeqCst)
            },
        );
    }
    pub async fn compact(&self, id: &str) {
        let result = self
            .runtime
            .dispatch_session(id, SessionCommand::Compact)
            .await
            .unwrap();
        assert!(matches!(
            result,
            adam_protocol::SessionCommandResult::Compact(
                adam_protocol::SessionMaintenanceResult::Accepted { .. }
            )
        ));
        self.drive(id).await;
    }
    pub async fn checkpoint(&self, id: &str, compact: bool) -> DurableSessionState {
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
                let is_compact = step
                    .input
                    .get("input")
                    .and_then(|input| input.get("control"))
                    == Some(&json!("compact"));
                if compact && !is_compact {
                    return None;
                }
                let result: DurableStepResult = serde_json::from_value(step.output?).unwrap();
                Some(result.fields.session_state)
            })
            .expect("actual completed turnStep checkpoint")
    }
    pub async fn events(&self, id: &str) -> Vec<Value> {
        self.chunks(id, "default").await
    }
    pub async fn chunks(&self, id: &str, name: &str) -> Vec<Value> {
        let tail = self
            .database
            .stream_info(id, name)
            .await
            .unwrap()
            .tail_index;
        if tail < 0 {
            return vec![];
        }
        self.database
            .stream_chunks(id, name, 0, (tail + 1) as usize)
            .await
            .unwrap()
            .chunks
            .into_iter()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .collect()
    }
    pub async fn receipts(&self, id: &str) -> Vec<Value> {
        let mut records = vec![];
        for name in self.database.list_streams(id).await.unwrap() {
            if name.contains("eve.internal.session-usage-handoff") {
                records.extend(self.chunks(id, &name).await);
            }
        }
        records
    }
    pub fn fault_completed(&self, unknown_receipt: bool) {
        let first = Arc::new(AtomicBool::new(true));
        self.store.observe_stream_writes_with_fault(
            "actual paid manual summary publication cut",
            move |entry| {
                let namespace = entry.token.as_deref().unwrap_or_default();
                if unknown_receipt && namespace.contains("eve.internal.session-usage-handoff") {
                    return true;
                }
                namespace == "default"
                    && entry.payload.as_ref().is_some_and(|payload| {
                        payload.as_array().is_some_and(|chunks| {
                            chunks
                                .iter()
                                .any(|chunk| chunk["type"] == "compaction.completed")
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
