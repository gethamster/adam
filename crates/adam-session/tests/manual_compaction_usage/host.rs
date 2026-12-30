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

use super::model::{Model, Scenario};
use super::{assert_latest_memory, assert_memory_bindings, assert_summary_delta, directory, usage};
#[path = "../support/observed_store.rs"]
#[allow(dead_code)]
mod observed_store;

pub struct Host {
    pub database: Arc<SqliteStore>,
    pub store: Arc<observed_store::ObservedStore>,
    pub engine: Arc<Engine>,
    pub runtime: Arc<SessionRuntime>,
    background_worker: parking_lot::Mutex<Option<adam_workflow::WorkerHandle>>,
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
            background_worker: parking_lot::Mutex::new(None),
        }
    }
    pub async fn drive(&self, id: &str) {
        if self.background_worker.lock().is_some() {
            self.drive_all().await;
            return;
        }
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, self.engine.drive(id))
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
        if scenario == Scenario::ApprovedRetry || scenario.held_budget() {
            // This journey retains and answers a real human budget prompt across reopen.
            input.capabilities = Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            });
        }
        let handle = self.runtime.create_session(input).await.unwrap();
        let id = handle.session_id;
        drop(handle.events);
        if scenario == Scenario::HeldBackgroundCancel {
            self.drive_all().await;
        } else {
            self.drive(&id).await;
        }
        id
    }
    pub async fn send(&self, id: &str, text: &str) {
        self.send_as(id, text, Some("alice")).await;
    }
    pub fn send_as<'a>(
        &'a self,
        id: &'a str,
        text: &'a str,
        principal: Option<&'a str>,
    ) -> adam_definitions::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.runtime
                .dispatch_session(
                    id,
                    SessionCommand::Send(SendCommand {
                        auth: Some(principal.map(actor)),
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
        })
    }
    /// Lets the real worker drive dependent task owners concurrently with their Session.
    pub fn drive_all(&self) -> adam_definitions::BoxFuture<'_, ()> {
        Box::pin(async move {
            self.background_worker
                .lock()
                .get_or_insert_with(|| self.engine.spawn_worker());
            tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
                loop {
                    // A root may await its child's start ACK inside a native step. Serial
                    // Engine::drive calls cannot reach that child. Observe the worker's real
                    // released root lease and drained wakeup instead of inventing a task view.
                    let runnable_roots: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM runs WHERE workflow_name = ? \
                         AND status IN ('pending', 'running') \
                         AND (lease_worker IS NOT NULL OR wake_at IS NOT NULL)",
                    )
                    .bind("workflow//eve//workflowEntry")
                    .fetch_one(self.database.pool())
                    .await
                    .unwrap();
                    if runnable_roots == 0 {
                        return;
                    }
                    tokio::time::sleep(self.engine.config().poll_interval).await;
                }
            })
            .await
            .expect("bounded actual background task and Session drive");
        })
    }
    pub fn assert_working_background_task<'a>(
        &'a self,
        state: &'a DurableSessionState,
    ) -> adam_definitions::BoxFuture<'a, ()> {
        Box::pin(async move {
            let runs = adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(
                state.session_state(),
            )
            .unwrap();
            let task = runs
                .iter()
                .find(|run| run.call_id == "held-budget-worker")
                .unwrap();
            let child = self.database.get_run(&task.address.run_id).await.unwrap();
            assert_eq!(child.status, RunStatus::Running);
            assert_eq!(child.input["session"]["id"], state.session_id);
            assert_eq!(child.input["taskId"], task.task.task_id);
            let initial: adam_protocol::TaskView =
                serde_json::from_value(child.input["initialView"].clone()).unwrap();
            assert_eq!(initial.task_id, task.task.task_id);
            assert!(matches!(
                initial.state,
                adam_protocol::TaskViewState::Working
            ));
            // A dispatch receipt alone is insufficient: the authored body's actual webhook
            // proves that this same owner passed ready admission and entered its gated work.
            tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
                loop {
                    let hooks = self.database.list_hooks(&child.run_id).await.unwrap();
                    if hooks.iter().any(|hook| hook.is_webhook && !hook.disposed) {
                        return;
                    }
                    tokio::time::sleep(self.engine.config().poll_interval).await;
                }
            })
            .await
            .expect("actual background body creates its owned gate");
        })
    }
    pub fn cancel<'a>(
        &'a self,
        id: &'a str,
        turn_id: &'a str,
        background: bool,
    ) -> adam_definitions::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.runtime
                .dispatch_session(
                    id,
                    SessionCommand::Cancel(adam_protocol::CancelCommand {
                        turn_id: Some(turn_id.into()),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
            if background {
                self.drive_all().await;
            } else {
                self.drive(id).await;
            }
        })
    }
    pub fn cancel_unknown_task<'a>(&'a self, id: &'a str) -> adam_definitions::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.runtime
                .dispatch_session(
                    id,
                    SessionCommand::Cancel(adam_protocol::CancelCommand {
                        task_id: Some("absent-budget-fixture-task".into()),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
            self.drive_all().await;
        })
    }
    pub fn fault_budget_withdrawal(&self, request_id: &str) {
        let request_id = request_id.to_string();
        self.store.observe_stream_writes_with_fault(
            "actual budget withdrawal append refused",
            move |entry| {
                entry.token.as_deref() == Some("default")
                    && entry.payload.as_ref().is_some_and(|payload| {
                        payload.as_array().is_some_and(|chunks| {
                            chunks.iter().any(|chunk| {
                                chunk["type"] == "input.resolved"
                                    && chunk["data"]["resolutions"].as_array().is_some_and(
                                        |resolutions| {
                                            resolutions.iter().any(|resolution| {
                                                resolution["requestId"] == request_id
                                                    && resolution["outcome"] == "ignored"
                                            })
                                        },
                                    )
                            })
                        })
                    })
            },
        );
    }
    /// Sends an exact structured answer through the real Session command ingress. The caller
    /// arms faults only after this native delivery has been accepted, before driving its step.
    pub async fn answer(&self, id: &str, request_id: &str, principal: &str) {
        self.answer_as(id, request_id, Some(principal)).await;
    }
    pub fn answer_as<'a>(
        &'a self,
        id: &'a str,
        request_id: &'a str,
        principal: Option<&'a str>,
    ) -> adam_definitions::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.runtime
                .dispatch_session(
                    id,
                    SessionCommand::Send(SendCommand {
                        auth: Some(principal.map(actor)),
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
        })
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
    pub fn cancelled_checkpoint<'a>(
        &'a self,
        id: &'a str,
    ) -> adam_definitions::BoxFuture<'a, DurableSessionState> {
        Box::pin(async move {
            self.database
                .list_steps(id)
                .await
                .unwrap()
                .into_iter()
                .rev()
                .find_map(|step| {
                    if step.step_name != "settleCancelledTurn"
                        || step.status != StepStatus::Completed
                    {
                        return None;
                    }
                    serde_json::from_value(step.output?.get("sessionState")?.clone()).ok()
                })
                .expect("actual committed cancellation checkpoint")
        })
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
    pub async fn openings(&self, id: &str) -> Vec<Value> {
        let mut records = vec![];
        for name in self.database.list_streams(id).await.unwrap() {
            if name.contains("eve.internal.compaction-memory-opening.v1.") {
                records.extend(self.chunks(id, &name).await);
            }
        }
        records
    }
    pub fn fault_opening(&self, scenario: Scenario) {
        let first = Arc::new(AtomicBool::new(true));
        let store = Arc::downgrade(&self.store);
        let predicate = move |entry: &observed_store::Observed| {
            let opening =
                entry.token.as_deref().is_some_and(|name| {
                    name.contains("eve.internal.compaction-memory-opening.v1.")
                }) && entry.payload.as_ref().is_some_and(|payload| {
                    payload
                        .as_array()
                        .is_some_and(|chunks| chunks.iter().any(|chunk| chunk["kind"] == "opening"))
                });
            // The precommit outage remains active through native retries; it must never turn
            // a refused maintenance command into a successful waiting checkpoint.
            if opening
                && (scenario == Scenario::OpeningBefore || first.swap(false, Ordering::SeqCst))
            {
                if scenario == Scenario::OpeningUnknown {
                    store
                        .upgrade()
                        .expect("fault store remains owned by the actual host")
                        .fail_stream_reads("actual opening acknowledgement readback unavailable");
                }
                return true;
            }
            false
        };
        if scenario == Scenario::OpeningBefore {
            self.store.observe_stream_writes_with_fault(
                "actual opening refused before commit",
                predicate,
            );
        } else {
            self.store.observe_stream_writes_with_after_fault(
                "actual opening committed with lost acknowledgement",
                predicate,
            );
        }
    }
    pub fn fault_after_memory_recall(&self) {
        let first = Arc::new(AtomicBool::new(true));
        self.store.observe_stream_writes_with_fault(
            "actual waiting publication after memory recall",
            move |entry| {
                entry.token.as_deref() == Some("default")
                    && entry.payload.as_ref().is_some_and(|payload| {
                        payload.as_array().is_some_and(|chunks| {
                            chunks
                                .iter()
                                .any(|chunk| chunk["type"] == "session.waiting")
                        })
                    })
                    && first.swap(false, Ordering::SeqCst)
            },
        );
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
        let worker = self.background_worker.into_inner();
        if let Some(worker) = worker {
            tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, worker.shutdown())
                .await
                .expect("background worker reaches its real durable shutdown boundary");
        }
        drop(self.runtime);
        drop(self.engine);
        drop(self.store);
        self.database.pool().close().await;
    }
}

pub fn memory_retry_after_recall(model: &Model) -> adam_definitions::BoxFuture<'_, ()> {
    Box::pin(async move {
        let directory = directory(Scenario::MemoryRetry);
        let path = directory.path().join("session.sqlite");
        let host = Host::open(&path).await;
        let id = host.start(Scenario::MemoryRetry).await;
        let before = usage(&host.checkpoint(&id, false).await);
        let ordinary_receipts = host.receipts(&id).await;
        assert_eq!(ordinary_receipts.len(), 1);
        assert_eq!(ordinary_receipts[0]["version"], 2);
        assert_eq!(ordinary_receipts[0]["run_id"], id);
        assert_eq!(ordinary_receipts[0]["models"][0]["outcome"], "completed");
        host.fault_after_memory_recall();
        host.compact(&id).await;
        assert!(
            host.store
                .log()
                .iter()
                .any(|entry| entry.faulted && entry.token.as_deref() == Some("default"))
        );
        assert_eq!(model.observation(&id).summaries, 2);
        let memory = model.memory(&id);
        let captures: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "requested")
            .collect();
        let recalls: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "completed")
            .collect();
        assert_eq!((captures.len(), recalls.len()), (2, 2));
        assert_eq!(captures[0].id, captures[1].id);
        assert_eq!(recalls[0].id, recalls[1].id);
        let openings = assert_memory_bindings(&host, model, &id, 1).await;
        let opening = openings
            .iter()
            .find(|record| record["kind"] == "opening")
            .unwrap();
        let step = host
            .database
            .get_step(&id, opening["step_id"].as_str().unwrap())
            .await
            .unwrap();
        assert_eq!(step.attempt, 2);
        let checkpoint = host.checkpoint(&id, true).await;
        assert_latest_memory(&checkpoint, 1);
        assert_summary_delta(&before, &usage(&checkpoint), 2);
        let all_paid = host.receipts(&id).await;
        assert!(all_paid.starts_with(&ordinary_receipts));
        let paid = &all_paid[ordinary_receipts.len()..];
        assert_eq!(paid.len(), 1);
        assert_eq!(paid[0]["version"], 3);
        assert_eq!(paid[0]["run_id"], id);
        assert_eq!(paid[0]["session_id"], id);
        assert_eq!(paid[0]["step_id"], step.step_id);
        assert_eq!(paid[0]["attempt"], 1);
        let observations = paid[0]["observations"].as_array().unwrap();
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0]["session_only"], true);
        assert_eq!(observations[0]["input_tokens"], 14);
        assert_eq!(observations[0]["output_tokens"], 3);
        assert_eq!(observations[0]["cost_usd"], 0.25);
        assert_eq!(paid[0]["models"], serde_json::json!([]));
        let events = host.events(&id).await;
        host.close().await;
        let host = Host::open(&path).await;
        host.drive(&id).await;
        assert_eq!(
            model.memory(&id),
            memory,
            "committed cold replay repeats neither callback nor adoption"
        );
        assert_eq!(model.observation(&id).summaries, 2);
        assert_eq!(host.openings(&id).await, openings);
        assert_eq!(host.receipts(&id).await, all_paid);
        assert_eq!(host.events(&id).await, events);
        assert_eq!(host.checkpoint(&id, true).await, checkpoint);
        host.close().await;
        directory.close().unwrap();
    })
}

pub fn memory_automatic(model: &Model) -> adam_definitions::BoxFuture<'_, ()> {
    Box::pin(async move {
        let directory = directory(Scenario::MemoryAuto);
        let path = directory.path().join("session.sqlite");
        let host = Host::open(&path).await;
        let id = host.start(Scenario::MemoryAuto).await;
        let first = usage(&host.checkpoint(&id, false).await);
        host.send(
            &id,
            "Two actual tool batches fill the model window in the same turn",
        )
        .await;
        let observation = model.observation(&id);
        assert_eq!(
            (
                observation.ordinary,
                observation.summaries,
                observation.effects
            ),
            (4, 2, 2)
        );
        let memory = model.memory(&id);
        let captures: Vec<_> = memory
            .iter()
            .filter(|operation| operation.phase == "requested")
            .collect();
        assert_eq!(captures.len(), 2);
        assert_eq!(
            captures[0].turn, captures[1].turn,
            "both automatic openings belong to one human turn"
        );
        assert_eq!(captures[0].principal.as_deref(), Some("alice"));
        assert_ne!(captures[0].id, captures[1].id);
        let openings = assert_memory_bindings(&host, model, &id, 2).await;
        let accepted: Vec<_> = openings
            .iter()
            .filter(|record| record["kind"] == "opening")
            .collect();
        assert_eq!(
            accepted[0]["step_id"], accepted[1]["step_id"],
            "the real batch shares one native step"
        );
        assert_eq!(accepted[0]["ordinal"], 0);
        assert_eq!(accepted[1]["ordinal"], 1);
        let checkpoint = host.checkpoint(&id, false).await;
        assert_latest_memory(&checkpoint, 2);
        let total = usage(&checkpoint);
        assert_eq!(
            total.session.input_tokens - first.session.input_tokens,
            240_000 + 7 + 28
        );
        assert_eq!(total.session.cost_usd - first.session.cost_usd, 0.875);
        let events = host.events(&id).await;
        host.close().await;
        let host = Host::open(&path).await;
        host.drive(&id).await;
        assert_eq!(usage(&host.checkpoint(&id, false).await), total);
        assert_eq!(host.events(&id).await, events);
        assert_eq!(host.openings(&id).await, openings);
        assert_eq!(model.memory(&id), memory);
        assert_eq!(model.observation(&id).summaries, 2);
        host.close().await;
        directory.close().unwrap();
    })
}

pub fn opening_ack(model: &Model, scenario: Scenario) -> adam_definitions::BoxFuture<'_, ()> {
    Box::pin(async move {
        let directory = directory(scenario);
        let path = directory.path().join("session.sqlite");
        let host = Host::open(&path).await;
        let id = host.start(scenario).await;
        let before = usage(&host.checkpoint(&id, false).await);
        let waiting_before = super::event_count(&host.events(&id).await, "session.waiting");
        host.fault_opening(scenario);
        host.compact(&id).await;
        assert!(host.store.log().iter().any(|entry| {
            entry.faulted
                && entry
                    .token
                    .as_deref()
                    .is_some_and(|name| name.contains("eve.internal.compaction-memory-opening.v1."))
        }));
        host.store.disarm();
        let records = host.openings(&id).await;
        let accepted = records
            .iter()
            .filter(|record| record["kind"] == "opening")
            .count();
        if scenario == Scenario::OpeningAfter {
            assert_eq!(
                accepted, 1,
                "lost ACK is read back, never blindly appended twice"
            );
            assert_eq!(model.observation(&id).summaries, 1);
            let memory = model.memory(&id);
            assert_eq!(
                memory
                    .iter()
                    .filter(|operation| operation.phase == "requested")
                    .count(),
                1
            );
            assert_eq!(
                memory
                    .iter()
                    .filter(|operation| operation.phase == "completed")
                    .count(),
                1
            );
            assert_memory_bindings(&host, model, &id, 1).await;
            assert_summary_delta(&before, &usage(&host.checkpoint(&id, true).await), 1);
            assert_ne!(host.status(&id).await, RunStatus::Failed);
            assert_eq!(
                super::event_count(&host.events(&id).await, "session.waiting"),
                waiting_before + 1
            );
        } else {
            assert_eq!(accepted, usize::from(scenario == Scenario::OpeningUnknown));
            assert!(
                model.memory(&id).is_empty(),
                "neither missing acceptance nor unreadable ACK authorizes a memory callback"
            );
            assert_eq!(model.observation(&id).summaries, 0);
            assert_eq!(
                model.observation(&id).ordinary,
                1,
                "native refusal admits no new provider call"
            );
            assert_eq!(
                host.status(&id).await,
                RunStatus::Failed,
                "an unverified opening is a native failure, never a successful maintenance wait"
            );
            assert_eq!(
                super::event_count(&host.events(&id).await, "session.waiting"),
                waiting_before,
                "refusal cannot publish a false waiting success"
            );
            assert!(
                super::compact_checkpoints(&host, &id).await.is_empty(),
                "refusal commits no successful Compact checkpoint"
            );
            assert_eq!(usage(&host.checkpoint(&id, false).await), before);
        }
        let events = host.events(&id).await;
        let status = host.status(&id).await;
        let memory = model.memory(&id);
        let summaries = model.observation(&id).summaries;
        host.close().await;
        let host = Host::open(&path).await;
        host.drive(&id).await;
        assert_eq!(host.openings(&id).await, records);
        assert_eq!(host.events(&id).await, events);
        assert_eq!(host.status(&id).await, status);
        assert_eq!(model.memory(&id), memory);
        assert_eq!(model.observation(&id).summaries, summaries);
        host.close().await;
        directory.close().unwrap();
    })
}

fn actor(principal: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"attributes":{},"authenticator":"fixture",
        "principalId":principal,"principalType":"user"}))
    .unwrap()
}
