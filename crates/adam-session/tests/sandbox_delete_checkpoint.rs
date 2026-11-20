//! Actual native SQLite checkpoints: open first, delete a persisted target later, then reopen.
//! Uses an in-process recording-only backend; no OS-process or provider/compute proof is claimed.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::{
    AgentDefinition, Experimental, ModelInstance, WorkflowConfig, WorkflowRetention,
};
use adam_definitions::approval::Approval;
use adam_definitions::sandbox::{
    OwnSandboxDefinition, SandboxBackendSessionState, SandboxBackendSource, SandboxDefinition,
    SandboxDeleteOptions,
};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_definitions::{BoxFuture, Export};
use adam_harness::pending_input_batches::get_pending_input_batches;
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverPayload, InputResponse, RunMode, SendCommand, SessionAuthContext, SessionCapabilities,
    SessionCommand, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use adam_session::durable_session_store::DurableSessionState;
use adam_session::session::entry_input::WorkflowEntryResult;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, EventData, RunStatus, SqliteStore, StepStatus, WorkerHandle,
    WorkflowRegistry, WorldStore,
};
use serde_json::{Value, json};

#[path = "sandbox_delete_checkpoint/backend.rs"]
mod backend;
use backend::{Backend, Calls};

struct Model(MockModel);
impl ModelResolver for Model {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

fn principal() -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":"alice","principalType":"user","attributes":{}})).unwrap()
}

async fn install(calls: Arc<Calls>) {
    // One bundle/model install for the entire test. SQLite reopen does not replace globals.
    let model = MockModel::respond(|request| {
        let done = |name: &str| {
            request
                .tool_results
                .iter()
                .any(|result| result.name == name)
        };
        let name = if done("finish") {
            return MockModelResponse::from("TASK-FINISHED");
        } else if done("delete") {
            "finish"
        } else if done("open") {
            "delete"
        } else {
            "open"
        };
        let failed = request
            .user_messages
            .iter()
            .any(|message| message == "failed");
        if name == "finish" {
            eprintln!(
                "native fixture finish flags: selected_fail={failed}, authored_users={}, any_exact_failed={}, any_failed_line={}",
                request.user_messages.len(),
                request
                    .messages
                    .iter()
                    .any(|message| message.text == "failed"),
                request
                    .messages
                    .iter()
                    .any(|message| message.text.lines().any(|line| line == "failed"))
            );
        }
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                name: name.into(),
                id: Some(format!("{name}-call")),
                input: Some(json!({"fail":failed})),
            }],
            ..Default::default()
        }
    });
    adam_session::install_default_model_resolver(Arc::new(Model(model)));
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
    input.name = Some("sandbox-delete-checkpoint".into());
    input.agent = Some(AgentDefinition {
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    for name in ["open", "delete", "finish"] {
        let mut tool = ToolDefinition::new(
            format!("Fixture {name}"),
            json!({"type":"object","properties":{"fail":{"type":"boolean"}}})
                .as_object()
                .unwrap()
                .clone(),
            Arc::new(move |input, ctx| {
                Box::pin(async move {
                    match name {
                        "open" => {
                            ctx.get_sandbox().await?;
                        }
                        "delete" => {
                            ctx.get_sandbox()
                                .await?
                                .delete(SandboxDeleteOptions::default())
                                .await?;
                        }
                        "finish" if input["fail"] == true => {
                            eprintln!("native fixture trusted finish failure branch entered");
                            // Existing trusted native boundary path, not an invented terminal event.
                            return Err(ToolError::other(
                                adam_harness::HarnessError::boundary_hook(
                                    adam_harness::HarnessError::message(
                                        "fixture terminal boundary failure",
                                    ),
                                ),
                            ));
                        }
                        _ => {}
                    }
                    Ok(ToolOutcome::Value(json!({"executed":name})))
                })
            }),
        );
        if name != "open" {
            tool.approval = Some(Approval::always());
        }
        let tool = Arc::new(tool);
        input.modules.push(ProgrammaticAgentModule::default_export(
            format!("tools/{name}.ts"),
            move || Ok(Export::Tool(tool.clone())),
        ));
    }
    let sandbox = Arc::new(SandboxDefinition::Own(OwnSandboxDefinition {
        backend: Some(SandboxBackendSource::Value(Arc::new(Backend(calls)))),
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

struct Host {
    runtime: Arc<SessionRuntime>,
    store: Arc<SqliteStore>,
    worker: WorkerHandle,
}
impl Host {
    async fn open(path: &Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.unwrap());
        let registry = WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone(),
            registry,
            EngineConfig {
                poll_interval: Duration::from_millis(10),
                park_after: Duration::from_millis(20),
                ..EngineConfig::for_deployment("sandbox-delete-checkpoint")
            },
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                session_timeout_ms: Some(None),
                model_calls_per_step: 1,
                ..Default::default()
            },
        );
        let worker = engine.spawn_worker();
        Self {
            runtime,
            store,
            worker,
        }
    }
    async fn close(self) {
        self.worker.shutdown().await;
        self.store.pool().close().await;
    }
    async fn start(&self, case: &str) -> String {
        self.runtime
            .create_session(RunInput {
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    adam_channel::ChannelAdapter::bare("http"),
                    Some(principal()),
                    RunInputMessage {
                        message: Some(UserContent::text(case)),
                        ..Default::default()
                    },
                    RunMode::Task,
                )
            })
            .await
            .unwrap()
            .session_id
    }
    async fn checkpoint(&self, id: &str, tool: &str) -> (String, DurableSessionState, String) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                for step in self.store.list_steps(id).await.unwrap().into_iter().rev() {
                    if step.step_name != "turnStep" || step.status != StepStatus::Completed {
                        continue;
                    }
                    let Some(output) = step.output else { continue };
                    let result: DurableStepResult = serde_json::from_value(output).unwrap();
                    let batches = get_pending_input_batches(
                        result.fields.session_state.session().state.as_ref(),
                    );
                    if let Some(request) = batches
                        .iter()
                        .flat_map(|batch| &batch.requests)
                        .find(|request| request.action.tool_name == tool)
                    {
                        return (
                            step.step_id,
                            result.fields.session_state,
                            request.request_id.clone(),
                        );
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual committed pending-approval checkpoint")
    }
    async fn approve(&self, id: &str, request: String) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(principal())),
                    payload: DeliverPayload {
                        input_responses: Some(vec![InputResponse {
                            request_id: request,
                            option_id: Some("approve".into()),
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
    async fn terminal(&self, id: &str) -> RunStatus {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = self.store.get_run(id).await.unwrap();
                if run.status.is_terminal() {
                    return run.status;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual terminal owner")
    }
}

#[tokio::test]
async fn persisted_sandbox_delete_clears_the_next_checkpoint_and_cold_terminal_target() {
    let calls = Arc::new(Calls::default());
    install(calls.clone()).await;
    for case in ["done", "reset", "failed"] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("session.sqlite");
        let host = Host::open(&database).await;
        let id = host.start(case).await;
        let (opened_step, opened, delete_request) = host.checkpoint(&id, "delete").await;
        let target: SandboxBackendSessionState = opened
            .session()
            .sandbox_state
            .clone()
            .expect("framework must have persisted a real earlier open");
        let opening = host
            .store
            .list_steps(&id)
            .await
            .unwrap()
            .into_iter()
            .filter(|step| step.step_name == "turnStep" && step.status == StepStatus::Completed)
            .find_map(|step| {
                let result: DurableStepResult = serde_json::from_value(step.output?).unwrap();
                (matches!(
                    result.action,
                    adam_session::session::turn_step_types::DurableStepAction::Continue
                ) && result.fields.session_state.session().sandbox_state.as_ref() == Some(&target))
                .then_some(step.step_id)
            })
            .expect("actual opening step committed its Some target before the approval wait");
        assert_ne!(opening, opened_step);
        assert!(!target.session_key.is_empty());
        let before_delete = calls.events();
        assert!(before_delete.iter().any(|event| event["kind"] == "create"
            && event["key"] == target.session_key
            && event["existing"].is_null()));
        host.close().await;

        let host = Host::open(&database).await;
        let (_, restored, request) = host.checkpoint(&id, "delete").await;
        assert_eq!(request, delete_request);
        assert_eq!(restored.session().sandbox_state, Some(target.clone()));
        host.approve(&id, request).await;
        let (deleted_step, deleted, finish_request) = host.checkpoint(&id, "finish").await;
        assert_ne!(
            opened_step, deleted_step,
            "delete must cross a later actual durable boundary"
        );
        assert!(
            deleted.session().sandbox_state.is_none(),
            "a successful explicit delete must replace the persisted Some target with None"
        );
        let events = calls.events();
        assert!(events.iter().any(|event| event["kind"] == "create"
            && event["key"] == target.session_key
            && event["existing"] == json!(target.metadata)));
        assert_eq!(
            events
                .iter()
                .filter(|event| event["kind"] == "delete" && event["state"] == json!(target))
                .count(),
            1,
            "delete exactly the previously checkpointed target"
        );
        let before_terminal = events.clone();
        host.close().await;

        // Fresh native runtime/pool over the real journal, in the SAME process and bundle.
        let host = Host::open(&database).await;
        let (_, reopened, request) = host.checkpoint(&id, "finish").await;
        assert_eq!(request, finish_request);
        assert!(reopened.session().sandbox_state.is_none());
        assert_eq!(
            calls.events(),
            before_terminal,
            "replay alone cannot restore/create/start the deleted target"
        );
        let finish_batches = get_pending_input_batches(reopened.session_state());
        let pending_finish = finish_batches
            .iter()
            .flat_map(|batch| &batch.requests)
            .find(|request| request.action.tool_name == "finish")
            .unwrap();
        assert_eq!(
            pending_finish.action.input["fail"],
            json!(case == "failed"),
            "actual captured finish input must select the intended native terminal journey"
        );
        if case == "reset" {
            host.runtime
                .dispatch_session(&id, SessionCommand::Reset(Default::default()))
                .await
                .unwrap();
        } else {
            host.approve(&id, request).await;
        }
        let status = host.terminal(&id).await;
        assert_eq!(
            status,
            if case == "failed" {
                RunStatus::Failed
            } else {
                RunStatus::Completed
            }
        );
        assert_eq!(
            calls.events(),
            before_terminal,
            "Done/Reset-terminal/Failed must perform no sandbox cleanup, acknowledge, create, start, prewarm or setup after the proven None checkpoint"
        );
        let steps = host.store.list_steps(&id).await.unwrap();
        let cleanup = steps
            .iter()
            .filter(|step| step.step_name == "endSessionSandbox")
            .collect::<Vec<_>>();
        assert!(
            cleanup.is_empty(),
            "the real terminal no-target branch must not create cleanup work"
        );
        assert!(steps.iter().all(|step| !matches!(
            step.step_name.as_str(),
            "checkpointTerminalSessionSandbox" | "acknowledgeSessionSandboxCleanup"
        )));
        let terminal_events = host.store.list_events(&id, 0, 1000).await.unwrap();
        let terminal = terminal_events
            .iter()
            .find(|event| {
                matches!(
                    event.data,
                    EventData::RunCompleted { .. } | EventData::RunFailed { .. }
                )
            })
            .expect("actual native terminal event");
        match (&terminal.data, case) {
            (
                EventData::RunCompleted {
                    output: Some(output),
                },
                "done" | "reset",
            ) => {
                let result: WorkflowEntryResult = serde_json::from_value(output.clone()).unwrap();
                // The wire result has no expiry discriminant. Observe the actual Reset path's
                // empty result separately from the authored Done output, without inventing one.
                assert_eq!(
                    result.output,
                    json!(if case == "done" { "TASK-FINISHED" } else { "" })
                );
                assert_ne!(result.is_error, Some(true));
            }
            (EventData::RunFailed { error, .. }, "failed") => {
                assert_eq!(
                    error.message,
                    adam_session::session::finalization::safe_outer_workflow_error().to_string()
                );
            }
            (event, _) => panic!("unexpected terminal outcome for {case}: {event:?}"),
        }
        host.close().await;
    }
}
