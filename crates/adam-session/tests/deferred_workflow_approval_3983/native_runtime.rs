//! Approval-to-report-to-result observations through the owning SessionRuntime and SQLite.
use super::*;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_definitions::agent::ModelInstance;
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverPayload, SendCommand, SessionCommand, SessionCommandResult, SessionSendCommandResult,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, RuntimeSession, get_active_runtime_session,
    set_runtime_session_compiled_artifacts, with_bundled_compiled_artifacts,
};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use futures::StreamExt;
use std::time::Duration;

#[path = "native_bundle.rs"]
mod bundle;

// Durable workflow steps are spawned independently of this test's task-local scope.
// Restore the exact baseline snapshot even when a strict native assertion panics.
struct ProcessBundleRestore {
    session: Arc<RuntimeSession>,
    previous: BundledCompiledArtifacts,
}
impl ProcessBundleRestore {
    fn install(artifacts: BundledCompiledArtifacts) -> Self {
        let session = get_active_runtime_session();
        assert_eq!(session.id, "process-default");
        let previous = session
            .compiled_artifacts()
            .expect("initialized test binary bundle");
        set_runtime_session_compiled_artifacts(&session, artifacts);
        Self { session, previous }
    }
}
impl Drop for ProcessBundleRestore {
    fn drop(&mut self) {
        set_runtime_session_compiled_artifacts(&self.session, self.previous.clone());
    }
}

struct Resolver(Arc<Model>);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone() as adam_model::SharedModel;
        Box::pin(async move { Ok(model) })
    }
}

struct NativeFixture {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
}
impl NativeFixture {
    async fn open(path: &std::path::Path) -> Self {
        let store = Arc::new(SqliteStore::open(path).await.expect("native SQLite store"));
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone() as Arc<dyn WorldStore>,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("3983-native-session")
            },
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                ..Default::default()
            },
        );
        Self {
            runtime,
            engine,
            store,
        }
    }
    async fn close(self) {
        let Self {
            runtime,
            engine,
            store,
        } = self;
        drop(runtime);
        drop(engine);
        store.pool().close().await;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds Engine sweeps outside durable workflow bodies"
    )]
    async fn quiesce(&self) {
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
            for _ in 0..100 {
                let before = self
                    .store
                    .list_runs(adam_workflow::ListRunsParams {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert!(!before.has_more, "bounded native fixture run census");
                let count: u64 = before.data.iter().map(|run| run.event_count).sum();
                for run in before.data.iter().filter(|run| !run.status.is_terminal()) {
                    self.engine.execute_once(&run.run_id).await.unwrap();
                }
                let after = self
                    .store
                    .list_runs(adam_workflow::ListRunsParams {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert!(!after.has_more);
                assert!(
                    after.data.iter().all(|run| run.status != RunStatus::Failed),
                    "an actual session/workflow setup failure is not behavioral RED"
                );
                if after.data.iter().map(|run| run.event_count).sum::<u64>() == count {
                    return;
                }
            }
            panic!("native session/workflow did not quiesce within100 sweeps");
        })
        .await
        .expect("bounded native session/workflow drive");
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "native test host bounds an external event snapshot outside durable workflow bodies"
    )]
    async fn events(&self, session: &str) -> Vec<JsonValue> {
        let stream = self
            .runtime
            .get_event_snapshot(session, Default::default())
            .await
            .unwrap();
        let events = tokio::time::timeout(
            Duration::from_secs(2),
            stream.take(1025).collect::<Vec<_>>(),
        )
        .await
        .expect("bounded native event snapshot");
        assert!(events.len() <= 1024, "bounded native event count");
        events
            .into_iter()
            .map(|event| serde_json::to_value(event.unwrap()).unwrap())
            .collect()
    }
    async fn admissions(&self) -> usize {
        let page = self
            .store
            .list_runs(adam_workflow::ListRunsParams {
                workflow_name: Some(workflow_tool_run_workflow_id()),
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!page.has_more);
        page.data
            .iter()
            .filter(|run| run.input["toolName"] == "deploy")
            .count()
    }
}

fn matching<'a>(events: &'a [JsonValue], kind: &str) -> Vec<(usize, &'a JsonValue)> {
    events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == kind)
        .collect()
}

#[tokio::test]
async fn native_session_workflow_reports_only_after_approval_and_resumes_one_turn() {
    // Existing owning baseline avoids inventing an unsupported restore-to-None API.
    super::support::bundle::install_bundle().await;
    for decision in ["approve", "cancel", "automatic-denial"] {
        let effects = Arc::new(Mutex::new(Vec::new()));
        let model = Arc::new(Model {
            first: Mutex::new(Some(vec![
                call("deploy", false),
                finish(FinishReason::ToolCalls),
            ])),
            ..Default::default()
        });
        let artifacts = bundle::bundle(effects.clone(), decision == "automatic-denial");
        let _process_bundle = ProcessBundleRestore::install(artifacts.clone());
        with_bundled_compiled_artifacts(artifacts, Some("3983-native-session"), async {
            install_default_model_resolver(Arc::new(Resolver(model.clone())));
            // Root seals this private parent and counts its contents, even on setup failure.
            let diagnostic_parent = std::env::var_os("ADAM_3983_DIAGNOSTIC_OUTPUT");
            let mut directory = Some(match diagnostic_parent.as_ref() {
                Some(parent) => tempfile::tempdir_in(parent).unwrap(),
                None => tempfile::tempdir().unwrap(),
            });
            let retained_from_start = diagnostic_parent.is_some()
                .then(|| directory.take().unwrap().keep());
            if let Some(path) = &retained_from_start {
                eprintln!("native_owned_diagnostic_directory={}", path.display());
            }
            let database = retained_from_start.as_deref()
                .unwrap_or_else(|| directory.as_ref().unwrap().path()).join("native-session.sqlite");
            let token = format!("http:3983-native-{decision}");
            let fixture = NativeFixture::open(&database).await;
            let initial_model_calls = model.prompts.lock().unwrap().len();
            let handle = fixture.runtime.create_session(RunInput {
                continuation_token:Some(token.clone()),
                capabilities:Some(SessionCapabilities {request_input:Some(true)}),
                ..RunInput::new(ChannelAdapter::bare("http"),Some(actor()),RunInputMessage {
                    message:Some(UserContent::text("Prepare deployment.")),..Default::default()
                },RunMode::Conversation)
            }).await.expect("real native SessionRuntime creates session");
            let session = handle.session_id.clone(); drop(handle);
            fixture.quiesce().await;
            let initial = fixture.events(&session).await;
            assert_eq!(fixture.admissions().await,0);
            assert!(effects.lock().unwrap().is_empty());
            assert!(matching(&initial,"action.partial").is_empty());
            let requests = matching(&initial,"input.requested");
            if decision == "automatic-denial" {
                assert!(requests.is_empty(), "automatic denial never asks for approval");
                let results = matching(&initial,"action.result");
                assert_eq!(results.len(),1);
                // Request-time policy denial is a failed tool result; human cancellation
                // remains rejected below. Keep the exact authored denial reason observable.
                assert_eq!(results[0].1["data"]["status"],"failed");
                assert_eq!(results[0].1["data"]["result"]["callId"],"call-deploy");
                assert_eq!(results[0].1["data"]["result"]["toolName"],"deploy");
                assert_eq!(results[0].1["data"]["result"]["isError"],true);
                assert_eq!(results[0].1["data"]["result"]["output"],"Deployment is forbidden.");
                assert_eq!(results[0].1["data"]["error"]["code"],"ACTION_RESULT_FAILED");
                assert_eq!(results[0].1["data"]["error"]["message"],"Deployment is forbidden.");
                assert_eq!(model.prompts.lock().unwrap().len(), initial_model_calls + 2,
                    "automatic denial reaches the post-tool model request");
                assert_successful_reply(&initial);
                fixture.close().await;
                return;
            }
            if requests.len() != 1 {
                let retained = retained_from_start.clone()
                    .unwrap_or_else(|| directory.take().unwrap().keep());
                let run = fixture.store.get_run(&session).await.unwrap();
                let error = |error: &adam_workflow::StructuredError| json!({
                    "code":error.code.as_ref().map(|s|s.chars().take(64).collect::<String>()),
                    "message":error.message.chars().take(512).collect::<String>(),
                });
                let steps = fixture.store.list_steps(&session).await.unwrap();
                let event_shapes: Vec<_> = initial.iter().take(32).map(|event| json!({
                    "type":event["type"],
                    "topLevelKeys":event.as_object().unwrap().keys().take(16).collect::<Vec<_>>(),
                    "runtimeAgentId":if event["type"] == "session.started" { json!(event["data"]["runtime"]["agentId"].as_str().map(|s|s.chars().take(256).collect::<String>())) } else { JsonValue::Null },
                    "runtimeAgentName":if event["type"] == "session.started" { json!(event["data"]["runtime"]["agentName"].as_str().map(|s|s.chars().take(256).collect::<String>())) } else { JsonValue::Null },
                    "failure":if matches!(event["type"].as_str(),Some("session.failed"|"turn.failed"|"step.failed")) {
                        json!({"code":event["data"]["code"].as_str().map(|s|s.chars().take(64).collect::<String>()),
                            "message":event["data"]["message"].as_str().map(|s|s.chars().take(512).collect::<String>())})
                    } else { JsonValue::Null },
                })).collect();
                let task_scope = adam_runtime::runtime_session::get_active_runtime_session().id.clone();
                let spawned_scope = tokio::spawn(async {
                    adam_runtime::runtime_session::get_active_runtime_session().id.clone()
                }).await.unwrap();
                eprintln!("native_initial_boundary_diagnostic={}", json!({
                    "cell":decision,"eventCount":initial.len(),"eventShapesFirst32":event_shapes,
                    "modelRequests":model.prompts.lock().unwrap().len(),
                    "nativeRunStatus":run.status,"nativeRunError":run.error.as_ref().map(error),
                    "nativeRunErrorCode":run.error_code.as_ref().map(|s|s.chars().take(64).collect::<String>()),
                    "stepsFirst16":steps.iter().take(16).map(|step|json!({
                        "name":step.step_name.chars().take(256).collect::<String>(),"status":step.status,"error":step.error.as_ref().map(error)
                    })).collect::<Vec<_>>(),
                    "testTaskRuntimeSession":task_scope.chars().take(256).collect::<String>(),"spawnedTaskRuntimeSession":spawned_scope.chars().take(256).collect::<String>(),
                    "retainedOwnedFixtureDirectory":retained.display().to_string(),
                }));
            }
            assert_eq!(requests.len(),1);
            let request = requests[0].1["data"]["requests"].as_array().unwrap();
            assert_eq!(request.len(),1);
            assert_eq!(request[0]["action"]["callId"],"call-deploy");
            assert_eq!(request[0]["action"]["input"],json!({"service":"deploy"}));
            let request_id = request[0]["requestId"].as_str().unwrap().to_owned();
            assert!(matching(&initial,"action.result").is_empty());
            fixture.close().await;

            let fixture = NativeFixture::open(&database).await;
            assert_eq!(fixture.events(&session).await,initial,"real pool reopen preserves native stream");
            let owner = fixture.engine.get_hook_by_token(&adam_protocol::inbox::session_inbox_hook_token(&token)).await.unwrap();
            assert_eq!(owner.run_id,session,"same native Run owns approval inbox after reload");
            let model_calls_before_response = model.prompts.lock().unwrap().len();
            let result = fixture.runtime.dispatch_session(&session,SessionCommand::Send(SendCommand {
                auth:Some(Some(actor())), payload:DeliverPayload {
                    input_responses:Some(vec![InputResponse {request_id:request_id.clone(),option_id:Some(decision.into()),text:None}]),
                    ..Default::default()
                },..Default::default()
            })).await.expect("same native inbox accepts approval decision");
            assert!(matches!(result,SessionCommandResult::Send(SessionSendCommandResult::Accepted {session_id: id,..}) if id==session));
            fixture.quiesce().await;
            let all = fixture.events(&session).await;
            assert_eq!(&all[..initial.len()],&initial);
            let resumed = &all[initial.len()..];
            assert_eq!(model.prompts.lock().unwrap().len(), model_calls_before_response + 1,
                "approval or cancellation reaches one new completion model request");
            assert_successful_reply(resumed);

            // An approval wait stays inside its owning turn: the answer resumes that turn.
            assert!(matching(resumed,"turn.started").is_empty(),"the approved call runs in the turn that held its approval");
            let resolutions = matching(resumed,"input.resolved");
            assert_eq!(resolutions.len(),1);
            let items = resolutions[0].1["data"]["resolutions"].as_array().unwrap();
            assert_eq!(items.len(),1); assert_eq!(items[0]["requestId"],request_id);
            assert_eq!(items[0]["outcome"], if decision == "approve" { "approved" } else { "denied" });
            assert_eq!(items[0]["response"]["optionId"], decision);

            let results = matching(resumed,"action.result");
            assert_eq!(results.len(),1);
            assert_eq!(results[0].1["data"]["result"]["callId"],"call-deploy");
            assert_eq!(results[0].1["data"]["result"]["toolName"],"deploy");
            let partials = matching(resumed,"action.partial");
            if decision == "approve" {
                assert_eq!(fixture.admissions().await,1);
                assert_eq!(results[0].1["data"]["status"], "completed");
                assert_eq!(*effects.lock().unwrap(),vec!["deploy"]);
                // Rust Stream reports each snapshot and returns its last item; the upstream
                // count:1 matcher filters the progress-marker payload, not all partial events.
                assert_eq!(partials.len(),2,"exactly the two authored native snapshots");
                assert_eq!(partials.iter().filter(|(_,event)| event["data"]["result"]["toolName"]=="deploy"
                    && event["data"]["result"]["output"]=="approved deployment started").count(),1,
                    "one upstream-matching progress marker");
                for ((_,partial), expected) in partials.iter().zip([json!("approved deployment started"),json!({"service":"deploy"})]) {
                    assert_eq!(partial["data"]["result"]["callId"],"call-deploy");
                    assert_eq!(partial["data"]["result"]["toolName"],"deploy");
                    assert_eq!(partial["data"]["result"]["output"],expected);
                    for key in ["turnId","sequence","stepIndex"] {
                        assert_eq!(partial["data"][key],requests[0].1["data"][key],"original approved-call frame");
                    }
                    assert!(!partial["meta"]["id"].as_str().expect("stamped native report").is_empty());
                }
                assert_ne!(partials[0].1["meta"]["id"],partials[1].1["meta"]["id"],"distinct durable reports");
                assert!(partials[0].0<partials[1].0 && partials[1].0<results[0].0,
                    "both authored snapshots arrive once in order before the sole final result");
                assert_eq!(results[0].1["data"]["result"]["output"],json!({"service":"deploy"}));
                let completed = matching(resumed,"turn.completed");
                assert_eq!(completed.len(),1);
                assert_eq!(completed[0].1["data"]["turnId"],requests[0].1["data"]["turnId"],"the owning turn completes");
                assert!(partials[0].0<results[0].0 && results[0].0<completed[0].0,
                    "actual SessionRuntime partial→result→completion order");
                let steps = matching(resumed,"step.started");
                assert_eq!(steps.len(),1,"accepted work drains without a provider step");
                // The owning turn keeps counting its steps after the approval step.
                assert!(steps.iter().all(|(_,event)|event["data"]["stepIndex"].as_u64().unwrap()
                    > requests[0].1["data"]["stepIndex"].as_u64().unwrap()));
                for (_,step) in steps { assert_eq!(step["data"]["turnId"],requests[0].1["data"]["turnId"]); }
            } else {
                assert_eq!(fixture.admissions().await,0);
                assert!(effects.lock().unwrap().is_empty());
                assert!(partials.is_empty());
                assert_eq!(results[0].1["data"]["status"],"rejected");
            }
            fixture.close().await;
            let fixture = NativeFixture::open(&database).await;
            assert_eq!(fixture.events(&session).await,all,"final native stream survives another real pool reopen");
            fixture.close().await;
        }).await;
    }
}

fn assert_successful_reply(events: &[JsonValue]) {
    assert!(
        events.iter().all(|event| !matches!(
            event["type"].as_str(),
            Some("session.failed" | "session.cancelled" | "turn.failed" | "turn.cancelled")
        )),
        "failed or cancelled runtime setup is not successful qualification"
    );
    let replies: Vec<_> = matching(events, "message.completed")
        .into_iter()
        .filter(|(_, event)| event["data"]["message"] == "Finished.")
        .collect();
    assert_eq!(
        replies.len(),
        1,
        "the actual model emits its source-bound completion reply"
    );
    let completed = matching(events, "turn.completed");
    assert_eq!(completed.len(), 1, "one successful owning turn completion");
    assert!(
        replies[0].0 < completed[0].0,
        "reply precedes successful turn completion"
    );
}
