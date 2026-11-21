//! Eve #3565: a background child's completion reaches authored parent hooks between turns.
use super::*;

use adam_protocol::{TaskAgentRequestDelivery, TaskMetadata, TaskView};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::record_terminal_task_view;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload, WorkflowToolRun,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, register_workflow_tool_run,
};
use adam_workflow::WorldStore;
use serde_json::json;

const SETTLE: &str = "workflow//tests//upstream3565BackgroundSettlement";
const TASK: &str = "background-task";

fn engine(store: Arc<dyn WorldStore>) -> Arc<Engine> {
    engine_with_legacy(store, false)
}

fn engine_with_legacy(store: Arc<dyn WorldStore>, legacy: bool) -> Arc<Engine> {
    install_default_model_resolver(Arc::new(MockResolver(MockModel::respond(|_| {
        MockModelResponse::from("the note is drafted")
    }))));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(RUN_REPLY_COLLECTOR_WORKFLOW, |ctx, input| {
        Box::pin(run_reply_collector(ctx, input))
    });
    registry.register_fn(SETTLE, move |ctx, input| {
        Box::pin(settle_background(ctx, input, legacy))
    });
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    install_subagent_runtime(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled())
            .with_callback_base_url("https://parent.example"),
    );
    engine
}

async fn settle_background(
    ctx: WorkflowCtx,
    input: JsonValue,
    legacy: bool,
) -> Result<JsonValue, WorkflowError> {
    let state: DurableSessionState = serde_json::from_value(input["state"].clone()).unwrap();
    let context = input["context"].as_object().unwrap().clone();
    let view: TaskView = serde_json::from_value(input["view"].clone()).unwrap();
    let inner: Arc<dyn ChildSessionRuntime> = if input["rootOnly"] == true {
        Arc::new(adam_session::child_session_runtime::RootOnlyChildSessionRuntime)
    } else {
        adam_session::child_session_runtime::default_child_session_runtime().unwrap()
    };
    let children: Arc<dyn ChildSessionRuntime> = if input["rawRuntime"] == true {
        inner
    } else {
        StepChildSessionRuntime::new(ctx.clone(), inner)
    };
    let inbox = SessionInbox::new(ctx.clone(), OWNER_SESSION_ID);
    let mut cursor = SessionStateCursor::new(
        inbox,
        ctx.writable_for(OWNER_SESSION_ID, None),
        context,
        state,
    );
    if legacy {
        // The exact pre-3565 step sequence and raw null result, generated through the owning
        // cursor/store API rather than editing a journal or constructing synthetic SQL rows.
        children
            .cancel_workflow_agent_owner(cursor.serialized_context(), cursor.session_state(), TASK)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let released = children
            .release_workflow_agent_owner(
                cursor.serialized_context(),
                cursor.session_state(),
                TASK,
                false,
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        cursor
            .apply(&released)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        adam_session::session_workflow_tool_run::record_task_view_on_cursor(&mut cursor, &view)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        cursor
            .emit_session_event_step("emitSubagentCompleted", completed_event())
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
    } else {
        let accepted = record_terminal_task_view(&mut cursor, children.as_ref(), view.clone())
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        assert_eq!(
            accepted,
            if input["duplicateOnly"] == true {
                None
            } else {
                Some(view.clone())
            }
        );
    }
    assert!(
        record_terminal_task_view(&mut cursor, children.as_ref(), view)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?
            .is_none()
    );
    let snapshot = json!({"context":cursor.serialized_context(),"state":cursor.session_state()});
    let snapshot = ctx
        .step("retainHookContext", snapshot, |_step, input| async move {
            Ok(input)
        })
        .await?;
    if input["park"] == true {
        let hook = ctx.create_hook(HookOptions {
            token: Some("upstream3565:continue".into()),
            ..Default::default()
        });
        hook.next().await?;
    }
    Ok(snapshot)
}

fn completed_event() -> adam_protocol::StreamEventBody {
    adam_protocol::StreamEventBody::SubagentCompleted(adam_protocol::SubagentCompletedData {
        background_task: None,
        call_id: "background-call".into(),
        output: "the note is drafted".into(),
        subagent_name: "agent".into(),
    })
}

fn registered_state() -> DurableSessionState {
    let task = WorkflowTaskPayload::new(
        TASK,
        TaskMetadata {
            kind: "subagent".into(),
            name: "agent".into(),
            extra: JsonObject::new(),
        },
        TaskAgentDispatchContext::anonymous(),
    );
    let state = owner_session_state();
    let durable = adam_session::durable_session_store::read_durable_session(&state).unwrap();
    let registered = register_workflow_tool_run(
        durable.state.as_ref(),
        WorkflowToolRun::Background(BackgroundWorkflowToolRun {
            call_id: "background-call".into(),
            tool_name: "agent".into(),
            origin: WorkflowToolRunOrigin {
                turn_id: "creating-turn".into(),
                step_index: 0,
                extra: JsonObject::new(),
            },
            address: WorkflowToolRunAddress {
                run_id: "background-run".into(),
                hook_token: "background-inbox".into(),
                extra: JsonObject::new(),
            },
            task,
            extra: JsonObject::new(),
        }),
    )
    .unwrap();
    adam_session::durable_session_store::replace_durable_session_snapshot(
        &state,
        &adam_session::durable_session_store::DurableSession {
            state: registered,
            ..durable
        },
    )
}

async fn dispatch_and_complete(engine: &Arc<Engine>) -> (DurableSessionState, TaskView) {
    let reply = engine
        .start(
            RUN_REPLY_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(reply.run_id()).await.unwrap();
    let children = adam_session::child_session_runtime::default_child_session_runtime().unwrap();
    let transition = children
        .apply_task_agent_request(
            &owner_context(),
            &registered_state(),
            &engine.writable(OWNER_SESSION_ID, None),
            &TaskAgentRequestDelivery {
                reply_to: REPLY_HOOK_TOKEN.into(),
                request: WorkflowToolAgentRequest::AgentInvoke {
                    input: InternalAgentInput {
                        model: None,
                        agent_id: None,
                        message: UserContent::Text("draft the note".into()),
                        output_schema: None,
                        target: AGENT_TOOL_NAME.into(),
                    },
                    invocation_id: "background-call".into(),
                },
                task_id: TASK.into(),
            },
            "creating-turn",
            0,
        )
        .await
        .unwrap();
    let called = events(engine, OWNER_SESSION_ID)
        .await
        .into_iter()
        .find(|event| event.event_type() == "subagent.called")
        .unwrap();
    let called = serde_json::to_value(called).unwrap();
    let child = called["data"]["childSessionId"].as_str().unwrap();
    assert_eq!(
        engine.store().get_run(child).await.unwrap().input["taskId"],
        TASK
    );
    engine.drive(child).await.unwrap();
    engine.drive(reply.run_id()).await.unwrap();
    let replies = reply_payloads();
    let result = replies
        .iter()
        .rev()
        .find(|payload| payload["kind"] == "runtime-action-result")
        .unwrap();
    let output = result["results"][0]["output"].clone();
    assert_eq!(output, "the note is drafted");
    let view = serde_json::from_value(json!({
        "taskId":TASK,"metadata":{"kind":"subagent","name":"agent"},
        "status":"completed","lastOutput":{"type":"result","data":output}
    }))
    .unwrap();
    (transition.session_state.unwrap(), view)
}

#[tokio::test]
async fn background_completion_dispatches_typed_and_wildcard_parent_hooks() {
    let _test_order = TEST_ORDER.lock().await;
    install_bundle();
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    REPLY_PAYLOADS.lock().unwrap().clear();
    let engine = engine(Arc::new(MemoryStore::new()));
    let (state, view) = dispatch_and_complete(&engine).await;
    let run = engine
        .start(
            SETTLE,
            json!({"state":state,"context":owner_context(),"view":view}),
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let output = run.return_value().await.unwrap();
    assert!(
        !output["context"]
            .as_object()
            .unwrap()
            .contains_key("eve.session")
    );
    assert_eq!(
        output["context"][adam_context::keys::SESSION_TITLE_KEY.name()],
        "wildcard:subagent.completed"
    );
    let completed: Vec<_> = events(&engine, OWNER_SESSION_ID)
        .await
        .into_iter()
        .filter(|event| event.event_type() == "subagent.completed")
        .collect();
    assert_eq!(completed.len(), 1, "wire completion remains exactly once");
    assert_eq!(
        serde_json::to_value(&completed[0]).unwrap()["data"]["output"],
        "the note is drafted"
    );
    assert_eq!(
        *LIFECYCLE_HOOK_CALLS.lock().unwrap(),
        vec![
            ("typed".into(), "subagent.called".into()),
            ("wildcard".into(), "subagent.called".into()),
            ("typed".into(), "subagent.completed".into()),
            ("wildcard".into(), "subagent.completed".into()),
        ]
    );
}

#[tokio::test]
async fn sqlite_reopen_replays_new_hooks_and_legacy_null_without_duplicates() {
    let _test_order = TEST_ORDER.lock().await;
    install_bundle();
    for legacy in [false, true] {
        LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
        REPLY_PAYLOADS.lock().unwrap().clear();
        let directory = std::env::temp_dir().join(format!(
            "adam-upstream3565-{}-{}-{legacy}",
            std::process::id(),
            adam_workflow::create_run_id(),
        ));
        std::fs::create_dir(&directory).unwrap();
        let database = directory.join("workflow.sqlite");
        let store = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
        let first = engine_with_legacy(store.clone(), legacy);
        let (state, view) = dispatch_and_complete(&first).await;
        let run = first
            .start(
                SETTLE,
                json!({"state":state,"context":owner_context(),"view":view,"park":true}),
                adam_workflow::StartOptions {
                    run_id: Some(OWNER_SESSION_ID.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let run_id = run.run_id().to_owned();
        assert!(matches!(
            first.drive(&run_id).await.unwrap(),
            adam_workflow::ExecutionOutcome::Parked { .. }
        ));
        let steps = store.list_steps(&run_id).await.unwrap();
        let emitted = steps
            .iter()
            .find(|step| step.step_name == "emitSubagentCompleted")
            .unwrap();
        assert_eq!(emitted.status, adam_workflow::StepStatus::Completed);
        assert_eq!(
            emitted.input,
            serde_json::to_value(completed_event()).unwrap()
        );
        let journal = store.list_events(&run_id, 0, 1000).await.unwrap();
        let event = journal
            .iter()
            .map(|event| serde_json::to_value(&event.data).unwrap())
            .find(|event| {
                event["eventType"] == "step_completed"
                    && event["stepName"] == "emitSubagentCompleted"
            })
            .unwrap();
        assert_eq!(
            event["result"].is_null(),
            legacy,
            "actual completed journal result"
        );
        let snapshot = steps
            .iter()
            .find(|step| step.step_name == "retainHookContext")
            .unwrap()
            .output
            .clone()
            .unwrap();
        assert!(
            !snapshot["context"]
                .as_object()
                .unwrap()
                .contains_key("eve.session")
        );
        if !legacy {
            assert_eq!(
                snapshot["context"][adam_context::keys::SESSION_TITLE_KEY.name()],
                "wildcard:subagent.completed"
            );
        }
        let calls = LIFECYCLE_HOOK_CALLS.lock().unwrap().clone();
        assert_eq!(calls.len(), if legacy { 2 } else { 4 });
        let original_events = events(&first, OWNER_SESSION_ID).await;
        assert_eq!(
            original_events
                .iter()
                .filter(|event| event.event_type() == "subagent.completed")
                .count(),
            1
        );
        drop(run);
        drop(first);
        store.pool().close().await;
        drop(store);

        let reopened = Arc::new(adam_workflow::SqliteStore::open(&database).await.unwrap());
        let recovered = engine(reopened.clone());
        recovered.drive(&run_id).await.unwrap();
        assert_eq!(
            *LIFECYCLE_HOOK_CALLS.lock().unwrap(),
            calls,
            "completed durable effects must not replay"
        );
        recovered
            .resume_hook("upstream3565:continue", JsonValue::Null)
            .await
            .unwrap();
        recovered.drive(&run_id).await.unwrap();
        let output = recovered.get_run(&run_id).return_value().await.unwrap();
        assert_eq!(
            output, snapshot,
            "serialized authored state survives actual SQLite close/reopen"
        );
        let duplicate = recovered.start(SETTLE, json!({"state":output["state"],"context":output["context"],"view":view,"duplicateOnly":true}), Default::default()).await.unwrap();
        recovered.drive(duplicate.run_id()).await.unwrap();
        duplicate.return_value().await.unwrap();
        assert_eq!(events(&recovered, OWNER_SESSION_ID).await, original_events);
        assert_eq!(*LIFECYCLE_HOOK_CALLS.lock().unwrap(), calls);
        drop(duplicate);
        drop(recovered);
        reopened.pool().close().await;
        drop(reopened);
        std::fs::remove_dir_all(&directory).unwrap();
    }
}

#[tokio::test]
async fn background_hook_hydration_fails_before_publication_and_subscriber_errors_do_not_republish()
{
    let _test_order = TEST_ORDER.lock().await;
    install_bundle();
    for failure in ["missing-auth", "corrupt-checkpoint", "typed", "wildcard"] {
        LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
        REPLY_PAYLOADS.lock().unwrap().clear();
        let engine = engine(Arc::new(MemoryStore::new()));
        let (state, view) = dispatch_and_complete(&engine).await;
        let context = match failure {
            "missing-auth" => owner_context()
                .into_iter()
                .filter(|(key, _)| key != "eve.auth")
                .collect(),
            "typed" | "wildcard" => {
                let mut context = owner_context();
                context.insert(
                    adam_context::keys::SESSION_TITLE_KEY.name().into(),
                    json!(format!("fail-{failure}-subagent.completed")),
                );
                context
            }
            _ => owner_context(),
        };
        let state = if failure == "corrupt-checkpoint" {
            DurableSessionState {
                version: 999,
                ..state
            }
        } else {
            state
        };
        let run = engine
            .start(
                SETTLE,
                json!({"state":state,"context":context,"view":view}),
                Default::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        let error = run.return_value().await.unwrap_err().to_string();
        if matches!(failure, "typed" | "wildcard") {
            assert!(error.contains("authored subagent audit failed"), "{error}");
        }
        let before = events(&engine, OWNER_SESSION_ID).await;
        assert_eq!(
            before
                .iter()
                .filter(|event| event.event_type() == "subagent.completed")
                .count(),
            usize::from(matches!(failure, "typed" | "wildcard")),
            "{failure}"
        );
        let calls = LIFECYCLE_HOOK_CALLS.lock().unwrap().clone();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(events(&engine, OWNER_SESSION_ID).await, before);
        assert_eq!(*LIFECYCLE_HOOK_CALLS.lock().unwrap(), calls);
    }
}

#[tokio::test]
async fn root_only_background_completion_keeps_raw_delivery_without_authored_context() {
    root_only_background_completion(false).await;
}

#[tokio::test]
async fn raw_default_runtime_background_completion_keeps_the_durable_cursor_boundary() {
    root_only_background_completion(true).await;
}

async fn root_only_background_completion(raw_runtime: bool) {
    let _test_order = TEST_ORDER.lock().await;
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    let engine = engine(Arc::new(MemoryStore::new()));
    let view: TaskView = serde_json::from_value(json!({
        "taskId":TASK,"metadata":{"kind":"subagent","name":"agent"},
        "status":"completed","lastOutput":{"type":"result","data":"the note is drafted"}
    }))
    .unwrap();
    let run = engine
        .start(
            SETTLE,
            json!({
                "state":registered_state(),"context":{},"view":view,"rootOnly":true,"park":true,
                "rawRuntime":raw_runtime
            }),
            Default::default(),
        )
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let before = events(&engine, OWNER_SESSION_ID).await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].body, completed_event());
    assert!(LIFECYCLE_HOOK_CALLS.lock().unwrap().is_empty());
    let steps = engine.store().list_steps(run.run_id()).await.unwrap();
    let emitted: Vec<_> = steps
        .iter()
        .filter(|step| step.step_name == "emitSubagentCompleted")
        .collect();
    assert_eq!(emitted.len(), 1, "one owning durable completion boundary");
    assert_eq!(emitted[0].status, adam_workflow::StepStatus::Completed);
    assert_eq!(
        emitted[0].input,
        serde_json::to_value(completed_event()).unwrap(),
        "retain the historical raw event input"
    );
    engine.drive(run.run_id()).await.unwrap();
    engine
        .resume_hook("upstream3565:continue", JsonValue::Null)
        .await
        .unwrap();
    engine.drive(run.run_id()).await.unwrap();
    let result = run.return_value().await.unwrap();
    assert_eq!(
        result["context"],
        json!({}),
        "a host without the subagent tier keeps raw publication"
    );
    let state: DurableSessionState = serde_json::from_value(result["state"].clone()).unwrap();
    let entry = adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
        state.session_state(),
        TASK,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        adam_tasks::workflow_tool_runs::read_workflow_task_view(&entry.task).unwrap(),
        Some(view)
    );
    assert_eq!(events(&engine, OWNER_SESSION_ID).await, before);
    assert!(LIFECYCLE_HOOK_CALLS.lock().unwrap().is_empty());
}
