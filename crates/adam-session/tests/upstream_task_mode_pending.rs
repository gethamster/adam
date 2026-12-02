//! Eve #3478, merge 3be0b749e2ce276bda3eca0940819b5c01468e37:
//! an individual report must not finish a scheduled task-mode owner while siblings run.
//!
//! Restore an existing task registry through a journaled workflow step, then use the actual
//! session loop, turn step, background execution provider, and tool-loop harness. Only the model
//! is scripted. B/C are real gated workflow runs, so premature session finalization exercises
//! the normal indexed-task cancellation path rather than a substituted registry executor.

mod support;

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SCHEDULE_ID_KEY, SESSION_ID_KEY,
    TASK_DELIVERY_POLICY_KEY,
};
use adam_context::{ContextContainer, share};
use adam_definitions::agent::ModelInstance;
use adam_definitions::context::CancelToken;
use adam_harness::HarnessSession;
use adam_harness::background_tools::{
    BackgroundExecutableTool, BackgroundToolExecutor, create_background_tool_call_batch,
};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_model::mock::MockModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{DeliverHookPayload, JsonObject, JsonValue, RunMode, TaskDeliveryPolicy};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session::program::{SessionBoot, run_prepared_session};
use adam_session::session::turn_step::{TurnStepDependencies, run_session_step};
use adam_session::session::turn_step_types::{TurnStepInput, TurnStepPayload};
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::tool_execution::BackgroundToolExecutionScope;
use adam_workflow::{RunStatus, WorkflowError};
use serde_json::json;

const OWNER: &str = "scheduled-report-owner";
const TOKEN: &str = "upstream-task-mode-pending";
const ADAPTER: &str = "upstream-task-mode-pending";

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }

    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

/// No subagent adapter is required: the real indexed workflow tasks are cancelled by the
/// owning session's finalization path, independently of descendant-session cancellation.
struct Children;
impl ChildSessionRuntime for Children {}

fn task_run(task_id: &str) -> adam_tasks::workflow_tool_runs::WorkflowToolRun {
    serde_json::from_value(json!({
        "callId": format!("call-{task_id}"),
        "toolName": "worker",
        "lifetime": "session",
        "origin": { "turnId": "launch-turn", "stepIndex": 0 },
        "address": { "runId": task_id, "hookToken": task_id },
        "task": {
            "taskId": task_id,
            "metadata": { "kind": "upstream-pending-probe", "name": task_id },
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
        },
    }))
    .expect("valid registered task")
}

fn completed_view(task_id: &str) -> JsonValue {
    json!({
        "taskId": task_id,
        "metadata": { "kind": "upstream-pending-probe", "name": task_id },
        "status": "completed",
        "lastOutput": { "type": "result", "data": format!("Result {task_id}") },
    })
}

fn notification(task_id: &str) -> DeliverHookPayload {
    serde_json::from_value(json!({
        "kind": "deliver",
        "taskDeliveryId": format!("{task_id}:ready:completed"),
        "payloads": [{
            "message": format!("Task {task_id} completed."),
            "task": { "views": [completed_view(task_id)] },
        }],
    }))
    .expect("task outcome delivery")
}

fn restored_session() -> HarnessSession {
    let mut state = None;
    for task_id in ["A", "B", "C"] {
        state = adam_tasks::workflow_tool_runs::register_workflow_tool_run(
            state.as_ref(),
            task_run(task_id),
        )
        .expect("registers one cohort");
    }
    state = adam_tasks::record_workflow_task_view(
        state.as_ref(),
        &serde_json::from_value(completed_view("A")).expect("terminal task view"),
    )
    .expect("A settled before this owner activation");
    HarnessSession {
        continuation_token: TOKEN.into(),
        session_id: OWNER.into(),
        state,
        ..Default::default()
    }
}

async fn serialized_context() -> JsonObject {
    adam_runtime::compiled_agent_cache::register_framework_adapter(ChannelAdapter::bare(ADAPTER));
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("compiled fixture agent");
    let mut context = ContextContainer::new();
    context.set(&AUTH_KEY, None);
    context.set(&BUNDLE_KEY, bundle);
    context.set(&CHANNEL_KEY, ChannelAdapter::bare(ADAPTER));
    context.set(&CONTINUATION_TOKEN_KEY, TOKEN.into());
    context.set(&SESSION_ID_KEY, OWNER.into());
    context.set(&MODE_KEY, RunMode::Task);
    context.set(&SCHEDULE_ID_KEY, "nightly-report".into());
    context.set(&TASK_DELIVERY_POLICY_KEY, TaskDeliveryPolicy::Auto);
    adam_context::serialize_context(&context).expect("durable owner context")
}

async fn events(world: &support::World) -> Vec<JsonValue> {
    let mut events = Vec::new();
    for stream in world
        .engine
        .store()
        .list_streams(OWNER)
        .await
        .expect("streams")
    {
        let chunks = world
            .engine
            .store()
            .stream_chunks(OWNER, &stream, 0, 10_000)
            .await
            .expect("stream chunks");
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                events.push(serde_json::from_str(line).expect("session stream event"));
            }
        }
    }
    events
}

async fn assert_owner_waits_for(world: &support::World, task_ids: &[&str]) {
    let owner = world
        .engine
        .store()
        .get_run(OWNER)
        .await
        .expect("owner run");
    assert!(
        !owner.status.is_terminal(),
        "an individual report must not finish the scheduled owner: {:?}",
        owner.status,
    );
    for task_id in task_ids {
        let task = world
            .engine
            .store()
            .get_run(task_id)
            .await
            .expect("task run");
        assert!(
            !task.status.is_terminal(),
            "pending sibling {task_id} must not be cancelled by owner finalization: {:?}",
            task.status,
        );
    }
    assert!(
        events(world)
            .await
            .iter()
            .all(|event| event["type"] != "session.completed"),
        "the scheduled owner has not emitted terminal completion",
    );
}

async fn complete_task(world: &support::World, task_id: &str) {
    world
        .engine
        .resume_hook(task_id, JsonValue::Null)
        .await
        .expect("task's own completion gate");
    world.drive_frozen(task_id, 50).await;
    assert_eq!(
        world.engine.store().get_run(task_id).await.unwrap().status,
        RunStatus::Completed,
    );
    world
        .engine
        .resume_hook(
            &session_inbox_hook_token(&session_command_hook_token(OWNER)),
            serde_json::to_value(notification(task_id)).unwrap(),
        )
        .await
        .expect("outcome reaches the same durable owner");
}

#[tokio::test]
async fn upstream_task_mode_pending_reports_without_finishing_or_cancelling_siblings() {
    let context = serialized_context().await;
    let model = MockModel::respond(|request| {
        let last = request.last_user_message.unwrap_or_default();
        if last.starts_with("Background task C (C) is completed.") {
            "Report C"
        } else if last.starts_with("Background task B (B) is completed.") {
            "Report B"
        } else {
            "Report A"
        }
    });
    adam_session::node_step::install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let world = support::World::new();
    adam_session::workflow_registry::register_session_workflows(world.engine.registry());
    support::seed_completed_run(&world.engine, "A", json!("Result A")).await;
    support::seed_hook_gated_run(&world.engine, "B", "B").await;
    support::seed_hook_gated_run(&world.engine, "C", "C").await;
    let snapshot = serde_json::to_value(create_durable_session_state(&restored_session())).unwrap();
    let handle = support::start_ctx(&world.engine, OWNER, move |ctx| {
        let context = context.clone();
        let snapshot = snapshot.clone();
        async move {
            let snapshot = ctx
                .step(
                    "restoreScheduledTaskOwner",
                    snapshot,
                    |_step, input| async move { Ok(input) },
                )
                .await?;
            let state: DurableSessionState = serde_json::from_value(snapshot)
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let inbox = SessionInbox::new(ctx.clone(), OWNER);
            inbox
                .claim_session_hooks(&[session_command_hook_token(OWNER), TOKEN.into()])
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let writable = ctx.writable(None);
            let boot = SessionBoot {
                caller: None,
                capabilities: None,
                initial_input: Some(notification("A")),
                await_first_message: false,
                mode: RunMode::Task,
                serialized_context: context,
                session_id: OWNER.into(),
                session_state: state,
                session_timeout_deadline: None,
                session_writable: writable.clone(),
                children: StepChildSessionRuntime::new(ctx.clone(), Arc::new(Children)),
                deps: TurnStepDependencies::new(writable),
            };
            let result = run_prepared_session(&ctx, boot, inbox)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            serde_json::to_value(result).map_err(|error| WorkflowError::failed(error.to_string()))
        }
    })
    .await;

    world.drive_frozen(OWNER, 200).await;
    assert_eq!(model.calls().len(), 1, "the actual harness reported A");
    assert_owner_waits_for(&world, &["B", "C"]).await;

    complete_task(&world, "B").await;
    world.drive_frozen(OWNER, 200).await;
    assert_eq!(model.calls().len(), 2, "B's outcome starts the next report");
    assert_owner_waits_for(&world, &["C"]).await;

    complete_task(&world, "C").await;
    world.drive_frozen(OWNER, 200).await;
    let result = handle.return_value().await.expect("owner finishes after C");
    assert_eq!(
        result["output"],
        json!("Report C"),
        "model calls: {:?}",
        model.calls()
    );
    assert_eq!(model.calls().len(), 3);
    let events = events(&world).await;
    let reports: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "message.completed")
        .filter_map(|event| event["data"]["message"].as_str())
        .collect();
    assert_eq!(reports, vec!["Report A", "Report B", "Report C"]);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "session.completed")
            .count(),
        1,
    );
}

#[tokio::test]
async fn upstream_task_mode_pending_new_dispatch_keeps_legacy_empty_owner_pending() {
    let world = support::World::new();
    support::register_workflow_tool_run_stub(&world.engine);
    let handle = support::start_ctx(&world.engine, "fresh-pending-owner", |ctx| async move {
        let session = HarnessSession {
            session_id: "fresh-pending-owner".into(),
            ..Default::default()
        };
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, None);
        let scope =
            BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(share(context));
        assert!(
            !scope.has_pending_tasks(),
            "an absent legacy registry is empty"
        );
        let definition = BackgroundExecutableTool {
            label: None,
            execute_input: None,
            name: "worker".into(),
            node_id: None,
            workflow_id: "workflow//upstream-pending-body".into(),
        };
        let input = json!({});
        let batch = create_background_tool_call_batch();
        batch.set_tool(&definition.name, Some(definition.clone()));
        batch
            .register("new-call", &input, &definition.name)
            .expect("admitted call");
        let receipt = scope
            .execute(
                batch,
                definition,
                ToolExecuteOptions {
                    completion_lease: None,
                    tool_call_id: "new-call".into(),
                    abort: CancelToken::new(),
                    messages: Vec::new(),
                },
                input,
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        assert!(
            scope.has_pending_tasks(),
            "the newly settled dispatch record keeps the owner alive before commit"
        );
        let committed = scope
            .commit(session)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let tasks = adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(
            committed.state.as_ref(),
        )
        .expect("committed registry");
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].task.outcome.is_none());
        Ok(json!({ "receipt": receipt, "runId": tasks[0].address.run_id }))
    })
    .await;
    world.drive(handle.run_id(), 64).await;
    let value = handle
        .return_value()
        .await
        .expect("fresh dispatch finishes its step");
    assert_eq!(value["receipt"]["status"], "working");
    let run = world
        .engine
        .store()
        .get_run(value["runId"].as_str().expect("run id"))
        .await
        .expect("real dispatched run");
    assert!(
        !run.status.is_terminal(),
        "the dispatched task is still live"
    );
}

#[tokio::test]
async fn upstream_task_mode_pending_corrupt_restore_surfaces_the_registry_error() {
    let context = serialized_context().await;
    let world = support::World::new();
    let session = HarnessSession {
        session_id: OWNER.into(),
        continuation_token: TOKEN.into(),
        state: Some(
            json!({ "eve.workflowTool": { "version": 999, "runs": [] } })
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    let snapshot = serde_json::to_value(create_durable_session_state(&session)).unwrap();
    // A native session's id is its run id; otherwise its turn refuses to start before it reads
    // the registry this case corrupts.
    let handle = support::start_ctx(&world.engine, OWNER, move |ctx| {
        let context = context.clone();
        let snapshot = snapshot.clone();
        async move {
            let turn_ctx = ctx.clone();
            ctx.step(
                "restoreAndValidateScheduledOwner",
                snapshot,
                move |_step, input| {
                    let ctx = turn_ctx.clone();
                    let context = context.clone();
                    async move {
                        let session_state: DurableSessionState = serde_json::from_value(input)
                            .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                        let input = TurnStepInput {
                            abort: None,
                            steering: None,
                            input: Some(TurnStepPayload::delivery(notification("A"))),
                            serialized_context: context,
                            session_state,
                        };
                        let result = run_session_step(
                            &input,
                            &TurnStepDependencies::new(ctx.writable(None)),
                            &ctx,
                        )
                        .await;
                        Ok(json!({ "error": result.err().map(|error| error.to_string()) }))
                    }
                },
            )
            .await
        }
    })
    .await;
    world.drive(handle.run_id(), 64).await;
    let value = handle
        .return_value()
        .await
        .expect("journaled validation completes");
    assert_eq!(
        value["error"],
        "Corrupt workflow tool run registry: invalid version or run."
    );
}
