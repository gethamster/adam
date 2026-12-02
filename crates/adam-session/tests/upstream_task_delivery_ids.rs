//! Eve #3478 merge 3be0b749e2ce276bda3eca0940819b5c01468e37:

mod support;

use adam_channel::adapter::ChannelAdapter;
use adam_context::ContextContainer;
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_TOKEN_KEY, MODE_KEY, SCHEDULE_ID_KEY, SESSION_ID_KEY,
    TASK_DELIVERY_POLICY_KEY,
};
use adam_definitions::agent::ModelInstance;
use adam_harness::HarnessSession;
use adam_model::mock::MockModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{DeliverHookPayload, JsonObject, RunMode, TaskDeliveryPolicy};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::input_queue::{
    SessionInputQueue, SessionInputSelection, TakeNextOptions, TaskCohorts, TurnSelection,
};
use adam_session::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use adam_session::session::program::{SessionBoot, run_prepared_session};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step::{TurnStepDependencies, run_session_step};
use adam_session::session::turn_step_types::{TurnStepInput, TurnStepPayload};
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::route_task_envelope;
use adam_workflow::WorkflowError;
use adam_workflow::{Engine, EngineConfig, RunStatus, SqliteStore, StartOptions, WorkflowRegistry};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Children;
impl ChildSessionRuntime for Children {}

fn take_auto_turn(queue: &mut SessionInputQueue, cohorts: &TaskCohorts) -> TurnSelection {
    let options = TakeNextOptions {
        task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
        ..Default::default()
    };
    let selected = queue
        .take_next(cohorts, &options)
        .unwrap()
        .expect("ready entries wake while siblings remain pending");
    match selected {
        SessionInputSelection::Turn(turn) => turn,
        other => panic!("expected turn, got {other:?}"),
    }
}

fn delivery(ids: Option<&[&str]>) -> Value {
    let mut value = json!({
        "kind": "deliver",
        "taskDeliveryId": "A:ready:completed",
        "payloads": [{ "message": "A completed" }],
    });
    if let Some(ids) = ids {
        value["taskDeliveryIds"] = json!(ids);
    }
    value
}

#[test]
fn upstream_task_delivery_ids_roundtrip_retains_list_and_legacy_singular_records() {
    for ids in [
        None,
        Some(&[][..]),
        Some(&["A:ready:completed", "B:ready:completed"][..]),
    ] {
        let original = delivery(ids);
        let decoded: DeliverHookPayload = serde_json::from_value(original.clone()).unwrap();
        let saved = serde_json::to_value(decoded).unwrap();
        assert_eq!(saved["taskDeliveryId"], original["taskDeliveryId"]);
        assert_eq!(
            saved.get("taskDeliveryIds"),
            original.get("taskDeliveryIds")
        );
    }
}

#[test]
fn upstream_task_delivery_ids_queue_preserves_all_sources_and_ignores_repeat_admissions() {
    let mut queue = SessionInputQueue::new();
    let cohorts: TaskCohorts = ["A", "B", "C"]
        .map(|id| (id.into(), "cohort".into()))
        .into();
    let first: DeliverHookPayload = serde_json::from_value(delivery(None)).unwrap();
    let second: DeliverHookPayload = serde_json::from_value(json!({
        "kind": "deliver", "taskDeliveryId": "B:ready:completed",
        "payloads": [{ "message": "B completed" }],
    }))
    .unwrap();
    assert!(queue.enqueue_delivery(first.clone()).is_some());
    assert!(queue.enqueue_delivery(first.clone()).is_none());
    assert!(queue.enqueue_delivery(second.clone()).is_some());
    let turn = take_auto_turn(&mut queue, &cohorts);
    assert_eq!(turn.sequences, vec![0, 1]);
    let saved = serde_json::to_value(&turn.delivery).unwrap();
    assert_eq!(saved["taskDeliveryId"], "A:ready:completed");
    assert_eq!(
        saved["taskDeliveryIds"],
        json!(["A:ready:completed", "B:ready:completed"])
    );
    assert_eq!(queue.pending_count(), 0);
    assert!(queue.enqueue_delivery(first).is_none());
    assert!(queue.enqueue_delivery(second).is_none());
}

#[tokio::test]
async fn upstream_task_delivery_ids_survive_real_terminal_view_consumption() {
    let session = HarnessSession {
        session_id: "coalesced-owner".into(),
        ..indexed_session(true, &[])
    };
    let snapshot = create_durable_session_state(&session);
    let input = json!({
        "kind": "deliver", "taskDeliveryId": "A:ready:completed",
        "taskDeliveryIds": ["A:ready:completed", "B:ready:completed"],
        "payloads": (["A", "B"].map(|id| json!({ "message": id, "task": { "views": [{
            "taskId": id, "status": "completed", "metadata": { "kind": "tool", "name": id },
            "lastOutput": { "type": "result", "data": id },
        }] } }))),
    });
    let (_engine, outcome) = support::run_ctx("coalesced-owner", move |ctx| {
        let snapshot = snapshot.clone();
        let input = input.clone();
        async move {
            let mut cursor = SessionStateCursor::new(
                SessionInbox::new(ctx.clone(), "coalesced-owner"),
                ctx.writable(None),
                JsonObject::new(),
                snapshot,
            );
            let delivery = serde_json::from_value(input).unwrap();
            let routed = route_task_envelope(&mut cursor, &Children, delivery)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            Ok(json!({ "delivery": routed, "state": cursor.session_state() }))
        }
    })
    .await;
    let result = outcome.expect("real routing finishes");
    assert_eq!(result["delivery"]["taskDeliveryId"], "A:ready:completed");
    assert_eq!(
        result["delivery"]["taskDeliveryIds"],
        json!(["A:ready:completed", "B:ready:completed"])
    );
    let payloads = result["delivery"]["payloads"].as_array().unwrap();
    assert_eq!(payloads.len(), 2);
    for (payload, id) in payloads.iter().zip(["A", "B"]) {
        assert!(payload.get("task").is_none(), "terminal view was consumed");
        assert_eq!(
            payload["message"],
            format!("Background task {id} ({id}) is completed.\n\nResult:\n{id}")
        );
    }
}

#[test]
fn upstream_task_delivery_ids_queue_flattens_an_existing_source_list_before_legacy_id() {
    let mut queue = SessionInputQueue::new();
    let cohorts: TaskCohorts = ["A", "B", "C", "D"]
        .map(|id| (id.to_owned(), "cohort".to_owned()))
        .into();
    let mut first = delivery(Some(&["A:ready:completed", "B:ready:completed"]));
    first["payloads"] = json!([{ "message": "A completed" }, { "message": "B completed" }]);
    let second = json!({ "kind": "deliver", "taskDeliveryId": "C:ready:completed", "payloads": [{ "message": "C completed" }] });
    queue.enqueue_delivery(serde_json::from_value(first).unwrap());
    queue.enqueue_delivery(serde_json::from_value(second).unwrap());
    let turn = take_auto_turn(&mut queue, &cohorts);
    let saved = serde_json::to_value(turn.delivery).unwrap();
    assert_eq!(saved["taskDeliveryId"], "A:ready:completed");
    assert_eq!(
        saved["taskDeliveryIds"],
        json!([
            "A:ready:completed",
            "B:ready:completed",
            "C:ready:completed"
        ])
    );
}
static MODEL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const OWNER: &str = "coalesced-durable-owner";
const TOKEN: &str = "coalesced-durable-token";
const ADAPTER: &str = "upstream-task-delivery-ids";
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

async fn context(mode: RunMode) -> JsonObject {
    adam_runtime::compiled_agent_cache::register_framework_adapter(ChannelAdapter::bare(ADAPTER));
    support::bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let mut context = ContextContainer::new();
    context.set(&AUTH_KEY, None);
    context.set(&BUNDLE_KEY, bundle);
    context.set(&CHANNEL_KEY, ChannelAdapter::bare(ADAPTER));
    context.set(&CONTINUATION_TOKEN_KEY, TOKEN.into());
    context.set(&SESSION_ID_KEY, OWNER.into());
    context.set(&MODE_KEY, mode);
    context.set(&TASK_DELIVERY_POLICY_KEY, TaskDeliveryPolicy::Auto);
    if mode == RunMode::Task {
        context.set(&SCHEDULE_ID_KEY, "coalesced-nightly".into());
    }
    adam_context::serialize_context(&context).unwrap()
}

fn indexed_session(one_cohort: bool, completed: &[&str]) -> HarnessSession {
    let mut state: Option<JsonObject> = None;
    for id in ["A", "B", "C"] {
        let run = serde_json::from_value(json!({
            "callId": format!("call-{id}"), "toolName": "worker", "lifetime": "session",
            "origin": { "turnId": format!("launch-{id}"), "stepIndex": 0 },
            "address": { "runId": id, "hookToken": id },
            "task": { "taskId": id, "cohortId": if one_cohort || id == "A" { "A" } else { "B" },
                "metadata": { "kind": "tool", "name": id },
                "dispatchContext": { "auth": { "current": null, "initiator": null } } },
        }))
        .unwrap();
        state = adam_tasks::workflow_tool_runs::register_workflow_tool_run(state.as_ref(), run)
            .unwrap();
        if !one_cohort && id == "A" {
            let view = serde_json::from_value(completed_view(id)).unwrap();
            state = adam_tasks::record_workflow_task_view(state.as_ref(), &view).unwrap();
        }
    }
    for id in completed {
        let view = serde_json::from_value(completed_view(id)).unwrap();
        state = adam_tasks::record_workflow_task_view(state.as_ref(), &view).unwrap();
    }
    HarnessSession {
        session_id: OWNER.into(),
        continuation_token: TOKEN.into(),
        state,
        ..Default::default()
    }
}

fn completed_view(id: &str) -> Value {
    json!({ "taskId": id, "metadata": { "kind": "tool", "name": id }, "status": "completed", "lastOutput": { "type": "result", "data": format!("Result {id}") } })
}

#[tokio::test]
async fn upstream_task_delivery_ids_real_turn_uses_first_list_id_or_legacy_but_not_empty_or_unknown()
 {
    let _model_guard = MODEL_LOCK.lock().await;
    let context = context(RunMode::Conversation).await;
    let model = MockModel::text("report");
    adam_session::node_step::install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let mut empty_queue = SessionInputQueue::new();
    for id in ["A", "B"] {
        let mut source = delivery(Some(&[]));
        source["taskDeliveryId"] = json!(format!("{id}:ready:completed"));
        empty_queue.enqueue_delivery(serde_json::from_value(source).unwrap());
    }
    let cohorts: TaskCohorts = ["A", "B"].map(|id| (id.into(), "cohort".into())).into();
    let empty_batch = take_auto_turn(&mut empty_queue, &cohorts).delivery;
    let empty_batch_json = serde_json::to_value(empty_batch).unwrap();
    assert!(empty_batch_json.get("taskDeliveryIds").is_none());
    let cases = [
        delivery(None),
        delivery(Some(&["B:ready:completed", "A:ready:completed"])),
        delivery(Some(&[])),
        delivery(Some(&["unknown:ready:completed", "B:ready:completed"])),
        empty_batch_json,
    ];
    let cases_len = cases.len();
    for (index, mut payload) in cases.into_iter().enumerate() {
        // The queue-coalesced batch keeps its own payloads: its private original-delivery
        // attribution names them, and replacing them would make that attribution invalid.
        if index + 1 < cases_len {
            payload["payloads"] = json!([{ "message": "Background task A is completed." }]);
        }
        // A native Session's id is its workflow run's id.
        let run_id = format!("choice-{index}");
        let mut serialized_context = context.clone();
        serialized_context.insert(
            adam_context::keys::SESSION_ID_KEY.name().to_string(),
            json!(run_id),
        );
        let input = TurnStepInput {
            abort: None,
            steering: None,
            input: Some(TurnStepPayload::delivery(
                serde_json::from_value(payload).unwrap(),
            )),
            serialized_context,
            session_state: create_durable_session_state(&HarnessSession {
                session_id: run_id.clone(),
                ..indexed_session(false, &["A", "B"])
            }),
        };
        let (_engine, result) = support::run_ctx(&run_id, move |ctx| {
            let input = input.clone();
            async move {
                let turn_ctx = ctx.clone();
                ctx.step("runRealTurn", json!(index), move |_step, _| {
                    let input = input.clone();
                    let turn_ctx = turn_ctx.clone();
                    async move {
                        let result = run_session_step(
                            &input,
                            &TurnStepDependencies::new(turn_ctx.writable(None)),
                            &turn_ctx,
                        )
                        .await
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                        Ok(json!(result))
                    }
                })
                .await
            }
        })
        .await;
        result.expect("real owning turn succeeds");
    }
    let actual: Vec<Vec<String>> = model
        .calls()
        .iter()
        .map(|call| {
            call.messages
                .iter()
                .find_map(|message| message.text.strip_prefix("[Task state]\n"))
                .map(|text| {
                    serde_json::from_str::<Value>(text).unwrap()["tasks"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|task| task["taskId"].as_str().unwrap().to_owned())
                        .collect()
                })
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        actual,
        vec![vec!["A"], vec!["B", "C"], vec![], vec![], vec!["A"]]
    );
}

async fn sqlite_engine(path: &Path) -> (Arc<SqliteStore>, Arc<Engine>) {
    let store = Arc::new(SqliteStore::open(path).await.unwrap());
    let engine = Engine::new(
        store.clone(),
        WorkflowRegistry::new(),
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("coalesced-replay-test")
        },
    );
    adam_session::workflow_registry::register_session_workflows(engine.registry());
    (store, engine)
}

async fn close_engine(store: Arc<SqliteStore>, engine: Arc<Engine>) {
    drop(engine);
    store.pool().close().await;
}

async fn drive_quiet(engine: &Arc<Engine>, primary: &str) {
    for _ in 0..200 {
        let before = engine
            .store()
            .list_runs(Default::default())
            .await
            .unwrap()
            .data;
        let count: u64 = before.iter().map(|run| run.event_count).sum();
        for run in before.iter().filter(|run| !run.status.is_terminal()) {
            engine
                .execute_once(&run.run_id)
                .await
                .expect("actual SQLite workflow execution");
        }
        let after = engine
            .store()
            .list_runs(Default::default())
            .await
            .unwrap()
            .data;
        if after
            .iter()
            .find(|run| run.run_id == primary)
            .unwrap()
            .status
            .is_terminal()
            || after.iter().map(|run| run.event_count).sum::<u64>() == count
        {
            return;
        }
    }
    panic!("SQLite session did not reach a durable park");
}

fn task_notification(id: &str) -> DeliverHookPayload {
    serde_json::from_value(json!({
        "kind": "deliver", "taskDeliveryId": format!("{id}:ready:completed"),
        "payloads": [{ "message": format!("Task {id} completed."), "task": { "views": [completed_view(id)] } }],
    })).unwrap()
}

fn register_identity_workflow(engine: &Arc<Engine>, executions: Arc<AtomicUsize>) {
    engine
        .registry()
        .register_fn("workflow//coalesced-identity", move |ctx, _| {
            let executions = executions.clone();
            Box::pin(async move {
                let state = create_durable_session_state(&indexed_session(true, &[]));
                let initial = ctx
                    .step(
                        "initialCheckpoint",
                        json!(state),
                        |_step, input| async move { Ok(input) },
                    )
                    .await?;
                let inbox = SessionInbox::new(ctx.clone(), OWNER);
                let mut cursor = SessionStateCursor::new(
                    inbox.clone(),
                    ctx.writable(None),
                    json!({"eve.runtime.taskDeliveryPolicy":"auto"})
                        .as_object()
                        .unwrap()
                        .clone(),
                    serde_json::from_value(initial).unwrap(),
                );
                let mut queue = SessionInputQueue::new();
                queue.enqueue_delivery(task_notification("A"));
                queue.enqueue_delivery(task_notification("B"));
                let next = next_turn_delivery(
                    &ctx,
                    &inbox,
                    &mut cursor,
                    &mut queue,
                    &Children,
                    OWNER,
                    &NextTurnOptions::default(),
                )
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
                let NextTurnInstruction::Turn(turn) = next else {
                    return Err(WorkflowError::failed("expected coalesced turn"));
                };
                let saved = ctx
                    .step(
                        "coalescedRemainder",
                        json!({"delivery":turn.delivery,"sessionState":cursor.session_state()}),
                        move |_step, input| {
                            let executions = executions.clone();
                            async move {
                                executions.fetch_add(1, Ordering::SeqCst);
                                Ok(input)
                            }
                        },
                    )
                    .await?;
                let gate = ctx.create_hook(adam_workflow::ctx::HookOptions {
                    token: Some("coalesced-replay-gate".into()),
                    ..Default::default()
                });
                gate.get_conflict().await?;
                gate.next().await?;
                assert!(queue.enqueue_delivery(task_notification("A")).is_none());
                assert!(queue.enqueue_delivery(task_notification("B")).is_none());
                assert_eq!(queue.pending_count(), 0);
                Ok(saved)
            })
        });
}

#[tokio::test]
async fn upstream_task_delivery_ids_sqlite_reopen_replays_the_same_coalesced_turn_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coalesced.sqlite");
    let executions = Arc::new(AtomicUsize::new(0));
    let (store, engine) = sqlite_engine(&path).await;
    register_identity_workflow(&engine, executions.clone());
    let handle = engine
        .start(
            "workflow//coalesced-identity",
            Value::Null,
            StartOptions {
                run_id: Some(OWNER.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive_quiet(&engine, OWNER).await;
    assert!(
        !engine
            .store()
            .get_run(OWNER)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let steps = engine.store().list_steps(OWNER).await.unwrap();
    let checkpoint = steps
        .iter()
        .find(|step| step.step_name == "coalescedRemainder")
        .unwrap()
        .output
        .clone()
        .unwrap();
    assert_eq!(
        checkpoint["delivery"]["taskDeliveryIds"],
        json!(["A:ready:completed", "B:ready:completed"])
    );
    assert!(
        checkpoint["delivery"]["payloads"]
            .as_array()
            .unwrap()
            .iter()
            .all(|payload| payload.get("task").is_none())
    );
    drop(handle);
    close_engine(store, engine).await;
    let (store, engine) = sqlite_engine(&path).await;
    register_identity_workflow(&engine, executions.clone());
    drive_quiet(&engine, OWNER).await;
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "journal replay does not execute committed effects again"
    );
    engine
        .resume_hook("coalesced-replay-gate", Value::Null)
        .await
        .unwrap();
    drive_quiet(&engine, OWNER).await;
    assert_eq!(
        engine.get_run(OWNER).return_value().await.unwrap(),
        checkpoint
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    close_engine(store, engine).await;
}

fn register_gated_children(engine: &Arc<Engine>) {
    for id in ["B", "C"] {
        engine
            .registry()
            .register_fn(format!("workflow//coalesced-child-{id}"), move |ctx, _| {
                Box::pin(async move {
                    let gate = ctx.create_hook(adam_workflow::ctx::HookOptions {
                        token: Some(id.into()),
                        ..Default::default()
                    });
                    gate.get_conflict().await?;
                    gate.next().await?;
                    Ok(json!(format!("Result {id}")))
                })
            });
    }
}

fn register_scheduled_owner(engine: &Arc<Engine>, context: JsonObject) {
    register_gated_children(engine);
    engine
        .registry()
        .register_fn("workflow//coalesced-scheduled-owner", move |ctx, _| {
            let context = context.clone();
            Box::pin(async move {
                let restored = ctx
                    .step(
                        "restoreScheduledOwner",
                        json!(create_durable_session_state(&indexed_session(true, &["A"]))),
                        |_step, input| async move { Ok(input) },
                    )
                    .await?;
                let inbox = SessionInbox::new(ctx.clone(), OWNER);
                inbox
                    .claim_session_hooks(&[session_command_hook_token(OWNER), TOKEN.into()])
                    .await
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
                let writable = ctx.writable(None);
                let boot = SessionBoot {
                    caller: None,
                    capabilities: None,
                    initial_input: None,
                    await_first_message: true,
                    mode: RunMode::Task,
                    serialized_context: context,
                    session_id: OWNER.into(),
                    session_state: serde_json::from_value(restored).unwrap(),
                    session_timeout_deadline: None,
                    session_writable: writable.clone(),
                    children: StepChildSessionRuntime::new(ctx.clone(), Arc::new(Children)),
                    deps: TurnStepDependencies::new(writable),
                };
                let result = run_prepared_session(&ctx, boot, inbox)
                    .await
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
                Ok(json!(result))
            })
        });
}

async fn session_events(engine: &Arc<Engine>) -> Vec<Value> {
    let mut events = Vec::new();
    for stream in engine.store().list_streams(OWNER).await.unwrap() {
        let chunks = engine
            .store()
            .stream_chunks(OWNER, &stream, 0, 10000)
            .await
            .unwrap();
        for chunk in chunks.chunks {
            for line in String::from_utf8_lossy(&chunk).lines() {
                events.push(serde_json::from_str(line).unwrap());
            }
        }
    }
    events
}

async fn deliver(engine: &Arc<Engine>, delivery: DeliverHookPayload) {
    engine
        .resume_hook(
            &session_inbox_hook_token(&session_command_hook_token(OWNER)),
            json!(delivery),
        )
        .await
        .unwrap();
    drive_quiet(engine, OWNER).await;
}

async fn assert_pending(engine: &Arc<Engine>, children: &[&str]) {
    for id in std::iter::once(OWNER).chain(children.iter().copied()) {
        assert!(
            !engine
                .store()
                .get_run(id)
                .await
                .unwrap()
                .status
                .is_terminal(),
            "{id} must remain live"
        );
    }
    assert!(
        session_events(engine)
            .await
            .iter()
            .all(|event| event["type"] != "session.completed")
    );
}

#[tokio::test]
async fn upstream_task_delivery_ids_sqlite_scheduled_reports_a_once_quiet_b_status_then_bc() {
    let _model_guard = MODEL_LOCK.lock().await;
    let context = context(RunMode::Task).await;
    let model = MockModel::respond(|request| {
        let last = request.last_user_message.unwrap_or_default();
        if last == "Status please" {
            "C is still running"
        } else if last.starts_with("Background task C (C) is completed.") {
            "Report B+C"
        } else if last.starts_with("Background task B (B) is completed.") {
            "<eve-empty-delivery/>"
        } else {
            "Report A"
        }
    });
    adam_session::node_step::install_default_model_resolver(Arc::new(MockResolver(model.clone())));
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("scheduled.sqlite");
    let (store, engine) = sqlite_engine(&path).await;
    register_scheduled_owner(&engine, context.clone());
    support::seed_completed_run(&engine, "A", json!("Result A")).await;
    for id in ["B", "C"] {
        engine
            .start(
                &format!("workflow//coalesced-child-{id}"),
                Value::Null,
                StartOptions {
                    run_id: Some(id.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    engine
        .start(
            "workflow//coalesced-scheduled-owner",
            Value::Null,
            StartOptions {
                run_id: Some(OWNER.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive_quiet(&engine, OWNER).await;
    assert_eq!(
        model.calls().len(),
        0,
        "owner parks before the real outcome notification"
    );
    deliver(&engine, task_notification("A")).await;
    assert_eq!(model.calls().len(), 1);
    assert_pending(&engine, &["B", "C"]).await;
    let first_events = session_events(&engine).await;
    close_engine(store, engine).await;
    let (store, engine) = sqlite_engine(&path).await;
    register_scheduled_owner(&engine, context.clone());
    drive_quiet(&engine, OWNER).await;
    assert_eq!(model.calls().len(), 1);
    assert_eq!(
        session_events(&engine).await,
        first_events,
        "reopen/replay does not duplicate A or stream effects"
    );
    deliver(&engine, task_notification("A")).await;
    assert_eq!(
        model.calls().len(),
        1,
        "duplicate A is dropped after actual store reopen"
    );
    engine.resume_hook("B", Value::Null).await.unwrap();
    drive_quiet(&engine, OWNER).await;
    assert_eq!(
        engine.store().get_run("B").await.unwrap().status,
        RunStatus::Completed
    );
    deliver(&engine, task_notification("B")).await;
    assert_eq!(model.calls().len(), 2);
    assert_pending(&engine, &["C"]).await;
    let quiet_events = session_events(&engine).await;
    close_engine(store, engine).await;
    let (store, engine) = sqlite_engine(&path).await;
    register_scheduled_owner(&engine, context);
    drive_quiet(&engine, OWNER).await;
    assert_eq!(model.calls().len(), 2);
    assert_eq!(
        session_events(&engine).await,
        quiet_events,
        "replay does not publish quiet B"
    );
    deliver(&engine, task_notification("B")).await;
    assert_eq!(model.calls().len(), 2);
    let question =
        serde_json::from_value(json!({"kind":"deliver","payloads":[{"message":"Status please"}]}))
            .unwrap();
    deliver(&engine, question).await;
    assert_pending(&engine, &["C"]).await;
    engine.resume_hook("C", Value::Null).await.unwrap();
    drive_quiet(&engine, OWNER).await;
    deliver(&engine, task_notification("C")).await;
    let result = engine.get_run(OWNER).return_value().await.unwrap();
    assert_eq!(result["output"], "Report B+C");
    assert_eq!(model.calls().len(), 4);
    let calls = model.calls();
    let final_context = calls[3]
        .messages
        .iter()
        .rev()
        .find(|message| message.text.starts_with("[Task state]\n"))
        .unwrap();
    assert!(
        final_context.text.contains("Result B"),
        "withheld B survives checkpoints for the later combined report"
    );
    let events = session_events(&engine).await;
    let reports: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "message.completed")
        .filter_map(|event| event["data"]["message"].as_str())
        .collect();
    assert_eq!(
        reports,
        vec!["Report A", "C is still running", "Report B+C"]
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "session.completed")
            .count(),
        1
    );
    assert_eq!(
        engine.store().get_run("C").await.unwrap().status,
        RunStatus::Completed
    );
    close_engine(store, engine).await;
}
