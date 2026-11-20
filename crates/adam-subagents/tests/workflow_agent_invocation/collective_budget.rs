//! Real workflow children run independent source-owned policies; their settled usage is
//! reported once to the parent. File SQLite reopen exercises the same native owner/task paths.
//! This is not a promise of a global in-flight cap across concurrent children.
use super::*;

use adam_definitions::context::CancelToken;
use adam_harness::turn_tag_state::get_turn_usage_state;
use adam_model::mock::{MockModelToolCall, MockModelUsage};
use adam_protocol::WorkflowToolExecution;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use adam_session::session::admission::{
    AdmissionInput, SessionAdmission, admit_session_inbox_payload,
};
use adam_session::session::entry_input::WorkflowEntryInput;
use adam_session::session::input_queue::SessionInputQueue;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::handle_workflow_tool_run_message;
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_subagents::tools::invoke_agent::invoke_agent;
use adam_tasks::workflow_tool_runs::{
    BlockingWorkflowToolRun, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    register_workflow_tool_run, remove_blocking_workflow_tool_runs,
};
use adam_workflow::{RunStatus, SqliteStore, StartOptions, Step, WorldStore};
use futures::FutureExt;
use serde_json::json;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

const OWNER: &str = "workflow//tests//usagePolicyOwner";
const INVOCATION: &str = "workflow//tests//usagePolicyInvocation";
const JOIN: &str = "workflow//tests//usagePolicyJoin";
const CHILD_USAGE: u64 = 60;
const MARKER: &str = "SESSION_USAGE_POLICY:";
static POLICY_VIEWS: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

fn install_usage_bundle() {
    use adam_compiler::compile_from_memory::{
        CompileFromMemoryInput, CompileFromMemoryToolInput, compile_from_memory,
    };
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_definitions::agent::{
        AgentDefinition, Experimental, Limits, SessionUsageLimit, WorkflowConfig, WorkflowRetention,
    };
    let framework = adam_tools::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            adam_definitions::Export::Channel(adam_channel::define_channel::define_channel(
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
    input.name = Some("workflow-session-usage-policy".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        limits: Some(Limits {
            session_timeout_ms: None,
            session_usage: Some(SessionUsageLimit::new(|usage| {
                let ctx =
                    adam_context::current_context().ok_or("policy has no real Session context")?;
                let id = ctx
                    .lock()
                    .get(&adam_context::keys::SESSION_ID_KEY)
                    .cloned()
                    .ok_or("policy has no real Session ID")?;
                POLICY_VIEWS
                    .lock()
                    .unwrap()
                    .push((id, usage.total.input_tokens));
                Ok(usage.window.input_tokens >= 100)
            })),
        }),
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    input.tools.push(CompileFromMemoryToolInput {
        name: "look_up_more".into(),
        description: Some("Continue real child work".into()),
        input_schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
        output_schema: None,
        approval: None,
        execute: Some(Arc::new(|_, _| {
            Box::pin(async {
                Ok(adam_definitions::tool::ToolOutcome::Value(
                    json!({"lookedUp":true}),
                ))
            })
        })),
    });
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
}

/// The owner session's own inbox, which every workflow tool run of the session sends to.
fn owner_inbox() -> String {
    adam_protocol::inbox::session_inbox_hook_token(
        &adam_protocol::inbox::session_command_hook_token(OWNER_SESSION_ID),
    )
}

fn blocking_run(run: &str) -> WorkflowToolRun {
    WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
        call_id: run.into(),
        tool_name: AGENT_TOOL_NAME.into(),
        origin: WorkflowToolRunOrigin {
            turn_id: "turn-1".into(),
            step_index: 0,
            extra: JsonObject::new(),
        },
        address: WorkflowToolRunAddress {
            run_id: run.into(),
            hook_token: format!("{run}:inbox"),
            extra: JsonObject::new(),
        },
        extra: JsonObject::new(),
    })
}

/// The owner session with its workflow tool runs already
/// registered, as the turn records them before any run can call `agent()`.
fn initial_owner_state(input: &WorkflowJson) -> DurableSessionState {
    let state = owner_session_state();
    let mut durable = read_durable_session(&state).unwrap();
    let runs = input["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
        .map(blocking_run);
    for run in runs {
        durable.state = register_workflow_tool_run(durable.state.as_ref(), run).unwrap();
    }
    replace_durable_session_snapshot(&state, &durable)
}

/// Registers or forgets one blocking run between owner steps, as later turns of the session do.
async fn apply_fixture_control(
    cursor: &mut SessionStateCursor,
    control: &JsonValue,
) -> Result<(), WorkflowError> {
    let run = control["run"].as_str().unwrap_or_default();
    let mut durable = read_durable_session(cursor.session_state()).unwrap();
    durable.state = if control["kind"] == "fixture-register" {
        register_workflow_tool_run(durable.state.as_ref(), blocking_run(run)).unwrap()
    } else {
        remove_blocking_workflow_tool_runs(durable.state.as_ref(), "turn-1", Some(run)).unwrap()
    };
    let next = replace_durable_session_snapshot(cursor.session_state(), &durable);
    cursor
        .apply(
            &adam_session::child_session_runtime::SessionStateTransition {
                serialized_context: None,
                session_state: Some(next),
            },
        )
        .await
        .map_err(|error| WorkflowError::failed(error.to_string()))
}

/// The owner session's own serialized loop: every inbox payload is admitted, and every workflow
/// tool run message applied in one committed owner step, exactly as the session turn does.
async fn run_owner(ctx: WorkflowCtx, input: WorkflowJson) -> Result<WorkflowJson, WorkflowError> {
    let children = StepChildSessionRuntime::new(
        ctx.clone(),
        adam_session::child_session_runtime::default_child_session_runtime().unwrap(),
    );
    // Workflow tool runs and children reach the owner on its own session inbox.
    let inbox = SessionInbox::new(ctx.clone(), OWNER_SESSION_ID);
    let mut cursor = SessionStateCursor::new(
        inbox.clone(),
        ctx.writable_for(OWNER_SESSION_ID, None),
        owner_context(),
        initial_owner_state(&input),
    );
    let fail = |error: adam_session::error::SessionError| WorkflowError::failed(error.to_string());
    cursor.apply(&Default::default()).await.map_err(fail)?;
    let mut queue = SessionInputQueue::new();
    loop {
        let Some(payload) = inbox.next().await.map_err(fail)? else {
            return Ok(WorkflowJson::Null);
        };
        if payload["kind"]
            .as_str()
            .is_some_and(|kind| kind.starts_with("fixture-"))
        {
            apply_fixture_control(&mut cursor, &payload).await?;
            continue;
        }
        let mut admission = AdmissionInput {
            ctx: &ctx,
            cursor: &mut cursor,
            queue: &mut queue,
            children: children.as_ref(),
            owner_run_id: OWNER_SESSION_ID,
        };
        if let SessionAdmission::Workflow(message) =
            admit_session_inbox_payload(&payload, &mut admission)
                .await
                .map_err(fail)?
        {
            handle_workflow_tool_run_message(&ctx, &mut cursor, children.as_ref(), &message)
                .await
                .map_err(fail)?;
        }
    }
}

fn run_ref(run: &str) -> WorkflowToolRunRef {
    WorkflowToolRunRef {
        call_id: run.into(),
        execution: WorkflowToolExecution::Blocking,
        input: JsonObject::new(),
        run_id: run.into(),
        sequence: 0,
        step_index: 0,
        tool_name: AGENT_TOOL_NAME.into(),
        turn_id: "turn-1".into(),
        task_id: None,
    }
}

async fn call_agent(
    ctx: &WorkflowCtx,
    from: &WorkflowToolRunRef,
    invocation: String,
    agent_id: Option<String>,
) -> Result<JsonValue, WorkflowError> {
    let abort = CancelToken::new();
    invoke_agent(
        WorkflowDelegateCall {
            ctx,
            from,
            owner_inbox: &owner_inbox(),
            reply_to: "unused",
            abort: &abort,
        },
        InternalAgentInput {
            model: None,
            agent_id,
            message: UserContent::Text(format!("{MARKER}{invocation}")),
            output_schema: None,
            target: AGENT_TOOL_NAME.into(),
        },
        Some(invocation),
    )
    .await
    .map_err(|error| WorkflowError::failed(format!("{error:?}")))
}

/// One workflow tool run making one `agent()` call: blocking, or the run of background `task`;
/// with `agentId` it continues that parked agent.
async fn run_invocation(ctx: WorkflowCtx, input: WorkflowJson) -> Result<JsonValue, WorkflowError> {
    let run = ctx.run_id();
    let mut from = run_ref(&run);
    if let Some(task) = input["task"].as_str() {
        from.execution = WorkflowToolExecution::Background;
        from.task_id = Some(task.into());
    }
    let agent_id = input["agentId"].as_str().map(str::to_string);
    call_agent(&ctx, &from, run.clone(), agent_id).await
}

/// One blocking workflow tool run making `calls` (default 3) parallel `agent()` calls.
async fn run_join(ctx: WorkflowCtx, input: WorkflowJson) -> Result<JsonValue, WorkflowError> {
    let run = ctx.run_id();
    let from = run_ref(&run);
    let calls = (0..input["calls"].as_u64().unwrap_or(3))
        .map(|index| call_agent(&ctx, &from, format!("{run}#{index}"), None));
    let outputs: Result<Vec<_>, _> = futures::future::join_all(calls).await.into_iter().collect();
    Ok(JsonValue::Array(outputs?))
}

fn engine(store: Arc<SqliteStore>, model: MockModel) -> Arc<Engine> {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(OWNER, |ctx, input| Box::pin(run_owner(ctx, input)));
    registry.register_fn(INVOCATION, |ctx, input| {
        Box::pin(run_invocation(ctx, input))
    });
    registry.register_fn(JOIN, |ctx, input| Box::pin(run_join(ctx, input)));
    registry.register_fn(RUN_REPLY_COLLECTOR_WORKFLOW, |ctx, input| {
        Box::pin(run_reply_collector(ctx, input))
    });
    let engine = Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    install_subagent_runtime(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled())
            .with_callback_base_url("https://parent.example"),
    );
    engine
}

async fn drive(engine: &Arc<Engine>, run: &str) {
    engine
        .drive(run)
        .await
        .unwrap_or_else(|error| panic!("Budget fixture failed while driving {run}: {error}"));
}

async fn start_owner(engine: &Arc<Engine>, runs: &[&str]) {
    start_owner_with(engine, json!({ "runs": runs })).await;
}

async fn start_owner_with(engine: &Arc<Engine>, input: JsonValue) {
    engine
        .start(
            OWNER,
            input,
            StartOptions {
                run_id: Some(OWNER_SESSION_ID.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive(engine, OWNER_SESSION_ID).await;
}

/// Starts a run and lets the owner admit what it asked for.
async fn start_run(engine: &Arc<Engine>, workflow: &str, run: &str) {
    start_run_with(engine, workflow, run, JsonValue::Null).await;
}

async fn start_run_with(engine: &Arc<Engine>, workflow: &str, run: &str, input: JsonValue) {
    engine
        .start(
            workflow,
            input,
            StartOptions {
                run_id: Some(run.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive(engine, run).await;
    drive(engine, OWNER_SESSION_ID).await;
}

/// Registers (`fixture-register`), forgets (`fixture-unregister`), or releases the children of
/// (`fixture-release`) a blocking run at the owner.
async fn control_owner(engine: &Arc<Engine>, kind: &str, run: &str) {
    engine
        .resume_hook(&owner_inbox(), json!({ "kind": kind, "run": run }))
        .await
        .unwrap();
    drive(engine, OWNER_SESSION_ID).await;
}

/// Lets a run report its settled children to the owner and finish.
async fn settle_run(engine: &Arc<Engine>, run: &str) {
    for _ in 0..3 {
        drive(engine, run).await;
        drive(engine, OWNER_SESSION_ID).await;
    }
}

/// Every child the owner started, in admission order.
async fn child_ids(engine: &Arc<Engine>) -> Vec<String> {
    events(engine, OWNER_SESSION_ID)
        .await
        .into_iter()
        .filter(|event| event.event_type() == "subagent.called")
        .map(|event| {
            serde_json::to_value(event).unwrap()["data"]["childSessionId"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

async fn child_entry(store: &SqliteStore, child: &str) -> WorkflowEntryInput {
    serde_json::from_value(store.get_run(child).await.unwrap().input).unwrap()
}

async fn child_marker(store: &SqliteStore, child: &str) -> String {
    let Some(UserContent::Text(message)) = child_entry(store, child).await.input.message else {
        panic!("actual child entry is missing its workflow invocation marker");
    };
    message
        .split(MARKER)
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .expect("actual child entry carries its workflow invocation marker")
        .to_owned()
}

fn transition_state(step: &Step) -> Option<DurableSessionState> {
    serde_json::from_value::<adam_session::child_session_runtime::SessionStateTransition>(
        step.output.as_ref()?.get("ok")?.clone(),
    )
    .ok()?
    .session_state
}

/// The owner's committed state after each admission, in order.
async fn admissions(store: &SqliteStore) -> Vec<DurableSessionState> {
    store
        .list_steps(OWNER_SESSION_ID)
        .await
        .unwrap()
        .iter()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
        .filter_map(transition_state)
        .collect()
}

/// The owner's latest committed state.
async fn owner_state(store: &SqliteStore) -> DurableSessionState {
    store
        .list_steps(OWNER_SESSION_ID)
        .await
        .unwrap()
        .iter()
        .rev()
        .find_map(transition_state)
        .expect("the owner has a committed session state")
}

fn settled_usage(state: &DurableSessionState) -> u64 {
    get_turn_usage_state(state.session_state())
        .map(|usage| usage.session.input_tokens)
        .unwrap_or(0)
}

/// The child's latest committed session state.
async fn child_state(store: &SqliteStore, child: &str) -> DurableSessionState {
    let steps = store.list_steps(child).await.unwrap();
    let step = steps
        .iter()
        .rev()
        .find(|step| step.step_name == "turnStep" && step.output.is_some())
        .expect("the real child gate records its durable turn result");
    let result: DurableStepResult = serde_json::from_value(step.output.clone().unwrap()).unwrap();
    result.fields.session_state
}

async fn child_usage(store: &SqliteStore, child: &str) -> u64 {
    get_turn_usage_state(child_state(store, child).await.session_state())
        .map(|usage| usage.session.input_tokens)
        .unwrap_or(0)
}

/// How many provider calls each marker reached.
fn calls_for(model: &MockModel, marker: &str) -> usize {
    model
        .calls()
        .iter()
        .filter(|call| {
            call.last_user_message
                .as_deref()
                .is_some_and(|message| message.contains(&format!("{MARKER}{marker}")))
        })
        .count()
}

/// One provider response: `input_tokens` of actual usage, then text or a tool call.
fn response(input_tokens: u64, tool_call: bool) -> MockModelResponse {
    MockModelResponse {
        text: (!tool_call).then(|| "draft complete".to_string()),
        tool_calls: if tool_call {
            vec![MockModelToolCall::new("look_up_more", json!({}))]
        } else {
            Vec::new()
        },
        usage: Some(MockModelUsage {
            input_tokens: Some(input_tokens),
            output_tokens: Some(1),
        }),
    }
}

type FixtureStores = Arc<Mutex<Vec<Arc<SqliteStore>>>>;

/// Runs one budget scenario on its own runtime with a finite deadline, then closes every SQLite
/// pool it opened. Timeout and cleanup failures are fixture failures, never budget results.
// The scenario deadline bounds the host test, never a workflow body.
#[allow(clippy::disallowed_methods)]
fn run_bounded<F: Future<Output = ()>>(scenario: impl FnOnce(FixtureStores) -> F) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let test_order = runtime.block_on(TEST_ORDER.lock());
    let stores = FixtureStores::default();
    let (outcome, cleanup_failures) = runtime.block_on(Box::pin(async {
        let result = tokio::time::timeout(
            Duration::from_secs(45),
            AssertUnwindSafe(scenario(stores.clone())).catch_unwind(),
        )
        .await;
        let pools = stores.lock().unwrap().clone();
        if result.is_err() {
            for store in &pools {
                let diagnostics = async {
                    let runs = store
                        .list_runs(adam_workflow::ListRunsParams {
                            limit: 100,
                            ..Default::default()
                        })
                        .await?;
                    for run in runs.data {
                        eprintln!(
                            "FIXTURE TIMEOUT: run={} status={:?} steps={:?}",
                            run.run_id,
                            run.status,
                            store.list_steps(&run.run_id).await?
                        );
                    }
                    Ok::<_, adam_workflow::WorldError>(())
                };
                match tokio::time::timeout(Duration::from_secs(3), diagnostics).await {
                    Ok(Ok(())) => {}
                    failure => eprintln!("FIXTURE diagnostic capture failed: {failure:?}"),
                }
            }
        }
        let mut cleanup_failures = Vec::new();
        for store in pools {
            if let Err(error) =
                tokio::time::timeout(Duration::from_secs(5), store.pool().close()).await
            {
                cleanup_failures.push(format!("SQLite pool did not close: {error}"));
            }
        }
        (result, cleanup_failures)
    }));
    runtime.shutdown_timeout(Duration::from_secs(5));
    drop(test_order);
    assert!(
        cleanup_failures.is_empty(),
        "FIXTURE CLEANUP FAILURE: {cleanup_failures:?}"
    );
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(error) => panic!("FIXTURE TIMEOUT, not budget RED: {error}; owned runtime shut down"),
    }
}

/// A fresh SQLite store in its own temporary directory.
async fn open_store(stores: &FixtureStores, name: &str) -> (std::path::PathBuf, Arc<SqliteStore>) {
    install_usage_bundle();
    POLICY_VIEWS.lock().unwrap().clear();
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    let directory = std::env::temp_dir().join(format!(
        "adam-collective-budget-{name}-{}-{}",
        std::process::id(),
        adam_workflow::create_run_id(),
    ));
    std::fs::create_dir(&directory).unwrap();
    let store = Arc::new(
        SqliteStore::open(&directory.join("workflow.sqlite"))
            .await
            .unwrap(),
    );
    stores.lock().unwrap().push(store.clone());
    (directory, store)
}

fn assert_no_numeric_allocator(state: &DurableSessionState) {
    let durable = read_durable_session(state).unwrap();
    assert!(durable.limits.is_none());
    let state = durable.state.unwrap_or_default();
    for retired in [
        "eve.harness.childReservations",
        "eve.harness.fundedCalls",
        "eve.harness.allowanceTopUp",
    ] {
        assert!(
            !state.contains_key(retired),
            "new dispatch must not create {retired}"
        );
    }
}

async fn assert_no_top_up(store: &SqliteStore, sessions: &[String]) {
    for session in sessions
        .iter()
        .map(String::as_str)
        .chain([OWNER_SESSION_ID])
    {
        assert!(store.list_steps(session).await.unwrap().iter().all(|step| {
            !matches!(
                step.step_name.as_str(),
                "requestAllowanceTopUp" | "answerAllowanceTopUp"
            )
        }));
    }
}

async fn assert_parent_gate(state: &DurableSessionState) {
    use adam_harness::{HarnessToolMap, ToolLoopHarness, ToolLoopHarnessConfig};
    let mut ctx = adam_context::deserialize_context(owner_context())
        .await
        .unwrap();
    let bundle = ctx
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .unwrap()
        .clone();
    let durable = read_durable_session(state).unwrap();
    let session =
        adam_session::session::hydrate_durable_session(&durable, &bundle.turn_agent(), None)
            .unwrap();
    let current = ctx.get(&adam_context::keys::AUTH_KEY).cloned().flatten();
    let initiator = ctx
        .get(&adam_context::keys::INITIATOR_AUTH_KEY)
        .cloned()
        .flatten();
    let parent = ctx.get(&adam_context::keys::PARENT_SESSION_KEY).cloned();
    let emission = adam_harness::emission_state::get_harness_emission_state(session.state.as_ref());
    ctx.set_virtual_context(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            session_id: session.session_id.clone(),
            auth: adam_protocol::SessionAuth { current, initiator },
            parent,
            turn: adam_protocol::SessionTurn {
                id: emission.turn_id,
                sequence: emission.sequence,
            },
        },
    );
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    let model = MockModel::respond(move |_| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        response(1, false)
    });
    let mut config = ToolLoopHarnessConfig::new(
        adam_protocol::RunMode::Task,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = Arc::new(model.clone()) as adam_model::SharedModel;
            Box::pin(async move { Ok(model) })
        }),
    );
    config.session_usage_limit = bundle.node.session_usage_limit.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    config.handle_event = Some(Arc::new(move |event, _| {
        recorded
            .lock()
            .unwrap()
            .push(serde_json::to_value(event).unwrap());
        Box::pin(async { Ok(()) })
    }));
    let result = adam_context::scoped(
        adam_context::share(ctx),
        ToolLoopHarness::new(config).run_step(
            session,
            Some(adam_harness::StepInput {
                message: Some(UserContent::text(
                    "Parent observes the actual settled child spend",
                )),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert!(!result.next.is_continue());
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(
        events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.to_string().contains("SESSION_USAGE_LIMIT_REACHED"))
    );
    assert!(
        POLICY_VIEWS
            .lock()
            .unwrap()
            .iter()
            .any(|(id, total)| id == OWNER_SESSION_ID && *total == 183)
    );
    assert_eq!(
        get_turn_usage_state(result.session.state.as_ref())
            .unwrap()
            .session
            .input_tokens,
        183
    );
}

#[test]
fn concurrent_children_use_full_independent_policies_and_report_only_settled_spend() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "independent").await;
        let database = directory.join("workflow.sqlite");
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                response(CHILD_USAGE, true)
            } else {
                response(1, false)
            }
        });
        let engine_1 = engine(store.clone(), model.clone());
        let run = "independent-join";
        start_owner(&engine_1, &[run]).await;
        start_run(&engine_1, JOIN, run).await;
        let children = child_ids(&engine_1).await;
        assert_eq!(children.len(), 3);
        for state in admissions(&store).await {
            assert_eq!(
                settled_usage(&state),
                0,
                "live child headroom is not raw paid usage"
            );
            assert_no_numeric_allocator(&state);
        }
        for child in &children {
            assert!(
                child_entry(&store, child).await.limits.is_none(),
                "no split parent quota crosses dispatch"
            );
            drive(&engine_1, child).await;
            assert_eq!(child_usage(&store, child).await, 61);
            assert_eq!(
                calls_for(&model, &child_marker(&store, child).await),
                2,
                "each child receives its own complete policy window rather than a numeric share"
            );
            assert_no_numeric_allocator(&child_state(&store, child).await);
            assert!(
                POLICY_VIEWS
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(id, total)| id == child && *total == 60)
            );
        }
        settle_run(&engine_1, run).await;
        assert_eq!(
            store.get_run(run).await.unwrap().status,
            RunStatus::Completed
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), 183);
        assert_no_numeric_allocator(&parent);
        assert_no_top_up(&store, &children).await;
        assert_parent_gate(&parent).await;
        let calls = model.calls().len();
        drop(engine_1);
        store.pool().close().await;
        drop(store);
        let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
        stores.lock().unwrap().push(reopened.clone());
        let recovered = engine(reopened.clone(), model.clone());
        drive(&recovered, OWNER_SESSION_ID).await;
        settle_run(&recovered, run).await;
        for child in &children {
            drive(&recovered, child).await;
        }
        assert_eq!(settled_usage(&owner_state(&reopened).await), 183);
        assert_eq!(
            model.calls().len(),
            calls,
            "cold replay cannot re-run children or report their spend twice"
        );
        assert_no_top_up(&reopened, &children).await;
        drop(recovered);
        reopened.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

#[test]
fn a_resumed_workflow_child_keeps_its_id_and_reports_only_the_new_settled_delta() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "resume-policy").await;
        let model = MockModel::respond(|_| response(10, false));
        let engine = engine(store.clone(), model.clone());
        let (first, resumed) = ("policy-first", "policy-resumed");
        start_owner(&engine, &[first]).await;
        start_run(&engine, INVOCATION, first).await;
        let child = child_ids(&engine).await.remove(0);
        drive(&engine, &child).await;
        settle_run(&engine, first).await;
        assert_eq!(settled_usage(&owner_state(&store).await), 10);
        let agent_id = events(&engine, OWNER_SESSION_ID)
            .await
            .into_iter()
            .find(|event| event.event_type() == "subagent.called")
            .map(|event| {
                serde_json::to_value(event).unwrap()["data"]["agentId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .unwrap();
        control_owner(&engine, "fixture-unregister", first).await;
        control_owner(&engine, "fixture-register", resumed).await;
        start_run_with(&engine, INVOCATION, resumed, json!({"agentId": agent_id})).await;
        drive(&engine, &child).await;
        settle_run(&engine, resumed).await;
        let ids = child_ids(&engine).await;
        assert!(
            ids.iter().all(|id| id == &child),
            "explicit continuation keeps the actual native child"
        );
        assert_eq!(child_usage(&store, &child).await, 20);
        assert_eq!(
            settled_usage(&owner_state(&store).await),
            20,
            "the resumed child's lifetime10 is not recounted as part of delta20"
        );
        assert_eq!(calls_for(&model, first), 1);
        assert_eq!(calls_for(&model, resumed), 1);
        assert_no_numeric_allocator(&owner_state(&store).await);
        assert_no_top_up(&store, &[child]).await;
        settle_run(&engine, resumed).await;
        assert_eq!(settled_usage(&owner_state(&store).await), 20);
        assert_eq!(model.calls().len(), 2);
        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}
