//! Concurrent local children launched by workflows draw on one parent allowance.
//!
//! A real owner session loop serves real `agent()` workflow runs over a SQLite store. Each owner
//! admission is read back from the owner's own committed `dispatchTaskAgentInvocation` steps, and
//! each child's ceiling from the run input it actually started with.

use super::*;

use adam_definitions::context::CancelToken;
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::AgentHandle;
use adam_harness::turn_tag_state::get_turn_usage_state;
use adam_harness::types::SessionLimits;
use adam_model::mock::{MockModelToolCall, MockModelUsage};
use adam_protocol::TaskMetadata;
use adam_protocol::WorkflowToolExecution;
use adam_session::child_session_runtime::ChildSessionRuntime;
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
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use adam_session::session_workflow_tool_run::handle_workflow_tool_run_message;
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_subagents::tools::invoke_agent::invoke_agent;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, BlockingWorkflowToolRun, TaskAgentDispatchContext,
    WorkflowTaskPayload, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    register_workflow_tool_run, remove_blocking_workflow_tool_runs,
};
use adam_workflow::{RunStatus, SqliteStore, StartOptions, Step, WorldStore};
use futures::FutureExt;
use serde_json::json;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

const OWNER: &str = "workflow//tests//collectiveBudgetOwner";
const INVOCATION: &str = "workflow//tests//collectiveBudgetInvocation";
const JOIN: &str = "workflow//tests//collectiveBudgetJoin";
const ALLOWANCE: u64 = 100;
const CHILD_USAGE: u64 = 60;
const MARKER: &str = "COLLECTIVE_BUDGET_20261112:";

// ---------------------------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------------------------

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

/// A background workflow `task` the session owns, executed by `run`.
fn background_run(task: &str, run: &str) -> WorkflowToolRun {
    WorkflowToolRun::Background(BackgroundWorkflowToolRun {
        call_id: format!("{task}:call"),
        tool_name: "budget_workflow".into(),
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
        task: WorkflowTaskPayload::new(
            task,
            TaskMetadata {
                kind: "workflow".into(),
                name: "budget_workflow".into(),
                extra: JsonObject::new(),
            },
            TaskAgentDispatchContext::anonymous(),
        ),
        extra: JsonObject::new(),
    })
}

/// The owner session under a finite input allowance, with its workflow tool runs already
/// registered, as the turn records them before any run can call `agent()`.
fn initial_owner_state(input: &WorkflowJson) -> DurableSessionState {
    let state = owner_session_state();
    let mut durable = read_durable_session(&state).unwrap();
    durable.limits = Some(SessionLimits {
        max_input_tokens_per_session: Some(input["allowance"].as_u64().unwrap_or(ALLOWANCE)),
        ..Default::default()
    });
    let runs = input["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
        .map(blocking_run);
    let background = input["background"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|pair| background_run(pair[0].as_str().unwrap(), pair[1].as_str().unwrap()));
    for run in runs.chain(background) {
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
        // A run that ended releases its children, as the session does for a completed run.
        if payload["kind"] == "fixture-release" {
            let transition = children
                .release_workflow_agent_owner(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    payload["run"].as_str().unwrap_or_default(),
                    false,
                )
                .await
                .map_err(fail)?;
            cursor.apply(&transition).await.map_err(fail)?;
            continue;
        }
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

/// The input-token ceiling a child actually started with.
async fn child_ceiling(store: &SqliteStore, child: &str) -> u64 {
    child_entry(store, child)
        .await
        .limits
        .and_then(|limits| limits.max_input_tokens_per_session)
        .and_then(|limit| limit.value())
        .expect("a child of a capped owner starts with a finite ceiling")
}

async fn child_marker(store: &SqliteStore, child: &str) -> String {
    let Some(UserContent::Text(message)) = child_entry(store, child).await.input.message else {
        panic!("The child entry is missing its scenario message");
    };
    message
        .split(MARKER)
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .expect("the child entry carries its scenario marker")
        .to_string()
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

/// What the parent has committed at `state`: settled usage, every live reservation, and the
/// headroom of any live child that holds no reservation (it could still spend that much).
async fn committed(store: &SqliteStore, state: &DurableSessionState) -> u64 {
    let reservations = state
        .session_state()
        .and_then(|state| state.get("eve.harness.childReservations"))
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    let mut total = settled_usage(state);
    for handle in read_agent_handles(state.session_state()) {
        let AgentHandle::Claimed {
            address,
            operation_id,
            ..
        } = handle
        else {
            continue;
        };
        total += match reservations.get(&operation_id) {
            Some(held) => held["inputTokens"].as_u64().unwrap_or(0),
            None => child_headroom(store, address.session_id()).await,
        };
    }
    total
}

/// What a child could still spend under the ceiling it holds now.
async fn child_headroom(store: &SqliteStore, child: &str) -> u64 {
    let ran = store
        .list_steps(child)
        .await
        .unwrap()
        .iter()
        .any(|step| step.step_name == "turnStep" && step.output.is_some());
    if !ran {
        return child_ceiling(store, child).await;
    }
    child_runtime_ceiling(store, child)
        .await
        .saturating_sub(child_usage(store, child).await)
}

async fn assert_every_admission_within(store: &SqliteStore, allowance: u64) {
    for (index, state) in admissions(store).await.iter().enumerate() {
        let committed = committed(store, state).await;
        assert!(
            committed <= allowance,
            "admission {index}: settled {} plus live reservations and unreserved headroom is \
             {committed} > {allowance}",
            settled_usage(state),
        );
    }
}

async fn assert_every_admission_within_allowance(store: &SqliteStore) {
    assert_every_admission_within(store, ALLOWANCE).await;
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

/// The child's input ceiling in force after its turn, including any owner top-up.
async fn child_runtime_ceiling(store: &SqliteStore, child: &str) -> u64 {
    let state = child_state(store, child).await;
    let durable = read_durable_session(&state).unwrap();
    adam_harness::turn_tag_state::get_session_runtime_usage_limits(
        &adam_harness::types::HarnessSession {
            state: durable.state,
            limits: durable.limits,
            ..Default::default()
        },
    )
    .input_tokens
    .expect("a funded child has a finite ceiling")
}

fn reserved_input(state: &DurableSessionState) -> u64 {
    state
        .session_state()
        .and_then(|state| state.get("eve.harness.childReservations"))
        .and_then(JsonValue::as_object)
        .map(|reservations| {
            reservations
                .values()
                .filter_map(|held| held["inputTokens"].as_u64())
                .sum()
        })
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

fn marker_of(
    request: &adam_model::mock::MockModelRequest,
) -> Result<String, adam_definitions::BoxError> {
    let message = request
        .last_user_message
        .as_deref()
        .ok_or("Budget fixture model admission has no caller message.")?;
    message
        .split(MARKER)
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .map(str::to_string)
        .ok_or_else(|| "Budget fixture model admission has no scenario marker.".into())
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

async fn session_failed_codes(engine: &Arc<Engine>, session: &str) -> Vec<String> {
    events(engine, session)
        .await
        .into_iter()
        .filter(|event| event.event_type() == "session.failed")
        .filter_map(|event| {
            serde_json::to_value(event).unwrap()["data"]["code"]
                .as_str()
                .map(str::to_string)
        })
        .collect()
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
    let (outcome, cleanup_failures) = runtime.block_on(async {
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
    });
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
    install_bundle();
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

// ---------------------------------------------------------------------------------------------
// (a) The original overspend
// ---------------------------------------------------------------------------------------------

/// Allowance 100. A settled child spent 10; then two independent requests arrive while the
/// first is still in its provider call across a SQLite reopen, and each spends a fixed 60. The
/// second request is admitted against the first one's reservation, not the settled usage alone.
/// A one-call overrun past a ceiling stays visible actual usage: 130 is two one-call overruns.
#[test]
fn an_independent_second_request_is_admitted_against_the_first_reservation() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "overspend").await;
        let database = directory.join("workflow.sqlite");
        let (settled, first, second) = ("budget-settled", "budget-a", "budget-b");
        let first_admitted = Arc::new(tokio::sync::Notify::new());
        let first_release = Arc::new(tokio::sync::Notify::new());
        let model = MockModel::respond_async({
            let first_admitted = first_admitted.clone();
            let first_release = first_release.clone();
            move |request| {
                let first_admitted = first_admitted.clone();
                let first_release = first_release.clone();
                Box::pin(async move {
                    let marker = marker_of(&request)?;
                    if marker == first {
                        first_admitted.notify_one();
                        first_release.notified().await;
                    }
                    Ok(response(
                        if marker == settled { 10 } else { CHILD_USAGE },
                        false,
                    ))
                })
            }
        });
        let engine_1 = engine(store.clone(), model.clone());
        start_owner(&engine_1, &[settled, first, second]).await;
        start_run(&engine_1, INVOCATION, settled).await;
        let settled_child = child_ids(&engine_1).await.remove(0);
        drive(&engine_1, &settled_child).await;
        settle_run(&engine_1, settled).await;
        assert_eq!(settled_usage(&owner_state(&store).await), 10);

        start_run(&engine_1, INVOCATION, first).await;
        let first_child = child_ids(&engine_1).await.pop().unwrap();
        drop(engine_1);
        store.pool().close().await;
        drop(store);

        let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
        stores.lock().unwrap().push(reopened.clone());
        let recovered = engine(reopened.clone(), model.clone());
        drive(&recovered, OWNER_SESSION_ID).await;
        let mut first_task = tokio::task::JoinSet::new();
        first_task.spawn({
            let recovered = recovered.clone();
            let first_child = first_child.clone();
            async move { recovered.drive(&first_child).await }
        });
        first_admitted.notified().await;

        start_run(&recovered, INVOCATION, second).await;
        let second_child = child_ids(&recovered).await.pop().unwrap();
        assert_ne!(second_child, first_child);
        let first_ceiling = child_ceiling(&reopened, &first_child).await;
        let second_ceiling = child_ceiling(&reopened, &second_child).await;
        assert!(
            second_ceiling <= 22,
            "the second request is admitted after the first one's {first_ceiling} reservation, \
             not on settled usage alone: it got {second_ceiling}, not at most 22",
        );
        assert_every_admission_within_allowance(&reopened).await;

        drive(&recovered, &second_child).await;
        first_release.notify_one();
        first_task
            .join_next()
            .await
            .unwrap()
            .expect("the first child runtime task must not panic")
            .expect("the first child runtime must complete its provider call");
        settle_run(&recovered, second).await;
        settle_run(&recovered, first).await;

        for (run, child) in [(first, &first_child), (second, &second_child)] {
            assert_eq!(
                reopened.get_run(run).await.unwrap().status,
                RunStatus::Completed,
                "{run} completes"
            );
            assert_eq!(
                calls_for(&model, run),
                1,
                "{run} makes no model call once its usage reached its ceiling"
            );
            assert_eq!(child_usage(&reopened, child).await, CHILD_USAGE);
        }
        let parent = owner_state(&reopened).await;
        assert_eq!(
            settled_usage(&parent),
            10 + 2 * CHILD_USAGE,
            "each one-call overrun is visible actual usage, recorded once"
        );
        assert_eq!(reserved_input(&parent), 0, "settled children hold nothing");

        // A duplicate delivery of an accepted settlement changes nothing.
        let steps = reopened.list_steps(OWNER_SESSION_ID).await.unwrap();
        let settlement = steps
            .iter()
            .rev()
            .find(|step| step.step_name == "settleTaskAgentInvocation")
            .expect("the settlement was committed");
        let mut message = settlement.input["message"].clone();
        message["kind"] = json!("request");
        recovered
            .resume_hook(&owner_inbox(), message)
            .await
            .unwrap();
        drive(&recovered, OWNER_SESSION_ID).await;
        let replayed = owner_state(&reopened).await;
        assert_eq!(settled_usage(&replayed), 10 + 2 * CHILD_USAGE);
        assert_eq!(reserved_input(&replayed), 0);

        drop(recovered);
        reopened.pool().close().await;
        drop(reopened);
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// (b) Parallel `join_all` under a blocking owner
// ---------------------------------------------------------------------------------------------

#[test]
fn a_blocking_owner_starts_every_parallel_agent_call_within_its_allowance() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "join").await;
        let run = "budget-join";
        let model =
            MockModel::respond_async(|_request| Box::pin(async move { Ok(response(5, false)) }));
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[run]).await;
        start_run(&engine, JOIN, run).await;
        let children = child_ids(&engine).await;
        assert_eq!(children.len(), 3, "every parallel call reached a child");
        assert_every_admission_within_allowance(&store).await;
        for child in &children {
            assert!(
                child_ceiling(&store, child).await > 0,
                "{} was started with an allowance",
                child_marker(&store, child).await
            );
            drive(&engine, child).await;
        }
        settle_run(&engine, run).await;
        let finished = store.get_run(run).await.unwrap();
        assert_eq!(
            finished.status,
            RunStatus::Completed,
            "no call was refused: {:?}",
            finished.error
        );
        assert_eq!(
            finished.output,
            Some(json!([
                "draft complete",
                "draft complete",
                "draft complete"
            ]))
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), 15);
        assert_eq!(reserved_input(&parent), 0);

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// (c) One top-up takes a lone long child to the full remainder
// ---------------------------------------------------------------------------------------------

#[test]
fn a_lone_long_child_tops_up_once_to_three_quarters_of_the_remainder() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "top-up").await;
        let run = "budget-long";
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(if request.tool_results.is_empty() {
                    response(CHILD_USAGE, true)
                } else {
                    response(10, false)
                })
            })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[run]).await;
        start_run(&engine, INVOCATION, run).await;
        let child = child_ids(&engine).await.remove(0);
        assert_eq!(
            child_ceiling(&store, &child).await,
            ALLOWANCE / 2,
            "a lone child starts on half, holding the rest back for a sibling"
        );

        // The first call overruns the half; the child asks its owner instead of calling again.
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, run), 1);
        drive(&engine, OWNER_SESSION_ID).await;
        let owner_steps = store.list_steps(OWNER_SESSION_ID).await.unwrap();
        let top_ups: Vec<&Step> = owner_steps
            .iter()
            .filter(|step| step.step_name == "topUpTaskAgentInvocation")
            .collect();
        assert_eq!(top_ups.len(), 1, "the child asked exactly once");
        let answered = transition_state(top_ups[0]).expect("the owner committed its top-up");
        assert_eq!(
            reserved_input(&answered),
            ALLOWANCE * 3 / 4,
            "the top-up is half the unreserved quota; the parent keeps its held-back quarter"
        );

        // A duplicate of the owner's answer reaches the child before it resumes.
        let duplicate = json!({
            "kind": "runtime-action-result",
            "results": [{
                "kind": "tool-result", "callId": run, "toolName": "allowance-top-up",
                "output": { "granted": { "inputTokens": ALLOWANCE / 4 } },
            }],
        });
        resume_session_inbox(&engine, &SessionAddress::session(&child), duplicate)
            .await
            .unwrap();
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, run), 2, "the granted child continued");
        assert_eq!(
            child_runtime_ceiling(&store, &child).await,
            ALLOWANCE * 3 / 4,
            "one top-up raised the ceiling from a half to three quarters; the duplicate added nothing"
        );

        // A duplicate request is answered with zero and reserves nothing more.
        let repeated = top_ups[0].input["request"].clone();
        engine.resume_hook(&owner_inbox(), repeated).await.unwrap();
        drive(&engine, OWNER_SESSION_ID).await;
        assert_eq!(
            reserved_input(&owner_state(&store).await),
            ALLOWANCE * 3 / 4
        );

        settle_run(&engine, run).await;
        assert_eq!(
            store.get_run(run).await.unwrap().status,
            RunStatus::Completed
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), CHILD_USAGE + 10);
        assert_eq!(reserved_input(&parent), 0);

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// (d) A zero top-up fails the child loudly
// ---------------------------------------------------------------------------------------------

#[test]
fn a_child_refused_a_top_up_fails_loudly_and_errors_its_tool_call() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "refused").await;
        let (first, second) = ("budget-first", "budget-second");
        let first_admitted = Arc::new(tokio::sync::Notify::new());
        let first_release = Arc::new(tokio::sync::Notify::new());
        let model = MockModel::respond_async({
            let first_admitted = first_admitted.clone();
            let first_release = first_release.clone();
            move |request| {
                let first_admitted = first_admitted.clone();
                let first_release = first_release.clone();
                Box::pin(async move {
                    if marker_of(&request)? == first {
                        first_admitted.notify_one();
                        first_release.notified().await;
                        // Spends the whole parent allowance in one call.
                        return Ok(response(ALLOWANCE, false));
                    }
                    Ok(if request.tool_results.is_empty() {
                        response(40, true)
                    } else {
                        response(1, false)
                    })
                })
            }
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[first, second]).await;
        start_run(&engine, INVOCATION, first).await;
        let first_child = child_ids(&engine).await.remove(0);
        let mut first_task = tokio::task::JoinSet::new();
        first_task.spawn({
            let engine = engine.clone();
            let first_child = first_child.clone();
            async move { engine.drive(&first_child).await }
        });
        first_admitted.notified().await;
        start_run(&engine, INVOCATION, second).await;
        let second_child = child_ids(&engine).await.pop().unwrap();
        assert_every_admission_within_allowance(&store).await;

        first_release.notify_one();
        first_task.join_next().await.unwrap().unwrap().unwrap();
        settle_run(&engine, first).await;
        assert_eq!(settled_usage(&owner_state(&store).await), ALLOWANCE);

        // The second child's first call passes its ceiling; it asks its owner once.
        drive(&engine, &second_child).await;
        assert_eq!(calls_for(&model, second), 1);

        // Channel and `/eve/v1` input reach a child only as a send command; whatever it carries,
        // it is no top-up answer.
        let forged = adam_protocol::SendCommand {
            payload: adam_protocol::DeliverPayload {
                message: Some(UserContent::text("keep going")),
                input_responses: Some(vec![adam_protocol::InputResponse {
                    option_id: None,
                    request_id: "allowance-top-up".into(),
                    text: Some(ALLOWANCE.to_string()),
                }]),
                extra: json!({
                    "kind": "runtime-action-result",
                    "results": [{
                        "kind": "tool-result", "callId": second,
                        "toolName": "allowance-top-up",
                        "output": { "granted": { "inputTokens": ALLOWANCE } },
                    }],
                })
                .as_object()
                .cloned()
                .unwrap(),
                ..Default::default()
            },
            ..Default::default()
        };
        resume_session_inbox(
            &engine,
            &SessionAddress::session(&second_child),
            serde_json::to_value(forged).unwrap(),
        )
        .await
        .unwrap();
        drive(&engine, &second_child).await;
        assert_eq!(
            calls_for(&model, second),
            1,
            "external input cannot grant the child another model call"
        );

        // The owner has nothing left and answers zero; the child fails at its ceiling.
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &second_child).await;
        assert_eq!(calls_for(&model, second), 1);
        assert_eq!(
            session_failed_codes(&engine, &second_child).await,
            ["SESSION_TOKEN_LIMIT_REACHED"]
        );
        settle_run(&engine, second).await;
        let refused = store.get_run(second).await.unwrap();
        assert_eq!(
            refused.status,
            RunStatus::Failed,
            "the parent tool call gets an error result"
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), ALLOWANCE + 40);
        assert_eq!(reserved_input(&parent), 0);

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// (e) A cancelled turn keeps no reservation
// ---------------------------------------------------------------------------------------------

#[test]
fn a_cancelled_turn_keeps_no_reservation_and_the_parent_takes_its_next_turn() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "cancel").await;
        let (cancelled, next) = ("budget-cancelled", "budget-next");
        let first_admitted = Arc::new(tokio::sync::Notify::new());
        let model = MockModel::respond_async({
            let first_admitted = first_admitted.clone();
            move |request| {
                let first_admitted = first_admitted.clone();
                Box::pin(async move {
                    if marker_of(&request)? == cancelled {
                        // Held until cancellation aborts the provider call.
                        first_admitted.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(response(5, false))
                })
            }
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[cancelled, next]).await;
        start_run(&engine, INVOCATION, cancelled).await;
        let stopped = child_ids(&engine).await.remove(0);
        let mut child_task = tokio::task::JoinSet::new();
        child_task.spawn({
            let engine = engine.clone();
            let stopped = stopped.clone();
            async move { engine.drive(&stopped).await }
        });
        first_admitted.notified().await;

        // The parent turn is cancelled: its blocking run settles cancelled at the owner, which
        // cancels and abandons the children that run still owns.
        let outcome = json!({
            "kind": "outcome",
            "from": run_ref(cancelled),
            "result": { "status": "cancelled", "reason": "The turn was cancelled." },
        });
        engine.resume_hook(&owner_inbox(), outcome).await.unwrap();
        drive(&engine, OWNER_SESSION_ID).await;
        child_task
            .join_next()
            .await
            .unwrap()
            .expect("the cancelled child runtime task must not panic")
            .expect("the cancelled child runtime must settle its cancellation");

        let parent = owner_state(&store).await;
        let durable = read_durable_session(&parent).unwrap();
        let session = adam_harness::types::HarnessSession {
            state: durable.state,
            limits: durable.limits,
            ..Default::default()
        };
        assert_eq!(
            adam_harness::turn_tag_state::get_session_remaining_usage_quota(&session).input_tokens,
            Some(ALLOWANCE),
            "the cancelled child's reservation no longer counts"
        );
        assert!(
            adam_harness::turn_tag_state::get_session_usage_limit_violation(&session).is_none(),
            "the parent's next user turn is not held"
        );

        // The next request is funded from the full remainder.
        start_run(&engine, INVOCATION, next).await;
        let funded = child_ids(&engine).await.pop().unwrap();
        assert_eq!(
            child_ceiling(&store, &funded).await,
            ALLOWANCE / 3,
            "the next child's share ignores the cancelled reservation"
        );
        drive(&engine, &funded).await;
        settle_run(&engine, next).await;
        assert_eq!(
            store.get_run(next).await.unwrap().status,
            RunStatus::Completed
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// The top-up keeps the parent's share
// ---------------------------------------------------------------------------------------------

/// A lone child of a background workflow tops up while its parent keeps taking turns. The
/// top-up uses the admission divisor, so the parent's own limit gate still has quota left.
#[test]
fn a_background_child_top_up_leaves_the_parent_unreserved_quota() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "background").await;
        let (task, run) = ("budget-task", "budget-background");
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(if request.tool_results.is_empty() {
                    response(CHILD_USAGE, true)
                } else {
                    response(10, false)
                })
            })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner_with(&engine, json!({ "background": [[task, run]] })).await;
        start_run_with(&engine, INVOCATION, run, json!({ "task": task })).await;
        let child = child_ids(&engine).await.remove(0);
        assert_eq!(child_ceiling(&store, &child).await, ALLOWANCE / 2);
        drive(&engine, &child).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, run), 2, "the topped-up child continued");

        // The child is still live: its reservation counts, and the parent's next turn is not held.
        let parent = owner_state(&store).await;
        let durable = read_durable_session(&parent).unwrap();
        let session = adam_harness::types::HarnessSession {
            state: durable.state,
            limits: durable.limits,
            ..Default::default()
        };
        assert_eq!(reserved_input(&parent), ALLOWANCE * 3 / 4);
        assert_eq!(
            adam_harness::turn_tag_state::get_session_remaining_usage_quota(&session).input_tokens,
            Some(ALLOWANCE / 4),
            "the parent keeps its held-back quarter"
        );
        assert!(
            adam_harness::turn_tag_state::get_session_usage_limit_violation(&session).is_none(),
            "the parent's own limit gate neither prompts nor fails it"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A wide `join_all` gets roughly equal shares
// ---------------------------------------------------------------------------------------------

/// Ten parallel `agent()` calls of one blocking run under a cap where each child needs a twelfth
/// of it. Calls the run already sent count in every admission's divisor, so the shares stay
/// roughly equal instead of halving per call.
#[test]
fn a_wide_join_all_shares_the_cap_evenly() {
    run_bounded(|stores| async move {
        const CAP: u64 = 1200;
        let (directory, store) = open_store(&stores, "wide-join").await;
        let run = "budget-wide";
        let model = MockModel::respond_async(|_request| {
            Box::pin(async move { Ok(response(CAP / 12, false)) })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner_with(&engine, json!({ "runs": [run], "allowance": CAP })).await;
        start_run_with(&engine, JOIN, run, json!({ "calls": 10 })).await;
        let children = child_ids(&engine).await;
        assert_eq!(children.len(), 10, "every parallel call reached a child");
        assert_every_admission_within(&store, CAP).await;
        for child in &children {
            let ceiling = child_ceiling(&store, child).await;
            assert!(
                ceiling >= CAP / 12,
                "{} started with {ceiling}, less than the {} it needs",
                child_marker(&store, child).await,
                CAP / 12,
            );
            drive(&engine, child).await;
            assert!(
                session_failed_codes(&engine, child).await.is_empty(),
                "no child fails at its ceiling"
            );
        }
        settle_run(&engine, run).await;
        let finished = store.get_run(run).await.unwrap();
        assert_eq!(
            finished.status,
            RunStatus::Completed,
            "no call was refused: {:?}",
            finished.error
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), 10 * (CAP / 12));
        assert_eq!(reserved_input(&parent), 0);

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A resumed child holds a reservation
// ---------------------------------------------------------------------------------------------

/// Allowance 100: A starts on 50, spends 10 and parks; B starts on 45; a later workflow resumes
/// A; then C starts. Without a reservation for the resumed A, its 40 of headroom and C's share
/// committed 10 + 45 + 40 + 22 = 117.
#[test]
fn a_resumed_child_is_reserved_within_the_allowance() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "resume").await;
        let (first, second, resumed, third) = ("budget-a1", "budget-b", "budget-a2", "budget-c");
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(response(10, false))
            })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[first]).await;
        start_run(&engine, INVOCATION, first).await;
        let parked = child_ids(&engine).await.remove(0);
        drive(&engine, &parked).await;
        settle_run(&engine, first).await;
        control_owner(&engine, "fixture-unregister", first).await;
        let agent_id = events(&engine, OWNER_SESSION_ID)
            .await
            .into_iter()
            .find(|event| event.event_type() == "subagent.called")
            .map(|event| serde_json::to_value(event).unwrap()["data"]["agentId"].clone())
            .and_then(|id| id.as_str().map(str::to_string))
            .expect("the first child has an agent id");

        // B is admitted but not driven, so its reservation stays live.
        control_owner(&engine, "fixture-register", second).await;
        start_run(&engine, INVOCATION, second).await;
        control_owner(&engine, "fixture-register", resumed).await;
        start_run_with(&engine, INVOCATION, resumed, json!({ "agentId": agent_id })).await;
        control_owner(&engine, "fixture-register", third).await;
        start_run(&engine, INVOCATION, third).await;
        let mut children = child_ids(&engine).await;
        children.dedup();
        children.sort();
        children.dedup();
        assert_eq!(children.len(), 3, "A resumed in place");
        assert_every_admission_within_allowance(&store).await;

        // The resumed child is funded with exactly its reserved share before any model call:
        // (100 - 10 - 45) / 2.
        let before = child_usage(&store, &parked).await;
        drive(&engine, &parked).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &parked).await;
        assert_eq!(calls_for(&model, resumed), 1, "the funded child continued");
        assert_eq!(
            child_runtime_ceiling(&store, &parked).await - before,
            22,
            "the resumed child spends only its reserved share"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A claim-less send keeps the ordinary limit behavior
// ---------------------------------------------------------------------------------------------

/// A workflow-started child is later sent a turn by a direct caller, with no claim at its owner.
/// The owner answers that nothing funds that invocation, so at its ceiling the child parks on the
/// ordinary session-limit continuation instead of failing.
#[test]
fn an_unroutable_continuation_keeps_the_ordinary_limit_behavior() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "unroutable").await;
        let run = "budget-direct";
        REPLY_PAYLOADS.lock().unwrap().clear();
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(response(CHILD_USAGE, false))
            })
        });
        let engine = engine(store.clone(), model.clone());
        engine
            .start(
                RUN_REPLY_COLLECTOR_WORKFLOW,
                JsonValue::Null,
                Default::default(),
            )
            .await
            .unwrap();
        start_owner(&engine, &[run]).await;
        start_run(&engine, INVOCATION, run).await;
        let child = child_ids(&engine).await.remove(0);
        drive(&engine, &child).await;
        settle_run(&engine, run).await;
        assert!(child_usage(&store, &child).await >= child_ceiling(&store, &child).await);

        // A direct caller continues the parked child past its ceiling.
        let direct = adam_protocol::SendCommand {
            caller: Some(adam_protocol::TurnCaller {
                activity_observer: None,
                call_id: "direct-call".into(),
                subagent_name: AGENT_TOOL_NAME.into(),
                task_id: None,
                reply_to: adam_protocol::TurnReplyTo::Hook {
                    token: REPLY_HOOK_TOKEN.into(),
                },
            }),
            payload: adam_protocol::DeliverPayload {
                message: Some(UserContent::text(format!("{MARKER}{run} continue"))),
                ..Default::default()
            },
            ..Default::default()
        };
        resume_session_inbox(
            &engine,
            &SessionAddress::session(&child),
            serde_json::to_value(direct).unwrap(),
        )
        .await
        .unwrap();
        drive(&engine, &child).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &child).await;
        assert!(
            session_failed_codes(&engine, &child).await.is_empty(),
            "the child is not hard-failed"
        );
        assert!(
            events(&engine, &child)
                .await
                .iter()
                .any(|event| event.event_type() == "input.requested"),
            "the child parks on the ordinary session-limit continuation"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A child whose run released it still fails at its ceiling
// ---------------------------------------------------------------------------------------------

/// The workflow run ends while its funded child is still running, so the owner releases the
/// child's handle. At its ceiling the child gets no top-up from the released handle, and it
/// fails instead of asking the person to continue.
#[test]
fn a_released_child_fails_at_its_ceiling_without_a_continuation_prompt() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "released").await;
        let run = "budget-released";
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(response(CHILD_USAGE, true))
            })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[run]).await;
        start_run(&engine, INVOCATION, run).await;
        let child = child_ids(&engine).await.remove(0);
        control_owner(&engine, "fixture-release", run).await;

        drive(&engine, &child).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, run), 1);
        assert_eq!(
            session_failed_codes(&engine, &child).await,
            ["SESSION_TOKEN_LIMIT_REACHED"]
        );
        assert!(
            !events(&engine, &child)
                .await
                .iter()
                .any(|event| event.event_type() == "input.requested"),
            "the child does not ask the person to continue"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A resumed child keeps its ceiling top-up
// ---------------------------------------------------------------------------------------------

/// The agent id of the first child the owner started.
async fn first_agent_id(engine: &Arc<Engine>) -> String {
    events(engine, OWNER_SESSION_ID)
        .await
        .into_iter()
        .find(|event| event.event_type() == "subagent.called")
        .and_then(|event| {
            serde_json::to_value(event).unwrap()["data"]["agentId"]
                .as_str()
                .map(str::to_string)
        })
        .expect("the first child has an agent id")
}

/// Starts a lone child that spends 10 and parks, then forgets its run.
async fn park_first_child(engine: &Arc<Engine>, run: &str) -> String {
    start_owner(engine, &[run]).await;
    start_run(engine, INVOCATION, run).await;
    let child = child_ids(engine).await.remove(0);
    drive(engine, &child).await;
    settle_run(engine, run).await;
    control_owner(engine, "fixture-unregister", run).await;
    child
}

/// A lone child resumed by a later workflow starts on its resume share and, at its next ceiling,
/// still gets exactly one top-up.
#[test]
fn a_resumed_lone_child_still_tops_up_once_at_its_ceiling() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "resume-top-up").await;
        let (first, resumed) = ("budget-r1", "budget-r2");
        let model = MockModel::respond_async(move |request| {
            Box::pin(async move {
                if marker_of(&request)? == first {
                    return Ok(response(10, false));
                }
                Ok(if request.tool_results.is_empty() {
                    response(CHILD_USAGE, true)
                } else {
                    response(5, false)
                })
            })
        });
        let engine = engine(store.clone(), model.clone());
        let child = park_first_child(&engine, first).await;
        let agent_id = first_agent_id(&engine).await;
        control_owner(&engine, "fixture-register", resumed).await;
        start_run_with(&engine, INVOCATION, resumed, json!({ "agentId": agent_id })).await;
        for _ in 0..3 {
            drive(&engine, &child).await;
            drive(&engine, OWNER_SESSION_ID).await;
        }
        assert!(session_failed_codes(&engine, &child).await.is_empty());
        assert_eq!(
            calls_for(&model, resumed),
            2,
            "the child continued past its second ceiling"
        );
        let answers = store
            .list_steps(OWNER_SESSION_ID)
            .await
            .unwrap()
            .iter()
            .filter(|step| step.step_name == "topUpTaskAgentInvocation")
            .count();
        assert_eq!(
            answers, 2,
            "the resume share, then exactly one ceiling top-up"
        );
        // 10 spent, a resume share of (100 - 10) / 2, then a top-up of (100 - 10 - 45) / 2.
        assert_eq!(child_runtime_ceiling(&store, &child).await, 10 + 45 + 22);

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A resume whose run released the child before its first turn still fails loudly
// ---------------------------------------------------------------------------------------------

/// A workflow resumes a parked child, and its run ends before the child's first turn, so the
/// owner releases the handle. The call was funded, so the child's first request is answered with
/// zero: it fails instead of running on its old ceiling and asking the person to continue.
#[test]
fn a_resume_released_before_its_first_turn_fails_without_a_continuation_prompt() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "resume-released").await;
        let (first, resumed) = ("budget-rr1", "budget-rr2");
        let model = MockModel::respond_async(move |request| {
            Box::pin(async move {
                if marker_of(&request)? == first {
                    return Ok(response(10, false));
                }
                Ok(response(CHILD_USAGE, true))
            })
        });
        let engine = engine(store.clone(), model.clone());
        let child = park_first_child(&engine, first).await;
        let agent_id = first_agent_id(&engine).await;
        control_owner(&engine, "fixture-register", resumed).await;
        start_run_with(&engine, INVOCATION, resumed, json!({ "agentId": agent_id })).await;
        control_owner(&engine, "fixture-release", resumed).await;

        for _ in 0..3 {
            drive(&engine, &child).await;
            drive(&engine, OWNER_SESSION_ID).await;
        }
        assert_eq!(
            calls_for(&model, resumed),
            0,
            "the released resume ran no model call"
        );
        assert_eq!(
            session_failed_codes(&engine, &child).await,
            ["SESSION_TOKEN_LIMIT_REACHED"]
        );
        assert!(
            !events(&engine, &child)
                .await
                .iter()
                .any(|event| event.event_type() == "input.requested"),
            "the child does not ask the person to continue"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A workflow resume after a direct continuation is still funded
// ---------------------------------------------------------------------------------------------

/// A direct caller continues the child (unfunded by the owner), then a workflow resumes it while a
/// sibling starts. The workflow resume is funded with exactly its reserved share, not the old
/// unreserved headroom, so the parent stays within its allowance.
#[test]
fn a_workflow_resume_after_a_direct_continuation_stays_within_the_allowance() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "direct-then-resume").await;
        let (first, resumed, sibling) = ("budget-d1", "budget-d2", "budget-d3");
        REPLY_PAYLOADS.lock().unwrap().clear();
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(response(10, false))
            })
        });
        let engine = engine(store.clone(), model.clone());
        engine
            .start(
                RUN_REPLY_COLLECTOR_WORKFLOW,
                JsonValue::Null,
                Default::default(),
            )
            .await
            .unwrap();
        let child = park_first_child(&engine, first).await;
        let agent_id = first_agent_id(&engine).await;

        let direct = adam_protocol::SendCommand {
            caller: Some(adam_protocol::TurnCaller {
                activity_observer: None,
                call_id: "direct-call".into(),
                subagent_name: AGENT_TOOL_NAME.into(),
                task_id: None,
                reply_to: adam_protocol::TurnReplyTo::Hook {
                    token: REPLY_HOOK_TOKEN.into(),
                },
            }),
            payload: adam_protocol::DeliverPayload {
                message: Some(UserContent::text(format!("{MARKER}{first} continue"))),
                ..Default::default()
            },
            ..Default::default()
        };
        resume_session_inbox(
            &engine,
            &SessionAddress::session(&child),
            serde_json::to_value(direct).unwrap(),
        )
        .await
        .unwrap();
        drive(&engine, &child).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, first), 2, "the direct continuation ran");

        control_owner(&engine, "fixture-register", resumed).await;
        start_run_with(&engine, INVOCATION, resumed, json!({ "agentId": agent_id })).await;
        control_owner(&engine, "fixture-register", sibling).await;
        start_run(&engine, INVOCATION, sibling).await;
        assert_every_admission_within_allowance(&store).await;

        let before = child_usage(&store, &child).await;
        for _ in 0..2 {
            drive(&engine, &child).await;
            drive(&engine, OWNER_SESSION_ID).await;
        }
        assert_eq!(calls_for(&model, resumed), 1);
        assert_eq!(
            child_runtime_ceiling(&store, &child).await - before,
            45,
            "the workflow resume spends only its reserved (100 - 10) / 2"
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}

// ---------------------------------------------------------------------------------------------
// A top-up request is checked against the child that holds the call
// ---------------------------------------------------------------------------------------------

/// Asks the owner for the top-up of `call` on behalf of `child_session`.
async fn request_top_up(engine: &Arc<Engine>, call: &str, child_session: &str) {
    let request = adam_session::allowance_top_up::top_up_request(call, child_session);
    engine.resume_hook(&owner_inbox(), request).await.unwrap();
    drive(engine, OWNER_SESSION_ID).await;
}

/// A request that names another child's session for a call gets no grant, and the child that
/// holds the call still gets its one top-up at its ceiling.
#[test]
fn a_top_up_request_for_another_childs_call_leaves_that_childs_top_up() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "misaddressed").await;
        let (first, second) = ("budget-m1", "budget-m2");
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(if request.tool_results.is_empty() {
                    response(40, true)
                } else {
                    response(5, false)
                })
            })
        });
        let engine = engine(store.clone(), model.clone());
        start_owner(&engine, &[first, second]).await;
        start_run(&engine, INVOCATION, first).await;
        start_run(&engine, INVOCATION, second).await;
        let children = child_ids(&engine).await;
        let (holder, other) = (children[0].clone(), children[1].clone());
        let admitted = reserved_input(&owner_state(&store).await);

        request_top_up(&engine, first, &other).await;
        assert_eq!(
            reserved_input(&owner_state(&store).await),
            admitted,
            "a request from a session that does not hold the call reserves no grant"
        );

        // The holder passes its ceiling, asks once, and continues on its top-up.
        drive(&engine, &holder).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, &holder).await;
        assert!(session_failed_codes(&engine, &holder).await.is_empty());
        assert_eq!(
            calls_for(&model, first),
            2,
            "the holder continued past its ceiling"
        );
        assert!(
            child_runtime_ceiling(&store, &holder).await > child_ceiling(&store, &holder).await
        );

        drop(engine);
        store.pool().close().await;
        std::fs::remove_dir_all(directory).unwrap();
    });
}
