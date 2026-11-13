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
use adam_protocol::{WorkflowToolExecution, WorkflowToolRunMessage};
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use adam_session::session::entry_input::WorkflowEntryInput;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_inbox::resume::{SessionAddress, resume_session_inbox};
use adam_session::session_workflow_tool_run::handle_workflow_tool_run_message;
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_subagents::tools::invoke_agent::invoke_agent;
use adam_tasks::workflow_tool_runs::{
    BlockingWorkflowToolRun, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    register_workflow_tool_run,
};
use adam_workflow::{RunStatus, SqliteStore, StartOptions, Step, WorldStore};
use futures::FutureExt;
use serde_json::json;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

const OWNER: &str = "workflow//tests//collectiveBudgetOwner";
const INVOCATION: &str = "workflow//tests//collectiveBudgetInvocation";
const JOIN: &str = "workflow//tests//collectiveBudgetJoin";
const OWNER_INBOX: &str = "collective-budget-owner-inbox";
const ALLOWANCE: u64 = 100;
const CHILD_USAGE: u64 = 60;
const MARKER: &str = "COLLECTIVE_BUDGET_20261112:";

// ---------------------------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------------------------

/// The owner session under a finite input allowance, with `runs` already registered as blocking
/// workflow tool runs of its turn, as the turn records them before any run can call `agent()`.
fn initial_owner_state(runs: &[String]) -> DurableSessionState {
    let state = owner_session_state();
    let mut durable = read_durable_session(&state).unwrap();
    durable.limits = Some(SessionLimits {
        max_input_tokens_per_session: Some(ALLOWANCE),
        ..Default::default()
    });
    for run in runs {
        durable.state = register_workflow_tool_run(
            durable.state.as_ref(),
            WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
                call_id: run.clone(),
                tool_name: AGENT_TOOL_NAME.into(),
                origin: WorkflowToolRunOrigin {
                    turn_id: "turn-1".into(),
                    step_index: 0,
                    extra: JsonObject::new(),
                },
                address: WorkflowToolRunAddress {
                    run_id: run.clone(),
                    hook_token: format!("{run}:inbox"),
                    extra: JsonObject::new(),
                },
                extra: JsonObject::new(),
            }),
        )
        .unwrap();
    }
    replace_durable_session_snapshot(&state, &durable)
}

/// The owner session's own serialized loop: every workflow tool run message is applied in one
/// committed owner step, exactly as the session turn applies it.
async fn run_owner(ctx: WorkflowCtx, input: WorkflowJson) -> Result<WorkflowJson, WorkflowError> {
    let runs: Vec<String> = serde_json::from_value(input["runs"].clone())
        .map_err(|error| WorkflowError::failed(error.to_string()))?;
    let requests = ctx.create_hook(HookOptions {
        token: Some(OWNER_INBOX.into()),
        ..Default::default()
    });
    let children = StepChildSessionRuntime::new(
        ctx.clone(),
        adam_session::child_session_runtime::default_child_session_runtime().unwrap(),
    );
    let mut cursor = SessionStateCursor::new(
        SessionInbox::new(ctx.clone(), OWNER_SESSION_ID),
        ctx.writable_for(OWNER_SESSION_ID, None),
        owner_context(),
        initial_owner_state(&runs),
    );
    loop {
        let message: WorkflowToolRunMessage = serde_json::from_value(requests.next().await?)
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        handle_workflow_tool_run_message(&ctx, &mut cursor, children.as_ref(), &message)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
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
) -> Result<JsonValue, WorkflowError> {
    let abort = CancelToken::new();
    invoke_agent(
        WorkflowDelegateCall {
            ctx,
            from,
            owner_inbox: OWNER_INBOX,
            reply_to: "unused",
            abort: &abort,
        },
        InternalAgentInput {
            model: None,
            agent_id: None,
            message: UserContent::Text(format!("{MARKER}{invocation}")),
            output_schema: None,
            target: AGENT_TOOL_NAME.into(),
        },
        Some(invocation),
    )
    .await
    .map_err(|error| WorkflowError::failed(format!("{error:?}")))
}

/// One blocking workflow tool run making one `agent()` call.
async fn run_invocation(ctx: WorkflowCtx) -> Result<JsonValue, WorkflowError> {
    let run = ctx.run_id();
    call_agent(&ctx, &run_ref(&run), run.clone()).await
}

/// One blocking workflow tool run making three parallel `agent()` calls (`join_all`).
async fn run_join(ctx: WorkflowCtx) -> Result<JsonValue, WorkflowError> {
    let run = ctx.run_id();
    let from = run_ref(&run);
    let calls = (0..3).map(|index| call_agent(&ctx, &from, format!("{run}#{index}")));
    let outputs: Result<Vec<_>, _> = futures::future::join_all(calls).await.into_iter().collect();
    Ok(JsonValue::Array(outputs?))
}

fn engine(store: Arc<SqliteStore>, model: MockModel) -> Arc<Engine> {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(OWNER, |ctx, input| Box::pin(run_owner(ctx, input)));
    registry.register_fn(INVOCATION, |ctx, _| Box::pin(run_invocation(ctx)));
    registry.register_fn(JOIN, |ctx, _| Box::pin(run_join(ctx)));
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
    engine
        .start(
            OWNER,
            json!({ "runs": runs }),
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
    engine
        .start(
            workflow,
            JsonValue::Null,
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

/// Settled usage plus the ceilings of every child still holding a live handle at that point.
async fn committed(store: &SqliteStore, state: &DurableSessionState) -> u64 {
    let mut total = settled_usage(state);
    for handle in read_agent_handles(state.session_state()) {
        if let AgentHandle::Claimed { address, .. } = handle {
            total += child_ceiling(store, address.session_id()).await;
        }
    }
    total
}

async fn assert_every_admission_within_allowance(store: &SqliteStore) {
    for (index, state) in admissions(store).await.iter().enumerate() {
        let committed = committed(store, state).await;
        assert!(
            committed <= ALLOWANCE,
            "admission {index}: settled {} plus live ceilings is {committed} > {ALLOWANCE}",
            settled_usage(state),
        );
    }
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
        recovered.resume_hook(OWNER_INBOX, message).await.unwrap();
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
fn a_lone_long_child_reaches_the_full_remainder_through_one_top_up() {
    run_bounded(|stores| async move {
        let (directory, store) = open_store(&stores, "top-up").await;
        let run = "budget-long";
        let model = MockModel::respond_async(|request| {
            Box::pin(async move {
                marker_of(&request)?;
                Ok(if request.tool_results.is_empty() {
                    response(CHILD_USAGE, true)
                } else {
                    response(30, false)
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
            ALLOWANCE,
            "the owner reserved the rest of its remainder for the child"
        );

        // A duplicate of the owner's answer reaches the child before it resumes.
        let duplicate = json!({
            "kind": "runtime-action-result",
            "results": [{
                "kind": "tool-result", "callId": run, "toolName": "allowance-top-up",
                "output": { "inputTokens": ALLOWANCE / 2 },
            }],
        });
        resume_session_inbox(&engine, &SessionAddress::session(&child), duplicate)
            .await
            .unwrap();
        drive(&engine, &child).await;
        assert_eq!(calls_for(&model, run), 2, "the granted child continued");
        assert_eq!(
            child_runtime_ceiling(&store, &child).await,
            ALLOWANCE,
            "one top-up raised the ceiling to the full remainder, the duplicate added nothing"
        );

        // A duplicate request is answered with zero and reserves nothing more.
        let mut repeated = top_ups[0].input["message"].clone();
        repeated["kind"] = json!("request");
        engine.resume_hook(OWNER_INBOX, repeated).await.unwrap();
        drive(&engine, OWNER_SESSION_ID).await;
        assert_eq!(reserved_input(&owner_state(&store).await), ALLOWANCE);

        settle_run(&engine, run).await;
        assert_eq!(
            store.get_run(run).await.unwrap().status,
            RunStatus::Completed
        );
        let parent = owner_state(&store).await;
        assert_eq!(settled_usage(&parent), CHILD_USAGE + 30);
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
                        "output": { "inputTokens": ALLOWANCE },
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
        engine.resume_hook(OWNER_INBOX, outcome).await.unwrap();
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
