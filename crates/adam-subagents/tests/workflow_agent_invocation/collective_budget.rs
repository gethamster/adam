use super::*;

use adam_definitions::context::CancelToken;
use adam_harness::turn_tag_state::get_turn_usage_state;
use adam_harness::types::SessionLimits;
use adam_model::mock::MockModelUsage;
use adam_protocol::{WorkflowToolExecution, WorkflowToolRunMessage};
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step_types::DurableStepResult;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::handle_workflow_tool_run_message;
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_subagents::tools::invoke_agent::invoke_agent;
use adam_tasks::workflow_tool_runs::{
    BlockingWorkflowToolRun, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    register_workflow_tool_run,
};
use adam_workflow::{SqliteStore, StartOptions, WorldStore};
use futures::FutureExt;
use serde_json::json;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

const OWNER: &str = "workflow//tests//collectiveBudgetOwner";
const INVOCATION: &str = "workflow//tests//collectiveBudgetInvocation";
const OWNER_INBOX: &str = "collective-budget-owner-inbox";
const RUNS: [&str; 2] = ["collective-budget-a", "collective-budget-b"];
const SETTLED_RUN: &str = "collective-budget-settled";
const SETTLED_MARKER: &str = "COLLECTIVE_BUDGET_ACCEPTED_SETTLEMENT_20261112";
const FIRST_MARKER: &str = "COLLECTIVE_BUDGET_FIRST_IN_FLIGHT_20261112";
const SECOND_MARKER: &str = "COLLECTIVE_BUDGET_SECOND_ADMISSION_20261112";
const ALLOWANCE: u64 = 100;
const CHILD_USAGE: u64 = 60;

fn root_budget_hook() -> adam_definitions::hook::HookHandler {
    Arc::new(|_event, hook_ctx| {
        Box::pin(async move {
            AssertUnwindSafe(async {
                let session = hook_ctx.session.session();
                if session.id == OWNER_SESSION_ID {
                    if session.parent.is_some() {
                        return Err("The budget owner must be an actual root session.".into());
                    }
                } else if session
                    .parent
                    .as_ref()
                    .map(|parent| parent.session_id.as_str())
                    != Some(OWNER_SESSION_ID)
                {
                    return Err("The budget child must belong to the actual owner session.".into());
                }
                Ok(())
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err("The budget fixture lifecycle hook panicked.".into()))
        })
    })
}

async fn drive(engine: &Arc<Engine>, run: &str) {
    engine
        .drive(run)
        .await
        .unwrap_or_else(|error| panic!("Budget fixture failed while driving {run}: {error}"));
}

fn initial_owner_state() -> DurableSessionState {
    let state = owner_session_state();
    let mut durable = read_durable_session(&state).unwrap();
    durable.limits = Some(SessionLimits {
        max_input_tokens_per_session: Some(ALLOWANCE),
        ..Default::default()
    });
    for run in [SETTLED_RUN].into_iter().chain(RUNS) {
        durable.state = register_workflow_tool_run(
            durable.state.as_ref(),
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
            }),
        )
        .unwrap();
    }
    replace_durable_session_snapshot(&state, &durable)
}

async fn run_owner(ctx: WorkflowCtx) -> Result<JsonValue, WorkflowError> {
    let requests = ctx.create_hook(HookOptions {
        token: Some(OWNER_INBOX.into()),
        ..Default::default()
    });
    let children = StepChildSessionRuntime::new(
        ctx.clone(),
        adam_session::child_session_runtime::default_child_session_runtime().unwrap(),
    );
    let mut context = owner_context();
    context.remove("eve.parentSession");
    let mut cursor = SessionStateCursor::new(
        SessionInbox::new(ctx.clone(), OWNER_SESSION_ID),
        ctx.writable_for(OWNER_SESSION_ID, None),
        context,
        initial_owner_state(),
    );
    loop {
        let message: WorkflowToolRunMessage = serde_json::from_value(requests.next().await?)
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        handle_workflow_tool_run_message(&ctx, &mut cursor, children.as_ref(), &message)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
    }
}

async fn run_invocation(ctx: WorkflowCtx) -> Result<JsonValue, WorkflowError> {
    let run = ctx.run_id();
    let from = WorkflowToolRunRef {
        call_id: run.clone(),
        execution: WorkflowToolExecution::Blocking,
        input: JsonObject::new(),
        run_id: run.clone(),
        sequence: 0,
        step_index: 0,
        tool_name: AGENT_TOOL_NAME.into(),
        turn_id: "turn-1".into(),
        task_id: None,
    };
    let abort = CancelToken::new();
    invoke_agent(
        WorkflowDelegateCall {
            ctx: &ctx,
            from: &from,
            owner_inbox: OWNER_INBOX,
            reply_to: "unused",
            abort: &abort,
        },
        InternalAgentInput {
            model: None,
            agent_id: None,
            message: UserContent::Text(
                match run.as_str() {
                    SETTLED_RUN => SETTLED_MARKER,
                    id if id == RUNS[0] => FIRST_MARKER,
                    id if id == RUNS[1] => SECOND_MARKER,
                    _ => panic!("Unknown budget fixture invocation: {run}"),
                }
                .into(),
            ),
            output_schema: None,
            target: AGENT_TOOL_NAME.into(),
        },
        Some(run),
    )
    .await
    .map_err(|error| WorkflowError::failed(format!("{error:?}")))
}

fn engine(store: Arc<SqliteStore>, model: MockModel) -> Arc<Engine> {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(OWNER, |ctx, _| Box::pin(run_owner(ctx)));
    registry.register_fn(INVOCATION, |ctx, _| Box::pin(run_invocation(ctx)));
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

async fn start_invocation(engine: &Arc<Engine>, run: &str) {
    engine
        .start(
            INVOCATION,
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

/// The owner's latest committed session state from its newest state-bearing owner step.
async fn latest_owner_state(store: &SqliteStore) -> DurableSessionState {
    store
        .list_steps(OWNER_SESSION_ID)
        .await
        .unwrap()
        .iter()
        .rev()
        .filter(|step| {
            matches!(
                step.step_name.as_str(),
                "dispatchTaskAgentInvocation" | "settleTaskAgentInvocation"
            )
        })
        .filter_map(|step| step.output.as_ref()?.get("ok").cloned())
        .filter_map(|ok| {
            serde_json::from_value::<adam_session::child_session_runtime::SessionStateTransition>(
                ok,
            )
            .ok()?
            .session_state
        })
        .next()
        .expect("the owner has a committed session state")
}

async fn recorded_input_usage(store: &SqliteStore, child: &str) -> Option<u64> {
    let steps = store.list_steps(child).await.unwrap();
    let result = steps
        .iter()
        .rev()
        .find(|step| step.step_name == "turnStep" && step.output.is_some())
        .expect("the real child gate records its durable turn result");
    let result: DurableStepResult = serde_json::from_value(result.output.clone().unwrap()).unwrap();
    get_turn_usage_state(result.fields.session_state.session_state())
        .map(|usage| usage.session.input_tokens)
}

type FixtureStores = Arc<Mutex<Vec<Arc<SqliteStore>>>>;

/// Runs one budget scenario on its own runtime with a finite deadline, then closes every SQLite
/// pool it opened. Timeout and cleanup failures are fixture failures, never budget results.
// The scenario deadline bounds the host test, never a workflow body.
#[allow(clippy::disallowed_methods)]
fn run_bounded<F: std::future::Future<Output = ()>>(scenario: impl FnOnce(FixtureStores) -> F) {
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

#[test]
fn independent_local_workflows_cannot_reuse_unsettled_parent_quota_after_sqlite_reopen() {
    run_bounded(|stores| async move { run_fixture(&stores).await });
}

async fn run_fixture(stores: &FixtureStores) {
    install_bundle_with_lifecycle_hooks(root_budget_hook(), root_budget_hook());
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    let directory = std::env::temp_dir().join(format!(
        "adam-collective-budget-{}-{}",
        std::process::id(),
        adam_workflow::create_run_id(),
    ));
    std::fs::create_dir(&directory).unwrap();
    let database = directory.join("workflow.sqlite");
    let first_admitted = Arc::new(tokio::sync::Notify::new());
    let first_release = Arc::new(tokio::sync::Notify::new());
    let returned_usage = Arc::new(Mutex::new(Vec::new()));
    let model = MockModel::respond_async({
        let first_admitted = first_admitted.clone();
        let first_release = first_release.clone();
        let returned_usage = returned_usage.clone();
        move |request| {
            let first_admitted = first_admitted.clone();
            let first_release = first_release.clone();
            let returned_usage = returned_usage.clone();
            Box::pin(async move {
                let message = request
                    .last_user_message
                    .as_deref()
                    .ok_or("Budget fixture model admission has no caller message.")?;
                let marker = marker_in(message)
                    .ok_or("Budget fixture model admission has no unique scenario marker.")?;
                if marker == FIRST_MARKER {
                    first_admitted.notify_one();
                    first_release.notified().await;
                }
                let input_tokens = if marker == SETTLED_MARKER {
                    10
                } else {
                    CHILD_USAGE
                };
                returned_usage.lock().unwrap().push((marker, input_tokens));
                Ok(MockModelResponse {
                    text: Some("draft complete".into()),
                    usage: Some(MockModelUsage {
                        input_tokens: Some(input_tokens),
                        output_tokens: Some(1),
                    }),
                    ..Default::default()
                })
            })
        }
    });
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    stores.lock().unwrap().push(store.clone());
    let first = engine(store.clone(), model.clone());
    first
        .start(
            OWNER,
            JsonValue::Null,
            StartOptions {
                run_id: Some(OWNER_SESSION_ID.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    drive(&first, OWNER_SESSION_ID).await;
    start_invocation(&first, SETTLED_RUN).await;
    let settled_child = child_ids(&first).await.remove(0);
    drive(&first, &settled_child).await;
    drive(&first, SETTLED_RUN).await;
    drive(&first, OWNER_SESSION_ID).await;
    drive(&first, SETTLED_RUN).await;
    assert_eq!(recorded_input_usage(&store, &settled_child).await, Some(10));
    let owner_steps = store.list_steps(OWNER_SESSION_ID).await.unwrap();
    let settled = owner_steps
        .iter()
        .rev()
        .find(|step| step.step_name == "settleTaskAgentInvocation")
        .expect("the initial usage actually reached parent settlement");
    let settled: adam_session::child_session_runtime::SessionStateTransition =
        serde_json::from_value(settled.output.as_ref().unwrap()["ok"].clone()).unwrap();
    assert_eq!(
        get_turn_usage_state(settled.session_state.unwrap().session_state())
            .expect("the accepted parent settlement records actual usage")
            .session
            .input_tokens,
        10,
    );
    start_invocation(&first, RUNS[0]).await;
    let first_child = child_ids(&first).await.pop().unwrap();
    assert_eq!(
        model.calls().len(),
        1,
        "the first child is still unfinished"
    );
    drop(first);
    store.pool().close().await;
    drop(store);

    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    stores.lock().unwrap().push(reopened.clone());
    let recovered = engine(reopened.clone(), model.clone());
    drive(&recovered, OWNER_SESSION_ID).await;
    let mut child_tasks = tokio::task::JoinSet::new();
    child_tasks.spawn({
        let recovered = recovered.clone();
        let first_child = first_child.clone();
        async move { recovered.drive(&first_child).await }
    });
    first_admitted.notified().await;
    assert_eq!(
        model.calls().len(),
        2,
        "the first real provider call is admitted"
    );
    assert_eq!(*returned_usage.lock().unwrap(), vec![(SETTLED_MARKER, 10)]);
    start_invocation(&recovered, RUNS[1]).await;
    let children = child_ids(&recovered).await;
    for child in children
        .iter()
        .filter(|child| *child != &first_child && *child != &settled_child)
    {
        drive(&recovered, child).await;
    }
    assert!(
        returned_usage
            .lock()
            .unwrap()
            .iter()
            .all(|(marker, _)| *marker != FIRST_MARKER),
        "the first provider call cannot close or refund before second admission",
    );
    first_release.notify_one();
    child_tasks
        .join_next()
        .await
        .unwrap()
        .expect("the first child runtime task must not panic")
        .expect("the first child runtime must complete its provider call");
    assert!(child_tasks.is_empty());
    // The independent second request was refused at owner admission: the first child's 90-token
    // grant was still reserved, so no credit remained and no child or provider call started.
    drive(&recovered, RUNS[1]).await;
    let refused = reopened.get_run(RUNS[1]).await.unwrap();
    assert_eq!(refused.status, adam_workflow::RunStatus::Failed);
    assert!(
        refused
            .error
            .as_ref()
            .is_some_and(|error| error.message.contains("LOCAL_ALLOWANCE_UNAVAILABLE")),
        "the second invocation must fail for lack of unreserved allowance: {:?}",
        refused.error,
    );
    // The first child settles at its owner; the parent transfers its actual 60 and releases the
    // unused 30 of its grant exactly once.
    drive(&recovered, RUNS[0]).await;
    drive(&recovered, OWNER_SESSION_ID).await;
    drive(&recovered, RUNS[0]).await;
    let owner_steps = reopened.list_steps(OWNER_SESSION_ID).await.unwrap();
    let final_state = owner_steps
        .iter()
        .rev()
        .find(|step| step.step_name == "settleTaskAgentInvocation")
        .and_then(|step| step.output.as_ref())
        .map(|output| {
            serde_json::from_value::<adam_session::child_session_runtime::SessionStateTransition>(
                output["ok"].clone(),
            )
            .unwrap()
        })
        .and_then(|transition| transition.session_state)
        .expect("the first child's result reached parent settlement");
    let ledger = adam_harness::local_allowance::read_parent_allowances(final_state.session_state())
        .unwrap()
        .expect("the parent keeps its durable allowance ledger");
    let first_grant = ledger
        .invocations
        .values()
        .find(|entry| entry.binding.child_id() == Some(first_child.as_str()))
        .expect("the first child has a durable reservation");
    assert_eq!(
        first_grant
            .binding
            .grant()
            .and_then(|grant| grant.limits.max_input_tokens_per_session)
            .and_then(|limit| limit.value()),
        Some(ALLOWANCE - 10),
        "the first independent request receives only the unreserved remainder",
    );
    assert!(first_grant.closed && !first_grant.unknown);
    assert_eq!(
        first_grant.outstanding.input_tokens,
        Some(0),
        "the unused grant is released"
    );
    assert_eq!(
        ledger.invocations.len(),
        2,
        "the refused request holds no reservation"
    );
    assert_eq!(
        ledger
            .accounted_children
            .get(&first_child)
            .map(|usage| usage.input_tokens),
        Some(CHILD_USAGE),
    );
    assert_eq!(
        get_turn_usage_state(final_state.session_state())
            .unwrap()
            .session
            .input_tokens,
        10 + CHILD_USAGE,
        "the parent records the actual child usage once",
    );

    // A duplicate delivery of the already-accepted closure receipt neither refunds nor charges again.
    let (first_operation, _) = ledger
        .invocations
        .iter()
        .find(|(_, entry)| entry.binding.child_id() == Some(first_child.as_str()))
        .unwrap();
    let receipt = adam_protocol::LocalAllowanceCheckpoint {
        parent_session_id: OWNER_SESSION_ID.into(),
        child_session_id: first_child.clone(),
        operation_id: first_operation.clone(),
        sequence: ledger.checkpoints[&first_child],
    };
    let owner_steps_before = reopened.list_steps(OWNER_SESSION_ID).await.unwrap().len();
    adam_session::local_allowance::notify_checkpoint(&recovered, &receipt)
        .await
        .unwrap();
    drive(&recovered, OWNER_SESSION_ID).await;
    let owner_steps_after = reopened.list_steps(OWNER_SESSION_ID).await.unwrap();
    assert_eq!(
        owner_steps_after
            .iter()
            .skip(owner_steps_before)
            .map(|step| step.step_name.as_str())
            .collect::<Vec<_>>(),
        ["settleTaskAgentInvocation"],
        "the owner actually processed the duplicate receipt in one committed step",
    );
    let replayed = latest_owner_state(&reopened).await;
    assert_eq!(
        adam_harness::local_allowance::read_parent_allowances(replayed.session_state()).unwrap(),
        Some(ledger.clone()),
        "a duplicate closure notification leaves the accepted ledger unchanged",
    );
    assert_eq!(
        get_turn_usage_state(replayed.session_state())
            .unwrap()
            .session
            .input_tokens,
        10 + CHILD_USAGE,
    );

    let calls = model.calls();
    let returned = returned_usage.lock().unwrap().clone();
    assert_eq!(
        calls.len(),
        returned.len(),
        "every admitted call returned a usage receipt"
    );
    for marker in [SETTLED_MARKER, FIRST_MARKER] {
        assert_eq!(
            calls
                .iter()
                .filter(|call| call
                    .last_user_message
                    .as_deref()
                    .is_some_and(|message| message.contains(marker)))
                .count(),
            1
        );
    }
    let mut usage = Vec::new();
    for child in &children {
        let run = reopened.get_run(child).await.unwrap();
        let entry: adam_session::session::entry_input::WorkflowEntryInput =
            serde_json::from_value(run.input).unwrap();
        let Some(UserContent::Text(message)) = entry.input.message else {
            panic!("The actual child entry is missing its scenario message");
        };
        let marker = marker_in(&message).expect("the actual child entry has a unique marker");
        let admissions = calls
            .iter()
            .filter(|call| {
                call.last_user_message
                    .as_deref()
                    .is_some_and(|message| message.contains(marker))
            })
            .count();
        let receipts: Vec<_> = returned.iter().filter(|(tag, _)| *tag == marker).collect();
        assert_eq!(
            admissions,
            receipts.len(),
            "model admission/receipt mismatch for {child}"
        );
        let durable = recorded_input_usage(&reopened, child).await;
        let amount = if admissions == 0 {
            assert!(
                durable.is_none() || durable == Some(0),
                "a rejected child cannot record spend"
            );
            0
        } else {
            assert_eq!(
                admissions, 1,
                "the fixture does not permit an unobserved extra model call"
            );
            let amount = durable.expect("an invoked model must have durable usage");
            assert_eq!(
                amount, receipts[0].1,
                "durable usage must match the returned model receipt"
            );
            amount
        };
        usage.push((child.clone(), amount));
    }
    let total: u64 = usage.iter().map(|(_, amount)| amount).sum();
    assert_eq!(
        total,
        returned.iter().map(|(_, amount)| amount).sum::<u64>()
    );
    let snapshots = reopened.list_steps(OWNER_SESSION_ID).await.unwrap();
    let admissions: Vec<_> = snapshots
        .iter()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
        .map(|step| json!({"id":step.step_id,"output":step.output}))
        .collect();
    eprintln!(
        "{}",
        json!({"allowance":ALLOWANCE,"childUsage":usage,"returnedUsage":returned,"admissions":admissions})
    );
    drop(recovered);
    reopened.pool().close().await;
    drop(reopened);

    // A parent restart replays its committed owner journal without re-running accounting.
    let restarted_store = Arc::new(SqliteStore::open(&database).await.unwrap());
    stores.lock().unwrap().push(restarted_store.clone());
    let restarted = engine(restarted_store.clone(), model.clone());
    let committed_steps = restarted_store
        .list_steps(OWNER_SESSION_ID)
        .await
        .unwrap()
        .len();
    drive(&restarted, OWNER_SESSION_ID).await;
    assert_eq!(
        restarted_store
            .list_steps(OWNER_SESSION_ID)
            .await
            .unwrap()
            .len(),
        committed_steps
    );
    assert_eq!(
        adam_harness::local_allowance::read_parent_allowances(
            latest_owner_state(&restarted_store).await.session_state(),
        )
        .unwrap(),
        Some(ledger),
        "restart keeps exactly the accepted ledger",
    );
    assert_eq!(
        model.calls().len(),
        calls.len(),
        "restart starts no model call"
    );
    drop(restarted);
    restarted_store.pool().close().await;
    drop(restarted_store);
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(
        total,
        10 + CHILD_USAGE,
        "only the settled and first children spent: {usage:?}"
    );
    assert!(
        total <= ALLOWANCE,
        "independent local workflows reused unsettled quota after SQLite reopen: {total} > {ALLOWANCE}; child receipts: {usage:?}"
    );
}

fn marker_in(message: &str) -> Option<&'static str> {
    [SETTLED_MARKER, FIRST_MARKER, SECOND_MARKER]
        .into_iter()
        .find(|marker| message.contains(*marker))
}

/// The parent's ledger in its latest committed owner state.
async fn owner_ledger(store: &SqliteStore) -> adam_harness::local_allowance::ParentAllowances {
    adam_harness::local_allowance::read_parent_allowances(
        latest_owner_state(store).await.session_state(),
    )
    .unwrap()
    .expect("the owner keeps its durable allowance ledger")
}

fn granted_input(
    ledger: &adam_harness::local_allowance::ParentAllowances,
    child: &str,
) -> Option<u64> {
    ledger
        .invocations
        .values()
        .find(|entry| entry.binding.child_id() == Some(child))
        .and_then(|entry| entry.binding.grant())
        .and_then(|grant| grant.limits.max_input_tokens_per_session)
        .and_then(|limit| limit.value())
}

#[test]
fn stopping_a_local_child_mid_call_closes_its_grant_and_releases_the_reservation() {
    run_bounded(|stores| async move {
        install_bundle_with_lifecycle_hooks(root_budget_hook(), root_budget_hook());
        LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
        let directory = std::env::temp_dir().join(format!(
            "adam-collective-budget-cancel-{}-{}",
            std::process::id(),
            adam_workflow::create_run_id(),
        ));
        std::fs::create_dir(&directory).unwrap();
        let first_admitted = Arc::new(tokio::sync::Notify::new());
        let returned_usage = Arc::new(Mutex::new(Vec::new()));
        let model = MockModel::respond_async({
            let first_admitted = first_admitted.clone();
            let returned_usage = returned_usage.clone();
            move |request| {
                let first_admitted = first_admitted.clone();
                let returned_usage = returned_usage.clone();
                Box::pin(async move {
                    let marker = request
                        .last_user_message
                        .as_deref()
                        .and_then(marker_in)
                        .ok_or("Budget fixture model admission has no unique scenario marker.")?;
                    if marker == FIRST_MARKER {
                        // Held until Stop aborts the provider call; it never returns usage.
                        first_admitted.notify_one();
                        std::future::pending::<()>().await;
                    }
                    returned_usage.lock().unwrap().push((marker, CHILD_USAGE));
                    Ok(MockModelResponse {
                        text: Some("draft complete".into()),
                        usage: Some(MockModelUsage {
                            input_tokens: Some(CHILD_USAGE),
                            output_tokens: Some(1),
                        }),
                        ..Default::default()
                    })
                })
            }
        });
        let store = Arc::new(
            SqliteStore::open(&directory.join("workflow.sqlite"))
                .await
                .unwrap(),
        );
        stores.lock().unwrap().push(store.clone());
        let engine = engine(store.clone(), model.clone());
        engine
            .start(
                OWNER,
                JsonValue::Null,
                StartOptions {
                    run_id: Some(OWNER_SESSION_ID.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        drive(&engine, OWNER_SESSION_ID).await;

        start_invocation(&engine, RUNS[0]).await;
        let stopped_child = child_ids(&engine).await.pop().unwrap();
        assert_eq!(
            granted_input(&owner_ledger(&store).await, &stopped_child),
            Some(ALLOWANCE)
        );
        let mut child_task = tokio::task::JoinSet::new();
        child_task.spawn({
            let engine = engine.clone();
            let child = stopped_child.clone();
            async move { engine.drive(&child).await }
        });
        first_admitted.notified().await;
        adam_session::session_inbox::resume::resume_session_inbox(
            &engine,
            &adam_session::session_inbox::resume::SessionAddress::session(&stopped_child),
            json!({ "kind": "cancel" }),
        )
        .await
        .unwrap();
        child_task
            .join_next()
            .await
            .unwrap()
            .expect("the stopped child runtime task must not panic")
            .expect("the stopped child runtime must settle its cancellation");
        drive(&engine, RUNS[0]).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, RUNS[0]).await;

        let child_steps = store.list_steps(&stopped_child).await.unwrap();
        assert!(
            child_steps
                .iter()
                .any(|step| step.step_name == "settleCancelledTurn"),
            "Stop commits the existing cancellation settlement",
        );
        let ledger = owner_ledger(&store).await;
        let stopped = ledger
            .invocations
            .values()
            .find(|entry| entry.binding.child_id() == Some(stopped_child.as_str()))
            .expect("the stopped child keeps its durable reservation record");
        assert!(
            stopped.closed && !stopped.unknown,
            "the cancellation receipt closes the grant"
        );
        assert_eq!(
            stopped.outstanding.input_tokens,
            Some(0),
            "the unused reservation is released"
        );
        assert_eq!(
            ledger
                .accounted_children
                .get(&stopped_child)
                .map(|usage| usage.input_tokens),
            Some(0),
            "an aborted provider call that returned no usage records no spend",
        );

        // The released credit funds the next independent request in full.
        start_invocation(&engine, RUNS[1]).await;
        let funded_child = child_ids(&engine)
            .await
            .into_iter()
            .find(|child| *child != stopped_child)
            .expect("the second request starts a child");
        assert_eq!(
            granted_input(&owner_ledger(&store).await, &funded_child),
            Some(ALLOWANCE)
        );
        drive(&engine, &funded_child).await;
        drive(&engine, RUNS[1]).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, RUNS[1]).await;
        assert_eq!(
            *returned_usage.lock().unwrap(),
            vec![(SECOND_MARKER, CHILD_USAGE)]
        );
        let ledger = owner_ledger(&store).await;
        assert_eq!(
            ledger
                .accounted_children
                .get(&funded_child)
                .map(|usage| usage.input_tokens),
            Some(CHILD_USAGE),
        );
        assert!(
            ledger
                .invocations
                .values()
                .all(|entry| entry.closed && !entry.unknown)
        );

        drop(engine);
        store.pool().close().await;
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    });
}

/// The actual journal the pre-change code wrote for the RED scenario: the 10-token child
/// settled, and the first 60-token child started but has not yet reached its model. It was
/// captured from the base revision, not built by deleting new fields.
const PRE_CHANGE_UNFINISHED: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/collective_budget/pre_change_unfinished.sqlite"
);

#[test]
fn a_pre_change_journal_reconciles_its_unfinished_child_before_funding_it() {
    run_bounded(|stores| async move {
        install_bundle_with_lifecycle_hooks(root_budget_hook(), root_budget_hook());
        LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
        let directory = std::env::temp_dir().join(format!(
            "adam-collective-budget-legacy-{}-{}",
            std::process::id(),
            adam_workflow::create_run_id(),
        ));
        std::fs::create_dir(&directory).unwrap();
        let database = directory.join("workflow.sqlite");
        std::fs::copy(PRE_CHANGE_UNFINISHED, &database).unwrap();
        let returned_usage = Arc::new(Mutex::new(Vec::new()));
        let model = MockModel::respond_async({
            let returned_usage = returned_usage.clone();
            move |request| {
                let returned_usage = returned_usage.clone();
                Box::pin(async move {
                    let marker = request
                        .last_user_message
                        .as_deref()
                        .and_then(marker_in)
                        .ok_or("Budget fixture model admission has no unique scenario marker.")?;
                    returned_usage.lock().unwrap().push((marker, CHILD_USAGE));
                    Ok(MockModelResponse {
                        text: Some("draft complete".into()),
                        usage: Some(MockModelUsage {
                            input_tokens: Some(CHILD_USAGE),
                            output_tokens: Some(1),
                        }),
                        ..Default::default()
                    })
                })
            }
        });
        let store = Arc::new(SqliteStore::open(&database).await.unwrap());
        stores.lock().unwrap().push(store.clone());
        let engine = engine(store.clone(), model.clone());
        drive(&engine, OWNER_SESSION_ID).await;
        let children = child_ids(&engine).await;
        assert_eq!(
            children.len(),
            2,
            "the old journal holds the settled and the unfinished child"
        );
        let old_child = children[1].clone();

        // The old child checkpoints before any model call, its owner funds only the unreserved
        // remainder, and the child then spends its actual usage once.
        for _ in 0..3 {
            drive(&engine, &old_child).await;
            drive(&engine, OWNER_SESSION_ID).await;
        }
        drive(&engine, RUNS[0]).await;
        drive(&engine, OWNER_SESSION_ID).await;
        drive(&engine, RUNS[0]).await;
        assert_eq!(
            *returned_usage.lock().unwrap(),
            vec![(FIRST_MARKER, CHILD_USAGE)]
        );
        let ledger = owner_ledger(&store).await;
        assert_eq!(granted_input(&ledger, &old_child), Some(ALLOWANCE - 10));
        assert_eq!(
            ledger
                .accounted_children
                .get(&old_child)
                .map(|usage| usage.input_tokens),
            Some(CHILD_USAGE),
        );

        // A later independent request still cannot exceed the parent allowance.
        start_invocation(&engine, RUNS[1]).await;
        drive(&engine, RUNS[1]).await;
        let refused_or_funded = store.get_run(RUNS[1]).await.unwrap();
        let ledger = owner_ledger(&store).await;
        let spent: u64 = ledger
            .accounted_children
            .values()
            .map(|usage| usage.input_tokens)
            .sum();
        let outstanding: u64 = ledger
            .invocations
            .values()
            .filter_map(|entry| entry.outstanding.input_tokens)
            .sum();
        assert!(
            spent + outstanding <= ALLOWANCE,
            "{spent} + {outstanding} > {ALLOWANCE}"
        );
        assert_eq!(
            model.calls().len(),
            1,
            "no unfunded model call: {refused_or_funded:?}"
        );

        drop(engine);
        store.pool().close().await;
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    });
}
