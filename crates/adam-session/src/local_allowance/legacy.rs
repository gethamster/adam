use std::collections::BTreeMap;

use adam_harness::handles::store::{AgentHandle, get_agent_handle_store};
use adam_harness::local_allowance::{
    AllowanceAmounts, AllowanceBinding, ParentAllowance, ParentAllowances, read_parent_allowances,
    record_local_checkpoint, write_parent_allowances,
};
use adam_harness::turn_tag_state::{
    TokenUsageDelta, TokenUsageTotals, TurnUsageState, accumulate_session_usage,
    get_session_token_usage, get_turn_usage_state,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    LocalAllowanceCheckpoint, LocalInvocationAllowance, RuntimeActionResult, SubagentChildResult,
    SubagentResult, TaskAgentRequestDelivery, WorkflowToolAgentRequest, WorkflowToolRequest,
    WorkflowToolRunRequestMessage,
};
use adam_workflow::{Engine, ListRunsParams, Step, StepStatus};

use crate::durable_session_store::{DURABLE_SESSION_VERSION, DurableSessionState};
use crate::error::{SessionError, SessionResult};

pub(super) fn budget_session(snapshot: &DurableSessionState) -> SessionResult<HarnessSession> {
    if snapshot.version != DURABLE_SESSION_VERSION {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    let durable = snapshot.session();
    Ok(HarnessSession {
        session_id: durable.session_id.clone(),
        root_session_id: durable.root_session_id.clone(),
        continuation_token: durable.continuation_token.clone(),
        state: durable.state.clone(),
        limits: durable.limits,
        ..Default::default()
    })
}

fn journal_session(step: &Step) -> SessionResult<Option<HarnessSession>> {
    let Some(output) = step
        .output
        .as_ref()
        .filter(|_| step.status == StepStatus::Completed)
    else {
        return Ok(None);
    };
    let snapshot = if step.step_name == "createSession" {
        Some(output)
    } else {
        output
            .pointer("/ok/sessionState")
            .or_else(|| output.get("sessionState"))
    };
    let Some(snapshot) = snapshot.filter(|snapshot| !snapshot.is_null()) else {
        return Ok(None);
    };
    budget_session(&serde_json::from_value(snapshot.clone())?).map(Some)
}

fn handles(session: &HarnessSession) -> SessionResult<Vec<AgentHandle>> {
    Ok(get_agent_handle_store(session.state.as_ref())?
        .map(|store| store.handles)
        .unwrap_or_default())
}

fn remember_bindings(
    session: &HarnessSession,
    children: &mut BTreeMap<String, (AllowanceBinding, bool)>,
) -> SessionResult<()> {
    for handle in handles(session)? {
        let Some(address) = handle.address().filter(|address| !address.is_remote()) else {
            continue;
        };
        let child_id = address.session_id().to_owned();
        let owned = match &handle {
            AgentHandle::Claimed {
                operation_id,
                call_id: Some(call_id),
                owner_id,
                ..
            } => Some((operation_id.clone(), call_id.clone(), owner_id.clone())),
            AgentHandle::Running { operation, .. } => Some((
                operation.id().to_owned(),
                operation.call_id().to_owned(),
                session.session_id.clone(),
            )),
            _ => None,
        };
        if let Some((operation_id, call_id, owner_id)) = owned {
            children.insert(
                child_id.clone(),
                (
                    AllowanceBinding::Legacy {
                        parent_session_id: session.session_id.clone(),
                        child_session_id: Some(child_id),
                        operation_id,
                        owner_id,
                        call_id,
                    },
                    true,
                ),
            );
        } else if let Some((_, claimed)) = children.get_mut(&child_id) {
            *claimed = false;
        }
    }
    Ok(())
}

fn owner_receipt(step: &Step) -> SessionResult<Option<(String, SubagentChildResult)>> {
    if step.step_name != "settleTaskAgentInvocation" {
        return Ok(None);
    }
    if let Some(message) = step.input.get("message") {
        let message: WorkflowToolRunRequestMessage = serde_json::from_value(message.clone())?;
        if let WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentSettled { result }) =
            message.request
        {
            return Ok(Some((
                message.from.task_id.unwrap_or(message.from.run_id),
                result,
            )));
        }
    }
    if let Some(delivery) = step.input.get("delivery") {
        let delivery: TaskAgentRequestDelivery = serde_json::from_value(delivery.clone())?;
        if let WorkflowToolAgentRequest::AgentSettled { result } = delivery.request {
            return Ok(Some((delivery.task_id, result)));
        }
    }
    Ok(None)
}

fn add_accepted(ledger: &mut ParentAllowances, child_id: &str, result: &SubagentChildResult) {
    let previous = TurnUsageState {
        session: ledger
            .accounted_children
            .get(child_id)
            .copied()
            .unwrap_or_default(),
        ..Default::default()
    };
    let accepted = accumulate_session_usage(
        Some(&previous),
        &TokenUsageDelta::from_token_usage(result.outcome.usage_delta()),
    )
    .session;
    ledger
        .accounted_children
        .insert(child_id.to_owned(), accepted);
}

fn accounts_at_least(after: TokenUsageTotals, expected: TokenUsageTotals) -> bool {
    after.input_tokens >= expected.input_tokens
        && after.output_tokens >= expected.output_tokens
        && after.cache_read_tokens >= expected.cache_read_tokens
        && after.cache_write_tokens >= expected.cache_write_tokens
        && after.cost_usd >= expected.cost_usd
        && (!expected.saw_cost || after.saw_cost)
}

fn accepted_transfers(
    step: &Step,
    before: &HarnessSession,
    after: &HarnessSession,
    ledger: &mut ParentAllowances,
) -> SessionResult<()> {
    let old_handles = handles(before)?;
    if let Some((owner, result)) = owner_receipt(step)? {
        if let Some(handle) = old_handles.iter().find(|handle| matches!(handle,
            AgentHandle::Claimed { owner_id, call_id, address, .. }
                if owner_id == &owner && call_id.as_deref() == Some(result.call_id.as_str()) && !address.is_remote()))
        {
            let expected = accumulate_session_usage(get_turn_usage_state(before.state.as_ref()).as_ref(),
                &TokenUsageDelta::from_token_usage(result.outcome.usage_delta())).session;
            if expected == get_session_token_usage(after) {
                add_accepted(ledger, handle.address().expect("matched claimed handle").session_id(), &result);
            }
        }
    } else if step.step_name == "turnStep" {
        let Some(results) = step.input.pointer("/input/runtimeResults/results") else {
            return Ok(());
        };
        let results: Vec<RuntimeActionResult> = serde_json::from_value(results.clone())?;
        let next_handles = handles(after)?;
        for result in results {
            let RuntimeActionResult::SubagentResult(SubagentResult::Child(result)) = result else {
                continue;
            };
            let Some(handle) = old_handles.iter().find(|handle| {
                matches!(handle,
                AgentHandle::Running { operation, address, .. }
                    if operation.call_id() == result.call_id && !address.is_remote())
            }) else {
                continue;
            };
            if next_handles.iter().any(|next| next == handle) {
                continue;
            }
            let expected = accumulate_session_usage(
                get_turn_usage_state(before.state.as_ref()).as_ref(),
                &TokenUsageDelta::from_token_usage(result.outcome.usage_delta()),
            )
            .session;
            if accounts_at_least(get_session_token_usage(after), expected) {
                add_accepted(
                    ledger,
                    handle
                        .address()
                        .expect("matched running handle")
                        .session_id(),
                    &result,
                );
            }
        }
    }
    Ok(())
}

pub async fn reconcile_legacy_allowances(
    engine: &Engine,
    session: &HarnessSession,
) -> SessionResult<HarnessSession> {
    if read_parent_allowances(session.state.as_ref())?.is_some() {
        return Ok(session.clone());
    }
    let mut ledger = ParentAllowances::default();
    let mut children = BTreeMap::new();
    let mut steps = engine.store().list_steps(&session.session_id).await?;
    steps.sort_by(|left, right| left.step_id.cmp(&right.step_id));
    let mut previous = None;
    for step in &steps {
        if let Some(next) = journal_session(step)? {
            if let Some(previous) = previous.as_ref() {
                accepted_transfers(step, previous, &next, &mut ledger)?;
            }
            remember_bindings(&next, &mut children)?;
            previous = Some(next);
        }
    }
    remember_bindings(session, &mut children)?;
    let scan = !children.is_empty()
        || steps
            .iter()
            .any(|step| step.step_name == "dispatchTaskAgentInvocation");
    if scan {
        let mut cursor = None;
        loop {
            let page = engine
                .store()
                .list_runs(ListRunsParams {
                    workflow_name: Some(
                        adam_protocol::stable_workflow_names::workflow_entry_workflow_id(),
                    ),
                    limit: 128,
                    cursor,
                    ..Default::default()
                })
                .await?;
            for run in page.data {
                let Some(context) = run
                    .input
                    .get("serializedContext")
                    .and_then(serde_json::Value::as_object)
                else {
                    continue;
                };
                if context
                    .get("eve.channel")
                    .and_then(|channel| channel.get("kind"))
                    .and_then(serde_json::Value::as_str)
                    != Some("subagent")
                {
                    continue;
                }
                let lineage = crate::eve_workflow_attributes::read_parent_lineage(context);
                if lineage.session_id.as_deref() != Some(session.session_id.as_str()) {
                    continue;
                }
                if let Some(grant) = run.input.pointer("/input/localAllowance") {
                    let grant: LocalInvocationAllowance = serde_json::from_value(grant.clone())?;
                    if grant.identity.parent_session_id != session.session_id
                        || grant.identity.child_session_id != run.run_id
                    {
                        return Err(SessionError::message(
                            "An immutable child grant has conflicting parent lineage.",
                        ));
                    }
                    ledger.next_generation = ledger.next_generation.max(grant.generation);
                    ledger.invocations.insert(
                        grant.identity.operation_id.clone(),
                        ParentAllowance {
                            outstanding: AllowanceAmounts::from_limits(&grant.limits),
                            binding: AllowanceBinding::Granted { allowance: grant },
                            closed: false,
                            unknown: true,
                        },
                    );
                } else if !children.contains_key(&run.run_id) {
                    let (Some(call_id), Some(turn_id)) = (lineage.call_id, lineage.turn_id) else {
                        return Err(SessionError::message(
                            "An old local child has incomplete immutable invocation lineage.",
                        ));
                    };
                    let operation_id =
                        adam_harness::handles::operation_id::derive_agent_operation_id(
                            &call_id,
                            &session.session_id,
                            &turn_id,
                        );
                    let (owner_id, _) =
                        super::admitted_owner_binding(&steps, &session.session_id, &operation_id)?;
                    children.insert(
                        run.run_id.clone(),
                        (
                            AllowanceBinding::Legacy {
                                parent_session_id: session.session_id.clone(),
                                child_session_id: Some(run.run_id),
                                operation_id,
                                call_id,
                                owner_id,
                            },
                            true,
                        ),
                    );
                }
            }
            if !page.has_more {
                break;
            }
            cursor = Some(page.cursor.ok_or_else(|| {
                SessionError::message("Legacy child scan lost its continuation cursor.")
            })?);
        }
    }
    for (binding, _) in children.values() {
        ledger
            .invocations
            .entry(binding.operation_id().to_owned())
            .or_insert_with(|| ParentAllowance {
                binding: binding.clone(),
                outstanding: AllowanceAmounts::zero(),
                closed: false,
                unknown: true,
            });
    }
    for (child_id, (binding, _)) in &children {
        let owned = match engine.store().get_run(child_id).await {
            Ok(run) => run
                .input
                .get("serializedContext")
                .and_then(serde_json::Value::as_object)
                .and_then(crate::eve_workflow_attributes::read_parent_session_id)
                .is_some_and(|parent| parent == session.session_id),
            // A purged or missing run can never spend again. Its accepted usage is already in
            // the parent journal; holding it unknown would freeze the parent forever.
            Err(
                adam_workflow::WorldError::RunNotFound(_)
                | adam_workflow::WorldError::RunExpired(_),
            ) => {
                if let Some(entry) = ledger.invocations.get_mut(binding.operation_id()) {
                    entry.outstanding = AllowanceAmounts::zero();
                    entry.closed = true;
                    entry.unknown = false;
                }
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if !owned {
            // An old handle that adopted another parent's session is not this parent's liability.
            ledger.invocations.remove(binding.operation_id());
        }
    }
    let mut next = write_parent_allowances(session, &ledger)?;
    for (child_id, (binding, claimed)) in children {
        if ledger
            .invocations
            .get(binding.operation_id())
            .is_none_or(|entry| entry.closed)
        {
            continue;
        }
        let Some(child) = super::committed_child(engine, &session.session_id, &child_id).await?
        else {
            continue;
        };
        if !child.closed {
            continue;
        }
        let matches = if let Some(state) = &child.allowance {
            state.checkpoint.operation_id == binding.operation_id()
        } else if claimed {
            let (owner_id, reply_to) =
                super::admitted_owner_binding(&steps, &session.session_id, binding.operation_id())?;
            if owner_id != binding.owner_id() {
                return Err(SessionError::message(
                    "The old child handle does not match its admitted owner.",
                ));
            }
            engine
                .store()
                .list_steps(&child_id)
                .await?
                .iter()
                .any(|step| {
                    matches!(
                        step.step_name.as_str(),
                        "notifyTurnCaller" | "notifyCancelledTaskCaller"
                    ) && step.step_id > child.boundary_step_id
                        && step
                            .input
                            .pointer("/caller/callId")
                            .and_then(serde_json::Value::as_str)
                            == Some(binding.call_id())
                        && step
                            .input
                            .pointer("/caller/replyTo/token")
                            .and_then(serde_json::Value::as_str)
                            == Some(reply_to.as_str())
                })
        } else {
            true
        };
        if !matches {
            continue;
        }
        let projected = Box::pin(reconcile_legacy_allowances(engine, &child.session)).await?;
        let (retained, unknown) = adam_harness::local_allowance::nested_obligations(&projected)?;
        let checkpoint = child
            .allowance
            .as_ref()
            .map(|state| state.checkpoint.clone())
            .unwrap_or_else(|| LocalAllowanceCheckpoint {
                parent_session_id: session.session_id.clone(),
                child_session_id: child_id,
                operation_id: binding.operation_id().to_owned(),
                sequence: 0,
            });
        next = record_local_checkpoint(
            &next,
            &checkpoint,
            &get_session_token_usage(&projected),
            retained,
            unknown,
        )?;
    }
    Ok(next)
}
