use std::io::Write;

use adam_context::{ContextContainer, deserialize_context};
use adam_harness::handles::store::get_agent_handle_store;
use adam_harness::local_allowance::{
    AllowanceAmounts, AllowanceBinding, ParentAllowance, read_parent_allowances,
    reserve_local_allowance, unreserved_quota, write_parent_allowances,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    InternalAgentInput, LocalInvocationAllowance, LocalInvocationIdentity,
    RuntimeAgentDispatchRequest,
};
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_session::error::{SessionError, SessionResult};
use adam_session::tools::workflow::types::WorkflowToolRunInput;
use adam_tasks::workflow_tool_runs::{WorkflowToolRun, get_workflow_tool_runs};
use sha2::{Digest, Sha256};

use crate::child_runtime::SubagentTierConfig;
use crate::tools::invoke_preparation::{
    OwnerAgentDispatchPlanEntry, plan_agent_dispatch, resolve_agent_invocation_action,
};
use crate::tools::receipt_identity::mint_start_operation;
use crate::tools::start::SubagentStartTarget;

pub(crate) struct AllocatedDispatch {
    pub session: HarnessSession,
    pub entry: OwnerAgentDispatchPlanEntry,
    pub allowance: Option<LocalInvocationAllowance>,
    pub recovered: Option<adam_harness::handles::store::AgentAddress>,
}

struct DigestWriter(Sha256);
impl Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn fingerprint(input: &InternalAgentInput, node_id: &str) -> SessionResult<String> {
    let mut digest = DigestWriter(Sha256::new());
    serde_json::to_writer(&mut digest, &(input, node_id))?;
    Ok(hex::encode(digest.0.finalize()))
}

pub(crate) fn local_run_id(operation_id: &str) -> String {
    format!("wrun_local_{operation_id}")
}

fn local_target<'a>(
    entry: &'a OwnerAgentDispatchPlanEntry,
    session: &HarnessSession,
) -> SessionResult<
    Option<(
        &'a RuntimeAgentDispatchRequest,
        Option<&'a adam_context::keys::DynamicSubagentAgentConfig>,
        Option<String>,
    )>,
> {
    match entry {
        OwnerAgentDispatchPlanEntry::Start {
            target:
                SubagentStartTarget::Local {
                    action,
                    dynamic_subagent_agent_config,
                    ..
                },
        } => Ok(Some((action, dynamic_subagent_agent_config.as_ref(), None))),
        OwnerAgentDispatchPlanEntry::Resume {
            action, agent_id, ..
        } => {
            let store = get_agent_handle_store(session.state.as_ref())?;
            let address = store
                .as_ref()
                .and_then(|store| {
                    store
                        .handles
                        .iter()
                        .find(|handle| handle.identity().id == *agent_id)
                })
                .and_then(|handle| handle.address());
            Ok(address
                .filter(|address| !address.is_remote())
                .map(|address| (action, None, Some(address.session_id().to_owned()))))
        }
        _ => Ok(None),
    }
}

async fn authored_remaining(
    config: &SubagentTierConfig,
    action: &RuntimeAgentDispatchRequest,
    dynamic: Option<&adam_context::keys::DynamicSubagentAgentConfig>,
    child_id: Option<&str>,
    parent_id: &str,
) -> SessionResult<AllowanceAmounts> {
    if let Some(child_id) = child_id {
        let child =
            adam_session::local_allowance::committed_child(&config.engine, parent_id, child_id)
                .await?
                .ok_or_else(|| {
                    SessionError::message(
                        "An existing local child has no committed allowance checkpoint.",
                    )
                })?;
        if !child.closed {
            return Err(SessionError::message(
                "An existing local child must checkpoint before a new invocation.",
            ));
        }
        let limits = adam_harness::turn_tag_state::get_session_runtime_usage_limits(&child.session);
        return Ok(AllowanceAmounts {
            input_tokens: limits.input_tokens,
            output_tokens: limits.output_tokens,
            cost_usd: limits.cost_usd,
        }
        .remaining(&adam_harness::turn_tag_state::get_session_token_usage(
            &child.session,
        )));
    }
    let node_id = crate::tool::read_dispatch_action(action).1;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &config.compiled_artifacts_source,
        Some(node_id),
    )
    .await
    .map_err(SessionError::Other)?;
    let effective =
        adam_session::effective_agent_config::resolve_effective_agent_runtime_from_config(
            bundle.resolved_agent().config.as_ref(),
            bundle.turn_agent(),
            dynamic,
        )?;
    Ok(effective
        .limits
        .as_ref()
        .map(AllowanceAmounts::from_limits)
        .unwrap_or_default())
}

fn owner_matches(run: &WorkflowToolRun, owner_id: &str) -> bool {
    run.address().run_id == owner_id || run.task().is_some_and(|task| task.task_id == owner_id)
}

/// The equal share of the parent's unreserved quota for `children` new grants. A background
/// owner runs beside the parent's own turns, so the parent keeps one share and is not parked
/// behind its children; a blocking owner already holds the parent's turn until it returns.
fn grantable(
    session: &HarnessSession,
    owner_id: &str,
    children: usize,
) -> SessionResult<AllowanceAmounts> {
    let background = get_workflow_tool_runs(session.state.as_ref())
        .map_err(|error| SessionError::message(error.to_string()))?
        .iter()
        .any(|run| owner_matches(run, owner_id) && run.task().is_some());
    Ok(unreserved_quota(session)?.split(children as u64 + u64::from(background)))
}

async fn captured_context(
    session: &HarnessSession,
    run: &WorkflowToolRun,
    serialized: &adam_protocol::JsonObject,
) -> SessionResult<Option<ContextContainer>> {
    let Some(task) = run.task() else {
        return Ok(None);
    };
    match crate::tools::invoke_step::admit_task_agent_invocation(
        session,
        Some(&task.task_id),
        serialized,
    )
    .map_err(SessionError::message)?
    {
        crate::tools::invoke_step::TaskAgentInvocationAdmission::Admitted {
            planning_context: Some(context),
            ..
        } => Ok(Some(deserialize_context(context).await?)),
        crate::tools::invoke_step::TaskAgentInvocationAdmission::Admitted {
            planning_context: None,
            ..
        } => Ok(None),
        crate::tools::invoke_step::TaskAgentInvocationAdmission::NotAdmitted => Err(
            SessionError::message("A registered local cohort lost its task admission."),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn reserve_cohort(
    config: &SubagentTierConfig,
    bundle: &CompiledBundle,
    ctx: &ContextContainer,
    serialized: &adam_protocol::JsonObject,
    session: &HarnessSession,
    owner_id: &str,
    invocation_id: &str,
) -> SessionResult<HarnessSession> {
    let runs = get_workflow_tool_runs(session.state.as_ref())
        .map_err(|error| SessionError::message(error.to_string()))?;
    let Some(current) = runs.iter().find(|run| owner_matches(run, owner_id)) else {
        return Err(SessionError::message(
            "Local admission has no registered owner.",
        ));
    };
    let original = config
        .engine
        .store()
        .get_run(&current.address().run_id)
        .await?;
    let generated = adam_runtime::workflow_reference::subagent_tool_execute_workflow_id();
    if original
        .input
        .get("workflowId")
        .and_then(serde_json::Value::as_str)
        != Some(generated.as_str())
        || current.call_id() != invocation_id
    {
        return Ok(session.clone());
    }
    let cohort = format!(
        "{}:{}",
        current.origin().turn_id,
        current.origin().step_index
    );
    let mut ledger = read_parent_allowances(session.state.as_ref())?
        .ok_or_else(|| SessionError::message("Local admission has no reconciled parent ledger."))?;
    if ledger.cohort_shares.contains_key(&cohort)
        || ledger.invocations.values().any(|entry| entry.unknown)
    {
        return Ok(session.clone());
    }
    let mut members = Vec::new();
    for run in runs.iter().filter(|run| {
        run.origin().turn_id == current.origin().turn_id
            && run.origin().step_index == current.origin().step_index
    }) {
        let original = config.engine.store().get_run(&run.address().run_id).await?;
        if original
            .input
            .get("workflowId")
            .and_then(serde_json::Value::as_str)
            != Some(generated.as_str())
        {
            continue;
        }
        let original: WorkflowToolRunInput = serde_json::from_value(original.input)?;
        // A member whose input cannot form a request fails its own invocation; it holds no slot.
        let Some(agent_input) = crate::execute_workflow::subagent_tool_call_input(
            &serde_json::Value::Object(original.input),
        ) else {
            continue;
        };
        let input = InternalAgentInput {
            model: None,
            agent_id: agent_input.agent_id,
            message: agent_input.message,
            output_schema: agent_input.output_schema,
            target: original.tool_name,
        };
        let captured = captured_context(session, run, serialized).await?;
        let planning = captured.as_ref().unwrap_or(ctx);
        let Ok(action) = resolve_agent_invocation_action(planning, &input, run.call_id()) else {
            continue;
        };
        let entry = plan_agent_dispatch(&action, bundle, planning, None, session);
        let Some((action, dynamic, child_id)) = local_target(&entry, session)? else {
            continue;
        };
        let node_id = crate::tool::read_dispatch_action(action).1;
        let mint = mint_start_operation(
            run.call_id(),
            run.tool_name(),
            node_id,
            &session.session_id,
            &run.origin().turn_id,
        );
        let child_id = child_id.or_else(|| {
            ledger
                .invocations
                .get(mint.operation_id())
                .and_then(|entry| entry.binding.child_id())
                .map(str::to_owned)
        });
        let authored = authored_remaining(
            config,
            action,
            dynamic,
            child_id.as_deref(),
            &session.session_id,
        )
        .await?;
        let identity = LocalInvocationIdentity {
            parent_session_id: session.session_id.clone(),
            child_session_id: child_id.unwrap_or_else(|| local_run_id(mint.operation_id())),
            operation_id: mint.operation_id().to_owned(),
            owner_id: run
                .task()
                .map(|task| task.task_id.clone())
                .unwrap_or_else(|| run.address().run_id.clone()),
            node_id: node_id.to_owned(),
            request_fingerprint: fingerprint(&input, node_id)?,
            call_id: run.call_id().to_owned(),
        };
        let (held, _) =
            adam_harness::local_allowance::held_for_child(&ledger, &identity.child_session_id)?;
        members.push((identity, authored.subtracting_held(held)));
    }
    if members.is_empty() {
        return Err(SessionError::message(
            "A local cohort has no local members.",
        ));
    }
    let share = grantable(session, owner_id, members.len())?;
    ledger.cohort_shares.insert(cohort, share);
    for (identity, authored) in members {
        let retained = match ledger.invocations.get(&identity.operation_id) {
            Some(entry)
                if entry.closed
                    && !entry.unknown
                    && entry.binding.child_id() == Some(identity.child_session_id.as_str())
                    && entry.binding.owner_id() == identity.owner_id =>
            {
                entry.outstanding
            }
            Some(_) => {
                return Err(SessionError::message(
                    "A cohort cannot replace an active invocation reservation.",
                ));
            }
            None => AllowanceAmounts::zero(),
        };
        ledger.invocations.insert(
            identity.operation_id.clone(),
            ParentAllowance {
                binding: AllowanceBinding::Planned { identity },
                outstanding: share.tighter(authored).adding_held(retained)?,
                closed: false,
                unknown: false,
            },
        );
    }
    Ok(write_parent_allowances(session, &ledger)?)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn allocate_dispatch(
    config: &SubagentTierConfig,
    bundle: &CompiledBundle,
    ctx: &ContextContainer,
    serialized: &adam_protocol::JsonObject,
    session: &HarnessSession,
    owner_id: &str,
    turn_id: &str,
    invocation_id: &str,
    input: &InternalAgentInput,
    entry: OwnerAgentDispatchPlanEntry,
) -> SessionResult<AllocatedDispatch> {
    let Some((action, dynamic, existing_child)) = local_target(&entry, session)? else {
        return Ok(AllocatedDispatch {
            session: session.clone(),
            entry,
            allowance: None,
            recovered: None,
        });
    };
    let (call_id, node_id, name, _) = crate::tool::read_dispatch_action(action);
    let mint = mint_start_operation(call_id, name, node_id, &session.session_id, turn_id);
    let mut child_id = existing_child
        .clone()
        .unwrap_or_else(|| local_run_id(mint.operation_id()));
    let request_fingerprint = fingerprint(input, node_id)?;
    let mut session =
        adam_session::local_allowance::reconcile_legacy_allowances(&config.engine, session).await?;
    if existing_child.is_none()
        && let Some(ledger) = read_parent_allowances(session.state.as_ref())?
        && let Some(original_id) = ledger
            .invocations
            .get(mint.operation_id())
            .and_then(|entry| entry.binding.child_id())
    {
        child_id = original_id.to_owned();
    }
    if existing_child.is_none() {
        match config.engine.store().get_run(&child_id).await {
            Ok(run) => {
                if run.input.pointer("/input/localAllowance").is_none() {
                    let (original_owner, _, original_input) =
                        adam_session::local_allowance::invocation_request(
                            &config.engine,
                            &session.session_id,
                            mint.operation_id(),
                        )
                        .await?;
                    if original_owner != owner_id
                        || original_input != *input
                        || run.attributes.get("$eve.subagent").map(String::as_str) != Some(node_id)
                    {
                        return Err(SessionError::message(
                            "The legacy start conflicts with its immutable invocation.",
                        ));
                    }
                    let child = adam_session::local_allowance::committed_child(
                        &config.engine,
                        &session.session_id,
                        &child_id,
                    )
                    .await?;
                    if child.as_ref().is_none_or(|child| !child.closed) {
                        let checkpoint = adam_protocol::LocalAllowanceCheckpoint {
                            parent_session_id: session.session_id.clone(),
                            child_session_id: child_id.clone(),
                            operation_id: mint.operation_id().to_owned(),
                            sequence: 0,
                        };
                        adam_session::local_allowance::send_allowance_control(
                            &config.engine,
                            &child_id,
                            adam_protocol::LocalAllowanceDelivery::Checkpoint { checkpoint },
                            format!("local-allowance-checkpoint:{}", mint.operation_id()),
                        )
                        .await?;
                    }
                    let token = run
                        .input
                        .pointer("/serializedContext/eve.continuationToken")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| {
                            SessionError::message(
                                "The legacy child has no immutable continuation token.",
                            )
                        })?
                        .to_owned();
                    let address = if matches!(&entry, OwnerAgentDispatchPlanEntry::Start {
                        target: SubagentStartTarget::Local { source, .. },
                    } if source.is_runtime())
                    {
                        adam_harness::handles::store::AgentAddress::SelfAgent {
                            session_id: child_id,
                            continuation_token: token,
                        }
                    } else {
                        adam_harness::handles::store::AgentAddress::Local {
                            session_id: child_id,
                            continuation_token: token,
                        }
                    };
                    return Ok(AllocatedDispatch {
                        session,
                        entry,
                        allowance: None,
                        recovered: Some(address),
                    });
                }
                let grant: LocalInvocationAllowance = serde_json::from_value(
                    run.input
                        .pointer("/input/localAllowance")
                        .ok_or_else(|| {
                            SessionError::message(
                                "Stable local identity has no immutable original grant.",
                            )
                        })?
                        .clone(),
                )?;
                if grant.identity.parent_session_id != session.session_id
                    || grant.identity.child_session_id != child_id
                    || grant.identity.operation_id != mint.operation_id()
                    || grant.identity.owner_id != owner_id
                    || grant.identity.request_fingerprint != request_fingerprint
                    || grant.identity.node_id != node_id
                {
                    return Err(SessionError::message(
                        "Stable local identity conflicts with its original request or owner.",
                    ));
                }
                let mut ledger =
                    read_parent_allowances(session.state.as_ref())?.expect("reconciled ledger");
                if let Some(record) = ledger.invocations.get(mint.operation_id()) {
                    if record.binding.grant() != Some(&grant) {
                        return Err(SessionError::message(
                            "Recovered local start conflicts with its durable reservation.",
                        ));
                    }
                } else {
                    ledger.next_generation = ledger.next_generation.max(grant.generation);
                    ledger.invocations.insert(
                        mint.operation_id().to_owned(),
                        ParentAllowance {
                            binding: AllowanceBinding::Granted {
                                allowance: grant.clone(),
                            },
                            outstanding: AllowanceAmounts::from_limits(&grant.limits),
                            closed: false,
                            unknown: true,
                        },
                    );
                    session = write_parent_allowances(&session, &ledger)?;
                }
                let continuation_token = run
                    .input
                    .pointer("/serializedContext/eve.continuationToken")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| {
                        SessionError::message(
                            "The immutable local start has no original continuation token.",
                        )
                    })?
                    .to_owned();
                let recovered = if matches!(&entry, OwnerAgentDispatchPlanEntry::Start {
                    target: SubagentStartTarget::Local { source, .. },
                } if source.is_runtime())
                {
                    adam_harness::handles::store::AgentAddress::SelfAgent {
                        session_id: child_id,
                        continuation_token,
                    }
                } else {
                    adam_harness::handles::store::AgentAddress::Local {
                        session_id: child_id,
                        continuation_token,
                    }
                };
                return Ok(AllocatedDispatch {
                    session,
                    entry,
                    allowance: Some(grant),
                    recovered: Some(recovered),
                });
            }
            Err(adam_workflow::WorldError::RunNotFound(_)) => {}
            Err(adam_workflow::WorldError::RunExpired(_)) => {
                return Err(SessionError::message(
                    "The original local start expired and cannot be reused.",
                ));
            }
            Err(error) => return Err(error.into()),
        }
    }
    session = reserve_cohort(
        config,
        bundle,
        ctx,
        serialized,
        &session,
        owner_id,
        invocation_id,
    )
    .await?;
    let ledger = read_parent_allowances(session.state.as_ref())?.expect("reconciled ledger");
    let authored = authored_remaining(
        config,
        action,
        dynamic,
        existing_child.as_deref(),
        &session.session_id,
    )
    .await?;
    let (held, _) = adam_harness::local_allowance::held_for_child(&ledger, &child_id)?;
    let amounts = match ledger.invocations.get(mint.operation_id()) {
        Some(ParentAllowance {
            binding: AllowanceBinding::Planned { .. },
            outstanding,
            ..
        }) => *outstanding,
        Some(ParentAllowance {
            binding: AllowanceBinding::Granted { allowance },
            closed: false,
            ..
        }) => {
            return Ok(AllocatedDispatch {
                session,
                entry,
                allowance: Some(allowance.clone()),
                recovered: None,
            });
        }
        _ => grantable(&session, owner_id, 1)?.tighter(authored.subtracting_held(held)),
    }
    .adding_held(held)?;
    if amounts.exhausted() {
        let failure = crate::handle_dispatch::create_agent_error_result(
            action,
            "LOCAL_ALLOWANCE_UNAVAILABLE",
            "This invocation was not started: no unreserved local allowance is available.",
        );
        let mut ledger = ledger;
        if let Some(record) = ledger.invocations.get_mut(mint.operation_id())
            && matches!(&record.binding, AllowanceBinding::Planned { .. })
        {
            record.closed = true;
            record.outstanding = AllowanceAmounts::zero();
        }
        session = write_parent_allowances(&session, &ledger)?;
        return Ok(AllocatedDispatch {
            session,
            entry: OwnerAgentDispatchPlanEntry::Reject { result: failure },
            allowance: None,
            recovered: None,
        });
    }
    let grant = LocalInvocationAllowance {
        identity: LocalInvocationIdentity {
            parent_session_id: session.session_id.clone(),
            child_session_id: child_id,
            operation_id: mint.operation_id().to_owned(),
            owner_id: owner_id.to_owned(),
            node_id: node_id.to_owned(),
            request_fingerprint,
            call_id: call_id.to_owned(),
        },
        generation: ledger
            .next_generation
            .checked_add(1)
            .ok_or_else(|| SessionError::message("Local allowance generation exhausted."))?,
        limits: amounts.limits(),
    };
    let session = reserve_local_allowance(&session, grant.clone())?;
    Ok(AllocatedDispatch {
        session,
        entry,
        allowance: Some(grant),
        recovered: None,
    })
}

pub(crate) async fn accept_checkpoint(
    engine: &adam_workflow::Engine,
    parent: &HarnessSession,
    checkpoint: &adam_protocol::LocalAllowanceCheckpoint,
    owner_id: &str,
) -> SessionResult<(HarnessSession, bool)> {
    use adam_harness::local_allowance::{ChildAllowancePhase, record_local_checkpoint};
    use adam_harness::turn_tag_state::{
        HARNESS_TURN_USAGE_STATE_KEY, TokenUsageTotals, TurnUsageState,
    };

    if checkpoint.parent_session_id != parent.session_id {
        return Err(SessionError::message(
            "The allowance receipt belongs to another parent.",
        ));
    }
    let session =
        adam_session::local_allowance::reconcile_legacy_allowances(engine, parent).await?;
    let ledger = read_parent_allowances(session.state.as_ref())?.ok_or_else(|| {
        SessionError::message("The allowance receipt has no admitted parent reservation.")
    })?;
    let reservation = ledger
        .invocations
        .get(&checkpoint.operation_id)
        .ok_or_else(|| {
            SessionError::message("The allowance receipt has no matching invocation.")
        })?;
    if reservation.binding.child_id() != Some(checkpoint.child_session_id.as_str())
        || reservation.binding.parent_id() != checkpoint.parent_session_id
        || reservation.binding.owner_id() != owner_id
    {
        return Err(SessionError::message(
            "The allowance receipt changes the admitted invocation binding.",
        ));
    }
    if matches!(reservation.binding, AllowanceBinding::Planned { .. }) {
        return Err(SessionError::message(
            "A planned cohort slot is not an admitted child grant.",
        ));
    }
    let child = adam_session::local_allowance::committed_checkpoint(engine, checkpoint).await?;
    let state = child.allowance.as_ref().ok_or_else(|| {
        SessionError::message("The committed allowance receipt has no child binding.")
    })?;
    if let Some(expected) = reservation.binding.grant()
        && state.allowance.as_ref() != Some(expected)
    {
        return Ok((session, false));
    }
    if ledger.invocations.values().any(|entry| {
        !entry.closed
            && entry.binding.child_id() == Some(checkpoint.child_session_id.as_str())
            && entry
                .binding
                .grant()
                .is_some_and(|grant| state.allowance.as_ref() != Some(grant))
    }) {
        return Ok((session, false));
    }
    let may_complete = state.phase == ChildAllowancePhase::Closed;
    if ledger
        .checkpoints
        .get(&checkpoint.child_session_id)
        .is_some_and(|sequence| *sequence >= checkpoint.sequence)
    {
        return Ok((queue_checkpoint(&session, state)?, may_complete));
    }
    let totals: TokenUsageTotals = match child
        .session
        .state
        .as_ref()
        .and_then(|state| state.get(HARNESS_TURN_USAGE_STATE_KEY))
    {
        Some(value) => serde_json::from_value::<TurnUsageState>(value.clone())?.session,
        None if state.checkpoint_usage == TokenUsageTotals::default() => {
            TokenUsageTotals::default()
        }
        None => {
            return Err(SessionError::message(
                "The committed child spend has no durable usage accumulator.",
            ));
        }
    };
    if totals != state.checkpoint_usage {
        return Err(SessionError::message(
            "The checkpoint usage does not match the committed child accumulator.",
        ));
    }
    let session = record_local_checkpoint(
        &session,
        checkpoint,
        &totals,
        state.nested_outstanding,
        state.nested_unknown,
    )?;
    Ok((queue_checkpoint(&session, state)?, may_complete))
}

/// Releases a grant minted for a fresh start that failed before its child run existed: no
/// child can ever spend it or report a closure. An existing child keeps its grant held.
pub(crate) async fn release_unstarted_grant(
    config: &SubagentTierConfig,
    session: &HarnessSession,
    grant: &LocalInvocationAllowance,
) -> SessionResult<HarnessSession> {
    match config
        .engine
        .store()
        .get_run(&grant.identity.child_session_id)
        .await
    {
        Err(adam_workflow::WorldError::RunNotFound(_)) => {}
        Ok(_) => return Ok(session.clone()),
        Err(error) => return Err(error.into()),
    }
    let Some(mut ledger) = read_parent_allowances(session.state.as_ref())? else {
        return Ok(session.clone());
    };
    let Some(entry) = ledger.invocations.get_mut(&grant.identity.operation_id) else {
        return Ok(session.clone());
    };
    if entry.closed || entry.binding.grant() != Some(grant) {
        return Ok(session.clone());
    }
    entry.outstanding = AllowanceAmounts::zero();
    entry.closed = true;
    entry.unknown = false;
    Ok(write_parent_allowances(session, &ledger)?)
}

pub(crate) fn release_unissued_allowance(
    session: &HarnessSession,
    owner_id: &str,
    turn_id: &str,
    invocation_id: &str,
) -> SessionResult<HarnessSession> {
    let Some(mut ledger) = read_parent_allowances(session.state.as_ref())? else {
        return Ok(session.clone());
    };
    let operation = adam_harness::handles::operation_id::derive_agent_operation_id(
        invocation_id,
        &session.session_id,
        turn_id,
    );
    let Some(entry) = ledger.invocations.get_mut(&operation) else {
        return Ok(session.clone());
    };
    if entry.closed
        || entry.binding.owner_id() != owner_id
        || !matches!(entry.binding, AllowanceBinding::Planned { .. })
    {
        return Ok(session.clone());
    }
    entry.outstanding = AllowanceAmounts::zero();
    entry.closed = true;
    entry.unknown = false;
    Ok(write_parent_allowances(session, &ledger)?)
}

fn queue_checkpoint(
    session: &HarnessSession,
    child: &adam_harness::local_allowance::ChildAllowance,
) -> SessionResult<HarnessSession> {
    let mut ledger = read_parent_allowances(session.state.as_ref())?
        .ok_or_else(|| SessionError::message("A verified checkpoint lost its parent ledger."))?;
    if ledger.checkpoints.get(&child.checkpoint.child_session_id)
        != Some(&child.checkpoint.sequence)
    {
        return Ok(session.clone());
    }
    if child.phase == adam_harness::local_allowance::ChildAllowancePhase::AwaitingGrant
        && child.resume_requested
    {
        ledger.pending.insert(
            child.checkpoint.child_session_id.clone(),
            child.checkpoint.clone(),
        );
    } else {
        ledger.pending.remove(&child.checkpoint.child_session_id);
    }
    Ok(write_parent_allowances(session, &ledger)?)
}

pub(crate) async fn fund_pending(
    config: &SubagentTierConfig,
    serialized: &adam_protocol::JsonObject,
    parent: &HarnessSession,
) -> SessionResult<HarnessSession> {
    let Some(ledger) = read_parent_allowances(parent.state.as_ref())? else {
        return Ok(parent.clone());
    };
    if ledger.pending.is_empty() {
        return Ok(parent.clone());
    }
    let mut session = parent.clone();
    let ctx = deserialize_context(serialized.clone()).await?;
    let bundle = ctx
        .get_cloned(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .ok_or_else(|| {
            SessionError::message("Pending local funding requires the parent runtime bundle.")
        })?;
    for checkpoint in ledger.pending.values() {
        let current = read_parent_allowances(session.state.as_ref())?
            .ok_or_else(|| SessionError::message("Pending local funding lost its ledger."))?;
        let Some(reservation) = current.invocations.get(&checkpoint.operation_id) else {
            return Err(SessionError::message(
                "Pending local funding lost its invocation.",
            ));
        };
        if !reservation.closed
            || current.checkpoints.get(&checkpoint.child_session_id) != Some(&checkpoint.sequence)
        {
            continue;
        }
        let child =
            adam_session::local_allowance::committed_checkpoint(&config.engine, checkpoint).await?;
        let state = child
            .allowance
            .as_ref()
            .ok_or_else(|| SessionError::message("Pending child has no checkpoint state."))?;
        if !state.resume_requested
            || state.phase != adam_harness::local_allowance::ChildAllowancePhase::AwaitingGrant
        {
            continue;
        }
        let owner_id = reservation.binding.owner_id();
        let runs = get_workflow_tool_runs(session.state.as_ref())
            .map_err(|error| SessionError::message(error.to_string()))?;
        let owner = runs.iter().find(|run| owner_matches(run, owner_id));
        let owner_run_id = owner
            .map(|run| run.address().run_id.as_str())
            .unwrap_or(owner_id);
        let active = match config.engine.store().get_run(owner_run_id).await {
            Ok(run) => {
                !run.is_terminal()
                    && owner.is_none_or(|run| run.task().is_none_or(|task| task.outcome.is_none()))
            }
            Err(
                adam_workflow::WorldError::RunNotFound(_)
                | adam_workflow::WorldError::RunExpired(_),
            ) => false,
            Err(error) => return Err(error.into()),
        };
        if !active
            && !adam_session::local_allowance::has_prior_settlement(
                &config.engine,
                checkpoint,
                state.allowance.as_ref(),
            )
            .await?
        {
            continue;
        }
        let (recorded_owner, _, input) = adam_session::local_allowance::invocation_request(
            &config.engine,
            &session.session_id,
            &checkpoint.operation_id,
        )
        .await?;
        if recorded_owner != owner_id {
            return Err(SessionError::message(
                "Pending local funding does not match the admitted owner.",
            ));
        }
        let action = resolve_agent_invocation_action(&ctx, &input, reservation.binding.call_id())
            .map_err(SessionError::message)?;
        session = reserve_cohort(
            config,
            &bundle,
            &ctx,
            serialized,
            &session,
            owner_id,
            reservation.binding.call_id(),
        )
        .await?;
        let current = read_parent_allowances(session.state.as_ref())?
            .ok_or_else(|| SessionError::message("Pending cohort funding lost its ledger."))?;
        let (held, unknown) =
            adam_harness::local_allowance::held_for_child(&current, &checkpoint.child_session_id)?;
        if unknown {
            continue;
        }
        let authored =
            adam_harness::turn_tag_state::get_session_runtime_usage_limits(&child.session);
        let authored = AllowanceAmounts {
            input_tokens: authored.input_tokens,
            output_tokens: authored.output_tokens,
            cost_usd: authored.cost_usd,
        }
        .remaining(&adam_harness::turn_tag_state::get_session_token_usage(
            &child.session,
        ));
        let fresh = match current.invocations.get(&checkpoint.operation_id) {
            Some(ParentAllowance {
                binding: AllowanceBinding::Planned { .. },
                outstanding,
                ..
            }) => *outstanding,
            _ => grantable(&session, owner_id, 1)?,
        }
        .tighter(authored.subtracting_held(held));
        if fresh.exhausted() {
            continue;
        }
        let limits = fresh.adding_held(held)?.limits();
        let identity = if let Some(grant) = &state.allowance {
            if grant.identity.operation_id == checkpoint.operation_id {
                grant.identity.clone()
            } else {
                LocalInvocationIdentity {
                    parent_session_id: session.session_id.clone(),
                    child_session_id: checkpoint.child_session_id.clone(),
                    operation_id: checkpoint.operation_id.clone(),
                    owner_id: owner_id.to_owned(),
                    node_id: crate::tool::read_dispatch_action(&action).1.to_owned(),
                    request_fingerprint: fingerprint(
                        &input,
                        crate::tool::read_dispatch_action(&action).1,
                    )?,
                    call_id: reservation.binding.call_id().to_owned(),
                }
            }
        } else {
            LocalInvocationIdentity {
                parent_session_id: session.session_id.clone(),
                child_session_id: checkpoint.child_session_id.clone(),
                operation_id: checkpoint.operation_id.clone(),
                owner_id: owner_id.to_owned(),
                node_id: crate::tool::read_dispatch_action(&action).1.to_owned(),
                request_fingerprint: fingerprint(
                    &input,
                    crate::tool::read_dispatch_action(&action).1,
                )?,
                call_id: reservation.binding.call_id().to_owned(),
            }
        };
        let grant = LocalInvocationAllowance {
            identity,
            generation: current
                .next_generation
                .checked_add(1)
                .ok_or_else(|| SessionError::message("Local allowance generation exhausted."))?,
            limits,
        };
        session = reserve_local_allowance(&session, grant.clone())?;
        let delivery_id = format!(
            "local-allowance:{}:{}",
            grant.identity.operation_id, grant.generation
        );
        adam_session::local_allowance::send_allowance_control(
            &config.engine,
            &checkpoint.child_session_id,
            adam_protocol::LocalAllowanceDelivery::Grant { allowance: grant },
            delivery_id,
        )
        .await?;
    }
    Ok(session)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_tasks::workflow_tool_runs::{
        BackgroundWorkflowToolRun, BlockingWorkflowToolRun, TaskAgentDispatchContext,
        WorkflowTaskPayload, WorkflowToolRunAddress, WorkflowToolRunOrigin,
        register_workflow_tool_run,
    };

    fn parent_with(run: WorkflowToolRun) -> HarnessSession {
        let session = HarnessSession {
            session_id: "parent".into(),
            limits: Some(adam_harness::types::SessionLimits {
                max_input_tokens_per_session: Some(100),
                ..Default::default()
            }),
            ..Default::default()
        };
        let state = register_workflow_tool_run(session.state.as_ref(), run).unwrap();
        HarnessSession { state, ..session }
    }

    fn origin() -> WorkflowToolRunOrigin {
        WorkflowToolRunOrigin {
            turn_id: "turn-1".into(),
            step_index: 0,
            extra: Default::default(),
        }
    }

    fn address(run_id: &str) -> WorkflowToolRunAddress {
        WorkflowToolRunAddress {
            run_id: run_id.into(),
            hook_token: format!("{run_id}:inbox"),
            extra: Default::default(),
        }
    }

    #[test]
    fn a_background_child_leaves_the_parent_unreserved_quota_for_its_own_turns() {
        let parent = parent_with(WorkflowToolRun::Background(BackgroundWorkflowToolRun {
            call_id: "call-1".into(),
            tool_name: "agent".into(),
            origin: origin(),
            address: address("background-run"),
            task: WorkflowTaskPayload::new(
                "task-1",
                adam_protocol::TaskMetadata {
                    kind: "subagent".into(),
                    name: "agent".into(),
                    extra: Default::default(),
                },
                TaskAgentDispatchContext::anonymous(),
            ),
            extra: Default::default(),
        }));
        let grant = grantable(&parent, "task-1", 1).unwrap();
        assert_eq!(grant.input_tokens, Some(50));
        let mut ledger = adam_harness::local_allowance::ParentAllowances::default();
        ledger.invocations.insert(
            "operation".into(),
            ParentAllowance {
                binding: AllowanceBinding::Planned {
                    identity: LocalInvocationIdentity {
                        parent_session_id: "parent".into(),
                        child_session_id: "child".into(),
                        operation_id: "operation".into(),
                        owner_id: "task-1".into(),
                        node_id: "__root__".into(),
                        request_fingerprint: "fingerprint".into(),
                        call_id: "call-1".into(),
                    },
                },
                outstanding: grant,
                closed: false,
                unknown: false,
            },
        );
        let parent = write_parent_allowances(&parent, &ledger).unwrap();
        // The pre-model gate parks the parent only when its unreserved quota is exhausted.
        assert!(!unreserved_quota(&parent).unwrap().exhausted());
    }

    #[test]
    fn a_blocking_child_may_reserve_the_whole_unreserved_remainder() {
        let parent = parent_with(WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
            call_id: "call-1".into(),
            tool_name: "agent".into(),
            origin: origin(),
            address: address("blocking-run"),
            extra: Default::default(),
        }));
        assert_eq!(
            grantable(&parent, "blocking-run", 1).unwrap().input_tokens,
            Some(100)
        );
    }
}
